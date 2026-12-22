//! One adapter per kind of database, all behind the `Source` port.

mod clickhouse;
mod jdbc;
mod mysql;
mod postgres;
mod sqlite;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::{Stream, StreamExt};

use crate::application::ports::{Batches, Connect, Source, SourceSettings, Writer};
use crate::domain::dialect::Dialect;
use crate::domain::types::{arrow_schema, type_args, ColType, Column, Filter, Key, Mapping, Table, WIDE_DECIMAL, X};
use crate::domain::values::{BatchBuilder, Cells};

pub const BATCH_ROWS: usize = 8192;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Opens a source by the scheme of its URL.
#[derive(Default)]
pub struct Connector {
    /// Started by the first source that needs it.
    bridge: Arc<jdbc::Bridge>,
}

impl Connect for Connector {
    fn connect(&self, settings: &SourceSettings) -> Result<Arc<dyn Source>, String> {
        let url = settings.url.as_str();
        Ok(match url.split(':').next().unwrap_or_default() {
            "postgres" | "postgresql" => Arc::new(postgres::Postgres::new(url)?),
            "mysql" | "mariadb" => Arc::new(mysql::Mysql::new(url)?),
            "sqlite" => Arc::new(sqlite::Sqlite::new(url)?),
            "clickhouse" | "http" | "https" => Arc::new(clickhouse::Clickhouse::new(url)?),
            "jdbc" => Arc::new(jdbc::Jdbc::new(settings, self.bridge.clone())),
            // The URL may hold a password, so it never goes into a message.
            _ => {
                return Err(
                    "unknown kind of database: the URL must start with postgres://, mysql://, sqlite:, clickhouse:// or jdbc:"
                        .into(),
                )
            }
        })
    }
}

/// A database error in the words of the database, without sqlx's wrapping.
fn sql_error(e: sqlx::Error) -> String {
    match &e {
        sqlx::Error::Database(d) => d.message().to_string(),
        sqlx::Error::Io(io) => format!("network failure: {io}"),
        sqlx::Error::Configuration(c) => format!("invalid connection URL: {c}"),
        _ => e.to_string(),
    }
}

async fn connecting<T>(f: impl std::future::Future<Output = sqlx::Result<T>>) -> Result<T, String> {
    match tokio::time::timeout(CONNECT_TIMEOUT, f).await {
        Ok(r) => r.map_err(sql_error),
        Err(_) => Err("timed out connecting; check the host, the port and the firewall".into()),
    }
}

/// Turns rows into batches. `Ok(false)` when the receiver gave up before the end.
async fn pump<R: Cells>(
    mut rows: impl Stream<Item = sqlx::Result<R>> + Unpin,
    columns: &[Column],
    out: &Batches,
) -> Result<bool, String> {
    let mut batch = BatchBuilder::new(columns);
    while let Some(row) = rows.next().await {
        batch.push(&row.map_err(sql_error)?)?;
        if batch.rows == BATCH_ROWS && out.send(Ok(batch.finish()?)).await.is_err() {
            return Ok(false);
        }
    }
    Ok(batch.rows == 0 || out.send(Ok(batch.finish()?)).await.is_ok())
}

/// Requests to stop a query that are still on their way to a server.
static STOPPING: AtomicUsize = AtomicUsize::new(0);

/// Asks the server to stop the query if the scan is dropped halfway. Closing the
/// connection is not enough: a server only notices when it tries to send a row.
struct StopOnDrop<F: std::future::Future<Output = ()> + Send + 'static>(Option<F>);

impl<F: std::future::Future<Output = ()> + Send + 'static> StopOnDrop<F> {
    fn finished(mut self) {
        self.0 = None;
    }
}

impl<F: std::future::Future<Output = ()> + Send + 'static> Drop for StopOnDrop<F> {
    fn drop(&mut self) {
        if let (Some(stop), Ok(runtime)) = (self.0.take(), tokio::runtime::Handle::try_current()) {
            STOPPING.fetch_add(1, Ordering::SeqCst);
            runtime.spawn(async move {
                let _ = tokio::time::timeout(Duration::from_secs(5), stop).await;
                STOPPING.fetch_sub(1, Ordering::SeqCst);
            });
        }
    }
}

/// Before the process ends, lets the pending stop requests leave.
pub async fn wait_for_stops() {
    for _ in 0..150 {
        if STOPPING.load(Ordering::SeqCst) == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A transaction over a sqlx connection that is already in one. Closing the
/// connection without a COMMIT undoes it.
struct Transaction<C>(C);

macro_rules! transaction {
    ($conn:ty) => {
        #[async_trait]
        impl Writer for Transaction<$conn> {
            async fn execute(&mut self, sql: &str) -> Result<u64, String> {
                Ok(self.0.execute(sql).await.map_err(sql_error)?.rows_affected())
            }

            async fn commit(mut self: Box<Self>) -> Result<(), String> {
                self.0.execute("COMMIT").await.map_err(sql_error)?;
                let _ = self.0.close().await;
                Ok(())
            }
        }
    };
}
use transaction;

/// Implements `Cells` for a sqlx row whose query already converts the values.
macro_rules! cells {
    ($row:ty) => {
        impl crate::domain::values::Cells for $row {
            fn int(&self, i: usize) -> Result<Option<i64>, String> {
                sqlx::Row::try_get_unchecked(self, i).map_err(|e| e.to_string())
            }
            fn float(&self, i: usize) -> Result<Option<f64>, String> {
                sqlx::Row::try_get_unchecked(self, i).map_err(|e| e.to_string())
            }
            fn text(&self, i: usize) -> Result<Option<String>, String> {
                sqlx::Row::try_get_unchecked(self, i).map_err(|e| e.to_string())
            }
            fn bytes(&self, i: usize) -> Result<Option<Vec<u8>>, String> {
                sqlx::Row::try_get_unchecked(self, i).map_err(|e| e.to_string())
            }
        }
    };
}
use cells;

/// Groups rows of (table, column), already ordered, into tables.
fn group(tables: &mut Vec<Table>, schema: &str, name: &str, is_view: bool, rows: Option<u64>, column: Column) {
    match tables.last_mut() {
        Some(t) if t.schema == schema && t.name == name => t.columns.push(column),
        _ => {
            tables.push(Table { schema: schema.into(), name: name.into(), relation: None, is_view, rows, columns: vec![column] })
        }
    }
}
