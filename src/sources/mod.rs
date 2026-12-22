//! One module per kind of database. Each one lists tables, describes a query
//! and streams its rows as Arrow batches. Everything is read-only.

mod clickhouse;
mod mysql;
mod postgres;
mod sqlite;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use futures::{Stream, StreamExt};
use tokio::sync::mpsc::Sender;

use crate::types::{BatchBuilder, Cells, Column, Table};

pub const BATCH_ROWS: usize = 8192;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    Postgres,
    Mysql,
    Sqlite,
    Clickhouse,
}

impl Dialect {
    pub fn name(self) -> &'static str {
        match self {
            Dialect::Postgres => "PostgreSQL",
            Dialect::Mysql => "MySQL",
            Dialect::Sqlite => "SQLite",
            Dialect::Clickhouse => "ClickHouse",
        }
    }

    pub fn quote(self, ident: &str) -> String {
        match self {
            Dialect::Postgres | Dialect::Sqlite => format!("\"{}\"", ident.replace('"', "\"\"")),
            Dialect::Mysql => format!("`{}`", ident.replace('`', "``")),
            Dialect::Clickhouse => format!("`{}`", ident.replace('\\', "\\\\").replace('`', "\\`")),
        }
    }

    pub fn string(self, value: &str) -> String {
        match self {
            Dialect::Sqlite => format!("'{}'", value.replace('\'', "''")),
            Dialect::Postgres if !value.contains('\\') => format!("'{}'", value.replace('\'', "''")),
            Dialect::Postgres => format!("E'{}'", value.replace('\\', "\\\\").replace('\'', "''")),
            Dialect::Mysql | Dialect::Clickhouse => format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'")),
        }
    }
}

pub type Batches = Sender<datafusion::error::Result<RecordBatch>>;

#[async_trait]
pub trait Source: Send + Sync + std::fmt::Debug {
    fn dialect(&self) -> Dialect;

    /// The schema (or database) that `source.table` refers to.
    fn default_schema(&self) -> String;

    async fn tables(&self) -> Result<Vec<Table>, String>;

    /// The columns of a query written in the database's own SQL.
    async fn describe(&self, sql: &str) -> Result<Vec<Column>, String>;

    /// Runs `sql`, whose output must be the `select` of each column, in order.
    async fn stream(&self, sql: &str, columns: &[Column], out: Batches) -> Result<(), String>;

    /// A quick guess of the size of a table that `tables` could not tell.
    async fn estimate_rows(&self, _table: &Table) -> Option<u64> {
        None
    }
}

pub fn open(url: &str) -> Result<Box<dyn Source>, String> {
    let scheme = url.split(':').next().unwrap_or_default();
    Ok(match scheme {
        "postgres" | "postgresql" => Box::new(postgres::Postgres::new(url)?),
        "mysql" | "mariadb" => Box::new(mysql::Mysql::new(url)?),
        "sqlite" => Box::new(sqlite::Sqlite::new(url)?),
        "clickhouse" | "http" | "https" => Box::new(clickhouse::Clickhouse::new(url)?),
        // The URL may hold a password, so it never goes into a message.
        _ => {
            return Err(
                "unknown kind of database: the URL must start with postgres://, mysql://, sqlite:// or clickhouse://".into()
            )
        }
    })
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
    if batch.rows > 0 && out.send(Ok(batch.finish()?)).await.is_err() {
        return Ok(false);
    }
    Ok(true)
}

/// `numeric(10,2)` -> `(10, 2)`.
fn type_args(native: &str) -> Vec<i64> {
    let Some((_, rest)) = native.split_once('(') else { return vec![] };
    let args = rest.split(')').next().unwrap_or_default();
    args.split(',').filter_map(|a| a.trim().parse().ok()).collect()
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

/// Implements `Cells` for a sqlx row whose query already converts the values.
macro_rules! cells {
    ($row:ty) => {
        impl crate::types::Cells for $row {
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
        _ => tables.push(Table { schema: schema.into(), name: name.into(), is_view, rows, columns: vec![column] }),
    }
}
