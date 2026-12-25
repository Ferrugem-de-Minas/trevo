//! One adapter per kind of database, all behind the `Source` port.

mod clickhouse;
mod copied;
mod files;
mod foreign;
mod idle;
mod jdbc;
mod mongo;
mod mysql;
mod odbc;
mod postgres;
mod remembered;
mod servicenow;
mod splunk;
mod sqlite;

use datafusion::arrow::array::RecordBatch;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::{Stream, StreamExt};

use super::journal::Folder;
use crate::application::ports::{Batches, Callable, Connect, JavaFunction, Journal, Source, SourceSettings, Writer};
use crate::domain::dialect::{Ansi, Dialect};
use crate::domain::types::{arrow_schema, type_args, ColType, Column, Filter, Key, Mapping, Table, WIDE_DECIMAL, X};
use crate::domain::values::{BatchBuilder, Cells};

pub const BATCH_ROWS: usize = 8192;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Opens a source by the scheme of its URL.
#[derive(Default)]
pub struct Connector {
    /// Started by the first source that needs it.
    bridge: Arc<jdbc::Bridge>,
    journal: Arc<Folder>,
}

impl Connector {
    /// Remembers the transactions over several databases in this folder.
    pub fn keeping(folder: std::path::PathBuf) -> Self {
        Self { journal: Arc::new(Folder(Some(folder))), ..Self::default() }
    }
}

impl Connect for Connector {
    fn journal(&self) -> Arc<dyn Journal> {
        self.journal.clone()
    }

    fn connect(&self, settings: &SourceSettings) -> Result<Arc<dyn Source>, String> {
        let url = settings.url.as_str();
        let source: Arc<dyn Source> = match url.split(':').next().unwrap_or_default() {
            "postgres" | "postgresql" => Arc::new(postgres::Postgres::new(url)?),
            "mysql" | "mariadb" => Arc::new(mysql::Mysql::new(url)?),
            "sqlite" => Arc::new(sqlite::Sqlite::new(url)?),
            "clickhouse" | "http" | "https" => Arc::new(clickhouse::Clickhouse::new(url)?),
            "mongodb" | "mongodb+srv" => Arc::new(mongo::Mongo::new(url)?),
            "splunk" => Arc::new(splunk::Splunk::new(url)?),
            "servicenow" => Arc::new(servicenow::ServiceNow::new(url)?),
            "file" => Arc::new(files::Files::new(url)?),
            "odbc" => Arc::new(odbc::Odbc::new(url)),
            "jdbc" => Arc::new(jdbc::Jdbc::new(settings, self.bridge.clone())),
            // The URL may hold a password, so it never goes into a message.
            _ => return Err(
                "unknown kind of database: the URL must start with postgres://, mysql://, sqlite:, clickhouse://, mongodb://, \
                    splunk://, servicenow://, file:, odbc: or jdbc:"
                    .into(),
            ),
        };
        Ok(match &settings.tables_file {
            Some(path) => Arc::new(remembered::Remembered::new(source, path.clone(), settings)),
            None => source,
        })
    }

    fn function(&self, settings: &JavaFunction) -> Arc<dyn Callable> {
        Arc::new(jdbc::Function::new(settings.clone(), self.bridge.clone()))
    }
}

/// What HTTP needs, without what the URL says to Trevo: address, user and password.
struct Site {
    http: reqwest::Client,
    base: url::Url,
    user: String,
    password: String,
    options: std::collections::BTreeMap<String, String>,
}

impl Site {
    /// `name://user:password@host:port/?option=value`. The addresses are https,
    /// unless the option http=true says otherwise.
    fn new(url: &str, scheme: &str, port: u16) -> Result<Site, String> {
        let bad = |e: &dyn std::fmt::Display| format!("invalid connection URL: {e}");
        let rest = url.split_once("://").map(|(_, rest)| rest).ok_or("invalid connection URL: it needs ://")?;
        let mut base = url::Url::parse(&format!("https://{rest}")).map_err(|e| bad(&e))?;
        let decode = |s: &str| percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned();
        let (user, password) = (decode(base.username()), decode(base.password().unwrap_or_default()));
        let options: std::collections::BTreeMap<_, _> = base.query_pairs().into_owned().collect();
        let on = |name: &str, value: &str| options.get(name).is_some_and(|v| v == value);
        if base.port().is_none() {
            base.set_port(Some(port)).map_err(|_| bad(&format!("{scheme}:// needs a host")))?;
        }
        if on("http", "true") {
            base = url::Url::parse(&base.as_str().replacen("https", "http", 1)).map_err(|e| bad(&e))?;
        }
        let _ = base.set_username("");
        let _ = base.set_password(None);
        base.set_query(None);
        base.set_path("/");
        let http = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .danger_accept_invalid_certs(on("verify", "false"))
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Site { http, base, user, password, options })
    }

    fn signed(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        // Only a password: it is a token.
        if self.user.is_empty() {
            request.bearer_auth(&self.password)
        } else {
            request.basic_auth(&self.user, Some(&self.password))
        }
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<reqwest::Response, String> {
        let response = self.signed(request).send().await.map_err(network)?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let body = response.text().await.unwrap_or_default();
        let json: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
        let said = json["messages"][0]["text"].as_str().or(json["error"]["message"].as_str());
        Err(match said {
            Some(said) => format!("{said} ({status})"),
            None => format!("the server answered {status}"),
        })
    }
}

fn network(e: reqwest::Error) -> String {
    let mut cause: &dyn std::error::Error = &e;
    while let Some(next) = cause.source() {
        cause = next;
    }
    format!("network failure: {cause}")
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

/// The rows that a transaction read, which wait in the memory for its connection to be free.
#[derive(Default)]
struct Held {
    batches: Vec<RecordBatch>,
    bytes: usize,
}

const MOST_HELD: usize = 512 * 1024 * 1024;

impl Held {
    fn push(&mut self, batch: RecordBatch) -> Result<(), String> {
        self.bytes += batch.get_array_memory_size();
        if self.bytes > MOST_HELD {
            return Err(
                "more than 512 MB to read from a source that this transaction changed; COMMIT first, or ask for less".into()
            );
        }
        self.batches.push(batch);
        Ok(())
    }
}

/// How each database ends a transaction.
struct Ends {
    commit: String,
    rollback: String,
    prepare: String,
    /// What was prepared.
    save: String,
    undo: String,
}

/// A transaction over a sqlx connection that is already in one. Closing the
/// connection without a COMMIT undoes it.
struct Transaction<C> {
    conn: C,
    ends: Ends,
}

impl<C> Transaction<C> {
    /// One that can't be prepared.
    fn simple(conn: C) -> Self {
        let none = String::new;
        let ends = Ends { commit: "COMMIT".into(), rollback: "ROLLBACK".into(), prepare: none(), save: none(), undo: none() };
        Self { conn, ends }
    }
}

macro_rules! transaction {
    ($conn:ty) => {
        #[async_trait]
        impl Writer for Transaction<$conn> {
            async fn execute(&mut self, sql: &str) -> Result<u64, String> {
                Ok(self.conn.execute(sql).await.map_err(sql_error)?.rows_affected())
            }

            async fn read(&mut self, sql: &str, columns: &[Column]) -> Result<Vec<RecordBatch>, String> {
                let mut rows = sqlx::query(sql).persistent(false).fetch(&mut self.conn);
                let (mut done, mut batch) = (Held::default(), BatchBuilder::new(columns));
                while let Some(row) = futures::StreamExt::next(&mut rows).await {
                    batch.push(&row.map_err(sql_error)?)?;
                    if batch.rows == BATCH_ROWS {
                        done.push(batch.finish()?)?;
                    }
                }
                done.push(batch.finish()?)?;
                Ok(done.batches)
            }

            async fn commit(mut self: Box<Self>) -> Result<(), String> {
                self.conn.execute(self.ends.commit.as_str()).await.map_err(sql_error)?;
                let _ = self.conn.close().await;
                Ok(())
            }

            async fn rollback(mut self: Box<Self>) -> Result<(), String> {
                // If it can't, closing does the same.
                let _ = self.conn.execute(self.ends.rollback.as_str()).await;
                let _ = self.conn.close().await;
                Ok(())
            }

            async fn mark(&mut self) -> Result<bool, String> {
                self.conn.execute("SAVEPOINT trevo").await.map_err(sql_error)?;
                Ok(true)
            }

            async fn back(&mut self) -> Result<(), String> {
                self.conn.execute("ROLLBACK TO SAVEPOINT trevo").await.map_err(sql_error)?;
                self.keep().await
            }

            async fn keep(&mut self) -> Result<(), String> {
                self.conn.execute("RELEASE SAVEPOINT trevo").await.map_err(sql_error)?;
                Ok(())
            }

            async fn prepare(&mut self) -> Result<(), String> {
                self.conn.execute(self.ends.prepare.as_str()).await.map_err(sql_error)?;
                Ok(())
            }

            async fn finish(&mut self, save: bool) -> Result<(), String> {
                let sql = if save { &self.ends.save } else { &self.ends.undo };
                self.conn.execute(sql.as_str()).await.map_err(sql_error)?;
                Ok(())
            }
        }
    };
}
use transaction;

/// The code that the standard, or the database, gives to an error.
fn code(e: &sqlx::Error) -> String {
    e.as_database_error().and_then(|d| d.code()).unwrap_or_default().into_owned()
}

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
            fn text(&self, i: usize) -> Result<Option<std::borrow::Cow<'_, str>>, String> {
                let text = sqlx::Row::try_get_unchecked::<Option<&str>, _>(self, i).map_err(|e| e.to_string())?;
                Ok(text.map(std::borrow::Cow::Borrowed))
            }
            fn bytes(&self, i: usize) -> Result<Option<std::borrow::Cow<'_, [u8]>>, String> {
                let bytes = sqlx::Row::try_get_unchecked::<Option<&[u8]>, _>(self, i).map_err(|e| e.to_string())?;
                Ok(bytes.map(std::borrow::Cow::Borrowed))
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
