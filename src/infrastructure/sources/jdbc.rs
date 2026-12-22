//! Any other database, through its own JDBC driver.
//!
//! The drivers run in a Java process, the bridge (jdbc/src/.../bridge). Each
//! message is a u32 length and a body, big-endian. Request: u32 id, u8
//! operation, arguments. Answer: u32 id, u8 status (0 ok, 1 error), result.
//! Text is a u32 length plus UTF-8.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Mutex, OnceLock};

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{oneshot, OnceCell};

use super::*;
use crate::application::ports::JdbcSettings;
use crate::domain::values::Value;

mod op {
    pub const OPEN: u8 = 1;
    pub const TABLES: u8 = 2;
    pub const DESCRIBE: u8 = 3;
    pub const QUERY: u8 = 4;
    pub const FETCH: u8 = 5;
    pub const CLOSE: u8 = 6;
    pub const BEGIN: u8 = 7;
    pub const EXECUTE: u8 = 8;
    pub const COMMIT: u8 = 9;
    pub const DISCARD: u8 = 10;
}

type Answer = Result<Vec<u8>, String>;
type Waiting = Arc<Mutex<Option<HashMap<u32, oneshot::Sender<Answer>>>>>;

#[derive(Default)]
pub struct Bridge(OnceCell<Running>);

struct Running {
    input: tokio::sync::Mutex<ChildStdin>,
    waiting: Waiting,
    ids: AtomicU32,
    _process: Child,
}

const GONE: &str = "the Java process that runs the JDBC drivers stopped";

impl Bridge {
    async fn start() -> Result<Running, String> {
        let jar = std::env::var("TREVO_JAR")
            .map_err(|_| "jdbc: sources need the JAR of Trevo; set the environment variable TREVO_JAR to its path")?;
        let java = std::env::var("TREVO_JAVA").unwrap_or_else(|_| match std::env::var("JAVA_HOME") {
            Ok(home) => format!("{home}/bin/java"),
            Err(_) => "java".into(),
        });
        let mut process = Command::new(&java)
            .args(["-XX:+UseSerialGC", "-XX:TieredStopAtLevel=1", "-Xmx512m", "-Dfile.encoding=UTF-8", "-cp", &jar])
            .arg("io.github.ferrugemdeminas.trevo.bridge.Bridge")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            // Drivers log whatever they want there.
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| format!("can't start {java}, which jdbc: sources need: {e}"))?;
        let input = process.stdin.take().expect("piped");
        let mut output = BufReader::with_capacity(1 << 16, process.stdout.take().expect("piped"));
        let waiting: Waiting = Arc::new(Mutex::new(Some(HashMap::new())));
        let calls = waiting.clone();
        tokio::spawn(async move {
            while let Ok(len) = output.read_u32().await {
                let mut body = vec![0; len as usize];
                if len < 5 || output.read_exact(&mut body).await.is_err() {
                    break;
                }
                let id = u32::from_be_bytes(body[..4].try_into().unwrap());
                let answer = match body[4] {
                    0 => Ok(body.split_off(5)),
                    _ => Err(In(&body[5..]).text().unwrap_or_else(|e| e)),
                };
                let call = calls.lock().unwrap().as_mut().and_then(|w| w.remove(&id));
                if let Some(call) = call {
                    let _ = call.send(answer);
                }
            }
            // Whoever is waiting learns it by losing the sender.
            *calls.lock().unwrap() = None;
        });
        Ok(Running { input: tokio::sync::Mutex::new(input), waiting, ids: AtomicU32::new(1), _process: process })
    }

    async fn call(&self, operation: u8, args: &[u8]) -> Answer {
        let running = self.0.get_or_try_init(Self::start).await?;
        let id = running.ids.fetch_add(1, Ordering::Relaxed);
        let (send, receive) = oneshot::channel();
        running.waiting.lock().unwrap().as_mut().ok_or(GONE)?.insert(id, send);
        let mut message = ((args.len() + 5) as u32).to_be_bytes().to_vec();
        message.extend(id.to_be_bytes());
        message.push(operation);
        message.extend(args);
        {
            let mut input = running.input.lock().await;
            input.write_all(&message).await.map_err(|_| GONE)?;
            input.flush().await.map_err(|_| GONE)?;
        }
        receive.await.unwrap_or_else(|_| Err(GONE.into()))
    }
}

pub struct Jdbc {
    url: String,
    settings: JdbcSettings,
    bridge: Arc<Bridge>,
    opened: OnceCell<()>,
    known: OnceLock<Known>,
}

/// What the driver tells about its database.
struct Known {
    handle: u32,
    product: String,
    dialect: Dialect,
    /// Names without quotes become uppercase there. Here they become lowercase.
    uppercase: bool,
    schema: String,
}

impl std::fmt::Debug for Jdbc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Jdbc({})", self.product())
    }
}

impl Drop for Jdbc {
    fn drop(&mut self) {
        if let Some(known) = self.known.get() {
            let (bridge, handle) = (self.bridge.clone(), known.handle.to_be_bytes());
            drop(StopOnDrop(Some(async move {
                let _ = bridge.call(op::DISCARD, &handle).await;
            })));
        }
    }
}

impl Jdbc {
    pub fn new(settings: &SourceSettings, bridge: Arc<Bridge>) -> Self {
        let (url, settings) = (settings.url.clone(), settings.jdbc.clone());
        Self { url, settings, bridge, opened: OnceCell::new(), known: OnceLock::new() }
    }

    async fn open(&self) -> Result<&Known, String> {
        self.opened
            .get_or_try_init(|| async {
                let mut args = vec![];
                put(&mut args, &self.url);
                put(&mut args, &self.settings.class);
                args.extend((self.settings.driver.len() as u32).to_be_bytes());
                self.settings.driver.iter().for_each(|d| put(&mut args, d));
                args.extend((self.settings.properties.len() as u32).to_be_bytes());
                for (name, value) in &self.settings.properties {
                    put(&mut args, name);
                    put(&mut args, value);
                }
                let answer = self.bridge.call(op::OPEN, &args).await.map_err(|e| self.discreet(e))?;
                let mut r = In(&answer);
                let (product, quote) = (r.text()?, r.text()?);
                let uppercase = r.u8()? != 0;
                let schema = r.text()?;
                let dialect = Dialect::from_product(&product, quote.chars().next().unwrap_or('"'));
                let schema = lower(&schema, uppercase).unwrap_or(schema);
                let known = Known { handle: r.u32()?, product, dialect, uppercase, schema: named(&schema) };
                let _ = self.known.set(known);
                Ok::<_, String>(())
            })
            .await?;
        Ok(self.known.get().expect("just opened"))
    }

    /// Some drivers repeat the URL, with its password, in their messages.
    fn discreet(&self, message: String) -> String {
        let mut message = message.replace(&self.url, "(URL)");
        for (name, value) in &self.settings.properties {
            if name.to_lowercase().contains("password") && !value.is_empty() {
                message = message.replace(value.as_str(), "***");
            }
        }
        message
    }

    async fn call(&self, operation: u8, args: impl Fn(&mut Vec<u8>)) -> Answer {
        let mut message = self.open().await?.handle.to_be_bytes().to_vec();
        args(&mut message);
        self.bridge.call(operation, &message).await.map_err(|e| self.discreet(e))
    }
}

/// `NAME` -> `name`, when the database folds names to uppercase.
fn lower(name: &str, uppercase: bool) -> Option<String> {
    (uppercase && !name.chars().any(char::is_lowercase)).then(|| name.to_lowercase()).filter(|l| l != name)
}

/// For databases without schemas.
fn named(schema: &str) -> String {
    if schema.is_empty() { "main" } else { schema }.to_string()
}

/// The codes are the ones of java.sql.Types, plus some that vendors made up.
fn mapping(dialect: Dialect, native: &str, code: i32, size: i32, scale: i32) -> Mapping {
    let same = |ty| Mapping::new(ty, X, Filter::Expr(X.into()), Key::plain());
    let opaque = |ty| Mapping::opaque(ty, X);
    let native = native.to_lowercase();
    match code {
        // BIT(n) is a string of bits for some.
        -7 if size > 1 && dialect != Dialect::SqlServer => opaque(ColType::Text),
        -7 | 16 => same(ColType::Bool),
        -6 | 5 => same(ColType::Int16),
        4 => same(ColType::Int32),
        -5 => same(ColType::Int64),
        7 => opaque(ColType::Float32),
        6 | 8 | 100 | 101 => Mapping { key: None, ..same(ColType::Float64) },
        2 | 3 if (1..=76).contains(&size) && (0..=size).contains(&scale) => same(ColType::Decimal(size as u8, scale as i8)),
        // Without a declared size, as NUMBER in Oracle, Trevo rounds.
        2 | 3 if dialect == Dialect::Oracle => Mapping::new(WIDE_DECIMAL, X, Filter::Expr(format!("round({X}, 20)")), None),
        2 | 3 => opaque(WIDE_DECIMAL),
        91 => same(ColType::Date),
        92 => opaque(ColType::Time),
        // Precision beyond microseconds is lost here, so an equality would miss rows. The datetime
        // of SQL Server has thirds of milliseconds, written in two ways.
        93 if !(0..=6).contains(&scale) || (dialect == Dialect::SqlServer && native == "datetime") => opaque(ColType::Timestamp),
        93 => same(ColType::Timestamp),
        2014 | -101 | -102 | -155 => opaque(ColType::TimestampTz),
        12 | -9 => {
            // Case and trailing spaces may not count, except for Oracle.
            let key = if dialect == Dialect::Oracle { Key::plain() } else { None };
            Mapping { key, ..same(ColType::Text) }
        }
        1 | -15 => Mapping { key: None, ..same(ColType::Text) },
        -4..=-2 | 2004 => opaque(ColType::Binary),
        _ => opaque(ColType::Text),
    }
}

#[async_trait]
impl Source for Jdbc {
    fn dialect(&self) -> Dialect {
        self.known.get().map_or(Dialect::Unknown('"'), |k| k.dialect)
    }

    fn product(&self) -> String {
        self.known.get().map_or("JDBC".into(), |k| k.product.clone())
    }

    fn default_schema(&self) -> String {
        self.known.get().map(|k| k.schema.clone()).unwrap_or_default()
    }

    async fn tables(&self) -> Result<Vec<Table>, String> {
        let known = self.open().await?;
        let answer = self.call(op::TABLES, |_| {}).await?;
        let mut r = In(&answer);
        let mut tables: Vec<Table> = vec![];
        for _ in 0..r.u32()? {
            let (schema, name) = (r.text()?, r.text()?);
            let is_view = r.u8()? != 0;
            let mut columns = vec![];
            for _ in 0..r.u32()? {
                let mut column = r.column(known)?;
                column.pk = Some(r.u32()? as u16).filter(|p| *p > 0);
                columns.push(column);
            }
            unique(&mut columns);
            let q = known.dialect;
            let relation = match schema.is_empty() {
                true => q.quote(&name),
                false => format!("{}.{}", q.quote(&schema), q.quote(&name)),
            };
            let schema = named(&lower(&schema, known.uppercase).unwrap_or(schema));
            let folded = lower(&name, known.uppercase).unwrap_or_else(|| name.clone());
            let taken = tables.iter().any(|t| t.schema == schema && t.name == folded);
            let name = if taken { name } else { folded };
            tables.push(Table { schema, name, relation: Some(relation), is_view, rows: None, columns });
        }
        Ok(tables)
    }

    async fn describe(&self, sql: &str) -> Result<Vec<Column>, String> {
        let known = self.open().await?;
        let answer = self.call(op::DESCRIBE, |out| put(out, sql)).await?;
        let mut r = In(&answer);
        let mut columns = (0..r.u32()?).map(|_| r.column(known)).collect::<Result<Vec<_>, _>>()?;
        unique(&mut columns);
        Ok(columns)
    }

    async fn stream(&self, sql: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        let query = self.call(op::QUERY, |args| {
            put(args, sql);
            args.extend(0u32.to_be_bytes());
            args.extend((columns.len() as u32).to_be_bytes());
            args.extend(columns.iter().map(|c| c.ty().code()));
        });
        let cursor = In(&query.await?).u32()?.to_be_bytes();
        let bridge = self.bridge.clone();
        let guard = StopOnDrop(Some(async move {
            let _ = bridge.call(op::CLOSE, &cursor).await;
        }));
        loop {
            let page = match self.bridge.call(op::FETCH, &cursor).await {
                Ok(page) => page,
                Err(e) => {
                    guard.finished();
                    return Err(self.discreet(e));
                }
            };
            let mut r = In(&page);
            let mut batch = BatchBuilder::new(columns);
            while r.u8()? != 0 {
                let row = columns.iter().map(|c| r.value(c.ty())).collect::<Result<Vec<_>, _>>()?;
                batch.push(&row)?;
            }
            let more = r.u8()? != 0;
            if !more {
                guard.finished();
                if batch.rows > 0 {
                    let _ = out.send(Ok(batch.finish()?)).await;
                }
                return Ok(());
            }
            if out.send(Ok(batch.finish()?)).await.is_err() {
                return Ok(());
            }
        }
    }

    async fn begin(&self) -> Result<Box<dyn Writer>, String> {
        let answer = self.call(op::BEGIN, |_| {}).await?;
        Ok(Box::new(Transaction { id: In(&answer).u32()?.to_be_bytes(), bridge: self.bridge.clone(), open: true }))
    }
}

struct Transaction {
    id: [u8; 4],
    bridge: Arc<Bridge>,
    open: bool,
}

#[async_trait]
impl Writer for Transaction {
    async fn execute(&mut self, sql: &str) -> Result<u64, String> {
        let mut args = self.id.to_vec();
        put(&mut args, sql);
        Ok(In(&self.bridge.call(op::EXECUTE, &args).await?).i64()? as u64)
    }

    async fn commit(mut self: Box<Self>) -> Result<(), String> {
        self.open = false;
        self.bridge.call(op::COMMIT, &self.id).await.map(|_| ())
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if self.open {
            let (bridge, id) = (self.bridge.clone(), self.id);
            drop(StopOnDrop(Some(async move {
                let _ = bridge.call(op::CLOSE, &id).await;
            })));
        }
    }
}

/// Two names that only differ in case can't both be folded.
fn unique(columns: &mut [Column]) {
    for i in 1..columns.len() {
        if columns[..i].iter().any(|c| c.name == columns[i].name) {
            if let Some(real) = columns[i].real.take() {
                columns[i].name = real;
            }
        }
    }
}

fn put(out: &mut Vec<u8>, text: &str) {
    out.extend((text.len() as u32).to_be_bytes());
    out.extend(text.as_bytes());
}

/// What comes from the bridge.
struct In<'a>(&'a [u8]);

impl<'a> In<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let (head, tail) = self.0.split_at_checked(n).ok_or("unexpected answer from the Java process")?;
        self.0 = tail;
        Ok(head)
    }
    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn i64(&mut self) -> Result<i64, String> {
        Ok(i64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn bytes(&mut self) -> Result<Vec<u8>, String> {
        let n = self.u32()? as usize;
        Ok(self.take(n)?.to_vec())
    }
    fn text(&mut self) -> Result<String, String> {
        Ok(String::from_utf8_lossy(&self.bytes()?).into_owned())
    }

    fn column(&mut self, known: &Known) -> Result<Column, String> {
        let (name, native) = (self.text()?, self.text()?);
        let (code, size, scale) = (self.u32()? as i32, self.u32()? as i32, self.u32()? as i32);
        let nullable = self.u8()? != 0;
        let map = mapping(known.dialect, &native, code, size, scale);
        Ok(match lower(&name, known.uppercase) {
            Some(folded) => Column { name: folded, real: Some(name), native, nullable, pk: None, map },
            None => Column { name, real: None, native, nullable, pk: None, map },
        })
    }

    fn value(&mut self, ty: ColType) -> Result<Value, String> {
        if self.u8()? == 0 {
            return Ok(Value::Null);
        }
        Ok(match ty {
            ColType::Float32 | ColType::Float64 => Value::Float(f64::from_bits(self.i64()? as u64)),
            ColType::Text | ColType::Decimal(..) => Value::Text(self.text()?),
            ColType::Binary => Value::Bytes(self.bytes()?),
            _ => Value::Int(self.i64()?),
        })
    }
}
