//! What the JDBC driver and the engine say to each other over stdin and stdout.
//!
//! Every message is a u32 length and a body, big-endian like Java's DataInputStream.
//! Request: u32 id, u8 operation, arguments. Answer: u32 id, u8 status (0 ok, 1 error), result.
//! Text is a u32 length plus UTF-8. The Java side is `Wire.java`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::*;
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::*;
use datafusion::common::ScalarValue;
use datafusion::physical_plan::SendableRecordBatchStream;
use futures::{FutureExt, StreamExt};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, Notify};

use super::setup;
use crate::application::catalog::{HOME, KEPT};
use crate::application::changes::CHANGED;
use crate::application::engine::{message, Allow, Engine, Options, Outcome, Watch};
use crate::application::estimates::Step;
use crate::application::kept::Keeping;
use crate::domain::json;
use crate::domain::types::{ColType, Column, WIDE_DECIMAL};
use crate::domain::values::{parse_decimal, BatchBuilder, Value};
use crate::infrastructure::config::{self, Config};
use crate::infrastructure::sources::Connector;

/// Rows per answer.
const PAGE: usize = 2048;
const MAX_REQUEST: usize = 64 * 1024 * 1024;
const END: u32 = u32::MAX;

mod op {
    pub const OPEN: u8 = 1;
    pub const METADATA: u8 = 2;
    pub const EXECUTE: u8 = 3;
    pub const FETCH: u8 = 4;
    pub const CLOSE: u8 = 5;
    pub const CANCEL: u8 = 6;
    pub const USE: u8 = 7;
    pub const PUT_SOURCE: u8 = 8;
    pub const REMOVE_SOURCE: u8 = 9;
    pub const REFRESH: u8 = 10;
    pub const PUT_TABLE: u8 = 11;
    pub const REMOVE_TABLE: u8 = 12;
    pub const PLAN: u8 = 13;
    pub const PROGRESS: u8 = 14;
    /// As the session was when it opened.
    pub const RESET: u8 = 15;
    /// Writes one more source in a configuration file.
    pub const SAVE_SOURCE: u8 = 16;
    /// How a transaction begins and ends.
    pub const TRANSACTION: u8 = 17;
}

struct Cursor {
    cancel: Notify,
    canceled: std::sync::atomic::AtomicBool,
    stream: tokio::sync::Mutex<Option<Running>>,
    watch: Arc<Watch>,
}

struct Running {
    stream: SendableRecordBatchStream,
    types: Vec<ColType>,
    /// Rows that arrived but didn't fit in the last answer.
    pending: Option<RecordBatch>,
}

impl Cursor {
    async fn or_cancel<T>(&self, work: impl std::future::Future<Output = Result<T, String>>) -> Result<T, String> {
        let canceled = || self.canceled.load(std::sync::atomic::Ordering::SeqCst);
        if canceled() {
            return Err("query canceled".into());
        }
        tokio::select! {
            biased;
            _ = self.cancel.notified() => Err("query canceled".into()),
            r = work => r,
        }
    }
}

#[derive(Default)]
struct Server {
    engine: tokio::sync::RwLock<Option<Arc<Engine>>>,
    cursors: Mutex<HashMap<u32, Arc<Cursor>>>,
    /// Tables that the program is still sending.
    arriving: Mutex<HashMap<String, Keeping>>,
}

/// Serves until the other side closes the input.
pub async fn serve(input: impl AsyncRead + Unpin, mut output: impl AsyncWrite + Unpin + Send + 'static) -> std::io::Result<()> {
    let server = Arc::new(Server::default());
    let (answers, mut queue) = mpsc::channel::<Vec<u8>>(4);
    let writer = tokio::spawn(async move {
        while let Some(answer) = queue.recv().await {
            output.write_u32(answer.len() as u32).await?;
            output.write_all(&answer).await?;
            output.flush().await?;
        }
        std::io::Result::Ok(())
    });
    let mut input = BufReader::new(input);
    let mut running = tokio::task::JoinSet::new();
    // An error here is the end of the input: the program that uses the driver is gone.
    while let Ok(len) = input.read_u32().await {
        if len as usize > MAX_REQUEST {
            break;
        }
        let mut body = vec![0; len as usize];
        if input.read_exact(&mut body).await.is_err() {
            break;
        }
        let mut request = Reader(&body);
        let (Ok(id), Ok(operation)) = (request.u32(), request.u8()) else { break };
        // Registered before the next request is read, so that a cancel always finds it.
        if operation == op::EXECUTE {
            if let Ok(cursor) = Reader(request.0).u32() {
                let fresh =
                    Cursor { cancel: Notify::new(), canceled: false.into(), stream: Default::default(), watch: Arc::default() };
                server.cursors.lock().unwrap().insert(cursor, Arc::new(fresh));
            }
        }
        let rest = request.0.to_vec();
        let (server, answers) = (server.clone(), answers.clone());
        while running.try_join_next().is_some() {}
        running.spawn(async move {
            let work = std::panic::AssertUnwindSafe(server.handle(operation, &rest)).catch_unwind();
            let result = work.await.unwrap_or_else(|_| Err("internal error in the Trevo engine".into()));
            let mut answer = Vec::new();
            put_u32(&mut answer, id);
            match result {
                Ok(body) => {
                    answer.push(0);
                    answer.extend(body);
                }
                Err(e) => {
                    answer.push(1);
                    put_str(&mut answer, &e);
                }
            }
            let _ = answers.send(answer).await;
        });
    }
    // A COMMIT in several databases may be halfway.
    if let Ok(engine) = server.engine().await {
        engine.ledger.quiet().await;
    }
    running.shutdown().await;
    drop((server, answers));
    let _ = writer.await;
    Ok(())
}

impl Server {
    async fn handle(&self, operation: u8, body: &[u8]) -> Result<Vec<u8>, String> {
        let mut r = Reader(body);
        let mut out = vec![];
        match operation {
            op::OPEN => {
                let config = if r.u8()? == 0 {
                    let path = r.str()?;
                    Config::from_toml(&config::read(&path).await?)?
                } else {
                    Config::from_pairs(&r.pairs()?)?
                };
                let engine = Engine::open(&config, Arc::new(Connector::default())).await?;
                let failures: Vec<_> = engine
                    .members
                    .all()
                    .iter()
                    .filter_map(|m| Some(format!("{}: {}", m.name, m.tables.as_ref().err()?)))
                    .collect();
                if !failures.is_empty() && failures.len() == engine.members.all().len() {
                    return Err(format!("no source is available. {}", failures.join(". ")));
                }
                put_u32(&mut out, failures.len() as u32);
                failures.iter().for_each(|f| put_str(&mut out, f));
                put_u32(&mut out, engine.recovered.len() as u32);
                engine.recovered.iter().for_each(|r| put_str(&mut out, r));
                *self.engine.write().await = Some(Arc::new(engine));
            }
            op::METADATA => metadata(&*self.engine().await?, &mut out),
            op::EXECUTE => {
                let cursor = self.cursor(r.u32()?)?;
                let sql = r.str()?;
                let max_rows = r.u32()?;
                let allow = match r.u8()? {
                    0 => Allow::Everything,
                    1 => Allow::Rows,
                    _ => Allow::Queries,
                };
                let run_at_source = r.choice()?;
                let options = Options {
                    params: r.params()?,
                    max_rows: (max_rows > 0).then_some(max_rows as usize),
                    allow,
                    run_at_source,
                    watch: Some(cursor.watch.clone()),
                };
                let engine = self.engine().await?;
                let work = engine.perform(&sql, options);
                match cursor.or_cancel(work).await? {
                    Outcome::Changed(count) => {
                        out.push(1);
                        out.extend((count as i64).to_be_bytes());
                    }
                    Outcome::Rows(stream) => {
                        let schema = stream.schema();
                        // 2 when a change gave them.
                        out.push(if schema.metadata().contains_key(CHANGED) { 2 } else { 0 });
                        let types: Vec<ColType> = schema.fields().iter().map(|f| ColType::from_arrow(f.data_type())).collect();
                        put_u32(&mut out, types.len() as u32);
                        for (field, ty) in schema.fields().iter().zip(&types) {
                            put_str(&mut out, field.name());
                            put_type(&mut out, *ty);
                        }
                        *cursor.stream.lock().await = Some(Running { stream, types, pending: None });
                    }
                }
            }
            op::FETCH => {
                let cursor = self.cursor(r.u32()?)?;
                let mut slot = cursor.stream.lock().await;
                let Some(Running { stream, types, pending }) = slot.as_mut() else {
                    put_u32(&mut out, END);
                    return Ok(out);
                };
                let next = async {
                    loop {
                        if let Some(batch) = pending.take() {
                            if batch.num_rows() > 0 {
                                return Ok(Some(batch));
                            }
                        }
                        match stream.next().await {
                            None => return Ok(None),
                            Some(batch) => *pending = Some(batch.map_err(message)?),
                        }
                    }
                };
                let result = match cursor.or_cancel(next).await {
                    Ok(Some(batch)) => {
                        let page = batch.slice(0, batch.num_rows().min(PAGE));
                        *pending = Some(batch.slice(page.num_rows(), batch.num_rows() - page.num_rows()));
                        encode(&page, types, &mut out)
                    }
                    Ok(None) => {
                        put_u32(&mut out, END);
                        *slot = None;
                        Ok(())
                    }
                    Err(e) => Err(e),
                };
                if result.is_err() {
                    // Dropping the stream is what stops the work, here and in the databases.
                    *slot = None;
                }
                result?;
            }
            op::CLOSE | op::CANCEL => {
                let id = r.u32()?;
                let cursor = match operation {
                    op::CLOSE => self.cursors.lock().unwrap().remove(&id),
                    _ => self.cursors.lock().unwrap().get(&id).cloned(),
                };
                if let Some(cursor) = cursor {
                    cursor.canceled.store(true, std::sync::atomic::Ordering::SeqCst);
                    cursor.cancel.notify_one();
                }
            }
            op::USE => {
                let (catalog, schema) = (r.option()?, r.option()?);
                self.engine().await?.set_default(catalog, schema);
            }
            op::PUT_SOURCE => {
                let name = r.str()?;
                let mut config = Config::from_pairs(&r.pairs()?)?;
                let settings = config.sources.remove(&name).ok_or("the options are of another source")?;
                self.engine().await?.put_source(&name, settings).await?;
            }
            op::REMOVE_SOURCE => out.push(self.engine().await?.remove_source(&r.str()?) as u8),
            op::REFRESH => self.engine().await?.refresh(&r.str()?).await?,
            op::SAVE_SOURCE => {
                let (path, name) = (r.str()?, r.str()?);
                setup::add(&path, &name, &r.pairs()?)?;
            }
            op::RESET => {
                self.arriving.lock().unwrap().clear();
                self.engine().await?.reset().await?;
            }
            op::TRANSACTION => {
                let engine = self.engine().await?;
                match r.u8()? {
                    how @ (0 | 1) => engine.autocommit(how == 1).await?,
                    how => engine.end(how == 2).await?,
                }
            }
            // Its columns, then its rows as many times as needed, then the end.
            op::PUT_TABLE => {
                let name = r.str()?;
                match r.u8()? {
                    0 => {
                        let count = r.u32()?;
                        let columns = (0..count).map(|_| Ok(json::column(r.str()?, String::new(), r.ty()?, "")));
                        let columns = columns.collect::<Result<Vec<_>, String>>()?;
                        let table = Keeping::new(columns)?;
                        self.arriving.lock().unwrap().insert(name, table);
                    }
                    1 => {
                        let mut arriving = self.arriving.lock().unwrap();
                        let table = arriving.get_mut(&name).ok_or("the table was not started")?;
                        let rows = r.rows(&table.columns)?;
                        table.push(&rows)?;
                    }
                    2 => {
                        let arrived = self.arriving.lock().unwrap().remove(&name).ok_or("the table was not started")?;
                        self.engine().await?.put_table(&name, arrived.finish()?);
                    }
                    _ => {
                        self.arriving.lock().unwrap().remove(&name);
                    }
                }
            }
            op::REMOVE_TABLE => out.push(self.engine().await?.remove_table(&r.str()?) as u8),
            op::PLAN => {
                let sql = r.str()?;
                let options = Options { run_at_source: r.choice()?, params: r.params()?, ..Options::default() };
                steps(&self.engine().await?.plan(&sql, options).await?, &mut out);
            }
            op::PROGRESS => steps(&self.cursor(r.u32()?)?.watch.progress(), &mut out),
            _ => return Err(format!("unknown operation {operation}")),
        }
        Ok(out)
    }

    async fn engine(&self) -> Result<Arc<Engine>, String> {
        self.engine.read().await.clone().ok_or_else(|| "the connection is not open".into())
    }

    fn cursor(&self, id: u32) -> Result<Arc<Cursor>, String> {
        self.cursors.lock().unwrap().get(&id).cloned().ok_or_else(|| "the result is already closed".into())
    }
}

fn steps(steps: &[Step], out: &mut Vec<u8>) {
    put_u32(out, steps.len() as u32);
    for step in steps {
        put_u32(out, step.depth as u32);
        put_str(out, &step.name);
        for number in [step.rows, step.cost] {
            out.extend(number.map_or(-1, |n| n as i64).to_be_bytes());
        }
    }
}

fn metadata(engine: &Engine, out: &mut Vec<u8>) {
    let kept = engine.members.all_kept();
    put_u32(out, engine.members.all().len() as u32 + !kept.is_empty() as u32);
    if !kept.is_empty() {
        put_str(out, HOME);
        put_str(out, "Trevo");
        put_str(out, KEPT);
        out.push(false as u8);
        put_u32(out, kept.len() as u32);
        for (name, table) in kept {
            put_table(out, KEPT, &name, false, &table.columns);
        }
    }
    for m in engine.members.all() {
        put_str(out, &m.name);
        put_str(out, &m.source.as_ref().map_or(String::new(), |s| s.product()));
        put_str(out, &m.default_schema());
        out.push(m.writable as u8);
        let tables = m.tables.as_deref().unwrap_or_default();
        put_u32(out, tables.len() as u32);
        for t in tables {
            put_table(out, &t.schema, &t.name, t.is_view, &t.columns);
        }
    }
}

fn put_table(out: &mut Vec<u8>, schema: &str, name: &str, is_view: bool, columns: &[Column]) {
    put_str(out, schema);
    put_str(out, name);
    out.push(is_view as u8);
    put_u32(out, columns.len() as u32);
    for c in columns {
        put_str(out, &c.name);
        put_str(out, &c.native);
        put_type(out, c.ty());
        out.push(c.nullable as u8);
        put_u32(out, c.pk.unwrap_or(0) as u32);
    }
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], String> {
        if n > self.0.len() {
            return Err("truncated request".into());
        }
        let (head, tail) = self.0.split_at(n);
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
    fn str(&mut self) -> Result<String, String> {
        String::from_utf8(self.bytes()?).map_err(|_| "text that is not UTF-8".into())
    }
    fn option(&mut self) -> Result<Option<String>, String> {
        if self.u8()? == 0 {
            Ok(None)
        } else {
            self.str().map(Some)
        }
    }
    fn pairs(&mut self) -> Result<Vec<(String, String)>, String> {
        let count = self.u32()?;
        (0..count).map(|_| Ok((self.str()?, self.str()?))).collect()
    }
    /// 0 for false, 1 for true, 2 for who doesn't care.
    fn choice(&mut self) -> Result<Option<bool>, String> {
        Ok(match self.u8()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        })
    }
    fn params(&mut self) -> Result<Vec<ScalarValue>, String> {
        let count = self.u32()?;
        (0..count).map(|_| self.param()).collect()
    }
    fn ty(&mut self) -> Result<ColType, String> {
        let (code, p, s) = (self.u8()?, self.u8()?, self.u8()? as i8);
        ColType::from_code(code, p, s).ok_or_else(|| format!("unknown type {code}"))
    }
    /// Rows, each value after a byte that says whether it is there.
    fn rows(&mut self, columns: &[Column]) -> Result<RecordBatch, String> {
        let mut batch = BatchBuilder::new(columns);
        for _ in 0..self.u32()? {
            let row = columns.iter().map(|c| {
                if self.u8()? == 0 {
                    return Ok(Value::Null);
                }
                Ok(match c.ty() {
                    ColType::Float32 | ColType::Float64 => Value::Float(f64::from_bits(self.i64()? as u64)),
                    ColType::Decimal(..) | ColType::Text => Value::Text(self.str()?),
                    ColType::Binary => Value::Bytes(self.bytes()?),
                    _ => Value::Int(self.i64()?),
                })
            });
            batch.push(&row.collect::<Result<Vec<Value>, String>>()?)?;
        }
        batch.finish()
    }
    fn param(&mut self) -> Result<ScalarValue, String> {
        Ok(match self.u8()? {
            0 => ScalarValue::Null,
            1 => ScalarValue::Boolean(Some(self.u8()? != 0)),
            4 => ScalarValue::Int64(Some(self.i64()?)),
            6 => ScalarValue::Float64(Some(f64::from_bits(self.i64()? as u64))),
            7 => decimal_param(&self.str()?)?,
            8 => ScalarValue::Date32(Some(self.i64()? as i32)),
            9 => ScalarValue::Time64Microsecond(Some(self.i64()?)),
            10 => ScalarValue::TimestampMicrosecond(Some(self.i64()?), None),
            11 => ScalarValue::TimestampMicrosecond(Some(self.i64()?), Some("UTC".into())),
            12 => ScalarValue::Utf8(Some(self.str()?)),
            13 => ScalarValue::Binary(Some(self.bytes()?)),
            14 => crate::application::moments::parameter(self.i64()?, self.u32()? as i32),
            t => return Err(format!("unknown parameter type {t}")),
        })
    }
}

/// The smallest decimal type that holds the number.
fn decimal_param(text: &str) -> Result<ScalarValue, String> {
    let scale = text.split_once('.').map_or(0, |(_, f)| f.len());
    let digits = text.bytes().filter(u8::is_ascii_digit).count();
    if digits <= 38 {
        let v = parse_decimal(text, 38, scale as i8)?;
        let precision = digits.max(scale).max(1) as u8;
        return Ok(ScalarValue::Decimal128(v.to_i128(), precision, scale as i8));
    }
    let ColType::Decimal(p, s) = WIDE_DECIMAL else { unreachable!() };
    Ok(ScalarValue::Decimal256(Some(parse_decimal(text, p, s)?), p, s))
}

fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend(v.to_be_bytes());
}

fn put_bytes(out: &mut Vec<u8>, v: &[u8]) {
    put_u32(out, v.len() as u32);
    out.extend(v);
}

fn put_str(out: &mut Vec<u8>, v: &str) {
    put_bytes(out, v.as_bytes());
}

fn put_type(out: &mut Vec<u8>, ty: ColType) {
    let (p, s) = if let ColType::Decimal(p, s) = ty { (p, s as u8) } else { (0, 0) };
    out.extend([ty.code(), p, s]);
}

/// u32 rows; then, for each column, one byte per row (1 = NULL) and the values that are not NULL.
fn encode(batch: &RecordBatch, types: &[ColType], out: &mut Vec<u8>) -> Result<(), String> {
    let rows = batch.num_rows();
    put_u32(out, rows as u32);
    let options = CastOptions { safe: false, ..Default::default() };
    for (array, ty) in batch.columns().iter().zip(types) {
        let array = cast_with_options(array, &ty.arrow(), &options).map_err(|e| e.to_string())?;
        out.extend((0..rows).map(|i| array.is_null(i) as u8));
        let valid = (0..rows).filter(|i| array.is_valid(*i));
        macro_rules! fixed {
            ($t:ty) => {{
                let a = array.as_primitive::<$t>();
                valid.for_each(|i| out.extend(a.value(i).to_be_bytes()))
            }};
        }
        match ty {
            ColType::Bool => {
                let a = array.as_boolean();
                valid.for_each(|i| out.push(a.value(i) as u8))
            }
            ColType::Int16 => fixed!(Int16Type),
            ColType::Int32 => fixed!(Int32Type),
            ColType::Int64 => fixed!(Int64Type),
            ColType::Float32 => fixed!(Float32Type),
            ColType::Float64 => fixed!(Float64Type),
            ColType::Date => fixed!(Date32Type),
            ColType::Time => fixed!(Time64MicrosecondType),
            ColType::Timestamp | ColType::TimestampTz => fixed!(TimestampMicrosecondType),
            ColType::Decimal(p, _) if *p <= 38 => {
                let a = array.as_primitive::<Decimal128Type>();
                valid.for_each(|i| put_str(out, &a.value_as_string(i)))
            }
            ColType::Decimal(..) => {
                let a = array.as_primitive::<Decimal256Type>();
                valid.for_each(|i| put_str(out, &a.value_as_string(i)))
            }
            ColType::Text => {
                let a = array.as_string::<i32>();
                valid.for_each(|i| put_str(out, a.value(i)))
            }
            ColType::Binary => {
                let a = array.as_binary::<i32>();
                valid.for_each(|i| put_bytes(out, a.value(i)))
            }
        }
    }
    Ok(())
}
