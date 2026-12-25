//! Any other database, through its own JDBC driver.
//!
//! The drivers run in a Java process, the bridge (jdbc/src/.../bridge). Each
//! message is a u32 length and a body, big-endian. Request: u32 id, u8
//! operation, arguments. Answer: u32 id, u8 status (0 ok, 1 error), result.
//! Text is a u32 length plus UTF-8.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::process::Stdio;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Mutex, OnceLock};

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{oneshot, OnceCell};

use super::foreign::*;
use super::*;
use crate::application::ports::JdbcSettings;
use crate::application::scan::Scan;
use crate::domain::condition::{Condition, Op};
use crate::domain::json;
use crate::domain::literal::comparable;
use crate::domain::values::{value, Value};
use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::common::ScalarValue;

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
    pub const CALL: u8 = 11;
    pub const READ: u8 = 12;
    pub const MARK: u8 = 13;
    pub const BACK: u8 = 14;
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

    /// Two names and a number from the catalog of the database, or nothing if it refuses.
    async fn remembered(&self, sql: &str) -> Vec<(String, String, u64)> {
        let of = |ty| json::column(String::new(), String::new(), ty, "");
        let (send, mut receive) =
            tokio::sync::mpsc::channel::<datafusion::error::Result<datafusion::arrow::array::RecordBatch>>(4);
        let columns = [of(ColType::Text), of(ColType::Text), of(ColType::Int64)];
        let mut found = vec![];
        let reading = async {
            while let Some(Ok(batch)) = receive.recv().await {
                for row in 0..batch.num_rows() {
                    let cell = |i: usize| value(batch.column(i).as_ref(), row, columns[i].ty());
                    if let (Value::Text(a), Value::Text(b), Value::Int(n)) = (cell(0), cell(1), cell(2)) {
                        found.push((a, b, n.max(0) as u64));
                    }
                }
            }
        };
        let (_, _) = futures::future::join(self.stream(sql, &columns, send), reading).await;
        found
    }

    async fn call(&self, operation: u8, args: impl Fn(&mut Vec<u8>)) -> Answer {
        let mut message = self.open().await?.handle.to_be_bytes().to_vec();
        args(&mut message);
        self.bridge.call(operation, &message).await.map_err(|e| self.discreet(e))
    }
}

/// Far from the numbers that the bridge gives to transactions.
static NEXT_CURSOR: AtomicU32 = AtomicU32::new(1 << 31);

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

    async fn prepare(&self) -> Result<(), String> {
        self.open().await.map(|_| ())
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
            // The key alone is all that a list may look for in Cassandra.
            if q == Dialect::Cassandra && columns.iter().filter(|c| c.pk.is_some()).count() == 1 {
                columns
                    .iter_mut()
                    .filter(|c| c.pk.is_some() && c.map.filter != Filter::No)
                    .for_each(|c| c.map.key = Key::plain());
            }
            let table = table(&tables, q, known.uppercase, schema, name, is_view, columns);
            tables.push(table);
        }
        // Without this the query planner is blind, but still works.
        let sizes = self.remembered(match known.dialect {
            Dialect::Oracle => "select owner, table_name, num_rows from all_tables where num_rows is not null",
            Dialect::SqlServer => {
                "select s.name, t.name, sum(p.rows) from sys.tables t join sys.schemas s on s.schema_id = t.schema_id
                 join sys.partitions p on p.object_id = t.object_id and p.index_id in (0, 1) group by s.name, t.name"
            }
            Dialect::Ansi(Ansi::Db2) => "select rtrim(tabschema), tabname, card from syscat.tables where card >= 0",
            _ => return Ok(tables),
        });
        let q = known.dialect;
        for (schema, name, rows) in sizes.await {
            let relation = format!("{}.{}", q.quote(&schema), q.quote(&name));
            let table = tables.iter_mut().find(|t| t.relation.as_ref() == Some(&relation));
            table.into_iter().for_each(|t| t.rows = Some(rows));
        }
        Ok(tables)
    }

    async fn distinct(&self, table: &Table) -> BTreeMap<String, u64> {
        let Some(known) = self.known.get() else { return BTreeMap::new() };
        let relation = table.relation.clone().unwrap_or_default().replace('\'', "''");
        // The catalog knows schema and table by their own names, which only `relation` has.
        let same = |schema: &str, name: &str| format!("'{relation}' = '\"' || {schema} || '\".\"' || {name} || '\"'");
        let sql = match known.dialect {
            Dialect::Oracle => format!(
                "select column_name, column_name, num_distinct from all_tab_col_statistics where num_distinct > 0 and {}",
                same("owner", "table_name")
            ),
            Dialect::Ansi(Ansi::Db2) => {
                format!("select colname, colname, colcard from syscat.columns where colcard > 0 and {}", same("rtrim(tabschema)", "tabname"))
            }
            Dialect::SqlServer => format!(
                "select c.name, c.name, cast(max(h.n) as bigint) from sys.stats s
                 join sys.stats_columns k on k.object_id = s.object_id and k.stats_id = s.stats_id and k.stats_column_id = 1
                 join sys.columns c on c.object_id = s.object_id and c.column_id = k.column_id
                 cross apply (select sum(distinct_range_rows) + count(*) n from sys.dm_db_stats_histogram(s.object_id, s.stats_id)) h
                 where s.object_id = object_id('{relation}') and h.n > 0 group by c.name"
            ),
            _ => return BTreeMap::new(),
        };
        self.remembered(&sql).await.into_iter().map(|(name, _, n)| (name, n)).collect()
    }

    async fn describe(&self, sql: &str) -> Result<Vec<Column>, String> {
        let known = self.open().await?;
        let answer = self.call(op::DESCRIBE, |out| put(out, sql)).await?;
        let mut r = In(&answer);
        let mut columns = (0..r.u32()?).map(|_| r.column(known)).collect::<Result<Vec<_>, _>>()?;
        unique(&mut columns);
        Ok(columns)
    }

    fn request(&self, scan: &Scan) -> String {
        match self.dialect() {
            Dialect::Cassandra => cql(scan),
            dialect => scan.sql(dialect),
        }
    }

    fn subquery(&self, query: &str) -> String {
        match self.dialect() {
            // It has no subqueries. The columns are found by name in the result.
            Dialect::Cassandra => format!("{CQL}{query}"),
            _ => format!("(\n{query}\n) trevo_q"),
        }
    }

    async fn stream(&self, sql: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        // Chosen here, so that a query that has not answered yet can be stopped too.
        let cursor = NEXT_CURSOR.fetch_add(1, Ordering::Relaxed).to_be_bytes();
        self.open().await?;
        let bridge = self.bridge.clone();
        let guard = StopOnDrop(Some(async move {
            let _ = bridge.call(op::CLOSE, &cursor).await;
        }));
        let query = self.call(op::QUERY, |args| {
            args.extend(cursor);
            put_query(args, sql, columns);
            let by_name = self.dialect() == Dialect::Cassandra;
            args.push(by_name as u8);
            for c in columns.iter().filter(|_| by_name) {
                put(args, if c.map.select == "1" { "" } else { c.real.as_ref().unwrap_or(&c.name) });
            }
        });
        if let Err(e) = query.await {
            guard.finished();
            return Err(e);
        }
        loop {
            let page = match self.bridge.call(op::FETCH, &cursor).await {
                Ok(page) => page,
                Err(e) => {
                    guard.finished();
                    return Err(self.discreet(e));
                }
            };
            let (mut batch, more) = In(&page).page(columns)?;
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
        let mut answer = In(&answer);
        let (id, undoes) = (answer.u32()?.to_be_bytes(), answer.u8()? != 0);
        Ok(Box::new(Transaction { id, undoes, bridge: self.bridge.clone(), open: true }))
    }
}

/// Marks a query of the user, which goes as it is.
const CQL: &str = "/* remote */ ";

/// Cassandra only filters by what its keys and `ALLOW FILTERING` permit: one
/// condition per column, and only equalities here.
fn cql(scan: &Scan) -> String {
    let q = Dialect::Cassandra;
    if scan.from.starts_with(CQL) {
        return scan.from.to_string();
    }
    let select = scan.columns.iter().map(|c| match c.ty() {
        // The driver drops the fraction of the second.
        ColType::Time => format!("CAST({0} AS text) AS {0}", c.quoted(q)),
        _ => c.quoted(q),
    });
    let select: Vec<_> = select.collect();
    let select = if select.is_empty() { "*".to_string() } else { select.join(", ") };
    let mut filters: BTreeMap<usize, String> = BTreeMap::new();
    let mut list = None;
    let mut waiting = scan.conditions();
    while let Some(condition) = waiting.pop() {
        let constant = |i: usize, v: &ScalarValue| {
            let ty = scan.columns[i].ty();
            let plain = matches!(ty, ColType::Text | ColType::Int32 | ColType::Int64 | ColType::Bool);
            let known = scan.columns[i].map.filter != Filter::No && plain;
            known.then(|| comparable(v, ty, q)).flatten()
        };
        match condition {
            Condition::And(all) => waiting.extend(all),
            Condition::Compare(i, Op::Eq, v) => {
                if let Some(v) = constant(i, &v) {
                    filters.entry(i).or_insert_with(|| format!("{} = {v}", scan.columns[i].quoted(q)));
                }
            }
            // A list only works for the key, and alone.
            Condition::In(i, values) if scan.columns[i].map.key.is_some() && values.len() <= 1000 => {
                let values: Option<Vec<_>> = values.iter().map(|v| constant(i, v)).collect();
                list = values.map(|v| format!("{} IN ({})", scan.columns[i].quoted(q), v.join(", ")));
            }
            _ => {}
        }
    }
    let mut cql = format!("SELECT {select} FROM {}", scan.from);
    if let Some(list) = list.filter(|_| filters.is_empty()) {
        cql.push_str(&format!(" WHERE {list}"));
    } else if !filters.is_empty() {
        cql.push_str(&format!(" WHERE {}", filters.into_values().collect::<Vec<_>>().join(" AND ")));
    }
    if let Some(n) = scan.limit {
        cql.push_str(&format!(" LIMIT {n}"));
    }
    if cql.contains(" WHERE ") && !cql.contains(" IN (") {
        cql.push_str(" ALLOW FILTERING");
    }
    cql
}

/// A function of the user, written in Java.
pub struct Function {
    settings: JavaFunction,
    bridge: Arc<Bridge>,
}

impl Function {
    pub fn new(settings: JavaFunction, bridge: Arc<Bridge>) -> Self {
        Self { settings, bridge }
    }
}

#[async_trait]
impl Callable for Function {
    async fn call(
        &self,
        arguments: &[(ColType, ArrayRef)],
        groups: Option<&[Range<usize>]>,
        rows: usize,
    ) -> Result<ArrayRef, String> {
        let f = &self.settings;
        let mut args = vec![];
        put(&mut args, &f.class);
        args.extend((f.jars.len() as u32).to_be_bytes());
        f.jars.iter().for_each(|j| put(&mut args, j));
        args.extend([f.aggregate as u8, f.returns.code()]);
        args.extend((rows as u32).to_be_bytes());
        args.extend((arguments.len() as u32).to_be_bytes());
        args.extend(arguments.iter().map(|(ty, _)| ty.code()));
        for row in 0..rows {
            match groups {
                Some(groups) => {
                    let (ty, values) = &arguments[0];
                    args.extend((groups[row].len() as u32).to_be_bytes());
                    groups[row].clone().for_each(|i| put_value(&mut args, value(values.as_ref(), i, *ty)));
                }
                None => arguments.iter().for_each(|(ty, values)| put_value(&mut args, value(values.as_ref(), row, *ty))),
            }
            if args.len() > MAX_CALL {
                return Err(format!("too many values at once for the function {}", f.class));
            }
        }
        let answer = self.bridge.call(op::CALL, &args).await?;
        let mut r = In(&answer);
        let column = json::column("result".into(), "result".into(), f.returns, "");
        let mut batch = BatchBuilder::new(&[column]);
        for _ in 0..rows {
            batch.push(&vec![r.value(f.returns)?])?;
        }
        Ok(batch.finish()?.column(0).clone())
    }
}

/// Half of the memory of the Java process.
const MAX_CALL: usize = 256 * 1024 * 1024;

fn put_value(out: &mut Vec<u8>, value: Value) {
    out.push((value != Value::Null) as u8);
    match value {
        Value::Null => {}
        Value::Int(v) => out.extend(v.to_be_bytes()),
        Value::Float(v) => out.extend(v.to_bits().to_be_bytes()),
        Value::Text(v) => put(out, &v),
        Value::Bytes(v) => {
            out.extend((v.len() as u32).to_be_bytes());
            out.extend(v);
        }
    }
}

struct Transaction {
    id: [u8; 4],
    undoes: bool,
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

    async fn read(&mut self, sql: &str, columns: &[Column]) -> Result<Vec<RecordBatch>, String> {
        let mut args = self.id.to_vec();
        put_query(&mut args, sql, columns);
        // The columns come in the order that was asked.
        args.push(0);
        let cursor = NEXT_CURSOR.fetch_add(1, Ordering::Relaxed).to_be_bytes();
        args.extend(cursor);
        self.bridge.call(op::READ, &args).await?;
        let mut done = Held::default();
        loop {
            let page = self.bridge.call(op::FETCH, &cursor).await?;
            let (mut batch, more) = In(&page).page(columns)?;
            done.push(batch.finish()?)?;
            if !more {
                return Ok(done.batches);
            }
        }
    }

    async fn commit(mut self: Box<Self>) -> Result<(), String> {
        self.open = false;
        self.bridge.call(op::COMMIT, &self.id).await.map(|_| ())
    }

    fn undoes(&self) -> bool {
        self.undoes
    }

    async fn rollback(mut self: Box<Self>) -> Result<(), String> {
        self.open = false;
        self.bridge.call(op::CLOSE, &self.id).await.map(|_| ())
    }

    async fn mark(&mut self) -> Result<bool, String> {
        Ok(In(&self.bridge.call(op::MARK, &self.id).await?).u8()? != 0)
    }

    async fn back(&mut self) -> Result<(), String> {
        self.bridge.call(op::BACK, &self.id).await.map(|_| ())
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

fn put_query(out: &mut Vec<u8>, sql: &str, columns: &[Column]) {
    put(out, sql);
    out.extend((columns.len() as u32).to_be_bytes());
    out.extend(columns.iter().map(|c| c.ty().code()));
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

    /// The next rows, and whether there are more.
    fn page(&mut self, columns: &[Column]) -> Result<(BatchBuilder, bool), String> {
        let mut batch = BatchBuilder::new(columns);
        while self.u8()? != 0 {
            let row = columns.iter().map(|c| self.value(c.ty())).collect::<Result<Vec<_>, _>>()?;
            batch.push(&row)?;
        }
        Ok((batch, self.u8()? != 0))
    }

    fn column(&mut self, known: &Known) -> Result<Column, String> {
        let (name, native) = (self.text()?, self.text()?);
        let (code, size, scale) = (self.u32()? as i32, self.u32()? as i32, self.u32()? as i32);
        let nullable = self.u8()? != 0;
        Ok(column(known.dialect, known.uppercase, name, native, (code, size, scale), nullable))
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
