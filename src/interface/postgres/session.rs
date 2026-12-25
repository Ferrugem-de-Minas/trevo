//! One client: its engine, its transaction, its cursors and its settings.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::ParamValues;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::LogicalPlan;
use futures::channel::oneshot;
use futures::{Stream, StreamExt};
use pgwire::api::portal::{Format, Portal};
use pgwire::api::results::{FieldInfo, QueryResponse, Response, Tag};
use pgwire::api::{ClientInfo, ConnectionHandle, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;
use pgwire::messages::response::TransactionStatus;

use super::catalog::Catalog;
use super::settings::Settings;
use super::statements::{self, Command};
use super::{values, Shared};
use crate::application::engine::{message, Allow, Engine, Options, Outcome};
use crate::domain::types::ColType;

pub fn failure(code: &str, text: impl Into<String>) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new("ERROR".into(), code.into(), text.into())))
}

/// An error of the engine, with the code that says the most about it.
fn refused(text: String) -> PgWireError {
    let has = |part: &str| text.contains(part);
    let code = if has("sql parser error") || has("ParserError") || has("there is no statement") {
        "42601"
    } else if has("is read-only") || has("only queries are allowed") {
        "25006"
    } else if has("the transaction already failed") {
        "25P02"
    } else if has("changed by somebody else") || has("changed meanwhile") {
        "40001"
    } else if has("table '") && has("not found") {
        "42P01"
    } else if has("No field named") {
        "42703"
    } else if has("UNIQUE constraint failed") || has("duplicate key") || has("Duplicate entry") {
        "23505"
    } else if has("isn't supported") || has("aren't supported") || has("not supported") {
        "0A000"
    } else {
        "XX000"
    };
    failure(code, text)
}

/// The columns of a result, as each of the two engines gives them.
#[derive(Debug, Clone)]
pub enum Columns {
    Engine(Vec<(String, ColType)>),
    Catalog(SchemaRef),
}

impl Columns {
    fn of(schema: &SchemaRef) -> Self {
        Self::Engine(schema.fields().iter().map(|f| (f.name().clone(), ColType::from_arrow(f.data_type()))).collect())
    }

    pub fn fields(&self, format: &Format) -> PgWireResult<Vec<FieldInfo>> {
        match self {
            Columns::Engine(all) => Ok(all
                .iter()
                .enumerate()
                .map(|(i, (name, ty))| {
                    let (size, modifier) = values::size(*ty);
                    FieldInfo::new(name.clone(), None, None, values::wire_type(*ty), format.format_for(i))
                        .with_type_size(size)
                        .with_type_modifier(modifier)
                })
                .collect()),
            Columns::Catalog(schema) => arrow_pg::datatypes::arrow_schema_to_pg_fields(schema, format, None),
        }
    }
}

#[derive(Clone, Default)]
enum Work {
    #[default]
    Engine,
    Catalog(LogicalPlan),
    Command(Command),
}

/// A statement that is ready to run.
#[derive(Clone, Default)]
pub struct Prepared {
    sql: String,
    work: Work,
    pub params: Vec<Type>,
    pub columns: Option<Columns>,
}

impl Prepared {
    pub fn ends(&self) -> bool {
        matches!(self.work, Work::Command(Command::Commit | Command::Rollback))
    }

    /// Whether it may run after an error in the transaction.
    pub fn mends(&self) -> bool {
        self.ends() || matches!(self.work, Work::Command(Command::RollbackTo(_)))
    }
}

struct Cursor {
    columns: Columns,
    rows: SendableRecordBatchStream,
    /// Read, and not asked for yet.
    left: Option<RecordBatch>,
    hold: bool,
}

pub struct Session {
    shared: Arc<Shared>,
    pub settings: Arc<Settings>,
    engine: tokio::sync::Mutex<Option<Arc<Engine>>>,
    cursors: tokio::sync::Mutex<HashMap<String, Cursor>>,
    catalog: tokio::sync::Mutex<Option<Arc<Catalog>>>,
    /// The changes of the transaction, and how many there were at each savepoint.
    marks: Mutex<Marks>,
    /// ROLLBACK TO took the transaction out of its error.
    mended: AtomicBool,
    /// Where a request to cancel arrives.
    handle: OnceLock<Arc<ConnectionHandle>>,
}

#[derive(Default)]
struct Marks {
    changes: u64,
    points: Vec<(String, u64)>,
}

type Stop = Option<oneshot::Receiver<()>>;

/// Until the client gives up or the time is over.
async fn stopped(stop: Stop, limit: Option<Duration>) -> PgWireError {
    let given_up = async {
        // The other side is dropped when the next statement begins.
        let asked = match stop {
            Some(stop) => stop.await.is_ok(),
            None => false,
        };
        if !asked {
            std::future::pending::<()>().await;
        }
    };
    let late = async {
        match limit {
            Some(limit) => tokio::time::sleep(limit).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        _ = given_up => PgWireError::QueryCanceled,
        _ = late => failure("57014", "canceling statement due to statement timeout"),
    }
}

/// Rows that stop when `stop` says so.
fn until(rows: impl Stream<Item = PgWireResult<DataRow>> + Send + 'static, stop: Stop, limit: Option<Duration>) -> Rows {
    let stop = Box::pin(stopped(stop, limit));
    Box::pin(futures::stream::unfold(Some((Box::pin(rows), stop)), |state| async move {
        let (mut rows, mut stop) = state?;
        tokio::select! {
            biased;
            why = &mut stop => Some((Err(why), None)),
            row = rows.next() => row.map(|row| {
                let next = row.is_ok().then_some((rows, stop));
                (row, next)
            }),
        }
    }))
}

type Rows = std::pin::Pin<Box<dyn Stream<Item = PgWireResult<DataRow>> + Send>>;

fn encoded(columns: &Columns, fields: &Arc<Vec<FieldInfo>>, batch: RecordBatch) -> Vec<PgWireResult<DataRow>> {
    match columns {
        Columns::Engine(all) => {
            let kinds: Vec<_> = all.iter().zip(fields.iter()).map(|((_, ty), field)| (*ty, field.format())).collect();
            match values::encode(&batch, &kinds) {
                Ok(rows) => rows.into_iter().map(Ok).collect(),
                Err(e) => vec![Err(refused(e))],
            }
        }
        Columns::Catalog(_) => arrow_pg::datatypes::encode_recordbatch(fields.clone(), batch).collect(),
    }
}

/// Rows per page, so that a client that reads slowly doesn't make them all wait in memory.
const PAGE: usize = 1024;

fn rows(columns: Columns, fields: Arc<Vec<FieldInfo>>, stream: SendableRecordBatchStream) -> Rows {
    let pages = stream.flat_map(move |batch| {
        let (columns, fields) = (columns.clone(), fields.clone());
        let pages: Rows = match batch {
            Err(e) => Box::pin(futures::stream::iter([Err(refused(message(e)))])),
            Ok(batch) => {
                let starts = (0..batch.num_rows()).step_by(PAGE);
                Box::pin(futures::stream::iter(starts).flat_map(move |start| {
                    let page = batch.slice(start, PAGE.min(batch.num_rows() - start));
                    futures::stream::iter(encoded(&columns, &fields, page))
                }))
            }
        };
        pages
    });
    Box::pin(pages)
}

impl Session {
    pub fn new(shared: Arc<Shared>) -> Self {
        Self {
            shared,
            settings: Arc::default(),
            engine: Default::default(),
            cursors: Default::default(),
            catalog: Default::default(),
            marks: Mutex::default(),
            mended: AtomicBool::new(false),
            handle: OnceLock::new(),
        }
    }

    async fn engine(&self) -> PgWireResult<Arc<Engine>> {
        let mut slot = self.engine.lock().await;
        if let Some(engine) = slot.as_ref() {
            return Ok(engine.clone());
        }
        let engine = self.shared.engine().await.map_err(|e| failure("08006", e))?;
        *slot = Some(engine.clone());
        Ok(engine)
    }

    /// pgwire only stops a statement before its first row, and even a COMMIT. Here `run` takes
    /// care of it, so pgwire gets a handle that nobody else knows.
    pub fn adopt(&self, client: &impl ClientInfo) {
        if self.handle.get().is_none() {
            if let Some(handle) = client.session_extensions().get::<Arc<ConnectionHandle>>() {
                let _ = self.handle.set(handle.as_ref().clone());
                client.session_extensions().insert(Arc::new(ConnectionHandle::new()));
            }
        }
    }

    /// Whether the transaction just got out of its error.
    pub fn mended(&self) -> bool {
        self.mended.swap(false, Ordering::SeqCst)
    }

    pub async fn cursor(&self, name: &str) -> Option<Columns> {
        self.cursors.lock().await.get(name).map(|cursor| cursor.columns.clone())
    }

    /// The client is gone. What it didn't save is undone.
    pub async fn close(&self) {
        self.cursors.lock().await.clear();
        if let Some(engine) = self.engine.lock().await.take() {
            self.shared.give_back(engine).await;
        }
    }

    async fn catalog(&self, engine: &Engine) -> PgWireResult<Arc<Catalog>> {
        let members = engine.members.all();
        let mut slot = self.catalog.lock().await;
        if let Some(catalog) = slot.as_ref().filter(|c| c.is_of(&members)) {
            return Ok(catalog.clone());
        }
        let made = Catalog::new(members, &self.shared.user, self.settings.clone()).await.map_err(refused)?;
        Ok(slot.insert(Arc::new(made)).clone())
    }

    /// What a statement takes and gives, before it runs.
    pub async fn prepare(&self, sql: &str, given: &[Option<Type>]) -> PgWireResult<Prepared> {
        let ready = |work, params, columns| Prepared { sql: sql.into(), work, params, columns };
        if let Some(command) = statements::command(sql).map_err(refused)? {
            let columns = match &command {
                Command::Show(name) => Some(Columns::Engine(vec![(name.clone(), ColType::Text)])),
                Command::Fetch { name, .. } => match self.cursor(name).await {
                    Some(columns) => Some(columns),
                    None => return Err(failure("34000", format!("there is no cursor {name}"))),
                },
                _ => None,
            };
            // DECLARE is the only one where they could be, and it runs its query at once.
            return Ok(ready(Work::Command(command), vec![], columns));
        }
        let engine = self.engine().await?;
        let own = |table: &str| engine.members.all().iter().any(|m| m.tables.iter().flatten().any(|t| t.name == table));
        if statements::about_catalog(sql, own).map_err(|e| failure("0A000", e))? {
            let plan = self.catalog(&engine).await?.plan(sql).await.map_err(refused)?;
            let types = plan.get_parameter_types().map_err(|e| refused(message(e)))?;
            let count = types.keys().filter_map(|n| n.strip_prefix('$')?.parse::<usize>().ok()).max().unwrap_or(0);
            let params = (0..count.max(given.len())).map(|i| {
                let told = given.get(i).cloned().flatten().filter(|t| *t != Type::UNKNOWN);
                let found = || types.get(&format!("${}", i + 1)).cloned().flatten();
                told.or_else(|| arrow_pg::datatypes::into_pg_type(&found()?).ok()).unwrap_or(Type::TEXT)
            });
            let params = params.collect();
            let columns = Columns::Catalog(Arc::new(plan.schema().as_arrow().clone()));
            return Ok(ready(Work::Catalog(plan), params, Some(columns)));
        }
        let types = given.iter().map(|ty| ty.as_ref().map_or(Ok(None), values::engine_type));
        let types = types.collect::<Result<Vec<_>, _>>().map_err(|e| failure("0A000", e))?;
        let outline = engine.outline(sql, &types).await.map_err(refused)?;
        let params = outline.params.iter().enumerate().map(|(i, ty)| {
            let told = given.get(i).cloned().flatten().filter(|t| *t != Type::UNKNOWN);
            told.unwrap_or_else(|| values::wire_type(*ty))
        });
        Ok(ready(Work::Engine, params.collect(), outline.columns.as_ref().map(Columns::of)))
    }

    /// `status` is the one of the transaction. `portal` has the parameters and the format of the result.
    pub async fn run(&self, portal: &Portal<Prepared>, prepared: &Prepared, status: TransactionStatus) -> PgWireResult<Response> {
        let limit = self.settings.timeout();
        let stop = async || match self.handle.get() {
            Some(handle) => Some(handle.start_query().await),
            None => None,
        };
        if let Work::Command(command) = &prepared.work {
            // The end of a transaction is never left halfway.
            return match command {
                Command::Declare { .. } | Command::Fetch { .. } => tokio::select! {
                    result = self.command(command, portal, status) => result,
                    why = stopped(stop().await, limit) => Err(why),
                },
                _ => self.command(command, portal, status).await,
            };
        }
        if status == TransactionStatus::Error {
            return Err(aborted());
        }
        let work = async {
            match self.start(portal, prepared).await? {
                Started::Rows(columns, stream) => Ok(Ok((columns, stream))),
                Started::Changed(count) => Ok(Err(count)),
            }
        };
        let verb = statements::verb(&prepared.sql);
        // Before it runs, because one that is interrupted may have changed something.
        let changes = !matches!(verb.as_str(), "SELECT" | "VALUES" | "EXPLAIN");
        self.marks.lock().unwrap().changes += changes as u64;
        let done = tokio::select! {
            biased;
            why = stopped(stop().await, limit) => Err(why),
            done = work => {
                // The engine undoes a statement that fails.
                self.marks.lock().unwrap().changes -= (changes && done.is_err()) as u64;
                done
            }
        };
        if verb == "EXECUTE" {
            self.shared.tables_changed();
        }
        match done? {
            Err(count) => Ok(Response::Execution(match verb.as_str() {
                "INSERT" => Tag::new("INSERT").with_oid(0).with_rows(count as usize),
                "UPDATE" | "DELETE" | "MERGE" => Tag::new(&verb).with_rows(count as usize),
                "EXECUTE" => Tag::new("EXECUTE"),
                _ => Tag::new("SET"),
            })),
            Ok((columns, stream)) => {
                let fields = Arc::new(columns.fields(&portal.result_column_format)?);
                let rows = until(rows(columns, fields.clone(), stream), stop().await, limit);
                let mut response = QueryResponse::new(fields, rows);
                response.set_command_tag(match verb.as_str() {
                    "INSERT" => "INSERT 0",
                    "UPDATE" => "UPDATE",
                    "DELETE" => "DELETE",
                    _ => "SELECT",
                });
                Ok(Response::Query(response))
            }
        }
    }

    async fn start(&self, portal: &Portal<Prepared>, prepared: &Prepared) -> PgWireResult<Started> {
        let engine = self.engine().await?;
        if let Work::Catalog(plan) = &prepared.work {
            let mut plan = plan.clone();
            if !portal.parameters.is_empty() {
                let types: Vec<Option<&Type>> = prepared.params.iter().map(Some).collect();
                let none = vec![None; types.len()];
                let given: ParamValues =
                    arrow_pg::datatypes::df::deserialize_parameters_with_server_types(portal, &none, &types)?;
                plan = plan.with_param_values(given).map_err(|e| refused(message(e)))?;
            }
            let rows = self.catalog(&engine).await?.run(plan).await.map_err(refused)?;
            let columns = Columns::Catalog(rows.schema());
            return Ok(Started::Rows(prepared.columns.clone().unwrap_or(columns), rows));
        }
        let given: &[Option<Bytes>] = &portal.parameters;
        if given.len() != prepared.params.len() {
            let text = format!("the statement has {} parameters and {} were given", prepared.params.len(), given.len());
            return Err(failure("08P01", text));
        }
        let params = given.iter().zip(&prepared.params).enumerate().map(|(i, (value, ty))| {
            let binary = portal.parameter_format.is_binary(i);
            values::decode(value.as_deref(), ty, binary).map_err(|e| failure("22P02", format!("parameter ${}: {e}", i + 1)))
        });
        let allow = if self.settings.read_only() { Allow::Queries } else { Allow::Everything };
        let options = Options { params: params.collect::<PgWireResult<_>>()?, allow, ..Options::default() };
        Ok(match engine.perform(&prepared.sql, options).await.map_err(refused)? {
            Outcome::Changed(count) => Started::Changed(count),
            Outcome::Rows(stream) => {
                let columns = Columns::of(&stream.schema());
                Started::Rows(prepared.columns.clone().unwrap_or(columns), stream)
            }
        })
    }

    async fn command(&self, command: &Command, portal: &Portal<Prepared>, status: TransactionStatus) -> PgWireResult<Response> {
        let failed = status == TransactionStatus::Error;
        if failed && !matches!(command, Command::Commit | Command::Rollback | Command::RollbackTo(_)) {
            return Err(aborted());
        }
        let done = |tag: &str| Ok(Response::Execution(Tag::new(tag)));
        match command {
            Command::Begin(read_only) => {
                self.begin().await?;
                self.settings.begin(*read_only);
                Ok(Response::TransactionStart(Tag::new("BEGIN")))
            }
            Command::Commit | Command::Rollback => {
                let save = *command == Command::Commit && !failed;
                self.end(save).await?;
                Ok(Response::TransactionEnd(Tag::new(if save { "COMMIT" } else { "ROLLBACK" })))
            }
            Command::Savepoint(name) => {
                if status == TransactionStatus::Idle {
                    return Err(failure("25P01", "SAVEPOINT can only be used in transaction blocks"));
                }
                let mut marks = self.marks.lock().unwrap();
                let changes = marks.changes;
                marks.points.push((name.clone(), changes));
                done("SAVEPOINT")
            }
            Command::Release(name) => {
                let mut marks = self.marks.lock().unwrap();
                let at = marks.points.iter().rposition(|(n, _)| n == name).ok_or_else(|| no_savepoint(name))?;
                marks.points.truncate(at);
                done("RELEASE")
            }
            Command::RollbackTo(name) => {
                let mut marks = self.marks.lock().unwrap();
                let at = marks.points.iter().rposition(|(n, _)| n == name).ok_or_else(|| no_savepoint(name))?;
                if marks.points[at].1 != marks.changes {
                    let text = "something was changed after this savepoint, and Trevo can only undo the whole transaction";
                    return Err(failure("0A000", text));
                }
                marks.points.truncate(at + 1);
                self.mended.store(true, Ordering::SeqCst);
                done("ROLLBACK")
            }
            Command::Access(read_only) => {
                if status == TransactionStatus::Transaction {
                    self.settings.begin(*read_only);
                }
                done("SET")
            }
            Command::Set { name, value, local } => {
                // Outside a transaction it would last nothing, as there.
                if !*local || status == TransactionStatus::Transaction {
                    self.set(name, value, *local).await?;
                }
                done("SET")
            }
            Command::Reset(name) => {
                self.settings.reset(name.as_deref());
                if name.as_deref().is_none_or(|n| n == "search_path") {
                    self.look_in("public").await?;
                }
                done("RESET")
            }
            Command::DiscardAll => {
                if status != TransactionStatus::Idle {
                    return Err(failure("25001", "DISCARD ALL cannot run inside a transaction block"));
                }
                self.cursors.lock().await.clear();
                self.settings.reset(None);
                let engine = self.engine.lock().await.clone();
                if let Some(engine) = engine {
                    engine.reset().await.map_err(refused)?;
                }
                done("DISCARD ALL")
            }
            Command::Nothing(tag) => done(tag),
            Command::Close(name) => {
                let mut cursors = self.cursors.lock().await;
                match name {
                    None => cursors.clear(),
                    Some(name) => {
                        cursors.remove(name).ok_or_else(|| failure("34000", format!("there is no cursor {name}")))?;
                    }
                }
                done(if name.is_none() { "CLOSE CURSOR ALL" } else { "CLOSE CURSOR" })
            }
            Command::Show(name) => {
                let value = self.settings.show(name).map_err(|e| failure("42704", e))?;
                let columns = Columns::Engine(vec![(name.clone(), ColType::Text)]);
                let batch = RecordBatch::try_from_iter([(
                    name.as_str(),
                    Arc::new(datafusion::arrow::array::StringArray::from(vec![value])) as datafusion::arrow::array::ArrayRef,
                )]);
                let batch = batch.map_err(|e| refused(e.to_string()))?;
                Ok(self.answer(columns, vec![batch], portal, "SHOW")?)
            }
            Command::Declare { name, query, hold } => self.declare(name, query, *hold, status).await,
            Command::Fetch { name, count } => self.fetch(name, *count, portal).await,
        }
    }

    fn answer(
        &self,
        columns: Columns,
        batches: Vec<RecordBatch>,
        portal: &Portal<Prepared>,
        tag: &str,
    ) -> PgWireResult<Response> {
        let fields = Arc::new(columns.fields(&portal.result_column_format)?);
        let rows: Vec<_> = batches.into_iter().flat_map(|batch| encoded(&columns, &fields, batch)).collect();
        let mut response = QueryResponse::new(fields, futures::stream::iter(rows));
        response.set_command_tag(tag);
        Ok(Response::Query(response))
    }

    pub async fn begin(&self) -> PgWireResult<()> {
        self.engine().await?.run("begin", vec![], None).await.map(|_| ()).map_err(refused)
    }

    pub async fn end(&self, save: bool) -> PgWireResult<()> {
        self.cursors.lock().await.retain(|_, cursor| cursor.hold);
        *self.marks.lock().unwrap() = Marks::default();
        self.settings.end();
        let engine = self.engine.lock().await.clone();
        match engine {
            Some(engine) => engine.end(save).await.map_err(refused),
            None => Ok(()),
        }
    }

    async fn set(&self, name: &str, value: &str, local: bool) -> PgWireResult<()> {
        if matches!(name, "run_at_source" | "explain_seconds") {
            let sql = format!("set {name} = {value}");
            return self.engine().await?.run(&sql, vec![], None).await.map(|_| ()).map_err(refused);
        }
        if matches!(name, "role" | "session_authorization") {
            return Err(failure("0A000", "Trevo has only one user"));
        }
        let code = if self.settings.show(name).is_err() { "42704" } else { "22023" };
        self.settings.set(name, value, local).map_err(|e| failure(code, e))?;
        if name == "search_path" {
            self.look_in(value).await?;
        }
        Ok(())
    }

    /// The first of the schemas that exists, as a source or as one of its schemas.
    async fn look_in(&self, path: &str) -> PgWireResult<()> {
        let engine = self.engine().await?;
        let names: Vec<&str> = path.split(',').map(|p| p.trim().trim_matches(['"', '\''])).collect();
        for name in names {
            if engine.members.get(name).is_some() {
                engine.set_default(Some(String::new()), Some(name.into()));
                return Ok(());
            }
            if let Some((source, schema)) = engine.members.split(name) {
                engine.set_default(Some(source.into()), Some(schema.into()));
                return Ok(());
            }
        }
        engine.set_default(Some(String::new()), Some(String::new()));
        Ok(())
    }

    async fn declare(&self, name: &str, query: &str, hold: bool, status: TransactionStatus) -> PgWireResult<Response> {
        if !hold && status == TransactionStatus::Idle {
            return Err(failure("25P01", "DECLARE CURSOR can only be used in transaction blocks"));
        }
        if self.cursors.lock().await.contains_key(name) {
            return Err(failure("42P03", format!("the cursor {name} already exists")));
        }
        if statements::command(query).map_err(refused)?.is_some() {
            return Err(failure("42601", "a cursor needs a query"));
        }
        let prepared = self.prepare(query, &[]).await?;
        let portal = Portal::default();
        let Started::Rows(columns, rows) = self.start(&portal, &prepared).await? else {
            return Err(failure("42601", "a cursor needs a query"));
        };
        self.cursors.lock().await.insert(name.into(), Cursor { columns, rows, left: None, hold });
        Ok(Response::Execution(Tag::new("DECLARE CURSOR")))
    }

    async fn fetch(&self, name: &str, count: Option<usize>, portal: &Portal<Prepared>) -> PgWireResult<Response> {
        // It leaves the map while it is read: if that is interrupted, rows would be missing later.
        let missing = || failure("34000", format!("there is no cursor {name}"));
        let mut cursor = self.cursors.lock().await.remove(name).ok_or_else(missing)?;
        let mut wanted = count.unwrap_or(usize::MAX);
        let mut batches = vec![];
        while wanted > 0 {
            let batch = match cursor.left.take() {
                Some(batch) => batch,
                None => match cursor.rows.next().await {
                    Some(batch) => batch.map_err(|e| refused(message(e)))?,
                    None => break,
                },
            };
            let taken = batch.num_rows().min(wanted);
            if taken < batch.num_rows() {
                cursor.left = Some(batch.slice(taken, batch.num_rows() - taken));
            }
            wanted -= taken;
            batches.push(batch.slice(0, taken));
        }
        let columns = cursor.columns.clone();
        self.cursors.lock().await.insert(name.into(), cursor);
        self.answer(columns, batches, portal, "FETCH")
    }
}

enum Started {
    Rows(Columns, SendableRecordBatchStream),
    Changed(u64),
}

fn no_savepoint(name: &str) -> PgWireError {
    failure("3B001", format!("there is no savepoint {name}"))
}

pub fn aborted() -> PgWireError {
    failure("25P02", "current transaction is aborted, commands ignored until end of transaction block")
}
