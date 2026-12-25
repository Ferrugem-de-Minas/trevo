//! A session: the connected sources and the queries over them.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::ScalarValue;
use datafusion::error::DataFusionError;
use datafusion::execution::disk_manager::DiskManagerBuilder;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Volatility};
use datafusion::optimizer::{Analyzer, Optimizer};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{execute_stream, ExecutionPlan, SendableRecordBatchStream};
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use datafusion::sql::parser::Statement;
use futures::{StreamExt, TryStreamExt};

use super::cache::{self, Cache, Kept};
use super::catalog::{Catalogs, Member, Members, RemoteFunction, HOME};
use super::changes::{self, Done};
use super::coalesce;
use super::estimates::{self, Step};
use super::external::{self, External};
use super::federation::RunAtSource;
use super::flags;
use super::floats::Floats;
use super::functions::Functions;
use super::inferred::PushDown;
use super::kept::KeptTable;
use super::labels;
use super::memory::Memory;
use super::merged::Merged;
use super::names::Names;
use super::native::Native;
use super::nested;
use super::overflow;
use super::ports::{Connect, Definition, Settings, Source, SourceSettings};
use super::rewrites::Rewrites;
use super::syntax;
use super::transaction::{Ledger, Transacted};
use super::writes;
use crate::domain::types::ColType;

const ONLY_QUERIES: &str = "this statement changes data, and only queries are allowed here";

/// What a statement may do.
#[derive(Clone, Copy, Default, PartialEq)]
pub enum Allow {
    #[default]
    Everything,
    /// Queries, and changes with RETURNING.
    Rows,
    Queries,
}

/// How to run one statement.
#[derive(Default)]
pub struct Options {
    pub params: Vec<ScalarValue>,
    pub max_rows: Option<usize>,
    pub allow: Allow,
    /// Instead of what the configuration says.
    pub run_at_source: Option<bool>,
    /// Keeps the plan, for whoever wants to know how far it is.
    pub watch: Option<Arc<Watch>>,
}

/// The plan of a query that is running.
#[derive(Default)]
pub struct Watch(Mutex<Option<Arc<dyn ExecutionPlan>>>);

impl Watch {
    pub fn progress(&self) -> Vec<Step> {
        self.0.lock().unwrap().as_ref().map(estimates::progress).unwrap_or_default()
    }
}

struct Contexts {
    usual: SessionContext,
    /// The same, for queries whose joins don't fit in memory.
    spilling: SessionContext,
}

pub struct Engine {
    /// Where a source does what it can by itself.
    at_source: Contexts,
    /// Where Trevo does the joins and the aggregations.
    apart: Contexts,
    run_at_source: AtomicBool,
    /// What the configuration says of the two options that SET changes.
    initial: (bool, u64),
    /// How many seconds EXPLAIN lets each database count.
    counting: AtomicU64,
    pub members: Arc<Members>,
    connector: Arc<dyn Connect>,
    settings: Mutex<BTreeMap<String, SourceSettings>>,
    functions: Functions,
    /// How the databases write the functions of the user.
    translations: BTreeMap<String, BTreeMap<String, String>>,
    cache: Option<Cache>,
    /// What was changed and not saved yet.
    pub ledger: Arc<Ledger>,
    /// What there is to tell about transactions that were interrupted.
    pub recovered: Vec<String>,
}

async fn load(name: &str, settings: &SourceSettings, connector: &dyn Connect, ledger: &Arc<Ledger>) -> Arc<Member> {
    match connector.connect(settings) {
        Ok(source) if settings.writable => read(name, settings, Arc::new(Transacted::new(name, source, ledger.clone()))).await,
        Ok(source) => read(name, settings, source).await,
        Err(e) => Arc::new(Member { name: name.into(), source: None, writable: settings.writable, tables: Err(e) }),
    }
}

async fn read(name: &str, settings: &SourceSettings, source: Arc<dyn Source>) -> Arc<Member> {
    let tables = source.tables().await;
    let tables = tables.map(|t| t.into_iter().filter(|t| settings.shows(t)).map(Arc::new).collect());
    Arc::new(Member { name: name.into(), source: Some(source), writable: settings.writable, tables })
}

impl Engine {
    /// Connects to every source at the same time. One that fails doesn't stop the others.
    pub async fn open(config: &Settings, connector: Arc<dyn Connect>) -> Result<Self, String> {
        let (mut written, mut external) = (BTreeMap::new(), vec![]);
        let mut translations = BTreeMap::new();
        for (name, function) in &config.functions {
            match &function.local {
                Some(Definition::Sql(body)) => {
                    written.insert(name.clone(), body.clone());
                }
                Some(Definition::Java(java)) => {
                    if java.aggregate {
                        written.insert(name.clone(), format!("{}(array_agg($1))", external::groups(name)));
                    }
                    external.push(External::new(name, java.returns, java.aggregate, connector.function(java)));
                }
                None => {}
            }
            if !function.at.is_empty() {
                translations.insert(name.clone(), function.at.clone());
            }
        }
        let mut functions = Functions::new(&written)?;
        // The one of the user wins over one of Trevo with the same name.
        let java = |name: &String| matches!(config.functions[name].local, Some(Definition::Java(_)));
        config.functions.keys().filter(|n| java(n) && !written.contains_key(*n)).for_each(|name| functions.forget(name));
        let members = Arc::new(Members::default());
        let ledger = Ledger::new(connector.journal());
        let loading = config.sources.iter().map(|(name, settings)| load(name, settings, connector.as_ref(), &ledger));
        for member in futures::future::join_all(loading).await {
            members.put(member);
        }
        let writable: Vec<_> = members.all().iter().filter(|m| m.writable).filter_map(|m| m.source.clone()).collect();
        let recovered = ledger.recover(&writable).await;

        let mut session = SessionConfig::new()
            .with_information_schema(true)
            .with_default_catalog_and_schema(HOME, "public")
            .with_create_default_catalog_and_schema(false)
            .with_target_partitions(std::thread::available_parallelism().map_or(4, |n| n.get().min(4)));
        // What a moment with a time zone is shown in. Without it, a cast would lose the zone.
        session.options_mut().execution.time_zone = Some("UTC".parse().map_err(message)?);
        // In `case when a > 1 then a end`, whether the result can be null is worked out twice,
        // and one of the two may know less. That is no reason to refuse the query.
        session.options_mut().execution.skip_physical_aggregate_schema_check = true;
        let options = &mut session.options_mut().optimizer;
        // Joins keep the smaller side whole, and send its keys to the other
        // database. Splitting it in partitions would make that filter untranslatable.
        options.repartition_joins = false;
        options.hash_join_inlist_pushdown_max_distinct_values = estimates::MAX_KEYS;
        options.hash_join_inlist_pushdown_max_size = 1024 * 1024;
        // The files of a sort are read together, with some rows of each in memory. The
        // sorts of a join do that at the same time, so none may open all that would fit.
        let files = DiskManagerBuilder::default().with_max_spill_merge_fan_in((config.memory_limit_mb / 10).max(2));
        let runtime = RuntimeEnvBuilder::new()
            .with_disk_manager_builder(files)
            .with_memory_pool(Arc::new(Memory::new(config.memory_limit_mb.saturating_mul(1024 * 1024))))
            .build_arc()
            .map_err(message)?;
        let state = SessionStateBuilder::new()
            .with_config(session)
            .with_runtime_env(runtime)
            .with_catalog_list(Arc::new(Catalogs(members.clone())))
            .with_default_features()
            .with_query_planner(Arc::new(overflow::Careful));
        let mut state = state;
        state.expr_planners().get_or_insert_with(Vec::new).insert(0, Arc::new(syntax::Plus));
        let mut rules = Analyzer::new().rules;
        rules.insert(0, Arc::new(Floats));
        let mut optimizers = Optimizer::new().rules;
        for rule in optimizers.iter_mut().filter(|rule| rule.name() == "push_down_filter") {
            *rule = Arc::new(PushDown::default());
        }
        rules.push(Arc::new(Rewrites));
        let ctx = SessionContext::new_with_state(state.with_analyzer_rules(rules).with_optimizer_rules(optimizers).build());
        ctx.register_udf(coalesce::function());
        ctx.register_udf(super::moments::function());
        nested::functions().for_each(|f| ctx.register_udf(f));
        ctx.register_udaf(super::texts::function());
        // The name that most databases give to it.
        let variance = datafusion::functions_aggregate::variance::var_samp_udaf();
        ctx.register_udaf(variance.as_ref().clone().with_aliases(["variance"]));
        ctx.register_udtf("remote", Arc::new(RemoteFunction(members.clone())));
        external.into_iter().for_each(|f| ctx.register_udf(f.into()));
        // Hash joins need one side in memory. Sort-merge joins are slower, but go to the disk.
        let mut other = ctx.state();
        let options = other.config_mut().options_mut();
        options.optimizer.prefer_hash_join = false;
        options.optimizer.repartition_joins = true;
        // Two is the least that allows them, and leaves more memory for each sort.
        options.execution.target_partitions = 2;
        options.execution.sort_spill_reservation_bytes =
            options.execution.sort_spill_reservation_bytes.min(config.memory_limit_mb * 1024 * 1024 / 32);
        let at_source = |state: SessionState| {
            let builder = SessionStateBuilder::new_from_existing(state).with_optimizer_rule(Arc::new(RunAtSource));
            SessionContext::new_with_state(builder.build())
        };
        Ok(Self {
            at_source: Contexts { usual: at_source(ctx.state()), spilling: at_source(other.clone()) },
            apart: Contexts { usual: ctx, spilling: SessionContext::new_with_state(other) },
            initial: (config.run_at_source, config.explain.as_secs()),
            run_at_source: config.run_at_source.into(),
            counting: config.explain.as_secs().into(),
            members,
            connector,
            settings: Mutex::new(config.sources.clone()),
            functions,
            translations,
            cache: Cache::new(config.cache),
            ledger,
            recovered,
        })
    }

    /// Adds a source, or connects again to one that already exists.
    pub async fn put_source(&self, name: &str, settings: SourceSettings) -> Result<(), String> {
        if self.ledger.has(name) {
            return Err(format!("source {name} has changes that are not saved; COMMIT or ROLLBACK first"));
        }
        let member = load(name, &settings, self.connector.as_ref(), &self.ledger).await;
        if let Err(e) = &member.tables {
            return Err(format!("source {name}: {e}"));
        }
        self.settings.lock().unwrap().insert(name.into(), settings);
        self.members.put(member);
        self.forget();
        Ok(())
    }

    pub fn remove_source(&self, name: &str) -> bool {
        self.settings.lock().unwrap().remove(name);
        self.forget();
        self.members.remove(name)
    }

    /// Reads the tables of a source again.
    pub async fn refresh(&self, name: &str) -> Result<(), String> {
        let settings = self.settings.lock().unwrap().get(name).cloned();
        let settings = settings.ok_or_else(|| format!("there is no source {name}; the sources are {}", self.members.names()))?;
        let member = match self.members.get(name).and_then(|m| m.source.clone()) {
            Some(source) => read(name, &settings, source).await,
            None => load(name, &settings, self.connector.as_ref(), &self.ledger).await,
        };
        let failure = member.tables.as_ref().err().map(|e| format!("source {name}: {e}"));
        self.members.put(member);
        self.forget();
        failure.map_or(Ok(()), Err)
    }

    /// As the session was when it opened, for the next user of a pool.
    pub async fn reset(&self) -> Result<(), String> {
        self.ledger.rollback().await?;
        self.ledger.autocommit(true).await?;
        self.members.drop_all_kept();
        self.run_at_source.store(self.initial.0, Ordering::Relaxed);
        self.counting.store(self.initial.1, Ordering::Relaxed);
        self.set_default(Some(String::new()), Some(String::new()));
        self.forget();
        Ok(())
    }

    /// Without it, changes wait for `end`.
    pub async fn autocommit(&self, on: bool) -> Result<(), String> {
        let done = self.ledger.autocommit(on).await;
        self.forget();
        done
    }

    /// Saves or undoes the transaction.
    pub async fn end(&self, save: bool) -> Result<(), String> {
        let done = if save { self.ledger.commit().await } else { self.ledger.rollback().await };
        self.forget();
        done
    }

    /// A table that only this session has, by its name alone.
    pub fn put_table(&self, name: &str, table: KeptTable) {
        self.members.keep(name, table);
        self.forget();
    }

    pub fn remove_table(&self, name: &str) -> bool {
        self.forget();
        self.members.drop_kept(name)
    }

    fn forget(&self) {
        if let Some(cache) = &self.cache {
            cache.clear();
        }
    }

    /// Where names without a source are looked up from now on.
    pub fn set_default(&self, catalog: Option<String>, schema: Option<String>) {
        for ctx in [&self.at_source.usual, &self.at_source.spilling, &self.apart.usual, &self.apart.spilling] {
            let state = ctx.state_ref();
            let mut state = state.write();
            let options = &mut state.config_mut().options_mut().catalog;
            if let Some(catalog) = &catalog {
                options.default_catalog = if catalog.is_empty() { HOME.into() } else { catalog.clone() };
            }
            if let Some(schema) = &schema {
                options.default_schema = if schema.is_empty() { "public".into() } else { schema.clone() };
            }
        }
    }

    fn contexts(&self, options: &Options) -> &Contexts {
        match options.run_at_source.unwrap_or_else(|| self.run_at_source.load(Ordering::Relaxed)) {
            true => &self.at_source,
            false => &self.apart,
        }
    }

    /// Runs any statement.
    pub async fn run(&self, sql: &str, params: Vec<ScalarValue>, max_rows: Option<usize>) -> Result<Outcome, String> {
        self.perform(sql, Options { params, max_rows, ..Options::default() }).await
    }

    /// `SET name = value`, for the options that may change while the session is open.
    fn set(&self, name: &str, value: &str) -> Result<(), String> {
        let wrong = || format!("{name} can't be {value}");
        match name {
            "run_at_source" => self.run_at_source.store(value.parse().map_err(|_| wrong())?, Ordering::Relaxed),
            "explain_seconds" => self.counting.store(value.parse().map_err(|_| wrong())?, Ordering::Relaxed),
            _ => return Err(format!("SET only knows run_at_source and explain_seconds, not {name}")),
        }
        Ok(())
    }

    pub async fn perform(&self, sql: &str, options: Options) -> Result<Outcome, String> {
        if let Some((name, value)) = setting(sql) {
            return self.set(&name, &value).map(|()| Outcome::Changed(0));
        }
        if let Some(control) = control(sql) {
            match control {
                Control::Begin => self.ledger.begin().await,
                Control::End(save) => self.end(save).await?,
            }
            return Ok(Outcome::Changed(0));
        }
        if let Some((name, native)) = execute_on(sql) {
            if options.allow != Allow::Everything {
                return Err(ONLY_QUERIES.into());
            }
            return self.execute_on(name, native).await.map(Outcome::Changed);
        }
        let mut statement = syntax::statement(sql)?;
        self.rewrite(&mut statement)?;
        match self.run_statement(sql, statement, options).await.map_err(message)? {
            Outcome::Rows(rows) => Ok(Outcome::Rows(labels::restore(rows))),
            changed => Ok(changed),
        }
    }

    /// Turns what only Trevo understands into SQL that can be planned.
    fn rewrite(&self, statement: &mut Statement) -> Result<(), String> {
        let state = self.apart.usual.state();
        let (catalog, schema) = {
            let c = &state.config_options().catalog;
            (c.default_catalog.clone(), c.default_schema.clone())
        };
        Names { members: &self.members, catalog: &catalog, schema: &schema }.apply(statement)?;
        Merged { members: &self.members, catalog: &catalog, schema: &schema, own: vec![] }.apply(statement)?;
        let known = |name: &str| {
            self.functions.has(name)
                || state.scalar_functions().contains_key(name)
                || state.aggregate_functions().contains_key(name)
                || state.window_functions().contains_key(name)
                || matches!(name, "np" | "unnest" | "grouping" | "struct")
        };
        let translations = &self.translations;
        let mut native = Native { members: &self.members, catalog, schema, translations, known: &known, made: 0 };
        native.apply(statement)?;
        self.functions.apply(statement)?;
        // The definitions of the user may use them too.
        native.apply(statement)?;
        native.check(statement)?;
        syntax::microseconds(statement);
        labels::mark(statement);
        nested::apply(statement);
        Ok(())
    }

    /// What a statement takes and gives, without running it. `given` has the types that are known.
    pub async fn outline(&self, sql: &str, given: &[Option<ColType>]) -> Result<Outline, String> {
        if setting(sql).is_some() || control(sql).is_some() || execute_on(sql).is_some() {
            return Ok(Outline { params: vec![], columns: None });
        }
        let mut statement = syntax::statement(sql)?;
        self.rewrite(&mut statement)?;
        writes::named_columns(&statement).map_err(message)?;
        writes::prepare(&mut statement);
        let count = syntax::parameters(&statement).max(given.len());
        if count > u16::MAX as usize {
            return Err(format!("a statement takes up to {} parameters", u16::MAX));
        }
        let mut types: Vec<Option<ColType>> = given.iter().copied().chain(std::iter::repeat(None)).take(count).collect();
        for (number, ty) in syntax::casts(&statement) {
            if let Some(unknown @ None) = types.get_mut(number.wrapping_sub(1)) {
                *unknown = Some(ty);
            }
        }
        if types.contains(&None) {
            // Without a type in the query either, it is a text.
            let found = self.planned(statement.clone(), &types).await;
            let found = found.map(|(plans, _)| plans).unwrap_or_default();
            let mut inferred = BTreeMap::new();
            for plan in &found {
                let known = plan.get_parameter_types().map_err(message)?;
                inferred.extend(known.into_iter().filter_map(|(name, ty)| Some((name, ColType::from_arrow(&ty?)))));
            }
            for (i, ty) in types.iter_mut().enumerate().filter(|(_, ty)| ty.is_none()) {
                *ty = Some(inferred.get(&format!("${}", i + 1)).copied().unwrap_or(ColType::Text));
            }
        }
        let (_, columns) = self.planned(statement, &types).await?;
        Ok(Outline { params: types.into_iter().flatten().collect(), columns })
    }

    /// The plans that have the parameters of a statement, and the columns of its result.
    async fn planned(
        &self,
        mut statement: Statement,
        types: &[Option<ColType>],
    ) -> Result<(Vec<LogicalPlan>, Option<SchemaRef>), String> {
        let state = self.contexts(&Options::default()).usual.state();
        let examples: Vec<ScalarValue> = types.iter().map(|ty| ty.map_or(syntax::UNKNOWN, syntax::example)).collect();
        syntax::typed(&mut statement, &examples);
        let extra = changes::extra(&mut statement).map_err(message)?;
        let outline = extra.map(|extra| changes::outline(&statement, &extra));
        flags::as_numbers(&state, &mut statement).await;
        let mut plans = vec![state.statement_to_plan(statement).await.map_err(message)?];
        let mut columns = None;
        if !matches!(plans[0], LogicalPlan::Dml(_)) {
            columns = Some(plans[0].schema().as_arrow().clone());
        }
        if let Some(outline) = outline {
            for (sql, gives) in [(outline.conflict, false), (outline.returning, true)] {
                let Some(sql) = sql else { continue };
                let mut statement = syntax::statement(&sql)?;
                labels::mark(&mut statement);
                flags::as_numbers(&state, &mut statement).await;
                let plan = state.statement_to_plan(statement).await.map_err(message)?;
                if gives {
                    columns = Some(plan.schema().as_arrow().clone());
                }
                plans.push(plan);
            }
        }
        Ok((plans, columns.map(|c| Arc::new(labels::without(&c)))))
    }

    async fn run_statement(&self, sql: &str, mut statement: Statement, how: Options) -> Result<Outcome, DataFusionError> {
        let contexts = self.contexts(&how);
        let Options { params, max_rows, allow, watch, .. } = how;
        let options =
            SQLOptions::new().with_allow_ddl(false).with_allow_dml(true).with_allow_copy(false).with_allow_statements(false);
        let named = writes::named_columns(&statement)?;
        writes::prepare(&mut statement);
        if !params.is_empty() {
            syntax::typed(&mut statement, &params);
        }
        if let Some(extra) = changes::extra(&mut statement)? {
            if allow == Allow::Queries || (allow == Allow::Rows && !extra.gives_rows()) {
                return Err(DataFusionError::Plan(ONLY_QUERIES.into()));
            }
            let _turn = self.ledger.turn().await;
            let run = changes::Run { ctx: &contexts.usual, members: &self.members, params };
            let done = run.statement(statement, extra, named).await;
            self.forget();
            return Ok(match done? {
                Done::Changed(count) => Outcome::Changed(count),
                Done::Rows(rows) => Outcome::Rows(rows),
            });
        }
        if allow == Allow::Everything {
            flags::as_numbers(&contexts.usual.state(), &mut statement).await;
        }
        let mut plan = contexts.usual.state().statement_to_plan(statement).await?;
        options.verify_plan(&plan)?;
        let key = self.cache.as_ref().map(|_| {
            let state = contexts.usual.state();
            let c = &state.config_options().catalog;
            format!("{:?}", (&c.default_catalog, &c.default_schema, max_rows, &params, sql))
        });
        if !params.is_empty() {
            plan = plan.with_param_values(params)?;
        }
        if let LogicalPlan::Dml(dml) = &plan {
            if allow != Allow::Everything {
                return Err(DataFusionError::Plan(ONLY_QUERIES.into()));
            }
            let _turn = self.ledger.turn().await;
            let changed = writes::write(&contexts.usual, dml, named).await;
            self.forget();
            return Ok(Outcome::Changed(changed?));
        }
        // EXPLAIN can't be inside another plan, and is short anyway.
        let explain = matches!(plan, LogicalPlan::Explain(_) | LogicalPlan::Analyze(_));
        if let Some(max) = max_rows.filter(|_| !explain) {
            plan = LogicalPlanBuilder::from(plan).limit(0, Some(max))?.build()?;
        }
        // What depends on the moment is never the same result.
        if let LogicalPlan::Explain(e) = &plan {
            return self.explain(contexts, plan.clone(), e.plan.clone()).await.map(Outcome::Rows);
        }
        let steady = !explain && !plan_is_volatile(&plan)?;
        let Some((cache, key)) = self.cache.as_ref().zip(key).filter(|_| steady) else {
            return self.start(contexts, watch, plan).await.map(Outcome::Rows);
        };
        let generation = match cache.get(&key) {
            Ok(kept) => {
                let batches = futures::stream::iter(kept.batches.into_iter().map(Ok));
                return Ok(Outcome::Rows(Box::pin(RecordBatchStreamAdapter::new(kept.schema, batches))));
            }
            Err(generation) => generation,
        };
        let mut rows = self.start(contexts, watch, plan).await?;
        let schema = rows.schema();
        let mut batches = vec![];
        let mut size = 0;
        while let Some(batch) = rows.next().await {
            let batch = batch?;
            size += batch.get_array_memory_size();
            batches.push(batch);
            if size > cache::RESULT_BYTES {
                let all = futures::stream::iter(batches.into_iter().map(Ok)).chain(rows);
                return Ok(Outcome::Rows(Box::pin(RecordBatchStreamAdapter::new(schema, all))));
            }
        }
        cache.put(key, generation, Kept { schema: schema.clone(), batches: batches.clone() });
        let all = futures::stream::iter(batches.into_iter().map(Ok));
        Ok(Outcome::Rows(Box::pin(RecordBatchStreamAdapter::new(schema, all))))
    }

    /// What DataFusion says, plus the sizes that the databases expect.
    async fn explain(
        &self,
        contexts: &Contexts,
        plan: LogicalPlan,
        query: Arc<LogicalPlan>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let rows = self.start(contexts, None, plan).await?;
        let schema = rows.schema();
        let sizes = async {
            let state = contexts.usual.state();
            if matches!(*query, LogicalPlan::Dml(_)) || schema.fields().len() != 2 {
                return None;
            }
            // Without them the explanation is still worth something.
            let physical = state.create_physical_plan(&query).await.ok()?;
            let text = estimates::describe(&estimates::estimate(&physical, self.counting()).await.ok()?);
            let column = |text: &str| Arc::new(StringArray::from(vec![text])) as ArrayRef;
            RecordBatch::try_new(schema.clone(), vec![column("estimate"), column(&text)]).ok()
        };
        let mut all: Vec<RecordBatch> = rows.try_collect().await?;
        all.extend(sizes.await);
        let all = concat_batches(&schema, &all)?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::iter([Ok(all)]))))
    }

    fn counting(&self) -> Duration {
        Duration::from_secs(self.counting.load(Ordering::Relaxed))
    }

    /// The steps of a query, with what EXPLAIN expects of each, without running it.
    pub async fn plan(&self, sql: &str, options: Options) -> Result<Vec<Step>, String> {
        let mut statement = syntax::statement(sql)?;
        self.rewrite(&mut statement)?;
        let state = self.contexts(&options).usual.state();
        let mut plan = state.statement_to_plan(statement).await.map_err(message)?;
        let only = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
        only.verify_plan(&plan).map_err(message)?;
        if !options.params.is_empty() {
            plan = plan.with_param_values(options.params).map_err(message)?;
        }
        let physical = state.create_physical_plan(&plan).await.map_err(message)?;
        estimates::estimate(&physical, self.counting()).await.map_err(message)
    }

    /// Starts a query. If the memory runs out before the first row, starts again
    /// in the way that uses the disk.
    async fn start(
        &self,
        contexts: &Contexts,
        watch: Option<Arc<Watch>>,
        plan: LogicalPlan,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        async fn run(
            ctx: &SessionContext,
            watch: Option<&Watch>,
            plan: LogicalPlan,
        ) -> Result<SendableRecordBatchStream, DataFusionError> {
            let physical = ctx.execute_logical_plan(plan).await?.create_physical_plan().await?;
            if let Some(watch) = watch {
                *watch.0.lock().unwrap() = Some(physical.clone());
            }
            execute_stream(physical, ctx.task_ctx())
        }
        let joins = plan.exists(|p| Ok(matches!(p, LogicalPlan::Join(_))))?;
        let rows = run(&contexts.usual, watch.as_deref(), plan.clone()).await?;
        if !joins {
            return Ok(rows);
        }
        let (schema, spilling) = (rows.schema(), contexts.spilling.clone());
        let attempt = async move {
            let mut rows = rows;
            let first = rows.next().await;
            let rows: SendableRecordBatchStream = match first {
                Some(Err(e)) if matches!(e.find_root(), DataFusionError::ResourcesExhausted(_)) => {
                    drop(rows);
                    run(&spilling, watch.as_deref(), plan).await?
                }
                first => {
                    let schema = rows.schema();
                    Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::iter(first).chain(rows)))
                }
            };
            Ok::<_, DataFusionError>(rows)
        };
        let rows = futures::TryStreamExt::try_flatten(futures::stream::once(attempt));
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }

    /// Runs a query, and only that.
    pub async fn query(
        &self,
        sql: &str,
        params: Vec<ScalarValue>,
        max_rows: Option<usize>,
    ) -> Result<SendableRecordBatchStream, String> {
        match self.perform(sql, Options { params, max_rows, allow: Allow::Queries, ..Options::default() }).await? {
            Outcome::Rows(rows) => Ok(rows),
            Outcome::Changed(_) => Err(ONLY_QUERIES.into()),
        }
    }

    /// Sends a statement to a source as it is, in the SQL of that database.
    pub async fn execute_on(&self, name: &str, sql: &str) -> Result<u64, String> {
        let member = self
            .members
            .get(name)
            .ok_or_else(|| format!("there is no source {name}; the sources are {}", self.members.names()))?;
        if !member.writable {
            return Err(format!("source {name} is read-only; to allow changes, set writable = true for it in the configuration"));
        }
        let source = member.source.as_ref().ok_or_else(|| format!("source {name} is unavailable"))?;
        let _turn = self.ledger.turn().await;
        let within = self.ledger.active();
        if within && !changes_rows(sql) {
            // Many databases save everything before one of the others, without a word.
            return Err("inside a transaction, EXECUTE ON only takes INSERT, UPDATE, DELETE, MERGE, REPLACE and WITH; \
                 for the rest, COMMIT first and turn autocommit on"
                .into());
        }
        let run = async {
            let mut writer = source.begin().await?;
            let changed = writer.execute(sql).await?;
            writer.commit().await?;
            Ok(changed)
        };
        let changed = run.await.map_err(|e: String| format!("source {name}: {e}"))?;
        if within {
            self.forget();
            return Ok(changed);
        }
        // It may have created or changed tables.
        self.refresh(name).await?;
        Ok(changed)
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.ledger.abandon();
    }
}

fn plan_is_volatile(plan: &LogicalPlan) -> Result<bool, DataFusionError> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|e| {
            found |=
                e.exists(|e| Ok(matches!(e, Expr::ScalarFunction(f) if f.func.signature().volatility != Volatility::Immutable)))?;
            Ok(TreeNodeRecursion::Continue)
        })
    })?;
    Ok(found)
}

/// What a statement takes and gives.
#[derive(Debug)]
pub struct Outline {
    pub params: Vec<ColType>,
    /// Nothing for a change without RETURNING.
    pub columns: Option<SchemaRef>,
}

/// What a statement gives back.
pub enum Outcome {
    Rows(SendableRecordBatchStream),
    /// How many rows were inserted, updated or deleted.
    Changed(u64),
}

/// `SET name = value` or `SET name TO value`.
fn setting(sql: &str) -> Option<(String, String)> {
    let text = sql.trim().trim_end_matches(';').trim().to_lowercase();
    let rest = text.strip_prefix("set")?.strip_prefix(char::is_whitespace)?;
    let (name, value) = rest.split_once('=').or_else(|| rest.split_once(" to "))?;
    Some((name.trim().to_string(), value.trim().trim_matches('\'').to_string()))
}

enum Control {
    Begin,
    End(bool),
}

/// `BEGIN`, `COMMIT` and `ROLLBACK`, and their other names.
fn control(sql: &str) -> Option<Control> {
    let text = sql.trim().trim_end_matches(';').to_lowercase();
    let words: Vec<&str> = text.split_whitespace().collect();
    Some(match words[..] {
        ["begin"] | ["begin" | "start", "transaction"] | ["begin", "work"] => Control::Begin,
        ["commit" | "end"] | ["commit", "work" | "transaction"] => Control::End(true),
        ["rollback" | "abort"] | ["rollback", "work" | "transaction"] => Control::End(false),
        _ => return None,
    })
}

fn changes_rows(sql: &str) -> bool {
    let word = sql.trim_start().split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or_default().to_lowercase();
    matches!(word.as_str(), "insert" | "update" | "delete" | "merge" | "replace" | "with")
}

/// `EXECUTE ON source <SQL of that database>`
fn execute_on(sql: &str) -> Option<(&str, &str)> {
    let mut rest = sql.trim_start();
    for word in ["execute", "on"] {
        let head = rest.get(..word.len())?;
        rest = rest[word.len()..].strip_prefix(char::is_whitespace)?.trim_start();
        head.eq_ignore_ascii_case(word).then_some(())?;
    }
    let (name, native) = rest.split_once(char::is_whitespace)?;
    Some((name, native.trim()))
}

/// The error without the layers that only make sense inside DataFusion.
pub fn message(e: DataFusionError) -> String {
    let text = labels::clean(&e.find_root().strip_backtrace());
    for prefix in ["Error during planning: ", "Execution error: ", "External error: "] {
        if let Some(rest) = text.strip_prefix(prefix) {
            return rest.to_string();
        }
    }
    text
}
