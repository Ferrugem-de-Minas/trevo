//! A session: the connected sources and the queries over them.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::error::DataFusionError;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};

use super::catalog::{Catalog, Member, Members, RemoteFunction};
use super::federation::RunAtSource;
use super::ports::{Connect, Settings, Source};
use super::writes;

/// The catalog where `source.table` is looked up.
pub const HOME: &str = "trevo";

pub struct Engine {
    ctx: SessionContext,
    pub members: Members,
}

impl Engine {
    /// Connects to every source at the same time. One that fails doesn't stop the others.
    pub async fn open(config: &Settings, connector: &dyn Connect) -> Result<Self, String> {
        let loading = config.sources.iter().map(|(name, settings)| async move {
            let opened = connector.connect(settings);
            let (source, tables) = match opened {
                Err(e) => (None, Err(e)),
                Ok(source) => {
                    let source: Arc<dyn Source> = source;
                    let tables = source.tables().await;
                    let tables = tables.map(|t| t.into_iter().filter(|t| settings.shows(t)).map(Arc::new).collect());
                    (Some(source), tables)
                }
            };
            (name.clone(), Arc::new(Member { name: name.clone(), source, writable: settings.writable, tables }))
        });
        let members: Members = Arc::new(futures::future::join_all(loading).await.into_iter().collect::<BTreeMap<_, _>>());

        let mut session = SessionConfig::new()
            .with_information_schema(true)
            .with_default_catalog_and_schema(HOME, "public")
            .with_create_default_catalog_and_schema(false)
            .with_target_partitions(std::thread::available_parallelism().map_or(4, |n| n.get().min(4)));
        let options = &mut session.options_mut().optimizer;
        // Joins keep the smaller side whole, and send its keys to the other
        // database. Splitting it in partitions would make that filter untranslatable.
        options.repartition_joins = false;
        options.hash_join_inlist_pushdown_max_distinct_values = 5000;
        options.hash_join_inlist_pushdown_max_size = 1024 * 1024;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(config.memory_limit_mb.saturating_mul(1024 * 1024), 1.0)
            .build_arc()
            .map_err(message)?;
        let state = SessionStateBuilder::new().with_config(session).with_runtime_env(runtime).with_default_features();
        let state = if config.run_at_source { state.with_optimizer_rule(Arc::new(RunAtSource)) } else { state };
        let ctx = SessionContext::new_with_state(state.build());
        ctx.register_catalog(HOME, Arc::new(Catalog { member: None, members: members.clone() }));
        for (name, member) in members.iter() {
            ctx.register_catalog(name, Arc::new(Catalog { member: Some(member.clone()), members: members.clone() }));
        }
        ctx.register_udtf("remote", Arc::new(RemoteFunction(members.clone())));
        Ok(Self { ctx, members })
    }

    /// Where names without a source are looked up from now on.
    pub fn set_default(&self, catalog: Option<String>, schema: Option<String>) {
        let state = self.ctx.state_ref();
        let mut state = state.write();
        let options = &mut state.config_mut().options_mut().catalog;
        if let Some(catalog) = catalog {
            options.default_catalog = if catalog.is_empty() { HOME.into() } else { catalog };
        }
        if let Some(schema) = schema {
            options.default_schema = if schema.is_empty() { "public".into() } else { schema };
        }
    }

    /// Runs any statement.
    pub async fn run(&self, sql: &str, params: Vec<ScalarValue>, max_rows: Option<usize>) -> Result<Outcome, String> {
        if let Some((name, native)) = execute_on(sql) {
            return self.execute_on(name, native).await.map(Outcome::Changed);
        }
        let options =
            SQLOptions::new().with_allow_ddl(false).with_allow_dml(true).with_allow_copy(false).with_allow_statements(false);
        let run = async {
            let state = self.ctx.state();
            let dialect = state.config_options().sql_parser.dialect;
            let mut statement = state.sql_to_statement(sql, &dialect)?;
            let named = writes::named_columns(&statement)?;
            writes::prepare(&mut statement);
            let mut plan = state.statement_to_plan(statement).await?;
            options.verify_plan(&plan)?;
            if !params.is_empty() {
                plan = plan.with_param_values(params)?;
            }
            if let LogicalPlan::Dml(dml) = &plan {
                return Ok(Outcome::Changed(writes::write(&self.ctx, dml, named).await?));
            }
            // EXPLAIN can't be inside another plan, and is short anyway.
            let explain = matches!(plan, LogicalPlan::Explain(_) | LogicalPlan::Analyze(_));
            let mut frame = self.ctx.execute_logical_plan(plan).await?;
            if let Some(max) = max_rows.filter(|_| !explain) {
                frame = frame.limit(0, Some(max))?;
            }
            Ok(Outcome::Rows(frame.execute_stream().await?))
        };
        run.await.map_err(message)
    }

    /// Runs a query, and only that.
    pub async fn query(
        &self,
        sql: &str,
        params: Vec<ScalarValue>,
        max_rows: Option<usize>,
    ) -> Result<SendableRecordBatchStream, String> {
        match self.run(sql, params, max_rows).await? {
            Outcome::Rows(rows) => Ok(rows),
            Outcome::Changed(_) => Err("this statement gives no rows".into()),
        }
    }

    /// Sends a statement to a source as it is, in the SQL of that database.
    pub async fn execute_on(&self, name: &str, sql: &str) -> Result<u64, String> {
        let known = || self.members.keys().map(String::as_str).collect::<Vec<_>>().join(", ");
        let member = self.members.get(name).ok_or_else(|| format!("there is no source {name}; the sources are {}", known()))?;
        if !member.writable {
            return Err(format!("source {name} is read-only; to allow changes, set writable = true for it in the configuration"));
        }
        let source = member.source.as_ref().ok_or_else(|| format!("source {name} is unavailable"))?;
        let run = async {
            let mut writer = source.begin().await?;
            let changed = writer.execute(sql).await?;
            writer.commit().await?;
            Ok(changed)
        };
        run.await.map_err(|e: String| format!("source {name}: {e}"))
    }
}

/// What a statement gives back.
pub enum Outcome {
    Rows(SendableRecordBatchStream),
    /// How many rows were inserted, updated or deleted.
    Changed(u64),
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
    let text = e.find_root().strip_backtrace();
    for prefix in ["Error during planning: ", "Execution error: ", "External error: "] {
        if let Some(rest) = text.strip_prefix(prefix) {
            return rest.to_string();
        }
    }
    text
}
