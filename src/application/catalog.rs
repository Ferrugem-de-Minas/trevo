//! Remote tables as DataFusion sees them.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use async_trait::async_trait;
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::{
    CatalogProvider, CatalogProviderList, SchemaProvider, Session, TableFunctionArgs, TableFunctionImpl, TableProvider,
};
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{exec_datafusion_err, plan_datafusion_err, plan_err, ScalarValue, Statistics};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, ReplaceChildrenOptions};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties};

use super::kept::{self, KeptTable};
use super::ports::Source;
use super::scan::Scan;
use crate::domain::condition::{Condition, Op};
use crate::domain::types::{arrow_schema, ColType, Column, Mapping, Table};

/// A configured source, connected or not.
#[derive(Debug)]
pub struct Member {
    pub name: String,
    pub source: Option<Arc<dyn Source>>,
    pub writable: bool,
    /// Or the reason why the source is unavailable.
    pub tables: Result<Vec<Arc<Table>>, String>,
}

impl Member {
    pub fn default_schema(&self) -> String {
        let said = self.source.as_ref().map_or(String::new(), |s| s.default_schema());
        // Some drivers name one although their tables are in none, which here is called main.
        let mut schemas = self.tables.iter().flatten().map(|t| t.schema.as_str()).peekable();
        match schemas.peek().is_some() && schemas.all(|s| s == "main") {
            true => "main".into(),
            false => said,
        }
    }
}

/// The sources of a session, which may change while it is open.
#[derive(Debug, Default)]
pub struct Members(RwLock<BTreeMap<String, Arc<Member>>>, RwLock<BTreeMap<String, Arc<KeptTable>>>);

impl Members {
    pub fn get(&self, name: &str) -> Option<Arc<Member>> {
        self.0.read().unwrap().get(name).cloned()
    }

    pub fn all(&self) -> Vec<Arc<Member>> {
        self.0.read().unwrap().values().cloned().collect()
    }

    pub fn names(&self) -> String {
        self.0.read().unwrap().keys().cloned().collect::<Vec<_>>().join(", ")
    }

    /// `sales.audit` as the source and its schema, when it is one.
    pub fn split<'a>(&self, name: &'a str) -> Option<(&'a str, &'a str)> {
        let all = self.0.read().unwrap();
        name.match_indices('.')
            .map(|(i, _)| (&name[..i], &name[i + 1..]))
            .find(|(source, schema)| all.get(*source).is_some_and(|m| m.tables.iter().flatten().any(|t| t.schema == *schema)))
    }

    pub fn put(&self, member: Arc<Member>) {
        self.0.write().unwrap().insert(member.name.clone(), member);
    }

    /// A table that the program gave.
    pub fn kept(&self, name: &str) -> Option<Arc<KeptTable>> {
        self.1.read().unwrap().get(name).cloned()
    }

    pub fn keep(&self, name: &str, table: KeptTable) {
        self.1.write().unwrap().insert(name.into(), Arc::new(table));
    }

    pub fn all_kept(&self) -> Vec<(String, Arc<KeptTable>)> {
        self.1.read().unwrap().iter().map(|(name, table)| (name.clone(), table.clone())).collect()
    }

    pub fn drop_all_kept(&self) {
        self.1.write().unwrap().clear();
    }

    pub fn drop_kept(&self, name: &str) -> bool {
        self.1.write().unwrap().remove(name).is_some()
    }

    pub fn remove(&self, name: &str) -> bool {
        self.0.write().unwrap().remove(name).is_some()
    }
}

/// The catalog where `source.table` is looked up.
pub const HOME: &str = "trevo";

/// The schema of `HOME` with the tables that the program gave.
pub const KEPT: &str = "public";

/// One catalog per source, plus `HOME`.
#[derive(Debug)]
pub struct Catalogs(pub Arc<Members>);

impl CatalogProviderList for Catalogs {
    fn register_catalog(&self, _: String, _: Arc<dyn CatalogProvider>) -> Option<Arc<dyn CatalogProvider>> {
        None
    }

    fn catalog_names(&self) -> Vec<String> {
        let names = self.0.all().into_iter().map(|m| m.name.clone());
        names.chain([HOME.to_string()]).collect()
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn CatalogProvider>> {
        let member = self.0.get(name);
        (member.is_some() || name == HOME)
            .then(|| Arc::new(Catalog { member, members: self.0.clone() }) as Arc<dyn CatalogProvider>)
    }
}

/// `source.schema.table`. An unknown schema that is the name of a source stands
/// for its default schema, so `source.table` works from anywhere.
#[derive(Debug)]
struct Catalog {
    member: Option<Arc<Member>>,
    members: Arc<Members>,
}

impl CatalogProvider for Catalog {
    fn schema_names(&self) -> Vec<String> {
        match &self.member {
            Some(m) => {
                let mut names: Vec<_> = m.tables.iter().flatten().map(|t| t.schema.clone()).collect();
                names.dedup();
                names
            }
            None => self.members.all().iter().map(|m| m.name.clone()).collect(),
        }
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let of = |member: &Arc<Member>, schema: String| -> Arc<dyn SchemaProvider> {
            Arc::new(RemoteSchema { member: member.clone(), schema })
        };
        if let Some(m) = &self.member {
            let known = match &m.tables {
                Ok(tables) => tables.iter().any(|t| t.schema == name),
                // So that the reason of the failure reaches the user.
                Err(_) => true,
            };
            if known {
                return Some(of(m, name.into()));
            }
        }
        let source = self.members.get(name).map(|m| of(&m, m.default_schema()));
        source.or_else(|| {
            let own = self.member.is_none() && name == KEPT;
            own.then(|| Arc::new(KeptSchema(self.members.clone())) as Arc<dyn SchemaProvider>)
        })
    }
}

#[derive(Debug)]
struct KeptSchema(Arc<Members>);

#[async_trait]
impl SchemaProvider for KeptSchema {
    fn table_names(&self) -> Vec<String> {
        self.0 .1.read().unwrap().keys().cloned().collect()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        self.0.kept(name).map(|table| kept::provider(&table)).transpose()
    }

    fn table_exist(&self, name: &str) -> bool {
        self.0.kept(name).is_some()
    }
}

#[derive(Debug)]
struct RemoteSchema {
    member: Arc<Member>,
    schema: String,
}

#[async_trait]
impl SchemaProvider for RemoteSchema {
    fn table_names(&self) -> Vec<String> {
        self.member.tables.iter().flatten().filter(|t| t.schema == self.schema).map(|t| t.name.clone()).collect()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        let tables = self.member.tables.as_ref();
        let tables = tables.map_err(|e| plan_datafusion_err!("source {} is unavailable: {e}", self.member.name))?;
        let Some(table) = tables.iter().find(|t| t.schema == self.schema && t.name == name) else { return Ok(None) };
        let source = self.member.source.clone().expect("a source with tables is connected");
        let q = source.dialect();
        let from = table.from(q);
        Ok(Some(Arc::new(RemoteTable {
            schema: arrow_schema(&table.columns),
            columns: table.columns.clone().into(),
            origin: self.member.name.clone(),
            rows: table.rows,
            table: Some(table.clone()),
            writable: self.member.writable,
            depth: 0,
            from,
            source,
        })))
    }

    fn table_exist(&self, name: &str) -> bool {
        match &self.member.tables {
            Ok(tables) => tables.iter().any(|t| t.schema == self.schema && t.name == name),
            Err(_) => true,
        }
    }
}

/// A table, the query given to `remote()`, or one that Trevo composed (`federation`).
#[derive(Debug)]
pub struct RemoteTable {
    pub origin: String,
    pub source: Arc<dyn Source>,
    /// What goes after FROM.
    pub from: String,
    pub columns: Arc<[Column]>,
    pub schema: SchemaRef,
    pub table: Option<Arc<Table>>,
    pub rows: Option<u64>,
    pub writable: bool,
    /// How many queries Trevo already nested in `from`.
    pub depth: usize,
}

#[async_trait]
impl TableProvider for RemoteTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        match &self.table {
            Some(t) if t.is_view => TableType::View,
            Some(_) => TableType::Base,
            None => TableType::Temporary,
        }
    }

    // Filters are not taken here but in the physical plan, where the ones that
    // come from joins also show up. See `handle_child_pushdown_result`.
    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let picked: Vec<usize> = projection.map_or_else(|| (0..self.columns.len()).collect(), <[usize]>::to_vec);
        let rows = match &self.table {
            Some(t) if self.rows.is_none() => self.source.estimate_rows(t).await,
            _ => self.rows,
        };
        let schema = Arc::new(self.schema.project(&picked)?);
        Ok(Arc::new(RemoteExec {
            origin: self.origin.clone(),
            source: self.source.clone(),
            from: self.from.clone(),
            table: self.table.clone(),
            columns: picked.iter().map(|i| self.columns[*i].clone()).collect(),
            rows,
            limit,
            filters: vec![],
            unordered: Arc::default(),
            sent: Arc::default(),
            metrics: ExecutionPlanMetricsSet::new(),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema.clone()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            schema,
        }))
    }
}

/// Reads one remote table, with a query written at the last moment.
#[derive(Debug, Clone)]
pub struct RemoteExec {
    pub origin: String,
    pub source: Arc<dyn Source>,
    from: String,
    pub table: Option<Arc<Table>>,
    pub columns: Vec<Column>,
    schema: SchemaRef,
    /// Of the whole table.
    pub rows: Option<u64>,
    pub limit: Option<usize>,
    pub filters: Vec<Arc<dyn PhysicalExpr>>,
    /// Whether the rows may arrive in any order (`unordered`).
    pub unordered: Arc<AtomicBool>,
    /// The SQL that was sent, for EXPLAIN ANALYZE.
    sent: Arc<Mutex<Option<String>>>,
    metrics: ExecutionPlanMetricsSet,
    properties: Arc<PlanProperties>,
}

impl RemoteExec {
    fn scan<'a>(&'a self, filters: &'a [Arc<dyn PhysicalExpr>]) -> Scan<'a> {
        Scan { from: &self.from, columns: &self.columns, filters, limit: self.limit }
    }

    pub fn request(&self) -> String {
        self.source.request(&self.scan(&self.filters))
    }

    /// The table, when it may be worth reading it in parts: not for a few rows of it.
    fn whole(&self) -> Option<&Table> {
        let table = self.table.as_deref().filter(|t| !t.is_view && self.limit.is_none())?;
        let few = |c: &Condition| match c {
            Condition::Compare(i, Op::Eq, _) | Condition::In(i, _) => self.columns.get(*i).is_some_and(|c| c.pk.is_some()),
            _ => false,
        };
        let any = self.unordered.load(Ordering::Relaxed);
        (any && !self.scan(&self.filters).conditions().iter().any(|c| c.all_of().iter().any(few))).then_some(table)
    }

    /// Whether the condition reaches the source, or only Trevo applies it.
    pub fn sends(&self, filter: &Arc<dyn PhysicalExpr>) -> bool {
        let one = std::slice::from_ref(filter);
        self.source.request(&self.scan(one)) != self.source.request(&self.scan(&[]))
    }
}

impl DisplayAs for RemoteExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let sent = self.sent.lock().unwrap().clone();
        let mut sql = sent.unwrap_or_else(|| self.request());
        if let Some((end, _)) = sql.char_indices().nth(2000) {
            sql.truncate(end);
            sql.push('…');
        }
        write!(f, "RemoteExec: source={}, sql={sql}", self.origin)
    }
}

impl ExecutionPlan for RemoteExec {
    fn name(&self) -> &str {
        "RemoteExec"
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(self: Arc<Self>, _: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn replace_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        for filter in &self.filters {
            if f(filter)? == TreeNodeRecursion::Stop {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }

    fn partition_statistics(&self, _: Option<usize>) -> Result<Arc<Statistics>> {
        let mut stats = Statistics::new_unknown(&self.schema);
        if let Some(rows) = self.rows {
            let rows = self.limit.map_or(rows, |l| rows.min(l as u64)) as usize;
            stats.num_rows = Precision::Inexact(rows);
            // Joins choose which side to keep in memory by size.
            stats.total_byte_size = Precision::Inexact(rows.saturating_mul(16 * self.columns.len().max(1)));
        }
        Ok(Arc::new(stats))
    }

    fn handle_child_pushdown_result(
        &self,
        _: FilterPushdownPhase,
        offered: ChildPushdownResult,
        _: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        // "No" makes the parent keep filtering, which is what allows sending an
        // approximate filter.
        let answer = FilterPushdownPropagation::with_parent_pushdown_result(vec![PushedDown::No; offered.parent_filters.len()]);
        // Filtering before a LIMIT that was written to come first changes the result.
        if self.limit.is_some() || offered.parent_filters.is_empty() {
            return Ok(answer);
        }
        let mut node = self.clone();
        node.filters.extend(offered.parent_filters.into_iter().map(|f| f.filter));
        Ok(answer.with_updated_node(Arc::new(node)))
    }

    fn execute(&self, _: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let node = self.clone();
        let output = MetricBuilder::new(&self.metrics).output_rows(0);
        // Lazy: a join only asks for this side after reading the other one, and by
        // then the filter with the keys it found is ready.
        let start = async move {
            let sql = node.request();
            *node.sent.lock().unwrap() = Some(sql.clone());
            let mut stream = RecordBatchReceiverStreamBuilder::new(scan_schema(&node), 2);
            let out = stream.tx();
            let scan = node.clone();
            stream.spawn(async move {
                let columns = if scan.columns.is_empty() { vec![one()] } else { scan.columns.clone() };
                let result = match scan.whole() {
                    Some(table) => {
                        // The conditions come at the end.
                        let filtered = sql.len() > scan.source.request(&scan.scan(&[])).len();
                        scan.source.stream_table(table, &sql, filtered, &columns, out).await
                    }
                    None => scan.source.stream(&sql, &columns, out).await,
                };
                result.map_err(|e| exec_datafusion_err!("source {}: {e}", scan.origin))
            });
            let (schema, inner) = (node.schema.clone(), stream.build());
            Ok::<_, datafusion::error::DataFusionError>(futures::StreamExt::map(inner, move |batch| {
                let batch = rename(batch?, &schema)?;
                output.add(batch.num_rows());
                Ok(batch)
            }))
        };
        let stream = futures::TryStreamExt::try_flatten(futures::stream::once(start));
        Ok(Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(self.schema.clone(), stream)))
    }
}

/// `SELECT 1`, when only the number of rows matters.
pub fn one() -> Column {
    Column {
        name: "one".into(),
        real: None,
        native: String::new(),
        nullable: false,
        pk: None,
        map: Mapping::opaque(ColType::Int64, "1"),
    }
}

fn scan_schema(node: &RemoteExec) -> SchemaRef {
    if node.columns.is_empty() {
        arrow_schema(&[one()])
    } else {
        node.schema.clone()
    }
}

fn rename(batch: RecordBatch, schema: &Arc<Schema>) -> Result<RecordBatch> {
    if !schema.fields().is_empty() {
        return Ok(batch);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(schema.clone(), vec![], &options)?)
}

/// `remote('source', 'query in its own SQL')`.
#[derive(Debug)]
pub struct RemoteFunction(pub Arc<Members>);

impl TableFunctionImpl for RemoteFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let text = |e: &Expr| match e {
            Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)), _) => Some(s.clone()),
            _ => None,
        };
        let [Some(name), Some(sql)] = &args.exprs().iter().map(text).collect::<Vec<_>>()[..] else {
            return plan_err!("remote() takes two constant texts: remote('source', 'select ...')");
        };
        let Some(member) = self.0.get(name) else {
            return plan_err!("remote(): there is no source {name}; the sources are {}", self.0.names());
        };
        let source = match (&member.tables, &member.source) {
            (Ok(_), Some(source)) => source.clone(),
            (Err(e), _) => return plan_err!("source {name} is unavailable: {e}"),
            _ => return plan_err!("source {name} is unavailable"),
        };
        let sql = sql.trim().trim_end_matches(';');
        // The planner is not async, and this needs to ask the database.
        let runtime = tokio::runtime::Handle::current();
        let columns = tokio::task::block_in_place(|| runtime.block_on(source.describe(sql)));
        let columns = columns.map_err(|e| plan_datafusion_err!("source {name}: {e}"))?;
        Ok(Arc::new(RemoteTable {
            origin: name.clone(),
            from: source.subquery(sql),
            schema: arrow_schema(&columns),
            columns: columns.into(),
            table: None,
            writable: false,
            rows: None,
            depth: 0,
            source,
        }))
    }
}
