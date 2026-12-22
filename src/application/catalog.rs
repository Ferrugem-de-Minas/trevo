//! Remote tables as DataFusion sees them.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex, RwLock};

use async_trait::async_trait;
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::{
    CatalogProvider, CatalogProviderList, SchemaProvider, Session, TableFunctionArgs, TableFunctionImpl, TableProvider,
};
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{exec_datafusion_err, plan_datafusion_err, plan_err, ScalarValue, Statistics};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, ReplaceChildrenOptions};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties};

use super::ports::Source;
use super::scan::Scan;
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
        self.source.as_ref().map(|s| s.default_schema()).unwrap_or_default()
    }
}

/// The sources of a session, which may change while it is open.
#[derive(Debug, Default)]
pub struct Members(RwLock<BTreeMap<String, Arc<Member>>>);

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

    pub fn put(&self, member: Arc<Member>) {
        self.0.write().unwrap().insert(member.name.clone(), member);
    }

    pub fn remove(&self, name: &str) -> bool {
        self.0.write().unwrap().remove(name).is_some()
    }
}

/// The catalog where `source.table` is looked up.
pub const HOME: &str = "trevo";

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
        self.members.get(name).map(|m| of(&m, m.default_schema()))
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
            columns: picked.iter().map(|i| self.columns[*i].clone()).collect(),
            rows,
            limit,
            filters: vec![],
            sent: Arc::default(),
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
struct RemoteExec {
    origin: String,
    source: Arc<dyn Source>,
    from: String,
    columns: Vec<Column>,
    schema: SchemaRef,
    rows: Option<u64>,
    limit: Option<usize>,
    filters: Vec<Arc<dyn PhysicalExpr>>,
    /// The SQL that was sent, for EXPLAIN ANALYZE.
    sent: Arc<Mutex<Option<String>>>,
    properties: Arc<PlanProperties>,
}

impl RemoteExec {
    fn request(&self) -> String {
        self.source.request(&Scan { from: &self.from, columns: &self.columns, filters: &self.filters, limit: self.limit })
    }
}

/// Source and request -> the rows that the database expects to give.
pub type Readings = HashMap<(String, String), Option<u64>>;

/// Asks the databases. The ones that don't say get a guess from the size of the table.
pub async fn readings(plan: &Arc<dyn ExecutionPlan>) -> Result<Readings> {
    let mut found = vec![];
    plan.apply(|node| {
        found.extend(node.downcast_ref::<RemoteExec>().cloned());
        Ok(TreeNodeRecursion::Continue)
    })?;
    let asking = found.iter().map(|r| async move {
        let request = r.request();
        let answer = tokio::time::timeout(std::time::Duration::from_secs(5), r.source.estimate(&request)).await;
        let guess = || {
            let rows = r.filters.iter().fold(r.rows?, |rows, _| rows.div_ceil(5));
            Some(r.limit.map_or(rows, |n| rows.min(n as u64)))
        };
        ((r.origin.clone(), request), answer.ok().flatten().or_else(guess))
    });
    Ok(futures::future::join_all(asking).await.into_iter().collect())
}

/// If the step reads a source: its name, how many rows, and whether they come filtered.
pub fn reading(plan: &dyn ExecutionPlan, readings: &Readings) -> Option<(String, Option<u64>, bool)> {
    let r = plan.downcast_ref::<RemoteExec>()?;
    let rows = readings.get(&(r.origin.clone(), r.request())).copied().flatten();
    Some((r.origin.clone(), rows, !r.filters.is_empty()))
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
                let result = scan.source.stream(&sql, &columns, out).await;
                result.map_err(|e| exec_datafusion_err!("source {}: {e}", scan.origin))
            });
            let (schema, inner) = (node.schema.clone(), stream.build());
            Ok::<_, datafusion::error::DataFusionError>(futures::StreamExt::map(inner, move |batch| rename(batch?, &schema)))
        };
        let stream = futures::TryStreamExt::try_flatten(futures::stream::once(start));
        Ok(Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(self.schema.clone(), stream)))
    }
}

/// `SELECT 1`, when only the number of rows matters.
fn one() -> Column {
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
