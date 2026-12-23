//! Moves joins, aggregations and ORDER BY ... LIMIT to the database when all
//! the tables involved live there.
//!
//! The largest part of the plan that a single source can answer becomes one
//! query. It turns into another `RemoteTable`, so filters, joins with other
//! sources and even another round of this rule work over it as over any table.
//! Trevo doesn't check the result, so only what has the same meaning on both
//! sides may move: see `Key` and `Trust::Exact`.

use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::default_table_source::{provider_as_source, source_as_provider};
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{DFSchema, JoinType, NullEquality};
use datafusion::error::Result;
use datafusion::execution::context::ExecutionProps;
use datafusion::logical_expr::expr::{AggregateFunction, Alias, Cast};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{Aggregate, Expr, ExprSchemable, Join, LogicalPlan, LogicalPlanBuilder, Sort};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::create_physical_expr;
use datafusion::prelude::col;

use super::catalog::RemoteTable;
use super::filters::{Translator, Trust};
use super::ports::Source;
use crate::domain::dialect::Dialect;
use crate::domain::types::{arrow_schema, at, ColType, Column, Filter, Mapping, X};

#[derive(Debug)]
pub struct RunAtSource;

impl OptimizerRule for RunAtSource {
    fn name(&self) -> &str {
        "run_at_source"
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        // From the top, to move as much as possible at once.
        plan.transform_down_with_subqueries(|node| {
            let moved = match &node {
                LogicalPlan::Join(_) | LogicalPlan::Aggregate(_) => query(&node),
                // The order itself stays: it is only the choice of rows that moves.
                LogicalPlan::Sort(sort) if sort.fetch.is_some() => {
                    let Some(top) = top_rows(sort) else { return Ok(Transformed::no(node)) };
                    let input = Arc::new(top.into_plan(sort.input.schema())?);
                    let sort = LogicalPlan::Sort(Sort { input, ..sort.clone() });
                    return Ok(Transformed::new(sort, true, TreeNodeRecursion::Jump));
                }
                _ => None,
            };
            match moved.filter(|q| q.gives(node.schema())) {
                Some(q) => Ok(Transformed::new(q.into_plan(node.schema())?, true, TreeNodeRecursion::Jump)),
                None => Ok(Transformed::no(node)),
            }
        })
    }
}

/// The conditions of a plan that only filters one table. `None` when the
/// database can't apply them exactly.
pub fn conditions(plan: &LogicalPlan) -> Option<String> {
    let q = query(plan)?;
    (q.depth == 0).then(|| q.conditions.join(" AND "))
}

/// A query in the making, over a single source. The columns are in the same
/// order as in the plan it came from.
struct Query {
    origin: String,
    source: Arc<dyn Source>,
    from: String,
    columns: Vec<Column>,
    conditions: Vec<String>,
    rows: Option<u64>,
    depth: usize,
}

impl Query {
    fn dialect(&self) -> Dialect {
        self.source.dialect()
    }

    /// `Column` -> the way to write it.
    fn sql(&self, i: usize) -> String {
        self.columns[i].quoted(self.dialect())
    }

    /// Ready to be read from. The names don't repeat those of the inner queries,
    /// because in ClickHouse an alias hides a column.
    fn wrap(self, select: Vec<(String, Column)>, tail: &str, rows: Option<u64>) -> Query {
        let depth = self.depth + 1;
        let q = self.dialect();
        let mut columns = vec![];
        let mut list = vec![];
        for (i, (sql, column)) in select.into_iter().enumerate() {
            let name = format!("q{depth}_{i}");
            list.push(format!("{sql} AS {}", q.quote(&name)));
            columns.push(Column { name, real: None, ..column });
        }
        let list = if list.is_empty() { "1 AS trevo_one".into() } else { list.join(", ") };
        let conditions = match self.conditions.is_empty() {
            true => String::new(),
            false => format!(" WHERE {}", self.conditions.join(" AND ")),
        };
        let from = format!("(SELECT {list} FROM {}{conditions}{tail}) trevo_q", self.from);
        Query { from, columns, conditions: vec![], rows, depth, ..self }
    }

    /// The types must be the ones the plan promised.
    fn gives(&self, schema: &DFSchema) -> bool {
        self.columns.len() == schema.fields().len()
            && self.columns.iter().zip(schema.fields()).all(|(c, f)| c.ty().arrow() == *f.data_type())
    }

    fn into_plan(self, schema: &DFSchema) -> Result<LogicalPlan> {
        // For the planner, two tables with the same name and columns are the same one:
        // `(select min(d) from t)` would also answer for `(select max(d) from t)`.
        let mut hasher = DefaultHasher::new();
        (&self.origin, &self.from).hash(&mut hasher);
        let name = format!("trevo_pushed_{:x}", hasher.finish());
        let restored: Vec<Expr> = self
            .columns
            .iter()
            .zip(schema.iter())
            .map(|(c, (qualifier, field))| {
                col(datafusion::common::Column::new(Some(name.as_str()), &c.name))
                    .alias_qualified(qualifier.cloned(), field.name())
            })
            .collect();
        let table = RemoteTable {
            origin: self.origin,
            source: self.source,
            from: self.from,
            schema: arrow_schema(&self.columns),
            columns: self.columns.into(),
            table: None,
            writable: false,
            rows: self.rows,
            depth: self.depth,
        };
        LogicalPlanBuilder::scan(name.as_str(), provider_as_source(Arc::new(table)), None)?.project(restored)?.build()
    }
}

fn query(plan: &LogicalPlan) -> Option<Query> {
    match plan {
        LogicalPlan::TableScan(scan) if scan.fetch.is_none() && scan.skip.is_none() && scan.filters.is_empty() => {
            let provider = source_as_provider(&scan.source).ok()?;
            let table = provider.downcast_ref::<RemoteTable>()?;
            if !table.source.dialect().runs_whole_queries() {
                return None;
            }
            let columns = match &scan.projection {
                Some(picked) => picked.iter().map(|i| table.columns[*i].clone()).collect(),
                None => table.columns.to_vec(),
            };
            Some(Query {
                origin: table.origin.clone(),
                source: table.source.clone(),
                from: table.from.clone(),
                columns,
                conditions: vec![],
                rows: table.rows,
                depth: table.depth,
            })
        }
        LogicalPlan::SubqueryAlias(alias) => query(&alias.input),
        LogicalPlan::Projection(p) => {
            let exprs: Vec<_> = p.expr.iter().map(plain).collect();
            columns(query(&p.input)?, p.input.schema(), &exprs)
        }
        LogicalPlan::Filter(f) => {
            let mut q = query(&f.input)?;
            let translator = Translator { columns: &q.columns, dialect: q.dialect(), trust: Trust::Exact };
            let conditions = split_conjunction(&f.predicate).into_iter().map(|e| {
                let props = ExecutionProps::new();
                let e = create_physical_expr(e, f.input.schema(), &props, &PhysicalPlanningContext::default()).ok()?;
                translator.condition(&e)
            });
            let conditions = conditions.collect::<Option<Vec<_>>>()?;
            q.conditions.extend(conditions);
            Some(q)
        }
        LogicalPlan::Join(join) => self::join(join),
        LogicalPlan::Aggregate(aggregate) => self::aggregate(aggregate),
        _ => None,
    }
}

fn plain(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => plain(&alias.expr),
        other => other,
    }
}

/// The same rows with only these columns, some of which may need to be calculated.
fn columns(mut q: Query, schema: &DFSchema, exprs: &[&Expr]) -> Option<Query> {
    let dialect = q.dialect();
    let mut calculated = false;
    let mut select = vec![];
    for e in exprs {
        if let Some(i) = position(e, schema) {
            select.push((q.sql(i), q.columns[i].clone()));
            continue;
        }
        calculated = true;
        let props = ExecutionProps::new();
        let physical = create_physical_expr(e, schema, &props, &PhysicalPlanningContext::default()).ok()?;
        let translator = Translator { columns: &q.columns, dialect, trust: Trust::Exact };
        let made = translator.operand(&physical).filter(|o| o.exact && !o.bytes && !o.uuid && o.guards.is_empty())?;
        let map = dialect.result(made.ty)?;
        let column = Column { name: String::new(), real: None, native: String::new(), nullable: true, pk: None, map };
        select.push((dialect.computed(&made.sql, made.ty), column));
    }
    if calculated {
        let rows = q.rows;
        return Some(q.wrap(select, "", rows));
    }
    q.columns = select.into_iter().map(|(_, column)| column).collect();
    Some(q)
}

/// Which column of the input the expression is, if it is nothing more than that.
fn position(expr: &Expr, input: &DFSchema) -> Option<usize> {
    match expr {
        Expr::Column(c) => input.index_of_column(c).ok(),
        Expr::Alias(Alias { expr, .. }) => position(expr, input),
        _ => None,
    }
}

fn join(join: &Join) -> Option<Query> {
    let plain = matches!(join.join_type, JoinType::Inner | JoinType::Left)
        && join.filter.is_none()
        && !join.on.is_empty()
        && !join.null_aware
        && join.null_equality == NullEquality::NullEqualsNothing;
    if !plain {
        return None;
    }
    let (left, right) = (query(&join.left)?, query(&join.right)?);
    // ClickHouse fills the missing side of a LEFT JOIN with zeros.
    let supported = join.join_type == JoinType::Inner || left.dialect() != Dialect::Clickhouse;
    if left.origin != right.origin || !supported {
        return None;
    }
    let mut on = vec![];
    for (l, r) in &join.on {
        let (l, r) = (position(l, join.left.schema())?, position(r, join.right.schema())?);
        let (a, b) = (&left.columns[l].map, &right.columns[r].map);
        // The same mapping: the database compares two values of the same nature.
        if a != b || a.key.as_ref()?.expr != X {
            return None;
        }
        on.push((l, r));
    }
    let q = left.dialect();
    let rows = left.rows.max(right.rows);
    // Each side becomes a subquery with its own names, so that two columns with
    // the same name don't clash and a condition applies before the join.
    let side = |query: Query| {
        let all = (0..query.columns.len()).map(|i| (query.sql(i), query.columns[i].clone())).collect();
        query.wrap(all, "", None)
    };
    let (left, right) = (side(left), side(right));
    let named = |from: &str, name: &str| format!("{}{name}", from.trim_end_matches("trevo_q"));
    let on: Vec<_> = on.iter().map(|(l, r)| format!("trevo_l.{} = trevo_r.{}", left.sql(*l), right.sql(*r))).collect();
    let kind = if join.join_type == JoinType::Inner { "INNER" } else { "LEFT" };
    let from = format!("{} {kind} JOIN {} ON {}", named(&left.from, "trevo_l"), named(&right.from, "trevo_r"), on.join(" AND "));
    let of = |side: &str, name: &str| format!("{side}.{}", q.quote(name));
    let mut select: Vec<_> = left.columns.iter().map(|c| (of("trevo_l", &c.name), c.clone())).collect();
    select.extend(right.columns.iter().map(|c| (of("trevo_r", &c.name), c.clone())));
    let depth = left.depth.max(right.depth);
    Some(Query { from, columns: vec![], depth, ..left }.wrap(select, "", rows))
}

fn aggregate(aggregate: &Aggregate) -> Option<Query> {
    let schema = aggregate.input.schema();
    // What the groups and the functions need, once each.
    let mut needed: Vec<&Expr> = vec![];
    for e in aggregate.group_expr.iter().map(plain).chain(aggregate.aggr_expr.iter().filter_map(|e| argument(e, schema))) {
        if !needed.contains(&e) {
            needed.push(e);
        }
    }
    let input = columns(query(&aggregate.input)?, schema, &needed)?;
    let mut select = vec![];
    let mut groups = vec![];
    let mut backs = vec![];
    for e in &aggregate.group_expr {
        let i = needed.iter().position(|n| *n == plain(e))?;
        let key = input.columns[i].map.key.clone()?;
        let sql = at(&key.expr, &input.sql(i));
        groups.push(sql.clone());
        backs.push(key.back);
        select.push((sql, input.columns[i].clone()));
    }
    for (e, field) in aggregate.aggr_expr.iter().zip(aggregate.schema.fields().iter().skip(groups.len())) {
        backs.push(X.into());
        select.push(function(e, schema, &needed, &input, field.data_type())?);
    }
    let rows = if groups.is_empty() { Some(1) } else { input.rows.map(|r| r / 10 + 1) };
    let tail = if groups.is_empty() { String::new() } else { format!(" GROUP BY {}", groups.join(", ")) };
    let grouped = input.wrap(select, &tail, rows);
    if backs.iter().all(|b| b == X) {
        return Some(grouped);
    }
    // MySQL doesn't recognize a grouped expression inside another, hence a second level.
    let again = (0..backs.len()).map(|i| (at(&backs[i], &grouped.sql(i)), grouped.columns[i].clone())).collect();
    Some(grouped.wrap(again, "", rows))
}

/// What an aggregate function is calculated over, when it is not a constant.
fn argument<'a>(expr: &'a Expr, schema: &DFSchema) -> Option<&'a Expr> {
    let Expr::AggregateFunction(call) = plain(expr) else { return None };
    match call.params.args.first()? {
        Expr::Literal(..) => None,
        // The plan widens integers before adding them up.
        Expr::Cast(Cast { expr, field }) if matches!(field.data_type(), DataType::Int64 | DataType::Float64) => {
            let integer = matches!(expr.get_type(schema), Ok(DataType::Int16 | DataType::Int32 | DataType::Int64));
            Some(if integer { expr } else { &call.params.args[0] })
        }
        other => Some(other),
    }
}

fn function(expr: &Expr, schema: &DFSchema, needed: &[&Expr], input: &Query, output: &DataType) -> Option<(String, Column)> {
    let call = match expr {
        Expr::Alias(alias) => return function(&alias.expr, schema, needed, input, output),
        Expr::AggregateFunction(call) => call,
        _ => return None,
    };
    let AggregateFunction { func, params } = call;
    if params.filter.is_some() || !params.order_by.is_empty() || params.null_treatment.is_some() {
        return None;
    }
    let q = input.dialect();
    let column = |map: Mapping| Column { name: String::new(), real: None, native: String::new(), nullable: true, pk: None, map };
    let ty = ColType::from_arrow(output);
    let position = || needed.iter().position(|n| Some(*n) == argument(expr, schema));
    let [arg] = &params.args[..] else { return None };
    if func.name() == "count" {
        let sql = match arg {
            Expr::Literal(v, _) if !v.is_null() && !params.distinct => "count(*)".into(),
            _ => {
                let i = position()?;
                let map = &input.columns[i].map;
                if !map.null_filter {
                    return None;
                }
                match params.distinct {
                    true => format!("count(DISTINCT {})", at(&map.key.as_ref()?.expr, &input.sql(i))),
                    false => format!("count({})", input.sql(i)),
                }
            }
        };
        return Some((sql, column(q.result(ColType::Int64)?)));
    }
    if params.distinct {
        return None;
    }
    let arg = position()?;
    let c = &input.columns[arg];
    // A value the database orders or adds in its own way stays here.
    let ordered = c.map.null_filter && c.map.filter == Filter::Expr(X.into());
    if !ordered || matches!(c.ty(), ColType::Text | ColType::Bool) {
        return None;
    }
    let sql = q.aggregate(func.name(), &input.sql(arg), c.ty())?;
    match func.name() {
        // NaN is the largest number for some and the smallest for others.
        "min" | "max" if c.ty() != ColType::Float64 => Some((sql, column(c.map.clone()))),
        "sum" | "avg" => Some((sql, column(q.result(ty)?))),
        _ => None,
    }
}

fn top_rows(sort: &Sort) -> Option<Query> {
    let fetch = sort.fetch?;
    let input = query(&sort.input)?;
    // Already done in the previous round.
    if input.from.ends_with("/* top */) trevo_q") || !input.gives(sort.input.schema()) {
        return None;
    }
    let q = input.dialect();
    let mut keys = vec![];
    for e in &sort.expr {
        let i = position(&e.expr, sort.input.schema())?;
        let c = &input.columns[i];
        let comparable = c.map.key.as_ref().is_some_and(|k| k.expr == X) && c.map.null_filter;
        if !comparable || c.ty() == ColType::Text {
            return None;
        }
        let sql = input.sql(i);
        // Where NULL goes by default changes from one database to another.
        let (null, value) = if e.nulls_first { (0, 1) } else { (1, 0) };
        keys.push(format!("CASE WHEN {sql} IS NULL THEN {null} ELSE {value} END"));
        keys.push(format!("{sql}{}", if e.asc { "" } else { " DESC" }));
    }
    let (top, end) = q.limit(fetch);
    let rows = Some(input.rows.unwrap_or(u64::MAX).min(fetch as u64));
    let mut select: Vec<_> = (0..input.columns.len()).map(|i| (input.sql(i), input.columns[i].clone())).collect();
    let first = select.first_mut()?;
    first.0 = format!("{top}{}", first.0);
    Some(input.wrap(select, &format!(" ORDER BY {}{end} /* top */", keys.join(", ")), rows))
}
