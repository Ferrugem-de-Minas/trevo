//! What DataFusion doesn't plan, or answers with less precision than it could,
//! written in a way that it does.
//!
//! - A subquery in the ON of a join or inside an aggregation or a window becomes a column
//!   of the table that it depends on.
//! - What an IN takes from its subquery gets a name of its own, or the planner
//!   loses it when the conditions of the subquery use the same column.
//! - The average and the division of decimals are rounded, not cut.

use std::cell::Cell;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{plan_err, Column, DFSchema, JoinType};
use datafusion::error::Result;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::{conjunction, merge_schema, split_conjunction_owned};
use datafusion::logical_expr::{
    cast, Aggregate, BinaryExpr, Expr, ExprSchemable, Filter, Join, LogicalPlan, LogicalPlanBuilder, Operator, Projection, Window,
};
use datafusion::optimizer::AnalyzerRule;

#[derive(Debug)]
pub struct Rewrites;

impl AnalyzerRule for Rewrites {
    fn name(&self) -> &str {
        "trevo_rewrites"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        let marks = Marks(Cell::new(0));
        let plan = plan.transform_up_with_subqueries(name_in)?.data;
        let plan = plan.transform_up_with_subqueries(|node| match node {
            LogicalPlan::Join(join) => marks.join(join),
            LogicalPlan::Aggregate(aggregate) => marks.aggregate(aggregate),
            LogicalPlan::Window(window) => marks.window(window),
            node => Ok(Transformed::no(node)),
        })?;
        let plan = plan.data.transform_up_with_subqueries(divisions)?.data;
        Ok(plan.transform_up_with_subqueries(averages)?.data)
    }
}

fn is_subquery(e: &Expr) -> bool {
    matches!(e, Expr::Exists(_) | Expr::InSubquery(_) | Expr::ScalarSubquery(_) | Expr::SetComparison(_))
}

fn has_subquery(e: &Expr) -> bool {
    e.exists(|e| Ok(is_subquery(e))).unwrap_or(false)
}

fn name_in(node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let names = NamePreserver::new(&node);
    node.map_expressions(|e| {
        let name = names.save(&e);
        let e = e.transform_up(|e| {
            let Expr::InSubquery(mut found) = e else { return Ok(Transformed::no(e)) };
            if found.subquery.outer_ref_columns.is_empty() {
                return Ok(Transformed::no(Expr::InSubquery(found)));
            }
            let (mut list, input) = match found.subquery.subquery.as_ref() {
                LogicalPlan::Projection(p) => (p.expr.clone(), p.input.clone()),
                other => (other.schema().columns().into_iter().map(Expr::Column).collect(), found.subquery.subquery.clone()),
            };
            list = list.into_iter().map(|e| e.unalias().alias("__trevo_in")).collect();
            let plan = LogicalPlan::Projection(Projection::try_new(list, input)?);
            found.subquery = found.subquery.with_plan(Arc::new(plan));
            Ok(Transformed::yes(Expr::InSubquery(found)))
        })?;
        Ok(e.update_data(|e| name.restore(e)))
    })
}

/// The columns that a subquery takes from the query around it.
fn needs(e: &Expr) -> Vec<Column> {
    let (outside, compared) = match e {
        Expr::Exists(e) => (&e.subquery.outer_ref_columns, None),
        Expr::InSubquery(e) => (&e.subquery.outer_ref_columns, Some(&e.expr)),
        Expr::ScalarSubquery(s) => (&s.outer_ref_columns, None),
        Expr::SetComparison(e) => (&e.subquery.outer_ref_columns, Some(&e.expr)),
        _ => return vec![],
    };
    let outside = outside.iter().filter_map(|e| match e {
        Expr::OuterReferenceColumn(_, column) => Some(column.clone()),
        _ => None,
    });
    outside.chain(compared.into_iter().flat_map(|e| e.column_refs().into_iter().cloned())).collect()
}

/// The columns of `plan` under the names of `schema`, in the same order.
fn named_as(plan: LogicalPlan, schema: &DFSchema, change: impl Fn(usize, Expr) -> Expr) -> Result<LogicalPlan> {
    let columns = plan.schema().columns();
    let columns = schema.iter().zip(columns).enumerate().map(|(i, ((qualifier, field), column))| {
        let same = column.name == *field.name() && column.relation.as_ref() == qualifier;
        match change(i, Expr::Column(column)) {
            e @ Expr::Column(_) if same => e,
            e => e.alias_qualified(qualifier.cloned(), field.name()),
        }
    });
    Ok(LogicalPlan::Projection(Projection::try_new(columns.collect(), Arc::new(plan))?))
}

/// Makes the names of the new columns.
struct Marks(Cell<usize>);

impl Marks {
    /// Takes the subqueries out of `e` and gives them to `take`, with what they need.
    fn extract(&self, e: Expr, mut take: impl FnMut(&[Column], Expr) -> Result<()>) -> Result<Expr> {
        let e = e.transform_down(|e| {
            if !is_subquery(&e) {
                return Ok(Transformed::no(e));
            }
            let name = format!("__trevo_mark{}", self.0.get());
            take(&needs(&e), e.alias(&name))?;
            self.0.set(self.0.get() + 1);
            Ok(Transformed::new(Expr::Column(Column::from_name(name)), true, TreeNodeRecursion::Jump))
        })?;
        Ok(e.data)
    }

    fn join(&self, join: Join) -> Result<Transformed<LogicalPlan>> {
        if !join.filter.as_ref().is_some_and(has_subquery) {
            return Ok(Transformed::no(LogicalPlan::Join(join)));
        }
        let mut join = join;
        let conditions = split_conjunction_owned(join.filter.take().unwrap());
        let (with, without): (Vec<_>, Vec<_>) = conditions.into_iter().partition(has_subquery);
        if join.join_type == JoinType::Inner {
            join.filter = conjunction(without);
            let filter = Filter::try_new(conjunction(with).unwrap(), Arc::new(LogicalPlan::Join(join)))?;
            return Ok(Transformed::yes(LogicalPlan::Filter(filter)));
        }
        let (mut left, mut right) = (vec![], vec![]);
        let mut conditions = without;
        for condition in with {
            conditions.push(self.extract(condition, |needed, mark| {
                let of = |plan: &LogicalPlan| needed.iter().any(|c| plan.schema().has_column(c));
                match (of(&join.left), of(&join.right)) {
                    // Nobody can calculate it before the join.
                    (true, true) => {
                        return plan_err!(
                            "a subquery in the ON of a LEFT, RIGHT or FULL JOIN can't use columns of both sides of the join"
                        )
                    }
                    (true, false) => left.push(mark),
                    _ => right.push(mark),
                }
                Ok(())
            })?);
        }
        let schema = join.schema.clone();
        let left_width = join.left.schema().fields().len();
        let left_marks = left.len();
        join.left = with_columns(join.left, left)?;
        join.right = with_columns(join.right, right)?;
        join.filter = conjunction(conditions);
        let (on, filter) = (join.on, join.filter);
        let join = Join::try_new(
            join.left,
            join.right,
            on,
            filter,
            join.join_type,
            join.join_constraint,
            join.null_equality,
            join.null_aware,
        )?;
        // Without the new columns.
        let columns = join.schema.columns();
        let kept = (0..schema.fields().len()).map(|i| if i < left_width { i } else { i + left_marks });
        let kept: Vec<Expr> = kept.map(|i| Expr::Column(columns[i].clone())).collect();
        let plan = LogicalPlan::Projection(Projection::try_new(kept, Arc::new(LogicalPlan::Join(join)))?);
        Ok(Transformed::yes(plan))
    }

    fn aggregate(&self, aggregate: Aggregate) -> Result<Transformed<LogicalPlan>> {
        if !aggregate.group_expr.iter().chain(&aggregate.aggr_expr).any(has_subquery) {
            return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
        }
        let mut marks = vec![];
        let mut out = |list: Vec<Expr>| -> Result<Vec<Expr>> {
            let out = list.into_iter().map(|e| {
                self.extract(e, |_, mark| {
                    marks.push(mark);
                    Ok(())
                })
            });
            out.collect()
        };
        let (groups, values) = (out(aggregate.group_expr)?, out(aggregate.aggr_expr)?);
        let changed = Aggregate::try_new(with_columns(aggregate.input, marks)?, groups, values)?;
        Ok(Transformed::yes(named_as(LogicalPlan::Aggregate(changed), &aggregate.schema, |_, e| e)?))
    }

    fn window(&self, window: Window) -> Result<Transformed<LogicalPlan>> {
        if !window.window_expr.iter().any(has_subquery) {
            return Ok(Transformed::no(LogicalPlan::Window(window)));
        }
        let (mut marks, mut values) = (vec![], vec![]);
        for e in window.window_expr {
            values.push(self.extract(e, |_, mark| {
                marks.push(mark);
                Ok(())
            })?);
        }
        let (width, more) = (window.input.schema().fields().len(), marks.len());
        let changed = LogicalPlan::Window(Window::try_new(values, with_columns(window.input, marks)?)?);
        // Without the new columns.
        let columns = changed.schema().columns();
        let kept = window.schema.iter().enumerate().map(|(i, (qualifier, field))| {
            let column = Expr::Column(columns[if i < width { i } else { i + more }].clone());
            column.alias_qualified(qualifier.cloned(), field.name())
        });
        let plan = LogicalPlan::Projection(Projection::try_new(kept.collect(), Arc::new(changed))?);
        Ok(Transformed::yes(plan))
    }
}

fn with_columns(plan: Arc<LogicalPlan>, more: Vec<Expr>) -> Result<Arc<LogicalPlan>> {
    if more.is_empty() {
        return Ok(plan);
    }
    let all = plan.schema().columns().into_iter().map(Expr::Column).chain(more).collect::<Vec<_>>();
    Ok(Arc::new(LogicalPlanBuilder::from(plan.as_ref().clone()).project(all)?.build()?))
}

/// Digits that are calculated only to round the last one.
const GUARD: u8 = 2;

/// The same decimal with room for them, in 76 digits when `room` more don't fit in 38.
fn wider(ty: &DataType, room: u8) -> Option<DataType> {
    match *ty {
        DataType::Decimal128(p, s) if s >= 0 && p + GUARD + room <= 38 => Some(DataType::Decimal128(p + GUARD, s + GUARD as i8)),
        DataType::Decimal128(p, s) if s >= 0 => Some(DataType::Decimal256(p + GUARD, s + GUARD as i8)),
        _ => None,
    }
}

/// The average over a window. What it gives is cast back, under the same name.
fn window_averages(window: Window) -> Result<Transformed<LogicalPlan>> {
    let (input, before) = (window.input.schema().clone(), window.schema.clone());
    let first = input.fields().len();
    let (mut values, mut changed) = (vec![], vec![]);
    for (i, e) in window.window_expr.iter().enumerate() {
        let done = e.clone().transform_down(|e| {
            let Expr::WindowFunction(mut f) = e else { return Ok(Transformed::no(e)) };
            let wide = match (&f.params.args[..], f.fun.name()) {
                ([arg], "avg") => wider(&arg.get_type(input.as_ref())?, 14),
                _ => None,
            };
            let yes = wide.is_some();
            if let Some(wide) = wide {
                f.params.args = vec![cast(f.params.args.remove(0), wide)];
            }
            Ok(Transformed::new(Expr::WindowFunction(f), yes, TreeNodeRecursion::Jump))
        })?;
        if done.transformed {
            changed.push(first + i);
        }
        values.push(done.data);
    }
    if changed.is_empty() {
        return Ok(Transformed::no(LogicalPlan::Window(window)));
    }
    let plan = LogicalPlan::Window(Window::try_new(values, window.input)?);
    let plan = named_as(plan, &before, |i, e| match changed.contains(&i) {
        true => cast(e, before.field(i).data_type().clone()),
        false => e,
    })?;
    Ok(Transformed::yes(plan))
}

fn averages(node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let mut aggregate = match node {
        LogicalPlan::Aggregate(aggregate) => aggregate,
        LogicalPlan::Window(window) => return window_averages(window),
        node => return Ok(Transformed::no(node)),
    };
    let before = aggregate.schema.clone();
    let first = before.fields().len() - aggregate.aggr_expr.len();
    let mut changed = vec![];
    for (i, e) in aggregate.aggr_expr.iter_mut().enumerate() {
        let input = aggregate.input.schema();
        let done = e.clone().transform_down(|e| {
            let Expr::AggregateFunction(AggregateFunction { func, mut params }) = e else { return Ok(Transformed::no(e)) };
            let wide = match (&params.args[..], func.name()) {
                // 10 for the sum, 4 for the average.
                ([arg], "avg") => wider(&arg.get_type(input.as_ref())?, 14),
                _ => None,
            };
            let yes = wide.is_some();
            if let Some(wide) = wide {
                params.args = vec![cast(params.args.remove(0), wide)];
            }
            Ok(Transformed::new(Expr::AggregateFunction(AggregateFunction { func, params }), yes, TreeNodeRecursion::Jump))
        })?;
        if done.transformed {
            *e = done.data;
            changed.push(first + i);
        }
    }
    if changed.is_empty() {
        return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
    }
    let plan = LogicalPlan::Aggregate(Aggregate::try_new(aggregate.input, aggregate.group_expr, aggregate.aggr_expr)?);
    let plan = named_as(plan, &before, |i, e| match changed.contains(&i) {
        true => cast(e, before.field(i).data_type().clone()),
        false => e,
    })?;
    Ok(Transformed::yes(plan))
}

fn divisions(node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    // Its columns are those of the table, and a filter there gains nothing.
    if matches!(node, LogicalPlan::TableScan(_)) {
        return Ok(Transformed::no(node));
    }
    let schema = merge_schema(&node.inputs());
    let names = NamePreserver::new(&node);
    node.map_expressions(|e| {
        let name = names.save(&e);
        let e = e.transform_up(|e| {
            let Expr::BinaryExpr(BinaryExpr { left, op: Operator::Divide, right }) = &e else { return Ok(Transformed::no(e)) };
            let (Ok(a), Ok(b)) = (left.get_type(&schema), right.get_type(&schema)) else { return Ok(Transformed::no(e)) };
            let DataType::Decimal128(p, s) = b else { return Ok(Transformed::no(e)) };
            // The division multiplies the left side by the scale of the right one.
            let Some(wide) = wider(&a, 4 + s.max(0) as u8) else { return Ok(Transformed::no(e)) };
            let result = e.get_type(&schema)?;
            let right = match wide {
                DataType::Decimal256(..) => Box::new(cast(right.as_ref().clone(), DataType::Decimal256(p, s))),
                _ => right.clone(),
            };
            let left = Box::new(cast(left.as_ref().clone(), wide));
            let exact = Expr::BinaryExpr(BinaryExpr { left, op: Operator::Divide, right });
            Ok(Transformed::yes(cast(exact, result)))
        })?;
        Ok(e.update_data(|e| name.restore(e)))
    })
}
