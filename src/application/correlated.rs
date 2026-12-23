//! `(select sum(s.total) from sales s where s.day <= x.day)`: a subquery with one value
//! whose condition isn't only `=`. The planner has no way to run it. Here each row gets
//! a number, is joined with the rows of the subquery, and these are aggregated by it.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, JoinType, Result, ScalarValue};
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::{conjunction, split_conjunction_owned};
use datafusion::logical_expr::{
    col, lit, when, Aggregate, BinaryExpr, Expr, ExprSchemable, Filter, LogicalPlan, LogicalPlanBuilder, Operator, Subquery,
};

use super::rewrites::is_subquery;

const ROW: &str = "__trevo_row";
const THERE: &str = "__trevo_there";

/// `made` tells the names of one use from those of another.
pub fn node(plan: LogicalPlan, made: &mut usize) -> Result<Transformed<LogicalPlan>> {
    let input = match &plan {
        LogicalPlan::Projection(p) => p.input.clone(),
        LogicalPlan::Filter(f) => f.input.clone(),
        _ => return Ok(Transformed::no(plan)),
    };
    // Every column outside is a key of the aggregation, so only those that are used.
    let mut used: BTreeSet<Column> = BTreeSet::new();
    let mut hard = vec![];
    for e in plan.expressions() {
        e.apply(|e| {
            if let Some(s) = inside(e) {
                used.extend(s.outer_ref_columns.iter().filter_map(taken));
            }
            match e {
                Expr::ScalarSubquery(s) if !hard.contains(s) => hard.push(s.clone()),
                _ => {}
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
    }
    match &plan {
        LogicalPlan::Filter(_) => used.extend(input.schema().columns()),
        _ => used.extend(plan.expressions().iter().flat_map(|e| e.column_refs().into_iter().cloned())),
    }
    let mut below = input.as_ref().clone();
    let kept: Vec<Column> = input.schema().columns().into_iter().filter(|c| used.contains(c)).collect();
    if kept.len() < input.schema().fields().len() {
        below = LogicalPlanBuilder::from(below).project(kept.into_iter().map(Expr::Column))?.build()?;
    }
    let mut values: Vec<(Subquery, Expr)> = vec![];
    for subquery in hard {
        if let Some((with, value)) = beside(&below, &subquery, *made)? {
            *made += 1;
            below = with;
            values.push((subquery, value));
        }
    }
    if values.is_empty() {
        return Ok(Transformed::no(plan));
    }
    let names = NamePreserver::new(&plan);
    let replaced = |e: Expr| -> Result<Expr> {
        let name = names.save(&e);
        let e = e.transform_up(|e| {
            let found = match &e {
                Expr::ScalarSubquery(s) => values.iter().find(|(v, _)| v == s).map(|(_, value)| value.clone()),
                _ => None,
            };
            Ok(found.map_or_else(|| Transformed::no(e), Transformed::yes))
        })?;
        Ok(name.restore(e.data))
    };
    let exprs = plan.expressions().into_iter().map(replaced).collect::<Result<Vec<_>>>()?;
    let below = LogicalPlanBuilder::from(below);
    Ok(Transformed::yes(match &plan {
        LogicalPlan::Projection(_) => below.project(exprs)?.build()?,
        _ => {
            let kept: Vec<Expr> = input.schema().columns().into_iter().map(Expr::Column).collect();
            below.filter(conjunction(exprs).unwrap_or_else(|| lit(true)))?.project(kept)?.build()?
        }
    }))
}

/// The rows of `outer` with one more column, and the value of the subquery from it.
fn beside(outer: &LogicalPlan, subquery: &Subquery, made: usize) -> Result<Option<(LogicalPlan, Expr)>> {
    if subquery.outer_ref_columns.is_empty() {
        return Ok(None);
    }
    let mut having = vec![];
    let Some((aggregate, values)) = above(&subquery.subquery, made, &mut having)? else { return Ok(None) };
    let Some(mut inner) = under(&aggregate.input)? else { return Ok(None) };
    let known = outer.schema().columns();
    let ours = subquery.outer_ref_columns.iter().all(|e| taken(e).is_some_and(|c| known.contains(&c)));
    if !ours
        || inner.conditions.iter().all(easy)
        || inner.conditions.iter().any(|c| c.exists(|e| Ok(is_subquery(e))).unwrap_or(true))
    {
        return Ok(None);
    }
    // The same table may be on both sides.
    let names: HashMap<Column, Expr> = inner
        .base
        .schema()
        .columns()
        .into_iter()
        .enumerate()
        .map(|(i, c)| (c, Expr::Column(Column::new_unqualified(format!("__trevo_c{made}_{i}")))))
        .collect();
    let mut list = vec![lit(true).alias(format!("{THERE}{made}"))];
    for (i, c) in inner.base.schema().columns().into_iter().enumerate() {
        list.push(Expr::Column(c).alias(format!("__trevo_c{made}_{i}")));
    }
    let renamed = LogicalPlanBuilder::from(inner.base).project(list)?.build()?;
    let mut on = vec![];
    for condition in inner.conditions {
        on.push(outside(with(condition, &names)?)?);
    }
    for (_, e) in &mut inner.given {
        *e = with(e.clone(), &names)?;
    }
    let given: HashMap<Column, Expr> = inner.given.into_iter().collect();

    let row = format!("{ROW}{made}");
    let there = col(format!("{THERE}{made}"));
    let mut aggregates = vec![];
    for (i, e) in aggregate.aggr_expr.iter().enumerate() {
        let Expr::AggregateFunction(mut f) = e.clone().unalias() else { return Ok(None) };
        // A row that found nothing is still there, to be counted as none.
        let only = f.params.filter.take().map_or_else(|| there.clone(), |f| f.and(there.clone()));
        f.params.filter = Some(Box::new(only));
        aggregates.push(outside(with(Expr::AggregateFunction(f), &given)?)?.alias(format!("__trevo_v{made}_{i}")));
    }
    let groups: Vec<Expr> = std::iter::once(col(row.as_str())).chain(known.into_iter().map(Expr::Column)).collect();
    let joined = LogicalPlanBuilder::from(outer.clone())
        .window(vec![row_number().alias(row.as_str())])?
        .join_on(renamed, JoinType::Left, on)?
        .aggregate(groups, aggregates)?
        .build()?;
    let mut value = outside(values.into_iter().next().expect("it has one column").1)?;
    for condition in having {
        let nothing = ScalarValue::try_from(&value.get_type(joined.schema())?)?;
        value = when(outside(condition)?, value).otherwise(lit(nothing))?;
    }
    Ok(Some((joined, value)))
}

type Given = Vec<(Column, Expr)>;

/// What comes after the aggregation, written with its results.
fn above<'a>(plan: &'a LogicalPlan, made: usize, having: &mut Vec<Expr>) -> Result<Option<(&'a Aggregate, Given)>> {
    let (input, list) = match plan {
        LogicalPlan::Aggregate(a) if a.group_expr.is_empty() => {
            let one = |(i, c)| (c, Expr::Column(Column::new_unqualified(format!("__trevo_v{made}_{i}"))));
            return Ok(Some((a, plan.schema().columns().into_iter().enumerate().map(one).collect())));
        }
        LogicalPlan::Projection(p) => (&p.input, Some(&p.expr)),
        LogicalPlan::SubqueryAlias(a) => (&a.input, None),
        LogicalPlan::Filter(f) => (&f.input, None),
        _ => return Ok(None),
    };
    let Some((aggregate, given)) = above(input, made, having)? else { return Ok(None) };
    if let LogicalPlan::Filter(f) = plan {
        having.push(with(f.predicate.clone(), &given.iter().cloned().collect())?);
    }
    Ok(Some((aggregate, renamed(plan, list, given)?)))
}

fn inside(e: &Expr) -> Option<&Subquery> {
    match e {
        Expr::ScalarSubquery(s) => Some(s),
        Expr::Exists(e) => Some(&e.subquery),
        Expr::InSubquery(e) => Some(&e.subquery),
        Expr::SetComparison(e) => Some(&e.subquery),
        _ => None,
    }
}

fn taken(e: &Expr) -> Option<Column> {
    match e {
        Expr::OuterReferenceColumn(_, c) => Some(c.clone()),
        _ => None,
    }
}

struct Inner {
    /// It doesn't use anything from outside.
    base: LogicalPlan,
    conditions: Vec<Expr>,
    given: Given,
}

/// What comes before the aggregation, with the conditions that use the row outside apart.
fn under(plan: &LogicalPlan) -> Result<Option<Inner>> {
    if plan.all_out_ref_exprs().is_empty() {
        let given = plan.schema().columns().into_iter().map(|c| (c.clone(), Expr::Column(c))).collect();
        return Ok(Some(Inner { base: plan.clone(), conditions: vec![], given }));
    }
    let (input, list) = match plan {
        LogicalPlan::Projection(p) => (&p.input, Some(&p.expr)),
        LogicalPlan::SubqueryAlias(a) => (&a.input, None),
        LogicalPlan::Filter(f) => (&f.input, None),
        _ => return Ok(None),
    };
    let Some(mut inner) = under(input)? else { return Ok(None) };
    if let LogicalPlan::Filter(f) = plan {
        let given = inner.given.iter().cloned().collect();
        for condition in split_conjunction_owned(f.predicate.clone()) {
            let condition = with(condition, &given)?;
            match uses_outside(&condition) {
                true => inner.conditions.push(condition),
                false => inner.base = LogicalPlan::Filter(Filter::try_new(condition, Arc::new(inner.base))?),
            }
        }
    }
    inner.given = renamed(plan, list, inner.given)?;
    Ok(Some(inner))
}

/// The columns of a node, written as those that come from below it.
fn renamed(plan: &LogicalPlan, list: Option<&Vec<Expr>>, given: Given) -> Result<Given> {
    let columns = plan.schema().columns().into_iter();
    match list {
        Some(list) => {
            let given = given.into_iter().collect();
            columns.zip(list).map(|(c, e)| Ok((c, with(e.clone().unalias(), &given)?))).collect()
        }
        None => Ok(columns.zip(given).map(|(c, (_, e))| (c, e)).collect()),
    }
}

fn with(e: Expr, given: &HashMap<Column, Expr>) -> Result<Expr> {
    let e = e.transform_up(|e| {
        let found = match &e {
            Expr::Column(c) => given.get(c).cloned(),
            _ => None,
        };
        Ok(found.map_or_else(|| Transformed::no(e), Transformed::yes))
    })?;
    Ok(e.data)
}

/// The row outside is now beside.
fn outside(e: Expr) -> Result<Expr> {
    let e = e.transform_up(|e| match e {
        Expr::OuterReferenceColumn(_, c) => Ok(Transformed::yes(Expr::Column(c))),
        e => Ok(Transformed::no(e)),
    })?;
    Ok(e.data)
}

/// Including what a subquery inside of it takes.
fn uses_outside(e: &Expr) -> bool {
    let takes = |s: &Subquery| !s.outer_ref_columns.is_empty();
    e.exists(|e| Ok(matches!(e, Expr::OuterReferenceColumn(..)) || inside(e).is_some_and(takes))).unwrap_or(true)
}

/// `s.id = x.id`, which the planner turns into a join by itself, and faster.
fn easy(condition: &Expr) -> bool {
    let Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) = condition else { return false };
    let inner = |e: &Expr| !uses_outside(e);
    let outer = |e: &Expr| e.column_refs().is_empty();
    (inner(left) && outer(right)) || (inner(right) && outer(left))
}
