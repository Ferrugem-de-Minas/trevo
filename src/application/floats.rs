//! Decimals next to floating point numbers, as when an amount of SQLite meets
//! one of PostgreSQL. DataFusion turns the float into a decimal with 15 places,
//! which adds digits that nobody wrote: 999999999.999 stops being equal to
//! itself, and rows disappear from a join. Here the decimal becomes the float,
//! as in PostgreSQL. A constant is a number that somebody wrote, so it becomes
//! exactly that decimal.
//!
//! A `java.sql.Timestamp` next to a moment with a time zone is decided here too (see
//! `moments`), and a date plus an interval.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::expr::{InList, InSubquery, SetComparison, Sort as SortExpr};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{cast, Expr, ExprSchemable, LogicalPlan, Operator, Projection, Union};
use datafusion::optimizer::AnalyzerRule;

use super::moments::{instant, zoned};

/// Has to run before the types are made equal.
#[derive(Debug)]
pub struct Floats;

impl AnalyzerRule for Floats {
    fn name(&self) -> &str {
        "trevo_floats"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(plan.transform_up_with_subqueries(node)?.data)
    }
}

fn node(node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let node = match node {
        LogicalPlan::Union(union) => return self::union(union),
        LogicalPlan::Projection(mut outer) => {
            // `insert into t (moment) select ? from a`: the cast is over the column that has the parameter.
            if let LogicalPlan::Projection(inner) = outer.input.as_ref() {
                for e in &mut outer.expr {
                    let alias = if let Expr::Alias(a) = e { &mut a.expr } else { e };
                    let Expr::Cast(c) = alias else { continue };
                    let Expr::Column(column) = c.expr.as_ref() else { continue };
                    let given = inner.schema.maybe_index_of_column(column).map(|i| inner.expr[i].clone().unalias());
                    if let Some(moment) = given.filter(|_| zoned(c.field.data_type())).as_ref().and_then(instant) {
                        *c.expr = moment;
                    }
                }
            }
            LogicalPlan::Projection(outer)
        }
        LogicalPlan::Join(mut join) => {
            for (left, right) in &mut join.on {
                let types = [left.get_type(join.left.schema())?, right.get_type(join.right.schema())?];
                if mixed([(&*left, &types[0]), (&*right, &types[1])]) {
                    for (side, ty) in [left, right].into_iter().zip(&types) {
                        *side = float(side.clone(), ty);
                    }
                }
            }
            LogicalPlan::Join(join)
        }
        LogicalPlan::TableScan(_) | LogicalPlan::Dml(_) | LogicalPlan::Explain(_) | LogicalPlan::Analyze(_) => {
            return Ok(Transformed::no(node))
        }
        node => node,
    };
    let schema = merge_schema(&node.inputs());
    let names = NamePreserver::new(&node);
    let node = node.map_expressions(|e| {
        let name = names.save(&e);
        Ok(e.transform_up(|e| expression(e, &schema))?.update_data(|e| name.restore(e)))
    })?;
    // A column below may have another type now.
    Ok(Transformed::yes(node.data.recompute_schema()?))
}

fn compares(op: Operator) -> bool {
    use Operator::*;
    matches!(op, Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom)
}

fn is_float(ty: &DataType) -> bool {
    matches!(ty, DataType::Float32 | DataType::Float64)
}

fn is_decimal(ty: &DataType) -> bool {
    matches!(ty, DataType::Decimal128(..) | DataType::Decimal256(..))
}

/// A constant as the decimal that somebody wrote: 0.1 is 0.1, and not the float
/// closest to it.
fn exact(e: &Expr) -> Option<Expr> {
    match e {
        Expr::Literal(ScalarValue::Float64(Some(v)), metadata) if v.is_finite() => {
            // The shortest text that gives this number, never with an exponent.
            let text = v.to_string();
            let scale = text.split_once('.').map_or(0, |(_, places)| places.len());
            let digits = text.bytes().filter(u8::is_ascii_digit).count();
            let value = text.replace('.', "").parse().ok().filter(|_| digits <= 38)?;
            Some(Expr::Literal(ScalarValue::Decimal128(Some(value), digits as u8, scale as i8), metadata.clone()))
        }
        Expr::Literal(ScalarValue::Float64(None), _) => Some(e.clone()),
        // A parameter comes with its type.
        Expr::Cast(c) if matches!(c.expr.as_ref(), Expr::Literal(v, _) if v.data_type() == *c.field.data_type()) => {
            exact(&c.expr)
        }
        Expr::Negative(e) => Some(Expr::Negative(Box::new(exact(e)?))),
        Expr::Alias(a) => Some(exact(&a.expr)?.alias_qualified(a.relation.clone(), &a.name)),
        _ => None,
    }
}

fn mixed<'a>(all: impl IntoIterator<Item = (&'a Expr, &'a DataType)>) -> bool {
    let (mut floats, mut decimals) = (false, false);
    for (e, ty) in all {
        floats |= is_float(ty) && exact(e).is_none();
        decimals |= is_decimal(ty);
    }
    floats && decimals
}

fn float(e: Expr, ty: &DataType) -> Expr {
    if is_decimal(ty) {
        cast(e, DataType::Float64)
    } else {
        e
    }
}

fn whole_days(interval: &Expr) -> bool {
    match interval {
        Expr::Literal(ScalarValue::IntervalMonthDayNano(v), _) => v.is_none_or(|v| v.nanoseconds == 0),
        Expr::Literal(ScalarValue::IntervalDayTime(v), _) => v.is_none_or(|v| v.milliseconds == 0),
        Expr::Literal(ScalarValue::IntervalYearMonth(_), _) => true,
        Expr::Negative(e) => whole_days(e),
        _ => false,
    }
}

/// Values that will be compared with each other, or be in the same column.
fn align(all: &mut [&mut Expr], schema: &DFSchema) -> Result<bool> {
    let types = all.iter().map(|e| e.get_type(schema)).collect::<Result<Vec<_>>>()?;
    if types.iter().any(zoned) {
        let mut changed = false;
        for (e, moment) in all.iter_mut().filter_map(|e| Some((instant(e)?, e))).map(|(moment, e)| (e, moment)) {
            **e = moment;
            changed = true;
        }
        return Ok(changed);
    }
    if !types.iter().any(is_decimal) || !types.iter().any(is_float) {
        return Ok(false);
    }
    if !mixed(all.iter().map(|e| &**e).zip(&types)) {
        all.iter_mut().filter_map(|e| Some((exact(e)?, e))).for_each(|(number, e)| **e = number);
        return Ok(true);
    }
    for (e, ty) in all.iter_mut().zip(&types) {
        **e = float(e.clone(), ty);
    }
    Ok(true)
}

fn expression(mut e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let changed = match &mut e {
        Expr::BinaryExpr(b) if compares(b.op) => align(&mut [&mut b.left, &mut b.right], schema)?,
        Expr::Between(b) => align(&mut [&mut b.expr, &mut b.low, &mut b.high], schema)?,
        Expr::InList(InList { expr, list, .. }) => {
            align(&mut std::iter::once(expr.as_mut()).chain(list).collect::<Vec<_>>(), schema)?
        }
        Expr::InSubquery(InSubquery { expr, subquery, .. }) | Expr::SetComparison(SetComparison { expr, subquery, .. }) => {
            let given = subquery.subquery.schema().field(0).data_type().clone();
            let ty = expr.get_type(schema)?;
            let column = Expr::Column(subquery.subquery.schema().columns().swap_remove(0));
            let mixed = mixed([(expr.as_ref(), &ty), (&column, &given)]);
            if mixed {
                **expr = float(expr.as_ref().clone(), &ty);
                *subquery = subquery.with_plan(Arc::new(floats(&subquery.subquery, &[0])?));
            } else if let Some(moment) = instant(expr).filter(|_| zoned(&given)) {
                **expr = moment;
            } else if let Some(number) = exact(expr).filter(|_| is_decimal(&given)) {
                **expr = number;
            }
            true
        }
        Expr::Case(case) => {
            let compared = match &mut case.expr {
                Some(base) => {
                    let whens = case.when_then_expr.iter_mut().map(|(when, _)| when.as_mut());
                    align(&mut std::iter::once(base.as_mut()).chain(whens).collect::<Vec<_>>(), schema)?
                }
                None => false,
            };
            let results = case.when_then_expr.iter_mut().map(|(_, then)| then.as_mut());
            let results = results.chain(case.else_expr.as_deref_mut());
            align(&mut results.collect::<Vec<_>>(), schema)? || compared
        }
        Expr::ScalarFunction(f) if matches!(f.name(), "coalesce" | "nullif" | "greatest" | "least") => {
            align(&mut f.args.iter_mut().collect::<Vec<_>>(), schema)?
        }
        // A date plus some hours has an hour. Whole days, months and years give a date.
        Expr::BinaryExpr(b) if matches!(b.op, Operator::Plus | Operator::Minus) => {
            let types = [b.left.get_type(schema)?, b.right.get_type(schema)?];
            let day = |ty: &DataType| matches!(ty, DataType::Date32 | DataType::Date64);
            let date = match &types {
                [date, DataType::Interval(_)] if day(date) && !whole_days(&b.right) => Some(&mut b.left),
                [DataType::Interval(_), date] if day(date) && !whole_days(&b.left) => Some(&mut b.right),
                _ => None,
            };
            let found = date.is_some();
            if let Some(date) = date {
                **date = cast(date.as_ref().clone(), DataType::Timestamp(TimeUnit::Microsecond, None));
            }
            found
        }
        // As when it goes into a column with a time zone.
        Expr::Cast(c) if zoned(c.field.data_type()) => match instant(&c.expr) {
            Some(moment) => {
                *c.expr = moment;
                true
            }
            None => false,
        },
        _ => false,
    };
    Ok(if changed { Transformed::yes(e) } else { Transformed::no(e) })
}

/// -0.0 and 0.0 are the same number, but a sort puts one before the other, and then the
/// next key of the ORDER BY doesn't count. Adding 0.0 leaves only one of them.
pub fn one_zero(node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    fn key(sort: &mut SortExpr, schema: &DFSchema) -> Result<bool> {
        let ty = sort.expr.get_type(schema)?;
        if !is_float(&ty) {
            return Ok(false);
        }
        sort.expr = sort.expr.clone() + Expr::Literal(ScalarValue::new_zero(&ty)?, None);
        Ok(true)
    }
    fn keys(all: &mut [SortExpr], schema: &DFSchema) -> Result<bool> {
        all.iter_mut().try_fold(false, |changed, sort| Ok(key(sort, schema)? || changed))
    }
    match node {
        LogicalPlan::Sort(mut sort) => {
            let changed = keys(&mut sort.expr, sort.input.schema())?;
            Ok(Transformed::new_transformed(LogicalPlan::Sort(sort), changed))
        }
        LogicalPlan::Window(_) | LogicalPlan::Aggregate(_) => {
            let schema = merge_schema(&node.inputs());
            let names = NamePreserver::new(&node);
            node.map_expressions(|e| {
                let name = names.save(&e);
                let e = e.transform_up(|mut e| {
                    let changed = match &mut e {
                        Expr::WindowFunction(w) => keys(&mut w.params.order_by, &schema)?,
                        Expr::AggregateFunction(a) => keys(&mut a.params.order_by, &schema)?,
                        _ => false,
                    };
                    Ok(Transformed::new_transformed(e, changed))
                })?;
                Ok(e.update_data(|e| name.restore(e)))
            })
        }
        node => Ok(Transformed::no(node)),
    }
}

/// The same rows, with the decimals of these columns as floats.
fn floats(plan: &Arc<LogicalPlan>, columns: &[usize]) -> Result<LogicalPlan> {
    let schema = plan.schema();
    let list = schema.iter().zip(schema.columns()).enumerate().map(|(i, ((qualifier, field), column))| {
        let e = Expr::Column(column);
        match columns.contains(&i) && is_decimal(field.data_type()) {
            true => cast(e, DataType::Float64).alias_qualified(qualifier.cloned(), field.name()),
            false => e,
        }
    });
    Ok(LogicalPlan::Projection(Projection::try_new(list.collect(), plan.clone())?))
}

fn union(union: Union) -> Result<Transformed<LogicalPlan>> {
    let inputs = &union.inputs;
    let width = union.schema.fields().len();
    if inputs.iter().any(|p| p.schema().fields().len() != width) {
        return Ok(Transformed::no(LogicalPlan::Union(union)));
    }
    let column = |plan: &LogicalPlan, i: usize| match plan {
        LogicalPlan::Projection(p) => p.expr[i].clone(),
        plan => Expr::Column(plan.schema().columns().swap_remove(i)),
    };
    let mixes = |i: &usize| {
        let all: Vec<Expr> = inputs.iter().map(|p| column(p, *i)).collect();
        mixed(all.iter().zip(inputs.iter().map(|p| p.schema().field(*i).data_type())))
    };
    let columns: Vec<usize> = (0..width).filter(mixes).collect();
    let inputs = match columns.is_empty() {
        true => inputs.clone(),
        false => inputs.iter().map(|p| floats(p, &columns).map(Arc::new)).collect::<Result<_>>()?,
    };
    let decimal = |i: usize| inputs.iter().any(|p| is_decimal(p.schema().field(i).data_type()));
    let written = |plan: &Arc<LogicalPlan>| -> Result<Arc<LogicalPlan>> {
        let LogicalPlan::Projection(p) = plan.as_ref() else { return Ok(plan.clone()) };
        let list = p.expr.iter().enumerate().map(|(i, e)| {
            let (qualifier, field) = p.schema.qualified_field(i);
            match exact(e).filter(|_| decimal(i) && is_float(field.data_type())) {
                Some(number) => number.unalias().alias_qualified(qualifier.cloned(), field.name()),
                None => e.clone(),
            }
        });
        Ok(Arc::new(LogicalPlan::Projection(Projection::try_new(list.collect(), p.input.clone())?)))
    };
    let inputs = inputs.iter().map(written).collect::<Result<_>>()?;
    Ok(Transformed::yes(LogicalPlan::Union(Union::try_new_with_loose_types(inputs)?)))
}
