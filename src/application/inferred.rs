//! With `a.id = b.big`, DataFusion copies a filter over `a.id` to `b.big`, to read fewer
//! rows. When the filter computes something, the copy also computes it for the rows of `b`
//! that the join would leave out, and `b.big * 2` may be an error that the query doesn't have.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator};
use datafusion::optimizer::optimizer::ApplyOrder;
use datafusion::optimizer::push_down_filter::PushDownFilter;
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};

/// In the place of the one of DataFusion, which it uses.
#[derive(Debug, Default)]
pub struct PushDown(PushDownFilter);

impl OptimizerRule for PushDown {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.0.apply_order()
    }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let fails = match &plan {
            LogicalPlan::Join(join) => join.filter.as_ref().is_some_and(|f| may_fail(f, &join.schema)),
            LogicalPlan::Filter(filter) => match filter.input.as_ref() {
                LogicalPlan::Join(join) => {
                    let on = join.filter.as_ref().is_some_and(|f| may_fail(f, &join.schema));
                    on || may_fail(&filter.predicate, &join.schema)
                }
                _ => false,
            },
            _ => false,
        };
        if !fails {
            return self.0.rewrite(plan, config);
        }
        // It only copies filters between plain columns.
        let plan = keys(plan, |key| match key {
            Expr::Column(_) => key.alias(KEY),
            key => key,
        })?;
        let done = self.0.rewrite(plan, config)?;
        done.map_data(|plan| {
            keys(plan, |key| match key {
                Expr::Alias(alias) if alias.name == KEY => *alias.expr,
                key => key,
            })
        })
    }
}

const KEY: &str = "__trevo_key";

/// Changes the left keys of the first join, which is the plan or right under it.
fn keys(plan: LogicalPlan, change: impl Fn(Expr) -> Expr) -> Result<LogicalPlan> {
    let mut found = false;
    let done = plan.transform_down(|node| match node {
        LogicalPlan::Join(mut join) if !found => {
            found = true;
            join.on = join.on.into_iter().map(|(left, right)| (change(left), right)).collect();
            Ok(Transformed::new(LogicalPlan::Join(join), true, datafusion::common::tree_node::TreeNodeRecursion::Stop))
        }
        node => Ok(Transformed::no(node)),
    })?;
    Ok(done.data)
}

/// An arithmetic that goes out of its type, a division by zero, or a text that isn't a number.
fn may_fail(e: &Expr, schema: &DFSchema) -> bool {
    e.exists(|e| {
        Ok(match e {
            Expr::BinaryExpr(BinaryExpr { left, op, .. }) => match op {
                Operator::Divide | Operator::Modulo => true,
                Operator::Plus | Operator::Minus | Operator::Multiply => !left.get_type(schema)?.is_floating(),
                _ => false,
            },
            Expr::Cast(cast) => !fits(&cast.expr.get_type(schema)?, cast.field.data_type()),
            _ => false,
        })
    })
    .unwrap_or(true)
}

/// Whether every value of one type has a place in the other.
fn fits(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    match (from, to) {
        (a, b) if a == b => true,
        (_, Utf8 | LargeUtf8 | Utf8View | Float32 | Float64) => !matches!(from, Utf8 | LargeUtf8 | Utf8View) || !to.is_floating(),
        (Date32 | Timestamp(..), Date32 | Timestamp(..)) => true,
        (Int8 | Int16 | Int32, Int64) | (Int8 | Int16, Int32) | (Int8, Int16) => true,
        _ => false,
    }
}
