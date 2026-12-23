//! A sum that goes past the largest `bigint` is an error, as in the databases.
//! DataFusion starts again from the smallest one. It runs after everything has been
//! decided, so what each database computes by itself isn't touched.

use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use datafusion::arrow::compute::kernels::numeric;
use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{exec_err, plan_err, DFSchema, ScalarValue};
use datafusion::error::Result;
use datafusion::execution::context::QueryPlanner;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, Volatility,
};
use datafusion::physical_expr::expressions::BinaryExpr as PhysicalBinary;
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_expr_common::datum::apply;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};

use super::{floats, rewrites, unordered};

#[derive(Debug)]
pub struct Careful;

#[async_trait]
impl QueryPlanner for Careful {
    async fn create_physical_plan(&self, plan: &LogicalPlan, state: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = plan.clone().transform_up_with_subqueries(operations)?.data;
        let plan = plan.transform_up_with_subqueries(|node| rewrites::in_wider_types(node, sums))?.data;
        let plan = plan.transform_up_with_subqueries(floats::one_zero)?.data;
        let plan = DefaultPhysicalPlanner::default().create_physical_plan(&plan, state).await?;
        unordered::mark(&plan);
        Ok(plan)
    }
}

/// A sum has room for more than what fits in the result, and is cast back.
fn sums(name: &str, ty: &DataType) -> Option<DataType> {
    (name == "sum" && matches!(ty, DataType::Int64 | DataType::UInt64)).then_some(DataType::Decimal128(38, 0))
}

fn operations(node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    if matches!(node, LogicalPlan::TableScan(_)) {
        return Ok(Transformed::no(node));
    }
    let schema = merge_schema(&node.inputs());
    let names = NamePreserver::new(&node);
    node.map_expressions(|e| {
        let name = names.save(&e);
        Ok(e.transform_up(|e| checked(e, &schema))?.update_data(|e| name.restore(e)))
    })
}

fn checked(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = &e else { return Ok(Transformed::no(e)) };
    if !matches!(op, Operator::Plus | Operator::Minus | Operator::Multiply) {
        return Ok(Transformed::no(e));
    }
    let types = (left.get_type(schema), right.get_type(schema));
    match types {
        (Ok(a), Ok(b)) if a.is_integer() && a == b => {
            let function = ScalarUDF::new_from_impl(Checked(*op));
            Ok(Transformed::yes(function.call(vec![left.as_ref().clone(), right.as_ref().clone()])))
        }
        _ => Ok(Transformed::no(e)),
    }
}

/// The operation that one of these does, for the databases.
pub fn operation(e: &Arc<dyn PhysicalExpr>) -> Option<PhysicalBinary> {
    let call = e.downcast_ref::<ScalarFunctionExpr>()?;
    let Checked(op) = call.fun().inner().downcast_ref::<Checked>()?;
    Some(PhysicalBinary::new(call.args()[0].clone(), *op, call.args()[1].clone()))
}

/// Two constants, that would be computed before the plan is ready.
pub fn constants(node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    node.apply_expressions(|e| {
        e.apply(|e| {
            let Expr::BinaryExpr(BinaryExpr { left, op, right }) = e else {
                return Ok(TreeNodeRecursion::Continue);
            };
            let whole = |e: &Expr| match e {
                Expr::Literal(ScalarValue::Int64(v), _) => *v,
                _ => None,
            };
            if let (Some(a), Some(b)) = (whole(left), whole(right)) {
                let result = match op {
                    Operator::Plus => a.checked_add(b),
                    Operator::Minus => a.checked_sub(b),
                    Operator::Multiply => a.checked_mul(b),
                    _ => Some(0),
                };
                if result.is_none() {
                    return plan_err!("{a} {op} {b} doesn't fit in a bigint; cast one of them to decimal(38, 0)");
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
    })?;
    Ok(Transformed::no(node))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Checked(Operator);

impl ScalarUDFImpl for Checked {
    fn name(&self) -> &str {
        match self.0 {
            Operator::Plus => "plus",
            Operator::Minus => "minus",
            _ => "times",
        }
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: LazyLock<Signature> = LazyLock::new(|| Signature::any(2, Volatility::Immutable));
        &SIGNATURE
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let done = match self.0 {
            Operator::Plus => apply(&args.args[0], &args.args[1], numeric::add),
            Operator::Minus => apply(&args.args[0], &args.args[1], numeric::sub),
            _ => apply(&args.args[0], &args.args[1], numeric::mul),
        };
        done.or_else(|e| match e.to_string().to_lowercase().contains("overflow") {
            true => {
                exec_err!("the result doesn't fit in the type {}; cast one of the values to decimal(38, 0)", args.return_type())
            }
            false => Err(e),
        })
    }
}
