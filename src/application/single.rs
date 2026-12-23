//! `(select c.name from customers c where c.id = o.customer)`: a subquery with one value
//! for each row. The planner only takes one that is aggregated, so here it is, by a
//! function that keeps the value and whether there was another row. The error comes from
//! `trevo_only`, after the join: more than one row for a customer without orders is fine.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StructArray};
use datafusion::arrow::datatypes::{DataType, Field, Fields};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{exec_err, Result, ScalarValue};
use datafusion::functions_aggregate::expr_fn::first_value;
use datafusion::logical_expr::expr::Sort as SortExpr;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, Expr, FetchType, LogicalPlan, LogicalPlanBuilder,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, SkipType, Subquery, Volatility,
};

const NAME: &str = "__trevo_one";

/// The same value, from a subquery that the planner takes. Nothing, when it already does.
pub fn value(subquery: &Subquery) -> Result<Option<Expr>> {
    if subquery.outer_ref_columns.is_empty() || aggregated(&subquery.subquery) {
        return Ok(None);
    }
    let with = |plan: LogicalPlan| Expr::ScalarSubquery(subquery.with_plan(Arc::new(plan)));
    let first = |plan: &LogicalPlan| Expr::Column(plan.schema().columns().swap_remove(0));
    // Another type for the only column, which can be given to the value afterwards.
    if let LogicalPlan::Projection(p) = subquery.subquery.as_ref() {
        let one = matches!(p.input.as_ref(), LogicalPlan::Limit(_) | LogicalPlan::Distinct(_));
        if one && p.input.schema().fields().len() == 1 && !p.expr[0].contains_outer() {
            let Some(inside) = value(&subquery.with_plan(p.input.clone()))? else { return Ok(None) };
            let whole = p.expr[0].clone().unalias().transform_up(|e| match e {
                Expr::Column(_) => Ok(Transformed::yes(inside.clone())),
                e => Ok(Transformed::no(e)),
            })?;
            return Ok(Some(whole.data));
        }
    }
    if let LogicalPlan::Limit(limit) = subquery.subquery.as_ref() {
        let one = matches!(limit.get_fetch_type()?, FetchType::Literal(Some(1)));
        if !one || !matches!(limit.get_skip_type()?, SkipType::Literal(0)) {
            return Ok(None);
        }
        let (picked, input) = match limit.input.as_ref() {
            LogicalPlan::Projection(p) => (p.expr[0].clone().unalias(), p.input.clone()),
            other => (first(other), limit.input.clone()),
        };
        let (order, input): (Vec<SortExpr>, _) = match input.as_ref() {
            LogicalPlan::Sort(sort) => (sort.expr.clone(), sort.input.clone()),
            _ => (vec![], input),
        };
        let chosen = first_value(picked, order).alias(NAME);
        return Ok(Some(with(LogicalPlanBuilder::from(input).aggregate(Vec::<Expr>::new(), vec![chosen])?.build()?)));
    }
    // Two equal rows are only one with DISTINCT.
    let (input, distinct) = match subquery.subquery.as_ref() {
        LogicalPlan::Distinct(datafusion::logical_expr::Distinct::All(input)) => (input.clone(), true),
        _ => (subquery.subquery.clone(), false),
    };
    // Its own name would be taken for the column of the condition, if it is the same.
    let input = match input.as_ref() {
        LogicalPlan::Projection(p) => {
            LogicalPlanBuilder::from(p.input.clone()).project([p.expr[0].clone().unalias().alias(NAME)])
        }
        other => LogicalPlanBuilder::from(input.clone()).project([first(other).alias(NAME)]),
    };
    let input = Arc::new(input?.build()?);
    let column = first(&input);
    let single = AggregateUDF::new_from_impl(Single { distinct, signature: Signature::any(1, Volatility::Immutable) });
    let plan = LogicalPlanBuilder::from(input.as_ref().clone());
    let plan = plan.aggregate(Vec::<Expr>::new(), vec![single.call(vec![column]).alias(NAME)])?.build()?;
    let only = ScalarUDF::new_from_impl(Only(Signature::any(1, Volatility::Immutable)));
    Ok(Some(only.call(vec![with(plan)])))
}

/// `max(x)`, without a GROUP BY, always gives one row.
fn aggregated(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Projection(p) => aggregated(&p.input),
        LogicalPlan::SubqueryAlias(a) => aggregated(&a.input),
        LogicalPlan::Filter(f) => aggregated(&f.input),
        LogicalPlan::Sort(s) => aggregated(&s.input),
        LogicalPlan::Limit(l) => aggregated(&l.input),
        LogicalPlan::Aggregate(a) => a.group_expr.is_empty(),
        _ => false,
    }
}

fn fields(value: &DataType) -> Fields {
    vec![Field::new("value", value.clone(), true), Field::new("many", DataType::Boolean, true)].into()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Single {
    distinct: bool,
    signature: Signature,
}

impl AggregateUDFImpl for Single {
    fn name(&self) -> &str {
        if self.distinct {
            "trevo_single_distinct"
        } else {
            "trevo_single"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Struct(fields(&types[0])))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<Arc<Field>>> {
        let value = args.input_fields[0].data_type().clone();
        let state = [("value", value), ("many", DataType::Boolean), ("seen", DataType::Boolean)];
        Ok(state.into_iter().map(|(n, ty)| Arc::new(Field::new(format!("{}_{n}", args.name), ty, true))).collect())
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let value = ScalarValue::try_from(args.expr_fields[0].data_type())?;
        Ok(Box::new(Found { value, seen: false, many: false, distinct: self.distinct }))
    }
}

#[derive(Debug)]
struct Found {
    value: ScalarValue,
    seen: bool,
    many: bool,
    distinct: bool,
}

impl Found {
    fn add(&mut self, value: ScalarValue) {
        if !self.seen {
            self.value = value;
            self.seen = true;
        } else if !self.distinct || self.value != value {
            self.many = true;
        }
    }
}

impl Accumulator for Found {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        // The third one says nothing new, unless it may be the same as the first.
        for row in 0..values[0].len() {
            if self.many {
                break;
            }
            self.add(ScalarValue::try_from_array(&values[0], row)?);
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (many, seen) = (states[1].as_boolean(), states[2].as_boolean());
        for row in 0..many.len() {
            if seen.is_valid(row) && seen.value(row) {
                self.many |= many.value(row);
                self.add(ScalarValue::try_from_array(&states[0], row)?);
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.value.clone(), self.many.into(), self.seen.into()])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let columns = vec![self.value.to_array()?, ScalarValue::from(self.many).to_array()?];
        Ok(ScalarValue::Struct(Arc::new(StructArray::new(fields(&self.value.data_type()), columns, None))))
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.value.size() - size_of_val(&self.value)
    }
}

/// The value, unless there was more than one row.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Only(Signature);

impl ScalarUDFImpl for Only {
    fn name(&self) -> &str {
        "trevo_only"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match &types[0] {
            DataType::Struct(fields) => Ok(fields[0].data_type().clone()),
            other => exec_err!("trevo_only takes what trevo_single gives, and not {other}"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let found = args.args[0].to_array(args.number_rows)?;
        let found = found.as_struct();
        let many = found.column(1).as_boolean();
        if (0..many.len()).any(|row| found.is_valid(row) && many.is_valid(row) && many.value(row)) {
            return exec_err!("a subquery that is used as a value gave more than one row");
        }
        let value = found.column(0);
        // A row without any match has no value, whatever is below its NULL.
        let nulls = datafusion::arrow::compute::is_null(found)?;
        Ok(ColumnarValue::Array(datafusion::arrow::compute::nullif(value, &nulls)?))
    }
}
