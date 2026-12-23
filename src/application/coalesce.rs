//! `coalesce(day, '2024-01-01')`. The one of DataFusion doesn't mix a date with
//! a text, although CASE and the comparisons do. The text is read as a date, and
//! one that isn't is an error.

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::Result;
use datafusion::functions::core::coalesce;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature};

#[derive(Debug, PartialEq, Eq, Hash)]
struct Coalesce;

pub fn function() -> ScalarUDF {
    ScalarUDF::new_from_impl(Coalesce)
}

fn is_text(ty: &DataType) -> bool {
    matches!(ty, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

impl ScalarUDFImpl for Coalesce {
    fn name(&self) -> &str {
        "coalesce"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> = std::sync::LazyLock::new(|| coalesce().signature().clone());
        &SIGNATURE
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        coalesce().inner().return_type(types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        coalesce().inner().return_field_from_args(args)
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let moments: Vec<DataType> = types.iter().filter(|t| t.is_temporal()).cloned().collect();
        let texts = types.iter().filter(|t| is_text(t)).count();
        let nulls = types.iter().filter(|t| t.is_null()).count();
        if moments.is_empty() || texts == 0 || moments.len() + texts + nulls < types.len() {
            return coalesce().inner().coerce_types(types);
        }
        let common = coalesce().inner().coerce_types(&moments)?.swap_remove(0);
        Ok(vec![common; types.len()])
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        coalesce().inner().simplify(args, info)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        coalesce().inner().invoke_with_args(args)
    }

    fn conditional_arguments<'a>(&self, args: &'a [Expr]) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        args.split_first().map(|(first, rest)| (vec![first], rest.iter().collect()))
    }

    fn short_circuits(&self) -> bool {
        true
    }
}
