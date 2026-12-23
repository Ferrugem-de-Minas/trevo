//! A `java.sql.Timestamp` given as a parameter. It has an hour on the clock of the
//! program, and also is an instant. Next to a moment with a time zone only the
//! instant is right; next to one without, only the hour. Which one it is depends
//! on the query, so until the types are known the parameter is a call of this function.

use std::sync::LazyLock;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{exec_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};

const NAME: &str = "trevo_local";
const ZONE: &str = "trevo:";
const SECOND: i64 = 1_000_000;

/// An instant, and the seconds that the clock of the program is ahead of UTC.
/// The time zone is not one that DataFusion knows, because it never gets there.
pub fn parameter(micros: i64, offset: i32) -> ScalarValue {
    ScalarValue::TimestampMicrosecond(Some(micros), Some(format!("{ZONE}{offset}").into()))
}

/// The SQL of such a parameter.
pub fn written(value: &ScalarValue) -> Option<String> {
    let ScalarValue::TimestampMicrosecond(Some(micros), Some(zone)) = value else { return None };
    Some(format!("{NAME}('{micros}', '{}')", zone.strip_prefix(ZONE)?))
}

/// The instant, when the expression is one of these parameters.
pub fn instant(e: &Expr) -> Option<Expr> {
    let Expr::ScalarFunction(call) = e else { return None };
    let first = call.args.first().filter(|_| call.name() == NAME)?;
    let Expr::Literal(micros, _) = first else { return None };
    let micros = micros.try_as_str()??.parse().ok()?;
    Some(Expr::Literal(ScalarValue::TimestampMicrosecond(Some(micros), Some("UTC".into())), None))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Local;

pub fn function() -> ScalarUDF {
    ScalarUDF::new_from_impl(Local)
}

impl ScalarUDFImpl for Local {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: LazyLock<Signature> =
            LazyLock::new(|| Signature::exact(vec![DataType::Utf8, DataType::Utf8], Volatility::Immutable));
        &SIGNATURE
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Timestamp(TimeUnit::Microsecond, None))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let number = |i: usize| match args.args.get(i) {
            Some(ColumnarValue::Scalar(v)) => v.try_as_str().flatten().and_then(|t| t.parse::<i64>().ok()),
            _ => None,
        };
        let (Some(micros), Some(offset)) = (number(0), number(1)) else {
            return exec_err!("{NAME} is only for the parameters of a query");
        };
        Ok(ColumnarValue::Scalar(ScalarValue::TimestampMicrosecond(Some(micros + offset * SECOND), None)))
    }
}

/// Whether the type is an instant.
pub fn zoned(ty: &DataType) -> bool {
    matches!(ty, DataType::Timestamp(_, Some(_)))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn only_these_parameters_are_written() {
        assert_eq!(written(&parameter(5, -10800)).unwrap(), "trevo_local('5', '-10800')");
        assert_eq!(written(&ScalarValue::TimestampMicrosecond(Some(5), Some("UTC".into()))), None);
        assert_eq!(written(&ScalarValue::TimestampMicrosecond(Some(5), None)), None);
        assert_eq!(instant(&Expr::Literal(ScalarValue::Int64(Some(5)), None)), None);
        let call = Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
            Arc::new(function()),
            vec![Expr::Literal("5".into(), None), Expr::Literal("-10800".into(), None)],
        ));
        assert!(instant(&call).is_some());
    }
}
