//! Functions that the user wrote outside Trevo, seen by DataFusion as any other.
//!
//! An aggregation is a function over the list of values of the group:
//! `median(x)` becomes `trevo_groups_median(array_agg(x))`.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::{new_empty_array, Array, ArrayRef, AsArray};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::DataType;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility};

use super::ports::Callable;
use crate::domain::types::ColType;

/// The name of the function that receives whole groups.
pub fn groups(name: &str) -> String {
    format!("trevo_groups_{name}")
}

pub struct External {
    /// As it is in the queries.
    name: String,
    returns: ColType,
    aggregate: bool,
    signature: Signature,
    function: Arc<dyn Callable>,
}

impl External {
    pub fn new(name: &str, returns: ColType, aggregate: bool, function: Arc<dyn Callable>) -> Self {
        let any = TypeSignature::OneOf(vec![TypeSignature::VariadicAny, TypeSignature::Nullary]);
        let name = if aggregate { groups(name) } else { name.to_string() };
        Self { name, returns, aggregate, signature: Signature::new(any, Volatility::Immutable), function }
    }
}

impl fmt::Debug for External {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "External({})", self.name)
    }
}

impl PartialEq for External {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && Arc::ptr_eq(&self.function, &other.function)
    }
}

impl Eq for External {}

impl Hash for External {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

/// In the form that travels.
fn known(array: &ArrayRef) -> Result<(ColType, ArrayRef)> {
    let ty = ColType::from_arrow(array.data_type());
    let options = CastOptions { safe: false, ..Default::default() };
    Ok((ty, cast_with_options(array, &ty.arrow(), &options)?))
}

impl ScalarUDFImpl for External {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.returns.arrow())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        if rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&self.returns.arrow())));
        }
        let arrays = args.args.iter().map(|a| a.to_array(rows)).collect::<Result<Vec<_>>>()?;
        let (arguments, groups) = if self.aggregate {
            let list = arrays[0].as_list_opt::<i32>();
            let list = list.ok_or_else(|| DataFusionError::Internal("expected a list of values".into()))?;
            let offsets = list.value_offsets();
            let group = |i: usize| match list.is_null(i) {
                // No rows at all.
                true => 0..0,
                false => offsets[i] as usize..offsets[i + 1] as usize,
            };
            let groups: Vec<Range<usize>> = (0..rows).map(group).collect();
            (vec![known(list.values())?], Some(groups))
        } else {
            (arrays.iter().map(known).collect::<Result<Vec<_>>>()?, None)
        };
        // DataFusion calls functions from its own threads, and does not wait for them otherwise.
        let runtime = tokio::runtime::Handle::current();
        let work = self.function.call(&arguments, groups.as_deref(), rows);
        let result = tokio::task::block_in_place(|| runtime.block_on(work));
        let result = result.map_err(DataFusionError::Execution)?;
        Ok(ColumnarValue::Array(result))
    }
}
