//! A filter without the syntax of any language, for sources that don't speak SQL.

use datafusion::common::ScalarValue;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Eq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

/// The numbers are positions in the list of columns.
#[derive(Debug, Clone, PartialEq)]
pub enum Condition {
    And(Vec<Condition>),
    Or(Vec<Condition>),
    Compare(usize, Op, ScalarValue),
    In(usize, Vec<ScalarValue>),
    IsNull(usize),
    IsNotNull(usize),
}

impl Condition {
    /// The conditions that must all be true.
    pub fn all_of(&self) -> &[Condition] {
        match self {
            Condition::And(all) => all,
            one => std::slice::from_ref(one),
        }
    }
}
