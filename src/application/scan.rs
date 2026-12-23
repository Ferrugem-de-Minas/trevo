//! One reading of a remote table, and how it is written in SQL.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column as ColumnExpr, DynamicFilterPhysicalExpr, InListExpr, IsNotNullExpr, IsNullExpr, Literal,
};
use datafusion::physical_expr::PhysicalExpr;

use super::filters::{Translator, Trust};
use crate::domain::condition::{Condition, Op};
use crate::domain::dialect::Dialect;
use crate::domain::types::{at, Column};

pub struct Scan<'a> {
    pub from: &'a str,
    pub columns: &'a [Column],
    /// All must be true. Trevo checks them again, so a source may ignore any.
    pub filters: &'a [Arc<dyn PhysicalExpr>],
    /// Only together with no filters.
    pub limit: Option<usize>,
}

impl Scan<'_> {
    pub fn sql(&self, q: Dialect) -> String {
        let columns = self.columns.iter().enumerate();
        let mut select: Vec<_> = columns.map(|(i, c)| format!("{} AS trevo_{i}", at(&c.map.select, &c.quoted(q)))).collect();
        if select.is_empty() {
            select.push("1 AS trevo_0".into());
        }
        let sieve = Translator { columns: self.columns, dialect: q, trust: Trust::Sieve };
        let filters: Vec<String> = self.filters.iter().filter_map(|f| sieve.condition(f)).collect();
        let (top, end) = self.limit.map(|n| q.limit(n)).unwrap_or_default();
        let mut sql = format!("SELECT {top}{} FROM {}", select.join(", "), self.from);
        if !filters.is_empty() {
            sql.push_str(&format!(" WHERE {}", filters.join(" AND ")));
        }
        sql + &end
    }

    /// The filters that have a neutral form, for the sources without SQL.
    pub fn conditions(&self) -> Vec<Condition> {
        self.filters.iter().filter_map(neutral).collect()
    }
}

/// May let extra rows through, never lose one.
fn neutral(expr: &Arc<dyn PhysicalExpr>) -> Option<Condition> {
    let e = expr.as_ref();
    if let Some(dynamic) = e.downcast_ref::<DynamicFilterPhysicalExpr>() {
        return neutral(&dynamic.current().ok()?);
    }
    if let Some(e) = e.downcast_ref::<IsNullExpr>() {
        return column(e.arg()).map(Condition::IsNull);
    }
    if let Some(e) = e.downcast_ref::<IsNotNullExpr>() {
        return column(e.arg()).map(Condition::IsNotNull);
    }
    if let Some(list) = e.downcast_ref::<InListExpr>().filter(|l| !l.negated()) {
        let values = list.list().iter().map(literal).collect::<Option<Vec<_>>>()?;
        let mut values: Vec<_> = values.into_iter().filter(|v| !v.is_null()).cloned().collect();
        let mut seen = HashSet::new();
        values.retain(|v| seen.insert(v.clone()));
        return (!values.is_empty()).then_some(Condition::In(column(list.expr())?, values));
    }
    let b = e.downcast_ref::<BinaryExpr>()?;
    match b.op() {
        Operator::And => match (neutral(b.left()), neutral(b.right())) {
            (Some(l), Some(r)) => Some(Condition::And(vec![l, r])),
            (one, other) => one.or(other),
        },
        Operator::Or => Some(either(neutral(b.left())?, neutral(b.right())?)),
        op => {
            let (c, op, v) = match (column(b.left()), literal(b.right())) {
                (Some(c), Some(v)) => (c, *op, v),
                _ => (column(b.right())?, op.swap()?, literal(b.left())?),
            };
            let op = match op {
                Operator::Eq => Op::Eq,
                Operator::Lt => Op::Lt,
                Operator::LtEq => Op::LtEq,
                Operator::Gt => Op::Gt,
                Operator::GtEq => Op::GtEq,
                _ => return None,
            };
            (!v.is_null()).then(|| Condition::Compare(c, op, v.clone()))
        }
    }
}

/// `a = 1 OR a = 2` is how a short list arrives here.
fn either(left: Condition, right: Condition) -> Condition {
    let list = |c: &Condition| match c {
        Condition::Compare(i, Op::Eq, v) => Some((*i, vec![v.clone()])),
        Condition::In(i, values) => Some((*i, values.clone())),
        _ => None,
    };
    match (list(&left), list(&right)) {
        (Some((i, mut a)), Some((j, b))) if i == j => {
            a.extend(b);
            Condition::In(i, a)
        }
        _ => Condition::Or(vec![left, right]),
    }
}

fn column(e: &Arc<dyn PhysicalExpr>) -> Option<usize> {
    Some(e.downcast_ref::<ColumnExpr>()?.index())
}

fn literal(e: &Arc<dyn PhysicalExpr>) -> Option<&ScalarValue> {
    Some(e.downcast_ref::<Literal>()?.value())
}
