//! Translates filters into the SQL of the remote database.
//!
//! The result is only a first sieve: Trevo filters again. So a translation may
//! let extra rows through, but must never lose one. Whatever can't promise that
//! (text ranges depend on the collation, `<>` on case sensitivity) stays here.

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column as ColumnExpr, DynamicFilterPhysicalExpr, InListExpr, IsNotNullExpr, IsNullExpr, Literal,
};
use datafusion::physical_expr::PhysicalExpr;

use crate::domain::dialect::Dialect;
use crate::domain::literal::{comparable, is_uuid};
use crate::domain::types::{at, ColType, Column, Filter};

const MAX_LIST_BYTES: usize = 512 * 1024;

/// `None` when nothing in the expression can be sent.
pub fn translate(expr: &Arc<dyn PhysicalExpr>, columns: &[&Column], dialect: Dialect) -> Option<String> {
    let expr = expr.as_ref();
    if let Some(dynamic) = expr.downcast_ref::<DynamicFilterPhysicalExpr>() {
        // Filled in by a join once it has read its smaller side. Until then it
        // is `true`, which translates to nothing.
        return translate(&dynamic.current().ok()?, columns, dialect);
    }
    if let Some(b) = expr.downcast_ref::<BinaryExpr>() {
        return match b.op() {
            Operator::And => match (translate(b.left(), columns, dialect), translate(b.right(), columns, dialect)) {
                (Some(l), Some(r)) => Some(format!("{l} AND {r}")),
                (one, other) => one.or(other),
            },
            // Each side may let extra rows through, but both need a translation.
            Operator::Or => {
                Some(format!("({} OR {})", translate(b.left(), columns, dialect)?, translate(b.right(), columns, dialect)?))
            }
            op => {
                if let (Some(c), Some(v)) = (column(b.left(), columns), literal(b.right())) {
                    comparison(c, *op, v, dialect)
                } else if let (Some(v), Some(c)) = (literal(b.left()), column(b.right(), columns)) {
                    comparison(c, op.swap()?, v, dialect)
                } else {
                    None
                }
            }
        };
    }
    if let Some(list) = expr.downcast_ref::<InListExpr>() {
        let c = column(list.expr(), columns)?;
        if list.negated() || list.is_empty() {
            return None;
        }
        let (sql, uuid) = filter_expr(c, dialect)?;
        // A join lists the key of each row it read, repeated or not.
        let mut values = BTreeSet::new();
        let mut bytes = 0;
        for item in list.list() {
            let value = literal(item)?;
            // NULL never matches, with or without the others.
            if value.is_null() {
                continue;
            }
            let value = render(value, c, uuid, dialect)?;
            bytes += value.len() + 2;
            if bytes > MAX_LIST_BYTES {
                return None;
            }
            values.insert(value);
        }
        let values: Vec<_> = values.into_iter().collect();
        return (!values.is_empty()).then(|| format!("{sql} IN ({})", values.join(", ")));
    }
    if let Some(e) = expr.downcast_ref::<IsNotNullExpr>() {
        return Some(format!("{} IS NOT NULL", dialect.quote(&column(e.arg(), columns)?.name)));
    }
    if let Some(e) = expr.downcast_ref::<IsNullExpr>() {
        let c = column(e.arg(), columns)?;
        return c.map.null_filter.then(|| format!("{} IS NULL", dialect.quote(&c.name)));
    }
    // A bare boolean column.
    if let Some(c) = expr.downcast_ref::<ColumnExpr>().and_then(|e| columns.get(e.index())) {
        return comparison(c, Operator::Eq, &ScalarValue::Boolean(Some(true)), dialect);
    }
    None
}

fn column<'a>(expr: &Arc<dyn PhysicalExpr>, columns: &[&'a Column]) -> Option<&'a Column> {
    columns.get(expr.downcast_ref::<ColumnExpr>()?.index()).copied()
}

fn literal(expr: &Arc<dyn PhysicalExpr>) -> Option<&ScalarValue> {
    Some(expr.downcast_ref::<Literal>()?.value())
}

/// What to compare, and whether only UUIDs may be compared with it.
fn filter_expr(c: &Column, dialect: Dialect) -> Option<(String, bool)> {
    let column = dialect.quote(&c.name);
    match &c.map.filter {
        Filter::No => None,
        Filter::Expr(sql) => Some((at(sql, &column), false)),
        Filter::Uuid(sql) => Some((at(sql, &column), true)),
    }
}

fn comparison(c: &Column, op: Operator, value: &ScalarValue, dialect: Dialect) -> Option<String> {
    let sign = match op {
        Operator::Eq => "=",
        _ if matches!(c.ty(), ColType::Text | ColType::Binary | ColType::Bool) => return None,
        Operator::NotEq => "<>",
        Operator::Lt => "<",
        Operator::LtEq => "<=",
        Operator::Gt => ">",
        Operator::GtEq => ">=",
        _ => return None,
    };
    let (sql, uuid) = filter_expr(c, dialect)?;
    Some(format!("{sql} {sign} {}", render(value, c, uuid, dialect)?))
}

fn render(value: &ScalarValue, c: &Column, uuid: bool, dialect: Dialect) -> Option<String> {
    if !uuid {
        return comparable(value, c.ty(), dialect);
    }
    let text = value.try_as_str().flatten().filter(|v| is_uuid(v))?;
    Some(if dialect == Dialect::Clickhouse { format!("toUUID('{text}')") } else { format!("'{text}'") })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::types::{Mapping, X};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::physical_expr::expressions::{binary, in_list, lit};

    fn col(name: &str, ty: ColType, filter: Filter) -> Column {
        Column { name: name.into(), native: String::new(), nullable: true, pk: None, map: Mapping::new(ty, X, filter, None) }
    }

    fn setup() -> (Vec<Column>, Schema) {
        let e = |_: &str| Filter::Expr(X.into());
        let cols = vec![
            col("id", ColType::Int32, e("id")),
            col("nome", ColType::Text, e("nome")),
            col("total", ColType::Decimal(10, 2), e("total")),
            col("chave", ColType::Text, Filter::Uuid(X.into())),
            col("json", ColType::Text, Filter::No),
        ];
        let schema = Schema::new(cols.iter().map(|c| Field::new(&c.name, c.ty().arrow(), true)).collect::<Vec<_>>());
        (cols, schema)
    }

    fn c(i: usize, name: &str) -> Arc<dyn PhysicalExpr> {
        Arc::new(ColumnExpr::new(name, i))
    }

    fn run(expr: Arc<dyn PhysicalExpr>) -> Option<String> {
        let (cols, _) = setup();
        translate(&expr, &cols.iter().collect::<Vec<_>>(), Dialect::Postgres)
    }

    fn bin(l: Arc<dyn PhysicalExpr>, op: Operator, r: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
        binary(l, op, r, &setup().1).unwrap()
    }

    #[test]
    fn numbers_and_text() {
        assert_eq!(run(bin(c(0, "id"), Operator::Gt, lit(5i32))).unwrap(), "\"id\" > 5");
        assert_eq!(run(bin(lit(5i32), Operator::Gt, c(0, "id"))).unwrap(), "\"id\" < 5");
        assert_eq!(run(bin(c(1, "nome"), Operator::Eq, lit("d'água"))).unwrap(), "\"nome\" = 'd''água'");
        let total = lit(ScalarValue::Decimal128(Some(-5), 10, 2));
        assert_eq!(run(bin(c(2, "total"), Operator::LtEq, total)).unwrap(), "\"total\" <= -0.05");
    }

    #[test]
    fn what_could_lose_rows_stays_here() {
        assert_eq!(run(bin(c(1, "nome"), Operator::Gt, lit("a"))), None);
        assert_eq!(run(bin(c(1, "nome"), Operator::NotEq, lit("a"))), None);
        assert_eq!(run(bin(c(4, "json"), Operator::Eq, lit("a"))), None);
        assert_eq!(run(bin(c(3, "chave"), Operator::Eq, lit("not a uuid"))), None);
    }

    #[test]
    fn and_keeps_what_it_can_but_or_needs_both() {
        let good = || bin(c(0, "id"), Operator::Eq, lit(1i32));
        let bad = || bin(c(1, "nome"), Operator::Gt, lit("a"));
        assert_eq!(run(bin(good(), Operator::And, bad())).unwrap(), "\"id\" = 1");
        assert_eq!(run(bin(good(), Operator::Or, bad())), None);
        assert_eq!(run(bin(good(), Operator::Or, good())).unwrap(), "(\"id\" = 1 OR \"id\" = 1)");
    }

    #[test]
    fn lists() {
        let schema = setup().1;
        let list = |negated| in_list(c(0, "id"), vec![lit(1i32), lit(2i32), lit(1i32)], &negated, &schema).unwrap();
        assert_eq!(run(list(false)).unwrap(), "\"id\" IN (1, 2)");
        assert_eq!(run(list(true)), None);
    }
}
