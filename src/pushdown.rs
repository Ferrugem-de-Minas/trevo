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

use crate::sources::Dialect;
use crate::types::{ColType, Column, Filter};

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
        let (sql, uuid) = filter_expr(c)?;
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
        return c.null_filter.then(|| format!("{} IS NULL", dialect.quote(&c.name)));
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

fn filter_expr(c: &Column) -> Option<(&str, bool)> {
    match &c.filter {
        Filter::No => None,
        Filter::Expr(sql) => Some((sql, false)),
        Filter::Uuid(sql) => Some((sql, true)),
    }
}

fn comparison(c: &Column, op: Operator, value: &ScalarValue, dialect: Dialect) -> Option<String> {
    let sign = match op {
        Operator::Eq => "=",
        _ if matches!(c.ty, ColType::Text | ColType::Binary | ColType::Bool) => return None,
        Operator::NotEq => "<>",
        Operator::Lt => "<",
        Operator::LtEq => "<=",
        Operator::Gt => ">",
        Operator::GtEq => ">=",
        _ => return None,
    };
    let (sql, uuid) = filter_expr(c)?;
    Some(format!("{sql} {sign} {}", render(value, c, uuid, dialect)?))
}

/// A constant in the syntax of the database, or `None` if it has the wrong type
/// or an ambiguous representation.
fn render(value: &ScalarValue, c: &Column, uuid: bool, dialect: Dialect) -> Option<String> {
    use Dialect::*;
    let int = |v: i64| Some(v.to_string());
    match (value, c.ty) {
        (ScalarValue::Dictionary(_, v), _) => render(v, c, uuid, dialect),
        (ScalarValue::Boolean(Some(v)), ColType::Bool) => Some(match dialect {
            Sqlite => (*v as i32).to_string(),
            _ => v.to_string(),
        }),
        (ScalarValue::Int16(Some(v)), ColType::Int16) => int(*v as i64),
        (ScalarValue::Int32(Some(v)), ColType::Int32) => int(*v as i64),
        (ScalarValue::Int64(Some(v)), ColType::Int64) => int(*v),
        // 0 and -0 are different for Arrow and equal for databases.
        (ScalarValue::Float64(Some(v)), ColType::Float64) if v.is_finite() && *v != 0.0 => Some(match dialect {
            Postgres => format!("'{v:e}'::float8"),
            _ => format!("{v:e}"),
        }),
        (ScalarValue::Decimal128(Some(v), _, s), ColType::Decimal(_, cs)) if *s == cs => decimal(&v.to_string(), *s, dialect),
        (ScalarValue::Decimal256(Some(v), _, s), ColType::Decimal(_, cs)) if *s == cs => decimal(&v.to_string(), *s, dialect),
        (ScalarValue::Date32(Some(days)), ColType::Date) => {
            let (y, m, d) = civil(*days as i64)?;
            let text = format!("{y:04}-{m:02}-{d:02}");
            Some(match dialect {
                Clickhouse => format!("toDate32('{text}')"),
                _ => format!("DATE '{text}'"),
            })
        }
        (ScalarValue::TimestampMicrosecond(Some(us), None), ColType::Timestamp)
        | (ScalarValue::TimestampMicrosecond(Some(us), Some(_)), ColType::TimestampTz) => {
            let (y, m, d) = civil(us.div_euclid(86_400_000_000))?;
            let rest = us.rem_euclid(86_400_000_000);
            let (sec, micro) = (rest / 1_000_000, rest % 1_000_000);
            let text = format!("{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{micro:06}", sec / 3600, sec / 60 % 60, sec % 60);
            Some(match dialect {
                Postgres if c.ty == ColType::TimestampTz => format!("TIMESTAMPTZ '{text}+00'"),
                Clickhouse => format!("toDateTime64('{text}', 6, 'UTC')"),
                _ => format!("TIMESTAMP '{text}'"),
            })
        }
        (ScalarValue::Utf8(Some(v)) | ScalarValue::Utf8View(Some(v)) | ScalarValue::LargeUtf8(Some(v)), ColType::Text) => {
            if v.contains('\0') || (uuid && !is_uuid(v)) {
                return None;
            }
            Some(match dialect {
                Clickhouse if uuid => format!("toUUID('{v}')"),
                _ => dialect.string(v),
            })
        }
        _ => None,
    }
}

fn decimal(unscaled: &str, scale: i8, dialect: Dialect) -> Option<String> {
    let scale = usize::try_from(scale).ok()?;
    let (sign, digits) = unscaled.strip_prefix('-').map_or(("", unscaled), |d| ("-", d));
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (int, frac) = digits.split_at(digits.len() - scale);
    let text = if scale == 0 { format!("{sign}{int}") } else { format!("{sign}{int}.{frac}") };
    Some(match dialect {
        // A plain constant would be a float.
        Dialect::Clickhouse => format!("toDecimal256('{text}', {scale})"),
        _ => text,
    })
}

fn is_uuid(v: &str) -> bool {
    v.len() == 36
        && v.bytes().enumerate().all(|(i, b)| if matches!(i, 8 | 13 | 18 | 23) { b == b'-' } else { b.is_ascii_hexdigit() })
}

/// Days since 1970 -> year, month and day, for years that every database accepts.
pub fn civil(days: i64) -> Option<(i64, i64, i64)> {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (1000..=9999).contains(&year).then_some((year, month, doy - (153 * mp + 2) / 5 + 1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::physical_expr::expressions::{binary, in_list, lit};

    fn col(name: &str, ty: ColType, filter: Filter) -> Column {
        Column {
            name: name.into(),
            ty,
            native: String::new(),
            nullable: true,
            pk: None,
            select: String::new(),
            filter,
            null_filter: true,
        }
    }

    fn setup() -> (Vec<Column>, Schema) {
        let e = |n: &str| Filter::Expr(format!("\"{n}\""));
        let cols = vec![
            col("id", ColType::Int32, e("id")),
            col("nome", ColType::Text, e("nome")),
            col("total", ColType::Decimal(10, 2), e("total")),
            col("chave", ColType::Text, Filter::Uuid("\"chave\"".into())),
            col("json", ColType::Text, Filter::No),
        ];
        let schema = Schema::new(cols.iter().map(|c| Field::new(&c.name, c.ty.arrow(), true)).collect::<Vec<_>>());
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

    #[test]
    fn calendar() {
        assert_eq!(civil(0), Some((1970, 1, 1)));
        assert_eq!(civil(-1), Some((1969, 12, 31)));
        assert_eq!(civil(11_016), Some((2000, 2, 29)));
        assert_eq!(civil(10_000_000), None);
    }
}
