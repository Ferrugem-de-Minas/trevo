//! Translates conditions into the SQL of the remote database.
//!
//! There are two degrees of trust. A `Sieve` is applied again by Trevo, so it may
//! let extra rows through but must never lose one. An `Exact` condition runs
//! only in the database, under a join or an aggregation, and must mean precisely
//! what it means here. Whatever can't promise that (text ranges depend on the
//! collation, for instance) stays in Trevo.

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CastExpr, Column as ColumnExpr, DynamicFilterPhysicalExpr, InListExpr, IsNotNullExpr, IsNullExpr, LikeExpr,
    Literal, NotExpr,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};

use super::expressions::Text;
use super::overflow;
use crate::domain::dialect::Dialect;
use crate::domain::literal::{comparable, is_uuid};
use crate::domain::types::{arrow_schema, at, ColType, Column, Filter, X};

const MAX_LIST_BYTES: usize = 512 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trust {
    Sieve,
    Exact,
}

pub struct Translator<'a> {
    pub columns: &'a [Column],
    pub dialect: Dialect,
    pub trust: Trust,
}

/// Something that can be compared, already in the SQL of the database.
pub struct Operand {
    pub sql: String,
    pub ty: ColType,
    /// Only a valid UUID may be compared with it.
    pub uuid: bool,
    /// Equal there is equal here.
    pub exact: bool,
    /// Compares bytes instead of characters.
    pub bytes: bool,
    /// How many digits a whole number may have, at most.
    pub digits: u16,
    /// Rows to bring anyway: see `expressions`.
    pub guards: Vec<String>,
}

impl Operand {
    /// The condition, or that the database may be wrong about it.
    fn guarded(&self, condition: String) -> String {
        if self.guards.is_empty() {
            return condition;
        }
        let mut guards = self.guards.clone();
        guards.dedup();
        format!("({condition} OR {})", guards.join(" OR "))
    }
}

fn whole_digits(ty: ColType) -> u16 {
    match ty {
        ColType::Int16 => 5,
        ColType::Int32 => 10,
        ColType::Int64 => 19,
        ColType::Decimal(p, s) => (p as i16 - s as i16).max(0) as u16,
        _ => 0,
    }
}

impl Translator<'_> {
    /// `None` when the condition can't be sent.
    pub fn condition(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<String> {
        let e = expr.as_ref();
        if let Some(dynamic) = e.downcast_ref::<DynamicFilterPhysicalExpr>() {
            // Filled in by a join once it has read its smaller side. Until then it
            // is `true`, which translates to nothing.
            return self.condition(&dynamic.current().ok()?);
        }
        if let Some(b) = e.downcast_ref::<BinaryExpr>() {
            return self.binary(b);
        }
        if let Some(list) = e.downcast_ref::<InListExpr>() {
            return self.list(list);
        }
        if let Some(e) = e.downcast_ref::<IsNotNullExpr>() {
            let c = self.column(e.arg())?;
            let ok = self.trust == Trust::Sieve || c.map.null_filter;
            return ok.then(|| format!("{} IS NOT NULL", c.quoted(self.dialect)));
        }
        if let Some(e) = e.downcast_ref::<IsNullExpr>() {
            let c = self.column(e.arg())?;
            return c.map.null_filter.then(|| format!("{} IS NULL", c.quoted(self.dialect)));
        }
        if let Some(e) = e.downcast_ref::<NotExpr>() {
            // The opposite of "maybe too many" is "maybe too few".
            let exact = Translator { trust: Trust::Exact, ..*self };
            return exact.condition(e.arg()).map(|c| format!("(NOT ({c}))"));
        }
        if let Some(e) = e.downcast_ref::<LikeExpr>() {
            return self.like(e);
        }
        // A bare boolean column.
        let bare = self.operand(expr).filter(|o| o.ty == ColType::Bool)?;
        self.compare(&bare, Operator::Eq, &ScalarValue::Boolean(Some(true)))
    }

    fn binary(&self, b: &BinaryExpr) -> Option<String> {
        match b.op() {
            Operator::And => match (self.condition(b.left()), self.condition(b.right())) {
                (Some(l), Some(r)) => Some(format!("({l} AND {r})")),
                (one, other) if self.trust == Trust::Sieve => one.or(other),
                _ => None,
            },
            // Each side may let extra rows through, but both need a translation.
            Operator::Or => Some(format!("({} OR {})", self.condition(b.left())?, self.condition(b.right())?)),
            op => match (literal(b.left()), literal(b.right())) {
                (None, Some(v)) => self.compare(&self.operand(b.left())?, *op, v),
                (Some(v), None) => self.compare(&self.operand(b.right())?, op.swap()?, v),
                (None, None) => {
                    let (l, r) = (self.operand(b.left())?, self.operand(b.right())?);
                    // Trevo compares floats bit by bit, which `exact` already leaves out.
                    let same = l.exact && r.exact && l.ty == r.ty && l.uuid == r.uuid && l.bytes == r.bytes;
                    let plain = l.guards.is_empty() && r.guards.is_empty();
                    (same && plain && !(op_is_range(*op) && l.ty == ColType::Text))
                        .then(|| Some(format!("{} {} {}", self.wide(&l), sign(*op)?, self.wide(&r))))?
                }
                _ => None,
            },
        }
    }

    /// To compare a number with a decimal, ClickHouse turns it into the type of the
    /// decimal, and fails when it doesn't fit.
    fn wide(&self, operand: &Operand) -> String {
        match operand.ty {
            ColType::Decimal(_, scale) if self.dialect == Dialect::Clickhouse => {
                format!("toDecimal256({}, {scale})", operand.sql)
            }
            _ => operand.sql.clone(),
        }
    }

    fn list(&self, list: &InListExpr) -> Option<String> {
        let exact = self.trust == Trust::Exact;
        if list.is_empty() || (list.negated() && !exact) {
            return None;
        }
        let operand = self.operand(list.expr())?;
        // A join lists the key of each row it read, repeated or not.
        let mut values = BTreeSet::new();
        let mut bytes = 0;
        for item in list.list() {
            let value = literal(item)?;
            // NULL never matches, with or without the others, but it matters under a NOT.
            if value.is_null() {
                if exact {
                    return None;
                }
                continue;
            }
            let value = self.render(&operand, value)?;
            bytes += value.len() + 2;
            if bytes > MAX_LIST_BYTES {
                return None;
            }
            values.insert(value);
        }
        let values: Vec<_> = values.into_iter().collect();
        let not = if list.negated() { "NOT " } else { "" };
        let sql = self.wide(&operand);
        let chunks = values.chunks(self.dialect.max_list().min(values.len().max(1)));
        // In a plain list, ClickHouse refuses a decimal for a UInt64 and a DateTime64 for a DateTime.
        let subquery = self.dialect == Dialect::Clickhouse && matches!(operand.ty, ColType::Decimal(..) | ColType::TimestampTz);
        let parts: Vec<_> = chunks
            .map(|c| match subquery {
                true => format!("{} {not}IN (SELECT arrayJoin([{}]))", sql, c.join(", ")),
                false => format!("{} {not}IN ({})", sql, c.join(", ")),
            })
            .collect();
        let parts: Vec<_> = parts.into_iter().map(|p| operand.guarded(p)).collect();
        let glue = if list.negated() { " AND " } else { " OR " };
        match parts.len() {
            0 => None,
            1 => parts.into_iter().next(),
            _ => Some(format!("({})", parts.join(glue))),
        }
    }

    /// Only as a sieve: the databases ignore case more often than Trevo does, never less.
    fn like(&self, e: &LikeExpr) -> Option<String> {
        use Dialect::*;
        if self.trust == Trust::Exact || e.negated() || e.case_insensitive() {
            return None;
        }
        // The escape character is not the same everywhere.
        let pattern = literal(e.pattern())?.try_as_str()??;
        if pattern.contains(['\\', '\0']) {
            return None;
        }
        let column = self.column(e.expr());
        if matches!(self.dialect, Postgres | Mysql | Sqlite | Clickhouse) && column.is_some() {
            let c = column.filter(|c| c.map.filter != Filter::No && !matches!(c.map.filter, Filter::Uuid(_)))?;
            // Fixed sizes come with spaces that Trevo doesn't see.
            let padded = self.dialect == Postgres && c.native.starts_with("character") && !c.native.contains("varying");
            let quoted = c.quoted(self.dialect);
            let sql = if padded { at(&c.map.select, &quoted) } else { quoted };
            // SQLite would convert a number that is not text.
            return (c.ty() == ColType::Text).then(|| format!("{sql} LIKE {}", self.dialect.string(pattern)));
        }
        let text = self.text(e.expr())?;
        // In Oracle, an empty text is NULL and matches nothing.
        if (self.dialect == Oracle && pattern.trim_matches('%').is_empty())
            || (self.dialect == SqlServer && pattern.contains('['))
        {
            return None;
        }
        let collation = if self.dialect == SqlServer { " COLLATE Latin1_General_BIN2" } else { "" };
        let condition = format!("{}{collation} LIKE {}", text.sql, self.dialect.string(pattern));
        let operand =
            Operand { sql: text.sql, ty: ColType::Text, uuid: false, exact: false, bytes: false, digits: 0, guards: text.guards };
        Some(operand.guarded(condition))
    }

    fn column(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<&Column> {
        self.columns.get(expr.downcast_ref::<ColumnExpr>()?.index())
    }

    pub fn operand(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<Operand> {
        use Dialect::*;
        if let Some(c) = self.column(expr) {
            let quoted = c.quoted(self.dialect);
            let uuid = matches!(c.map.filter, Filter::Uuid(_));
            let (digits, guards) = (whole_digits(c.ty()), vec![]);
            return match (&c.map.key, &c.map.filter, self.trust) {
                (Some(key), _, Trust::Exact) => {
                    let bytes = key.expr != X;
                    Some(Operand { sql: at(&key.expr, &quoted), ty: c.ty(), uuid, exact: true, bytes, digits, guards })
                }
                (_, _, Trust::Exact) | (_, Filter::No, _) => None,
                (key, Filter::Expr(sql) | Filter::Uuid(sql), Trust::Sieve) => {
                    let exact = key.as_ref().is_some_and(|k| k.expr == *sql);
                    Some(Operand { sql: at(sql, &quoted), ty: c.ty(), uuid, exact, bytes: false, digits, guards })
                }
            };
        }
        if let Some(cast) = expr.downcast_ref::<CastExpr>() {
            return self.wider(cast);
        }
        let checked = overflow::operation(expr);
        let binary = checked.as_ref().or_else(|| expr.downcast_ref::<BinaryExpr>());
        if let Some(b) = binary.filter(|b| *b.op() != Operator::StringConcat) {
            let ty = b.data_type(&arrow_schema(self.columns)).ok()?;
            return self.arithmetic(b, ColType::from_arrow(&ty));
        }
        if let Some(text) = self.text(expr) {
            let Text { sql, guards } = text;
            return Some(Operand { sql, ty: ColType::Text, uuid: false, exact: false, bytes: false, digits: 0, guards });
        }
        let call = expr.downcast_ref::<ScalarFunctionExpr>()?;
        match (call.name(), call.args()) {
            ("abs", [arg]) => {
                let inner = self.operand(arg)?;
                let x = &inner.sql;
                // The smallest integer has no positive, and the database would fail in a row
                // that the query may not even use.
                let sql = match (inner.ty, self.dialect) {
                    (_, Unknown(_) | Access) => return None,
                    (ColType::Decimal(..), _) | (ColType::Int32 | ColType::Int64, Clickhouse | Oracle) => format!("abs({x})"),
                    (ColType::Int32 | ColType::Int64, Postgres) => format!("abs(CAST({x} AS numeric))"),
                    (ColType::Int32 | ColType::Int64, Mysql) => format!("abs(CAST({x} AS decimal(20, 0)))"),
                    _ => return None,
                };
                Some(Operand { sql, ..inner })
            }
            ("character_length" | "length" | "char_length", [arg]) => {
                let plain =
                    |c: &&Column| c.map.key.is_some() && c.map.filter == Filter::Expr(X.into()) && c.ty() == ColType::Text;
                let function = match self.dialect {
                    Postgres | Ansi(_) => "length",
                    Mysql => "char_length",
                    Clickhouse => "lengthUTF8",
                    _ => return self.measure(call),
                };
                let Some(c) = self.column(arg).filter(plain) else { return self.measure(call) };
                let sql = format!("{function}({})", c.quoted(self.dialect));
                Some(Operand { sql, ty: ColType::Int32, uuid: false, exact: true, bytes: false, digits: 10, guards: vec![] })
            }
            ("strpos", _) => self.measure(call),
            ("date_part", [part, arg]) => {
                let part = literal(part)?.try_as_str()??.to_lowercase();
                self.date_part(&part, self.operand(arg)?)
            }
            _ => None,
        }
    }

    fn compare(&self, operand: &Operand, op: Operator, value: &ScalarValue) -> Option<String> {
        let exact = self.trust == Trust::Exact;
        let equality = op == Operator::Eq || (op == Operator::NotEq && exact);
        if !equality && matches!(operand.ty, ColType::Text | ColType::Binary | ColType::Bool) {
            return None;
        }
        Some(operand.guarded(format!("{} {} {}", operand.sql, sign(op)?, self.render(operand, value)?)))
    }

    /// A constant in the syntax of the database, or `None` if it has the wrong type
    /// or an ambiguous representation.
    fn render(&self, operand: &Operand, value: &ScalarValue) -> Option<String> {
        if !operand.uuid {
            let plain = comparable(value, operand.ty, self.dialect)?;
            return match operand.bytes {
                true => Some(self.dialect.exact_string(value.try_as_str()??)),
                false => Some(plain),
            };
        }
        let text = value.try_as_str().flatten().filter(|v| is_uuid(v))?;
        // The database shows it in lowercase, and for Trevo that is another text.
        if self.trust == Trust::Exact && text.bytes().any(|b| b.is_ascii_uppercase()) {
            return None;
        }
        Some(if self.dialect == Dialect::Clickhouse { format!("toUUID('{text}')") } else { format!("'{text}'") })
    }
}

pub fn literal(expr: &Arc<dyn PhysicalExpr>) -> Option<&ScalarValue> {
    Some(expr.downcast_ref::<Literal>()?.value())
}

fn op_is_range(op: Operator) -> bool {
    matches!(op, Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq)
}

fn sign(op: Operator) -> Option<&'static str> {
    Some(match op {
        Operator::Eq => "=",
        Operator::NotEq => "<>",
        Operator::Lt => "<",
        Operator::LtEq => "<=",
        Operator::Gt => ">",
        Operator::GtEq => ">=",
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::types::{Key, Mapping};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::physical_expr::expressions::{binary, in_list, lit};

    fn col(name: &str, ty: ColType, filter: Filter) -> Column {
        Column {
            name: name.into(),
            real: None,
            native: String::new(),
            nullable: true,
            pk: None,
            map: Mapping::new(ty, X, filter, None),
        }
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
        Translator { columns: &setup().0, dialect: Dialect::Postgres, trust: Trust::Sieve }.condition(&expr)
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
    fn exact_needs_everything_and_a_key() {
        let mut cols = setup().0;
        let exact = |cols: &[Column], e: &Arc<dyn PhysicalExpr>, dialect| {
            Translator { columns: cols, dialect, trust: Trust::Exact }.condition(e)
        };
        let id = bin(c(0, "id"), Operator::Eq, lit(1i32));
        let name = bin(c(1, "nome"), Operator::NotEq, lit("a"));
        assert_eq!(exact(&cols, &id, Dialect::Postgres), None);
        cols[0].map.key = Key::plain();
        assert_eq!(exact(&cols, &bin(id.clone(), Operator::And, name.clone()), Dialect::Postgres), None);
        cols[1].map.key = Key::of(&format!("CAST({X} AS BINARY)"));
        assert_eq!(
            exact(&cols, &bin(id, Operator::And, name), Dialect::Mysql).unwrap(),
            "(`id` = 1 AND CAST(`nome` AS BINARY) <> CAST('a' AS BINARY))"
        );
    }

    #[test]
    fn a_sieve_is_never_negated() {
        let not: Arc<dyn PhysicalExpr> = Arc::new(NotExpr::new(bin(c(1, "nome"), Operator::Eq, lit("a"))));
        assert_eq!(run(not), None);
    }
}
