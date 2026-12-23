//! Functions and arithmetic in the SQL of each database, for `filters`.
//!
//! The databases disagree about upper(), positions and lengths when a text has
//! letters beyond ASCII, but not when it doesn't. So a condition over a function
//! of a text is sent along with "or the text has other characters", and Trevo
//! decides about those rows. That only works in a `Sieve`.

use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column as ColumnExpr};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};

use super::filters::{literal, Operand, Translator, Trust};
use crate::domain::dialect::{Ansi::*, Dialect};
use crate::domain::types::{at, ColType, Filter};
use Dialect::*;

/// A text made in the database.
pub struct Text {
    pub sql: String,
    /// The conditions under which the database may get it wrong.
    pub guards: Vec<String>,
}

impl Text {
    fn map(self, sql: impl FnOnce(&str) -> String) -> Text {
        Text { sql: sql(&self.sql), guards: self.guards }
    }
}

/// A number that is written in the plan, however wide.
fn integer(expr: &Arc<dyn PhysicalExpr>) -> Option<i64> {
    match literal(expr)? {
        ScalarValue::Int32(Some(v)) => Some(*v as i64),
        ScalarValue::Int64(Some(v)) => Some(*v),
        _ => None,
    }
}

/// A piece of text that means the same everywhere.
fn plain(expr: &Arc<dyn PhysicalExpr>) -> Option<&str> {
    let text = literal(expr)?.try_as_str()??;
    (!text.is_empty() && text.is_ascii() && !text.contains(['\\', '\0'])).then_some(text)
}

impl Dialect {
    /// Whether a text has something beyond ASCII. May say yes too often.
    fn not_ascii(self, x: &str) -> Option<String> {
        Some(match self {
            Postgres => format!("({x}) ~ '[^[:ascii:]]'"),
            Mysql => format!("length(CONVERT({x} USING utf8mb4)) <> char_length({x})"),
            Sqlite => format!("length(CAST({x} AS BLOB)) <> length({x})"),
            Clickhouse => format!("length({x}) <> lengthUTF8({x})"),
            Oracle => format!("asciistr({x}) <> {x}"),
            SqlServer => format!("{x} COLLATE Latin1_General_BIN2 LIKE N'%[^ -~]%'"),
            Ansi(H2) => format!("regexp_like({x}, '[^\\x00-\\x7F]')"),
            Ansi(Hsqldb) => format!("regexp_matches({x}, '(?s).*[^\\x00-\\x7F].*')"),
            // What is left after erasing the printable characters.
            Ansi(Db2) => {
                let printable: String = (' '..='~').collect();
                format!("translate({x}, '', '{}', ' ') <> ''", printable.replace('\'', "''"))
            }
            _ => return None,
        })
    }
}

impl Translator<'_> {
    /// A text that is a column or a function of columns.
    pub fn text(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<Text> {
        if self.trust == Trust::Exact {
            return None;
        }
        let q = self.dialect;
        if let Some(c) = expr.downcast_ref::<ColumnExpr>() {
            let c = self.columns.get(c.index())?;
            let native = c.native.to_lowercase();
            // These don't have the same functions for long texts, nor the same padding.
            let strict = matches!(q, Oracle | SqlServer | Ansi(_));
            let odd = c.map.filter == Filter::No || (native.contains("char") && !native.contains("var"));
            if c.ty() != ColType::Text || (strict && odd) {
                return None;
            }
            // As Trevo reads it.
            let sql = at(&c.map.select, &c.quoted(q));
            return Some(Text { guards: vec![q.not_ascii(&sql)?], sql });
        }
        if let Some(b) = expr.downcast_ref::<BinaryExpr>().filter(|b| *b.op() == Operator::StringConcat) {
            let side = |e: &Arc<dyn PhysicalExpr>| match plain(e) {
                Some(text) => Some(Text { sql: q.string(text), guards: vec![] }),
                None => self.text(e),
            };
            let (l, r) = (side(b.left())?, side(b.right())?);
            let sql = match q {
                Mysql | Clickhouse => format!("concat({}, {})", l.sql, r.sql),
                SqlServer => format!("({} + {})", l.sql, r.sql),
                _ => format!("({} || {})", l.sql, r.sql),
            };
            return Some(Text { sql, guards: [l.guards, r.guards].concat() });
        }
        let call = expr.downcast_ref::<ScalarFunctionExpr>()?;
        let (first, rest) = call.args().split_first()?;
        let x = self.text(first)?;
        Some(match (call.name(), rest) {
            (name @ ("upper" | "lower"), []) => x.map(|x| format!("{name}({x})")),
            ("btrim" | "trim", []) => x.map(|x| match q {
                SqlServer => format!("ltrim(rtrim({x}))"),
                _ => format!("trim({x})"),
            }),
            (name @ ("ltrim" | "rtrim"), []) => x.map(|x| format!("{name}({x})")),
            ("replace", [from, to]) => {
                let from = q.string(plain(from)?);
                let to = match literal(to)?.try_as_str()?? {
                    "" => "''".to_string(),
                    _ => q.string(plain(to)?),
                };
                x.map(|x| match q {
                    // Otherwise the collation decides what is equal.
                    SqlServer => format!("replace({x} COLLATE Latin1_General_BIN2, {from}, {to})"),
                    _ => format!("replace({x}, {from}, {to})"),
                })
            }
            ("left", [n]) => {
                let n = integer(n).filter(|n| (0..=8000).contains(n))?;
                x.map(|x| q.piece(x, 1, Some(n)))
            }
            ("right", [n]) if matches!(q, Postgres | Mysql | SqlServer | Clickhouse | Ansi(H2 | Hsqldb)) => {
                let n = integer(n).filter(|n| (1..=8000).contains(n))?;
                x.map(|x| format!("right({x}, {n})"))
            }
            ("substr" | "substring", [start]) => {
                let start = integer(start).filter(|n| (1..=8000).contains(n))?;
                x.map(|x| q.piece(x, start, None))
            }
            ("substr" | "substring", [start, count]) => {
                let start = integer(start).filter(|n| (1..=8000).contains(n))?;
                let count = integer(count).filter(|n| (0..=8000).contains(n))?;
                x.map(|x| q.piece(x, start, Some(count)))
            }
            _ => return None,
        })
    }

    /// `length(text)` and `strpos(text, 'a')`.
    pub fn measure(&self, call: &ScalarFunctionExpr) -> Option<Operand> {
        let q = self.dialect;
        let (first, rest) = call.args().split_first()?;
        let x = self.text(first)?;
        let measured = match (call.name(), rest) {
            ("character_length" | "char_length" | "length", []) => match q {
                Mysql | Ansi(Hsqldb) => format!("char_length({})", x.sql),
                Clickhouse => format!("lengthUTF8({})", x.sql),
                // Spaces at the end don't count there.
                SqlServer => format!("(len({} + N'x') - 1)", x.sql),
                _ => format!("length({})", x.sql),
            },
            ("strpos", [part]) => {
                let part = q.string(plain(part)?);
                match q {
                    Postgres => format!("strpos({}, {part})", x.sql),
                    Mysql => format!("instr(CAST({} AS BINARY), {part})", x.sql),
                    Clickhouse => format!("position({}, {part})", x.sql),
                    SqlServer => format!("charindex({part}, {} COLLATE Latin1_General_BIN2)", x.sql),
                    Sqlite | Oracle => format!("instr({}, {part})", x.sql),
                    _ => format!("locate({part}, {})", x.sql),
                }
            }
            _ => return None,
        };
        // An empty text is NULL there.
        let sql = if q == Oracle { format!("nvl({measured}, 0)") } else { measured };
        Some(Operand { sql, ty: ColType::Int32, uuid: false, exact: false, bytes: false, digits: 10, guards: x.guards })
    }

    /// A part of a date that is a whole number.
    pub fn date_part(&self, part: &str, inner: Operand) -> Option<Operand> {
        // With a time zone, the day depends on the session.
        if !matches!(inner.ty, ColType::Date | ColType::Timestamp) {
            return None;
        }
        let q = self.dialect;
        let x = &inner.sql;
        let of_day = matches!(part, "hour" | "minute");
        if of_day && inner.ty == ColType::Date {
            return None;
        }
        let sql = match (part, q) {
            ("year" | "month" | "day" | "hour" | "minute", Ansi(Derby)) => format!("{part}({x})"),
            // What it calls DATE has hours too, but EXTRACT doesn't see them.
            ("hour" | "minute", Oracle) => format!("extract({part} from CAST({x} AS timestamp))"),
            ("year" | "month" | "day" | "hour" | "minute", Postgres | Mysql | Oracle | Ansi(_)) => {
                format!("extract({part} from {x})")
            }
            ("year", Clickhouse) => format!("toYear({x})"),
            ("month", Clickhouse) => format!("toMonth({x})"),
            ("day", Clickhouse) => format!("toDayOfMonth({x})"),
            ("hour", Clickhouse) => format!("toHour({x})"),
            ("minute", Clickhouse) => format!("toMinute({x})"),
            ("quarter", Clickhouse) => format!("toQuarter({x})"),
            ("doy", Clickhouse) => format!("toDayOfYear({x})"),
            ("dow", Clickhouse) => format!("(toDayOfWeek({x}) % 7)"),
            ("year" | "month" | "day" | "hour" | "minute" | "quarter", SqlServer) => format!("datepart({part}, {x})"),
            ("doy", SqlServer) => format!("datepart(dayofyear, {x})"),
            ("quarter" | "doy" | "dow", Postgres) => format!("extract({part} from {x})"),
            ("quarter", Mysql | Ansi(Db2 | H2 | Hsqldb)) => format!("quarter({x})"),
            ("doy", Mysql | Ansi(Db2 | H2 | Hsqldb)) => format!("dayofyear({x})"),
            ("dow", Mysql | Ansi(Db2 | Hsqldb)) => format!("(dayofweek({x}) - 1)"),
            _ => return None,
        };
        Some(Operand { sql, ty: ColType::Int32, digits: 4, ..inner })
    }

    /// `price * quantity`, with whole and decimal numbers.
    pub fn arithmetic(&self, b: &BinaryExpr, result: ColType) -> Option<Operand> {
        let q = self.dialect;
        if matches!(q, Unknown(_) | Access | Sqlite | Ansi(Derby | Other) | Cassandra | Documents) {
            return None;
        }
        let side = |e: &Arc<dyn PhysicalExpr>| match literal(e) {
            None => self.operand(e),
            Some(v) => {
                let (sql, digits) = match v {
                    ScalarValue::Int32(Some(v)) => (v.to_string(), digits(&v.to_string())),
                    ScalarValue::Int64(Some(v)) => (v.to_string(), digits(&v.to_string())),
                    ScalarValue::Decimal128(Some(v), _, s) => {
                        let sql = crate::domain::literal::decimal_text(*v, *s)?;
                        let whole = digits(sql.split('.').next().unwrap_or_default());
                        (sql, whole)
                    }
                    _ => return None,
                };
                let ty = ColType::from_arrow(&v.data_type());
                Some(Operand { sql: format!("({sql})"), ty, uuid: false, exact: true, bytes: false, digits, guards: vec![] })
            }
        };
        let (l, r) = (side(b.left())?, side(b.right())?);
        let number = |t: ColType| matches!(t, ColType::Int32 | ColType::Int64 | ColType::Decimal(..));
        if !number(l.ty) || !number(r.ty) || !number(result) {
            return None;
        }
        let digits = match b.op() {
            Operator::Plus | Operator::Minus => l.digits.max(r.digits) + 1,
            Operator::Multiply => l.digits + r.digits,
            // By zero is an error for some and NULL for others.
            Operator::Modulo if literal(b.right()).is_some_and(|v| !v.to_string().trim_matches(['0', '.', '-']).is_empty()) => {
                l.digits.min(r.digits)
            }
            _ => return None,
        };
        let scale = |t: ColType| if let ColType::Decimal(_, s) = t { s.max(0) as u16 } else { 0 };
        // Beyond this they round, or complain.
        let room = match q {
            Postgres | Mysql | Ansi(H2 | Hsqldb) => 60,
            Ansi(Db2) => 31,
            _ => 38,
        };
        let decimals = if *b.op() == Operator::Multiply { scale(l.ty) + scale(r.ty) } else { scale(l.ty).max(scale(r.ty)) };
        if digits + decimals > room || (matches!(result, ColType::Decimal(..)) && scale(result) < decimals) {
            return None;
        }
        // Trevo has the type that the plan says, and an overflow there is an error. Here it must not
        // happen earlier: the databases calculate with the type of the column.
        let whole = !matches!(result, ColType::Decimal(..));
        let limit = if result == ColType::Int32 { 9 } else { 18 };
        let wide = match (whole, digits <= limit) {
            (false, _) if q == Clickhouse => return None,
            (false, _) => None,
            (true, true) if q == Clickhouse => Some("toInt64"),
            (true, true) => Some(match q {
                Mysql => "signed",
                Oracle => "number(38)",
                _ => "bigint",
            }),
            // The value may not fit in what Trevo promised.
            (true, false) if self.trust == Trust::Exact => return None,
            (true, false) => Some(match q {
                Postgres => "numeric",
                Mysql => "decimal(65, 0)",
                Clickhouse => "toInt256",
                Oracle => "number(38)",
                Ansi(Db2) => "decimal(31, 0)",
                Ansi(_) => "decimal(60, 0)",
                _ => "decimal(38, 0)",
            }),
        };
        let cast = |sql: &str| match wide {
            None => sql.to_string(),
            Some(f) if q == Clickhouse => format!("{f}({sql})"),
            Some(ty) => format!("CAST({sql} AS {ty})"),
        };
        let (a, c) = (cast(&l.sql), cast(&r.sql));
        let sql = match (b.op(), q) {
            (Operator::Modulo, Oracle | Ansi(_)) => format!("mod({a}, {c})"),
            (op, _) => format!("({a} {op} {c})"),
        };
        let guards = [l.guards, r.guards].concat();
        Some(Operand { sql, ty: result, uuid: false, exact: true, bytes: false, digits, guards })
    }

    /// A cast that keeps the value: a wider integer, or a decimal with more room.
    pub fn wider(&self, cast: &CastExpr) -> Option<Operand> {
        let inner = self.operand(cast.expr())?;
        let to = ColType::from_arrow(cast.cast_type());
        let keeps = match (inner.ty, to) {
            (ColType::Int16, ColType::Int32 | ColType::Int64) | (ColType::Int32, ColType::Int64) => true,
            (ColType::Int16 | ColType::Int32 | ColType::Int64, ColType::Decimal(p, s)) => {
                s >= 0 && (p as i16 - s as i16) >= inner.digits as i16
            }
            (ColType::Decimal(p, s), ColType::Decimal(p2, s2)) => s2 >= s && p2 as i16 - s2 as i16 >= p as i16 - s as i16,
            _ => false,
        };
        // Only the types that come out of a plan, not a UInt32 that turned into one of these.
        keeps.then_some(Operand { ty: to, ..inner }).filter(|o| o.ty.arrow() == *cast.cast_type())
    }
}

/// How many digits a whole number has.
fn digits(text: &str) -> u16 {
    text.bytes().filter(u8::is_ascii_digit).count() as u16
}

impl Dialect {
    /// The characters from `start`, which is 1 or more.
    fn piece(self, x: &str, start: i64, count: Option<i64>) -> String {
        let count = match (self, count) {
            (SqlServer, None) => Some(i32::MAX as i64),
            (_, count) => count,
        };
        match (self, count) {
            (Ansi(_), None) => format!("substring({x} from {start})"),
            (Ansi(Db2), Some(n)) => format!("substring({x}, {start}, {n}, codeunits32)"),
            (Ansi(_), Some(n)) => format!("substring({x} from {start} for {n})"),
            (Sqlite | Oracle, None) => format!("substr({x}, {start})"),
            (Sqlite | Oracle, Some(n)) => format!("substr({x}, {start}, {n})"),
            (_, None) => format!("substring({x}, {start})"),
            (_, Some(n)) => format!("substring({x}, {start}, {n})"),
        }
    }
}
