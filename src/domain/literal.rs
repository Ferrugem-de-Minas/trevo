//! Values written as SQL constants.

use datafusion::common::ScalarValue;

use super::calendar::{date_text, time_text, timestamp_text};
use super::dialect::Dialect::{self, *};
use super::types::ColType;
use super::values::Value;

/// A constant to compare with a column of type `ty`, or `None` if it has another
/// type or an ambiguous representation.
pub fn comparable(value: &ScalarValue, ty: ColType, dialect: Dialect) -> Option<String> {
    match (value, ty) {
        (ScalarValue::Dictionary(_, v), _) => comparable(v, ty, dialect),
        (ScalarValue::Boolean(Some(v)), ColType::Bool) => match dialect {
            Sqlite | SqlServer => Some((*v as i32).to_string()),
            Oracle | Unknown(_) | Access | Documents => None,
            _ => Some(v.to_string()),
        },
        (ScalarValue::Int16(Some(v)), ColType::Int16) => Some(v.to_string()),
        (ScalarValue::Int32(Some(v)), ColType::Int32) => Some(v.to_string()),
        (ScalarValue::Int64(Some(v)), ColType::Int64) => Some(v.to_string()),
        // 0 and -0 are different for Arrow and equal for databases.
        (ScalarValue::Float64(Some(v)), ColType::Float64) if v.is_finite() && *v != 0.0 => Some(match dialect {
            Postgres => format!("'{v:e}'::float8"),
            // It reads the exponent as a name.
            Access => v.to_string(),
            _ => format!("{v:e}"),
        }),
        (ScalarValue::Decimal128(Some(v), _, s), ColType::Decimal(_, cs)) if *s == cs => {
            decimal(&unscaled(&v.to_string(), *s)?, *s, dialect)
        }
        (ScalarValue::Decimal256(Some(v), _, s), ColType::Decimal(_, cs)) if *s == cs => {
            decimal(&unscaled(&v.to_string(), *s)?, *s, dialect)
        }
        (ScalarValue::Date32(Some(days)), ColType::Date) => date(*days as i64, dialect),
        (ScalarValue::TimestampMicrosecond(Some(us), None), ColType::Timestamp)
        | (ScalarValue::TimestampMicrosecond(Some(us), Some(_)), ColType::TimestampTz) => timestamp(*us, ty, dialect),
        (ScalarValue::Utf8(Some(v)) | ScalarValue::Utf8View(Some(v)) | ScalarValue::LargeUtf8(Some(v)), ColType::Text) => {
            // For Oracle '' is NULL, and some databases stop at a NUL.
            // And some, among the unknown ones, give a meaning to the backslash.
            let odd = v.contains('\0') || (matches!(dialect, Unknown(_) | Access) && v.contains('\\'));
            (!(odd || dialect == Oracle && v.is_empty())).then(|| dialect.string(v))
        }
        _ => None,
    }
}

/// `1234`, with two decimals, is `12.34`.
pub fn decimal_text(value: i128, scale: i8) -> Option<String> {
    unscaled(&value.to_string(), scale)
}

/// A constant to store, for any type. An error when the database has no way to write it.
pub fn storable(value: &Value, ty: ColType, dialect: Dialect) -> Result<String, String> {
    let years = if dialect == Clickhouse { "1900 to 2299" } else { "1000 to 9999" };
    let range = || format!("the date is outside the years {years}");
    Ok(match (value, ty) {
        (Value::Null, _) => "NULL".into(),
        (Value::Int(v), ColType::Bool) => match dialect {
            Postgres | Clickhouse | Ansi(_) | Unknown(_) | Access => (*v != 0).to_string(),
            _ => v.to_string(),
        },
        (Value::Int(v), ColType::Date) => date(*v, dialect).ok_or_else(range)?,
        (Value::Int(v), ColType::Time) if matches!(dialect, Ansi(_) | Unknown(_) | Access) && v % 1_000_000 == 0 => {
            format!("{{t '{}'}}", &time_text(*v)[..8])
        }
        (Value::Int(v), ColType::Time) => format!("'{}'", time_text(*v)),
        (Value::Int(v), ColType::Timestamp | ColType::TimestampTz) => timestamp(*v, ty, dialect).ok_or_else(range)?,
        (Value::Int(v), _) => v.to_string(),
        (Value::Float(v), _) if v.is_finite() => match dialect {
            Postgres => format!("'{v:e}'"),
            Access => v.to_string(),
            _ => format!("{v:e}"),
        },
        (Value::Float(v), _) => match dialect {
            Postgres => format!("'{v}'"),
            Clickhouse if v.is_nan() => "nan".into(),
            Clickhouse => if *v > 0.0 { "inf" } else { "-inf" }.into(),
            _ => return Err(format!("{} can't store {v}", dialect_name(dialect))),
        },
        (Value::Text(v), ColType::Decimal(_, s)) => decimal(v, s, dialect).ok_or("invalid decimal")?,
        (Value::Text(v), _) if v.contains('\0') && dialect == Postgres => {
            return Err("PostgreSQL can't store a text with the character NUL".into())
        }
        (Value::Text(v), _) if v.contains('\\') && matches!(dialect, Unknown(_) | Access) => {
            return Err("Trevo doesn't know how this database writes a text with a backslash".into())
        }
        (Value::Text(v), _) => dialect.string(v),
        (Value::Bytes(v), _) => {
            let hex: String = v.iter().map(|b| format!("{b:02x}")).collect();
            match dialect {
                Postgres => format!("'\\x{hex}'"),
                Clickhouse => format!("unhex('{hex}')"),
                Oracle => format!("hextoraw('{hex}')"),
                SqlServer => format!("0x{hex}"),
                _ => format!("x'{hex}'"),
            }
        }
    })
}

fn dialect_name(d: Dialect) -> &'static str {
    match d {
        Mysql => "MySQL",
        Sqlite => "SQLite",
        _ => "this database",
    }
}

/// ClickHouse turns a date beyond these years into the last one that it knows, in silence.
fn known(text: String, dialect: Dialect) -> Option<String> {
    (dialect != Clickhouse || ("1900".."2300").contains(&&text[..4])).then_some(text)
}

fn date(days: i64, dialect: Dialect) -> Option<String> {
    let text = known(date_text(days)?, dialect)?;
    match dialect {
        Clickhouse => Some(format!("toDate32('{text}')")),
        SqlServer => Some(format!("CAST('{text}' AS date)")),
        Sqlite => Some(format!("'{text}'")),
        Documents => None,
        // The JDBC driver turns this into what its database takes.
        Ansi(_) | Unknown(_) | Access => Some(format!("{{d '{text}'}}")),
        _ => Some(format!("DATE '{text}'")),
    }
}

fn timestamp(micros: i64, ty: ColType, dialect: Dialect) -> Option<String> {
    let text = known(timestamp_text(micros)?, dialect)?;
    match dialect {
        Postgres if ty == ColType::TimestampTz => Some(format!("TIMESTAMPTZ '{text}+00'")),
        Clickhouse => Some(format!("toDateTime64('{text}', 6, 'UTC')")),
        SqlServer if ty == ColType::Timestamp => Some(format!("CAST('{text}' AS datetime2(6))")),
        Sqlite => Some(format!("'{text}'")),
        Postgres | Mysql => Some(format!("TIMESTAMP '{text}'")),
        Ansi(_) | Unknown(_) | Access if ty == ColType::Timestamp => Some(format!("{{ts '{text}'}}")),
        Oracle if ty == ColType::Timestamp => Some(format!("TIMESTAMP '{text}'")),
        Oracle | Ansi(_) | Unknown(_) | Access => Some(format!("TIMESTAMP '{text}+00:00'")),
        SqlServer => Some(format!("CAST('{text}+00:00' AS datetimeoffset(6))")),
        _ => None,
    }
}

fn unscaled(digits: &str, scale: i8) -> Option<String> {
    let scale = usize::try_from(scale).ok()?;
    let (sign, digits) = digits.strip_prefix('-').map_or(("", digits), |d| ("-", d));
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (int, frac) = digits.split_at(digits.len() - scale);
    Some(if scale == 0 { format!("{sign}{int}") } else { format!("{sign}{int}.{frac}") })
}

fn decimal(text: &str, scale: i8, dialect: Dialect) -> Option<String> {
    (scale >= 0).then(|| match dialect {
        // A plain constant would be a float.
        Clickhouse => format!("toDecimal256('{text}', {scale})"),
        _ => text.to_string(),
    })
}

pub fn is_uuid(v: &str) -> bool {
    v.len() == 36
        && v.bytes().enumerate().all(|(i, b)| if matches!(i, 8 | 13 | 18 | 23) { b == b'-' } else { b.is_ascii_hexdigit() })
}
