//! Tables out of documents: guesses the columns from a sample and turns each
//! document into a row.

use std::collections::BTreeMap;

use serde_json::Value as Json;

use super::calendar::parse_timestamp;
use super::types::{ColType, Column, Filter, Key, Mapping, WIDE_DECIMAL, X};
use super::values::Value;

/// A type that holds the values of both.
pub fn merge(a: ColType, b: ColType) -> ColType {
    use ColType::*;
    match (a, b) {
        (a, b) if a == b => a,
        (Int32, Int64) | (Int64, Int32) => Int64,
        (Int32 | Int64, Float64) | (Float64, Int32 | Int64) => Float64,
        (Decimal(..), Int32 | Int64 | Float64) | (Int32 | Int64 | Float64, Decimal(..)) => WIDE_DECIMAL,
        _ => Text,
    }
}

/// The columns seen so far, in the order they showed up.
#[derive(Default)]
pub struct Sample {
    order: Vec<String>,
    types: BTreeMap<String, Option<ColType>>,
}

impl Sample {
    /// `None` is a NULL, which says nothing about the type.
    pub fn see(&mut self, path: &str, ty: Option<ColType>) {
        let known = self.types.entry(path.to_string()).or_insert_with(|| {
            self.order.push(path.to_string());
            None
        });
        *known = match (*known, ty) {
            (Some(a), Some(b)) => Some(merge(a, b)),
            (a, b) => a.or(b),
        };
    }

    /// `endereco.cidade` becomes the column endereco_cidade.
    pub fn columns(self) -> Vec<Column> {
        let mut columns: Vec<Column> = vec![];
        for path in self.order {
            let ty = self.types[&path].unwrap_or(ColType::Text);
            let mut name = path.replace('.', "_");
            while columns.iter().any(|c| c.name == name) {
                name.push('_');
            }
            columns.push(column(name, path, ty, ""));
        }
        columns
    }
}

pub fn column(name: String, path: String, ty: ColType, native: &str) -> Column {
    let map = Mapping::new(ty, X, Filter::Expr(X.into()), Key::plain());
    let real = (name != path).then_some(path);
    Column { name, real, native: native.into(), nullable: true, pk: None, map }
}

/// A value of a JSON answer, where numbers and dates may come as text and an
/// empty text stands for nothing unless the column is text.
pub fn cell(found: Option<&Json>, ty: ColType) -> Result<Value, String> {
    let bad = |v: &Json| format!("the value {v} doesn't fit the type of the column");
    let found = match found {
        None | Some(Json::Null) => return Ok(Value::Null),
        Some(v) => v,
    };
    let text = match found {
        Json::String(s) => s.clone(),
        other => other.to_string(),
    };
    if text.is_empty() && ty != ColType::Text {
        return Ok(Value::Null);
    }
    Ok(match ty {
        ColType::Text => Value::Text(text),
        ColType::Bool => match text.as_str() {
            "true" | "1" => Value::Int(1),
            "false" | "0" => Value::Int(0),
            _ => return Err(bad(found)),
        },
        ColType::Int16 | ColType::Int32 | ColType::Int64 => Value::Int(text.replace(',', "").parse().map_err(|_| bad(found))?),
        ColType::Float32 | ColType::Float64 => Value::Float(text.parse().map_err(|_| bad(found))?),
        ColType::Decimal(..) => Value::Text(text.replace(',', "")),
        ColType::Date => Value::Int(parse_timestamp(&text).ok_or_else(|| bad(found))?.div_euclid(86_400_000_000)),
        ColType::Timestamp | ColType::TimestampTz => Value::Int(moment(&text).ok_or_else(|| bad(found))?),
        ColType::Time | ColType::Binary => return Err(bad(found)),
    })
}

/// `2026-02-28T10:14:15.123-03:00` or `2026-02-28 13:14:15`, as microseconds in UTC.
pub fn moment(text: &str) -> Option<i64> {
    let cut = text.char_indices().skip(19).find(|(_, c)| matches!(c, '+' | '-')).map(|(i, _)| i);
    let Some(cut) = cut else { return parse_timestamp(text) };
    let (local, offset) = text.split_at(cut);
    let digits: String = offset[1..].chars().filter(|c| c.is_ascii_digit()).collect();
    let (hours, minutes) = (digits.get(..2)?.parse::<i64>().ok()?, digits.get(2..4).unwrap_or("00").parse::<i64>().ok()?);
    let shift = (hours * 60 + minutes) * 60_000_000 * if offset.starts_with('-') { -1 } else { 1 };
    Some(parse_timestamp(local)? - shift)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn types_widen_until_everything_fits() {
        let mut s = Sample::default();
        for (path, ty) in [
            ("a", Some(ColType::Int32)),
            ("a", None),
            ("a", Some(ColType::Int64)),
            ("b.c", Some(ColType::Int64)),
            ("b_c", None),
            ("b.c", Some(ColType::Float64)),
            ("d", Some(ColType::Bool)),
            ("d", Some(ColType::Int32)),
        ] {
            s.see(path, ty);
        }
        let columns: Vec<_> = s.columns().into_iter().map(|c| (c.name.clone(), c.real.clone(), c.ty())).collect();
        let expected = [
            ("a", None, ColType::Int64),
            ("b_c", Some("b.c"), ColType::Float64),
            ("b_c_", Some("b_c"), ColType::Text),
            ("d", None, ColType::Text),
        ];
        assert_eq!(columns, expected.map(|(n, r, t)| (n.to_string(), r.map(str::to_string), t)));
    }

    #[test]
    fn cells() {
        assert_eq!(cell(Some(&json!("")), ColType::Int32), Ok(Value::Null));
        assert_eq!(cell(Some(&json!("")), ColType::Text), Ok(Value::Text("".into())));
        assert_eq!(cell(Some(&json!({"a": 1})), ColType::Text), Ok(Value::Text("{\"a\":1}".into())));
        assert_eq!(cell(Some(&json!("1,234")), ColType::Int32), Ok(Value::Int(1234)));
        assert!(cell(Some(&json!("x")), ColType::Int32).is_err());
    }

    #[test]
    fn moments() {
        let utc = moment("2026-02-28 13:14:15").unwrap();
        for t in ["2026-02-28T10:14:15.000-03:00", "2026-02-28T13:14:15Z", "2026-02-28T18:44:15+0530"] {
            assert_eq!(moment(t), Some(utc), "{t}");
        }
    }
}
