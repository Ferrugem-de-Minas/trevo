//! How rows of any database become Arrow, and Arrow rows become values again.

use std::borrow::Cow;
use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::{i256, SchemaRef};
use datafusion::common::ScalarValue;

use super::types::{arrow_schema, ColType, Column, WIDE_DECIMAL};

/// Access to a row of any driver, already in the transport form:
/// booleans, integers, dates (days) and times (microseconds) as i64; decimals as text.
pub trait Cells {
    fn int(&self, i: usize) -> Result<Option<i64>, String>;
    fn float(&self, i: usize) -> Result<Option<f64>, String>;
    fn text(&self, i: usize) -> Result<Option<Cow<'_, str>>, String>;
    fn bytes(&self, i: usize) -> Result<Option<Cow<'_, [u8]>>, String>;
}

enum Builder {
    Bool(BooleanBuilder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Dec128(Decimal128Builder, u8, i8),
    Dec256(Decimal256Builder, u8, i8),
    Date(Date32Builder),
    Time(Time64MicrosecondBuilder),
    Ts(TimestampMicrosecondBuilder),
    Text(StringBuilder),
    Binary(BinaryBuilder),
}

impl Builder {
    fn new(ty: ColType) -> Self {
        match ty {
            ColType::Bool => Builder::Bool(BooleanBuilder::new()),
            ColType::Int16 => Builder::Int16(Int16Builder::new()),
            ColType::Int32 => Builder::Int32(Int32Builder::new()),
            ColType::Int64 => Builder::Int64(Int64Builder::new()),
            ColType::Float32 => Builder::Float32(Float32Builder::new()),
            ColType::Float64 => Builder::Float64(Float64Builder::new()),
            ColType::Decimal(p, s) if p <= 38 => Builder::Dec128(Decimal128Builder::new().with_data_type(ty.arrow()), p, s),
            ColType::Decimal(p, s) => Builder::Dec256(Decimal256Builder::new().with_data_type(ty.arrow()), p, s),
            ColType::Date => Builder::Date(Date32Builder::new()),
            ColType::Time => Builder::Time(Time64MicrosecondBuilder::new()),
            ColType::Timestamp | ColType::TimestampTz => {
                Builder::Ts(TimestampMicrosecondBuilder::new().with_data_type(ty.arrow()))
            }
            ColType::Text => Builder::Text(StringBuilder::new()),
            ColType::Binary => Builder::Binary(BinaryBuilder::new()),
        }
    }

    fn append(&mut self, row: &impl Cells, i: usize) -> Result<(), String> {
        fn narrow<T: TryFrom<i64>>(v: Option<i64>) -> Result<Option<T>, String> {
            v.map(|v| T::try_from(v).map_err(|_| format!("the value {v} does not fit the declared type"))).transpose()
        }
        match self {
            Builder::Bool(b) => b.append_option(row.int(i)?.map(|v| v != 0)),
            Builder::Int16(b) => b.append_option(narrow(row.int(i)?)?),
            Builder::Int32(b) => b.append_option(narrow(row.int(i)?)?),
            Builder::Int64(b) => b.append_option(row.int(i)?),
            Builder::Float32(b) => b.append_option(row.float(i)?.map(|v| v as f32)),
            Builder::Float64(b) => b.append_option(row.float(i)?),
            Builder::Dec128(b, p, s) => {
                let v = row.text(i)?.map(|t| parse_decimal(&t, *p, *s)).transpose()?;
                b.append_option(v.map(|v| v.to_i128().expect("up to 38 digits fit in an i128")))
            }
            Builder::Dec256(b, p, s) => b.append_option(row.text(i)?.map(|t| parse_decimal(&t, *p, *s)).transpose()?),
            Builder::Date(b) => b.append_option(narrow(row.int(i)?)?),
            Builder::Time(b) => b.append_option(row.int(i)?),
            Builder::Ts(b) => b.append_option(row.int(i)?),
            Builder::Text(b) => b.append_option(row.text(i)?),
            Builder::Binary(b) => b.append_option(row.bytes(i)?),
        }
        Ok(())
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Builder::Bool(b) => Arc::new(b.finish()),
            Builder::Int16(b) => Arc::new(b.finish()),
            Builder::Int32(b) => Arc::new(b.finish()),
            Builder::Int64(b) => Arc::new(b.finish()),
            Builder::Float32(b) => Arc::new(b.finish()),
            Builder::Float64(b) => Arc::new(b.finish()),
            Builder::Dec128(b, ..) => Arc::new(b.finish()),
            Builder::Dec256(b, ..) => Arc::new(b.finish()),
            Builder::Date(b) => Arc::new(b.finish()),
            Builder::Time(b) => Arc::new(b.finish()),
            Builder::Ts(b) => Arc::new(b.finish()),
            Builder::Text(b) => Arc::new(b.finish()),
            Builder::Binary(b) => Arc::new(b.finish()),
        }
    }
}

/// Collects rows into Arrow batches.
pub struct BatchBuilder {
    schema: SchemaRef,
    builders: Vec<Builder>,
    names: Vec<String>,
    pub rows: usize,
}

impl BatchBuilder {
    pub fn new(columns: &[Column]) -> Self {
        Self {
            schema: arrow_schema(columns),
            builders: columns.iter().map(|c| Builder::new(c.ty())).collect(),
            names: columns.iter().map(|c| c.name.clone()).collect(),
            rows: 0,
        }
    }

    pub fn push(&mut self, row: &impl Cells) -> Result<(), String> {
        for (i, b) in self.builders.iter_mut().enumerate() {
            b.append(row, i).map_err(|e| format!("column {}: {e}", self.names[i]))?;
        }
        self.rows += 1;
        Ok(())
    }

    pub fn finish(&mut self) -> Result<RecordBatch, String> {
        let arrays = self.builders.iter_mut().map(Builder::finish).collect();
        let options = RecordBatchOptions::new().with_row_count(Some(std::mem::take(&mut self.rows)));
        RecordBatch::try_new_with_options(self.schema.clone(), arrays, &options).map_err(|e| e.to_string())
    }
}

/// One value on its way to a database or to another process.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    /// Booleans, integers, dates (days) and times (microseconds).
    Int(i64),
    Float(f64),
    /// Text and decimals.
    Text(String),
    Bytes(Vec<u8>),
}

/// The value of a row, whose array must have the type `ty.arrow()`.
pub fn value(array: &dyn Array, row: usize, ty: ColType) -> Value {
    use datafusion::arrow::datatypes::*;
    if array.is_null(row) {
        return Value::Null;
    }
    match ty {
        ColType::Bool => Value::Int(array.as_boolean().value(row) as i64),
        ColType::Int16 => Value::Int(array.as_primitive::<Int16Type>().value(row) as i64),
        ColType::Int32 => Value::Int(array.as_primitive::<Int32Type>().value(row) as i64),
        ColType::Int64 => Value::Int(array.as_primitive::<Int64Type>().value(row)),
        ColType::Date => Value::Int(array.as_primitive::<Date32Type>().value(row) as i64),
        ColType::Time => Value::Int(array.as_primitive::<Time64MicrosecondType>().value(row)),
        ColType::Timestamp | ColType::TimestampTz => Value::Int(array.as_primitive::<TimestampMicrosecondType>().value(row)),
        // Through text, so that 0.1 stays 0.1 in a wider column.
        ColType::Float32 => Value::Float(array.as_primitive::<Float32Type>().value(row).to_string().parse().unwrap_or(f64::NAN)),
        ColType::Float64 => Value::Float(array.as_primitive::<Float64Type>().value(row)),
        ColType::Decimal(p, _) if p <= 38 => Value::Text(array.as_primitive::<Decimal128Type>().value_as_string(row)),
        ColType::Decimal(..) => Value::Text(array.as_primitive::<Decimal256Type>().value_as_string(row)),
        ColType::Text => Value::Text(array.as_string::<i32>().value(row).to_string()),
        ColType::Binary => Value::Bytes(array.as_binary::<i32>().value(row).to_vec()),
    }
}

/// A row that is already in memory.
impl Cells for Vec<Value> {
    fn int(&self, i: usize) -> Result<Option<i64>, String> {
        match &self[i] {
            Value::Null => Ok(None),
            Value::Int(v) => Ok(Some(*v)),
            other => Err(format!("expected a number and got {other:?}")),
        }
    }
    fn float(&self, i: usize) -> Result<Option<f64>, String> {
        match &self[i] {
            Value::Null => Ok(None),
            Value::Float(v) => Ok(Some(*v)),
            Value::Int(v) => Ok(Some(*v as f64)),
            other => Err(format!("expected a number and got {other:?}")),
        }
    }
    fn text(&self, i: usize) -> Result<Option<Cow<'_, str>>, String> {
        match &self[i] {
            Value::Null => Ok(None),
            Value::Text(v) => Ok(Some(Cow::Borrowed(v))),
            other => Err(format!("expected text and got {other:?}")),
        }
    }
    fn bytes(&self, i: usize) -> Result<Option<Cow<'_, [u8]>>, String> {
        match &self[i] {
            Value::Null => Ok(None),
            Value::Bytes(v) => Ok(Some(Cow::Borrowed(v))),
            other => Err(format!("expected bytes and got {other:?}")),
        }
    }
}

/// Reads "-12.345" as an integer of `scale` decimals, rounding half away from zero.
pub fn parse_decimal(text: &str, precision: u8, scale: i8) -> Result<i256, String> {
    let bad = || format!("the value {text} is not a decimal number Trevo can represent; read this column as text with remote()");
    let too_long = || format!("the value {text} has more digits than numeric({precision},{scale}) holds");
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
    if int.len() + frac.len() == 0 || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit()) {
        return Err(bad());
    }
    let scale = scale.max(0) as usize;
    // Enough for almost every value, and much faster than going through a text.
    if int.len() + scale <= 38 {
        let digit = |n: i128, d: &u8| n * 10 + (d - b'0') as i128;
        let kept = frac.as_bytes().iter().chain(std::iter::repeat(&b'0')).take(scale);
        let value = int.as_bytes().iter().chain(kept).fold(0, digit);
        if value >= 10i128.pow(precision.min(38) as u32) {
            return Err(too_long());
        }
        let value = value + frac.as_bytes().get(scale).is_some_and(|d| *d >= b'5') as i128;
        return Ok(i256::from_i128(if negative { -value } else { value }));
    }
    let kept = &frac[..frac.len().min(scale)];
    let round_up = frac.as_bytes().get(scale).is_some_and(|d| *d >= b'5');
    let unscaled = format!("{int}{kept:0<scale$}");
    let unscaled = unscaled.trim_start_matches('0');
    if unscaled.len() > precision as usize {
        return Err(too_long());
    }
    let mut value = if unscaled.is_empty() { i256::ZERO } else { i256::from_string(unscaled).ok_or_else(bad)? };
    if round_up {
        value = value.wrapping_add(i256::ONE);
    }
    Ok(if negative { value.wrapping_neg() } else { value })
}

/// The smallest decimal type that holds the number.
pub fn decimal_param(text: &str) -> Result<ScalarValue, String> {
    let scale = text.split_once('.').map_or(0, |(_, f)| f.len());
    let digits = text.bytes().filter(u8::is_ascii_digit).count();
    if digits <= 38 {
        let v = parse_decimal(text, 38, scale as i8)?;
        let precision = digits.max(scale).max(1) as u8;
        return Ok(ScalarValue::Decimal128(v.to_i128(), precision, scale as i8));
    }
    let ColType::Decimal(p, s) = WIDE_DECIMAL else { unreachable!() };
    Ok(ScalarValue::Decimal256(Some(parse_decimal(text, p, s)?), p, s))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals() {
        let p = |t: &str, p, s| parse_decimal(t, p, s).map(|v| v.to_string());
        assert_eq!(p("12.3", 10, 2).unwrap(), "1230");
        assert_eq!(p("-0.005", 10, 2).unwrap(), "-1");
        assert_eq!(p("0.004", 10, 2).unwrap(), "0");
        assert_eq!(p("1.99999", 76, 2).unwrap(), "200");
        assert_eq!(p("0", 10, 2).unwrap(), "0");
        assert_eq!(p("18446744073709551615", 20, 0).unwrap(), "18446744073709551615");
        assert!(p("123", 2, 0).is_err());
        let nines = "9".repeat(38);
        for (precision, scale) in [(38, 0), (76, 20)] {
            assert_eq!(p(&nines, precision, scale).unwrap(), nines.clone() + &"0".repeat(scale as usize));
            assert_eq!(p(&format!("-{nines}"), precision, scale).unwrap(), format!("-{nines}{}", "0".repeat(scale as usize)));
        }
        assert!(p(&format!("1{nines}"), 38, 0).is_err());
        assert_eq!(p("000000000000000000000000000000000000000000007.5", 10, 1).unwrap(), "75");
        assert_eq!(p(".5", 10, 1).unwrap(), "5");
        for t in ["NaN", "Infinity", "", "-", "1e5", "1.2.3"] {
            assert!(p(t, 10, 2).is_err(), "{t}");
        }
    }
}
