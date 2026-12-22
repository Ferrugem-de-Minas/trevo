//! The types Trevo understands, and how rows of any database become Arrow.

use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::{i256, DataType, Field, Schema, SchemaRef, TimeUnit};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColType {
    Bool,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Decimal(u8, i8),
    Date,
    Time,
    Timestamp,
    TimestampTz,
    Text,
    Binary,
}

/// For decimals whose column declares no precision: 56 integer digits, 20 decimals.
pub const WIDE_DECIMAL: ColType = ColType::Decimal(76, 20);

impl ColType {
    pub fn arrow(self) -> DataType {
        match self {
            ColType::Bool => DataType::Boolean,
            ColType::Int16 => DataType::Int16,
            ColType::Int32 => DataType::Int32,
            ColType::Int64 => DataType::Int64,
            ColType::Float32 => DataType::Float32,
            ColType::Float64 => DataType::Float64,
            ColType::Decimal(p, s) if p <= 38 => DataType::Decimal128(p, s),
            ColType::Decimal(p, s) => DataType::Decimal256(p, s),
            ColType::Date => DataType::Date32,
            ColType::Time => DataType::Time64(TimeUnit::Microsecond),
            ColType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            ColType::TimestampTz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            ColType::Text => DataType::Utf8,
            ColType::Binary => DataType::Binary,
        }
    }

    /// The type a query result travels as; anything unusual becomes text.
    pub fn from_arrow(t: &DataType) -> ColType {
        match t {
            DataType::Boolean => ColType::Bool,
            DataType::Int8 | DataType::Int16 | DataType::UInt8 => ColType::Int16,
            DataType::Int32 | DataType::UInt16 => ColType::Int32,
            DataType::Int64 | DataType::UInt32 => ColType::Int64,
            DataType::UInt64 => ColType::Decimal(20, 0),
            DataType::Float16 | DataType::Float32 => ColType::Float32,
            DataType::Float64 => ColType::Float64,
            DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => {
                ColType::Decimal(*p, *s)
            }
            DataType::Date32 => ColType::Date,
            DataType::Time32(_) | DataType::Time64(_) => ColType::Time,
            DataType::Date64 | DataType::Timestamp(_, None) => ColType::Timestamp,
            DataType::Timestamp(_, Some(_)) => ColType::TimestampTz,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => ColType::Binary,
            DataType::Dictionary(_, v) => ColType::from_arrow(v),
            _ => ColType::Text,
        }
    }
}

/// How a column may appear in a WHERE sent to its database.
///
/// Trevo always filters again, so the database may return too many rows but
/// never too few. A column where that can't be promised gets `Filter::No`.
#[derive(Debug, Clone, PartialEq)]
pub enum Filter {
    No,
    /// Compare this SQL expression.
    Expr(String),
    /// The same, but only with values that are valid UUIDs: others are an error in the database.
    Uuid(String),
}

#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub ty: ColType,
    /// The type as the database calls it.
    pub native: String,
    pub nullable: bool,
    /// Position in the primary key, from 1.
    pub pk: Option<u16>,
    /// What to SELECT so that the value arrives in the form `Builder` expects.
    pub select: String,
    pub filter: Filter,
    /// False when the database may hold a value that Trevo shows as NULL.
    pub null_filter: bool,
}

#[derive(Debug, Clone)]
pub struct Table {
    pub schema: String,
    pub name: String,
    pub is_view: bool,
    pub rows: Option<u64>,
    pub columns: Vec<Column>,
}

pub fn arrow_schema(columns: &[Column]) -> SchemaRef {
    // Nullable even when the database says otherwise: the promise is the
    // database's, and a wrong one would make the optimizer drop rows.
    Arc::new(Schema::new(columns.iter().map(|c| Field::new(&c.name, c.ty.arrow(), true)).collect::<Vec<_>>()))
}

/// Access to a row of any sqlx driver, already in the transport form:
/// booleans, integers, dates (days) and times (microseconds) as i64; decimals as text.
pub trait Cells {
    fn int(&self, i: usize) -> Result<Option<i64>, String>;
    fn float(&self, i: usize) -> Result<Option<f64>, String>;
    fn text(&self, i: usize) -> Result<Option<String>, String>;
    fn bytes(&self, i: usize) -> Result<Option<Vec<u8>>, String>;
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
            builders: columns.iter().map(|c| Builder::new(c.ty)).collect(),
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

/// Reads "-12.345" as an integer of `scale` decimals, rounding half away from zero.
pub fn parse_decimal(text: &str, precision: u8, scale: i8) -> Result<i256, String> {
    let bad = || format!("the value {text} is not a decimal number Trevo can represent; read this column as text with remote()");
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
    if int.len() + frac.len() == 0 || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit()) {
        return Err(bad());
    }
    let scale = scale.max(0) as usize;
    let kept = &frac[..frac.len().min(scale)];
    let round_up = frac.as_bytes().get(scale).is_some_and(|d| *d >= b'5');
    let unscaled = format!("{int}{kept:0<scale$}");
    let unscaled = unscaled.trim_start_matches('0');
    if unscaled.len() > precision as usize {
        return Err(format!("the value {text} has more digits than numeric({precision},{scale}) holds"));
    }
    let mut value = if unscaled.is_empty() { i256::ZERO } else { i256::from_string(unscaled).ok_or_else(bad)? };
    if round_up {
        value = value.wrapping_add(i256::ONE);
    }
    Ok(if negative { value.wrapping_neg() } else { value })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals() {
        let p = |t, p, s| parse_decimal(t, p, s).map(|v| v.to_string());
        assert_eq!(p("12.3", 10, 2).unwrap(), "1230");
        assert_eq!(p("-0.005", 10, 2).unwrap(), "-1");
        assert_eq!(p("0.004", 10, 2).unwrap(), "0");
        assert_eq!(p("1.99999", 76, 2).unwrap(), "200");
        assert_eq!(p("0", 10, 2).unwrap(), "0");
        assert_eq!(p("18446744073709551615", 20, 0).unwrap(), "18446744073709551615");
        assert!(p("123", 2, 0).is_err());
        for t in ["NaN", "Infinity", "", "-", "1e5", "1.2.3"] {
            assert!(p(t, 10, 2).is_err(), "{t}");
        }
    }
}
