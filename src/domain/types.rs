//! The types Trevo understands, and what it knows about a remote column.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};

use serde::{Deserialize, Serialize};

use super::dialect::Dialect;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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

impl ColType {
    /// The type that somebody writes in the configuration: `decimal(10, 2)`.
    pub fn parse(text: &str) -> Option<ColType> {
        let text = text.trim().to_lowercase();
        Some(match text.split('(').next()?.trim() {
            "boolean" | "bool" => ColType::Bool,
            "smallint" => ColType::Int16,
            "int" | "integer" => ColType::Int32,
            "bigint" => ColType::Int64,
            "real" | "float" => ColType::Float32,
            "double" | "double precision" => ColType::Float64,
            "decimal" | "numeric" => match type_args(&text)[..] {
                [] => WIDE_DECIMAL,
                [p @ 1..=76] => ColType::Decimal(p as u8, 0),
                [p @ 1..=76, s] if (0..=p).contains(&s) => ColType::Decimal(p as u8, s as i8),
                _ => return None,
            },
            "date" => ColType::Date,
            "time" => ColType::Time,
            "timestamp" => ColType::Timestamp,
            "timestamptz" => ColType::TimestampTz,
            "text" | "varchar" => ColType::Text,
            "binary" | "bytea" => ColType::Binary,
            _ => return None,
        })
    }

    pub fn from_code(code: u8, precision: u8, scale: i8) -> Option<ColType> {
        Some(match code {
            1 => ColType::Bool,
            2 => ColType::Int16,
            3 => ColType::Int32,
            4 => ColType::Int64,
            5 => ColType::Float32,
            6 => ColType::Float64,
            7 if (1..=76).contains(&precision) && scale >= 0 && scale as u8 <= precision => ColType::Decimal(precision, scale),
            8 => ColType::Date,
            9 => ColType::Time,
            10 => ColType::Timestamp,
            11 => ColType::TimestampTz,
            12 => ColType::Text,
            13 => ColType::Binary,
            _ => return None,
        })
    }

    /// The number that stands for the type in the conversations with Java.
    pub fn code(self) -> u8 {
        match self {
            ColType::Bool => 1,
            ColType::Int16 => 2,
            ColType::Int32 => 3,
            ColType::Int64 => 4,
            ColType::Float32 => 5,
            ColType::Float64 => 6,
            ColType::Decimal(..) => 7,
            ColType::Date => 8,
            ColType::Time => 9,
            ColType::Timestamp => 10,
            ColType::TimestampTz => 11,
            ColType::Text => 12,
            ColType::Binary => 13,
        }
    }
}

/// The place of the column in the SQL templates of a `Mapping`.
pub const X: &str = "\u{1}";

/// Fills in a template.
pub fn at(template: &str, column: &str) -> String {
    template.replace(X, column)
}

/// How a column may appear in a WHERE sent to its database.
///
/// Trevo usually filters again, so the database may return too many rows but
/// never too few. A column where that can't be promised gets `Filter::No`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Filter {
    No,
    /// Compare this SQL expression.
    Expr(String),
    /// The same, but only with values that are valid UUIDs: others are an error in the database.
    Uuid(String),
}

/// A form of the column where `=` means what it means for Trevo: the same value,
/// without collations, padding or special dates. Joins and groups can run in the
/// database only through it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Key {
    pub expr: String,
    /// From that form back to an ordinary value.
    pub back: String,
}

impl Key {
    pub fn plain() -> Option<Key> {
        Key::of(X)
    }

    pub fn of(expr: &str) -> Option<Key> {
        Some(Key { expr: expr.into(), back: X.into() })
    }
}

/// Everything that depends on the type a column has in its database. The texts
/// are SQL templates, so that they also work for a column of a subquery.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Mapping {
    pub ty: ColType,
    /// What to SELECT so that the value arrives in the form `BatchBuilder` expects.
    pub select: String,
    pub filter: Filter,
    /// False when the database may hold a value that Trevo shows as NULL.
    pub null_filter: bool,
    pub key: Option<Key>,
}

impl Mapping {
    /// A type that needs no conversion and compares as usual.
    pub fn plain(ty: ColType) -> Self {
        Self::new(ty, X, Filter::Expr(X.into()), Key::plain())
    }

    pub fn new(ty: ColType, select: &str, filter: Filter, key: Option<Key>) -> Self {
        Mapping { ty, select: select.into(), filter, null_filter: true, key }
    }

    /// Readable, but never compared in the database.
    pub fn opaque(ty: ColType, select: &str) -> Self {
        Self::new(ty, select, Filter::No, None)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    /// The name in the database, when it is not `name`: Oracle, for example,
    /// calls ID what everybody writes as id.
    pub real: Option<String>,
    /// The type as the database calls it.
    pub native: String,
    pub nullable: bool,
    /// Position in the primary key, from 1.
    pub pk: Option<u16>,
    pub map: Mapping,
}

impl Column {
    pub fn ty(&self) -> ColType {
        self.map.ty
    }

    /// A list there, although it is a text here. Its `{}` isn't JSON.
    pub fn is_list(&self) -> bool {
        self.native.ends_with("[]") || self.native.starts_with("Array(")
    }

    /// The way to write it in the SQL of its database.
    pub fn quoted(&self, dialect: Dialect) -> String {
        dialect.quote(self.real.as_ref().unwrap_or(&self.name))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Table {
    pub schema: String,
    pub name: String,
    /// What to write after FROM, when it is not simply schema.name.
    pub relation: Option<String>,
    pub is_view: bool,
    pub rows: Option<u64>,
    pub columns: Vec<Column>,
}

impl Table {
    /// What goes after FROM.
    pub fn from(&self, q: Dialect) -> String {
        self.relation.clone().unwrap_or_else(|| format!("{}.{}", q.quote(&self.schema), q.quote(&self.name)))
    }
}

pub fn arrow_schema(columns: &[Column]) -> SchemaRef {
    // Nullable even when the database says otherwise: the promise is the
    // database's, and a wrong one would make the optimizer drop rows.
    Arc::new(Schema::new(columns.iter().map(|c| Field::new(&c.name, c.ty().arrow(), true)).collect::<Vec<_>>()))
}

/// `numeric(10,2)` -> `[10, 2]`.
pub fn type_args(native: &str) -> Vec<i64> {
    let Some((_, rest)) = native.split_once('(') else { return vec![] };
    let args = rest.split(')').next().unwrap_or_default();
    args.split(',').filter_map(|a| a.trim().parse().ok()).collect()
}
