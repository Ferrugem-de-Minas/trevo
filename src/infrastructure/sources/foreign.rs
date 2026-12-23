//! What JDBC and ODBC have in common: how a driver of somebody else describes its database.

use super::*;

/// `NAME` -> `name`, when the database folds names to uppercase.
pub fn lower(name: &str, uppercase: bool) -> Option<String> {
    (uppercase && !name.chars().any(char::is_lowercase)).then(|| name.to_lowercase()).filter(|l| l != name)
}

/// For databases without schemas.
pub fn named(schema: &str) -> String {
    if schema.is_empty() { "main" } else { schema }.to_string()
}

/// The codes are the ones of java.sql.Types, plus some that vendors made up.
pub fn mapping(dialect: Dialect, native: &str, code: i32, size: i32, scale: i32) -> Mapping {
    let same = |ty| Mapping::new(ty, X, Filter::Expr(X.into()), Key::plain());
    let opaque = |ty| Mapping::opaque(ty, X);
    let native = native.to_lowercase();
    if dialect == Dialect::Cassandra {
        // Only these are compared there: see `cql`.
        return match native.as_str() {
            "boolean" => Mapping { key: None, ..same(ColType::Bool) },
            "int" => Mapping { key: None, ..same(ColType::Int32) },
            "bigint" => Mapping { key: None, ..same(ColType::Int64) },
            "text" | "varchar" | "ascii" => Mapping { key: None, ..same(ColType::Text) },
            "tinyint" | "smallint" => opaque(ColType::Int16),
            "counter" => opaque(ColType::Int64),
            "float" => opaque(ColType::Float32),
            "double" => opaque(ColType::Float64),
            "decimal" | "varint" => opaque(WIDE_DECIMAL),
            "date" => opaque(ColType::Date),
            "time" => opaque(ColType::Time),
            // A moment, whatever the driver says.
            "timestamp" => opaque(ColType::TimestampTz),
            "blob" => opaque(ColType::Binary),
            _ => opaque(ColType::Text),
        };
    }
    if matches!(dialect, Dialect::Unknown(_)) {
        // Sybase. Its drivers cut the microseconds of these, except in a text.
        let whole = format!("convert(varchar(30), convert(bigdatetime, {X}), 140)");
        match native.as_str() {
            "bigdatetime" => return Mapping::opaque(ColType::Timestamp, &whole),
            "bigtime" => return Mapping::opaque(ColType::Time, &format!("substring({whole}, 12, 15)")),
            // Written in thirds of milliseconds, as in SQL Server.
            "datetime" => return opaque(ColType::Timestamp),
            "unsigned bigint" => return opaque(ColType::Decimal(20, 0)),
            _ => {}
        }
    }
    if dialect == Dialect::SqlServer && native == "uniqueidentifier" {
        // Read in uppercase, and every other database writes it in lowercase.
        let text = format!("lower(convert(varchar(36), {X}))");
        return Mapping::new(ColType::Text, &text, Filter::Uuid(X.into()), None);
    }
    match code {
        // BIT(n) is a string of bits for some.
        -7 if size > 1 && dialect != Dialect::SqlServer => opaque(ColType::Text),
        -7 | 16 => same(ColType::Bool),
        -6 | 5 => same(ColType::Int16),
        4 => same(ColType::Int32),
        -5 => same(ColType::Int64),
        7 => opaque(ColType::Float32),
        6 | 8 | 100 | 101 => Mapping { key: None, ..same(ColType::Float64) },
        // Money: the driver says 8 digits for a table that it has just created, and 100 when it reads the file again.
        2 | 3 if dialect == Dialect::Access && scale == 4 && (size == 8 || size > 76) => same(ColType::Decimal(19, 4)),
        2 | 3 if (1..=76).contains(&size) && (0..=size).contains(&scale) => same(ColType::Decimal(size as u8, scale as i8)),
        // Without a declared size, as NUMBER in Oracle, Trevo rounds.
        2 | 3 if dialect == Dialect::Oracle => Mapping::new(WIDE_DECIMAL, X, Filter::Expr(format!("round({X}, 20)")), None),
        2 | 3 => opaque(WIDE_DECIMAL),
        91 => same(ColType::Date),
        92 => opaque(ColType::Time),
        // Precision beyond microseconds is lost here, so an equality would miss rows. The datetime
        // of SQL Server has thirds of milliseconds, written in two ways.
        93 if !(0..=6).contains(&scale) || (dialect == Dialect::SqlServer && native == "datetime") => opaque(ColType::Timestamp),
        93 => same(ColType::Timestamp),
        2014 | -101 | -102 | -155 => opaque(ColType::TimestampTz),
        12 | -9 => {
            // Case and trailing spaces may not count, except for Oracle.
            let key = if dialect == Dialect::Oracle { Key::plain() } else { None };
            Mapping { key, ..same(ColType::Text) }
        }
        1 | -15 => Mapping { key: None, ..same(ColType::Text) },
        -4..=-2 | 2004 => opaque(ColType::Binary),
        _ => opaque(ColType::Text),
    }
}

/// Two names that only differ in case can't both be folded.
pub fn unique(columns: &mut [Column]) {
    for i in 1..columns.len() {
        if columns[..i].iter().any(|c| c.name == columns[i].name) {
            if let Some(real) = columns[i].real.take() {
                columns[i].name = real;
            }
        }
    }
}

/// A column by the name that the database gave, or in lowercase if that is how it is written there.
pub fn column(dialect: Dialect, uppercase: bool, name: String, native: String, kind: (i32, i32, i32), nullable: bool) -> Column {
    let map = mapping(dialect, &native, kind.0, kind.1, kind.2);
    match lower(&name, uppercase) {
        Some(folded) => Column { name: folded, real: Some(name), native, nullable, pk: None, map },
        None => Column { name, real: None, native, nullable, pk: None, map },
    }
}

/// One table, unless its name in lowercase is taken by another.
pub fn table(
    tables: &[Table],
    q: Dialect,
    uppercase: bool,
    schema: String,
    name: String,
    is_view: bool,
    columns: Vec<Column>,
) -> Table {
    let relation = match schema.is_empty() {
        true => q.quote(&name),
        false => format!("{}.{}", q.quote(&schema), q.quote(&name)),
    };
    let schema = named(&lower(&schema, uppercase).unwrap_or(schema));
    let folded = lower(&name, uppercase).unwrap_or_else(|| name.clone());
    let taken = tables.iter().any(|t| t.schema == schema && t.name == folded);
    let name = if taken { name } else { folded };
    Table { schema, name, relation: Some(relation), is_view, rows: None, columns }
}
