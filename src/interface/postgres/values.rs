//! Values as PostgreSQL writes them, in text and in binary.

use bytes::{BufMut, BytesMut};
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::*;
use datafusion::common::ScalarValue;
use pgwire::api::results::FieldFormat;
use pgwire::api::Type;
use pgwire::messages::data::DataRow;

use crate::domain::types::ColType;
use crate::domain::values::decimal_param;

const DAY: i64 = 86_400_000_000;
/// From 1970 to 2000, where PostgreSQL starts to count.
const EPOCH_DAYS: i64 = 10_957;

pub fn wire_type(ty: ColType) -> Type {
    match ty {
        ColType::Bool => Type::BOOL,
        ColType::Int16 => Type::INT2,
        ColType::Int32 => Type::INT4,
        ColType::Int64 => Type::INT8,
        ColType::Float32 => Type::FLOAT4,
        ColType::Float64 => Type::FLOAT8,
        ColType::Decimal(..) => Type::NUMERIC,
        ColType::Date => Type::DATE,
        ColType::Time => Type::TIME,
        ColType::Timestamp => Type::TIMESTAMP,
        ColType::TimestampTz => Type::TIMESTAMPTZ,
        ColType::Text => Type::TEXT,
        ColType::Binary => Type::BYTEA,
    }
}

/// The type of a parameter for the engine. The first is for those that the client didn't say.
pub fn engine_type(ty: &Type) -> Result<Option<ColType>, String> {
    Ok(Some(match *ty {
        Type::UNKNOWN => return Ok(None),
        Type::BOOL => ColType::Bool,
        Type::INT2 => ColType::Int16,
        Type::INT4 => ColType::Int32,
        Type::INT8 | Type::OID => ColType::Int64,
        Type::FLOAT4 => ColType::Float32,
        Type::FLOAT8 => ColType::Float64,
        Type::NUMERIC => crate::domain::types::WIDE_DECIMAL,
        Type::DATE => ColType::Date,
        Type::TIME => ColType::Time,
        Type::TIMESTAMP => ColType::Timestamp,
        Type::TIMESTAMPTZ => ColType::TimestampTz,
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UUID | Type::JSON | Type::JSONB => ColType::Text,
        Type::BYTEA => ColType::Binary,
        _ => return Err(format!("a parameter of the type {ty} isn't supported")),
    }))
}

/// How many bytes a type has, and the precision of a decimal, for the description of a column.
pub fn size(ty: ColType) -> (i16, i32) {
    match ty {
        ColType::Bool => (1, -1),
        ColType::Int16 => (2, -1),
        ColType::Int32 | ColType::Float32 | ColType::Date => (4, -1),
        ColType::Int64 | ColType::Float64 | ColType::Time | ColType::Timestamp | ColType::TimestampTz => (8, -1),
        ColType::Decimal(p, s) if ty != crate::domain::types::WIDE_DECIMAL && s >= 0 => (-1, (((p as i32) << 16) | s as i32) + 4),
        ColType::Decimal(..) | ColType::Text | ColType::Binary => (-1, -1),
    }
}

/// The rows, in the types that were promised.
pub fn encode(batch: &RecordBatch, columns: &[(ColType, FieldFormat)]) -> Result<Vec<DataRow>, String> {
    if batch.num_columns() != columns.len() {
        return Err("the result has other columns than the ones described; prepare the statement again".into());
    }
    let options = CastOptions { safe: false, ..Default::default() };
    let mut arrays = vec![];
    for (array, (ty, format)) in batch.columns().iter().zip(columns) {
        let mut own = ColType::from_arrow(array.data_type());
        // Any precision is the same type there.
        if wire_type(own) != wire_type(*ty) {
            own = *ty;
        }
        let array = cast_with_options(array, &own.arrow(), &options).map_err(|e| e.to_string())?;
        arrays.push((array, own, *format == FieldFormat::Binary));
    }
    let mut out = BytesMut::new();
    let mut rows = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        for (array, ty, binary) in &arrays {
            if array.is_null(row) {
                out.put_i32(-1);
                continue;
            }
            let start = out.len();
            out.put_i32(0);
            put(&mut out, array.as_ref(), row, *ty, *binary)?;
            let len = i32::try_from(out.len() - start - 4).map_err(|_| "a value is larger than 2 GB")?;
            out[start..start + 4].copy_from_slice(&len.to_be_bytes());
        }
        rows.push(DataRow::new(out.split(), arrays.len() as i16));
    }
    Ok(rows)
}

fn put(out: &mut BytesMut, array: &dyn Array, row: usize, ty: ColType, binary: bool) -> Result<(), String> {
    macro_rules! number {
        ($t:ty) => {{
            let v = array.as_primitive::<$t>().value(row);
            if binary {
                out.extend_from_slice(&v.to_be_bytes());
            } else {
                out.extend_from_slice(v.to_string().as_bytes());
            }
        }};
    }
    match ty {
        ColType::Bool => {
            let v = array.as_boolean().value(row);
            out.put_u8(if binary {
                v as u8
            } else if v {
                b't'
            } else {
                b'f'
            });
        }
        ColType::Int16 => number!(Int16Type),
        ColType::Int32 => number!(Int32Type),
        ColType::Int64 => number!(Int64Type),
        ColType::Float32 => {
            let v = array.as_primitive::<Float32Type>().value(row);
            match binary {
                true => out.put_f32(v),
                false => out.extend_from_slice(float(v as f64, v.to_string(), format!("{v:e}")).as_bytes()),
            }
        }
        ColType::Float64 => {
            let v = array.as_primitive::<Float64Type>().value(row);
            match binary {
                true => out.put_f64(v),
                false => out.extend_from_slice(float(v, v.to_string(), format!("{v:e}")).as_bytes()),
            }
        }
        ColType::Decimal(p, _) => {
            let text = match p <= 38 {
                true => array.as_primitive::<Decimal128Type>().value_as_string(row),
                false => array.as_primitive::<Decimal256Type>().value_as_string(row),
            };
            match binary {
                true => put_numeric(out, &text),
                false => out.extend_from_slice(text.as_bytes()),
            }
        }
        ColType::Date => {
            let days = array.as_primitive::<Date32Type>().value(row) as i64;
            match binary {
                true => out.put_i32(i32::try_from(days - EPOCH_DAYS).map_err(|_| "a date is too old for PostgreSQL")?),
                false => out.extend_from_slice(moment(days, "", "").as_bytes()),
            }
        }
        ColType::Time => {
            let v = array.as_primitive::<Time64MicrosecondType>().value(row);
            match binary {
                true => out.put_i64(v),
                false => out.extend_from_slice(clock(v).as_bytes()),
            }
        }
        ColType::Timestamp | ColType::TimestampTz => {
            let v = array.as_primitive::<TimestampMicrosecondType>().value(row);
            if binary {
                out.put_i64(v.checked_sub(EPOCH_DAYS * DAY).ok_or("a moment is too old for PostgreSQL")?);
            } else {
                let zone = if ty == ColType::TimestampTz { "+00" } else { "" };
                let time = format!(" {}", clock(v.rem_euclid(DAY)));
                out.extend_from_slice(moment(v.div_euclid(DAY), &time, zone).as_bytes());
            }
        }
        ColType::Text => out.extend_from_slice(array.as_string::<i32>().value(row).as_bytes()),
        ColType::Binary => {
            let v = array.as_binary::<i32>().value(row);
            if binary {
                out.extend_from_slice(v);
            } else {
                out.extend_from_slice(b"\\x");
                v.iter().for_each(|b| out.extend_from_slice(format!("{b:02x}").as_bytes()));
            }
        }
    }
    Ok(())
}

fn float(v: f64, plain: String, scientific: String) -> String {
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    if v == 0.0 || (1e-4..1e15).contains(&v.abs()) {
        return plain;
    }
    let (digits, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let (sign, exponent) = exponent.strip_prefix('-').map_or(('+', exponent), |e| ('-', e));
    format!("{digits}e{sign}{exponent:0>2}")
}

/// `10:20:30.5`
fn clock(micros: i64) -> String {
    let (seconds, micros) = (micros / 1_000_000, micros % 1_000_000);
    let mut text = format!("{:02}:{:02}:{:02}", seconds / 3600, seconds / 60 % 60, seconds % 60);
    if micros > 0 {
        text.push_str(format!(".{micros:06}").trim_end_matches('0'));
    }
    text
}

/// A date with what comes after it. Before the year 1, the era goes at the end.
fn moment(days: i64, time: &str, zone: &str) -> String {
    let (year, month, day) = civil(days);
    let (year, era) = if year > 0 { (year, "") } else { (1 - year, " BC") };
    format!("{year:04}-{month:02}-{day:02}{time}{zone}{era}")
}

/// Year, month and day of a number of days since 1970, in the calendar of today.
fn civil(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let of_era = days.rem_euclid(146_097);
    let year = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year + year / 4 - year / 100);
    let shifted = (5 * of_year + 2) / 153;
    let month = if shifted < 10 { shifted + 3 } else { shifted - 9 };
    (year + era * 400 + (month <= 2) as i64, month, of_year - (153 * shifted + 2) / 5 + 1)
}

fn days(year: i64, month: i64, day: i64) -> i64 {
    let year = year - (month <= 2) as i64;
    let (era, of_era) = (year.div_euclid(400), year.rem_euclid(400));
    let of_year = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
    era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468
}

/// Groups of four digits, how many of them come before the point, the sign and the decimals.
fn put_numeric(out: &mut BytesMut, text: &str) {
    let (sign, text) = text.strip_prefix('-').map_or((0u16, text), |rest| (0x4000, rest));
    let (int, frac) = text.split_once('.').unwrap_or((text, ""));
    let int = int.trim_start_matches('0');
    let padded = format!("{}{int}{frac}{}", "0".repeat((4 - int.len() % 4) % 4), "0".repeat((4 - frac.len() % 4) % 4));
    let mut groups: Vec<i16> = padded.as_bytes().chunks(4).map(|c| c.iter().fold(0, |n, d| n * 10 + (d - b'0') as i16)).collect();
    let mut weight = int.len().div_ceil(4) as i16 - 1;
    while groups.last() == Some(&0) {
        groups.pop();
    }
    let zeros = groups.iter().take_while(|g| **g == 0).count();
    groups.drain(..zeros);
    weight -= zeros as i16;
    if groups.is_empty() {
        weight = 0;
    }
    out.put_i16(groups.len() as i16);
    out.put_i16(weight);
    out.put_u16(if groups.is_empty() { 0 } else { sign });
    out.put_u16(frac.len() as u16);
    groups.into_iter().for_each(|g| out.put_i16(g));
}

fn numeric(bytes: &[u8]) -> Option<String> {
    let word = |i: usize| Some(u16::from_be_bytes(bytes.get(i * 2..i * 2 + 2)?.try_into().ok()?));
    let (count, weight, sign, scale) = (word(0)? as usize, word(1)? as i16 as i64, word(2)?, word(3)? as usize);
    // The other signs are NaN and the infinities.
    if !matches!(sign, 0 | 0x4000) || bytes.len() != 8 + count * 2 || !(-20_000..20_000).contains(&weight) {
        return None;
    }
    let group = |place: i64| match usize::try_from(weight - place) {
        Ok(i) if i < count => word(4 + i).unwrap_or(0),
        _ => 0,
    };
    let int: String = (0..=weight.max(0)).rev().map(|place| format!("{:04}", group(place))).collect();
    let frac: String = (1..=scale.div_ceil(4) as i64).map(|place| format!("{:04}", group(-place))).collect();
    let int = int.trim_start_matches('0');
    let int = if int.is_empty() { "0" } else { int };
    let point = if scale > 0 { "." } else { "" };
    Some(format!("{}{int}{point}{}", if sign == 0 { "" } else { "-" }, &frac[..scale]))
}

/// A parameter as the engine wants it.
pub fn decode(bytes: Option<&[u8]>, ty: &Type, binary: bool) -> Result<ScalarValue, String> {
    let Some(bytes) = bytes else { return Ok(ScalarValue::Null) };
    let kind = engine_type(ty)?.unwrap_or(ColType::Text);
    let wrong = || format!("invalid value for the type {ty}");
    let text = || std::str::from_utf8(bytes).map_err(|_| "text that is not UTF-8".to_string());
    if !binary {
        let text = text()?;
        return parse(text, kind).ok_or_else(|| format!("invalid value for the type {ty}: {text:?}"));
    }
    let int = || -> Option<i64> {
        Some(match bytes.len() {
            2 => i16::from_be_bytes(bytes.try_into().ok()?) as i64,
            4 if *ty == Type::OID => u32::from_be_bytes(bytes.try_into().ok()?) as i64,
            4 => i32::from_be_bytes(bytes.try_into().ok()?) as i64,
            8 => i64::from_be_bytes(bytes.try_into().ok()?),
            _ => return None,
        })
    };
    let finite = |v: i64, least: i64, most: i64| match v == least || v == most {
        true => Err("infinite dates aren't supported".to_string()),
        false => Ok(v),
    };
    Ok(match kind {
        ColType::Bool => ScalarValue::Boolean(Some(*bytes.first().ok_or_else(wrong)? != 0)),
        ColType::Int16 | ColType::Int32 | ColType::Int64 => ScalarValue::Int64(Some(int().ok_or_else(wrong)?)),
        // Through text, so that 0.1 stays 0.1.
        ColType::Float32 => {
            let v = f32::from_be_bytes(bytes.try_into().map_err(|_| wrong())?);
            ScalarValue::Float64(Some(v.to_string().parse().unwrap_or(f64::NAN)))
        }
        ColType::Float64 => ScalarValue::Float64(Some(f64::from_be_bytes(bytes.try_into().map_err(|_| wrong())?))),
        ColType::Decimal(..) => decimal_param(&numeric(bytes).ok_or_else(wrong)?)?,
        ColType::Date => {
            let days = finite(int().ok_or_else(wrong)?, i32::MIN as i64, i32::MAX as i64)? + EPOCH_DAYS;
            ScalarValue::Date32(Some(i32::try_from(days).map_err(|_| wrong())?))
        }
        ColType::Time => ScalarValue::Time64Microsecond(Some(int().ok_or_else(wrong)?)),
        ColType::Timestamp | ColType::TimestampTz => {
            let v = finite(int().ok_or_else(wrong)?, i64::MIN, i64::MAX)?;
            let v = v.checked_add(EPOCH_DAYS * DAY).ok_or_else(wrong)?;
            ScalarValue::TimestampMicrosecond(Some(v), (kind == ColType::TimestampTz).then(|| "UTC".into()))
        }
        ColType::Binary => ScalarValue::Binary(Some(bytes.to_vec())),
        ColType::Text if *ty == Type::UUID => {
            let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
            if hex.len() != 32 {
                return Err(wrong());
            }
            let parts = [&hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]];
            ScalarValue::Utf8(Some(parts.join("-")))
        }
        // The first byte is the version of the format.
        ColType::Text if *ty == Type::JSONB => ScalarValue::Utf8(Some(text()?.trim_start_matches('\u{1}').into())),
        ColType::Text => ScalarValue::Utf8(Some(text()?.into())),
    })
}

fn parse(text: &str, ty: ColType) -> Option<ScalarValue> {
    let trimmed = text.trim();
    Some(match ty {
        ColType::Text => ScalarValue::Utf8(Some(text.into())),
        ColType::Bool => ScalarValue::Boolean(Some(match trimmed.to_ascii_lowercase().as_str() {
            "t" | "true" | "y" | "yes" | "on" | "1" => true,
            "f" | "false" | "n" | "no" | "off" | "0" => false,
            _ => return None,
        })),
        ColType::Int16 | ColType::Int32 | ColType::Int64 => ScalarValue::Int64(Some(trimmed.parse().ok()?)),
        ColType::Float32 | ColType::Float64 => ScalarValue::Float64(Some(trimmed.parse().ok()?)),
        ColType::Decimal(..) => decimal_param(&without_exponent(trimmed)?).ok()?,
        ColType::Binary => ScalarValue::Binary(Some(match trimmed.strip_prefix("\\x") {
            Some(hex) => {
                let digits = hex.as_bytes();
                let all = digits.len().is_multiple_of(2) && digits.iter().all(u8::is_ascii_hexdigit);
                all.then_some(())?;
                digits.chunks(2).map(|p| u8::from_str_radix(std::str::from_utf8(p).ok()?, 16).ok()).collect::<Option<_>>()?
            }
            None => escaped(text)?,
        })),
        ColType::Date => ScalarValue::Date32(Some(i32::try_from(instant(trimmed)?.0).ok()?)),
        ColType::Time => ScalarValue::Time64Microsecond(Some(time(trimmed)?.0)),
        // Without a zone in the type, PostgreSQL ignores the one in the text.
        ColType::Timestamp => {
            let (days, micros, _) = instant(trimmed)?;
            ScalarValue::TimestampMicrosecond(Some(days.checked_mul(DAY)?.checked_add(micros)?), None)
        }
        ColType::TimestampTz => {
            let (days, micros, offset) = instant(trimmed)?;
            let local = days.checked_mul(DAY)?.checked_add(micros)?;
            ScalarValue::TimestampMicrosecond(Some(local.checked_sub(offset)?), Some("UTC".into()))
        }
    })
}

/// The old way to write bytes: `\\` is a bar and `\001` is a byte.
fn escaped(text: &str) -> Option<Vec<u8>> {
    let mut out = vec![];
    let mut rest = text.as_bytes();
    while let [first, tail @ ..] = rest {
        rest = tail;
        if *first != b'\\' {
            out.push(*first);
        } else if let [b'\\', tail @ ..] = rest {
            out.push(b'\\');
            rest = tail;
        } else {
            out.push(u8::from_str_radix(std::str::from_utf8(rest.get(..3)?).ok()?, 8).ok()?);
            rest = &rest[3..];
        }
    }
    Some(out)
}

/// `1.5e3` is `1500`.
fn without_exponent(text: &str) -> Option<String> {
    let text = text.strip_prefix('+').unwrap_or(text);
    let Some((digits, exponent)) = text.split_once(['e', 'E']) else { return Some(text.into()) };
    let exponent: i32 = exponent.parse().ok().filter(|e| (-200..200).contains(e))?;
    let (sign, digits) = digits.strip_prefix('-').map_or(("", digits), |rest| ("-", rest));
    let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
    let all = format!("{int}{frac}");
    if all.is_empty() || !all.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let point = int.len() as i32 + exponent;
    Some(match usize::try_from(point) {
        Ok(point) if point >= all.len() => format!("{sign}{all}{}", "0".repeat(point - all.len())),
        Ok(point) if point > 0 => format!("{sign}{}.{}", &all[..point], &all[point..]),
        _ => format!("{sign}0.{}{all}", "0".repeat(point.unsigned_abs() as usize)),
    })
}

/// Days, microseconds of the day and how far from UTC, in microseconds.
fn instant(text: &str) -> Option<(i64, i64, i64)> {
    let (text, before) = match text.strip_suffix("BC") {
        Some(rest) => (rest.trim_end(), true),
        None => (text, false),
    };
    let (date, rest) = text.split_at(text.find([' ', 'T']).unwrap_or(text.len()));
    let mut parts = date.split('-').map(|p| p.bytes().all(|b| b.is_ascii_digit()).then(|| p.parse::<i64>().ok())?);
    let (year, month, day) = (parts.next()??, parts.next()??, parts.next()??);
    if parts.next().is_some() || !(1..=300_000).contains(&year) {
        return None;
    }
    let year = if before { 1 - year } else { year };
    let days = days(year, month, day);
    // 30 February comes back as another day.
    if civil(days) != (year, month, day) {
        return None;
    }
    let rest = rest.get(1..).unwrap_or_default().trim();
    let (micros, offset) = match rest {
        "" => (0, 0),
        zone if zone.starts_with(['+', '-', 'Z']) => (0, offset(zone)?),
        time_text => time(time_text)?,
    };
    Some((days, micros, offset))
}

/// `10:20:30.5-03:00`
fn time(text: &str) -> Option<(i64, i64)> {
    let (clock, zone) = text.split_at(text.find(['+', '-', 'Z']).unwrap_or(text.len()));
    let mut parts = clock.trim().split(':');
    let (hour, minute, second) = (parts.next()?, parts.next()?, parts.next().unwrap_or("0"));
    let (second, fraction) = second.split_once('.').unwrap_or((second, ""));
    let number = |t: &str, most: i64| {
        let plain = !t.is_empty() && t.len() <= 2 && t.bytes().all(|b| b.is_ascii_digit());
        plain.then(|| t.parse::<i64>().ok())?.filter(|n| *n <= most)
    };
    if parts.next().is_some() || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let seconds = number(hour, 23)? * 3600 + number(minute, 59)? * 60 + number(second, 59)?;
    // What goes beyond a microsecond rounds, as there.
    let digits = format!("{fraction:0<7}");
    let micros = digits[..6].parse::<i64>().ok()? + (digits.as_bytes()[6] >= b'5') as i64;
    let total = seconds * 1_000_000 + micros;
    (total < DAY).then_some((total, offset(zone.trim())?))
}

fn offset(zone: &str) -> Option<i64> {
    if matches!(zone, "" | "Z") {
        return Some(0);
    }
    let sign = if zone.starts_with('-') { -1 } else { 1 };
    let mut digits: String = zone.strip_prefix(['+', '-'])?.chars().filter(|c| *c != ':').collect();
    if !matches!(digits.len(), 1 | 2 | 4 | 6) || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if digits.len() == 1 {
        digits.insert(0, '0');
    }
    let part = |i: usize| digits.get(i..i + 2).map_or(Some(0), |t| t.parse::<i64>().ok());
    Some(sign * (part(0)? * 3600 + part(2)? * 60 + part(4)?) * 1_000_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numerics_go_and_come_back() {
        let long = format!("{}.{}", "9".repeat(56), "1".repeat(20));
        for text in ["0", "0.00", "1", "-1.5", "10000", "10000.0001", "0.0001", "0.00001", "-12345678.9", "100000000", &long] {
            let mut out = BytesMut::new();
            put_numeric(&mut out, text);
            assert_eq!(numeric(&out).as_deref(), Some(text));
        }
        // As PostgreSQL sends 12345.678: groups 1, 2345 and 6780.
        let mut out = BytesMut::new();
        put_numeric(&mut out, "12345.678");
        assert_eq!(out[..], [0, 3, 0, 1, 0, 0, 0, 3, 0, 1, 9, 41, 26, 124]);
        assert_eq!(numeric(&[0, 0, 0, 0, 0xC0, 0, 0, 0]), None, "NaN");
    }

    #[test]
    fn dates_as_text() {
        assert_eq!(moment(0, "", ""), "1970-01-01");
        assert_eq!(moment(-719_162, "", ""), "0001-01-01");
        assert_eq!(moment(-719_163, " 10:00:00", "+00"), "0001-12-31 10:00:00+00 BC");
        for n in (-1_000_000..4_000_000).step_by(997) {
            let (y, m, d) = civil(n);
            assert_eq!(days(y, m, d), n);
            assert_eq!(instant(&moment(n, "", "")), Some((n, 0, 0)));
        }
        assert_eq!(clock(37_230_500_000), "10:20:30.5");
        let three = 3 * 3_600_000_000;
        assert_eq!(instant("2026-01-02 10:20:30.5-03"), Some((20_455, 37_230_500_000, -three)));
        assert_eq!(instant("2026-01-02T10:20:30.5+03:00"), Some((20_455, 37_230_500_000, three)));
        assert_eq!(instant("2026-01-02 -03"), Some((20_455, 0, -three)));
        for bad in ["2026-02-30", "2026-13-01", "2026-01-02 25:00", "infinity", "01/02/2026", "2026-1-2-3", ""] {
            assert_eq!(instant(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_zone_only_matters_to_a_type_that_has_it() {
        let text = "2026-01-02 22:00:00-03";
        let micros = |v: Option<ScalarValue>| match v {
            Some(ScalarValue::TimestampMicrosecond(Some(v), _)) => v,
            other => panic!("{other:?}"),
        };
        let (with, without) = (micros(parse(text, ColType::TimestampTz)), micros(parse(text, ColType::Timestamp)));
        assert_eq!(with - without, 3 * 3_600_000_000);
        assert_eq!(parse(text, ColType::Date), Some(ScalarValue::Date32(Some(20_455))));
    }

    #[test]
    fn floats_and_exponents() {
        let show = |v: f64| float(v, v.to_string(), format!("{v:e}"));
        for (v, text) in [(0.1, "0.1"), (1e300, "1e+300"), (1.5e-7, "1.5e-07"), (f64::NEG_INFINITY, "-Infinity"), (3.0, "3")] {
            assert_eq!(show(v), text);
            assert_eq!(text.parse::<f64>().unwrap(), v);
        }
        for (from, to) in [("1.5e3", "1500"), ("-12.345e1", "-123.45"), ("5e-3", "0.005"), ("7", "7"), ("1.25E0", "1.25")] {
            assert_eq!(without_exponent(from).as_deref(), Some(to));
        }
        assert_eq!(without_exponent("e5"), None);
        assert_eq!(escaped("a\\\\b\\001").unwrap(), b"a\\b\x01");
    }
}
