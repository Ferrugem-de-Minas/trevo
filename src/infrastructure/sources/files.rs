//! CSV and other text files with separators, and the spreadsheets of Excel and
//! LibreOffice. Each file is a table, or each sheet when it is a spreadsheet.
//!
//! `file:/path?option=value`, where the path may be a folder. A request is a JSON
//! that says what to read, only for people to see in EXPLAIN.

use std::io::Read;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use calamine::{Data, Reader as _};
use serde_json::json;

use super::*;
use crate::application::scan::Scan;
use crate::domain::calendar::{days, parse_timestamp};
use crate::domain::json;
use crate::domain::values::Value;

/// How much of a file decides the types of its columns. Whatever comes after
/// and doesn't fit is an error, never another value.
const SAMPLE_BYTES: u64 = 64 * 1024 * 1024;
const DAY: i64 = 86_400_000_000;

#[derive(Debug, Clone)]
struct Options {
    header: bool,
    delimiter: Option<u8>,
    encoding: Option<&'static encoding_rs::Encoding>,
    comma: bool,
    /// Everything is text.
    plain: bool,
}

#[derive(Debug)]
pub struct Files {
    path: PathBuf,
    options: Options,
}

impl Files {
    pub fn new(url: &str) -> Result<Self, String> {
        let rest = url.strip_prefix("file:").unwrap_or(url);
        // file:///path is the same as file:/path.
        let rest = if rest.starts_with("///") { &rest[2..] } else { rest };
        let (path, query) = rest.split_once('?').unwrap_or((rest, ""));
        let path = percent_encoding::percent_decode_str(path).decode_utf8_lossy().into_owned();
        if path.is_empty() {
            return Err("the URL needs the path of a file or of a folder: file:/path/to/data.csv".into());
        }
        let mut options = Options { header: true, delimiter: None, encoding: None, comma: false, plain: false };
        for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
            let bad = || format!("the option {name} of the URL can't be {value:?}");
            match name.as_ref() {
                "header" => options.header = value.parse().map_err(|_| bad())?,
                "delimiter" => {
                    options.delimiter = Some(match value.as_ref() {
                        "tab" | "\t" => b'\t',
                        one if one.len() == 1 => one.as_bytes()[0],
                        _ => return Err(bad()),
                    })
                }
                "encoding" => options.encoding = Some(encoding_rs::Encoding::for_label(value.as_bytes()).ok_or_else(bad)?),
                "decimal" => {
                    options.comma = match value.as_ref() {
                        "," | "comma" => true,
                        "." | "point" => false,
                        _ => return Err(bad()),
                    }
                }
                "types" => {
                    options.plain = match value.as_ref() {
                        "text" => true,
                        "auto" => false,
                        _ => return Err(bad()),
                    }
                }
                _ => {
                    return Err(format!(
                        "unknown option {name} in the URL; there are header, delimiter, encoding, decimal and types"
                    ))
                }
            }
        }
        Ok(Self { path: path.into(), options })
    }

    fn list(&self) -> Result<Vec<PathBuf>, String> {
        let wrong = |e: std::io::Error| format!("can't read {}: {e}", self.path.display());
        if !std::fs::metadata(&self.path).map_err(wrong)?.is_dir() {
            // Whatever its name says: the user chose it.
            return Ok(vec![self.path.clone()]);
        }
        let mut found = vec![];
        for entry in std::fs::read_dir(&self.path).map_err(wrong)? {
            let path = entry.map_err(wrong)?.path();
            // ~$name.xlsx is what Excel leaves while the file is open.
            let hidden = path.file_name().is_some_and(|n| n.to_string_lossy().starts_with(['.', '~']));
            if path.is_file() && !hidden && kind(&path).is_some() {
                found.push(path);
            }
        }
        found.sort();
        Ok(found)
    }

    fn read_tables(&self) -> Result<Vec<Table>, String> {
        let single = !self.path.is_dir();
        let mut tables: Vec<Table> = vec![];
        for path in self.list()? {
            let stem = path.file_stem().unwrap_or_default().to_string_lossy().into_owned();
            let at = |e: String| format!("{}: {e}", path.display());
            let mut add = |name: String, sheet: Option<&str>, columns: Vec<Column>, rows: Option<u64>| {
                if columns.is_empty() {
                    return;
                }
                let mut name = name;
                while tables.iter().any(|t| t.name == name) {
                    name.push('_');
                }
                let relation = json!({ "file": path.to_string_lossy(), "sheet": sheet }).to_string();
                tables.push(Table { schema: "main".into(), name, relation: Some(relation), is_view: false, rows, columns });
            };
            if kind(&path) == Some(Kind::Sheets) {
                let mut book = calamine::open_workbook_auto(&path).map_err(|e| at(e.to_string()))?;
                for sheet in book.sheet_names().to_vec() {
                    let cells = book.worksheet_range(&sheet).map_err(|e| at(e.to_string()))?;
                    let (columns, rows) = self.sheet_columns(&cells);
                    let name = if single { sheet.clone() } else { format!("{stem}_{sheet}") };
                    add(name, Some(&sheet), columns, Some(rows));
                }
            } else {
                let (columns, rows) = self.text_columns(&path).map_err(at)?;
                add(stem, None, columns, rows);
            }
        }
        Ok(tables)
    }

    fn sheet_columns(&self, cells: &calamine::Range<Data>) -> (Vec<Column>, u64) {
        let mut rows = cells.rows();
        let width = cells.width();
        let names: Vec<String> = match self.options.header {
            true => rows.next().map(|r| r.iter().map(shown).collect()).unwrap_or_default(),
            false => vec![],
        };
        let mut types = Types::new(width, self.options.plain);
        let mut count = 0;
        for row in rows.filter(|r| r.iter().any(|c| *c != Data::Empty)) {
            count += 1;
            row.iter().enumerate().for_each(|(i, cell)| types.see(i, sheet_type(cell)));
        }
        (types.columns(&names), count)
    }

    fn text_columns(&self, path: &Path) -> Result<(Vec<Column>, Option<u64>), String> {
        let mut reader = self.open(path, Some(SAMPLE_BYTES))?;
        let whole = std::fs::metadata(path).map_err(|e| e.to_string())?.len() <= SAMPLE_BYTES;
        let names: Vec<String> = match self.options.header {
            true => reader.headers().map_err(|e| self.explain(e))?.iter().map(String::from).collect(),
            false => vec![],
        };
        let mut types = Types::new(names.len(), self.options.plain);
        let mut count = 0;
        for row in reader.records() {
            let row = match row {
                Ok(row) => row,
                // Cut in the middle of a line.
                Err(_) if !whole => break,
                Err(e) => return Err(self.explain(e)),
            };
            count += 1;
            for (i, text) in row.iter().enumerate().filter(|(_, t)| !t.is_empty()) {
                types.see(i, Some(self.text_type(text)));
            }
        }
        Ok((types.columns(&names), whole.then_some(count)))
    }

    fn explain(&self, e: csv::Error) -> String {
        match e.kind() {
            csv::ErrorKind::Utf8 { .. } => "the text is not UTF-8; add encoding=latin1, or the one it has, to the URL".into(),
            _ => e.to_string(),
        }
    }

    fn open(&self, path: &Path, most: Option<u64>) -> Result<csv::Reader<Box<dyn Read>>, String> {
        let wrong = |e: std::io::Error| format!("can't read it: {e}");
        let mut start = vec![];
        std::fs::File::open(path).map_err(wrong)?.take(64 * 1024).read_to_end(&mut start).map_err(wrong)?;
        let utf16 = start.starts_with(&[0xff, 0xfe]) || start.starts_with(&[0xfe, 0xff]);
        let delimiter = self.options.delimiter.unwrap_or_else(|| {
            let plain: Vec<u8> = start.iter().copied().filter(|b| *b != 0).collect();
            separator(&plain, path)
        });
        let file = std::fs::File::open(path).map_err(wrong)?;
        let file: Box<dyn Read> = match most {
            Some(most) => Box::new(file.take(most)),
            None => Box::new(file),
        };
        let encoding = self.options.encoding.filter(|e| *e != encoding_rs::UTF_8);
        let text: Box<dyn Read> = match encoding {
            None if !utf16 => Box::new(file),
            other => Box::new(Decoded::new(file, other.unwrap_or(encoding_rs::UTF_16LE))),
        };
        // It knows how to skip the mark that some programs leave at the start of UTF-8.
        Ok(csv::ReaderBuilder::new().has_headers(self.options.header).delimiter(delimiter).from_reader(text))
    }

    fn text_type(&self, text: &str) -> Seen {
        let digits = text.strip_prefix('-').unwrap_or(text);
        let numeric = |t: &str| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit());
        // 007 is a code, not a number.
        let whole = |t: &str| numeric(t) && (t == "0" || !t.starts_with('0'));
        if whole(digits) {
            return match text.parse::<i64>() {
                Ok(_) => Seen::Number(digits.len(), 0),
                Err(_) if digits.len() <= 56 => Seen::Number(digits.len(), 0),
                Err(_) => Seen::Type(ColType::Text),
            };
        }
        let point = if self.options.comma { ',' } else { '.' };
        if let Some((int, frac)) = digits.split_once(point) {
            if whole(int) && numeric(frac) && int.len() + frac.len() <= 76 {
                return Seen::Number(int.len(), frac.len());
            }
        }
        if digits.contains(['e', 'E']) && !self.options.comma {
            let (base, exponent) = digits.split_once(['e', 'E']).unwrap_or_default();
            let sign = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            if numeric(&base.replacen('.', "", 1)) && !base.starts_with('.') && numeric(sign) {
                return Seen::Type(ColType::Float64);
            }
        }
        match text {
            "true" | "false" | "TRUE" | "FALSE" | "True" | "False" => return Seen::Type(ColType::Bool),
            _ => {}
        }
        let shape = |t: &str| t.len() >= 10 && t.as_bytes()[4] == b'-' && t.as_bytes()[7] == b'-';
        match (shape(text), text.len(), parse_timestamp(text)) {
            (true, 10, Some(_)) => Seen::Type(ColType::Date),
            // The offset or the Z says which moment it is.
            (true, _, _) if text.ends_with('Z') || text[10..].contains(['+', '-']) => {
                Seen::Type(json::moment(text).map_or(ColType::Text, |_| ColType::TimestampTz))
            }
            (true, _, Some(_)) if precise(text) => Seen::Type(ColType::Timestamp),
            _ => Seen::Type(ColType::Text),
        }
    }

    fn text_value(&self, text: &str, ty: ColType) -> Result<Value, String> {
        if text.is_empty() {
            return Ok(Value::Null);
        }
        if ty == ColType::Text {
            return Ok(Value::Text(text.into()));
        }
        let bad =
            || format!("the value {text:?} doesn't fit the type that the start of the file showed; add types=text to the URL");
        let fits = match (self.text_type(text), ty) {
            (Seen::Number(..), ColType::Float64) => true,
            (Seen::Number(_, 0), ColType::Int64) => text.parse::<i64>().is_ok(),
            (Seen::Number(int, frac), ColType::Decimal(p, s)) => frac <= s as usize && int <= p as usize - s as usize,
            (Seen::Type(ColType::Date), ColType::Timestamp) => true,
            (Seen::Type(found), ty) => found == ty,
            _ => false,
        };
        if !fits {
            return Err(bad());
        }
        let point = || if self.options.comma { text.replace(',', ".") } else { text.to_string() };
        Ok(match ty {
            ColType::Int64 => Value::Int(text.parse().map_err(|_| bad())?),
            ColType::Float64 => Value::Float(point().parse().map_err(|_| bad())?),
            ColType::Decimal(..) => Value::Text(point()),
            ColType::Bool => Value::Int(text.eq_ignore_ascii_case("true") as i64),
            ColType::Date => Value::Int(parse_timestamp(text).ok_or_else(bad)?.div_euclid(DAY)),
            ColType::Timestamp => Value::Int(parse_timestamp(text).ok_or_else(bad)?),
            _ => Value::Int(json::moment(text).ok_or_else(bad)?),
        })
    }

    fn send(&self, request: &str, columns: &[Column], out: &Batches) -> Result<(), String> {
        let request: serde_json::Value = serde_json::from_str(request).map_err(|e| e.to_string())?;
        let path = PathBuf::from(request["file"].as_str().ok_or("the request has no file")?);
        let limit = request["limit"].as_u64().unwrap_or(u64::MAX) as usize;
        let counting = columns.len() == 1 && columns[0].map.select == "1";
        let places = columns.iter().map(|c| c.native.parse::<usize>().map_err(|_| "a column without a place".to_string()));
        let places = if counting { vec![] } else { places.collect::<Result<Vec<_>, _>>()? };
        let mut batch = BatchBuilder::new(columns);
        // Whether to go on.
        let mut give = |row: Vec<Value>| -> Result<bool, String> {
            batch.push(&if counting { vec![Value::Int(1)] } else { row })?;
            Ok(batch.rows < BATCH_ROWS || out.blocking_send(Ok(batch.finish()?)).is_ok())
        };
        let at = |i: usize, e: String| format!("{}, line {i}: {e}", path.display());
        if let Some(sheet) = request["sheet"].as_str() {
            let mut book = calamine::open_workbook_auto(&path).map_err(|e| e.to_string())?;
            let cells = book.worksheet_range(sheet).map_err(|e| e.to_string())?;
            let first = cells.start().map_or(0, |(row, _)| row as usize) + 1;
            let rows = cells.rows().enumerate().skip(self.options.header as usize);
            for (i, row) in rows.filter(|(_, r)| r.iter().any(|c| *c != Data::Empty)).take(limit) {
                let values = places.iter().zip(columns).map(|(p, c)| sheet_value(row.get(*p).unwrap_or(&Data::Empty), c.ty()));
                if !give(values.collect::<Result<_, _>>().map_err(|e| at(first + i, e))?)? {
                    return Ok(());
                }
            }
        } else {
            let mut reader = self.open(&path, None)?;
            let mut row = csv::StringRecord::new();
            for _ in 0..limit {
                if !reader.read_record(&mut row).map_err(|e| self.explain(e))? {
                    break;
                }
                let line = row.position().map_or(0, |p| p.line() as usize);
                let values = places.iter().zip(columns).map(|(p, c)| match row.get(*p) {
                    Some(text) => self.text_value(text, c.ty()),
                    None => Err("the file changed: it has fewer columns than when it was opened".into()),
                });
                if !give(values.collect::<Result<_, _>>().map_err(|e| at(line, e))?)? {
                    return Ok(());
                }
            }
        }
        if batch.rows > 0 {
            let _ = out.blocking_send(Ok(batch.finish()?));
        }
        Ok(())
    }
}

#[derive(PartialEq)]
enum Kind {
    Text,
    Sheets,
}

fn kind(path: &Path) -> Option<Kind> {
    match path.extension()?.to_string_lossy().to_lowercase().as_str() {
        "csv" | "tsv" | "tab" | "txt" | "psv" => Some(Kind::Text),
        "xlsx" | "xlsm" | "xlsb" | "xls" | "ods" => Some(Kind::Sheets),
        _ => None,
    }
}

/// The one that shows up most in the first line, outside quotes.
fn separator(start: &[u8], path: &Path) -> u8 {
    if path.extension().is_some_and(|e| e.eq_ignore_ascii_case("tsv") || e.eq_ignore_ascii_case("tab")) {
        return b'\t';
    }
    let mut quoted = false;
    let mut found = [(b',', 0), (b';', 0), (b'\t', 0), (b'|', 0)];
    for b in start {
        match b {
            b'"' => quoted = !quoted,
            b'\n' if !quoted => break,
            b if !quoted => found.iter_mut().filter(|(d, _)| d == b).for_each(|(_, n)| *n += 1),
            _ => {}
        }
    }
    let most = found.iter().map(|(_, n)| *n).max().unwrap_or(0);
    found.iter().find(|(_, n)| *n == most).map_or(b',', |(d, _)| *d)
}

/// Nothing beyond the microsecond, which would be lost.
fn precise(text: &str) -> bool {
    text.split_once('.').is_none_or(|(_, fraction)| fraction.len() <= 6)
}

/// What one value says about its column.
enum Seen {
    /// Digits before and after the point.
    Number(usize, usize),
    Type(ColType),
}

/// The type of each column, from every value seen.
struct Types {
    plain: bool,
    sample: Vec<(Option<ColType>, usize, usize)>,
}

impl Types {
    fn new(width: usize, plain: bool) -> Self {
        Self { plain, sample: vec![(None, 0, 0); width] }
    }

    fn see(&mut self, i: usize, seen: impl Into<Option<Seen>>) {
        if i >= self.sample.len() {
            self.sample.resize(i + 1, (None, 0, 0));
        }
        let Some(seen) = seen.into() else { return };
        let (known, int, frac) = &mut self.sample[i];
        // Decimal(1, 0) stands for any exact number until the end.
        const EXACT: ColType = ColType::Decimal(1, 0);
        let ty = match seen {
            Seen::Number(i, f) => {
                (*int, *frac) = ((*int).max(i), (*frac).max(f));
                EXACT
            }
            Seen::Type(ty) => ty,
        };
        *known = Some(match (*known, ty) {
            (None, ty) => ty,
            (Some(a), b) if a == b => a,
            (Some(ColType::Float64), EXACT) | (Some(EXACT), ColType::Float64) => ColType::Float64,
            (Some(ColType::Date), ColType::Timestamp) | (Some(ColType::Timestamp), ColType::Date) => ColType::Timestamp,
            _ => ColType::Text,
        });
    }

    fn columns(self, names: &[String]) -> Vec<Column> {
        let mut columns: Vec<Column> = vec![];
        for (i, (ty, int, frac)) in self.sample.iter().enumerate() {
            let ty = match ty {
                _ if self.plain => ColType::Text,
                Some(ColType::Decimal(..)) if *frac == 0 && *int <= 18 => ColType::Int64,
                // Room for the numbers that come later to be larger.
                Some(ColType::Decimal(..)) if int + frac <= 76 => {
                    ColType::Decimal(if int + frac <= 38 { 38 } else { 76 }, *frac as i8)
                }
                Some(ColType::Decimal(..)) | None => ColType::Text,
                Some(ty) => *ty,
            };
            let mut name = names.get(i).map(|n| n.trim().to_string()).filter(|n| !n.is_empty());
            let name = name.get_or_insert_with(|| format!("c{}", i + 1));
            while columns.iter().any(|c| c.name == *name) {
                name.push('_');
            }
            columns.push(json::column(name.clone(), name.clone(), ty, &i.to_string()));
        }
        columns
    }
}

/// How a cell looks as text.
fn shown(cell: &Data) -> String {
    match cell {
        Data::Empty => String::new(),
        Data::DateTime(d) if d.is_datetime() => {
            let micros = moment_of(d.as_f64());
            let text = crate::domain::calendar::timestamp_text(micros).unwrap_or_else(|| d.to_string());
            text.strip_suffix(" 00:00:00").map(String::from).unwrap_or(text)
        }
        other => other.to_string(),
    }
}

/// Excel counts days since the end of 1899, and believes that 1900 was a leap year.
fn moment_of(serial: f64) -> i64 {
    let serial = if serial < 60.0 { serial + 1.0 } else { serial };
    // The fraction of the day is not exact: the last digit it can hold is about the millisecond.
    let millis = (serial * 86_400_000.0).round() as i64;
    days(1899, 12, 30) * DAY + millis * 1000
}

fn sheet_type(cell: &Data) -> Option<Seen> {
    Some(Seen::Type(match cell {
        // An error such as #N/A has no value.
        Data::Empty | Data::Error(_) => return None,
        Data::Int(_) => return Some(Seen::Number(1, 0)),
        Data::Float(f) if f.fract() == 0.0 && f.abs() < 9e15 => return Some(Seen::Number(1, 0)),
        Data::Float(_) => ColType::Float64,
        Data::Bool(_) => ColType::Bool,
        Data::DateTime(d) if d.is_datetime() && d.as_f64().fract() == 0.0 && d.as_f64() >= 1.0 => ColType::Date,
        Data::DateTime(d) if d.is_datetime() && d.as_f64() >= 1.0 => ColType::Timestamp,
        Data::DateTimeIso(t) if parse_timestamp(t).is_some() => {
            if t.len() == 10 {
                ColType::Date
            } else {
                ColType::Timestamp
            }
        }
        _ => ColType::Text,
    }))
}

fn sheet_value(cell: &Data, ty: ColType) -> Result<Value, String> {
    let bad = || format!("the cell with {} changed its type since the file was opened", shown(cell));
    Ok(match (cell, ty) {
        (Data::Empty | Data::Error(_), _) => Value::Null,
        (_, ColType::Text) => Value::Text(shown(cell)),
        (Data::Int(v), ColType::Int64) => Value::Int(*v),
        (Data::Int(v), ColType::Float64) => Value::Float(*v as f64),
        (Data::Float(v), ColType::Int64) if v.fract() == 0.0 => Value::Int(*v as i64),
        (Data::Float(v), ColType::Float64) => Value::Float(*v),
        (Data::Bool(v), ColType::Bool) => Value::Int(*v as i64),
        (Data::DateTime(d), ColType::Date) if d.as_f64().fract() == 0.0 => Value::Int(moment_of(d.as_f64()).div_euclid(DAY)),
        (Data::DateTime(d), ColType::Timestamp) => Value::Int(moment_of(d.as_f64())),
        (Data::DateTimeIso(t), ColType::Date) => Value::Int(parse_timestamp(t).ok_or_else(bad)?.div_euclid(DAY)),
        (Data::DateTimeIso(t), ColType::Timestamp) => Value::Int(parse_timestamp(t).ok_or_else(bad)?),
        _ => return Err(bad()),
    })
}

/// Turns another encoding into UTF-8 on the way.
struct Decoded<R> {
    inner: R,
    decoder: encoding_rs::Decoder,
    ready: Vec<u8>,
    given: usize,
    ended: bool,
}

impl<R: Read> Decoded<R> {
    fn new(inner: R, encoding: &'static encoding_rs::Encoding) -> Self {
        Self { inner, decoder: encoding.new_decoder(), ready: vec![], given: 0, ended: false }
    }
}

impl<R: Read> Read for Decoded<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        while self.given == self.ready.len() && !self.ended {
            let mut raw = [0; 16 * 1024];
            let n = self.inner.read(&mut raw)?;
            self.ended = n == 0;
            let mut text = String::with_capacity(self.decoder.max_utf8_buffer_length(n).unwrap_or(64 * 1024));
            let (_, _, wrong) = self.decoder.decode_to_string(&raw[..n], &mut text, self.ended);
            if wrong {
                return Err(std::io::Error::other("the text doesn't have the encoding that the URL says"));
            }
            (self.ready, self.given) = (text.into_bytes(), 0);
        }
        let n = out.len().min(self.ready.len() - self.given);
        out[..n].copy_from_slice(&self.ready[self.given..self.given + n]);
        self.given += n;
        Ok(n)
    }
}

async fn apart<T: Send + 'static>(work: impl FnOnce() -> Result<T, String> + Send + 'static) -> Result<T, String> {
    tokio::task::spawn_blocking(work).await.map_err(|e| format!("reading stopped: {e}"))?
}

#[async_trait]
impl Source for Files {
    fn dialect(&self) -> Dialect {
        Dialect::Documents
    }

    fn product(&self) -> String {
        "files".into()
    }

    fn default_schema(&self) -> String {
        "main".into()
    }

    async fn tables(&self) -> Result<Vec<Table>, String> {
        let files = Files { path: self.path.clone(), options: self.options.clone() };
        apart(move || files.read_tables()).await
    }

    async fn describe(&self, _: &str) -> Result<Vec<Column>, String> {
        Err("a file has no language of its own: query it as a table".into())
    }

    fn request(&self, scan: &Scan) -> String {
        let mut request: serde_json::Value = serde_json::from_str(scan.from).unwrap_or_default();
        request["columns"] = scan.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>().into();
        // The filters stay with Trevo, since reading the file is the expensive part.
        if let Some(limit) = scan.limit {
            request["limit"] = limit.into();
        }
        request.to_string()
    }

    async fn stream(&self, request: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        let files = Files { path: self.path.clone(), options: self.options.clone() };
        let (request, columns) = (request.to_string(), columns.to_vec());
        apart(move || files.send(&request, &columns, &out)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_of_excel() {
        for (serial, day) in [(1.0, "1900-01-01"), (59.0, "1900-02-28"), (61.0, "1900-03-01"), (46081.0, "2026-02-28")] {
            assert_eq!(crate::domain::calendar::date_text(moment_of(serial).div_euclid(DAY)).unwrap(), day);
        }
    }
}
