//! Splunk, over its REST API. Each index is a table, whose columns are the
//! fields seen in the latest events. Everything is text, except _time.
//!
//! A request is a search in SPL, which is also what `remote()` takes.

use async_trait::async_trait;
use datafusion::common::ScalarValue;
use futures::StreamExt;
use serde_json::Value as Json;

use super::*;
use crate::application::scan::Scan;
use crate::domain::condition::{Condition, Op};
use crate::domain::json;

const SAMPLE: usize = 200;

/// Splunk writes _time for people, in the time zone of the user and with its short name, which says
/// little: there are several CST. Any other field comes as it is, so this one has the seconds.
const MOMENT: &str = "trevo_time";

/// `1772284455.123456` in microseconds.
fn moment(text: &str) -> Option<i64> {
    let (seconds, fraction) = text.split_once('.').unwrap_or((text, ""));
    let digits = |t: &str| t.bytes().all(|b| b.is_ascii_digit());
    if !digits(fraction) || seconds.is_empty() || !digits(seconds.trim_start_matches('-')) {
        return None;
    }
    let micros: i64 = format!("{fraction:0<6}")[..6].parse().ok()?;
    let whole = seconds.parse::<i64>().ok()?.checked_mul(1_000_000)?;
    Some(if seconds.starts_with('-') { whole - micros } else { whole + micros })
}

/// splunk://user:password@host:8089, or splunk://:token@host:8089. Options:
/// earliest and latest (as in -7d), and verify=false for a certificate of its own.
pub struct Splunk(Site);

impl std::fmt::Debug for Splunk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Splunk({})", self.0.base)
    }
}

impl Splunk {
    pub fn new(url: &str) -> Result<Self, String> {
        Site::new(url, "splunk", 8089).map(Self)
    }

    /// Runs a search and hands over each result as it arrives. `false` stops it.
    async fn search<F>(&self, spl: &str, mut each: impl FnMut(Json) -> F) -> Result<(), String>
    where
        F: std::future::Future<Output = Result<bool, String>>,
    {
        let url = self.0.base.join("services/search/v2/jobs/export").expect("valid path");
        let option = |name: &str, default: &str| self.0.options.get(name).cloned().unwrap_or(default.into());
        let form = [
            ("search", spl.to_string()),
            ("output_mode", "json".into()),
            ("preview", "false".into()),
            ("adhoc_search_level", "verbose".into()),
            ("earliest_time", option("earliest", "0")),
            ("latest_time", option("latest", "now")),
        ];
        let body = url::form_urlencoded::Serializer::new(String::new()).extend_pairs(form).finish();
        let request = self.0.http.post(url).header("Content-Type", "application/x-www-form-urlencoded").body(body);
        let mut answer = self.0.send(request).await?.bytes_stream();
        let mut rest: Vec<u8> = vec![];
        // One JSON per line, cut anywhere.
        loop {
            let chunk = answer.next().await.transpose().map_err(network)?;
            let ended = chunk.is_none();
            rest.extend(chunk.unwrap_or_default());
            if ended {
                rest.push(b'\n');
            }
            let Some(end) = rest.iter().rposition(|b| *b == b'\n') else { continue };
            let lines: Vec<u8> = rest.drain(..=end).collect();
            for line in lines.split(|b| *b == b'\n').filter(|l| !l.trim_ascii().is_empty()) {
                let mut line: Json = serde_json::from_slice(line).map_err(|_| "unexpected answer from Splunk")?;
                for m in line["messages"].as_array().into_iter().flatten() {
                    if matches!(m["type"].as_str(), Some("FATAL" | "ERROR")) {
                        return Err(m["text"].as_str().unwrap_or("the search failed").to_string());
                    }
                }
                let preview = line["preview"].as_bool() == Some(true);
                let result = line["result"].take();
                if !preview && result.is_object() && !each(result).await? {
                    return Ok(());
                }
            }
            if ended {
                return Ok(());
            }
        }
    }

    async fn columns(&self, spl: &str) -> Result<Vec<Column>, String> {
        let mut sample = json::Sample::default();
        sample.see("_time", Some(ColType::TimestampTz));
        // Without asking for them, only the fields that every event has would come.
        self.search(&format!("{spl} | head {SAMPLE} | fields *"), |event| {
            for name in event.as_object().into_iter().flat_map(|e| e.keys()) {
                // The others that start with _ are how Splunk keeps the event.
                if !name.starts_with('_') || name == "_raw" {
                    sample.see(name, Some(ColType::Text));
                }
            }
            async { Ok(true) }
        })
        .await?;
        let columns = sample.columns().into_iter().map(|c| {
            // The names with dots are not paths here.
            let real = c.real.unwrap_or(c.name);
            let native = if real == "_time" { "time" } else { "string" };
            let map = c.map;
            Column { map, ..json::column(real.clone(), real, ColType::Text, native) }
        });
        Ok(columns.collect())
    }
}

/// Inside double quotes. A * is any text for Splunk, which only lets more through.
fn quoted(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

/// A field name that needs no care in the search command.
fn simple(c: &Column) -> bool {
    c.name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Splunk ignores case, so it lets more through than Trevo, never less.
fn filter(condition: &Condition, columns: &[Column], top: bool) -> Option<String> {
    let equal = |c: &Column, v: &ScalarValue| {
        let text = v.try_as_str().flatten()?;
        // The search command splits the words of raw events around these.
        let plain = !text.is_empty() && !text.contains(['\n', '\r', '\t', '\\']);
        (plain && simple(c) && c.ty() == ColType::Text).then(|| format!("{}={}", c.name, quoted(text)))
    };
    Some(match condition {
        Condition::And(all) => {
            let all: Vec<_> = all.iter().filter_map(|c| filter(c, columns, top)).collect();
            (!all.is_empty()).then(|| all.join(" "))?
        }
        Condition::Or(any) => {
            let any = any.iter().map(|c| filter(c, columns, false)).collect::<Option<Vec<_>>>()?;
            format!("({})", any.iter().map(|a| format!("({a})")).collect::<Vec<_>>().join(" OR "))
        }
        Condition::In(i, values) => {
            let c = &columns[*i];
            let any = values.iter().map(|v| equal(c, v)).collect::<Option<Vec<_>>>()?;
            format!("({})", any.join(" OR "))
        }
        // The interval of the search, which is what makes Splunk fast. Whole
        // seconds around the moment, because `latest` leaves its own out.
        Condition::Compare(i, op, ScalarValue::TimestampMicrosecond(Some(us), _)) if top && columns[*i].name == "_time" => {
            let second = us.div_euclid(1_000_000);
            match op {
                Op::Gt | Op::GtEq => format!("earliest={second}"),
                Op::Lt | Op::LtEq => format!("latest={}", second + 1),
                Op::Eq => format!("earliest={second} latest={}", second + 1),
            }
        }
        Condition::Compare(i, Op::Eq, v) => equal(&columns[*i], v)?,
        // Fields that only exist after the search command would be lost here.
        _ => return None,
    })
}

#[async_trait]
impl Source for Splunk {
    fn dialect(&self) -> Dialect {
        Dialect::Documents
    }

    fn product(&self) -> String {
        "Splunk".into()
    }

    fn default_schema(&self) -> String {
        "indexes".into()
    }

    async fn tables(&self) -> Result<Vec<Table>, String> {
        let url = self.0.base.join("services/data/indexes").expect("valid path");
        let request = self.0.http.get(url).query(&[("output_mode", "json"), ("count", "0")]);
        let answer = self.0.send(request).await?.text().await.map_err(network)?;
        let answer: Json = serde_json::from_str(&answer).map_err(|_| "unexpected answer from Splunk")?;
        let indexes = answer["entry"].as_array().into_iter().flatten().filter_map(|e| {
            let name = e["name"].as_str()?;
            let count = &e["content"]["totalEventCount"];
            let rows = count.as_u64().or_else(|| count.as_str()?.parse().ok());
            // The count arrives late, so an index that says 0 may already have events.
            (!name.starts_with('_')).then(|| (name.to_string(), rows.filter(|n| *n > 0)))
        });
        // A few at a time: a user of Splunk has a limit of simultaneous searches.
        let reading = indexes.map(|(name, rows)| async move {
            let relation = format!("search index={}", quoted(&name));
            let columns = self.columns(&relation).await?;
            let schema = self.default_schema();
            Ok::<_, String>(Table { schema, name, relation: Some(relation), is_view: false, rows, columns })
        });
        let tables: Vec<_> = futures::stream::iter(reading.collect::<Vec<_>>()).buffered(3).collect().await;
        // Every event has more than its time, so the ones without anything else are empty.
        tables.into_iter().filter(|t| t.as_ref().map_or(true, |t| t.columns.len() > 1)).collect()
    }

    async fn describe(&self, query: &str) -> Result<Vec<Column>, String> {
        self.columns(&self.subquery(query)).await
    }

    fn subquery(&self, query: &str) -> String {
        let query = query.trim();
        match query.starts_with('|') || query.starts_with("search ") {
            true => query.into(),
            false => format!("search {query}"),
        }
    }

    fn request(&self, scan: &Scan) -> String {
        let mut spl = scan.from.to_string();
        // After a pipe, words would mean something else.
        if !spl.contains('|') {
            let filters = scan.conditions();
            let sent: Vec<_> = filters.iter().filter_map(|c| filter(c, scan.columns, true)).collect();
            // Only one interval is allowed.
            let mut seen = std::collections::BTreeSet::new();
            for word in sent {
                let interval = word.starts_with("earliest=") || word.starts_with("latest=");
                let kinds: Vec<_> = ["earliest=", "latest="].into_iter().filter(|k| word.contains(k)).collect();
                if !interval || kinds.iter().all(|k| !seen.contains(k)) {
                    seen.extend(kinds);
                    spl.push_str(&format!(" {word}"));
                }
            }
        }
        if let Some(limit) = scan.limit {
            spl.push_str(&format!(" | head {limit}"));
        }
        let name = |c: &Column| quoted(if c.name == "_time" { MOMENT } else { &c.name });
        let names: Vec<_> = scan.columns.iter().map(name).collect();
        if scan.columns.iter().any(|c| c.name == "_time") {
            spl.push_str(&format!(" | eval {MOMENT}=coalesce(strftime(_time, \"%s.%6N\"), _time)"));
        }
        // `table` gives only these, and `fields` would bring _raw along.
        spl.push_str(&format!(" | table {}", if names.is_empty() { "_time".into() } else { names.join(", ") }));
        spl
    }

    async fn stream(&self, request: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        let counting = columns.len() == 1 && columns[0].map.select == "1";
        let mut batch = BatchBuilder::new(columns);
        self.search(request, |event| {
            let ready = (|| {
                let row = columns.iter().map(|c| match counting {
                    true => Ok(crate::domain::values::Value::Int(1)),
                    false if c.name == "_time" => match event[MOMENT].as_str().and_then(moment) {
                        Some(micros) => Ok(crate::domain::values::Value::Int(micros)),
                        None => {
                            json::cell(event.get(MOMENT).or(event.get("_time")), c.ty()).map_err(|e| format!("column _time: {e}"))
                        }
                    },
                    false => json::cell(event.get(&c.name), c.ty()).map_err(|e| format!("column {}: {e}", c.name)),
                });
                batch.push(&row.collect::<Result<Vec<_>, _>>()?)?;
                if batch.rows == BATCH_ROWS {
                    batch.finish().map(Some)
                } else {
                    Ok(None)
                }
            })();
            let out = &out;
            async move {
                match ready? {
                    Some(full) => Ok(out.send(Ok(full)).await.is_ok()),
                    None => Ok(true),
                }
            }
        })
        .await?;
        if batch.rows > 0 {
            let _ = out.send(Ok(batch.finish()?)).await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::moment;

    #[test]
    fn moments() {
        assert_eq!(moment("1772284455.123456"), Some(1_772_284_455_123_456));
        assert_eq!(moment("1772284455"), Some(1_772_284_455_000_000));
        assert_eq!(moment("-1.250000"), Some(-1_250_000));
        for other in ["", "-", "2026-02-28 13:14:15.000 GMT", "1.x"] {
            assert_eq!(moment(other), None, "{other}");
        }
    }
}
