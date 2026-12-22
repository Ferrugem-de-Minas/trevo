use std::sync::Arc;

use arrow_ipc::reader::StreamDecoder;
use async_trait::async_trait;
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::buffer::Buffer;
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::DataType;
use futures::StreamExt;
use percent_encoding::percent_decode_str;
use url::Url;

use super::*;
use crate::types::{arrow_schema, ColType, Filter};

/// ClickHouse over HTTP, which already speaks Arrow.
pub struct Clickhouse {
    http: reqwest::Client,
    endpoint: Url,
    user: String,
    password: String,
    database: String,
}

impl std::fmt::Debug for Clickhouse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Clickhouse({})", self.endpoint)
    }
}

const Q: Dialect = Dialect::Clickhouse;

impl Clickhouse {
    pub fn new(url: &str) -> Result<Self, String> {
        let bad = |e: &dyn std::fmt::Display| format!("invalid connection URL: {e}");
        let url = match url.strip_prefix("clickhouse://") {
            Some(rest) => format!("http://{rest}"),
            None => url.to_string(),
        };
        let mut endpoint = Url::parse(&url).map_err(|e| bad(&e))?;
        let decode = |s: &str| percent_decode_str(s).decode_utf8_lossy().into_owned();
        let user = decode(endpoint.username());
        let password = decode(endpoint.password().unwrap_or_default());
        let database = decode(endpoint.path().trim_matches('/'));
        if endpoint.port().is_none() {
            let port = if endpoint.scheme() == "https" { 8443 } else { 8123 };
            endpoint.set_port(Some(port)).map_err(|_| bad(&"it needs a host"))?;
        }
        let _ = endpoint.set_username("");
        let _ = endpoint.set_password(None);
        endpoint.set_path("/");
        endpoint.set_query(None);
        let http = reqwest::Client::builder().connect_timeout(CONNECT_TIMEOUT).build().map_err(|e| e.to_string())?;
        Ok(Self {
            http,
            endpoint,
            user: if user.is_empty() { "default".into() } else { user },
            password,
            database: if database.is_empty() { "default".into() } else { database },
        })
    }

    async fn send(&self, sql: String) -> Result<reqwest::Response, String> {
        let request = self
            .http
            .post(self.endpoint.clone())
            .query(&[
                ("database", self.database.as_str()),
                // 2: only reads, but settings such as the ones below are still allowed.
                ("readonly", "2"),
                ("max_query_size", "16777216"),
                ("cancel_http_readonly_queries_on_client_close", "1"),
                ("output_format_arrow_string_as_string", "1"),
                ("output_format_arrow_low_cardinality_as_dictionary", "0"),
                ("output_format_arrow_compression_method", "none"),
            ])
            .header("X-ClickHouse-User", &self.user)
            .header("X-ClickHouse-Key", &self.password)
            .body(sql);
        let response = request.send().await.map_err(|e| {
            let mut cause: &dyn std::error::Error = &e;
            while let Some(next) = cause.source() {
                cause = next;
            }
            format!("network failure: {cause}")
        })?;
        if !response.status().is_success() {
            return Err(response.text().await.unwrap_or_default().trim().to_string());
        }
        Ok(response)
    }

    async fn json_rows(&self, sql: &str) -> Result<Vec<Vec<serde_json::Value>>, String> {
        let text = self.send(format!("{sql} FORMAT JSONCompactEachRow")).await?.text().await.map_err(|e| e.to_string())?;
        text.lines().map(|l| serde_json::from_str(l).map_err(|_| format!("unexpected answer from ClickHouse: {l}"))).collect()
    }
}

/// `Nullable(LowCardinality(X))` -> `X`.
fn unwrap(native: &str) -> &str {
    for wrapper in ["Nullable(", "LowCardinality("] {
        if let Some(inner) = native.strip_prefix(wrapper).and_then(|r| r.strip_suffix(')')) {
            return unwrap(inner);
        }
    }
    native
}

fn column(name: String, native: String) -> Column {
    let q = Q.quote(&name);
    let inner = unwrap(&native);
    let expr = Filter::Expr(q.clone());
    let micros = format!("toUnixTimestamp64Micro(toDateTime64({q}, 6))");
    let (ty, select, filter) = match inner.split('(').next().unwrap_or_default() {
        "Bool" => (ColType::Bool, q.clone(), expr),
        "Int8" | "UInt8" | "Int16" => (ColType::Int16, format!("toInt16({q})"), expr),
        "UInt16" | "Int32" => (ColType::Int32, format!("toInt32({q})"), expr),
        "UInt32" | "Int64" => (ColType::Int64, format!("toInt64({q})"), expr),
        "UInt64" => (ColType::Decimal(20, 0), format!("toDecimal128({q}, 0)"), expr),
        "Float32" => (ColType::Float32, q.clone(), Filter::No),
        // NaN > 1 is true for Trevo and false for ClickHouse.
        "Float64" => (ColType::Float64, q.clone(), Filter::No),
        "Decimal" => match type_args(inner)[..] {
            [p, s] => (ColType::Decimal(p as u8, s as i8), q.clone(), expr),
            _ => (ColType::Text, format!("toString({q})"), Filter::No),
        },
        "Date" | "Date32" => (ColType::Date, format!("toInt32(toDate32({q}))"), expr),
        "DateTime" => (ColType::TimestampTz, micros, expr),
        "DateTime64" => {
            // Beyond microseconds Trevo truncates, and an equality would miss rows.
            let exact = type_args(inner).first().is_some_and(|p| *p <= 6);
            (ColType::TimestampTz, micros, if exact { expr } else { Filter::No })
        }
        "String" => (ColType::Text, q.clone(), expr),
        "UUID" => (ColType::Text, format!("toString({q})"), Filter::Uuid(q.clone())),
        _ => (ColType::Text, format!("toString({q})"), Filter::No),
    };
    let nullable = native.contains("Nullable(");
    Column { name, ty, native, nullable, pk: None, select, filter, null_filter: true }
}

fn str_at(row: &[serde_json::Value], i: usize) -> String {
    row.get(i).and_then(|v| v.as_str()).unwrap_or_default().to_string()
}

#[async_trait]
impl Source for Clickhouse {
    fn dialect(&self) -> Dialect {
        Q
    }

    fn default_schema(&self) -> String {
        self.database.clone()
    }

    async fn tables(&self) -> Result<Vec<Table>, String> {
        let sql = "SELECT c.database, c.table, t.engine LIKE '%View', toString(t.total_rows), c.name, c.type
            FROM system.columns c JOIN system.tables t ON t.database = c.database AND t.name = c.table
            WHERE c.database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')
              AND c.default_kind NOT IN ('EPHEMERAL') AND c.table NOT LIKE '.inner%'
            ORDER BY c.database, c.table, c.position";
        let mut tables = vec![];
        for r in self.json_rows(sql).await? {
            let is_view = r.get(2).is_some_and(|v| v.as_i64() == Some(1));
            let rows = str_at(&r, 3).parse().ok();
            group(&mut tables, &str_at(&r, 0), &str_at(&r, 1), is_view, rows, column(str_at(&r, 4), str_at(&r, 5)));
        }
        Ok(tables)
    }

    async fn describe(&self, sql: &str) -> Result<Vec<Column>, String> {
        let rows = self.json_rows(&format!("DESCRIBE TABLE ({sql})")).await?;
        Ok(rows.iter().map(|r| column(str_at(r, 0), str_at(r, 1))).collect())
    }

    async fn stream(&self, sql: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        let schema = arrow_schema(columns);
        let mut body = self.send(format!("{sql} FORMAT ArrowStream")).await?.bytes_stream();
        let mut decoder = StreamDecoder::new();
        // An error in the middle of the answer comes as text after the data.
        let mut tail: Vec<u8> = vec![];
        let failure = |tail: &[u8], e: String| {
            let text = String::from_utf8_lossy(tail);
            match text.find("Code: ") {
                Some(at) => text[at..].trim().to_string(),
                None => format!("the answer from ClickHouse was interrupted: {e}"),
            }
        };
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(|e| failure(&tail, e.to_string()))?;
            tail.extend_from_slice(&chunk[chunk.len().saturating_sub(4096)..]);
            let excess = tail.len().saturating_sub(8192);
            tail.drain(..excess);
            let mut buffer = Buffer::from(chunk);
            while !buffer.is_empty() {
                let batch = match decoder.decode(&mut buffer) {
                    Ok(Some(batch)) => batch,
                    Ok(None) => continue,
                    Err(e) => {
                        // The rest of the message may still be on its way.
                        while let Some(Ok(more)) = body.next().await {
                            tail.extend_from_slice(&more);
                        }
                        return Err(failure(&tail, e.to_string()));
                    }
                };
                if out.send(Ok(convert(&batch, columns, &schema)?)).await.is_err() {
                    return Ok(());
                }
            }
        }
        decoder.finish().map_err(|e| failure(&tail, e.to_string()))
    }
}

fn convert(
    batch: &RecordBatch,
    columns: &[Column],
    schema: &datafusion::arrow::datatypes::SchemaRef,
) -> Result<RecordBatch, String> {
    let options = CastOptions { safe: false, ..Default::default() };
    let mut arrays = vec![];
    for (i, c) in columns.iter().enumerate() {
        let array = batch.column(i);
        // 256-bit decimals arrive as such; everything else is a plain widening or reinterpretation.
        let array = match (array.data_type(), c.ty) {
            (DataType::Binary, ColType::Text) => cast_with_options(array, &DataType::Utf8, &options),
            _ => cast_with_options(array, &c.ty.arrow(), &options),
        };
        arrays.push(array.map_err(|e| format!("column {}: {e}", c.name))?);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(schema), arrays, &options).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unwraps_types() {
        assert_eq!(unwrap("LowCardinality(Nullable(String))"), "String");
        assert_eq!(unwrap("Nullable(Decimal(10, 2))"), "Decimal(10, 2)");
        assert_eq!(unwrap("Array(Nullable(String))"), "Array(Nullable(String))");
    }
}
