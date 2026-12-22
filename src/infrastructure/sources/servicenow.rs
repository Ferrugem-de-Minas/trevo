//! ServiceNow, over its Table API.
//!
//! A request is `table?encoded query`, optionally followed by more parameters,
//! which is also what `remote()` takes: incident?priority=1^active=true

use std::collections::BTreeMap;

use async_trait::async_trait;
use datafusion::common::ScalarValue;
use serde_json::Value as Json;

use super::*;
use crate::application::scan::Scan;
use crate::domain::condition::{Condition, Op};
use crate::domain::json;
use crate::domain::values::Value;

const PAGE: usize = 1000;
/// Instances have thousands of tables. These are shown unless the URL lists others.
const TABLES: &str = "incident,problem,change_request,task,sc_request,sc_req_item,sc_task,sys_user,sys_user_group,cmdb_ci,\
                      cmdb_ci_server,kb_knowledge,cmn_location,cmn_department,core_company";

/// servicenow://user:password@instance.service-now.com/?tables=incident,u_mine
pub struct ServiceNow(Site);

impl std::fmt::Debug for ServiceNow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ServiceNow({})", self.0.base)
    }
}

impl ServiceNow {
    pub fn new(url: &str) -> Result<Self, String> {
        Site::new(url, "servicenow", 443).map(Self)
    }

    /// One page, and how many records there are in all.
    async fn page(
        &self,
        table: &str,
        query: &str,
        fields: &str,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<Json>, usize), String> {
        let valid = !table.is_empty() && table.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
        if !valid {
            return Err(format!("invalid table name {table:?}; write the query as table?encoded query"));
        }
        let url = self.0.base.join(&format!("api/now/table/{table}")).map_err(|e| e.to_string())?;
        let mut request = self.0.http.get(url).header("Accept", "application/json").query(&[
            ("sysparm_query", query),
            ("sysparm_limit", &limit.to_string()),
            ("sysparm_offset", &offset.to_string()),
            ("sysparm_exclude_reference_link", "true"),
            ("sysparm_display_value", "false"),
        ]);
        if !fields.is_empty() {
            request = request.query(&[("sysparm_fields", fields)]);
        }
        let response = self.0.send(request).await?;
        let total = response.headers().get("X-Total-Count").and_then(|v| v.to_str().ok()?.parse().ok());
        let body = response.text().await.map_err(network)?;
        let mut body: Json = serde_json::from_str(&body).map_err(|_| "unexpected answer; the instance may be hibernating")?;
        let Json::Array(rows) = body["result"].take() else { return Err("unexpected answer from ServiceNow".into()) };
        // Without the header, a full page suggests that there is another one.
        let total = total.unwrap_or(offset + rows.len() + usize::from(rows.len() == limit));
        Ok((rows, total))
    }

    async fn all(&self, table: &str, query: &str, fields: &str) -> Result<Vec<Json>, String> {
        let (mut rows, mut offset) = (vec![], 0);
        loop {
            let (page, total) = self.page(table, query, fields, PAGE, offset).await?;
            rows.extend(page);
            offset += PAGE;
            if offset >= total {
                return Ok(rows);
            }
        }
    }

    /// Table -> its ancestors, from which it inherits columns, and itself.
    async fn lineage(&self, tables: &[String]) -> Result<BTreeMap<String, Vec<String>>, String> {
        let mut parents: BTreeMap<String, Option<String>> = BTreeMap::new();
        let mut wanted = tables.to_vec();
        while !wanted.is_empty() {
            let query = format!("nameIN{}", wanted.join(","));
            let found = self.all("sys_db_object", &query, "name,super_class.name").await?;
            wanted.clear();
            for t in found {
                let parent = t["super_class.name"].as_str().filter(|p| !p.is_empty()).map(str::to_string);
                if let Some(parent) = parent.as_ref().filter(|p| !parents.contains_key(*p) && !wanted.contains(p)) {
                    wanted.push(parent.clone());
                }
                parents.insert(t["name"].as_str().unwrap_or_default().to_string(), parent);
            }
            wanted.retain(|w| !parents.contains_key(w));
        }
        let line = |table: &String| {
            let mut line = vec![table.clone()];
            while let Some(Some(parent)) = parents.get(line.last().unwrap()) {
                if line.contains(parent) {
                    break;
                }
                line.push(parent.clone());
            }
            line.reverse();
            (table.clone(), line)
        };
        Ok(tables.iter().filter(|t| parents.contains_key(*t)).map(line).collect())
    }
}

fn type_of(native: &str) -> ColType {
    match native {
        "boolean" => ColType::Bool,
        "integer" | "count" | "long" | "longint" | "auto_increment" => ColType::Int64,
        "float" | "double" => ColType::Float64,
        "decimal" => WIDE_DECIMAL,
        "glide_date" => ColType::Date,
        "glide_date_time" | "due_date" => ColType::TimestampTz,
        _ => ColType::Text,
    }
}

/// The text of a value in an encoded query. ^ separates conditions and starts
/// with javascript: run code, so those stay here.
fn constant(value: &ScalarValue, ty: ColType) -> Option<String> {
    match (value, ty) {
        (ScalarValue::Boolean(Some(v)), ColType::Bool) => Some(v.to_string()),
        (ScalarValue::Int64(Some(v)), ColType::Int64) => Some(v.to_string()),
        (v, ColType::Text) => {
            let text = v.try_as_str()??;
            let plain = !text.is_empty()
                && text.trim() == text
                && !text.contains(['^', '\n', '\r', '%', '*', '\\'])
                && !text.to_lowercase().contains("javascript:");
            plain.then(|| text.to_string())
        }
        // Dates would depend on the time zone of the user.
        _ => None,
    }
}

/// ServiceNow ignores case, so it lets more through than Trevo, never less.
fn filter(condition: &Condition, columns: &[Column], parts: &mut Vec<String>) {
    match condition {
        Condition::And(all) => all.iter().for_each(|c| filter(c, columns, parts)),
        Condition::Compare(i, op, v) => {
            let c = &columns[*i];
            let sign = match op {
                Op::Eq => "=",
                Op::Lt => "<",
                Op::LtEq => "<=",
                Op::Gt => ">",
                Op::GtEq => ">=",
            };
            if let Some(v) = constant(v, c.ty()).filter(|_| *op == Op::Eq || c.ty() == ColType::Int64) {
                parts.push(format!("{}{sign}{v}", c.name));
            }
        }
        Condition::In(i, values) => {
            let c = &columns[*i];
            let values: Option<Vec<_>> = values.iter().map(|v| constant(v, c.ty()).filter(|v| !v.contains(','))).collect();
            // The query travels in the address, which can't be long.
            if let Some(list) = values.map(|v| v.join(",")).filter(|l| l.len() < 1500) {
                parts.push(format!("{}IN{list}", c.name));
            }
        }
        // OR has its own precedence there. Trevo filters it.
        _ => {}
    }
}

#[async_trait]
impl Source for ServiceNow {
    fn dialect(&self) -> Dialect {
        Dialect::Documents
    }

    fn product(&self) -> String {
        "ServiceNow".into()
    }

    fn default_schema(&self) -> String {
        "now".into()
    }

    async fn tables(&self) -> Result<Vec<Table>, String> {
        let wanted = self.0.options.get("tables").map_or(TABLES, String::as_str);
        let wanted: Vec<String> = wanted.split(',').map(|t| t.trim().to_string()).filter(|t| !t.is_empty()).collect();
        let lineage = self.lineage(&wanted).await?;
        let mut all: Vec<&String> = lineage.values().flatten().collect();
        all.sort();
        all.dedup();
        let names = all.iter().map(|t| t.as_str()).collect::<Vec<_>>().join(",");
        let query = format!("nameIN{names}^elementISNOTEMPTY^active=true");
        let mut fields: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
        for f in self.all("sys_dictionary", &query, "name,element,internal_type").await? {
            let text = |k: &str| f[k].as_str().unwrap_or_default().to_string();
            fields.entry(text("name")).or_default().push((text("element"), text("internal_type")));
        }
        let mut tables = vec![];
        for (name, line) in lineage {
            let mut columns = vec![json::column("sys_id".into(), "sys_id".into(), ColType::Text, "GUID")];
            columns[0].pk = Some(1);
            for (element, native) in line.iter().flat_map(|t| fields.get(t).into_iter().flatten()) {
                if !columns.iter().any(|c| c.name == *element) {
                    columns.push(json::column(element.clone(), element.clone(), type_of(native), native));
                }
            }
            let relation = Some(format!("{name}?"));
            tables.push(Table { schema: self.default_schema(), name, relation, is_view: false, rows: None, columns });
        }
        if tables.is_empty() {
            return Err("the user can't see any of the tables, or can't read sys_db_object and sys_dictionary".into());
        }
        Ok(tables)
    }

    async fn describe(&self, query: &str) -> Result<Vec<Column>, String> {
        let (table, query) = query.split_once('?').unwrap_or((query, ""));
        let (rows, _) = self.page(table.trim(), query, "", 100, 0).await?;
        let mut sample = json::Sample::default();
        for name in rows.iter().filter_map(Json::as_object).flat_map(|r| r.keys()) {
            sample.see(name, Some(ColType::Text));
        }
        let columns = sample.columns();
        if columns.is_empty() {
            return Err("the query gave no records, so there is no way to know its columns".into());
        }
        Ok(columns)
    }

    fn subquery(&self, query: &str) -> String {
        if query.contains('?') {
            query.trim().into()
        } else {
            format!("{}?", query.trim())
        }
    }

    fn request(&self, scan: &Scan) -> String {
        let (table, query) = scan.from.split_once('?').unwrap_or((scan.from, ""));
        let mut parts: Vec<String> = Some(query).filter(|q| !q.is_empty()).map(str::to_string).into_iter().collect();
        // With an OR or a new query in it, more conditions could join the wrong part.
        if !query.contains("^NQ") {
            scan.conditions().iter().for_each(|c| filter(c, scan.columns, &mut parts));
        }
        // Without an order, a record could be in two pages, or in none.
        if !query.contains("ORDERBY") {
            parts.push("ORDERBYsys_id".into());
        }
        let limit = scan.limit.map(|n| format!("&limit={n}")).unwrap_or_default();
        format!("{table}?{}{limit}", parts.join("^"))
    }

    async fn stream(&self, request: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        let (table, query) = request.split_once('?').unwrap_or((request, ""));
        let (query, limit) = match query.rsplit_once("&limit=") {
            Some((query, n)) => (query, n.parse().unwrap_or(usize::MAX)),
            None => (query, usize::MAX),
        };
        let counting = columns.len() == 1 && columns[0].map.select == "1";
        let fields = match counting {
            true => "sys_id".to_string(),
            false => columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>().join(","),
        };
        // Records that the user can't see are counted, and leave a page short,
        // so what says that a LIMIT was reached is what came.
        let (mut offset, mut sent) = (0, 0);
        while sent < limit {
            // Only the first is small: what is missing may be far ahead.
            let size = if offset == 0 { PAGE.min(limit) } else { PAGE };
            let (mut rows, total) = self.page(table, query, &fields, size, offset).await?;
            rows.truncate(limit - sent);
            sent += rows.len();
            let mut batch = BatchBuilder::new(columns);
            for record in &rows {
                let row = columns.iter().map(|c| match counting {
                    true => Ok(Value::Int(1)),
                    false => {
                        let found = record.get(&c.name).filter(|v| v.as_str() != Some(""));
                        json::cell(found, c.ty()).map_err(|e| format!("column {}: {e}", c.name))
                    }
                });
                batch.push(&row.collect::<Result<Vec<_>, _>>()?)?;
            }
            if batch.rows > 0 && out.send(Ok(batch.finish()?)).await.is_err() {
                return Ok(());
            }
            offset += size;
            if offset >= total {
                break;
            }
        }
        Ok(())
    }
}
