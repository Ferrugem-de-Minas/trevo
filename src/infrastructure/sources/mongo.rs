//! MongoDB. Each collection is a table, whose columns come from a sample of its
//! documents. The fields of a subdocument become columns of their own, and an
//! array of documents becomes a table called collection_array.
//!
//! A request is the text of an `aggregate` command, which is also what
//! `remote()` takes: {"aggregate": "collection", "pipeline": [...]}.

use async_trait::async_trait;
use futures::TryStreamExt;
use mongodb::bson::{doc, oid::ObjectId, Bson, DateTime, Document};
use mongodb::options::ClientOptions;
use mongodb::Client;
use tokio::sync::OnceCell;

use super::*;
use crate::application::scan::Scan;
use crate::domain::condition::{Condition, Op};
use crate::domain::json::Sample;
use crate::domain::values::Value;
use datafusion::common::ScalarValue;

const SAMPLE: i64 = 200;
/// How many levels of subdocuments become columns. The rest is shown as JSON.
const DEPTH: usize = 3;
const ID: &str = "objectId";

pub struct Mongo {
    url: String,
    database: String,
    client: OnceCell<Client>,
}

impl std::fmt::Debug for Mongo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Mongo({})", self.database)
    }
}

fn said(e: mongodb::error::Error) -> String {
    match e.kind.as_ref() {
        mongodb::error::ErrorKind::Command(c) => c.message.clone(),
        _ => e.kind.to_string(),
    }
}

impl Mongo {
    pub fn new(url: &str) -> Result<Self, String> {
        let path = url.split_once("://").and_then(|(_, rest)| rest.split_once('/')).map_or("", |(_, path)| path);
        let database = path.split('?').next().unwrap_or_default().to_string();
        if database.is_empty() {
            return Err("the URL needs the name of the database: mongodb://host/database".into());
        }
        Ok(Self { url: url.into(), database, client: OnceCell::new() })
    }

    async fn db(&self) -> Result<mongodb::Database, String> {
        let client = self.client.get_or_try_init(|| async {
            let mut options = ClientOptions::parse(&self.url).await.map_err(said)?;
            options.app_name = Some("trevo".into());
            options.connect_timeout = Some(CONNECT_TIMEOUT);
            options.server_selection_timeout = Some(CONNECT_TIMEOUT);
            Client::with_options(options).map_err(said)
        });
        Ok(client.await?.database(&self.database))
    }

    async fn sample(&self, collection: &str, pipeline: Vec<Document>) -> Result<Vec<Document>, String> {
        let cursor = self.db().await?.collection::<Document>(collection).aggregate(pipeline).await.map_err(said)?;
        cursor.try_collect().await.map_err(said)
    }
}

fn type_of(value: &Bson) -> Option<ColType> {
    Some(match value {
        Bson::Null | Bson::Undefined => return None,
        Bson::Boolean(_) => ColType::Bool,
        Bson::Int32(_) => ColType::Int32,
        Bson::Int64(_) => ColType::Int64,
        Bson::Double(_) => ColType::Float64,
        Bson::Decimal128(_) => WIDE_DECIMAL,
        Bson::DateTime(_) => ColType::TimestampTz,
        Bson::Binary(_) => ColType::Binary,
        _ => ColType::Text,
    })
}

/// Goes through the fields of a document, opening the subdocuments.
fn walk(document: &Document, prefix: &str, depth: usize, see: &mut dyn FnMut(&str, &Bson)) {
    for (name, value) in document {
        // Such a name has no path that leads to it.
        if name.contains('.') || name.starts_with('$') || name.is_empty() {
            continue;
        }
        let path = if prefix.is_empty() { name.clone() } else { format!("{prefix}.{name}") };
        match value {
            Bson::Document(inner) if depth < DEPTH && !inner.is_empty() => walk(inner, &path, depth + 1, see),
            other => see(&path, other),
        }
    }
}

fn columns(documents: &[Document]) -> Vec<Column> {
    let mut sample = Sample::default();
    let (mut ids, mut others) = (std::collections::BTreeSet::new(), std::collections::BTreeSet::new());
    for d in documents {
        walk(d, "", 1, &mut |path, value| {
            match value {
                Bson::ObjectId(_) => ids.insert(path.to_string()),
                Bson::Null => false,
                _ => others.insert(path.to_string()),
            };
            sample.see(path, type_of(value))
        });
    }
    let mut columns = sample.columns();
    for c in &mut columns {
        let path = c.real.as_ref().unwrap_or(&c.name);
        c.native = match c.ty() {
            ColType::Text if ids.contains(path) && !others.contains(path) => ID.into(),
            ty => format!("{ty:?}").to_lowercase(),
        };
        c.pk = (path == "_id").then_some(1);
        // Some documents have the field directly and others inside a subdocument.
        if documents.iter().any(|d| matches!(get(d, path), Some(Bson::Document(_)))) {
            c.map.filter = Filter::No;
        }
    }
    columns
}

fn get<'a>(document: &'a Document, path: &str) -> Option<&'a Bson> {
    let mut parts = path.split('.');
    let mut value = document.get(parts.next()?)?;
    for part in parts {
        value = value.as_document()?.get(part)?;
    }
    Some(value)
}

fn text_of(value: &Bson) -> String {
    match value {
        Bson::String(s) | Bson::Symbol(s) => s.clone(),
        Bson::ObjectId(id) => id.to_hex(),
        Bson::Decimal128(d) => d.to_string(),
        other => other.clone().into_relaxed_extjson().to_string(),
    }
}

fn cell(document: &Document, c: &Column) -> Result<Value, String> {
    let path = c.real.as_ref().unwrap_or(&c.name);
    let Some(value) = get(document, path) else { return Ok(Value::Null) };
    Ok(match (value, c.ty()) {
        (Bson::Null | Bson::Undefined, _) => Value::Null,
        (v, ColType::Text) => Value::Text(text_of(v)),
        (Bson::Boolean(b), ColType::Bool) => Value::Int(*b as i64),
        (Bson::Int32(n), ColType::Int32 | ColType::Int64) => Value::Int(*n as i64),
        (Bson::Int64(n), ColType::Int64) => Value::Int(*n),
        (Bson::Int32(n), ColType::Float64) => Value::Float(*n as f64),
        (Bson::Int64(n), ColType::Float64) => Value::Float(*n as f64),
        (Bson::Double(n), ColType::Float64) => Value::Float(*n),
        (Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_), ColType::Decimal(..)) => {
            let text = if let Bson::Double(n) = value { n.to_string() } else { value.to_string() };
            if text.contains("NaN") || text.contains("Inf") {
                return Err(format!("column {}: {text} is not a number that a decimal can hold", c.name));
            }
            Value::Text(text)
        }
        (Bson::DateTime(t), ColType::TimestampTz) => Value::Int(t.timestamp_millis().saturating_mul(1000)),
        (Bson::Binary(b), ColType::Binary) => Value::Bytes(b.bytes.clone()),
        (other, ty) => {
            return Err(format!(
                "column {}: this document has a value of type {:?}, and the first {SAMPLE} suggested {ty:?}; \
                 convert the field with remote() and $convert",
                c.name,
                other.element_type()
            ))
        }
    })
}

/// A constant to compare with a field, or `None` if a document that Trevo would
/// accept could be left out.
fn constant(value: &ScalarValue, c: &Column, op: Op) -> Option<Bson> {
    Some(match (value, c.ty()) {
        (ScalarValue::Boolean(Some(v)), ColType::Bool) => Bson::Boolean(*v),
        (ScalarValue::Int32(Some(v)), ColType::Int32) => Bson::Int32(*v),
        (ScalarValue::Int64(Some(v)), ColType::Int64) => Bson::Int64(*v),
        // For Trevo NaN is a number like the others, the largest.
        (ScalarValue::Float64(Some(v)), ColType::Float64) if op == Op::Eq && v.is_finite() && *v != 0.0 => Bson::Double(*v),
        (ScalarValue::TimestampMicrosecond(Some(us), _), ColType::TimestampTz) if us % 1000 == 0 => {
            Bson::DateTime(DateTime::from_millis(us / 1000))
        }
        (v, ColType::Text) if op == Op::Eq => {
            let text = v.try_as_str()??;
            if c.native == ID {
                return ObjectId::parse_str(text).ok().map(Bson::ObjectId);
            }
            // What could also be how Trevo shows a number, a date or an array.
            let plain =
                text.chars().next().is_some_and(|c| c.is_alphabetic()) && !matches!(text, "true" | "false" | "NaN" | "Infinity");
            let id = text.len() == 24 && text.bytes().all(|b| b.is_ascii_hexdigit());
            (plain && !id).then(|| Bson::String(text.into()))?
        }
        _ => return None,
    })
}

/// `None` when it can't be sent.
fn filter(condition: &Condition, columns: &[Column]) -> Option<Document> {
    let field = |i: usize| columns.get(i).filter(|c| c.map.filter != Filter::No);
    let path = |c: &Column| c.real.clone().unwrap_or_else(|| c.name.clone());
    Some(match condition {
        Condition::And(all) => {
            let all: Vec<_> = all.iter().filter_map(|c| filter(c, columns)).collect();
            (!all.is_empty()).then(|| doc! { "$and": all })?
        }
        Condition::Or(any) => doc! { "$or": any.iter().map(|c| filter(c, columns)).collect::<Option<Vec<_>>>()? },
        Condition::Compare(i, op, v) => {
            let c = field(*i)?;
            let sign = match op {
                Op::Eq => "$eq",
                Op::Lt => "$lt",
                Op::LtEq => "$lte",
                Op::Gt => "$gt",
                Op::GtEq => "$gte",
            };
            doc! { path(c): { sign: constant(v, c, *op)? } }
        }
        Condition::In(i, values) => {
            let c = field(*i)?;
            let values = values.iter().map(|v| constant(v, c, Op::Eq)).collect::<Option<Vec<_>>>()?;
            doc! { path(c): { "$in": values } }
        }
        Condition::IsNull(i) => doc! { path(field(*i)?): Bson::Null },
        Condition::IsNotNull(i) => doc! { path(field(*i)?): { "$ne": Bson::Null } },
    })
}

/// The collection and the pipeline of a request.
fn parse(request: &str) -> Result<(String, Vec<Document>), String> {
    let how = "write the query as {\"aggregate\": \"collection\", \"pipeline\": [...]}";
    let json: serde_json::Map<String, serde_json::Value> = serde_json::from_str(request).map_err(|e| format!("{e}; {how}"))?;
    let command = Document::try_from(json).map_err(|e| format!("{e}; {how}"))?;
    let collection = command.get_str("aggregate").map_err(|_| how)?.to_string();
    let steps = command.get_array("pipeline").map_err(|_| how)?;
    let steps = steps.iter().map(|s| s.as_document().cloned().ok_or(how)).collect::<Result<Vec<_>, _>>()?;
    // The only stages that write.
    if steps.iter().any(|s| s.contains_key("$out") || s.contains_key("$merge")) {
        return Err("remote() only reads, and $out and $merge write".into());
    }
    Ok((collection, steps))
}

fn text(collection: &str, pipeline: Vec<Document>) -> String {
    Bson::Document(doc! { "aggregate": collection, "pipeline": pipeline }).into_canonical_extjson().to_string()
}

/// The table of the array `path`: one row per element, with the _id of the document.
fn unwind(path: &str) -> Vec<Document> {
    vec![
        doc! { "$unwind": { "path": format!("${path}"), "includeArrayIndex": "trevo_n" } },
        doc! { "$replaceRoot": { "newRoot": { "$mergeObjects": [
            { "$cond": [{ "$eq": [{ "$type": format!("${path}") }, "object"] }, format!("${path}"), {}] },
            { "parent_id": "$_id", "position": { "$toInt": "$trevo_n" } }
        ] } } },
    ]
}

#[async_trait]
impl Source for Mongo {
    fn dialect(&self) -> Dialect {
        Dialect::Documents
    }

    fn product(&self) -> String {
        "MongoDB".into()
    }

    fn default_schema(&self) -> String {
        self.database.clone()
    }

    async fn tables(&self) -> Result<Vec<Table>, String> {
        let db = self.db().await?;
        let mut names = db.list_collection_names().await.map_err(said)?;
        names.retain(|n| !n.starts_with("system."));
        names.sort();
        let reading = names.iter().map(|name| async move {
            let rows = db_count(&self.db().await?, name).await;
            let documents = self.sample(name, vec![doc! { "$limit": SAMPLE }]).await?;
            let table_of = name.clone();
            let table = |name: String, steps: Vec<Document>, columns: Vec<Column>, rows| Table {
                schema: self.database.clone(),
                relation: Some(text(&table_of, steps)),
                name,
                is_view: false,
                rows,
                columns,
            };
            let mut arrays = std::collections::BTreeSet::new();
            for d in &documents {
                walk(d, "", 1, &mut |path, value| {
                    if value.as_array().is_some_and(|a| a.iter().any(|e| matches!(e, Bson::Document(_)))) {
                        arrays.insert(path.to_string());
                    }
                });
            }
            let mut found = vec![table(name.clone(), vec![], columns(&documents), rows)];
            for path in arrays {
                let steps = unwind(&path);
                let mut pipeline = vec![doc! { "$limit": SAMPLE }];
                pipeline.extend(steps.clone());
                let mut inside = columns(&self.sample(name, pipeline).await?);
                inside.iter_mut().for_each(|c| c.pk = None);
                found.push(table(format!("{name}_{}", path.replace('.', "_")), steps, inside, None));
            }
            Ok::<_, String>(found)
        });
        let found = futures::future::try_join_all(reading).await?;
        Ok(found.into_iter().flatten().filter(|t| !t.columns.is_empty()).collect())
    }

    async fn describe(&self, query: &str) -> Result<Vec<Column>, String> {
        let (collection, mut steps) = parse(query)?;
        steps.push(doc! { "$limit": SAMPLE });
        let columns = columns(&self.sample(&collection, steps).await?);
        if columns.is_empty() {
            return Err("the query gave no documents, so there is no way to know its columns".into());
        }
        Ok(columns)
    }

    fn subquery(&self, query: &str) -> String {
        query.into()
    }

    fn request(&self, scan: &Scan) -> String {
        let Ok((collection, mut steps)) = parse(scan.from) else { return scan.from.into() };
        let filters: Vec<_> = scan.conditions().iter().filter_map(|c| filter(c, scan.columns)).collect();
        if !filters.is_empty() {
            steps.push(doc! { "$match": { "$and": filters } });
        }
        if let Some(limit) = scan.limit {
            steps.push(doc! { "$limit": limit as i64 });
        }
        let mut fields = Document::new();
        for c in scan.columns {
            fields.insert(c.real.clone().unwrap_or_else(|| c.name.clone()), 1);
        }
        // A field that comes whole already brings what is inside it, and naming both is an error.
        let names: Vec<String> = fields.keys().cloned().collect();
        for name in &names {
            if name.match_indices('.').any(|(i, _)| names.iter().any(|n| *n == name[..i])) {
                fields.remove(name);
            }
        }
        // It comes unless told otherwise.
        if !fields.contains_key("_id") {
            fields.insert("_id", if fields.is_empty() { 1 } else { 0 });
        }
        steps.push(doc! { "$project": fields });
        text(&collection, steps)
    }

    async fn stream(&self, request: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        let (collection, steps) = parse(request)?;
        let db = self.db().await?;
        let collection = db.collection::<Document>(&collection);
        let query = collection.aggregate(steps).allow_disk_use(true).batch_size(BATCH_ROWS as u32);
        // Dropping the cursor tells the server to stop.
        let mut found = query.await.map_err(said)?;
        let counting = columns.len() == 1 && columns[0].map.select == "1";
        let mut batch = BatchBuilder::new(columns);
        while let Some(document) = found.try_next().await.map_err(said)? {
            let row = match counting {
                true => vec![Value::Int(1)],
                false => columns.iter().map(|c| cell(&document, c)).collect::<Result<Vec<_>, _>>()?,
            };
            batch.push(&row)?;
            if batch.rows == BATCH_ROWS && out.send(Ok(batch.finish()?)).await.is_err() {
                return Ok(());
            }
        }
        if batch.rows > 0 {
            let _ = out.send(Ok(batch.finish()?)).await;
        }
        Ok(())
    }
}

async fn db_count(db: &mongodb::Database, name: &str) -> Option<u64> {
    db.collection::<Document>(name).estimated_document_count().await.ok()
}
