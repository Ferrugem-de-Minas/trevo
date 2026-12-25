//! The primary keys in `pg_catalog`, which its tables don't have by themselves: each one is
//! an index, a constraint and a relation there. And the ways to read them that DataFusion
//! doesn't understand.

use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int32Array, RecordBatch, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int32Type};
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::datasource::ViewTable;
use datafusion::error::Result;
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{self, visit_expressions_mut, AccessExpr, Expr, SelectItem, SetExpr};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;

/// The primary key of a table: its columns, with their positions in the table.
pub struct Key {
    pub schema: String,
    pub table: String,
    pub columns: Vec<(usize, String)>,
}

impl Key {
    pub fn name(&self) -> String {
        format!("{}_pkey", self.table)
    }
}

/// An index has the number of its table and this, and a constraint has twice this.
const INDEX: i32 = 1_000_000_000;
const TEMPORARY: &str = "trevo_keys";

/// `pg_catalog` with some of its tables replaced.
#[derive(Debug)]
struct Completed {
    before: Arc<dyn SchemaProvider>,
    with: BTreeMap<&'static str, Arc<dyn TableProvider>>,
}

#[async_trait]
impl SchemaProvider for Completed {
    fn table_names(&self) -> Vec<String> {
        self.before.table_names()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        match self.with.get(name) {
            Some(table) => Ok(Some(table.clone())),
            None => self.before.table(name).await,
        }
    }

    fn table_exist(&self, name: &str) -> bool {
        self.before.table_exist(name)
    }
}

/// `settings` are the ones that pg_settings shows.
pub async fn complete(
    ctx: &SessionContext,
    home: &dyn CatalogProvider,
    keys: &[Key],
    settings: Vec<(&str, String)>,
) -> Result<()> {
    let texts = |all: Vec<String>| Arc::new(StringArray::from(all)) as ArrayRef;
    let numbers = |all: Vec<i32>| Arc::new(Int32Array::from(all)) as ArrayRef;
    let sql = "select n.nspname as s, c.relname as t, c.oid as o, c.relnamespace as n from pg_catalog.pg_class c \
               join pg_catalog.pg_namespace n on n.oid = c.relnamespace";
    let mut numbered = BTreeMap::new();
    for batch in ctx.sql(sql).await?.collect().await? {
        let all: Vec<_> = (0..2).map(|i| cast(batch.column(i), &DataType::Utf8)).collect::<std::result::Result<_, _>>()?;
        let ids: Vec<_> = (2..4).map(|i| cast(batch.column(i), &DataType::Int32)).collect::<std::result::Result<_, _>>()?;
        for row in 0..batch.num_rows() {
            let [schema, table] = [0, 1].map(|i| all[i].as_string::<i32>().value(row).to_string());
            let [id, space] = [0, 1].map(|i| ids[i].as_primitive::<Int32Type>().value(row));
            numbered.insert((schema, table), (id, space));
        }
    }
    let found: Vec<_> = keys.iter().filter_map(|k| Some((k, *numbered.get(&(k.schema.clone(), k.table.clone()))?))).collect();
    let positions = |k: &Key| k.columns.iter().map(|(at, _)| at.to_string()).collect::<Vec<_>>().join(" ");
    let batch = RecordBatch::try_from_iter([
        ("tab", numbers(found.iter().map(|(_, (id, _))| *id).collect())),
        ("space", numbers(found.iter().map(|(_, (_, space))| *space).collect())),
        ("name", texts(found.iter().map(|(k, _)| k.name()).collect())),
        ("cols", texts(found.iter().map(|(k, _)| positions(k)).collect())),
        ("n", numbers(found.iter().map(|(k, _)| k.columns.len() as i32).collect())),
    ])?;
    ctx.register_batch(TEMPORARY, batch)?;
    let (names, values): (Vec<_>, Vec<_>) = settings.into_iter().map(|(name, value)| (name.to_string(), value)).unzip();
    let shown = RecordBatch::try_from_iter([("name", texts(names)), ("setting", texts(values))])?;
    let settings = format!("{TEMPORARY}_settings");
    ctx.register_batch(&settings, shown)?;

    let index = format!("k.tab + {INDEX}");
    let constraint = format!("k.tab + {}", 2 * INDEX);
    let zeros = "array_to_string(array_repeat('0', k.n), ' ')";
    let list = "string_to_array(k.cols, ' ')";
    let key = format!("{TEMPORARY} k");
    // What each table gets. The other columns are the ones of the first row, or nothing.
    let mut with = BTreeMap::new();
    for (table, like, from, given) in [
        (
            "pg_index",
            Some("indisprimary"),
            key.clone(),
            vec![
                ("indexrelid", index.clone()),
                ("indrelid", "k.tab".into()),
                ("indnatts", "k.n".into()),
                ("indnkeyatts", "k.n".into()),
                ("indkey", "k.cols".into()),
                ("indcollation", zeros.into()),
                ("indclass", zeros.into()),
                ("indoption", zeros.into()),
            ],
        ),
        (
            "pg_constraint",
            Some("contype = 'p'"),
            key.clone(),
            vec![
                ("oid", constraint),
                ("conname", "k.name".into()),
                ("connamespace", "k.space".into()),
                ("conrelid", "k.tab".into()),
                ("conindid", index.clone()),
                ("conkey", list.into()),
            ],
        ),
        (
            "pg_class",
            Some("relkind = 'r'"),
            key,
            vec![
                ("oid", index.clone()),
                ("relname", "k.name".into()),
                ("relnamespace", "k.space".into()),
                ("relam", "403".into()),
                ("relfilenode", index),
                ("relkind", "'i'".into()),
                ("relnatts", "k.n".into()),
            ],
        ),
        (
            "pg_settings",
            None,
            format!("{settings} k"),
            vec![
                ("name", "k.name".into()),
                ("setting", "k.setting".into()),
                ("reset_val", "k.setting".into()),
                ("category", "'Trevo'".into()),
                ("context", "'user'".into()),
                ("vartype", "'string'".into()),
                ("source", "'default'".into()),
            ],
        ),
    ] {
        let schema = ctx.table(format!("pg_catalog.{table}")).await?.schema().as_arrow().clone();
        let columns: Vec<_> = schema
            .fields()
            .iter()
            .map(|field| {
                let name = field.name();
                let value = given.iter().find(|(n, _)| n == name).map(|(_, v)| v.clone());
                let value = value.unwrap_or_else(|| if like.is_some() { format!("x.\"{name}\"") } else { "null".into() });
                let ty = if name == "confkey" || name == "conkey" { "List(Int16)".into() } else { field.data_type().to_string() };
                format!("arrow_cast({value}, '{ty}') as \"{name}\"")
            })
            .collect();
        let mut columns = columns.join(", ");
        if table == "pg_class" {
            columns += ", cast(null as text), cast(null as text)";
        }
        let old = match table {
            // The program that sees a key must also see that the table has an index.
            "pg_class" => {
                let mark = |f: &Arc<datafusion::arrow::datatypes::Field>| match f.name().as_str() {
                    "relhasindex" => format!("x.oid in (select tab from {TEMPORARY}) as relhasindex"),
                    name => format!("x.\"{name}\""),
                };
                let all: Vec<_> = schema.fields().iter().map(mark).collect();
                let missing = "cast(null as text) as relacl, cast(null as text) as reloptions";
                format!("select {}, {missing} from pg_catalog.pg_class x", all.join(", "))
            }
            "pg_settings" => format!("select * from pg_catalog.pg_settings where name not in (select name from {settings})"),
            // Lists that came as texts. There are no foreign keys here.
            "pg_constraint" => {
                let one = |name: &str| match name {
                    "conkey" => "arrow_cast(string_to_array(btrim(conkey, '[]'), ', '), 'List(Int16)') as conkey".into(),
                    "confkey" => "arrow_cast(null, 'List(Int16)') as confkey".into(),
                    name => format!("\"{name}\""),
                };
                let all: Vec<_> = schema.fields().iter().map(|f| one(f.name())).collect();
                format!("select {} from pg_catalog.pg_constraint", all.join(", "))
            }
            _ => format!("select * from pg_catalog.{table}"),
        };
        let first = like.map(|w| format!(", (select * from pg_catalog.{table} where {w} limit 1) x")).unwrap_or_default();
        let plan = ctx.sql(&format!("{old} union all select {columns} from {from}{first}")).await?.into_unoptimized_plan();
        with.insert(table, Arc::new(ViewTable::new(plan, None)) as Arc<dyn TableProvider>);
    }
    ctx.deregister_table(TEMPORARY)?;
    ctx.deregister_table(&settings)?;
    if let Some(before) = home.schema("pg_catalog") {
        home.register_schema("pg_catalog", Arc::new(Completed { before, with }))?;
    }

    let quoted = |name: &str| match name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') {
        true => name.to_string(),
        false => format!("\"{}\"", name.replace('"', "\"\"")),
    };
    let (mut indexes, mut constraints) = (BTreeMap::new(), BTreeMap::new());
    for (key, (id, _)) in found {
        let columns: Vec<_> = key.columns.iter().map(|(_, name)| quoted(name)).collect();
        let all = columns.join(", ");
        constraints.insert(id + 2 * INDEX, vec![format!("PRIMARY KEY ({all})")]);
        let place = format!("{}.{}", quoted(&key.schema), quoted(&key.table));
        let whole = format!("CREATE UNIQUE INDEX {} ON {place} USING btree ({all})", quoted(&key.name()));
        indexes.insert(id + INDEX, [vec![whole], columns].concat());
    }
    for (name, texts) in [("pg_get_indexdef", indexes), ("pg_get_constraintdef", constraints)] {
        ctx.register_udf(Definition { name, texts, signature: Signature::variadic_any(Volatility::Stable) }.into());
    }
    Ok(())
}

/// The text of an index or of a constraint, and of each column of an index.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Definition {
    name: &'static str,
    texts: BTreeMap<i32, Vec<String>>,
    signature: Signature,
}

impl ScalarUDFImpl for Definition {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let given = ColumnarValue::values_to_arrays(&args.args)?;
        let numbers = |i: usize| given.get(i).map(|a| cast(a, &DataType::Int32)).transpose();
        let ids = numbers(0)?;
        // The second one of pg_get_constraintdef only says how to write it.
        let columns = if given.len() == 3 { numbers(1)? } else { None };
        let text = |row: usize| {
            let at = |a: &ArrayRef| a.is_valid(row).then(|| a.as_primitive::<Int32Type>().value(row));
            let column = columns.as_ref().map_or(Some(0), at)?;
            self.texts.get(&at(ids.as_ref()?)?)?.get(usize::try_from(column).ok()?).cloned()
        };
        Ok(ColumnarValue::Array(Arc::new((0..args.number_rows).map(text).collect::<StringArray>())))
    }
}

fn expression(sql: &str) -> Option<Expr> {
    Parser::new(&PostgreSqlDialect {}).try_with_sql(sql).ok()?.parse_expr().ok()
}

fn called(e: &Expr, names: &[&str]) -> Option<Expr> {
    let Expr::Function(f) = e else { return None };
    let ast::FunctionArguments::List(list) = &f.args else { return None };
    let name = f.name.0.last()?.as_ident()?.value.to_lowercase();
    match list.args.first()? {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) if names.contains(&name.as_str()) => Some(e.clone()),
        _ => None,
    }
}

/// The columns that PostgreSQL has as lists and that are a text here, such as `1 2`.
fn is_vector(e: &Expr) -> bool {
    let name = match e {
        Expr::Identifier(name) => name,
        Expr::CompoundIdentifier(parts) => match parts.last() {
            Some(name) => name,
            None => return false,
        },
        _ => return false,
    };
    ["indkey", "indclass", "indoption", "indcollation"].contains(&name.value.to_lowercase().as_str())
}

fn as_list(e: &Expr) -> String {
    match is_vector(e) {
        true => format!("arrow_cast(string_to_array({e}, ' '), 'List(Int32)')"),
        false => e.to_string(),
    }
}

fn is_function(e: &Expr) -> bool {
    let name = match e {
        Expr::Identifier(name) => name,
        Expr::CompoundIdentifier(parts) if !parts.is_empty() => &parts[parts.len() - 1],
        _ => return false,
    };
    ["typinput", "typoutput", "typreceive", "typsend"].contains(&name.value.to_lowercase().as_str())
}

/// The name in `'name'::regproc`, which is already the query that looks for it.
fn looked_up(e: &Expr) -> Option<Expr> {
    let query = match e {
        Expr::Subquery(query) => query,
        Expr::Nested(inner) => return looked_up(inner),
        _ => return None,
    };
    let SetExpr::Select(select) = query.body.as_ref() else { return None };
    let of_functions = select.from.first()?.relation.to_string().to_lowercase().ends_with("pg_proc");
    match select.selection.as_ref()? {
        Expr::BinaryOp { right, .. } if of_functions => Some(right.as_ref().clone()),
        _ => None,
    }
}

/// The position of each item of a list, whose first one is `first`.
fn places(list: &str, first: u8) -> String {
    format!("unnest(range({first}, cast(array_length({list}) as bigint) + {first}))")
}

/// Whether it asks a table that never has a row here.
fn is_empty(query: &ast::Query) -> bool {
    let SetExpr::Select(select) = query.body.as_ref() else { return false };
    let [from] = &select.from[..] else { return false };
    let name = from.relation.to_string().to_lowercase();
    let name = name.split_whitespace().next().unwrap_or_default();
    let plain = !select.projection.iter().any(|item| item.to_string().to_lowercase().contains("count("));
    plain && ["pg_attrdef", "pg_sequence"].contains(&name.trim_start_matches("pg_catalog."))
}

/// The field of `(value).field`, and the value.
fn field(e: &Expr) -> Option<(&Expr, &str)> {
    let Expr::CompoundFieldAccess { root, access_chain } = e else { return None };
    let ([AccessExpr::Dot(Expr::Identifier(name))], Expr::Nested(value)) = (&access_chain[..], root.as_ref()) else {
        return None;
    };
    Some((value, &name.value))
}

/// In the words of DataFusion, with the same meaning.
pub fn translate(statement: &mut ast::Statement) {
    let _ = visit_expressions_mut(statement, |e| {
        // From the inside out: when `(_pg_expandarray(a)).n` arrives here, it already is `(unnest(a)).n`.
        let new = match e {
            // How each column of an index is ordered: always ascending.
            Expr::CompoundFieldAccess { access_chain, .. } if matches!(access_chain.last(), Some(AccessExpr::Subscript(_))) => {
                let text = e.to_string().to_lowercase();
                text.split('[').next().is_some_and(|name| name.ends_with("indoption")).then(|| expression("0")).flatten()
            }
            // The types of the arguments of a function, which only complete what somebody types.
            Expr::Cast { data_type, .. } if data_type.to_string().eq_ignore_ascii_case("regtype[]") => {
                expression("arrow_cast(null, 'List(Utf8)')")
            }
            // The functions of a type are names here, not numbers.
            Expr::BinaryOp { left, right, .. } if is_function(left) => {
                if let Some(name) = looked_up(right) {
                    **right = name;
                }
                None
            }
            Expr::CompoundFieldAccess { .. } => field(e).and_then(|(value, name)| {
                match (called(value, &["unnest"]), name.to_lowercase().as_str()) {
                    (Some(list), "n") => expression(&places(&list.to_string(), 1)),
                    // What it was expanded to is already the value.
                    (_, "x") => Some(value.clone()),
                    _ => None,
                }
            }),
            Expr::Function(_) => {
                if let Some(list) = called(e, &["_pg_expandarray"]) {
                    expression(&format!("unnest({})", as_list(&list)))
                } else if let Some(list) = called(e, &["unnest"]).filter(is_vector) {
                    expression(&format!("unnest({})", as_list(&list)))
                } else if let Some(list) = called(e, &["generate_subscripts"]) {
                    expression(&places(&as_list(&list), !is_vector(&list) as u8))
                } else {
                    None
                }
            }
            Expr::AnyOp { right, .. } if is_vector(right) => {
                if let Some(list) = expression(&as_list(right)) {
                    **right = list;
                }
                None
            }
            Expr::Like { pattern, escape_char, .. } | Expr::ILike { pattern, escape_char, .. } => {
                let other = escape_char.as_ref().map(|c| c.to_string()).filter(|c| c != "'\\'" && c.chars().count() == 3);
                if let Some(other) = other {
                    let sql = format!("replace(replace({pattern}, '\\', '\\\\'), {other}, '\\')");
                    if let Some(new) = expression(&sql) {
                        **pattern = new;
                        *escape_char = None;
                    }
                }
                None
            }
            Expr::Subquery(query) if is_empty(query) => expression("cast(null as text)"),
            Expr::Subquery(query) => {
                single(query);
                None
            }
            _ => None,
        };
        if let Some(new) = new {
            *e = new;
        }
        ControlFlow::<()>::Continue(())
    });
}

/// DataFusion wants to be sure that a subquery gives one value.
fn single(query: &mut ast::Query) {
    if query.limit_clause.is_some() || query.fetch.is_some() || query.order_by.is_some() || query.with.is_some() {
        return;
    }
    let SetExpr::Select(select) = query.body.as_mut() else { return };
    let grouped = !matches!(&select.group_by, ast::GroupByExpr::Expressions(all, _) if all.is_empty());
    if grouped || select.having.is_some() || select.distinct.is_some() || select.from.is_empty() {
        return;
    }
    let [SelectItem::UnnamedExpr(value) | SelectItem::ExprWithAlias { expr: value, .. }] = &mut select.projection[..] else {
        return;
    };
    let text = value.to_string().to_lowercase();
    let gathers = ["count(", "min(", "max(", "sum(", "avg(", "_agg(", "bool_and(", "bool_or(", "every("];
    if gathers.iter().any(|name| text.contains(name)) {
        return;
    }
    if let Some(new) = expression(&format!("min({value})")) {
        *value = new;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn translated(sql: &str) -> String {
        let mut all = Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap();
        translate(&mut all[0]);
        all[0].to_string()
    }

    #[test]
    fn what_datafusion_does_not_understand() {
        for (sql, new) in [
            ("SELECT a LIKE 'x/_' ESCAPE '/'", r"SELECT a LIKE replace(replace('x/_', '\', '\\'), '/', '\')"),
            ("SELECT a LIKE 'x' ESCAPE '\\'", "SELECT a LIKE 'x' ESCAPE '\\'"),
            ("SELECT unnest(i.indkey)", "SELECT unnest(arrow_cast(string_to_array(i.indkey, ' '), 'List(Int32)'))"),
            ("SELECT unnest(c.conkey)", "SELECT unnest(c.conkey)"),
            ("SELECT generate_subscripts(conkey, 1)", "SELECT unnest(range(1, CAST(array_length(conkey) AS BIGINT) + 1))"),
            ("SELECT (r.KEYS).x", "SELECT r.KEYS"),
            ("SELECT _pg_expandarray(conkey)", "SELECT unnest(conkey)"),
            ("SELECT (_pg_expandarray(conkey)).n", "SELECT unnest(range(1, CAST(array_length(conkey) AS BIGINT) + 1))"),
            ("SELECT (t.i_indoption[t.n - 1])", "SELECT (0)"),
            ("SELECT typinput = (SELECT oid FROM pg_proc WHERE proname = 'array_in')", "SELECT typinput = 'array_in'"),
            ("SELECT (SELECT adbin FROM pg_attrdef d WHERE d.adnum = a.attnum)", "SELECT CAST(NULL AS TEXT)"),
            ("SELECT (SELECT a FROM t WHERE t.b = u.b) FROM u", "SELECT (SELECT min(a) FROM t WHERE t.b = u.b) FROM u"),
            ("SELECT (SELECT count(*) FROM t) FROM u", "SELECT (SELECT count(*) FROM t) FROM u"),
        ] {
            assert_eq!(translated(sql), new, "{sql}");
        }
    }
}
