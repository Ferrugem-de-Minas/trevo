//! The catalog of PostgreSQL, where its clients look for the tables. Each source is a schema,
//! and its schemas that aren't the usual one are called `source.schema`.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{
    CatalogProvider, MemTable, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider, Session, TableProvider,
};
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, Expr, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature};
use datafusion::logical_expr::{TableType, Volatility};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::parser::Statement;
use datafusion_pg_catalog::pg_catalog::context::EmptyContextProvider;
use datafusion_pg_catalog::setup_pg_catalog;
use datafusion_pg_catalog::sql::PostgresCompatibilityParser;

use super::keys::{self, Key};
use super::settings::Settings;
use super::values::wire_type;
use crate::application::catalog::{Member, HOME};
use crate::application::engine::message;
use crate::domain::types::{ColType, Table};

pub struct Catalog {
    ctx: SessionContext,
    parser: PostgresCompatibilityParser,
    /// What it was made of, to know when it is old.
    members: Vec<Arc<Member>>,
}

impl Catalog {
    pub async fn new(members: Vec<Arc<Member>>, user: &str, settings: Arc<Settings>) -> Result<Self, String> {
        let config = SessionConfig::new()
            .with_information_schema(false)
            .with_default_catalog_and_schema(HOME, "public")
            .with_create_default_catalog_and_schema(false)
            .with_target_partitions(1);
        let ctx = SessionContext::new_with_config(config);
        let home = Arc::new(MemoryCatalogProvider::new());
        let add = |name: &str, tables: Vec<(String, Arc<dyn TableProvider>)>| -> Result<()> {
            let schema = MemorySchemaProvider::new();
            for (name, table) in tables {
                schema.register_table(name, table)?;
            }
            home.register_schema(name, Arc::new(schema)).map(|_| ())
        };
        let mut keys = vec![];
        let mut build = || -> Result<()> {
            add("public", vec![])?;
            let mut shown: Vec<(String, Vec<&Arc<Table>>)> = vec![];
            for member in &members {
                let usual = member.default_schema();
                shown.push((member.name.clone(), vec![]));
                for table in member.tables.iter().flatten() {
                    let name = match table.schema == usual {
                        true => member.name.clone(),
                        false => format!("{}.{}", member.name, table.schema),
                    };
                    match shown.iter_mut().find(|(n, _)| *n == name) {
                        Some((_, tables)) => tables.push(table),
                        None => shown.push((name, vec![table])),
                    }
                }
            }
            for (name, tables) in &shown {
                keys.extend(tables.iter().filter_map(|t| key(name, t)));
                let shape = |t: &&Arc<Table>| (t.name.clone(), Arc::new(Shape::new(t)) as Arc<dyn TableProvider>);
                add(name, tables.iter().map(shape).collect())?;
            }
            ctx.register_catalog(HOME, home.clone());
            setup_pg_catalog(&ctx, HOME, EmptyContextProvider).map_err(|e| *e)?;
            add("information_schema", information(&shown)?)
        };
        build().map_err(message)?;
        for function in functions(user) {
            ctx.register_udf(function);
        }
        let shown = settings.all();
        ctx.register_udf(Setting { settings, signature: Signature::any(1, Volatility::Volatile) }.into());
        keys::complete(&ctx, home.as_ref(), &keys, shown).await.map_err(message)?;
        Ok(Self { ctx, parser: PostgresCompatibilityParser::new(), members })
    }

    pub fn is_of(&self, members: &[Arc<Member>]) -> bool {
        self.members.len() == members.len() && self.members.iter().zip(members).all(|(a, b)| Arc::ptr_eq(a, b))
    }

    pub async fn plan(&self, sql: &str) -> Result<LogicalPlan, String> {
        let mut statements = self.parser.parse(sql).map_err(|e| e.to_string())?;
        let mut statement = statements.pop().ok_or("there is no statement")?;
        keys::translate(&mut statement);
        self.ctx.state().statement_to_plan(Statement::Statement(Box::new(statement))).await.map_err(message)
    }

    pub async fn run(&self, plan: LogicalPlan) -> Result<datafusion::execution::SendableRecordBatchStream, String> {
        let frame = self.ctx.execute_logical_plan(plan).await.map_err(message)?;
        frame.execute_stream().await.map_err(message)
    }
}

fn key(schema: &str, table: &Table) -> Option<Key> {
    let mut columns: Vec<_> =
        table.columns.iter().enumerate().filter_map(|(i, c)| Some((c.pk?, (i + 1, c.name.clone())))).collect();
    columns.sort();
    let columns: Vec<_> = columns.into_iter().map(|(_, column)| column).collect();
    (!columns.is_empty()).then(|| Key { schema: schema.into(), table: table.name.clone(), columns })
}

/// A table that is only there to be listed.
#[derive(Debug)]
struct Shape {
    schema: SchemaRef,
    is_view: bool,
}

impl Shape {
    fn new(table: &Table) -> Self {
        let fields = table.columns.iter().map(|c| Field::new(&c.name, c.ty().arrow(), c.nullable));
        Self { schema: Arc::new(Schema::new(fields.collect::<Vec<_>>())), is_view: table.is_view }
    }
}

#[async_trait]
impl TableProvider for Shape {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        if self.is_view {
            TableType::View
        } else {
            TableType::Base
        }
    }

    async fn scan(&self, _: &dyn Session, _: Option<&[usize]>, _: &[Expr], _: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> {
        // Without rows it would be a wrong answer.
        Err(DataFusionError::Plan("one query can't have both the catalog of PostgreSQL and a table of a source".into()))
    }
}

type Rows = Vec<Vec<Option<String>>>;

/// A table of texts, except for the columns that start with `#`, which are numbers.
fn table(columns: &str, rows: Rows) -> Result<Arc<dyn TableProvider>> {
    let names: Vec<&str> = columns.split_whitespace().collect();
    let mut fields = vec![];
    let mut arrays: Vec<ArrayRef> = vec![];
    for (i, name) in names.iter().enumerate() {
        let cells = rows.iter().map(|row| row.get(i).cloned().flatten());
        match name.strip_prefix('#') {
            Some(name) => {
                fields.push(Field::new(name, DataType::Int32, true));
                arrays.push(Arc::new(cells.map(|c| c.and_then(|c| c.parse::<i32>().ok())).collect::<Int32Array>()));
            }
            None => {
                fields.push(Field::new(*name, DataType::Utf8, true));
                arrays.push(Arc::new(cells.collect::<StringArray>()));
            }
        }
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), arrays)?;
    Ok(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))
}

fn information(shown: &[(String, Vec<&Arc<Table>>)]) -> Result<Vec<(String, Arc<dyn TableProvider>)>> {
    let text = |t: &str| Some(t.to_string());
    let (mut schemata, mut tables, mut columns, mut views) = (vec![], vec![], vec![], vec![]);
    let (mut constraints, mut keys, mut used) = (vec![], vec![], vec![]);
    for schema in ["public", "information_schema", "pg_catalog"] {
        schemata.push(vec![text(HOME), text(schema), text(HOME)]);
    }
    for (schema, all) in shown {
        schemata.push(vec![text(HOME), text(schema), text(HOME)]);
        for t in all {
            let place = [text(HOME), text(schema), text(&t.name)];
            let kind = if t.is_view { "VIEW" } else { "BASE TABLE" };
            tables.push([&place[..], &[text(kind), text(if t.is_view { "NO" } else { "YES" })]].concat());
            if t.is_view {
                views.push([&place[..], &[None, text("NONE"), text("NO")]].concat());
            }
            for (i, c) in t.columns.iter().enumerate() {
                let (name, udt, precision, radix, scale, moment) = described(c.ty());
                let nullable = text(if c.nullable { "YES" } else { "NO" });
                let number = |n: Option<i32>| n.map(|n| n.to_string());
                let rest = [
                    text(&c.name),
                    number(Some(i as i32 + 1)),
                    None,
                    nullable,
                    text(name),
                    None,
                    None,
                    number(precision),
                    number(radix),
                    number(scale),
                    number(moment),
                    text(HOME),
                    text("pg_catalog"),
                    text(&udt),
                    text("NO"),
                    text("NEVER"),
                    text(if t.is_view { "NO" } else { "YES" }),
                ];
                columns.push([&place[..], &rest].concat());
            }
            let mut key: Vec<_> = t.columns.iter().filter_map(|c| Some((c.pk?, &c.name))).collect();
            key.sort();
            if key.is_empty() {
                continue;
            }
            let own = [text(HOME), text(schema), text(&format!("{}_pkey", t.name))];
            constraints.push([&own[..], &place, &[text("PRIMARY KEY"), text("NO"), text("NO")]].concat());
            for (position, name) in key {
                keys.push([&own[..], &place, &[text(name), text(&position.to_string()), None]].concat());
                used.push([&place[..], &[text(name)], &own].concat());
            }
        }
    }
    let place = "table_catalog table_schema table_name";
    let own = "constraint_catalog constraint_schema constraint_name";
    let all = [
        ("schemata", "catalog_name schema_name schema_owner".to_string(), schemata),
        ("tables", format!("{place} table_type is_insertable_into"), tables),
        ("views", format!("{place} view_definition check_option is_updatable"), views),
        (
            "columns",
            format!(
                "{place} column_name #ordinal_position column_default is_nullable data_type #character_maximum_length \
                 #character_octet_length #numeric_precision #numeric_precision_radix #numeric_scale #datetime_precision \
                 udt_catalog udt_schema udt_name is_identity is_generated is_updatable"
            ),
            columns,
        ),
        ("table_constraints", format!("{own} {place} constraint_type is_deferrable initially_deferred"), constraints),
        ("key_column_usage", format!("{own} {place} column_name #ordinal_position #position_in_unique_constraint"), keys),
        ("constraint_column_usage", format!("{place} column_name {own}"), used),
        (
            "referential_constraints",
            format!(
                "{own} unique_constraint_catalog unique_constraint_schema unique_constraint_name match_option update_rule delete_rule"
            ),
            vec![],
        ),
        ("routines", "routine_catalog routine_schema routine_name routine_type data_type".into(), vec![]),
        ("sequences", "sequence_catalog sequence_schema sequence_name data_type".into(), vec![]),
    ];
    all.into_iter().map(|(name, columns, rows)| Ok((name.to_string(), table(&columns, rows)?))).collect()
}

#[allow(clippy::type_complexity)] // only `information` reads it
/// The names of the type, and its precision, in which base, its decimals and those of a moment.
fn described(ty: ColType) -> (&'static str, String, Option<i32>, Option<i32>, Option<i32>, Option<i32>) {
    let udt = wire_type(ty).name().to_string();
    let (name, precision, radix, scale, moment) = match ty {
        ColType::Bool => ("boolean", None, None, None, None),
        ColType::Int16 => ("smallint", Some(16), Some(2), Some(0), None),
        ColType::Int32 => ("integer", Some(32), Some(2), Some(0), None),
        ColType::Int64 => ("bigint", Some(64), Some(2), Some(0), None),
        ColType::Float32 => ("real", Some(24), Some(2), None, None),
        ColType::Float64 => ("double precision", Some(53), Some(2), None, None),
        crate::domain::types::WIDE_DECIMAL => ("numeric", None, Some(10), None, None),
        ColType::Decimal(p, s) => ("numeric", Some(p as i32), Some(10), Some(s as i32), None),
        ColType::Date => ("date", None, None, None, Some(0)),
        ColType::Time => ("time without time zone", None, None, None, Some(6)),
        ColType::Timestamp => ("timestamp without time zone", None, None, None, Some(6)),
        ColType::TimestampTz => ("timestamp with time zone", None, None, None, Some(6)),
        ColType::Text => ("text", None, None, None, None),
        ColType::Binary => ("bytea", None, None, None, None),
    };
    (name, udt, precision, radix, scale, moment)
}

pub fn version() -> String {
    format!("PostgreSQL {} (Trevo {})", super::SERVER_VERSION, env!("CARGO_PKG_VERSION"))
}

/// Functions that always give the same, whatever they are asked.
fn functions(user: &str) -> Vec<ScalarUDF> {
    let text = |t: &str| ScalarValue::Utf8(Some(t.into()));
    let nothing = ScalarValue::Utf8(None);
    let mut all = vec![
        ("version", text(&version())),
        ("current_user", text(user)),
        ("session_user", text(user)),
        ("pg_is_in_recovery", ScalarValue::Boolean(Some(false))),
        ("pg_function_is_visible", ScalarValue::Boolean(Some(true))),
        ("pg_type_is_visible", ScalarValue::Boolean(Some(true))),
        ("pg_operator_is_visible", ScalarValue::Boolean(Some(true))),
        ("pg_collation_is_visible", ScalarValue::Boolean(Some(true))),
        ("to_regtype", ScalarValue::Int32(None)),
        ("pg_my_temp_schema", ScalarValue::Int32(Some(0))),
        ("txid_current", ScalarValue::Int64(Some(1))),
        ("inet_server_port", ScalarValue::Int32(None)),
        ("pg_encoding_max_length", ScalarValue::Int32(Some(4))),
    ];
    for name in [
        "pg_advisory_unlock_all",
        // For what no column here has, such as an identity.
        "json_build_object",
        "obj_description",
        "col_description",
        "shobj_description",
        "pg_get_viewdef",
        "pg_get_functiondef",
        "pg_get_function_result",
        "pg_get_function_arguments",
        "pg_get_function_identity_arguments",
        "pg_get_triggerdef",
        "pg_get_ruledef",
        "pg_get_serial_sequence",
        "pg_tablespace_location",
        "inet_server_addr",
        "inet_client_addr",
    ] {
        all.push((name, nothing.clone()));
    }
    let signature = Signature::one_of(
        vec![datafusion::logical_expr::TypeSignature::Nullary, datafusion::logical_expr::TypeSignature::VariadicAny],
        Volatility::Stable,
    );
    all.into_iter().map(|(name, value)| ScalarUDF::from(Constant { name, value, signature: signature.clone() })).collect()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Constant {
    name: &'static str,
    value: ScalarValue,
    signature: Signature,
}

impl ScalarUDFImpl for Constant {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.value.data_type())
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Scalar(self.value.clone()))
    }
}

/// `current_setting('name')`
#[derive(Debug)]
struct Setting {
    settings: Arc<Settings>,
    signature: Signature,
}

impl PartialEq for Setting {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.settings, &other.settings)
    }
}

impl Eq for Setting {}

impl std::hash::Hash for Setting {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.signature.hash(state);
    }
}

impl ScalarUDFImpl for Setting {
    fn name(&self) -> &str {
        "current_setting"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ColumnarValue::Scalar(name) = &args.args[0] else {
            return Err(DataFusionError::Plan("current_setting needs the name of one setting".into()));
        };
        let value = self.settings.show(&name.to_string()).map_err(DataFusionError::Plan)?;
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(value))))
    }
}
