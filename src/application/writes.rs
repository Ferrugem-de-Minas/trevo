//! INSERT, UPDATE and DELETE, whose values may come from any source.
//!
//! Each statement is one transaction in the database that is written to. When
//! the database can decide alone which rows to change, it gets the condition.
//! Otherwise Trevo finds the rows, and changes them by primary key, checking
//! that the values it based the change on are still there.

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::catalog::default_table_source::source_as_provider;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{cast, DmlStatement, Expr, LogicalPlan, LogicalPlanBuilder, WriteOp};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::prelude::{col, SessionContext};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast;
use futures::StreamExt;

use super::catalog::RemoteTable;
use super::federation;
use crate::domain::dialect::{Ansi, Dialect};
use crate::domain::literal::storable;
use crate::domain::types::{at, ColType, Column, Filter};
use crate::domain::values::{value, Value};

/// Per INSERT or DELETE statement.
const ROWS: usize = 500;
const BYTES: usize = 1024 * 1024;

fn fail<T>(message: impl Into<String>) -> Result<T> {
    Err(DataFusionError::Plan(message.into()))
}

/// The columns an INSERT names. The plan can't tell a column left out, which
/// takes its default value, from one that was given NULL.
pub fn named_columns(statement: &Statement) -> Result<Option<Vec<String>>> {
    let Statement::Statement(statement) = statement else { return Ok(None) };
    match statement.as_ref() {
        ast::Statement::Insert(insert) => {
            if insert.on.is_some() || insert.returning.is_some() || insert.ignore || insert.or.is_some() || insert.replace_into {
                return fail("only a plain INSERT is supported; for the rest, send it to the source with EXECUTE ON");
            }
            let names = insert.columns.iter().map(|c| match c.0.last().and_then(|p| p.as_ident()) {
                Some(i) if i.quote_style.is_none() => Ok(i.value.to_lowercase()),
                Some(i) => Ok(i.value.clone()),
                None => fail("invalid column name in INSERT"),
            });
            names.collect::<Result<Vec<_>>>().map(Some)
        }
        ast::Statement::Update(update) if update.returning.is_some() => fail("RETURNING is not supported"),
        ast::Statement::Delete(d)
            if d.returning.is_some() || d.using.is_some() || !d.order_by.is_empty() || d.limit.is_some() =>
        {
            fail("only DELETE FROM table WHERE condition is supported")
        }
        _ => Ok(None),
    }
}

/// DataFusion doesn't plan `UPDATE t SET ... FROM u`, but does plan
/// `UPDATE t CROSS JOIN u SET ...`, which means the same.
pub fn prepare(statement: &mut Statement) {
    let Statement::Statement(statement) = statement else { return };
    let ast::Statement::Update(update) = statement.as_mut() else { return };
    let Some(ast::UpdateTableFromKind::BeforeSet(from) | ast::UpdateTableFromKind::AfterSet(from)) = update.from.take() else {
        return;
    };
    for source in from {
        let join_operator = ast::JoinOperator::CrossJoin(ast::JoinConstraint::None);
        update.table.joins.push(ast::Join { relation: source.relation, global: false, join_operator });
        update.table.joins.extend(source.joins);
    }
}

/// Runs the statement and tells how many rows it changed.
pub async fn write(ctx: &SessionContext, dml: &DmlStatement, named: Option<Vec<String>>) -> Result<u64> {
    let provider = source_as_provider(&dml.target)?;
    let Some(table) = provider.downcast_ref::<RemoteTable>().filter(|t| t.table.is_some()) else {
        return fail(format!("{} is not a table of a source", dml.table_name));
    };
    if !table.writable {
        return fail(format!(
            "source {} is read-only; to allow changes, set writable = true for it in the configuration",
            table.origin
        ));
    }
    if table.source.dialect() == Dialect::Cassandra {
        return fail(
            "Cassandra has no transactions, so Trevo can't save a statement whole or not at all; send it with EXECUTE ON",
        );
    }
    match &dml.op {
        WriteOp::Insert(InsertOp::Append) => insert(ctx, table, &dml.input, named.unwrap_or_default()).await,
        WriteOp::Delete => delete(ctx, table, dml).await,
        WriteOp::Update => update(ctx, table, dml).await,
        _ => fail("this kind of write is not supported; send it to the source with EXECUTE ON"),
    }
}

fn remote(table: &RemoteTable) -> impl Fn(String) -> DataFusionError + '_ {
    |e| DataFusionError::Execution(format!("source {}: {e}", table.origin))
}

async fn rows(ctx: &SessionContext, plan: LogicalPlan) -> Result<SendableRecordBatchStream> {
    ctx.execute_logical_plan(plan).await?.execute_stream().await
}

/// The values as the columns of the table keep them. Usually they already come like this.
fn fitted(batch: RecordBatch, columns: &[(usize, &Column)]) -> Result<RecordBatch> {
    let mut arrays = batch.columns().to_vec();
    for (at, column) in columns {
        let ty = column.ty().arrow();
        if *arrays[*at].data_type() != ty {
            // Never NULL for what doesn't fit.
            let how = CastOptions { safe: false, ..Default::default() };
            arrays[*at] = cast_with_options(&arrays[*at], &ty, &how)
                .map_err(|e| DataFusionError::Execution(format!("column {}: {e}", column.name)))?;
        }
    }
    let schema = batch.schema();
    let fields = schema.fields().iter().zip(&arrays).map(|(f, a)| Field::new(f.name(), a.data_type().clone(), true));
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(Arc::new(Schema::new(fields.collect::<Vec<_>>())), arrays, &options)?)
}

fn cell(batch: &RecordBatch, i: usize, row: usize, column: &Column, dialect: Dialect) -> Result<String> {
    let found = value(batch.column(i).as_ref(), row, column.ty());
    stored(&found, column, dialect).map_err(|e| DataFusionError::Execution(format!("column {}: {e}", column.name)))
}

/// The value as a constant that the column takes.
fn stored(found: &Value, column: &Column, dialect: Dialect) -> std::result::Result<String, String> {
    let sql = storable(found, column.ty(), dialect)?;
    let native = column.native.to_lowercase();
    if let (Value::Int(v), Dialect::Clickhouse) = (found, dialect) {
        // The short types would turn what doesn't fit into another date.
        let inner = native.trim_start_matches("lowcardinality(").trim_start_matches("nullable(");
        let days = |last: i64| (0..=last).contains(v);
        let (fits, made) = match inner {
            t if t.starts_with("datetime64") || t.starts_with("date32") => (true, sql.clone()),
            t if t.starts_with("datetime") => (days(u32::MAX as i64 * 1_000_000 + 999_999), format!("toDateTime({sql})")),
            t if t.starts_with("date") => (days(u16::MAX as i64), format!("toDate({sql})")),
            _ => (true, sql.clone()),
        };
        return if fits { Ok(made) } else { Err(format!("the date doesn't fit in a {}", column.native)) };
    }
    // A constant of bytes is a text for Db2, that these types don't take.
    Ok(match (found, dialect) {
        (Value::Bytes(_), Dialect::Ansi(Ansi::Db2)) if native.contains("blob") => format!("blob({sql})"),
        (Value::Bytes(_), Dialect::Ansi(Ansi::Db2)) if native.contains("binary") => format!("varbinary({sql})"),
        _ => sql,
    })
}

async fn insert(ctx: &SessionContext, table: &RemoteTable, input: &Arc<LogicalPlan>, named: Vec<String>) -> Result<u64> {
    let q = table.source.dialect();
    let picked: Vec<usize> =
        (0..table.columns.len()).filter(|i| named.is_empty() || named.contains(&table.columns[*i].name)).collect();
    let wanted: Vec<(usize, &Column)> = picked.iter().map(|i| (*i, &table.columns[*i])).collect();
    let names: Vec<_> = picked.iter().map(|i| table.columns[*i].quoted(q)).collect();
    let head = format!("INSERT INTO {} ({}) VALUES ", table.from, names.join(", "));
    let mut source = rows(ctx, input.as_ref().clone()).await?;
    // SQLite can't be written to while another connection reads it.
    let mut early = vec![];
    if q == Dialect::Sqlite {
        while let Some(batch) = source.next().await {
            early.push(Ok(batch?));
        }
    }
    let mut batches = futures::stream::iter(early).chain(source);
    let mut writer = table.source.begin().await.map_err(remote(table))?;
    let (mut statement, mut pending, mut total) = (head.clone(), 0, 0u64);
    while let Some(batch) = batches.next().await {
        // An error here drops the writer, which undoes everything.
        let batch = fitted(batch?, &wanted)?;
        for row in 0..batch.num_rows() {
            let cells = picked.iter().map(|i| cell(&batch, *i, row, &table.columns[*i], q));
            let cells = cells.collect::<Result<Vec<_>>>()?.join(", ");
            statement.push_str(&format!("{}({cells})", if pending == 0 { "" } else { ", " }));
            pending += 1;
            total += 1;
            if pending == ROWS || statement.len() > BYTES || !q.many_rows_per_insert() {
                writer.execute(&statement).await.map_err(remote(table))?;
                statement.truncate(head.len());
                pending = 0;
            }
        }
    }
    if pending > 0 {
        writer.execute(&statement).await.map_err(remote(table))?;
    }
    writer.commit().await.map_err(remote(table))?;
    Ok(total)
}

/// ClickHouse doesn't tell how many rows a DELETE or an UPDATE changed.
async fn count_first(ctx: &SessionContext, input: &LogicalPlan, q: Dialect) -> Result<Option<u64>> {
    if q != Dialect::Clickhouse {
        return Ok(None);
    }
    count(ctx, input).await.map(Some)
}

async fn count(ctx: &SessionContext, input: &LogicalPlan) -> Result<u64> {
    let mut total = 0;
    let mut found = rows(ctx, input.clone()).await?;
    while let Some(batch) = found.next().await {
        total += batch?.num_rows() as u64;
    }
    Ok(total)
}

/// The condition in the SQL of the database, when it can decide alone. Empty for every row.
fn alone(ctx: &SessionContext, input: &LogicalPlan) -> Result<Option<String>> {
    let plan = ctx.state().optimize(input)?;
    Ok(federation::conditions(&plan).map(|c| if c.is_empty() { c } else { format!(" WHERE {c}") }))
}

fn key(table: &RemoteTable) -> Result<Vec<usize>> {
    let mut key: Vec<usize> = (0..table.columns.len()).filter(|i| table.columns[*i].pk.is_some()).collect();
    key.sort_by_key(|i| table.columns[*i].pk);
    if key.is_empty() || key.iter().any(|i| table.columns[*i].map.filter == Filter::No) {
        return fail(format!(
            "{} has no primary key that Trevo can use, so the database would have to run this condition alone, and it can't; \
             use a simpler condition or EXECUTE ON {}",
            table.from, table.origin
        ));
    }
    Ok(key)
}

fn matches(batch: &RecordBatch, at_: usize, row: usize, c: &Column, q: Dialect) -> Result<String> {
    let name = c.quoted(q);
    let sql = match &c.map.filter {
        Filter::Expr(sql) | Filter::Uuid(sql) => at(sql, &name),
        Filter::No => name.clone(),
    };
    Ok(match value(batch.column(at_).as_ref(), row, c.ty()) {
        Value::Null => format!("{name} IS NULL"),
        _ => format!("{sql} = {}", cell(batch, at_, row, c, q)?),
    })
}

async fn delete(ctx: &SessionContext, table: &RemoteTable, dml: &DmlStatement) -> Result<u64> {
    let q = table.source.dialect();
    if let Some(condition) = alone(ctx, &dml.input)? {
        let counted_before = count_first(ctx, &dml.input, q).await?;
        let mut writer = table.source.begin().await.map_err(remote(table))?;
        let counted = writer.execute(&q.delete(&table.from, &condition)).await.map_err(remote(table))?;
        writer.commit().await.map_err(remote(table))?;
        return Ok(counted_before.unwrap_or(counted));
    }
    let key = key(table)?;
    let picked: Vec<Expr> = key.iter().map(|i| of(&dml.table_name.clone(), &table.columns[*i].name)).collect();
    let plan = LogicalPlanBuilder::from(dml.input.as_ref().clone()).project(picked)?.build()?;
    let mut conditions = vec![];
    let mut found = rows(ctx, plan).await?;
    while let Some(batch) = found.next().await {
        let batch = batch?;
        for row in 0..batch.num_rows() {
            let parts = key.iter().enumerate().map(|(n, i)| matches(&batch, n, row, &table.columns[*i], q));
            conditions.push(format!("({})", parts.collect::<Result<Vec<_>>>()?.join(" AND ")));
        }
    }
    if conditions.is_empty() {
        return Ok(0);
    }
    let mut writer = table.source.begin().await.map_err(remote(table))?;
    let mut total = 0;
    for chunk in conditions.chunks(ROWS) {
        let sql = format!("DELETE FROM {} WHERE {}", table.from, chunk.join(" OR "));
        total += writer.execute(&sql).await.map_err(remote(table))?;
    }
    writer.commit().await.map_err(remote(table))?;
    Ok(total)
}

fn of(table: &datafusion::common::TableReference, name: &str) -> Expr {
    col(datafusion::common::Column::new(Some(table.clone()), name))
}

async fn update(ctx: &SessionContext, table: &RemoteTable, dml: &DmlStatement) -> Result<u64> {
    let q = table.source.dialect();
    let LogicalPlan::Projection(projection) = dml.input.as_ref() else {
        return fail("unexpected plan for UPDATE");
    };
    // The plan gives a new value for each column: itself, when it doesn't change.
    let mut target = dml.table_name.clone();
    let mut changed = vec![];
    for (i, e) in projection.expr.iter().enumerate() {
        let plain = if let Expr::Alias(a) = e { a.expr.as_ref() } else { e };
        match plain {
            Expr::Column(c) if c.name == table.columns[i].name && !assigned_itself(c, &dml.table_name, &projection.input) => {
                target = c.relation.clone().unwrap_or(target);
            }
            // So that a parameter knows that the column wants an instant.
            _ if table.columns[i].ty() == ColType::TimestampTz => {
                changed.push((i, cast(plain.clone(), ColType::TimestampTz.arrow())));
            }
            _ => changed.push((i, plain.clone())),
        }
    }
    if changed.is_empty() {
        // Every column keeps its value, but the rows were still found.
        return count(ctx, &projection.input).await;
    }
    // Constants only: the database does everything.
    let plan = ctx.state().optimize(
        &LogicalPlanBuilder::from(projection.input.as_ref().clone())
            .project(changed.iter().map(|(i, e)| e.clone().alias(format!("v{i}"))).collect::<Vec<_>>())?
            .build()?,
    )?;
    if let Some(constants) = constants(&plan, changed.len()) {
        if let Some(condition) = alone(ctx, &projection.input)? {
            let mut set = vec![];
            for ((i, _), v) in changed.iter().zip(&constants) {
                let c = &table.columns[*i];
                let array = v.cast_to(&c.ty().arrow())?.to_array()?;
                let sql = stored(&value(array.as_ref(), 0, c.ty()), c, q)
                    .map_err(|e| DataFusionError::Execution(format!("column {}: {e}", c.name)))?;
                set.push(format!("{} = {sql}", c.quoted(q)));
            }
            let sql = q.update(&table.from, &set.join(", "), &condition);
            let counted_before = count_first(ctx, &projection.input, q).await?;
            let mut writer = table.source.begin().await.map_err(remote(table))?;
            let counted = writer.execute(&sql).await.map_err(remote(table))?;
            writer.commit().await.map_err(remote(table))?;
            return Ok(counted_before.unwrap_or(counted));
        }
    }
    let key = key(table)?;
    // The columns of the table that the new values were calculated from.
    let mut read = BTreeSet::new();
    for (_, e) in &changed {
        for c in e.column_refs() {
            let ours = c.relation.as_ref().is_none_or(|r| *r == target);
            if let Some(i) = table.columns.iter().position(|t| ours && t.name == c.name) {
                if table.columns[i].map.filter != Filter::No && !key.contains(&i) {
                    read.insert(i);
                }
            }
        }
    }
    let read: Vec<usize> = read.into_iter().collect();
    let mut picked: Vec<Expr> = vec![];
    for (n, i) in key.iter().chain(&read).enumerate() {
        picked.push(of(&target, &table.columns[*i].name).alias(format!("w{n}")));
    }
    picked.extend(changed.iter().map(|(i, e)| e.clone().alias(format!("v{i}"))));
    let plan = LogicalPlanBuilder::from(projection.input.as_ref().clone()).project(picked)?.build()?;
    let first = key.len() + read.len();
    let given: Vec<(usize, &Column)> = changed.iter().enumerate().map(|(n, (i, _))| (first + n, &table.columns[*i])).collect();
    let mut statements = vec![];
    let mut seen = BTreeSet::new();
    let mut found = rows(ctx, plan).await?;
    while let Some(batch) = found.next().await {
        let batch = fitted(batch?, &given)?;
        for row in 0..batch.num_rows() {
            let parts = |range: &[usize], from: usize| {
                let parts = range.iter().enumerate().map(|(n, i)| matches(&batch, from + n, row, &table.columns[*i], q));
                parts.collect::<Result<Vec<_>>>()
            };
            let mut wanted = parts(&key, 0)?;
            if !seen.insert(wanted.join(" AND ")) {
                return fail("the UPDATE finds more than one new value for the same row");
            }
            wanted.extend(parts(&read, key.len())?);
            let mut set = vec![];
            for (n, (i, _)) in changed.iter().enumerate() {
                let c = &table.columns[*i];
                set.push(format!("{} = {}", c.quoted(q), cell(&batch, key.len() + read.len() + n, row, c, q)?));
            }
            statements.push(q.update(&table.from, &set.join(", "), &format!(" WHERE {}", wanted.join(" AND "))));
        }
    }
    if statements.is_empty() {
        return Ok(0);
    }
    let mut writer = table.source.begin().await.map_err(remote(table))?;
    for sql in &statements {
        if writer.execute(sql).await.map_err(remote(table))? != 1 {
            return Err(DataFusionError::Execution(format!(
                "source {}: a row changed while the UPDATE was running, so nothing was updated; run it again",
                table.origin
            )));
        }
    }
    writer.commit().await.map_err(remote(table))?;
    Ok(statements.len() as u64)
}

/// `SET a = b.a FROM b`: a column with the same name, but of another table.
fn assigned_itself(
    c: &datafusion::common::Column,
    target: &datafusion::common::TableReference,
    input: &Arc<LogicalPlan>,
) -> bool {
    let mut first = None;
    // The target is the leftmost relation of the FROM.
    let mut plan = input.as_ref();
    loop {
        match plan {
            LogicalPlan::SubqueryAlias(a) => first = first.or(Some(a.alias.clone())),
            LogicalPlan::TableScan(s) => first = first.or(Some(s.table_name.clone())),
            _ => {}
        }
        match plan.inputs().first() {
            Some(next) => plan = next,
            None => break,
        }
    }
    let target = first.unwrap_or_else(|| target.clone());
    c.relation.as_ref().is_some_and(|r| *r != target)
}

fn constants(plan: &LogicalPlan, count: usize) -> Option<Vec<datafusion::common::ScalarValue>> {
    let LogicalPlan::Projection(p) = plan else { return None };
    let values: Vec<_> = p
        .expr
        .iter()
        .filter_map(|e| match e {
            Expr::Alias(a) => a.expr.as_literal().cloned(),
            Expr::Literal(v, _) => Some(v.clone()),
            _ => None,
        })
        .collect();
    (values.len() == count).then_some(values)
}
