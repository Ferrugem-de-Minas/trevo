//! `INSERT ... ON CONFLICT` and `RETURNING`, which not every database has. Trevo does
//! them by primary key: it finds out which rows are already there, changes those, inserts
//! the others, and reads the rows again before the end of the transaction.

use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, Assignment, ConflictTarget, Expr, FromTable, Ident, OnConflictAction, OnInsert, SelectItem, TableFactor, TableObject,
};

use super::catalog::{Members, RemoteTable, HOME, KEPT};
use super::kept::Keeping;
use super::native::fold;
use super::writes::{self, Inserted};
use super::{flags, labels, syntax};
use crate::domain::types::Column;
use crate::domain::values::{value, Value};

/// What each column of the new rows is called, next to those of the table.
const NEW: &str = "__trevo_new_";
/// In the schema of the rows that a change gave.
pub const CHANGED: &str = "trevo.changed";
/// The new rows.
const ROWS: &str = "__trevo_rows";

fn fail<T>(message: impl Into<String>) -> Result<T> {
    Err(DataFusionError::Plan(message.into()))
}

/// What a statement asks for that isn't the plain change.
pub struct Extra {
    conflict: Option<Conflict>,
    returning: Option<Vec<SelectItem>>,
    /// How the statement calls its table.
    alias: Ident,
}

struct Conflict {
    /// Nothing for any conflict.
    columns: Option<Vec<String>>,
    /// Nothing for DO NOTHING.
    update: Option<(Vec<Assignment>, Option<Expr>)>,
}

impl Extra {
    pub fn gives_rows(&self) -> bool {
        self.returning.is_some()
    }
}

/// The table that a change names, as it was written.
fn changed(statement: &Statement) -> String {
    let Statement::Statement(statement) = statement else { return String::new() };
    let of_factor = |factor: &TableFactor| match factor {
        TableFactor::Table { name, .. } => name.to_string(),
        _ => String::new(),
    };
    match statement.as_ref() {
        ast::Statement::Insert(insert) => insert.table.to_string(),
        ast::Statement::Update(update) => of_factor(&update.table.relation),
        ast::Statement::Delete(delete) => {
            let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) = &delete.from;
            from.first().map_or(String::new(), |t| of_factor(&t.relation))
        }
        _ => String::new(),
    }
}

/// Queries that aren't meant to run, only to be planned: they have the types of the parameters
/// in ON CONFLICT, and the columns that RETURNING gives. `statement` no longer has the `extra`.
pub struct Outline {
    pub conflict: Option<String>,
    pub returning: Option<String>,
}

pub fn outline(statement: &Statement, extra: &Extra) -> Outline {
    let (table, alias) = (changed(statement), &extra.alias);
    let own = |e: &Expr| {
        let mut e = e.clone();
        let _ = ast::visit_expressions_mut(&mut e, |e| {
            if let Expr::CompoundIdentifier(path) = e {
                if path.len() == 2 && fold(&path[0]) == "excluded" {
                    path[0] = alias.clone();
                }
            }
            ControlFlow::<()>::Continue(())
        });
        e.to_string()
    };
    let update = extra.conflict.as_ref().and_then(|c| c.update.as_ref());
    let conflict = update.map(|(assignments, condition)| {
        let set: Vec<String> = assignments.iter().map(|a| format!("{} = {}", a.target, own(&a.value))).collect();
        let condition = condition.as_ref().map(|c| format!(" WHERE {}", own(c))).unwrap_or_default();
        format!("UPDATE {table} AS {alias} SET {}{condition}", set.join(", "))
    });
    let returning = extra.returning.as_ref().map(|list| {
        let list: Vec<String> = list.iter().map(SelectItem::to_string).collect();
        format!("SELECT {} FROM {table} AS {alias}", list.join(", "))
    });
    Outline { conflict, returning }
}

/// Takes it out of the statement. Nothing when there isn't any.
pub fn extra(statement: &mut Statement) -> Result<Option<Extra>> {
    let Statement::Statement(statement) = statement else { return Ok(None) };
    let last = |name: &ast::ObjectName| name.0.last().and_then(|p| p.as_ident()).cloned();
    let of_factor = |factor: &TableFactor| match factor {
        TableFactor::Table { alias: Some(alias), .. } => Some(alias.name.clone()),
        TableFactor::Table { name, .. } => last(name),
        _ => None,
    };
    let (conflict, returning, alias) = match statement.as_mut() {
        ast::Statement::Insert(insert) => {
            let named = insert.table_alias.take().map(|a| a.alias);
            let alias = named.or_else(|| match &insert.table {
                TableObject::TableName(name) => last(name),
                _ => None,
            });
            (insert.on.take().map(conflict).transpose()?, insert.returning.take(), alias)
        }
        ast::Statement::Update(update) => {
            let star = |item: &SelectItem| matches!(item, SelectItem::Wildcard(_));
            let joined = update.from.is_some() || !update.table.joins.is_empty();
            if joined && update.returning.iter().flatten().any(star) {
                return fail("after UPDATE ... FROM, RETURNING * isn't supported; write the columns of the table that changes");
            }
            (None, update.returning.take(), of_factor(&update.table.relation))
        }
        ast::Statement::Delete(delete) => {
            let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) = &delete.from;
            (None, delete.returning.take(), from.first().and_then(|t| of_factor(&t.relation)))
        }
        _ => return Ok(None),
    };
    if conflict.is_none() && returning.is_none() {
        return Ok(None);
    }
    let Some(alias) = alias else { return fail("the statement has no table to change") };
    Ok(Some(Extra { conflict, returning, alias }))
}

fn conflict(on: OnInsert) -> Result<Conflict> {
    match on {
        OnInsert::OnConflict(on) => {
            let columns = match on.conflict_target {
                None => None,
                Some(ConflictTarget::Columns(columns)) => Some(columns.iter().map(fold).collect()),
                Some(ConflictTarget::OnConstraint(_)) => {
                    return fail("ON CONFLICT ON CONSTRAINT isn't supported; write the columns of the primary key")
                }
            };
            let update = match on.action {
                OnConflictAction::DoNothing => None,
                OnConflictAction::DoUpdate(_) if columns.is_none() => {
                    return fail("ON CONFLICT DO UPDATE needs the columns of the primary key, as in ON CONFLICT (id)")
                }
                OnConflictAction::DoUpdate(update) => Some((update.assignments, update.selection)),
            };
            Ok(Conflict { columns, update })
        }
        // As MySQL writes it.
        OnInsert::DuplicateKeyUpdate(mut assignments) => {
            for a in &mut assignments {
                let _ = ast::visit_expressions_mut(&mut a.value, |e| {
                    if let Some(column) = values_of(e) {
                        *e = Expr::CompoundIdentifier(vec![Ident::new("excluded"), column]);
                    }
                    ControlFlow::<()>::Continue(())
                });
            }
            Ok(Conflict { columns: None, update: Some((assignments, None)) })
        }
        _ => fail("this INSERT isn't supported; send it to the source with EXECUTE ON"),
    }
}

/// `VALUES(column)`: what the row would have.
fn values_of(e: &Expr) -> Option<Ident> {
    let Expr::Function(f) = e else { return None };
    let ast::FunctionArguments::List(list) = &f.args else { return None };
    match &list.args[..] {
        [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(Expr::Identifier(column)))]
            if f.name.to_string().eq_ignore_ascii_case("values") =>
        {
            Some(column.clone())
        }
        _ => None,
    }
}

/// A table that only this statement sees.
struct Aside<'a> {
    members: &'a Members,
    name: String,
}

impl<'a> Aside<'a> {
    fn new(members: &'a Members, columns: Vec<Column>, batches: &[RecordBatch]) -> Result<Self> {
        static MADE: AtomicUsize = AtomicUsize::new(0);
        let name = format!("__trevo_aside_{}", MADE.fetch_add(1, Ordering::Relaxed));
        let wrong = DataFusionError::Execution;
        let mut keeping = Keeping::new(columns).map_err(wrong)?;
        for batch in batches {
            keeping.push(batch).map_err(wrong)?;
        }
        members.keep(&name, keeping.finish().map_err(wrong)?);
        Ok(Aside { members, name })
    }

    fn sql(&self) -> String {
        format!("{HOME}.{KEPT}.{}", self.name)
    }
}

impl Drop for Aside<'_> {
    fn drop(&mut self) {
        self.members.drop_kept(&self.name);
    }
}

pub enum Done {
    Changed(u64),
    Rows(SendableRecordBatchStream),
}

pub struct Run<'a> {
    pub ctx: &'a SessionContext,
    pub members: &'a Members,
    pub params: Vec<ScalarValue>,
}

impl Run<'_> {
    async fn plan(&self, mut statement: Statement) -> Result<LogicalPlan> {
        labels::mark(&mut statement);
        writes::prepare(&mut statement);
        flags::as_numbers(&self.ctx.state(), &mut statement).await;
        let plan = self.ctx.state().statement_to_plan(statement).await?;
        match self.params.is_empty() {
            true => Ok(plan),
            false => plan.with_param_values(self.params.clone()),
        }
    }

    async fn sql(&self, sql: &str) -> Result<LogicalPlan> {
        self.plan(syntax::statement(sql).map_err(DataFusionError::Plan)?).await
    }

    /// `statement` no longer has the `extra`.
    pub async fn statement(&self, statement: Statement, extra: Extra, named: Option<Vec<String>>) -> Result<Done> {
        let table = match &statement {
            Statement::Statement(s) => match s.as_ref() {
                ast::Statement::Insert(insert) => insert.table.to_string(),
                _ => String::new(),
            },
            _ => String::new(),
        };
        let plan = self.plan(statement).await?;
        let LogicalPlan::Dml(dml) = &plan else { return fail("unexpected plan for a change") };
        let provider = writes::target(dml)?;
        let target = provider.downcast_ref::<RemoteTable>().expect("the target is one");
        let done = match &extra.conflict {
            Some(conflict) => {
                let given = writes::given(self.ctx, target, &dml.input, &named.unwrap_or_default()).await?;
                self.upsert(target, &table, given, conflict, &extra).await?
            }
            None => writes::write_and_read(self.ctx, dml, named).await?,
        };
        let Some(returning) = &extra.returning else { return done.commit().await.map(Done::Changed) };
        let aside = Aside::new(self.members, target.columns.to_vec(), &done.rows)?;
        let list: Vec<String> = returning.iter().map(SelectItem::to_string).collect();
        let plan = self.sql(&format!("SELECT {} FROM {} AS {}", list.join(", "), aside.sql(), extra.alias)).await?;
        // It would see the change, which it doesn't outside a transaction.
        if target.source.in_transaction() && writes::reads(&plan, &target.origin)? {
            return fail(format!("inside a transaction, RETURNING can't have a query over {}", target.origin));
        }
        let found = self.ctx.execute_logical_plan(plan).await?;
        let mut schema = found.schema().as_arrow().clone();
        schema.metadata.insert(CHANGED.to_string(), String::new());
        let schema = Arc::new(schema);
        // An error in the list of RETURNING undoes the change too.
        let batches = found.collect().await?;
        done.commit().await?;
        let batches = futures::stream::iter(batches.into_iter().map(Ok));
        Ok(Done::Rows(Box::pin(RecordBatchStreamAdapter::new(schema, batches))))
    }

    async fn upsert(
        &self,
        target: &RemoteTable,
        table: &str,
        given: Inserted,
        conflict: &Conflict,
        extra: &Extra,
    ) -> Result<writes::Done> {
        let key = writes::key(target)?;
        let names: BTreeSet<&String> = key.iter().map(|i| &target.columns[*i].name).collect();
        if conflict.columns.as_ref().is_some_and(|c| c.iter().collect::<BTreeSet<_>>() != names) {
            let names: Vec<&str> = names.iter().map(|n| n.as_str()).collect();
            return fail(format!("ON CONFLICT only works with the primary key, which is ({})", names.join(", ")));
        }
        let given = without_repeated(target, given, &key, conflict.update.is_some())?;
        if !key.iter().all(|i| given.picked.contains(i)) {
            // The database chooses the key, so every row is new.
            return writes::upsert(self.ctx, target, given, None, extra.gives_rows()).await;
        }
        let renamed = given.picked.iter().map(|i| {
            let c = &target.columns[*i];
            Column { name: format!("{NEW}{}", c.name), pk: None, ..c.clone() }
        });
        let aside = Aside::new(self.members, renamed.collect(), &given.batches)?;
        let quoted = |name: &str| Ident::with_quote('"', name).to_string();
        let same = |owner: &str| {
            let one = |i: &usize| {
                let name = &target.columns[*i].name;
                format!("{owner}.{} = {ROWS}.{}", quoted(name), quoted(&format!("{NEW}{name}")))
            };
            key.iter().map(one).collect::<Vec<_>>().join(" AND ")
        };
        let missing = format!(
            "SELECT * FROM {} AS {ROWS} WHERE NOT EXISTS (SELECT 1 FROM {table} AS __trevo_old WHERE {})",
            aside.sql(),
            same("__trevo_old")
        );
        let plan = self.sql(&missing).await?;
        let batches = self.ctx.execute_logical_plan(plan).await?.collect().await?;
        let new = Inserted { picked: given.picked.clone(), batches };
        let update = match &conflict.update {
            Some((assignments, condition)) => {
                let picked: Vec<&str> = given.picked.iter().map(|i| target.columns[*i].name.as_str()).collect();
                let assignments = assignments.iter().map(|a| Ok(format!("{} = {}", a.target, excluded(&a.value, &picked)?)));
                let mut wanted = same(&extra.alias.to_string());
                if let Some(condition) = condition {
                    wanted.push_str(&format!(" AND ({})", excluded(condition, &picked)?));
                }
                let set = assignments.collect::<Result<Vec<_>>>()?.join(", ");
                let sql = format!("UPDATE {table} AS {} SET {set} FROM {} AS {ROWS} WHERE {wanted}", extra.alias, aside.sql());
                Some(self.sql(&sql).await?)
            }
            None => None,
        };
        let update = match &update {
            Some(LogicalPlan::Dml(dml)) => Some(dml),
            Some(_) => return fail("unexpected plan for ON CONFLICT DO UPDATE"),
            None => None,
        };
        writes::upsert(self.ctx, target, new, update, extra.gives_rows()).await
    }
}

/// `excluded.total` is the value of the row that didn't go in.
fn excluded(e: &Expr, picked: &[&str]) -> Result<Expr> {
    let mut e = e.clone();
    let found = ast::visit_expressions_mut(&mut e, |e| {
        if let Expr::CompoundIdentifier(path) = e {
            if let [owner, column] = &path[..] {
                if fold(owner) == "excluded" {
                    let column = fold(column);
                    if !picked.contains(&column.as_str()) {
                        return ControlFlow::Break(column);
                    }
                    *e = Expr::CompoundIdentifier(vec![Ident::new(ROWS), Ident::with_quote('"', format!("{NEW}{column}"))]);
                }
            }
        }
        ControlFlow::Continue(())
    });
    match found {
        ControlFlow::Break(column) => fail(format!("excluded.{column}: the INSERT has no such column")),
        ControlFlow::Continue(()) => Ok(e),
    }
}

/// The first of the rows with the same key. Changing one twice is an error, as in PostgreSQL,
/// because nobody can say which of them comes last.
fn without_repeated(target: &RemoteTable, given: Inserted, key: &[usize], updates: bool) -> Result<Inserted> {
    let Some(places) = key.iter().map(|i| given.picked.iter().position(|p| p == i)).collect::<Option<Vec<_>>>() else {
        return Ok(given);
    };
    let mut seen = BTreeSet::new();
    let mut batches = vec![];
    for batch in given.batches {
        let mut keep = vec![];
        for row in 0..batch.num_rows() {
            let cells: Vec<Value> =
                places.iter().zip(key).map(|(n, i)| value(batch.column(*n).as_ref(), row, target.columns[*i].ty())).collect();
            let fresh = cells.contains(&Value::Null) || seen.insert(format!("{cells:?}"));
            if !fresh && updates {
                return fail("ON CONFLICT DO UPDATE can't change the same row twice: two of the new rows have the same key");
            }
            keep.push(fresh);
        }
        batches.push(datafusion::arrow::compute::filter_record_batch(&batch, &keep.into())?);
    }
    Ok(Inserted { picked: given.picked, batches })
}
