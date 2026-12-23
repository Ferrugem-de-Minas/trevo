//! Oracle, among others, keeps a boolean in a number with one digit. Writing one
//! there is `1` or `0`, which the planner doesn't do by itself.

use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::execution::context::SessionState;
use datafusion::sql::parser::Statement;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::{self, AssignmentTarget, Expr, ObjectName, SetExpr, TableFactor, TableObject};

use super::native::fold;
use super::syntax;

const ROW: &str = "__trevo_row";

pub async fn as_numbers(state: &SessionState, statement: &mut Statement) {
    let Statement::Statement(statement) = statement else { return };
    match statement.as_mut() {
        ast::Statement::Insert(insert) => {
            let TableObject::TableName(name) = &insert.table else { return };
            let Some(schema) = target(state, name).await else { return };
            let named = insert.columns.iter().filter_map(|c| c.0.last().and_then(|p| p.as_ident()).map(fold));
            let mut columns: Vec<String> = named.collect();
            if columns.is_empty() {
                columns = schema.fields().iter().map(|f| f.name().clone()).collect();
            }
            let digits: Vec<bool> = columns.iter().map(|c| one_digit(&schema, c)).collect();
            if let Some(source) = insert.source.as_mut().filter(|_| digits.contains(&true)) {
                rows(state, source, &digits).await;
            }
        }
        ast::Statement::Update(update) => {
            let TableFactor::Table { name, .. } = &update.table.relation else { return };
            let Some(schema) = target(state, name).await else { return };
            let from = update.table.to_string();
            for set in &mut update.assignments {
                let AssignmentTarget::ColumnName(column) = &set.target else { continue };
                let Some(column) = column.0.last().and_then(|p| p.as_ident()).map(fold) else { continue };
                if one_digit(&schema, &column) && types(state, &format!("select {} from {from}", set.value)).await == [true] {
                    number(&mut set.value);
                }
            }
        }
        _ => {}
    }
}

async fn rows(state: &SessionState, source: &mut ast::Query, digits: &[bool]) {
    if let SetExpr::Values(values) = source.body.as_mut() {
        for row in &mut values.rows {
            for (cell, _) in row.iter_mut().zip(digits).filter(|(_, digit)| **digit) {
                if types(state, &format!("select {cell}")).await == [true] {
                    number(cell);
                }
            }
        }
        return;
    }
    let found = types(state, &source.to_string()).await;
    if found.len() != digits.len() || !found.iter().zip(digits).any(|(flag, digit)| *flag && *digit) {
        return;
    }
    let names: Vec<String> = (0..found.len()).map(|i| format!("c{i}")).collect();
    let one = |(i, name): (usize, &String)| match found[i] && digits[i] {
        true => format!("cast({name} as int) as {name}"),
        false => name.clone(),
    };
    let list: Vec<String> = names.iter().enumerate().map(one).collect();
    if let Ok(query) = syntax::query(&format!("select {} from ({source}) as {ROW}({})", list.join(", "), names.join(", "))) {
        *source = query;
    }
}

fn number(e: &mut Expr) {
    if let Ok(cast) = syntax::expression(&format!("cast({e} as int)")) {
        *e = cast;
    }
}

async fn target(state: &SessionState, name: &ObjectName) -> Option<SchemaRef> {
    let name = object_name_to_table_reference(name.clone(), true).ok()?;
    let table = name.table().to_string();
    let provider = state.schema_for_ref(name).ok()?.table(&table).await.ok()??;
    Some(provider.schema())
}

fn one_digit(schema: &SchemaRef, column: &str) -> bool {
    schema.field_with_name(column).is_ok_and(|f| matches!(f.data_type(), DataType::Decimal128(1, 0)))
}

/// Whether each column of the query is a boolean. Nothing, when it is wrong: the
/// error of the statement as it was written is the one to show.
async fn types(state: &SessionState, sql: &str) -> Vec<bool> {
    let Ok(query) = syntax::query(sql) else { return vec![] };
    let statement = Statement::Statement(Box::new(ast::Statement::Query(Box::new(query))));
    let Ok(plan) = state.statement_to_plan(statement).await else { return vec![] };
    plan.schema().fields().iter().map(|f| *f.data_type() == DataType::Boolean).collect()
}
