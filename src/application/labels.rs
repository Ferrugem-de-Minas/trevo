//! Columns with the same name in one SELECT, as in `select count(*), count(*)`
//! or `select a.id, a.id`. The planner wants every name to be different, so the
//! repeated ones get a mark, which the result and the errors no longer have.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{self, Expr, Ident, SelectItem, SetExpr, VisitMut, VisitorMut};
use futures::StreamExt;

use super::native::fold;
use super::syntax;
use crate::domain::types::ColType;

const MARK: &str = "__trevo_same";

pub fn mark(statement: &mut Statement) {
    match statement {
        Statement::Statement(s) => {
            let mut marker = Marker { depth: 0, made: 0 };
            // The names don't matter here, and a cast has the one of its column:
            // `insert into t (day, moment) select cast(x.ts as date), x.ts`.
            if let ast::Statement::Insert(insert) = s.as_mut() {
                if let Some(query) = &mut insert.source {
                    marker.every(&mut query.body);
                }
            }
            let _ = VisitMut::visit(s.as_mut(), &mut marker);
        }
        Statement::Explain(e) => mark(&mut e.statement),
        _ => {}
    }
}

/// Without the marks: `__trevo_same3_id` is `id`.
pub fn clean(text: &str) -> String {
    let mut parts = text.split(MARK);
    let mut out = parts.next().unwrap_or_default().to_string();
    for part in parts {
        match part.trim_start_matches(|c: char| c.is_ascii_digit()).strip_prefix('_') {
            Some(label) => out.push_str(label),
            None => out.extend([MARK, part]),
        }
    }
    out
}

pub fn without(schema: &Schema) -> Schema {
    let fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone().with_name(clean(f.name()))).collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// The rows with the names that the query asked for.
pub fn restore(rows: SendableRecordBatchStream) -> SendableRecordBatchStream {
    let schema = rows.schema();
    if !schema.fields().iter().any(|f| f.name().contains(MARK)) {
        return rows;
    }
    let schema = Arc::new(without(&schema));
    let named = schema.clone();
    let rows = rows.map(move |batch| {
        let batch = batch?;
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(named.clone(), batch.columns().to_vec(), &options)?)
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, rows))
}

fn without_casts(mut e: Expr) -> String {
    let _ = ast::visit_expressions_mut(&mut e, |e| {
        while let Expr::Cast { expr, .. } | Expr::Nested(expr) = e {
            *e = std::mem::replace(expr, Expr::value(ast::Value::Null));
        }
        ControlFlow::<()>::Continue(())
    });
    e.to_string()
}

/// `max(day)` and `max(cast(day as timestamp))` have the same name for the planner.
/// `arrow_cast` does the same as a cast, and keeps its name.
fn casts_in_aggregates(query: &mut ast::Query) {
    let mut calls: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let _ = ast::visit_expressions(query, |e| {
        if matches!(e, Expr::Function(_)) {
            calls.entry(without_casts(e.clone())).or_default().insert(e.to_string());
        }
        ControlFlow::<()>::Continue(())
    });
    let repeated: BTreeSet<String> = calls.into_values().filter(|all| all.len() > 1).flatten().collect();
    if repeated.is_empty() {
        return;
    }
    let _ = ast::visit_expressions_mut(query, |e| {
        if matches!(e, Expr::Function(_)) && repeated.contains(&e.to_string()) {
            let _ = ast::visit_expressions_mut(e, |e| {
                let Expr::Cast { kind: ast::CastKind::Cast | ast::CastKind::DoubleColon, expr, data_type, .. } = e else {
                    return ControlFlow::<()>::Continue(());
                };
                let written = data_type.to_string();
                // Without its size, a decimal is another type for the planner.
                let sized = written.contains('(') || !matches!(ColType::parse(&written), Some(ColType::Decimal(..)));
                if let Some(ty) = ColType::parse(&written).filter(|_| sized) {
                    if let Ok(call) = syntax::expression(&format!("arrow_cast({expr}, '{}')", ty.arrow())) {
                        *e = call;
                    }
                }
                ControlFlow::Continue(())
            });
        }
        ControlFlow::<()>::Continue(())
    });
}

fn of_subquery(expr: &Expr) -> Option<String> {
    let Expr::Subquery(query) = expr else { return None };
    let SetExpr::Select(select) = query.body.as_ref() else { return None };
    match &select.projection[..] {
        [item] => Item::new(0, item).map(|i| i.label),
        _ => None,
    }
}

struct Marker {
    /// How many queries there are around this one.
    depth: usize,
    made: usize,
}

struct Item {
    position: usize,
    label: String,
    /// What comes before the name of a column. `None` for anything else.
    qualifier: Option<String>,
    expr: String,
    aliased: bool,
}

impl Item {
    fn new(position: usize, item: &SelectItem) -> Option<Self> {
        let (expr, alias) = match item {
            SelectItem::UnnamedExpr(expr) => (expr, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(fold(alias))),
            _ => return None,
        };
        let aliased = alias.is_some();
        // The planner gives a cast the name of what is inside.
        let whole = expr;
        let mut expr = expr;
        while let Expr::Cast { expr: inside, .. } | Expr::Nested(inside) = expr {
            expr = inside;
        }
        let path: &[Ident] = match expr {
            Expr::Identifier(i) => std::slice::from_ref(i),
            Expr::CompoundIdentifier(path) => path,
            _ => &[],
        };
        let path: Vec<String> = path.iter().map(fold).collect();
        let (label, qualifier) = match (alias, path.split_last()) {
            (Some(alias), _) => (alias, None),
            (None, Some((name, before))) => (name.clone(), Some(before.join("."))),
            // `(select c.id from …)` is called `id`.
            (None, None) => (of_subquery(expr).unwrap_or_else(|| expr.to_string()), None),
        };
        let simple = matches!(whole, Expr::Identifier(_) | Expr::CompoundIdentifier(_));
        let expr = if simple { path.join(".") } else { whole.to_string() };
        Some(Self { position, label, qualifier, expr, aliased })
    }

    /// `a.id` and `b.id` are different names, but only until somebody reads the
    /// result as a table.
    fn clashes(&self, other: &Item) -> bool {
        match (&self.qualifier, &other.qualifier) {
            (Some(a), Some(b)) => a == b || a.is_empty() || b.is_empty(),
            _ => true,
        }
    }
}

impl Marker {
    fn every(&mut self, body: &mut SetExpr) {
        match body {
            SetExpr::Select(select) => {
                for item in &mut select.projection {
                    if let SelectItem::UnnamedExpr(expr) = item {
                        self.made += 1;
                        let alias = Ident::with_quote('"', format!("{MARK}{}_{expr}", self.made));
                        *item = SelectItem::ExprWithAlias { expr: expr.clone(), alias };
                    }
                }
            }
            SetExpr::SetOperation { left, right, .. } => [left, right].into_iter().for_each(|side| self.every(side)),
            SetExpr::Query(query) => self.every(&mut query.body),
            _ => {}
        }
    }

    fn select(&mut self, select: &mut ast::Select, read: bool) {
        let items = select.projection.iter().enumerate().filter_map(|(i, item)| Item::new(i, item));
        let mut groups: BTreeMap<String, Vec<Item>> = BTreeMap::new();
        items.for_each(|item| groups.entry(item.label.clone()).or_default().push(item));
        for (label, group) in groups.into_iter().filter(|(_, group)| group.len() > 1) {
            let first = &group[0];
            // Who reads one of these by its name can't know which one it is.
            let ambiguous = read && group.iter().any(|item| item.expr != first.expr);
            for (i, item) in group.iter().enumerate() {
                let name = if ambiguous || group[..i].iter().any(|before| read || item.clashes(before)) {
                    self.made += 1;
                    format!("{MARK}{}_{label}", self.made)
                } else if i == 0 && !item.aliased && item.qualifier.is_none() {
                    // Otherwise the planner would write it in its own way, unlike the others.
                    label.clone()
                } else {
                    continue;
                };
                let alias = Ident::with_quote('"', name);
                let place = &mut select.projection[item.position];
                if let SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } = place {
                    *place = SelectItem::ExprWithAlias { expr: expr.clone(), alias };
                }
            }
        }
    }

    fn body(&mut self, body: &mut SetExpr, read: bool) {
        match body {
            SetExpr::Select(select) => self.select(select, read),
            SetExpr::SetOperation { left, right, .. } => {
                self.body(left, true);
                self.body(right, true);
            }
            _ => {}
        }
    }
}

impl VisitorMut for Marker {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<()> {
        casts_in_aggregates(query);
        self.body(&mut query.body, self.depth > 0);
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn marked(sql: &str) -> String {
        let mut statement = syntax::statement(sql).unwrap();
        mark(&mut statement);
        statement.to_string().replace(MARK, "~")
    }

    #[test]
    fn only_what_repeats() {
        for same in ["SELECT a.id, b.id FROM a, b", "SELECT 1 AS x, y FROM a", "SELECT *, id FROM a", "SELECT id, \"ID\" FROM a"]
        {
            assert_eq!(marked(same), same);
        }
        for (sql, expected) in [
            ("select a.id, A.ID from a", "SELECT a.id, A.ID AS \"~1_id\" FROM a"),
            ("select max(k), max(k) from a", "SELECT max(k) AS \"max(k)\", max(k) AS \"~1_max(k)\" FROM a"),
            ("select 1 as x, 2 as x", "SELECT 1 AS x, 2 AS \"~1_x\""),
            ("select a.d, cast(a.d as date) from a", "SELECT a.d, CAST(a.d AS DATE) AS \"~1_d\" FROM a"),
            (
                "select max(d) as x, max(cast(d as date)) as y from a",
                "SELECT max(d) AS x, max(arrow_cast(d, 'Date32')) AS y FROM a",
            ),
            // The name can't tell which one.
            (
                "select t.* from (select a.id, b.id from a, b) t",
                "SELECT t.* FROM (SELECT a.id AS \"~1_id\", b.id AS \"~2_id\" FROM a, b) t",
            ),
            (
                "select a.k, b.k from a, b union select 1, 2",
                "SELECT a.k AS \"~1_k\", b.k AS \"~2_k\" FROM a, b UNION SELECT 1, 2",
            ),
        ] {
            assert_eq!(marked(sql), expected);
        }
    }

    #[test]
    fn marks_go_away() {
        assert_eq!(clean("no field __trevo_same12_id, only __trevo_same3_2x"), "no field id, only 2x");
        assert_eq!(clean("__trevo_same"), "__trevo_same");
        assert_eq!(clean("total"), "total");
    }
}
