//! Columns with the same name in one SELECT, as in `select count(*), count(*)`
//! or `select a.id, a.id`. The planner wants every name to be different, so the
//! repeated ones get a mark, which the result and the errors no longer have.

use std::collections::BTreeMap;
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

const MARK: &str = "__trevo_same";

pub fn mark(statement: &mut Statement) {
    match statement {
        Statement::Statement(s) => {
            let _ = VisitMut::visit(s.as_mut(), &mut Marker { depth: 0, made: 0 });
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

/// The rows with the names that the query asked for.
pub fn restore(rows: SendableRecordBatchStream) -> SendableRecordBatchStream {
    let schema = rows.schema();
    if !schema.fields().iter().any(|f| f.name().contains(MARK)) {
        return rows;
    }
    let fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone().with_name(clean(f.name()))).collect();
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    let named = schema.clone();
    let rows = rows.map(move |batch| {
        let batch = batch?;
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(named.clone(), batch.columns().to_vec(), &options)?)
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, rows))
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
        let path: &[Ident] = match expr {
            Expr::Identifier(i) => std::slice::from_ref(i),
            Expr::CompoundIdentifier(path) => path,
            _ => &[],
        };
        let path: Vec<String> = path.iter().map(fold).collect();
        let (label, qualifier) = match (alias, path.split_last()) {
            (Some(alias), _) => (alias, None),
            (None, Some((name, before))) => (name.clone(), Some(before.join("."))),
            (None, None) => (expr.to_string(), None),
        };
        let expr = if path.is_empty() { expr.to_string() } else { path.join(".") };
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
    use crate::application::syntax;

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
