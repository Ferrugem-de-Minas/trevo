//! A table without the name of its source, when only one source has it.

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{self, visit_relations_mut, Ident, ObjectName, VisitMut, VisitorMut};

use super::catalog::{Members, HOME, KEPT};
use super::native::fold;

/// The functions that go in a FROM.
const FUNCTIONS: [&str; 5] = ["remote", "np", "generate_series", "range", "unnest"];

pub struct Names<'a> {
    pub members: &'a Members,
    pub catalog: &'a str,
    pub schema: &'a str,
}

impl Names<'_> {
    pub fn apply(&self, statement: &mut Statement) -> Result<(), String> {
        match statement {
            Statement::Statement(s) => {
                let mut own = Own::default();
                let _ = VisitMut::visit(s.as_mut(), &mut own);
                let result = visit_relations_mut(s.as_mut(), |name| match self.complete(name, &own.0) {
                    Ok(()) => ControlFlow::Continue(()),
                    Err(e) => ControlFlow::Break(e),
                });
                match result {
                    ControlFlow::Break(e) => Err(e),
                    ControlFlow::Continue(()) => Ok(()),
                }
            }
            Statement::Explain(e) => self.apply(&mut e.statement),
            _ => Ok(()),
        }
    }

    fn complete(&self, name: &mut ObjectName, own: &BTreeSet<String>) -> Result<(), String> {
        let Some(parts) = name.0.iter().map(|p| p.as_ident().map(fold)).collect::<Option<Vec<_>>>() else { return Ok(()) };
        let (schema, table) = match &parts[..] {
            // What the catalog of PostgreSQL calls the whole of it.
            [home, schema, table] if home == HOME && self.members.split(schema).is_some() => (Some(schema), table),
            [table] if !own.contains(table) && !FUNCTIONS.contains(&table.as_str()) => (None, table),
            // The first part would be the source, if there were one with this name.
            [schema, table] if self.members.get(schema).is_none() && schema != "information_schema" => (Some(schema), table),
            _ => return Ok(()),
        };
        // `"sales.audit".entries`, for programs that only know schema.table.
        if let Some((source, inner)) = schema.and_then(|s| self.members.split(s)) {
            let written = name.0.pop().expect("it has at least one part");
            let mut full = ObjectName::from(vec![Ident::with_quote('"', source), Ident::with_quote('"', inner)]);
            full.0.push(written);
            *name = full;
            return Ok(());
        }
        if schema.is_none() && self.members.kept(table).is_some() {
            let written = name.0.pop().expect("it has at least one part");
            let mut full = ObjectName::from(vec![Ident::new(HOME), Ident::new(KEPT)]);
            full.0.push(written);
            *name = full;
            return Ok(());
        }
        if self.already_works(schema.map(String::as_str), table) {
            return Ok(());
        }
        let members = self.members.all();
        let mut found = vec![];
        for member in &members {
            for t in member.tables.iter().flatten() {
                if t.name == *table && schema.is_none_or(|s| t.schema == *s) {
                    found.push((t.schema == member.default_schema(), &member.name, &t.schema));
                }
            }
        }
        // One in the usual place wins over those in other schemas.
        if found.iter().any(|f| f.0) {
            found.retain(|f| f.0);
        }
        match &found[..] {
            [] => Ok(()),
            [(_, source, schema)] => {
                let written = name.0.pop().expect("it has at least one part");
                let quoted = |text: &str| Ident::with_quote('"', text);
                let mut full = ObjectName::from(vec![quoted(source), quoted(schema)]);
                full.0.push(written);
                *name = full;
                Ok(())
            }
            several => {
                let all: Vec<_> = several.iter().map(|(_, source, schema)| format!("{source}.{schema}.{table}")).collect();
                Err(format!("there is more than one table {table}; write which one: {}", all.join(", ")))
            }
        }
    }

    /// The tables that belong to the source chosen by the connection come first.
    fn already_works(&self, schema: Option<&str>, table: &str) -> bool {
        // Without a chosen source, the schema of the connection is the name of one.
        let (source, schema) = match (self.catalog == HOME, schema) {
            (true, None) => (self.schema, None),
            (true, Some(_)) => return false,
            (false, schema) => (self.catalog, Some(schema.unwrap_or(self.schema))),
        };
        let Some(member) = self.members.get(source) else { return false };
        let usual = member.default_schema();
        let found = member.tables.iter().flatten().any(|t| t.name == table && t.schema == schema.unwrap_or(&usual));
        found
    }
}

/// The names that the statement itself gives, with WITH.
#[derive(Default)]
struct Own(BTreeSet<String>);

impl VisitorMut for Own {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<()> {
        let tables = query.with.iter().flat_map(|w| &w.cte_tables);
        self.0.extend(tables.map(|t| fold(&t.alias.name)));
        ControlFlow::Continue(())
    }
}
