//! Pieces of the SQL of a database in the middle of a query: what `np('table',
//! 'expression')` says, and the functions that Trevo doesn't have but the
//! database may. The table is replaced by one that has the expression as one
//! more column.

use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, visit_expressions, visit_expressions_mut, ExcludeSelectItem, Expr, FunctionArg, FunctionArgExpr, FunctionArguments,
    Ident, ObjectName, SelectItem, SetExpr, TableFactor, Value, VisitMut, VisitorMut,
};

use super::catalog::{Members, HOME};
use super::syntax;
use crate::domain::dialect::Dialect;
use crate::domain::types::Table;

pub struct Native<'a> {
    pub members: &'a Members,
    pub catalog: String,
    pub schema: String,
    /// Functions of the user, and how each database writes them.
    pub translations: &'a BTreeMap<String, BTreeMap<String, String>>,
    /// Whether Trevo has a function with this name.
    pub known: &'a dyn Fn(&str) -> bool,
    /// How many columns were made, so that no two have the same name.
    pub made: usize,
}

/// A table of the FROM that may have expressions.
struct Place {
    /// How the query calls it.
    name: Ident,
    source: String,
    dialect: Dialect,
    from: String,
    table: Arc<Table>,
    /// Expression -> name of its column.
    columns: BTreeMap<String, String>,
}

struct Call {
    table: String,
    expression: String,
    cast: Option<String>,
}

fn call(e: &Expr) -> Option<Result<Call, String>> {
    let Expr::Function(f) = e else { return None };
    let [part] = &f.name.0[..] else { return None };
    if !part.as_ident()?.value.eq_ignore_ascii_case("np") {
        return None;
    }
    let FunctionArguments::List(list) = &f.args else { return None };
    let texts = list.args.iter().map(|a| match a {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v))) => v.value.clone().into_string(),
        _ => None,
    });
    let texts: Option<Vec<String>> = texts.collect();
    Some(match texts.as_deref() {
        Some([table, expression]) => Ok(Call { table: table.clone(), expression: expression.clone(), cast: None }),
        Some([table, expression, ty]) => {
            Ok(Call { table: table.clone(), expression: expression.clone(), cast: Some(ty.clone()) })
        }
        _ => Err("np() takes constant texts: np('table', 'expression in the SQL of its database'), and maybe a type".into()),
    })
}

fn selects<'a>(body: &'a mut SetExpr, found: &mut Vec<&'a mut ast::Select>) {
    match body {
        SetExpr::Select(s) => found.push(s),
        SetExpr::SetOperation { left, right, .. } => {
            selects(left, found);
            selects(right, found);
        }
        _ => {}
    }
}

fn factors(select: &mut ast::Select) -> impl Iterator<Item = &mut TableFactor> {
    select.from.iter_mut().flat_map(|t| std::iter::once(&mut t.relation).chain(t.joins.iter_mut().map(|j| &mut j.relation)))
}

pub fn fold(i: &Ident) -> String {
    if i.quote_style.is_some() {
        i.value.clone()
    } else {
        i.value.to_lowercase()
    }
}

impl Native<'_> {
    pub fn apply(&mut self, statement: &mut Statement) -> Result<(), String> {
        match statement {
            Statement::Statement(s) => match VisitMut::visit(s.as_mut(), self) {
                ControlFlow::Break(e) => Err(e),
                ControlFlow::Continue(()) => Ok(()),
            },
            Statement::Explain(e) => self.apply(&mut e.statement),
            _ => Ok(()),
        }
    }

    /// Complains about what is left after `apply`.
    pub fn check(&self, statement: &mut Statement) -> Result<(), String> {
        match statement {
            Statement::Statement(s) => {
                // The ones that no FROM has explained.
                let rest = visit_expressions_mut(s.as_mut(), |e| {
                    match call(e) {
                    Some(Ok(c)) => ControlFlow::Break(format!("np(): the FROM has no table {} of a source", c.table)),
                    Some(Err(e)) => ControlFlow::Break(e),
                    None => match function(e).filter(|name| self.translations.contains_key(name) && !(self.known)(name)) {
                        Some(name) => ControlFlow::Break(format!(
                            "{name}() runs only in the databases that the configuration says, over the columns of one of their tables"
                        )),
                        None => ControlFlow::Continue(()),
                    },
                }
                });
                if let ControlFlow::Break(e) = rest {
                    Err(e)
                } else {
                    Ok(())
                }
            }
            Statement::Explain(e) => self.check(&mut e.statement),
            _ => Ok(()),
        }
    }

    /// What a factor of the FROM reads, if it is a table of a source.
    fn place(&self, factor: &TableFactor) -> Option<Place> {
        let TableFactor::Table { name, alias, args: None, .. } = factor else { return None };
        let parts = name.0.iter().map(|p| p.as_ident().map(fold)).collect::<Option<Vec<_>>>()?;
        let named = |source: &str, schema: Option<&str>, table: &str| {
            let member = self.members.get(source)?;
            let schema = schema.map_or_else(|| member.default_schema(), str::to_string);
            let found = member.tables.as_ref().ok()?.iter().find(|t| t.schema == schema && t.name == table)?.clone();
            let dialect = member.source.as_ref()?.dialect();
            Some((source.to_string(), dialect, found.from(dialect), found))
        };
        let (source, dialect, from, table) = match &parts[..] {
            [source, schema, table] => named(source, Some(schema), table),
            [first, table] => named(&self.catalog, Some(first), table).or_else(|| named(first, None, table)),
            [table] if self.catalog != HOME => named(&self.catalog, Some(&self.schema), table),
            [table] => named(&self.schema, None, table),
            _ => None,
        }?;
        let name = match alias {
            Some(a) => a.name.clone(),
            None => name.0.last()?.as_ident()?.clone(),
        };
        Some(Place { name, source, dialect, from, table, columns: BTreeMap::new() })
    }

    fn select(&mut self, select: &mut ast::Select, order: Option<&mut ast::OrderBy>) -> Result<(), String> {
        let mut places: Vec<Option<Place>> = factors(select).map(|f| self.place(f)).collect();
        let mut calls = Calls { places: &mut places, native: self };
        // The column is called what was written.
        for item in &mut select.projection {
            let SelectItem::UnnamedExpr(expr) = item else { continue };
            let written = match call(expr) {
                Some(Ok(c)) => c.expression,
                _ => expr.to_string(),
            };
            let before = expr.clone();
            if let ControlFlow::Break(e) = VisitMut::visit(expr, &mut calls) {
                return Err(e);
            }
            if *expr != before {
                let alias = Ident::with_quote('"', written.replace('"', ""));
                *item = SelectItem::ExprWithAlias { expr: expr.clone(), alias };
            }
        }
        let mut result = VisitMut::visit(select, &mut calls);
        if let (ControlFlow::Continue(()), Some(order)) = (&result, order) {
            result = VisitMut::visit(order, &mut calls);
        }
        if let ControlFlow::Break(e) = result {
            return Err(e);
        }
        let mut hidden = vec![];
        for (factor, place) in factors(select).zip(places) {
            let Some(place) = place.filter(|p| !p.columns.is_empty()) else { continue };
            let own: Vec<String> = place.columns.values().cloned().collect();
            *factor = table(&place)?;
            hidden.push((fold(&place.name), own));
        }
        // SELECT * shows only what the table has.
        for item in &mut select.projection {
            let (options, of) = match item {
                SelectItem::Wildcard(options) => (options, None),
                SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(name), options) => {
                    let of = name.0.last().and_then(|p| p.as_ident()).map(fold);
                    (options, of)
                }
                _ => continue,
            };
            let mine = hidden.iter().filter(|(name, _)| of.as_ref().is_none_or(|of| of == name)).flat_map(|(_, own)| own);
            let mine: Vec<ObjectName> = mine.map(|c| ObjectName::from(vec![Ident::new(c.clone())])).collect();
            if mine.is_empty() {
                continue;
            }
            options.opt_exclude = Some(ExcludeSelectItem::Multiple(match options.opt_exclude.take() {
                None => mine,
                Some(ExcludeSelectItem::Single(one)) => [vec![one], mine].concat(),
                Some(ExcludeSelectItem::Multiple(all)) => [all, mine].concat(),
            }));
        }
        Ok(())
    }
}

/// Replaces the calls of a SELECT, from the outside in.
struct Calls<'a, 'b> {
    places: &'a mut Vec<Option<Place>>,
    native: &'a mut Native<'b>,
}

impl VisitorMut for Calls<'_, '_> {
    type Break = String;

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<String> {
        let replaced = match call(e) {
            Some(Ok(c)) => self.explicit(c),
            Some(Err(e)) => Err(e),
            None => Ok(self.foreign(e)),
        };
        match replaced {
            Ok(Some(new)) => *e = new,
            Ok(None) => {}
            Err(e) => return ControlFlow::Break(e),
        }
        ControlFlow::Continue(())
    }
}

impl Calls<'_, '_> {
    fn explicit(&mut self, c: Call) -> Result<Option<Expr>, String> {
        let wanted = c.table.to_lowercase();
        let all = || self.places.iter().enumerate().filter_map(|(i, p)| Some((i, p.as_ref()?)));
        let mut found: Vec<usize> =
            all().filter(|(_, p)| fold(&p.name) == c.table || fold(&p.name) == wanted).map(|(i, _)| i).collect();
        if found.is_empty() {
            found = all().filter(|(_, p)| p.source == wanted).map(|(i, _)| i).collect();
        }
        let i = match found[..] {
            [] => return Ok(None),
            [one] => one,
            _ => {
                return Err(format!(
                    "np(): the query has several tables called {}; use the name that FROM gives to one of them",
                    c.table
                ))
            }
        };
        let place = self.places[i].as_ref().expect("found above");
        if !place.dialect.takes_expressions() {
            return Err(format!("np(): the source {} has no expressions in SQL", place.source));
        }
        let column = self.column(i, c.expression);
        let Some(ty) = c.cast else { return Ok(Some(column)) };
        match syntax::expression(&format!("CAST(x AS {ty})")) {
            Ok(Expr::Cast { kind, data_type, format, .. }) => {
                Ok(Some(Expr::Cast { kind, expr: Box::new(column), data_type, format }))
            }
            _ => Err(format!("np(): unknown type {ty:?}")),
        }
    }

    /// The column of the new table that has the value of an expression.
    fn column(&mut self, place: usize, expression: String) -> Expr {
        let place = self.places[place].as_mut().expect("the caller found it");
        let made = &mut self.native.made;
        let column = place.columns.entry(expression).or_insert_with(|| {
            *made += 1;
            format!("trevo_np_{made}")
        });
        Expr::CompoundIdentifier(vec![place.name.clone(), Ident::new(column.clone())])
    }

    /// A function for the database: one that the user translated, or one that
    /// Trevo doesn't know. `None` leaves it as it is.
    fn foreign(&mut self, e: &Expr) -> Option<Expr> {
        let name = function(e)?;
        let translation = self.native.translations.get(&name);
        if translation.is_none() && (self.native.known)(&name) {
            return None;
        }
        let i = self.only_place(e)?;
        let place = self.places[i].as_ref()?;
        if !place.dialect.takes_expressions() {
            return None;
        }
        let sql = match translation {
            None => place.write(e)?,
            Some(forms) => {
                let form = forms.get(&place.source).or_else(|| forms.get(place.dialect.name()))?;
                let Expr::Function(ast::Function { args: FunctionArguments::List(list), .. }) = e else { return None };
                let args = list.args.iter().map(|a| match a {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => place.write(e),
                    _ => None,
                });
                fill(form, &args.collect::<Option<Vec<_>>>()?)
            }
        };
        Some(self.column(i, sql))
    }

    /// The table that has all the columns of an expression.
    fn only_place(&self, e: &Expr) -> Option<usize> {
        let mut found = None;
        let result = visit_expressions(e, |e| {
            let here = match e {
                Expr::Identifier(name) => {
                    let name = fold(name);
                    let mut having = (0..self.places.len())
                        .filter(|i| self.places[*i].as_ref().is_some_and(|p| p.table.columns.iter().any(|c| c.name == name)));
                    having.next().filter(|_| having.next().is_none())
                }
                Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                    let (table, column) = (fold(&parts[0]), fold(&parts[1]));
                    self.places.iter().position(|p| {
                        p.as_ref().is_some_and(|p| fold(&p.name) == table && p.table.columns.iter().any(|c| c.name == column))
                    })
                }
                Expr::CompoundIdentifier(_) | Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => None,
                _ => return ControlFlow::Continue(()),
            };
            match (here, found) {
                (Some(here), None) => found = Some(here),
                (Some(here), Some(before)) if here == before => {}
                _ => return ControlFlow::Break(()),
            }
            ControlFlow::Continue(())
        });
        if result.is_break() {
            return None;
        }
        // Without columns, there must be no doubt about the database.
        found.or_else(|| (self.places.len() == 1 && self.places[0].is_some()).then_some(0))
    }
}

/// `$1` becomes the first argument, and so on.
fn fill(form: &str, args: &[String]) -> String {
    let mut sql = form.to_string();
    // From the last one, because $1 is the beginning of $10.
    for (i, arg) in args.iter().enumerate().rev() {
        sql = sql.replace(&format!("${}", i + 1), &format!("({arg})"));
    }
    sql
}

/// The name of the function that an expression calls.
fn function(e: &Expr) -> Option<String> {
    let Expr::Function(f) = e else { return None };
    let [part] = &f.name.0[..] else { return None };
    (f.over.is_none()).then(|| part.as_ident().map(fold)).flatten()
}

impl Place {
    /// How the SQL of the database calls the table. Without quotes when they are
    /// not needed, because the expression may use the name too.
    fn alias(&self) -> String {
        let name = fold(&self.name);
        let simple =
            name.starts_with(|c: char| c.is_ascii_alphabetic()) && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
        if simple {
            name
        } else {
            self.dialect.quote(&name)
        }
    }

    /// An expression over this table, with the names and the texts as its database wants them.
    fn write(&self, e: &Expr) -> Option<String> {
        let mut e = e.clone();
        let raw = |sql: String| Expr::Identifier(Ident::new(sql));
        let result = visit_expressions_mut(&mut e, |e| {
            let new = match e {
                Expr::Identifier(name) => self.reference(&fold(name)),
                Expr::CompoundIdentifier(parts) => parts.last().and_then(|name| self.reference(&fold(name))),
                Expr::Value(v) => match &v.value {
                    Value::SingleQuotedString(text) => Some(self.dialect.string(text)),
                    // A parameter would need its value.
                    Value::Placeholder(_) => None,
                    _ => return ControlFlow::Continue(()),
                },
                _ => return ControlFlow::Continue(()),
            };
            match new {
                Some(new) => *e = raw(new),
                None => return ControlFlow::Break(()),
            }
            ControlFlow::Continue(())
        });
        result.is_continue().then(|| e.to_string())
    }

    fn reference(&self, column: &str) -> Option<String> {
        let column = self.table.columns.iter().find(|c| c.name == column)?;
        Some(format!("{}.{}", self.alias(), column.quoted(self.dialect)))
    }
}

impl VisitorMut for Native<'_> {
    type Break = String;

    /// `FROM np('source', '(select ...)', 'columns')` is another way to write `remote()`.
    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<String> {
        let TableFactor::Table { name, alias, args: Some(args), .. } = factor else { return ControlFlow::Continue(()) };
        let is_np = name.0.len() == 1 && name.0[0].as_ident().is_some_and(|i| fold(i) == "np");
        if !is_np {
            return ControlFlow::Continue(());
        }
        let texts = args.args.iter().map(|a| match a {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v))) => v.value.clone().into_string(),
            _ => None,
        });
        let texts: Option<Vec<String>> = texts.collect();
        let (source, sql, columns) = match texts.as_deref() {
            Some([source, sql]) => (source, sql, "*"),
            Some([source, sql, columns]) => (source, sql, columns.as_str()),
            _ => return ControlFlow::Break("np() in a FROM takes constant texts: np('source', 'query', 'columns')".into()),
        };
        // The name of a source has no capitals, unless it was written with them.
        let source = if self.members.get(source).is_some() { source.clone() } else { source.to_lowercase() };
        let mut sql = sql.trim();
        while let Some(inner) = sql.strip_prefix('(').and_then(|s| s.strip_suffix(')')).filter(|s| balanced(s)) {
            sql = inner.trim();
        }
        let query = format!("SELECT * FROM (SELECT {columns} FROM remote({}, {}))", quoted(&source), quoted(sql));
        match (syntax::table(&query), alias.take()) {
            (Ok(TableFactor::Derived { lateral, subquery, sample, .. }), alias) => {
                *factor = TableFactor::Derived { lateral, subquery, sample, alias };
                ControlFlow::Continue(())
            }
            (Ok(_), _) => ControlFlow::Break("np(): can't write the query".into()),
            (Err(e), _) => ControlFlow::Break(format!("np(): {e}")),
        }
    }

    // After the queries inside it, whose own tables come first.
    fn post_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<String> {
        let mut found = vec![];
        selects(&mut query.body, &mut found);
        let mut order = query.order_by.as_mut().filter(|_| found.len() == 1);
        for select in found {
            if let Err(e) = self.select(select, order.take()) {
                return ControlFlow::Break(e);
            }
        }
        ControlFlow::Continue(())
    }
}

/// Whether each parenthesis closes one opened before it.
fn balanced(sql: &str) -> bool {
    let mut depth = 0;
    for c in sql.chars() {
        depth += match c {
            '(' => 1,
            ')' => -1,
            _ => 0,
        };
        if depth < 0 {
            return false;
        }
    }
    depth == 0
}

fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// `remote('sales', 'SELECT o.*, (expression) AS trevo_np_1 FROM orders o') AS o`
fn table(place: &Place) -> Result<TableFactor, String> {
    let name = place.alias();
    let columns: Vec<String> = place.columns.iter().map(|(e, c)| format!("(\n{e}\n) AS {c}")).collect();
    let sql = format!("SELECT {name}.*, {} FROM {} {name}", columns.join(", "), place.from);
    syntax::table(&format!("SELECT * FROM remote({}, {}) AS {}", quoted(&place.source), quoted(&sql), place.name))
}
