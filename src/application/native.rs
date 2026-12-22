//! `np('table', 'expression')`: a piece of the SQL of a database in the middle of
//! a query. The table is replaced by one that has the expression as one more column.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, visit_expressions_mut, ExcludeSelectItem, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName,
    SelectItem, SetExpr, TableFactor, VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;

use super::catalog::{Members, HOME};
use crate::domain::dialect::Dialect;

pub struct Native<'a> {
    pub members: &'a Members,
    pub catalog: String,
    pub schema: String,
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

fn fold(i: &Ident) -> String {
    if i.quote_style.is_some() {
        i.value.clone()
    } else {
        i.value.to_lowercase()
    }
}

impl Native<'_> {
    pub fn apply(&mut self, statement: &mut Statement) -> Result<(), String> {
        match statement {
            Statement::Statement(s) => {
                if let ControlFlow::Break(e) = VisitMut::visit(s.as_mut(), self) {
                    return Err(e);
                }
                // The ones that no FROM has explained.
                let rest = visit_expressions_mut(s.as_mut(), |e| match call(e) {
                    Some(Ok(c)) => ControlFlow::Break(format!("np(): the FROM has no table {} of a source", c.table)),
                    Some(Err(e)) => ControlFlow::Break(e),
                    None => ControlFlow::Continue(()),
                });
                if let ControlFlow::Break(e) = rest {
                    Err(e)
                } else {
                    Ok(())
                }
            }
            Statement::Explain(e) => self.apply(&mut e.statement),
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
            Some((source.to_string(), dialect, found.from(dialect)))
        };
        let (source, dialect, from) = match &parts[..] {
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
        Some(Place { name, source, dialect, from, columns: BTreeMap::new() })
    }

    fn select(&mut self, select: &mut ast::Select, order: Option<&mut ast::OrderBy>) -> Result<(), String> {
        let mut places: Vec<Option<Place>> = factors(select).map(|f| self.place(f)).collect();
        for item in &mut select.projection {
            if let SelectItem::UnnamedExpr(expr) = item {
                if let Some(Ok(c)) = call(expr) {
                    // The column is called what was written.
                    let alias = Ident::with_quote('"', c.expression.replace('"', ""));
                    *item = SelectItem::ExprWithAlias { expr: expr.clone(), alias };
                }
            }
        }
        let mut replace = |e: &mut Expr| {
            let c = match call(e) {
                Some(Ok(c)) => c,
                Some(Err(e)) => return ControlFlow::Break(e),
                None => return ControlFlow::Continue(()),
            };
            let wanted = c.table.to_lowercase();
            let mut found: Vec<&mut Place> =
                places.iter_mut().flatten().filter(|p| fold(&p.name) == c.table || fold(&p.name) == wanted).collect();
            if found.is_empty() {
                found = places.iter_mut().flatten().filter(|p| p.source == wanted).collect();
            }
            let place = match &mut found[..] {
                [] => return ControlFlow::Continue(()),
                [one] => one,
                _ => {
                    return ControlFlow::Break(format!(
                        "np(): the query has several tables called {}; use the name that FROM gives to one of them",
                        c.table
                    ))
                }
            };
            if !place.dialect.takes_expressions() {
                return ControlFlow::Break(format!("np(): the source {} has no expressions in SQL", place.source));
            }
            let made = &mut self.made;
            let column = place.columns.entry(c.expression).or_insert_with(|| {
                *made += 1;
                format!("trevo_np_{made}")
            });
            let column = Expr::CompoundIdentifier(vec![place.name.clone(), Ident::new(column.clone())]);
            *e = match c.cast {
                None => column,
                Some(ty) => match parse(&format!("CAST(x AS {ty})")) {
                    Ok(Expr::Cast { kind, data_type, format, .. }) => {
                        Expr::Cast { kind, expr: Box::new(column), data_type, format }
                    }
                    _ => return ControlFlow::Break(format!("np(): unknown type {ty:?}")),
                },
            };
            ControlFlow::Continue(())
        };
        let mut result = visit_expressions_mut(select, &mut replace);
        if let (ControlFlow::Continue(()), Some(order)) = (&result, order) {
            result = visit_expressions_mut(order, &mut replace);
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

impl VisitorMut for Native<'_> {
    type Break = String;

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

fn parse(sql: &str) -> Result<Expr, String> {
    let mut parser = Parser::new(&GenericDialect {}).try_with_sql(sql).map_err(|e| e.to_string())?;
    let expr = parser.parse_expr().map_err(|e| e.to_string())?;
    parser.expect_token(&datafusion::sql::sqlparser::tokenizer::Token::EOF).map_err(|e| e.to_string())?;
    Ok(expr)
}

/// `remote('sales', 'SELECT o.*, (expression) AS trevo_np_1 FROM orders o') AS o`
fn table(place: &Place) -> Result<TableFactor, String> {
    let q = place.dialect;
    // Without quotes when they are not needed, because the expression may use the name too.
    let simple =
        |n: &str| n.starts_with(|c: char| c.is_ascii_alphabetic()) && n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    let name = fold(&place.name);
    let name = if simple(&name) { name } else { q.quote(&name) };
    let columns: Vec<String> = place.columns.iter().map(|(e, c)| format!("(\n{e}\n) AS {c}")).collect();
    let sql = format!("SELECT {name}.*, {} FROM {} {name}", columns.join(", "), place.from);
    let quoted = |t: &str| format!("'{}'", t.replace('\'', "''"));
    let whole = format!("SELECT * FROM remote({}, {}) AS {}", quoted(&place.source), quoted(&sql), place.name);
    let mut statements = Parser::parse_sql(&GenericDialect {}, &whole).map_err(|e| e.to_string())?;
    let Some(ast::Statement::Query(query)) = statements.pop() else { return Err("np(): can't write the query".into()) };
    let SetExpr::Select(select) = *query.body else { return Err("np(): can't write the query".into()) };
    Ok(select.from.into_iter().next().ok_or("np(): can't write the query")?.relation)
}
