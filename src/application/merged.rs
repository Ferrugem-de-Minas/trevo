//! `join … using (id)` and `natural join`. The column without a prefix is the one
//! that both sides share, and it comes from the side that has a row. The planner
//! always takes the left one, which is NULL when only the right side has the row,
//! so here they become `on`, with the right value wherever `id` was written.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, Expr, Ident, JoinConstraint, JoinOperator, OrderByKind, Query, Select, SelectItem, SetExpr, TableFactor,
    TableWithJoins, VisitMut, VisitorMut,
};

use super::catalog::{Members, HOME, KEPT};
use super::native::fold;
use super::syntax;

pub struct Merged<'a> {
    pub members: &'a Members,
    pub catalog: &'a str,
    pub schema: &'a str,
    /// The columns of what each query gives with WITH.
    pub own: Vec<BTreeMap<String, Option<Vec<String>>>>,
}

/// What comes out of a FROM, or of a part of it.
#[derive(Default)]
struct Relation {
    columns: Vec<(String, Expr)>,
    /// Tables whose columns are not known.
    open: Vec<Ident>,
}

/// It can't be done without knowing the columns.
struct Unknown;

fn quoted(name: &str) -> Ident {
    Ident::with_quote('"', name)
}

impl Relation {
    fn new(alias: Ident, columns: Option<Vec<String>>) -> Self {
        match columns {
            Some(names) => {
                let column = |n: String| (n.clone(), Expr::CompoundIdentifier(vec![alias.clone(), quoted(&n)]));
                Relation { columns: names.into_iter().map(column).collect(), open: vec![] }
            }
            None => Relation { columns: vec![], open: vec![alias] },
        }
    }

    fn find(&self, name: &str) -> Result<Expr, Unknown> {
        let mut found = self.columns.iter().filter(|c| c.0 == name);
        match (found.next(), found.next(), &self.open[..]) {
            (Some(one), None, []) => Ok(one.1.clone()),
            (None, _, [alias]) => Ok(Expr::CompoundIdentifier(vec![alias.clone(), quoted(name)])),
            // Missing or repeated: the planner says it better.
            _ => Err(Unknown),
        }
    }

    fn join(self, right: Relation, keys: &[String], values: Vec<Expr>) -> Relation {
        let rest = self.columns.into_iter().chain(right.columns).filter(|c| !keys.contains(&c.0));
        let columns = keys.iter().cloned().zip(values).chain(rest).collect();
        Relation { columns, open: [self.open, right.open].concat() }
    }
}

fn constraint(join: &mut JoinOperator) -> Option<&mut JoinConstraint> {
    use JoinOperator::*;
    match join {
        Join(c) | Inner(c) | Left(c) | LeftOuter(c) | Right(c) | RightOuter(c) | FullOuter(c) | CrossJoin(c) => Some(c),
        _ => None,
    }
}

/// An asterisk with nothing after it.
fn plain(o: &ast::WildcardAdditionalOptions) -> bool {
    o.opt_ilike.is_none()
        && o.opt_exclude.is_none()
        && o.opt_except.is_none()
        && o.opt_replace.is_none()
        && o.opt_rename.is_none()
        && o.opt_alias.is_none()
}

fn shares(from: &TableWithJoins) -> bool {
    let nested = |t: &TableFactor| matches!(t, TableFactor::NestedJoin { table_with_joins, .. } if shares(table_with_joins));
    nested(&from.relation)
        || from.joins.iter().any(|j| {
            let mut operator = j.join_operator.clone();
            let shared = matches!(constraint(&mut operator), Some(JoinConstraint::Using(_) | JoinConstraint::Natural));
            shared || nested(&j.relation)
        })
}

/// Whether taking the column of the left side would be wrong.
fn matters(from: &TableWithJoins) -> bool {
    use JoinOperator::*;
    let nested = |t: &TableFactor| matches!(t, TableFactor::NestedJoin { table_with_joins, .. } if matters(table_with_joins));
    nested(&from.relation)
        || from.joins.iter().any(|j| {
            nested(&j.relation)
                || matches!(
                    j.join_operator,
                    Right(JoinConstraint::Using(_) | JoinConstraint::Natural)
                        | RightOuter(JoinConstraint::Using(_) | JoinConstraint::Natural)
                        | FullOuter(JoinConstraint::Using(_) | JoinConstraint::Natural)
                )
        })
}

impl Merged<'_> {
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

    /// The columns of a table, when it is one that Trevo knows.
    fn table(&self, name: &ast::ObjectName) -> Option<Vec<String>> {
        let parts: Vec<String> = name.0.iter().map(|p| p.as_ident().map(fold)).collect::<Option<_>>()?;
        if let [table] = &parts[..] {
            if let Some(columns) = self.own.iter().rev().find_map(|own| own.get(table)) {
                return columns.clone();
            }
        }
        let (source, schema, table) = match (&parts[..], self.catalog == HOME) {
            ([table], true) => (self.schema.to_string(), None, table),
            ([table], false) => (self.catalog.to_string(), Some(self.schema.to_string()), table),
            ([source, table], _) if self.members.get(source).is_some() => (source.clone(), None, table),
            ([source, schema, table], _) => (source.clone(), Some(schema.clone()), table),
            _ => return None,
        };
        if source == HOME && schema.as_deref() == Some(KEPT) {
            return None;
        }
        let member = self.members.get(&source)?;
        let schema = schema.unwrap_or_else(|| member.default_schema());
        let found = member.tables.iter().flatten().find(|t| t.name == *table && t.schema == schema)?;
        Some(found.columns.iter().map(|c| c.name.clone()).collect())
    }

    /// The names of what a query gives.
    fn given(&self, body: &SetExpr) -> Option<Vec<String>> {
        let select = match body {
            SetExpr::Select(select) => select,
            SetExpr::Query(query) if query.with.is_none() => return self.given(&query.body),
            SetExpr::SetOperation { left, .. } => return self.given(left),
            SetExpr::Values(values) => return Some((1..=values.rows.first()?.len()).map(|i| format!("column{i}")).collect()),
            _ => return None,
        };
        let mut names = vec![];
        for item in &select.projection {
            match item {
                SelectItem::ExprWithAlias { alias, .. } => names.push(fold(alias)),
                SelectItem::UnnamedExpr(Expr::Identifier(name)) => names.push(fold(name)),
                SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => names.push(fold(parts.last()?)),
                SelectItem::Wildcard(o) if plain(o) => {
                    for from in &select.from {
                        // Those that share columns no longer have an asterisk.
                        if shares(from) {
                            return None;
                        }
                        for factor in std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation)) {
                            let one = self.factor(&mut factor.clone()).ok()?;
                            if !one.open.is_empty() {
                                return None;
                            }
                            names.extend(one.columns.into_iter().map(|c| c.0));
                        }
                    }
                }
                _ => return None,
            }
        }
        Some(names)
    }

    fn factor(&self, factor: &mut TableFactor) -> Result<Relation, Unknown> {
        let (columns, alias, usual) = match factor {
            TableFactor::Table { name, alias, args: None, .. } => {
                (self.table(name), alias, name.0.last().and_then(|p| p.as_ident()).cloned())
            }
            TableFactor::Derived { subquery, alias, .. } => {
                (if subquery.with.is_none() { self.given(&subquery.body) } else { None }, alias, None)
            }
            TableFactor::NestedJoin { table_with_joins, alias: None } => return self.from(table_with_joins),
            TableFactor::Table { alias, .. }
            | TableFactor::Function { alias, .. }
            | TableFactor::TableFunction { alias, .. }
            | TableFactor::UNNEST { alias, .. } => (None, alias, None),
            _ => return Err(Unknown),
        };
        let columns = match alias {
            Some(a) if !a.columns.is_empty() => {
                let new = a.columns.iter().map(|c| fold(&c.name));
                columns.map(|old| new.clone().chain(old.into_iter().skip(a.columns.len())).collect())
            }
            _ => columns,
        };
        let alias = alias.as_ref().map(|a| a.name.clone()).or(usual).ok_or(Unknown)?;
        Ok(Relation::new(alias, columns))
    }

    fn from(&self, from: &mut TableWithJoins) -> Result<Relation, Unknown> {
        let mut left = self.factor(&mut from.relation)?;
        for join in &mut from.joins {
            let right = self.factor(&mut join.relation)?;
            let operator = join.join_operator.clone();
            let Some(constraint) = constraint(&mut join.join_operator) else { return Err(Unknown) };
            let keys: Vec<String> = match constraint {
                JoinConstraint::Using(names) => {
                    let names = names.iter().map(|n| n.0.last().and_then(|p| p.as_ident()).map(fold));
                    names.collect::<Option<_>>().ok_or(Unknown)?
                }
                JoinConstraint::Natural if !left.open.is_empty() || !right.open.is_empty() => return Err(Unknown),
                JoinConstraint::Natural => {
                    left.columns.iter().filter(|l| right.columns.iter().any(|r| r.0 == l.0)).map(|c| c.0.clone()).collect()
                }
                _ => vec![],
            };
            let mut values = vec![];
            let mut conditions = vec![];
            for key in &keys {
                let (l, r) = (left.find(key)?, right.find(key)?);
                conditions.push(format!("{l} = {r}"));
                values.push(match operator {
                    JoinOperator::Right(_) | JoinOperator::RightOuter(_) => r,
                    JoinOperator::FullOuter(_) => syntax::expression(&format!("coalesce({l}, {r})")).map_err(|_| Unknown)?,
                    _ => l,
                });
            }
            if matches!(constraint, JoinConstraint::Using(_) | JoinConstraint::Natural) {
                let on = if conditions.is_empty() { "true".to_string() } else { conditions.join(" AND ") };
                *constraint = JoinConstraint::On(syntax::expression(&on).map_err(|_| Unknown)?);
            }
            left = left.join(right, &keys, values);
        }
        Ok(left)
    }

    fn select(&self, select: &mut Select, order: Option<&mut ast::OrderBy>) -> Result<(), String> {
        if !select.from.iter().any(shares) {
            return Ok(());
        }
        // Nothing changes unless everything can.
        let mut from = select.from.clone();
        let found = from.iter_mut().map(|f| self.from(f)).collect::<Result<Vec<_>, _>>();
        let star = |i: &SelectItem| matches!(i, SelectItem::Wildcard(_));
        let stars = select.projection.iter().any(star);
        let known = |all: &Vec<Relation>| {
            !stars
                || (all.iter().all(|r| r.open.is_empty())
                    && select.projection.iter().all(|i| !matches!(i, SelectItem::Wildcard(o) if !plain(o))))
        };
        let Some(all) = found.ok().filter(known) else {
            return match select.from.iter().any(matters) {
                true => Err("Trevo doesn't know which columns this RIGHT or FULL JOIN shares; write it with ON".into()),
                false => Ok(()),
            };
        };
        let mut shared = BTreeMap::new();
        for (name, value) in all.iter().flat_map(|r| &r.columns) {
            let once = all.iter().flat_map(|r| &r.columns).filter(|c| c.0 == *name).count() == 1;
            if once {
                shared.insert(name.clone(), value.clone());
            }
        }
        select.from = from;
        let mut projection = vec![];
        for item in std::mem::take(&mut select.projection) {
            match item {
                SelectItem::Wildcard(_) => {
                    for (name, value) in all.iter().flat_map(|r| &r.columns) {
                        projection.push(SelectItem::ExprWithAlias { expr: value.clone(), alias: quoted(name) });
                    }
                }
                SelectItem::UnnamedExpr(Expr::Identifier(name)) if shared.contains_key(&fold(&name)) => {
                    let alias = quoted(&fold(&name));
                    projection.push(SelectItem::ExprWithAlias { expr: shared[&fold(&name)].clone(), alias });
                }
                other => projection.push(other),
            }
        }
        select.projection = projection;
        let given: Vec<String> = select
            .projection
            .iter()
            .filter_map(|i| match i {
                SelectItem::ExprWithAlias { alias, .. } => Some(fold(alias)),
                _ => None,
            })
            .collect();
        let mut replace = Replace { shared: &shared, depth: 0 };
        // Its FROM has only what was just written, and what is inside of it is of others.
        let tables = std::mem::take(&mut select.from);
        let _ = VisitMut::visit(select, &mut replace);
        select.from = tables;
        if let Some(ast::OrderBy { kind: OrderByKind::Expressions(list), .. }) = order {
            for one in list {
                // The name of a column of the result comes first.
                if !matches!(&one.expr, Expr::Identifier(name) if given.contains(&fold(name))) {
                    let _ = VisitMut::visit(&mut one.expr, &mut replace);
                }
            }
        }
        Ok(())
    }

    fn body(&self, body: &mut SetExpr, order: Option<&mut ast::OrderBy>) -> Result<(), String> {
        match body {
            SetExpr::Select(select) => self.select(select, order),
            SetExpr::SetOperation { left, right, .. } => {
                self.body(left, None)?;
                self.body(right, None)
            }
            _ => Ok(()),
        }
    }
}

impl VisitorMut for Merged<'_> {
    type Break = String;

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<String> {
        self.own.push(BTreeMap::new());
        for cte in query.with.iter().flat_map(|w| &w.cte_tables) {
            let name = fold(&cte.alias.name);
            let columns = match cte.alias.columns.is_empty() {
                true if cte.query.with.is_none() => self.given(&cte.query.body),
                true => None,
                false => Some(cte.alias.columns.iter().map(|c| fold(&c.name)).collect()),
            };
            self.own.last_mut().expect("just pushed").insert(name, columns);
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<String> {
        let result = self.body(&mut query.body, query.order_by.as_mut());
        self.own.pop();
        match result {
            Ok(()) => ControlFlow::Continue(()),
            Err(e) => ControlFlow::Break(e),
        }
    }
}

/// Writes the value of each shared column where its name is alone.
struct Replace<'a> {
    shared: &'a BTreeMap<String, Expr>,
    depth: usize,
}

impl VisitorMut for Replace<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if self.depth == 0 {
            if let Expr::Identifier(name) = e {
                if let Some(value) = self.shared.get(&fold(name)) {
                    *e = value.clone();
                }
            }
        }
        ControlFlow::Continue(())
    }
}
