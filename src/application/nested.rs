//! The operators of PostgreSQL for JSON and lists (`->`, `@>`, `= any(list)`, `list[1]`).
//! Every source gives these values as text, each one with its own operators, so
//! Trevo turns them into calls of functions that run here.

use std::collections::BTreeSet;
use std::fmt::Display;
use std::ops::ControlFlow;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    new_empty_array, Array, ArrayRef, AsArray, BooleanArray, BooleanBuilder, ListBuilder, StringArray, StringBuilder,
};
use datafusion::arrow::compute::kernels::cmp;
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type};
use datafusion::catalog::default_table_source::source_as_provider;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{JoinType, Result, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::type_coercion::binary::comparison_coercion;
use datafusion::logical_expr::{
    ColumnarValue, Expr as Planned, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{self, AccessExpr, BinaryOperator, Expr, Subscript, VisitMut, VisitorMut};

use super::catalog::RemoteTable;
use super::native::fold;
use super::syntax;
use crate::domain::nested::{json, list, same_number, Json};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Kind {
    Get,
    GetText,
    Path,
    PathText,
    Has,
    HasAny,
    HasAll,
    Contains,
    /// When one of them is known to be a list, and not JSON.
    ListContains,
    Overlaps,
    List,
    Any,
    All,
    /// The value itself.
    Same,
}

const KINDS: [(Kind, &str); 14] = [
    (Kind::Get, "trevo_json"),
    (Kind::GetText, "trevo_json_text"),
    (Kind::Path, "trevo_json_path"),
    (Kind::PathText, "trevo_json_path_text"),
    (Kind::Has, "trevo_json_has"),
    (Kind::HasAny, "trevo_json_has_any"),
    (Kind::HasAll, "trevo_json_has_all"),
    (Kind::Contains, "trevo_contains"),
    (Kind::ListContains, "trevo_list_contains"),
    (Kind::Overlaps, "trevo_overlaps"),
    (Kind::List, "trevo_list"),
    (Kind::Any, "trevo_any"),
    (Kind::All, "trevo_all"),
    (Kind::Same, "trevo_same"),
];

/// Those of DataFusion that receive a list first.
const OF_LISTS: [&str; 8] =
    ["cardinality", "array_length", "array_to_string", "array_position", "array_append", "array_remove", "array_has", "unnest"];

pub fn functions() -> impl Iterator<Item = ScalarUDF> {
    KINDS.iter().map(|(kind, _)| ScalarUDF::new_from_impl(Nested(*kind)))
}

fn call(kind: Kind, args: &[&dyn Display]) -> Option<Expr> {
    let name = KINDS.iter().find(|(k, _)| *k == kind)?.1;
    let args: Vec<_> = args.iter().map(|a| a.to_string()).collect();
    syntax::expression(&format!("{name}({})", args.join(", "))).ok()
}

/// In place of the operators, a call of what does the same.
pub fn apply(statement: &mut Statement) {
    let Statement::Statement(statement) = statement else {
        if let Statement::Explain(e) = statement {
            apply(&mut e.statement);
        }
        return;
    };
    let _ = ast::visit_expressions_mut(statement.as_mut(), |e| {
        if let Some(new) = changed(e) {
            *e = new;
        }
        ControlFlow::<()>::Continue(())
    });
    let _ = VisitMut::visit(statement.as_mut(), &mut InFrom);
    keep_from_others(statement);
}

/// `FROM unnest(list)` isn't an expression.
struct InFrom;

impl VisitorMut for InFrom {
    type Break = ();

    fn pre_visit_table_factor(&mut self, table: &mut ast::TableFactor) -> ControlFlow<()> {
        if let ast::TableFactor::UNNEST { array_exprs, .. } = table {
            for e in array_exprs.iter_mut().filter(|e| !matches!(bare(e), Expr::Array(_))) {
                if let Some(list) = call(Kind::List, &[e]) {
                    *e = list;
                }
            }
        }
        ControlFlow::Continue(())
    }
}

/// The last name of a column.
fn column(e: &Expr) -> Option<String> {
    match bare(e) {
        Expr::Identifier(name) => Some(fold(name)),
        Expr::CompoundIdentifier(path) => path.last().map(fold),
        _ => None,
    }
}

/// With `a.doc = b.note`, the planner takes `a.doc ? 'x'` as something that `b.note` has to
/// satisfy too, and reading a note that isn't JSON would be an error that nobody
/// asked for. It doesn't when one of the sides isn't just a column.
fn keep_from_others(statement: &mut ast::Statement) {
    let mut read = BTreeSet::new();
    let _ = ast::visit_expressions(statement, |e| {
        if let Expr::Function(f) = e {
            let name = f.name.to_string();
            let kind = KINDS.iter().find(|(_, n)| *n == name).map(|k| k.0);
            if let (Some(kind), ast::FunctionArguments::List(list)) = (kind, &f.args) {
                // The value that a list is searched for isn't read.
                let from = if matches!(kind, Kind::Any | Kind::All) { 2 } else { 0 };
                read.extend(list.args.iter().skip(from).filter_map(|a| match a {
                    ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => column(e),
                    _ => None,
                }));
            }
        }
        ControlFlow::<()>::Continue(())
    });
    if !read.is_empty() {
        let _ = VisitMut::visit(statement, &mut Apart { read, tables: vec![] });
    }
}

struct Apart {
    /// The columns that are read as JSON or as a list.
    read: BTreeSet<String>,
    /// What each query around calls its tables.
    tables: Vec<BTreeSet<String>>,
}

impl Apart {
    /// Whether the column is of a query outside of this one.
    fn outside(&self, e: &Expr) -> bool {
        match (bare(e), self.tables.last()) {
            (Expr::CompoundIdentifier(path), Some(own)) if path.len() > 1 => !own.contains(&fold(&path[path.len() - 2])),
            _ => false,
        }
    }
}

impl VisitorMut for Apart {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<()> {
        let mut own = BTreeSet::new();
        names(&query.body, &mut own);
        self.tables.push(own);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<()> {
        self.tables.pop();
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = e {
            if let (Some(a), Some(b)) = (column(left), column(right)) {
                if self.read.contains(&a) || self.read.contains(&b) {
                    // A subquery needs its own column as it is.
                    let side = if self.outside(right) { right } else { left };
                    if let Some(same) = call(Kind::Same, &[side]) {
                        **side = same;
                    }
                }
            }
        }
        ControlFlow::Continue(())
    }
}

/// The names of the tables in the FROM of a query.
fn names(body: &ast::SetExpr, out: &mut BTreeSet<String>) {
    fn table(with: &ast::TableWithJoins, out: &mut BTreeSet<String>) {
        for factor in std::iter::once(&with.relation).chain(with.joins.iter().map(|j| &j.relation)) {
            match factor {
                ast::TableFactor::NestedJoin { table_with_joins, .. } => table(table_with_joins, out),
                ast::TableFactor::Table { name, alias: None, .. } => {
                    out.extend(name.0.last().and_then(|p| p.as_ident()).map(fold))
                }
                ast::TableFactor::Table { alias: Some(alias), .. }
                | ast::TableFactor::Derived { alias: Some(alias), .. }
                | ast::TableFactor::Function { alias: Some(alias), .. }
                | ast::TableFactor::UNNEST { alias: Some(alias), .. } => out.extend([fold(&alias.name)]),
                _ => {}
            }
        }
    }
    match body {
        ast::SetExpr::Select(select) => select.from.iter().for_each(|t| table(t, out)),
        ast::SetExpr::SetOperation { left, right, .. } => {
            names(left, out);
            names(right, out);
        }
        _ => {}
    }
}

fn changed(e: &mut Expr) -> Option<Expr> {
    match e {
        Expr::BinaryOp { left, op, right } => {
            let (kind, turned) = match op {
                BinaryOperator::Arrow => (Kind::Get, false),
                BinaryOperator::LongArrow => (Kind::GetText, false),
                BinaryOperator::HashArrow => (Kind::Path, false),
                BinaryOperator::HashLongArrow => (Kind::PathText, false),
                BinaryOperator::Question => (Kind::Has, false),
                BinaryOperator::QuestionPipe => (Kind::HasAny, false),
                BinaryOperator::QuestionAnd => (Kind::HasAll, false),
                BinaryOperator::AtArrow => (Kind::Contains, false),
                BinaryOperator::ArrowAt => (Kind::Contains, true),
                BinaryOperator::PGOverlap => (Kind::Overlaps, false),
                _ => return None,
            };
            if turned {
                call(kind, &[right, left])
            } else {
                call(kind, &[left, right])
            }
        }
        // DataFusion does it with a list that is written in the query.
        Expr::AnyOp { right, .. } if matches!(bare(right), Expr::Array(_)) => None,
        Expr::AnyOp { left, compare_op, right, .. } if !is_query(right) => {
            call(Kind::Any, &[left, &format!("'{compare_op}'"), right])
        }
        Expr::AllOp { left, compare_op, right } if !is_query(right) => {
            call(Kind::All, &[left, &format!("'{compare_op}'"), right])
        }
        Expr::CompoundFieldAccess { root, access_chain } => {
            let of_list = match access_chain.first() {
                Some(AccessExpr::Subscript(Subscript::Index { index })) => {
                    !matches!(index, Expr::Value(v) if v.value.clone().into_string().is_some())
                }
                Some(AccessExpr::Subscript(Subscript::Slice { .. })) => true,
                _ => false,
            };
            if of_list && !matches!(bare(root), Expr::Array(_)) {
                **root = call(Kind::List, &[root])?;
            }
            None
        }
        Expr::Function(f) if OF_LISTS.iter().any(|n| f.name.to_string().eq_ignore_ascii_case(n)) => {
            let ast::FunctionArguments::List(args) = &mut f.args else { return None };
            if let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(first))) = args.args.first_mut() {
                if !matches!(bare(first), Expr::Array(_)) {
                    *first = call(Kind::List, &[first])?;
                }
            }
            // PostgreSQL gives NULL for an empty one.
            if f.name.to_string().eq_ignore_ascii_case("array_length") {
                return syntax::expression(&format!("nullif({f}, 0)")).ok();
            }
            None
        }
        _ => None,
    }
}

fn bare(mut e: &Expr) -> &Expr {
    while let Expr::Nested(inner) = e {
        e = inner;
    }
    e
}

fn is_query(e: &Expr) -> bool {
    matches!(bare(e), Expr::Subquery(_))
}

/// `{}` is an empty list and also an empty object: the type of the column says which one.
pub fn known_lists(node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let contains = KINDS.iter().find(|k| k.0 == Kind::Contains).expect("it is there").1;
    let inputs: Vec<LogicalPlan> = node.inputs().into_iter().cloned().collect();
    let names = NamePreserver::new(&node);
    node.map_expressions(|e| {
        let name = names.save(&e);
        let done = e.transform_up(|e| match e {
            Planned::ScalarFunction(mut f) if f.name() == contains => {
                let list = f.args.iter().any(|a| inputs.iter().any(|i| comes_from_a_list(a, i)));
                if list {
                    f.func = Arc::new(ScalarUDF::new_from_impl(Nested(Kind::ListContains)));
                }
                Ok(Transformed::new_transformed(Planned::ScalarFunction(f), list))
            }
            e => Ok(Transformed::no(e)),
        })?;
        Ok(done.update_data(|e| name.restore(e)))
    })
}

fn comes_from_a_list(e: &Planned, plan: &LogicalPlan) -> bool {
    match e {
        Planned::Alias(a) => comes_from_a_list(&a.expr, plan),
        Planned::Cast(c) => comes_from_a_list(&c.expr, plan),
        Planned::Column(c) => plan.schema().maybe_index_of_column(c).is_some_and(|i| is_list_there(plan, i)),
        _ => false,
    }
}

/// Whether the column at this place is a list in its database.
fn is_list_there(plan: &LogicalPlan, at: usize) -> bool {
    match plan {
        LogicalPlan::TableScan(scan) => {
            let Ok(table) = source_as_provider(&scan.source) else { return false };
            let name = plan.schema().field(at).name();
            table.downcast_ref::<RemoteTable>().is_some_and(|t| t.columns.iter().any(|c| c.name == *name && c.is_list()))
        }
        LogicalPlan::Projection(p) => comes_from_a_list(&p.expr[at], &p.input),
        LogicalPlan::Aggregate(a) => a.group_expr.get(at).is_some_and(|e| comes_from_a_list(e, &a.input)),
        LogicalPlan::Union(u) => u.inputs.iter().any(|i| is_list_there(i, at)),
        LogicalPlan::Join(j) => {
            let left = j.left.schema().fields().len();
            match j.join_type {
                JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => is_list_there(&j.right, at),
                _ if at < left => is_list_there(&j.left, at),
                _ if at - left < j.right.schema().fields().len() => is_list_there(&j.right, at - left),
                _ => false,
            }
        }
        LogicalPlan::Window(w) if at >= w.input.schema().fields().len() => false,
        LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Repartition(_)
        | LogicalPlan::Distinct(_)
        | LogicalPlan::Subquery(_)
        | LogicalPlan::Window(_) => plan.inputs().first().is_some_and(|i| is_list_there(i, at)),
        _ => false,
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Nested(Kind);

fn wrong(message: String) -> DataFusionError {
    DataFusionError::Execution(message)
}

fn is_list(ty: &DataType) -> bool {
    matches!(ty, DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..))
}

fn converted(array: &dyn Array, ty: &DataType) -> Result<ArrayRef> {
    Ok(cast_with_options(array, ty, &CastOptions { safe: false, ..CastOptions::default() })?)
}

fn texts(array: &dyn Array) -> Result<StringArray> {
    Ok(converted(array, &DataType::Utf8)?.as_string::<i32>().clone())
}

/// Reads a text only when it isn't the one of the row before, as with a constant.
struct Once<T> {
    text: String,
    read: Option<T>,
}

impl<T> Once<T> {
    fn new() -> Self {
        Once { text: String::new(), read: None }
    }

    fn of(&mut self, text: &str, read: impl Fn(&str) -> Result<T, String>) -> Result<&T> {
        if self.read.is_none() || self.text != text {
            self.read = Some(read(text).map_err(wrong)?);
            self.text = text.to_string();
        }
        Ok(self.read.as_ref().expect("just read"))
    }
}

type Items = Vec<Option<String>>;

/// The lists of a column, from its own type or from a text.
struct Lists {
    typed: Option<ArrayRef>,
    texts: Option<StringArray>,
    once: Once<Items>,
}

impl Lists {
    fn new(array: &ArrayRef) -> Result<Self> {
        let (mut typed, mut plain) = (None, None);
        if is_list(array.data_type()) {
            typed = Some(converted(array, &DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))))?);
        } else {
            plain = Some(texts(array)?);
        }
        Ok(Lists { typed, texts: plain, once: Once::new() })
    }

    fn row(&mut self, row: usize) -> Result<Option<Items>> {
        if let Some(lists) = &self.typed {
            let lists = lists.as_list::<i32>();
            return Ok(lists.is_valid(row).then(|| {
                let items = lists.value(row);
                items.as_string::<i32>().iter().map(|i| i.map(str::to_string)).collect()
            }));
        }
        let texts = self.texts.as_ref().expect("one of them");
        match texts.is_valid(row) {
            true => self.once.of(texts.value(row), list).cloned().map(Some),
            false => Ok(None),
        }
    }
}

impl ScalarUDFImpl for Nested {
    fn name(&self) -> &str {
        KINDS.iter().find(|(k, _)| *k == self.0).expect("every kind is there").1
    }

    fn signature(&self) -> &Signature {
        static ONE: LazyLock<Signature> = LazyLock::new(|| Signature::any(1, Volatility::Immutable));
        static TWO: LazyLock<Signature> = LazyLock::new(|| Signature::any(2, Volatility::Immutable));
        static THREE: LazyLock<Signature> = LazyLock::new(|| Signature::any(3, Volatility::Immutable));
        match self.0 {
            Kind::List | Kind::Same => &ONE,
            Kind::Any | Kind::All => &THREE,
            _ => &TWO,
        }
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(match self.0 {
            Kind::Get | Kind::GetText | Kind::Path | Kind::PathText => DataType::Utf8,
            Kind::Same => args[0].clone(),
            Kind::List if is_list(&args[0]) => args[0].clone(),
            Kind::List => DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            _ => DataType::Boolean,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if self.0 == Kind::Same {
            return Ok(args.args[0].clone());
        }
        let constant = args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if constant { 1 } else { args.number_rows };
        if rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(args.return_type())));
        }
        // An array without a type doesn't say that its values are NULL.
        let typed = |a: ArrayRef| if a.data_type().is_null() { converted(&a, &DataType::Utf8) } else { Ok(a) };
        let arrays = args.args.iter().map(|a| a.to_array(rows).and_then(typed)).collect::<Result<Vec<_>>>()?;
        let out: ArrayRef = match self.0 {
            Kind::List if is_list(arrays[0].data_type()) => arrays[0].clone(),
            Kind::List => {
                let mut out = ListBuilder::new(StringBuilder::new());
                let mut lists = Lists::new(&arrays[0])?;
                for row in 0..rows {
                    out.append_option(lists.row(row)?);
                }
                Arc::new(out.finish())
            }
            Kind::Any | Kind::All => Arc::new(self.compared(&arrays, rows)?),
            Kind::Get | Kind::GetText | Kind::Path | Kind::PathText => Arc::new(self.found(&arrays, rows)?),
            _ => Arc::new(self.tested(&arrays, rows)?),
        };
        Ok(match constant {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            false => ColumnarValue::Array(out),
        })
    }
}

impl Nested {
    fn found(&self, arrays: &[ArrayRef], rows: usize) -> Result<StringArray> {
        let documents = texts(&arrays[0])?;
        let mut once = Once::new();
        let by_path = matches!(self.0, Kind::Path | Kind::PathText);
        let index = match arrays[1].data_type().is_integer() {
            true => Some(converted(&arrays[1], &DataType::Int64)?),
            false => None,
        };
        let names = if by_path || index.is_some() { None } else { Some(texts(&arrays[1])?) };
        let mut paths = if by_path { Some(Lists::new(&arrays[1])?) } else { None };
        let mut out = StringBuilder::new();
        for row in 0..rows {
            if documents.is_null(row) || arrays[1].is_null(row) {
                out.append_null();
                continue;
            }
            let document: &Json = once.of(documents.value(row), json)?;
            let found = match (&mut paths, &index, &names) {
                (Some(paths), ..) => paths.row(row)?.and_then(|p| document.path(&p)),
                (_, Some(index), _) => document.item(index.as_primitive::<Int64Type>().value(row)),
                (.., Some(names)) => document.field(names.value(row)),
                _ => None,
            };
            out.append_option(match self.0 {
                Kind::GetText | Kind::PathText => found.and_then(Json::text),
                _ => found.map(Json::to_string),
            });
        }
        Ok(out.finish())
    }

    fn tested(&self, arrays: &[ArrayRef], rows: usize) -> Result<BooleanArray> {
        let mut out = BooleanBuilder::new();
        if matches!(self.0, Kind::Has | Kind::HasAny | Kind::HasAll) {
            let documents = texts(&arrays[0])?;
            let mut once = Once::new();
            let names = if self.0 == Kind::Has { Some(texts(&arrays[1])?) } else { None };
            let mut lists = if self.0 == Kind::Has { None } else { Some(Lists::new(&arrays[1])?) };
            for row in 0..rows {
                if documents.is_null(row) || arrays[1].is_null(row) {
                    out.append_null();
                    continue;
                }
                let document: &Json = once.of(documents.value(row), json)?;
                out.append_value(match (&names, &mut lists) {
                    (Some(names), _) => document.has(names.value(row)),
                    (_, Some(lists)) => {
                        let wanted = lists.row(row)?.unwrap_or_default();
                        let mut wanted = wanted.iter().flatten();
                        match self.0 {
                            Kind::HasAny => wanted.any(|n| document.has(n)),
                            _ => wanted.all(|n| document.has(n)),
                        }
                    }
                    _ => false,
                });
            }
            return Ok(out.finish());
        }
        // Lists, or JSON when both are text.
        let typed = self.0 == Kind::ListContains || arrays.iter().any(|a| is_list(a.data_type()));
        let numbers = arrays.iter().any(|a| match a.data_type() {
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => f.data_type().is_numeric(),
            _ => false,
        });
        let (mut a, mut b) = (Lists::new(&arrays[0])?, Lists::new(&arrays[1])?);
        let (mut left, mut right) = (Once::new(), Once::new());
        for row in 0..rows {
            if arrays.iter().any(|x| x.is_null(row)) {
                out.append_null();
                continue;
            }
            if let (Kind::Contains, false, Some(x), Some(y)) = (self.0, typed, &a.texts, &b.texts) {
                let read = |t: &str| Ok(json(t).ok());
                if let (Some(x), Some(y)) = (left.of(x.value(row), read)?, right.of(y.value(row), read)?) {
                    out.append_value(x.contains(y));
                    continue;
                }
            }
            let items = |lists: &mut Lists| -> Result<Items> {
                let items = lists.row(row)?.unwrap_or_default();
                Ok(match numbers {
                    true => items.into_iter().map(|i| i.map(|i| same_number(&i))).collect(),
                    false => items,
                })
            };
            let (x, y) = (items(&mut a)?, items(&mut b)?);
            // NULL isn't equal to anything, not even to itself.
            let there = |i: &Option<String>| i.is_some() && x.contains(i);
            out.append_value(if self.0 == Kind::Overlaps { y.iter().any(there) } else { y.iter().all(there) });
        }
        Ok(out.finish())
    }

    /// `x = any(list)`, where NULL is what nobody knows.
    fn compared(&self, arrays: &[ArrayRef], rows: usize) -> Result<BooleanArray> {
        let (value, ops, lists) = (&arrays[0], texts(&arrays[1])?, &arrays[2]);
        let op = if ops.is_valid(0) { ops.value(0) } else { "" };
        let kernel = match op {
            "=" => cmp::eq,
            "<>" | "!=" => cmp::neq,
            "<" => cmp::lt,
            "<=" => cmp::lt_eq,
            ">" => cmp::gt,
            ">=" => cmp::gt_eq,
            _ => return Err(wrong(format!("the operator {op} doesn't work with ANY and ALL of a list"))),
        };
        let own = value.data_type();
        let ty = match lists.data_type() {
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => comparison_coercion(own, f.data_type()),
            _ if own.is_floating() => Some(DataType::Float64),
            // The items may have a fraction where the value has none.
            _ if own.is_numeric() => Some(DataType::Decimal256(76, 30)),
            _ if own.is_null() => Some(DataType::Utf8),
            _ => Some(own.clone()),
        };
        let ty = ty.ok_or_else(|| wrong(format!("a value of type {own} can't be compared with the items of the list")))?;
        let value = converted(value, &ty)?;
        let mut texts = Lists::new(lists)?;
        let any = self.0 == Kind::Any;
        let mut out = BooleanBuilder::new();
        let mut last: Option<(Items, ArrayRef)> = None;
        for row in 0..rows {
            let Some(items) = texts.row(row)? else {
                out.append_null();
                continue;
            };
            if items.is_empty() {
                out.append_value(!any);
                continue;
            }
            if last.as_ref().is_none_or(|(l, _)| *l != items) {
                let array = StringArray::from_iter(items.iter());
                last = Some((items, converted(&array, &ty)?));
            }
            let items = &last.as_ref().expect("just set").1;
            let repeated = value.slice(row, 1);
            let found = kernel(&datafusion::arrow::array::Scalar::new(repeated), items)?;
            out.append_option(match any {
                _ if found.iter().any(|f| f == Some(any)) => Some(any),
                _ if found.null_count() > 0 => None,
                _ => Some(!any),
            });
        }
        Ok(out.finish())
    }
}
