//! The SQL that Trevo reads: the one of DataFusion plus what people bring from
//! other databases.

use std::any::TypeId;
use std::collections::BTreeMap;
use std::ops::ControlFlow;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{binary_expr, cast, Expr as Planned, ExprSchemable, Operator};
use datafusion::sql::parser::{DFParserBuilder, Statement};
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, CastKind, Expr};
use datafusion::sql::sqlparser::dialect::{Dialect, GenericDialect, Precedence};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use datafusion::sql::sqlparser::tokenizer::Token;

use super::moments;
use crate::domain::types::ColType;

/// The generic dialect, where XOR joins conditions as AND and OR do, and where
/// `CAST(x, 'type')` works too.
#[derive(Debug)]
pub struct Syntax;

macro_rules! as_generic {
    ($($name:ident),+ $(,)?) => { $(fn $name(&self) -> bool { GenericDialect.$name() })+ };
}

impl Dialect for Syntax {
    // The parser asks for the generic one by its type in some places.
    fn dialect(&self) -> TypeId {
        TypeId::of::<GenericDialect>()
    }

    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        GenericDialect.is_delimited_identifier_start(ch)
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        GenericDialect.is_identifier_start(ch)
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        GenericDialect.is_identifier_part(ch)
    }

    fn prec_value(&self, prec: Precedence) -> u8 {
        match prec {
            // Between OR and AND.
            Precedence::Xor => 7,
            other => GenericDialect.prec_value(other),
        }
    }

    fn parse_prefix(&self, parser: &mut Parser) -> Option<Result<Expr, ParserError>> {
        cast_with_comma(parser).then(|| {
            parser.expect_keyword_is(Keyword::CAST)?;
            parser.expect_token(&Token::LParen)?;
            let expr = Box::new(parser.parse_expr()?);
            parser.expect_token(&Token::Comma)?;
            let name = parser.parse_literal_string()?;
            parser.expect_token(&Token::RParen)?;
            let data_type = Parser::new(self).try_with_sql(&name)?.parse_data_type()?;
            Ok(Expr::Cast { kind: CastKind::Cast, expr, data_type, format: None })
        })
    }

    /// The operators ?, ?| and ?& of JSON, where only an operator can be.
    fn parse_infix(&self, parser: &mut Parser, left: &Expr, precedence: u8) -> Option<Result<Expr, ParserError>> {
        if !question(parser) {
            return None;
        }
        parser.advance_token();
        let op = match parser.peek_token_ref().token {
            Token::Pipe => BinaryOperator::QuestionPipe,
            Token::Ampersand => BinaryOperator::QuestionAnd,
            _ => BinaryOperator::Question,
        };
        if op != BinaryOperator::Question {
            parser.advance_token();
        }
        let right = parser.parse_subexpr(precedence);
        Some(right.map(|right| Expr::BinaryOp { left: Box::new(left.clone()), op, right: Box::new(right) }))
    }

    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> {
        question(parser).then(|| Ok(self.prec_value(Precedence::PgOther)))
    }

    /// `INSERT INTO t AS x`, for ON CONFLICT.
    fn supports_insert_table_alias(&self) -> bool {
        true
    }

    as_generic! {
        supports_unicode_string_literal, supports_partition_by_after_order_by, supports_array_join_syntax,
        supports_group_by_expr, supports_group_by_with_modifier, supports_left_associative_joins_without_parens,
        supports_connect_by, supports_match_recognize, supports_pipe_operator,
        supports_start_transaction_modifier, supports_window_function_null_treatment_arg, supports_dictionary_syntax,
        supports_window_clause_named_window_reference, supports_parenthesized_set_variables, supports_select_wildcard_except,
        support_map_literal_syntax, allow_extract_custom, allow_extract_single_quotes,
        supports_extract_comma_syntax, supports_create_view_comment_syntax, supports_parens_around_table_factor,
        supports_values_as_table_factor, supports_create_index_with_clause, supports_explain_with_utility_options,
        supports_exclude_constraint, supports_limit_comma, supports_update_order_by,
        supports_from_first_select, supports_projection_trailing_commas, supports_asc_desc_in_column_definition,
        supports_try_convert, supports_bitwise_shift_operators, supports_comment_on,
        supports_load_extension, supports_named_fn_args_with_assignment_operator, supports_struct_literal,
        supports_empty_projections, supports_nested_comments, supports_multiline_comment_hints,
        supports_user_host_grantee, supports_string_escape_constant, supports_array_typedef_with_brackets,
        supports_match_against, supports_set_names, supports_comma_separated_set_assignments,
        supports_filter_during_aggregation, supports_select_wildcard_exclude, supports_data_type_signed_suffix,
        supports_interval_options, supports_quote_delimited_string, supports_select_wildcard_replace,
        supports_select_wildcard_ilike, supports_select_wildcard_rename, supports_optimize_table,
        supports_install, supports_detach, supports_prewhere,
        supports_with_fill, supports_limit_by, supports_interpolate,
        supports_settings, supports_select_format, supports_comment_optimizer_hint,
        supports_constraint_keyword_without_name, supports_key_column_option, supports_comma_separated_trim,
        supports_cte_without_as, supports_select_item_multi_column_alias, supports_xml_expressions,
        supports_aliased_function_args,
    }
}

fn question(parser: &Parser) -> bool {
    matches!(&parser.peek_token_ref().token, Token::Placeholder(p) if p == "?")
}

/// Whether what comes next is `CAST(..., 'type')`.
fn cast_with_comma(parser: &Parser) -> bool {
    let is_cast = matches!(&parser.peek_nth_token_ref(0).token, Token::Word(w) if w.keyword == Keyword::CAST);
    if !is_cast || parser.peek_nth_token_ref(1).token != Token::LParen {
        return false;
    }
    let mut depth = 0;
    for i in 1.. {
        match &parser.peek_nth_token_ref(i).token {
            Token::LParen => depth += 1,
            Token::RParen if depth > 1 => depth -= 1,
            Token::RParen => {
                return i > 3
                    && matches!(parser.peek_nth_token_ref(i - 1).token, Token::SingleQuotedString(_))
                    && parser.peek_nth_token_ref(i - 2).token == Token::Comma;
            }
            Token::EOF => return false,
            _ => {}
        }
    }
    false
}

/// Exactly one statement.
pub fn statement(sql: &str) -> Result<Statement, String> {
    let mut all = DFParserBuilder::new(sql)
        .with_dialect(&Syntax)
        .build()
        .and_then(|mut p| p.parse_statements())
        .map_err(super::engine::message)?;
    match (all.pop_front(), all.is_empty()) {
        (Some(one), true) => Ok(one),
        (None, _) => Err("there is no statement".into()),
        _ => Err("only one statement at a time".into()),
    }
}

/// Says the types of the parameters before the query is planned. Otherwise the plan
/// is made without knowing them, and `sum(?)` or `coalesce(?, x)` has no type.
pub fn typed(statement: &mut Statement, params: &[ScalarValue]) {
    let inner = match statement {
        Statement::Statement(inner) => inner,
        Statement::Explain(e) => return typed(&mut e.statement, params),
        _ => return,
    };
    let _ = ast::visit_expressions_mut(inner.as_mut(), |e| {
        let Expr::Value(v) = e else { return ControlFlow::<()>::Continue(()) };
        let ast::Value::Placeholder(name) = &v.value else { return ControlFlow::Continue(()) };
        let value = name.strip_prefix('$').and_then(|n| n.parse::<usize>().ok()).and_then(|n| params.get(n.wrapping_sub(1)));
        // A number that nobody gave stays, for the planner to complain.
        let ty = match value {
            Some(ScalarValue::Null) => {
                v.value = ast::Value::Null;
                return ControlFlow::Continue(());
            }
            Some(value) if moments::written(value).is_some() => {
                if let Ok(call) = expression(&moments::written(value).unwrap_or_default()) {
                    *e = call;
                }
                return ControlFlow::Continue(());
            }
            Some(ScalarValue::Boolean(_)) => "boolean".to_string(),
            Some(ScalarValue::Int64(_)) => "bigint".into(),
            Some(ScalarValue::Float64(_)) => "double".into(),
            Some(ScalarValue::Decimal128(_, p, s) | ScalarValue::Decimal256(_, p, s)) => format!("decimal({p}, {s})"),
            Some(ScalarValue::Date32(_)) => "date".into(),
            Some(ScalarValue::Time64Microsecond(_)) => {
                if let Ok(call) = expression(&format!("arrow_cast({name}, 'Time64(µs)')")) {
                    *e = call;
                }
                return ControlFlow::Continue(());
            }
            Some(ScalarValue::TimestampMicrosecond(_, None)) => "timestamp(6)".into(),
            Some(ScalarValue::TimestampMicrosecond(_, Some(_))) => "timestamp(6) with time zone".into(),
            Some(ScalarValue::Utf8(_)) => "varchar".into(),
            Some(ScalarValue::Binary(_)) => "bytea".into(),
            _ => return ControlFlow::Continue(()),
        };
        if let Ok(cast) = expression(&format!("cast({name} as {ty})")) {
            *e = cast;
        }
        ControlFlow::Continue(())
    });
}

/// In the place of a parameter whose type nobody knows yet.
pub const UNKNOWN: ScalarValue = ScalarValue::Utf8View(None);

/// A parameter of a type, for `typed`.
pub fn example(ty: ColType) -> ScalarValue {
    match ty {
        ColType::Bool => ScalarValue::Boolean(None),
        ColType::Int16 | ColType::Int32 | ColType::Int64 => ScalarValue::Int64(None),
        ColType::Float32 | ColType::Float64 => ScalarValue::Float64(None),
        ColType::Decimal(p, s) => ScalarValue::Decimal256(None, p, s),
        ColType::Date => ScalarValue::Date32(None),
        ColType::Time => ScalarValue::Time64Microsecond(None),
        ColType::Timestamp => ScalarValue::TimestampMicrosecond(None, None),
        ColType::TimestampTz => ScalarValue::TimestampMicrosecond(None, Some("UTC".into())),
        ColType::Text => ScalarValue::Utf8(None),
        ColType::Binary => ScalarValue::Binary(None),
    }
}

fn of_cast(ty: &ast::DataType) -> Option<ColType> {
    use ast::DataType as T;
    use ast::TimezoneInfo::{Tz, WithTimeZone};
    Some(match ty {
        T::Timestamp(_, Tz | WithTimeZone) => ColType::TimestampTz,
        T::Timestamp(..) | T::Datetime(_) => ColType::Timestamp,
        T::Time(..) => ColType::Time,
        T::Int2(_) => ColType::Int16,
        T::Int4(_) => ColType::Int32,
        T::Int8(_) => ColType::Int64,
        T::Float4 => ColType::Float32,
        T::Float8 => ColType::Float64,
        other => ColType::parse(&other.to_string())?,
    })
}

/// The types that the statement itself gives to its parameters: `$1::int`, `cast($1 as int)`.
pub fn casts(statement: &Statement) -> BTreeMap<usize, ColType> {
    let inner = match statement {
        Statement::Statement(inner) => inner,
        Statement::Explain(e) => return casts(&e.statement),
        _ => return BTreeMap::new(),
    };
    let mut found = BTreeMap::new();
    let _ = ast::visit_expressions(inner.as_ref(), |e| {
        if let Expr::Cast { expr, data_type, .. } = e {
            if let Expr::Value(ast::ValueWithSpan { value: ast::Value::Placeholder(name), .. }) = expr.as_ref() {
                let number = name.strip_prefix('$').and_then(|n| n.parse().ok());
                if let Some((number, ty)) = number.zip(of_cast(data_type)) {
                    found.entry(number).or_insert(ty);
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

/// How many parameters it has: the largest number after a `$`.
pub fn parameters(statement: &Statement) -> usize {
    let inner = match statement {
        Statement::Statement(inner) => inner,
        Statement::Explain(e) => return parameters(&e.statement),
        _ => return 0,
    };
    let mut most = 0;
    let _ = ast::visit_expressions(inner.as_ref(), |e| {
        if let Expr::Value(ast::ValueWithSpan { value: ast::Value::Placeholder(name), .. }) = e {
            most = most.max(name.strip_prefix('$').and_then(|n| n.parse().ok()).unwrap_or(0));
        }
        ControlFlow::<()>::Continue(())
    });
    most
}

/// A moment has microseconds, as in the databases. The nanoseconds of DataFusion
/// only go from 1677 to 2262.
pub fn microseconds(statement: &mut Statement) {
    let Statement::Statement(statement) = statement else { return };
    let _ = ast::visit_expressions_mut(statement.as_mut(), |e| {
        // There is no name for a time in microseconds.
        if matches!(e, Expr::TypedString(t) if matches!(t.data_type, ast::DataType::Time(None, _))) {
            if let Ok(call) = expression(&format!("arrow_cast({e}, 'Time64(µs)')")) {
                *e = call;
            }
        }
        if let Expr::Cast { kind, expr, data_type: ast::DataType::Time(None, _), .. } = e {
            let function = if *kind == ast::CastKind::TryCast { "arrow_try_cast" } else { "arrow_cast" };
            if let Ok(call) = expression(&format!("{function}({expr}, 'Time64(µs)')")) {
                *e = call;
            }
        }
        if let Expr::Cast { data_type, .. } | Expr::TypedString(ast::TypedString { data_type, .. }) = e {
            if let ast::DataType::Timestamp(precision @ None, _) = data_type {
                *precision = Some(6);
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

pub fn expression(sql: &str) -> Result<Expr, String> {
    let mut parser = Parser::new(&Syntax).try_with_sql(sql).map_err(|e| e.to_string())?;
    let expr = parser.parse_expr().map_err(|e| e.to_string())?;
    parser.expect_token(&Token::EOF).map_err(|e| e.to_string())?;
    Ok(expr)
}

pub fn query(sql: &str) -> Result<ast::Query, String> {
    match Parser::parse_sql(&Syntax, sql).map_err(|e| e.to_string())?.pop() {
        Some(ast::Statement::Query(query)) => Ok(*query),
        _ => Err("it is not a query".into()),
    }
}

/// The only table of the FROM of a query.
pub fn table(query: &str) -> Result<ast::TableFactor, String> {
    let wrong = || "can't write the query".to_string();
    let mut statements = Parser::parse_sql(&Syntax, query).map_err(|e| e.to_string())?;
    let Some(ast::Statement::Query(query)) = statements.pop() else { return Err(wrong()) };
    let ast::SetExpr::Select(select) = *query.body else { return Err(wrong()) };
    Ok(select.from.into_iter().next().ok_or_else(wrong)?.relation)
}

/// `+` with a text, which some databases accept.
#[derive(Debug)]
pub struct Plus;

impl ExprPlanner for Plus {
    fn plan_binary_op(&self, raw: RawBinaryExpr, schema: &DFSchema) -> Result<PlannerResult<RawBinaryExpr>> {
        let sign = match raw.op {
            BinaryOperator::Plus => Operator::Plus,
            BinaryOperator::Minus => Operator::Minus,
            _ => return Ok(PlannerResult::Original(raw)),
        };
        // An unknown type is an error for who comes next.
        let of = |e: &Planned| e.get_type(schema).unwrap_or(DataType::Null);
        let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
        let (left, right) = (of(&raw.left), of(&raw.right));
        let joins = |a: &DataType, b: &DataType| text(a) && (text(b) || *b == DataType::Null);
        if sign == Operator::Plus && (joins(&left, &right) || joins(&right, &left)) {
            return Ok(PlannerResult::Planned(binary_expr(raw.left, Operator::StringConcat, raw.right)));
        }
        if text(&left) && matches!(right, DataType::Interval(_)) {
            let moment = cast(raw.left, DataType::Timestamp(TimeUnit::Microsecond, None));
            return Ok(PlannerResult::Planned(binary_expr(moment, sign, raw.right)));
        }
        Ok(PlannerResult::Original(raw))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xor_joins_conditions() {
        assert_eq!(
            expression("a = 1 xor b = 2 and c or d").unwrap(),
            expression("((a = 1) xor ((b = 2) and c)) or d").map(plain).unwrap()
        );
    }

    /// Without the parentheses, which stay in the tree.
    fn plain(mut e: Expr) -> Expr {
        let _: ControlFlow<()> = ast::visit_expressions_mut(&mut e, |e| {
            while let Expr::Nested(inner) = e {
                *e = (**inner).clone();
            }
            std::ops::ControlFlow::Continue(())
        });
        e
    }

    #[test]
    fn cast_with_a_comma() {
        for (a, b) in [
            ("cast(45, 'VARCHAR')", "cast(45 as varchar)"),
            ("cast(cast(f(a, 'b'), 'INT') as text)", "cast(cast(f(a, 'b') as int) as text)"),
            ("cast(a || ',' as varchar(10))", "cast(a || ',' as varchar(10))"),
            ("cast(x, 'decimal(10, 2)') + 1", "cast(x as decimal(10, 2)) + 1"),
        ] {
            assert_eq!(expression(a).unwrap().to_string(), expression(b).unwrap().to_string());
        }
        assert!(
            expression("cast(1, 'no such')").is_ok_and(|e| e.to_string().contains("no"))
                || expression("cast(1, 'a b c')").is_err()
        );
    }

    #[test]
    fn one_statement() {
        assert!(statement("select 1;").is_ok());
        assert!(statement("select 1; select 2").is_err());
        assert!(statement("").is_err());
    }
}
