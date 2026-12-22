//! Functions defined as SQL: the ones that people expect from other databases,
//! and the ones in the configuration. A call is replaced by its definition
//! before planning, so it is as good as if it had been written in full, and may
//! even run in the database.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, visit_expressions, visit_expressions_mut, BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
    SelectItem, TrimWhereField, Value, VisitMut, VisitorMut,
};

use super::syntax;

/// name, definition. A name may appear again with another number of arguments.
const BUILT_IN: &[(&str, &str)] = &[
    ("year", "date_part('year', $1)"),
    ("month", "date_part('month', $1)"),
    ("day", "date_part('day', $1)"),
    ("hour", "date_part('hour', $1)"),
    ("minute", "date_part('minute', $1)"),
    ("second", "date_part('second', $1)"),
    ("quarter", "date_part('quarter', $1)"),
    ("dayofmonth", "date_part('day', $1)"),
    ("dayofyear", "date_part('doy', $1)"),
    // Sunday is 1.
    ("dayofweek", "date_part('dow', $1) + 1"),
    ("week", "date_part('week', $1)"),
    ("dateadd", "$1 + $2"),
    ("datesub", "$1 - $2"),
    ("date_add", "$1 + $2"),
    ("date_sub", "$1 - $2"),
    ("datediff", "cast((date_part('epoch', cast($1 as date)) - date_part('epoch', cast($2 as date))) / 86400 as bigint)"),
    ("curdate", "current_date"),
    ("curtime", "current_time"),
    ("sysdate", "now()"),
    ("group_concat", "string_agg(cast($1 as varchar), ',')"),
    ("iif", "case when $1 then $2 else $3 end"),
    ("ifnull", "coalesce($1, $2)"),
    ("isnull", "coalesce($1, $2)"),
    ("ucase", "upper($1)"),
    ("lcase", "lower($1)"),
    ("len", "character_length($1)"),
    // The function of DataFusion with this name takes them the other way round.
    ("position", "strpos($2, $1)"),
    ("charindex", "strpos($2, $1)"),
    ("locate", "strpos($2, $1)"),
    ("locate", "case strpos(substr($2, $3), $1) when 0 then 0 else strpos(substr($2, $3), $1) + $3 - 1 end"),
    ("charindex", "case strpos(substr($2, $3), $1) when 0 then 0 else strpos(substr($2, $3), $1) + $3 - 1 end"),
    ("char", "chr($1)"),
    ("ceiling", "ceil($1)"),
    ("sign", "signum($1)"),
    ("rand", "random()"),
    ("mod", "$1 % $2"),
    ("truncate", "trunc($1, $2)"),
    ("space", "repeat(' ', $1)"),
    ("getdate", "now()"),
    // To compare data between databases, where the same person has two spellings.
    ("match_text", "lower(btrim($1)) = lower(btrim($2))"),
    ("match_number", "abs($1 - $2) <= $3"),
    ("match_date", "abs(date_part('epoch', cast($1 as timestamp)) - date_part('epoch', cast($2 as timestamp))) <= $3"),
    (
        "similarity",
        "case when greatest(character_length($1), character_length($2)) = 0 then 1.0 else 1.0 - levenshtein(lower($1), lower($2)) \
         / cast(greatest(character_length($1), character_length($2)) as double) end",
    ),
];

#[derive(Debug, Clone)]
struct Function {
    arity: usize,
    body: Expr,
}

#[derive(Debug, Clone)]
pub struct Functions(BTreeMap<String, Vec<Function>>);

impl Functions {
    /// The built-in ones plus `extra`, which wins when the name is the same.
    pub fn new(extra: &BTreeMap<String, String>) -> Result<Self, String> {
        let mut all: BTreeMap<String, Vec<Function>> = BTreeMap::new();
        let read = |name: &str, body: &str| parse(body).map_err(|e| format!("function {name}: {e}"));
        for (name, body) in BUILT_IN {
            all.entry(name.to_string()).or_default().push(read(name, body)?);
        }
        for (name, body) in extra {
            all.insert(name.clone(), vec![read(name, body)?]);
        }
        let everything = Functions(all.clone());
        // One may use others, but not itself.
        for (name, forms) in &mut all {
            for form in forms {
                let mut depth = 0;
                while everything.expand(&mut form.body)? {
                    depth += 1;
                    if depth > 16 {
                        return Err(format!("function {name}: the definition refers to itself"));
                    }
                }
            }
        }
        Ok(Functions(all))
    }

    pub fn has(&self, name: &str) -> bool {
        self.0.contains_key(name)
    }

    /// Leaves the name for somebody else.
    pub fn forget(&mut self, name: &str) {
        self.0.remove(name);
    }

    /// Replaces the calls in a statement.
    pub fn apply(&self, statement: &mut Statement) -> Result<(), String> {
        match statement {
            Statement::Statement(s) => {
                // The name of the column is what was written, not the definition.
                let _ = VisitMut::visit(s.as_mut(), &mut KeepNames(self));
                self.expand(s.as_mut()).map(|_| ())
            }
            Statement::Explain(e) => self.apply(&mut e.statement),
            _ => Ok(()),
        }
    }

    fn expand(&self, node: &mut impl VisitMut) -> Result<bool, String> {
        let mut changed = false;
        // Children come first, so an argument is already expanded when it is moved.
        let result = visit_expressions_mut(node, |e| {
            if let Expr::BinaryOp { op, .. } = e {
                if *op == BinaryOperator::Xor {
                    let Expr::BinaryOp { left, right, .. } = std::mem::replace(e, Expr::Value(Value::Null.into())) else {
                        unreachable!()
                    };
                    let (left, right) = (Box::new(Expr::Nested(left)), Box::new(Expr::Nested(right)));
                    *e = Expr::Nested(Box::new(Expr::BinaryOp { left, op: BinaryOperator::NotEq, right }));
                }
                return ControlFlow::Continue(());
            }
            if let Err(e) = trim(e).and_then(|()| date_format(e)) {
                return ControlFlow::Break(e);
            }
            let Some((name, forms, args)) = self.call(e) else { return ControlFlow::Continue(()) };
            let Some(function) = forms.iter().find(|f| f.arity == args.len()) else {
                let known: Vec<_> = forms.iter().map(|f| f.arity.to_string()).collect();
                return ControlFlow::Break(format!("{name}() takes {} arguments, not {}", known.join(" or "), args.len()));
            };
            let mut body = function.body.clone();
            let _: ControlFlow<()> = visit_expressions_mut(&mut body, |inner| {
                if let Some(n) = placeholder(inner) {
                    *inner = Expr::Nested(Box::new(args[n - 1].clone()));
                }
                ControlFlow::Continue(())
            });
            *e = Expr::Nested(Box::new(body));
            changed = true;
            ControlFlow::Continue(())
        });
        match result {
            ControlFlow::Break(e) => Err(e),
            ControlFlow::Continue(()) => Ok(changed),
        }
    }

    fn call(&self, e: &Expr) -> Option<(String, &[Function], Vec<Expr>)> {
        let Expr::Function(f) = e else { return None };
        let [part] = &f.name.0[..] else { return None };
        let name = part.as_ident()?.value.to_lowercase();
        let function = self.0.get(&name)?;
        let args = match &f.args {
            FunctionArguments::List(list) if list.duplicate_treatment.is_none() && f.over.is_none() && f.filter.is_none() => {
                let args = list.args.iter().map(|a| match a {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e.clone()),
                    _ => None,
                });
                args.collect::<Option<Vec<_>>>()?
            }
            _ => return None,
        };
        Some((name, function, args))
    }
}

struct KeepNames<'a>(&'a Functions);

impl VisitorMut for KeepNames<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<()> {
        fn selects(body: &mut ast::SetExpr, f: &mut dyn FnMut(&mut ast::Select)) {
            match body {
                ast::SetExpr::Select(s) => f(s),
                ast::SetExpr::SetOperation { left, right, .. } => {
                    selects(left, f);
                    selects(right, f);
                }
                _ => {}
            }
        }
        selects(&mut query.body, &mut |select| {
            for item in &mut select.projection {
                let SelectItem::UnnamedExpr(expr) = item else { continue };
                let uses = visit_expressions(expr, |e| match self.0.call(e) {
                    Some(_) => ControlFlow::Break(()),
                    None => ControlFlow::Continue(()),
                });
                if uses.is_break() {
                    let alias = Ident::with_quote('"', expr.to_string().replace('"', ""));
                    *item = SelectItem::ExprWithAlias { expr: expr.clone(), alias };
                }
            }
        });
        ControlFlow::Continue(())
    }
}

fn placeholder(e: &Expr) -> Option<usize> {
    let Expr::Value(v) = e else { return None };
    let Value::Placeholder(p) = &v.value else { return None };
    p.strip_prefix('$')?.parse().ok().filter(|n| *n > 0)
}

/// `trim(text, 'LEADING', 'characters')`, with the last two optional.
fn trim(e: &mut Expr) -> Result<(), String> {
    let Expr::Trim { trim_where, trim_what, trim_characters, .. } = e else { return Ok(()) };
    let Some(mut args) = trim_characters.take() else { return Ok(()) };
    let place = match &args[0] {
        Expr::Value(v) => match v.value.clone().into_string().unwrap_or_default().to_uppercase().as_str() {
            "BOTH" => Some(TrimWhereField::Both),
            "LEADING" => Some(TrimWhereField::Leading),
            "TRAILING" => Some(TrimWhereField::Trailing),
            _ => None,
        },
        _ => None,
    };
    if place.is_some() {
        args.remove(0);
        *trim_where = place;
    }
    if args.len() > 1 {
        return Err("trim() takes the text, maybe 'BOTH', 'LEADING' or 'TRAILING', and maybe the characters to remove".into());
    }
    *trim_what = args.pop().map(Box::new);
    Ok(())
}

/// `to_char(d, 'YYYY-MM')`: DataFusion only knows the formats with %, and would
/// give the letters back.
fn date_format(e: &mut Expr) -> Result<(), String> {
    let Expr::Function(f) = e else { return Ok(()) };
    let [part] = &f.name.0[..] else { return Ok(()) };
    let name = part.as_ident().map(|i| i.value.to_lowercase()).unwrap_or_default();
    if !matches!(name.as_str(), "to_char" | "to_date" | "to_timestamp") {
        return Ok(());
    }
    let FunctionArguments::List(list) = &mut f.args else { return Ok(()) };
    let [_, FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(format)))] = &mut list.args[..] else { return Ok(()) };
    let Value::SingleQuotedString(text) = &mut format.value else { return Ok(()) };
    if !text.contains('%') {
        *text = strftime(text).ok_or_else(|| {
            format!("{name}() doesn't know the format '{text}'; use YYYY, MM, DD, HH24, MI, SS, MON and others like them, or %Y-%m-%d")
        })?;
    }
    Ok(())
}

/// From the formats of Oracle and PostgreSQL to the ones with %.
fn strftime(format: &str) -> Option<String> {
    const PARTS: [(&str, &str); 14] = [
        ("YYYY", "%Y"),
        ("YY", "%y"),
        ("MM", "%m"),
        ("MON", "%b"),
        ("MI", "%M"),
        ("MS", "%3f"),
        ("DDD", "%j"),
        ("DD", "%d"),
        ("DY", "%a"),
        ("HH24", "%H"),
        ("HH12", "%I"),
        ("SS", "%S"),
        ("US", "%6f"),
        ("AM", "%p"),
    ];
    let mut out = String::new();
    let mut rest = format;
    while let Some(first) = rest.chars().next() {
        if first == '"' {
            let (literal, after) = rest[1..].split_once('"')?;
            out.push_str(literal);
            rest = after;
        } else if first.is_ascii_alphabetic() {
            // The case of names, as in MON or Mon, is not kept: only Mon is what %b gives.
            let (name, part) = PARTS.iter().find(|(p, _)| rest.get(..p.len()).is_some_and(|r| r.eq_ignore_ascii_case(p)))?;
            let written = &rest[..name.len()];
            let named = matches!(*name, "MON" | "DY");
            if named && written[1..].bytes().any(|b| b.is_ascii_uppercase()) || named && !first.is_ascii_uppercase() {
                return None;
            }
            // What follows must not be the rest of another word, as in MONTH.
            if rest[name.len()..].starts_with("th") || rest[name.len()..].starts_with("TH") {
                return None;
            }
            out.push_str(part);
            rest = &rest[name.len()..];
        } else {
            out.push(first);
            rest = &rest[first.len_utf8()..];
        }
    }
    Some(out)
}

fn parse(body: &str) -> Result<Function, String> {
    let expr = syntax::expression(body)?;
    let mut arity = 0;
    let _: ControlFlow<()> = visit_expressions(&expr, |e| {
        arity = arity.max(placeholder(e).unwrap_or(0));
        ControlFlow::Continue(())
    });
    Ok(Function { arity, body: expr })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn expand(sql: &str, extra: &[(&str, &str)]) -> Result<String, String> {
        let extra = extra.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect();
        let mut statement = syntax::statement(sql)?;
        Functions::new(&extra)?.apply(&mut statement)?;
        Ok(statement.to_string())
    }

    #[test]
    fn calls_become_their_definition() {
        assert_eq!(
            expand("select a from t where YEAR(d) = 1", &[]).unwrap(),
            "SELECT a FROM t WHERE (date_part('year', (d))) = 1"
        );
        assert_eq!(
            expand("select twice(twice(a)) from t", &[("twice", "$1 * 2")]).unwrap(),
            "SELECT ((((a) * 2)) * 2) AS \"twice(twice(a))\" FROM t"
        );
        assert_eq!(expand("select 1 where a xor b", &[]).unwrap(), "SELECT 1 WHERE ((a) <> (b))");
        assert_eq!(expand("select 1 where locate(a, b) = 1", &[]).unwrap(), "SELECT 1 WHERE (strpos((b), (a))) = 1");
    }

    #[test]
    fn formats_of_dates() {
        assert_eq!(strftime("YYYY-MM-DD\"T\"HH24:MI:SS.MS").unwrap(), "%Y-%m-%dT%H:%M:%S.%3f");
        assert_eq!(strftime("dd/mm/yy").unwrap(), "%d/%m/%y");
        assert_eq!(strftime("DD Mon").unwrap(), "%d %b");
        for unknown in ["MONTH", "Month", "MON", "J", "\"abc"] {
            assert_eq!(strftime(unknown), None, "{unknown}");
        }
    }

    #[test]
    fn forms_of_trim() {
        for (written, meant) in [
            ("trim(a, 'both', 'xy')", "TRIM(BOTH 'xy' FROM a)"),
            ("trim(a, 'LEADING')", "TRIM(LEADING a)"),
            ("trim(a, 'xy')", "TRIM('xy' FROM a)"),
            ("trim(a)", "TRIM(a)"),
        ] {
            assert_eq!(expand(&format!("select 1 where {written} = b"), &[]).unwrap(), format!("SELECT 1 WHERE {meant} = b"));
        }
        assert!(expand("select 1 where trim(a, 'x', 'y') = b", &[]).is_err());
    }

    #[test]
    fn one_may_use_another_but_not_itself() {
        let four = expand("select 1 where f4(a) = 1", &[("f4", "f2(f2($1))"), ("f2", "$1 * 2")]).unwrap();
        assert!(!four.contains("f2"), "{four}");
        let endless = expand("select 1", &[("a", "b($1)"), ("b", "a($1)")]).unwrap_err();
        assert!(endless.contains("refers to itself"), "{endless}");
    }

    #[test]
    fn mistakes() {
        assert_eq!(expand("select year(a, b) from t", &[]).unwrap_err(), "year() takes 1 arguments, not 2");
        assert!(expand("select 1", &[("f", "$1 +")]).unwrap_err().starts_with("function f:"));
        assert!(expand("select 1", &[("f", "$1; drop")]).is_err());
    }
}
