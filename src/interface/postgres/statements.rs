//! What a client of PostgreSQL sends besides SQL for the tables: the control of the session
//! and of the cursors.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{self, visit_expressions, visit_relations, Expr};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;

#[derive(Debug, Clone, PartialEq)]
pub enum Command {
    /// With whether it is only for reading, when the client says it.
    Begin(Option<bool>),
    Commit,
    Rollback,
    Savepoint(String),
    Release(String),
    RollbackTo(String),
    /// `SET TRANSACTION` and what else only matters for whether the transaction may write.
    Access(Option<bool>),
    Set {
        name: String,
        value: String,
        local: bool,
    },
    Show(String),
    /// Of one setting, or of all of them.
    Reset(Option<String>),
    DiscardAll,
    Declare {
        name: String,
        query: String,
        hold: bool,
    },
    /// Without a count, everything that is left.
    Fetch {
        name: String,
        count: Option<usize>,
    },
    /// Without a name, all of them.
    Close(Option<String>),
    /// Accepted, and there is nothing to do.
    Nothing(&'static str),
}

/// The statements of a text, without the empty ones.
pub fn split(sql: &str) -> Vec<&str> {
    let bytes = sql.as_bytes();
    let (mut start, mut i, mut out) = (0, 0, vec![]);
    while i < bytes.len() {
        if bytes[i] == b';' {
            out.push(&sql[start..i]);
            start = i + 1;
            i += 1;
        } else {
            i = after(sql, i);
        }
    }
    out.push(&sql[start..]);
    out.into_iter().filter(|s| !bare(s).is_empty()).map(str::trim).collect()
}

/// Where what begins here ends: a text, a quoted name, a comment or one byte.
fn after(sql: &str, i: usize) -> usize {
    let bytes = sql.as_bytes();
    let until = |from: usize, end: &str| sql.get(from..).and_then(|t| t.find(end)).map_or(bytes.len(), |n| from + n + end.len());
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b >= 128;
    let before = |n: usize| i.checked_sub(n).map(|k| bytes[k]);
    match bytes[i] {
        // Two quotes together are a text that ends and another that begins, which is the same here.
        b'\'' => {
            let bars = matches!(before(1), Some(b'e' | b'E')) && !before(2).is_some_and(word);
            let mut k = i + 1;
            while k < bytes.len() && bytes[k] != b'\'' {
                k += if bars && bytes[k] == b'\\' { 2 } else { 1 };
            }
            (k + 1).min(bytes.len())
        }
        b'"' => until(i + 1, "\""),
        b'`' => until(i + 1, "`"),
        b'-' if bytes.get(i + 1) == Some(&b'-') => until(i, "\n"),
        b'/' if bytes.get(i + 1) == Some(&b'*') => {
            let (mut depth, mut k) = (1, i + 2);
            while depth > 0 && k < bytes.len() {
                match &bytes[k..] {
                    [b'/', b'*', ..] => (depth, k) = (depth + 1, k + 2),
                    [b'*', b'/', ..] => (depth, k) = (depth - 1, k + 2),
                    _ => k += 1,
                }
            }
            k
        }
        // `$$ ... $$` and `$tag$ ... $tag$`, but not `$1`.
        b'$' if !before(1).is_some_and(word) => {
            let tag = bytes[i + 1..].iter().take_while(|b| word(**b)).count();
            let opens = bytes.get(i + 1 + tag) == Some(&b'$') && !bytes[i + 1].is_ascii_digit();
            match opens {
                true => until(i + tag + 2, &sql[i..i + tag + 2]),
                false => i + 1,
            }
        }
        _ => i + 1,
    }
}

/// From the first word on, without the comments before it.
pub fn bare(sql: &str) -> &str {
    let mut rest = sql.trim_start();
    while rest.starts_with("--") || rest.starts_with("/*") {
        rest = rest[after(rest, 0)..].trim_start();
    }
    rest
}

/// The first word, in capital letters.
pub fn verb(sql: &str) -> String {
    bare(sql).chars().take_while(|c| c.is_ascii_alphabetic()).collect::<String>().to_uppercase()
}

fn name(text: &str) -> String {
    let text = text.trim();
    match text.strip_prefix('"').and_then(|t| t.strip_suffix('"')) {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None => text.to_lowercase(),
    }
}

/// The words of a text. What is between quotes is one.
fn words(text: &str) -> Vec<&str> {
    let (mut out, mut start, mut i) = (vec![], None, 0);
    while i < text.len() {
        let blank = text.as_bytes()[i].is_ascii_whitespace();
        if let (true, Some(from)) = (blank, start) {
            out.push(&text[from..i]);
            start = None;
        }
        if !blank {
            start = start.or(Some(i));
        }
        i = if blank { i + 1 } else { after(text, i) };
    }
    out.extend(start.map(|from| &text[from..]));
    out
}

/// Nothing for what goes to the engine.
pub fn command(sql: &str) -> Result<Option<Command>, String> {
    let text = bare(sql).trim_end();
    let words = words(text);
    let upper: Vec<String> = words.iter().map(|w| w.to_uppercase()).collect();
    let upper: Vec<&str> = upper.iter().map(String::as_str).collect();
    let after_word = |n: usize| words[n..].join(" ");
    Ok(Some(match upper[..] {
        ["BEGIN", ref modes @ ..] | ["START", "TRANSACTION", ref modes @ ..] => Command::Begin(access(modes)?),
        ["COMMIT" | "END"] | ["COMMIT" | "END", "WORK" | "TRANSACTION"] => Command::Commit,
        ["ROLLBACK" | "ABORT"] | ["ROLLBACK" | "ABORT", "WORK" | "TRANSACTION"] => Command::Rollback,
        ["SAVEPOINT", _, ..] => Command::Savepoint(name(&after_word(1))),
        ["RELEASE", "SAVEPOINT", _, ..] => Command::Release(name(&after_word(2))),
        ["RELEASE", _, ..] => Command::Release(name(&after_word(1))),
        ["ROLLBACK" | "ABORT", ref rest @ ..] if rest.contains(&"TO") => {
            let at = 2 + rest.iter().position(|w| *w == "TO").unwrap_or(0);
            let at = if upper.get(at) == Some(&"SAVEPOINT") && upper.len() > at + 1 { at + 1 } else { at };
            Command::RollbackTo(name(&after_word(at)))
        }
        ["COMMIT" | "END" | "ROLLBACK" | "ABORT" | "PREPARE", ..] => {
            return Err(format!("this statement isn't supported: {text}"));
        }
        ["COPY", ..] => return Err("COPY isn't supported; use SELECT and INSERT".into()),
        ["LISTEN" | "NOTIFY", ..] => return Err("notifications aren't supported".into()),
        ["SET", "TRANSACTION", ref modes @ ..] => Command::Access(access(modes)?),
        ["SET", "SESSION", "CHARACTERISTICS", "AS", "TRANSACTION", ref modes @ ..] => match access(modes)? {
            Some(only) => {
                let value = if only { "on" } else { "off" }.to_string();
                Command::Set { name: "default_transaction_read_only".into(), value, local: false }
            }
            None => Command::Nothing("SET"),
        },
        ["SET", scope @ ("SESSION" | "LOCAL"), _, ..] => set(&after_word(2), scope == "LOCAL")?,
        ["SET", _, ..] => set(&after_word(1), false)?,
        ["SHOW", "TRANSACTION", "ISOLATION", "LEVEL"] => Command::Show("transaction_isolation".into()),
        ["SHOW", "TIME", "ZONE"] => Command::Show("timezone".into()),
        ["SHOW", _] => Command::Show(name(words[1])),
        ["RESET", "ALL"] => Command::Reset(None),
        ["RESET", "TIME", "ZONE"] => Command::Reset(Some("timezone".into())),
        ["RESET", _] => Command::Reset(Some(name(words[1]))),
        ["DISCARD", "ALL"] => Command::DiscardAll,
        ["DISCARD", ..] => Command::Nothing("DISCARD"),
        ["DEALLOCATE", ..] => Command::Nothing("DEALLOCATE"),
        ["UNLISTEN", ..] => Command::Nothing("UNLISTEN"),
        ["CLOSE", "ALL"] => Command::Close(None),
        ["CLOSE", _] => Command::Close(Some(name(words[1]))),
        ["DECLARE", ..] => declare(text)?,
        ["FETCH", ..] => fetch(&words[1..], &upper[1..])?,
        ["MOVE", ..] => return Err("MOVE isn't supported".into()),
        _ => return Ok(None),
    }))
}

/// Whether it is only for reading. The isolation is the one of each database.
fn access(modes: &[&str]) -> Result<Option<bool>, String> {
    let mut only = None;
    let text = modes.join(" ").replace(',', " ");
    let mut words = text.split_whitespace().peekable();
    while let Some(word) = words.next() {
        match (word, words.peek().copied()) {
            ("READ", Some(what @ ("ONLY" | "WRITE"))) => {
                only = Some(what == "ONLY");
                words.next();
            }
            ("WORK" | "TRANSACTION" | "ISOLATION" | "LEVEL" | "READ" | "COMMITTED" | "UNCOMMITTED" | "REPEATABLE", _)
            | ("SERIALIZABLE" | "NOT" | "DEFERRABLE", _) => {}
            _ => return Err(format!("unknown way of beginning a transaction: {text}")),
        }
    }
    Ok(only)
}

fn set(text: &str, local: bool) -> Result<Command, String> {
    let first = text.split_whitespace().next().unwrap_or_default().to_uppercase();
    let rest = |n: usize| text.split_whitespace().skip(n).collect::<Vec<_>>().join(" ");
    let (key, value) = match first.as_str() {
        "TIME" => ("timezone".to_string(), rest(2)),
        "NAMES" => ("client_encoding".into(), rest(1)),
        "ROLE" => ("role".into(), rest(1)),
        "AUTHORIZATION" => ("session_authorization".into(), rest(1)),
        _ => {
            let equals = text.find('=').map(|i| (i, 1));
            let to = text.to_ascii_uppercase().find(" TO ").map(|i| (i, 4));
            let (at, size) = equals.into_iter().chain(to).min().ok_or_else(|| format!("can't understand SET {text}"))?;
            (name(&text[..at]), text[at + size..].trim().to_string())
        }
    };
    Ok(Command::Set { name: key, value: unquoted(&value), local })
}

/// One text loses its quotes. A list keeps them.
fn unquoted(value: &str) -> String {
    match value.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')) {
        Some(inner) if !inner.replace("''", "").contains('\'') => inner.replace("''", "'"),
        _ => value.to_string(),
    }
}

/// `DECLARE c [BINARY] [INSENSITIVE] [NO SCROLL] CURSOR [WITH | WITHOUT HOLD] FOR query`
fn declare(text: &str) -> Result<Command, String> {
    let wrong = || format!("can't understand {text}");
    let mut rest = text["DECLARE".len()..].trim_start();
    let end = match rest.starts_with('"') {
        true => after(rest, 0),
        false => rest.find(char::is_whitespace).ok_or_else(wrong)?,
    };
    let cursor = name(&rest[..end]);
    rest = rest[end..].trim_start();
    let mut hold = false;
    let mut last = String::new();
    loop {
        let (word, tail) = rest.split_once(char::is_whitespace).ok_or_else(wrong)?;
        let word = word.to_uppercase();
        rest = tail.trim_start();
        match word.as_str() {
            "FOR" => break,
            "BINARY" => return Err("binary cursors aren't supported".into()),
            "SCROLL" if last != "NO" => return Err("cursors only go forward; use NO SCROLL".into()),
            "HOLD" => hold = last == "WITH",
            "SCROLL" | "NO" | "CURSOR" | "WITH" | "WITHOUT" | "INSENSITIVE" | "ASENSITIVE" => {}
            _ => return Err(wrong()),
        }
        last = word;
    }
    Ok(Command::Declare { name: cursor, query: rest.to_string(), hold })
}

fn fetch(words: &[&str], upper: &[&str]) -> Result<Command, String> {
    let forward = "cursors only go forward: FETCH NEXT, FETCH n, FETCH FORWARD n or FETCH ALL";
    let (cursor, how) = upper.split_last().ok_or(forward)?;
    let _ = cursor;
    let how = match how {
        [rest @ .., "FROM" | "IN"] => rest,
        all => all,
    };
    let how = how.strip_prefix(&["FORWARD"]).unwrap_or(how);
    let count = match how {
        [] | ["NEXT"] => Some(1),
        ["ALL"] => None,
        [n] => Some(n.parse().map_err(|_| forward)?),
        _ => return Err(forward.into()),
    };
    Ok(Command::Fetch { name: name(words.last().ok_or(forward)?), count })
}

/// The tables that need no source.
const NEUTRAL: [&str; 4] = ["generate_series", "unnest", "regexp_split_to_table", "string_to_array"];

/// Whether it asks for the catalog of PostgreSQL. `own` says whether a name is a table of the user.
pub fn about_catalog(sql: &str, own: impl Fn(&str) -> bool) -> Result<bool, String> {
    let text = sql.to_lowercase();
    let hints = ["pg_", "information_schema", "current_", "session_user", "version", "::", "has_", "_setting", "set_config"];
    let also = ["format_type", "description", "to_reg", "inet_", "user", "txid", "quote_ident"];
    if !hints.iter().chain(&also).any(|h| text.contains(h)) {
        return Ok(false);
    }
    let Ok(mut parsed) = Parser::parse_sql(&PostgreSqlDialect {}, sql) else { return Ok(false) };
    let (Some(statement @ ast::Statement::Query(_)), true) = (parsed.pop(), parsed.is_empty()) else { return Ok(false) };
    let fold = |i: &ast::Ident| if i.quote_style.is_some() { i.value.clone() } else { i.value.to_lowercase() };
    let mut with = vec![];
    collect_with(&statement, &mut with);
    let (mut catalog, mut others) = (false, vec![]);
    let _ = visit_relations(&statement, |relation| {
        let parts: Vec<String> = relation.0.iter().filter_map(|p| p.as_ident()).map(fold).collect();
        match &parts[..] {
            [.., schema, _] if schema == "pg_catalog" || schema == "information_schema" => catalog = true,
            [table] if with.contains(table) || NEUTRAL.contains(&table.as_str()) => {}
            [table] if table.starts_with("pg_") && !own(table) => catalog = true,
            _ => others.push(relation.to_string()),
        }
        ControlFlow::<()>::Continue(())
    });
    if !others.is_empty() {
        return match catalog {
            true => Err(format!("one query can't have both the catalog of PostgreSQL and a table of a source: {}", others[0])),
            false => Ok(false),
        };
    }
    if catalog {
        return Ok(true);
    }
    // Without any table, by what it calls.
    let _ = visit_expressions(&statement, |e| {
        catalog |= match e {
            Expr::Function(f) => {
                let called = f.name.0.last().and_then(|p| p.as_ident()).map(fold).unwrap_or_default();
                const OURS: [&str; 17] = [
                    "version",
                    "current_database",
                    "current_catalog",
                    "current_schema",
                    "current_schemas",
                    "current_user",
                    "user",
                    "session_user",
                    "current_role",
                    "current_setting",
                    "set_config",
                    "format_type",
                    "obj_description",
                    "col_description",
                    "shobj_description",
                    "quote_ident",
                    "txid_current",
                ];
                let start = ["pg_", "has_", "to_reg", "inet_"].iter().any(|p| called.starts_with(p));
                OURS.contains(&called.as_str()) || start
            }
            Expr::Identifier(i) => ["current_user", "session_user", "current_catalog", "current_schema", "user", "current_role"]
                .contains(&fold(i).as_str()),
            Expr::Cast { data_type, .. } => {
                let ty = data_type.to_string().to_lowercase();
                ty.contains("reg") || ty == "oid" || ty == "name"
            }
            _ => false,
        };
        ControlFlow::<()>::Continue(())
    });
    Ok(catalog)
}

fn collect_with(statement: &ast::Statement, out: &mut Vec<String>) {
    struct Names<'a>(&'a mut Vec<String>);
    impl ast::Visitor for Names<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<()> {
            let tables = query.with.iter().flat_map(|w| &w.cte_tables);
            self.0.extend(tables.map(|t| match t.alias.name.quote_style {
                Some(_) => t.alias.name.value.clone(),
                None => t.alias.name.value.to_lowercase(),
            }));
            ControlFlow::Continue(())
        }
    }
    let _ = ast::Visit::visit(statement, &mut Names(out));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_semicolons_between_statements() {
        assert_eq!(split("select 1; select 2 ;"), ["select 1", "select 2"]);
        assert_eq!(split(" ; -- nothing\n; /* a; /* b; */ */ ;"), Vec::<&str>::new());
        for one in [
            "select 'a;''b;'",
            "select \"a;b\"",
            "select E'a\\';b'",
            "select $$a;b$$, $x$ $$;$$ $x$",
            "select 1 -- a;\n+ 1",
            "select /* ; /* ; */ ; */ 1",
            "select 'ação;' as é",
        ] {
            assert_eq!(split(one), [one]);
        }
        assert_eq!(split("select $1; select a$b;select 'x\\'; select 3").len(), 4);
        // Without an end, it all belongs to the last one.
        assert_eq!(split("select 'a; select 2"), ["select 'a; select 2"]);
        assert_eq!(split("select 1; select /* a; b").len(), 2);
    }

    #[test]
    fn commands() {
        let c = |sql: &str| command(sql).unwrap();
        let set = |name: &str, value: &str, local| Some(Command::Set { name: name.into(), value: value.into(), local });
        assert_eq!(c("BEGIN"), Some(Command::Begin(None)));
        assert_eq!(c("start transaction isolation level repeatable read, read only"), Some(Command::Begin(Some(true))));
        assert_eq!(c("begin transaction read write"), Some(Command::Begin(Some(false))));
        assert!(command("begin tomorrow").is_err());
        assert_eq!(c("/* pool */ commit"), Some(Command::Commit));
        assert_eq!(c("SET search_path TO sales, public"), set("search_path", "sales, public", false));
        assert_eq!(c("set local statement_timeout='5s'"), set("statement_timeout", "5s", true));
        assert_eq!(c("SET TIME ZONE 'UTC'"), set("timezone", "UTC", false));
        assert_eq!(c("set names 'utf8'"), set("client_encoding", "utf8", false));
        assert_eq!(c("set session characteristics as transaction read only"), set("default_transaction_read_only", "on", false));
        assert_eq!(c("show transaction isolation level"), Some(Command::Show("transaction_isolation".into())));
        let declared = Command::Declare { name: "c1".into(), query: "SELECT 1\nFROM t".into(), hold: false };
        assert_eq!(c("DECLARE c1 CURSOR FOR\nSELECT 1\nFROM t"), Some(declared));
        let held = Command::Declare { name: "A b".into(), query: "select 1".into(), hold: true };
        assert_eq!(c("declare \"A b\" no scroll cursor with hold for select 1"), Some(held));
        for (sql, count) in [("fetch 100 from c1", Some(100)), ("FETCH FORWARD 5 IN c1", Some(5)), ("fetch c1", Some(1))] {
            assert_eq!(c(sql), Some(Command::Fetch { name: "c1".into(), count }));
        }
        assert_eq!(c("fetch all from C1"), Some(Command::Fetch { name: "c1".into(), count: None }));
        assert_eq!(c("FETCH ALL FROM \"c 1\""), Some(Command::Fetch { name: "c 1".into(), count: None }));
        assert!(command("fetch backward 5 from c1").is_err());
        assert_eq!(c("savepoint A"), Some(Command::Savepoint("a".into())));
        assert_eq!(c("RELEASE \"_pg3_1\""), Some(Command::Release("_pg3_1".into())));
        for sql in ["rollback to a", "ROLLBACK TO SAVEPOINT \"a\"", "rollback work to savepoint a"] {
            assert_eq!(c(sql), Some(Command::RollbackTo("a".into())));
        }
        assert_eq!(c("select 1"), None);
        assert_eq!(c("execute on sales begin"), None);
        assert_eq!(verb("-- x\n insert into t"), "INSERT");
    }

    #[test]
    fn what_goes_to_the_catalog() {
        let asks = |sql: &str| about_catalog(sql, |name| name == "pg_mine").unwrap();
        for sql in [
            "select version()",
            "select current_database(), current_schema()",
            "select c.oid from pg_catalog.pg_class c where c.relname OPERATOR(pg_catalog.~) '^(a)$'",
            "select * from pg_class",
            "SELECT * FROM INFORMATION_SCHEMA.TABLES",
            "with a as (select * from pg_type) select * from a",
            "select 'a.b'::regclass",
            "select current_user",
        ] {
            assert!(asks(sql), "{sql}");
        }
        for sql in [
            "select 1",
            "select version from sales.releases",
            "select current_date",
            "select * from pg_mine",
            "select * from sales.pg_x",
            "select '1'::int",
            "select 'pg_class'",
            "insert into sales.users values (1)",
        ] {
            assert!(!asks(sql), "{sql}");
        }
        assert!(about_catalog("select * from pg_class, sales.orders", |_| false).is_err());
    }
}
