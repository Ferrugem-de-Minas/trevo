//! What the tests against real databases share.
#![allow(dead_code)]

pub mod judge;
pub mod random;

use std::sync::Arc;

use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::ScalarValue;
use futures::StreamExt;
use trevo::application::engine::{message, Engine, Outcome};
use trevo::infrastructure::{config::Config, sources::Connector};

/// dev/trevo.toml after a change. `None` without TREVO_TEST_DATABASES.
pub async fn configured(change: impl Fn(&str) -> String) -> Option<Engine> {
    if std::env::var("TREVO_TEST_DATABASES").is_err() {
        return None;
    }
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let config = change(&std::fs::read_to_string("dev/trevo.toml").unwrap());
    let engine = Engine::open(&Config::from_toml(&config).unwrap(), Arc::new(Connector::default())).await.unwrap();
    for m in engine.members.all().iter().filter(|m| m.name != "fora") {
        assert!(m.tables.is_ok(), "{}: {:?}", m.name, m.tables);
    }
    Some(engine)
}

/// A change gives no rows.
pub async fn run(e: &Engine, sql: &str, params: Vec<ScalarValue>) -> Result<Vec<RecordBatch>, String> {
    let mut stream = match e.run(sql, params, None).await? {
        Outcome::Rows(rows) => rows,
        Outcome::Changed(_) => return Ok(vec![]),
    };
    let mut out = vec![];
    while let Some(b) = stream.next().await {
        out.push(b.map_err(message)?);
    }
    Ok(out)
}

/// Rows as "a|b|c", with NULL as "∅".
pub async fn rows(e: &Engine, sql: &str) -> Vec<String> {
    text(&run(e, sql, vec![]).await.unwrap_or_else(|err| panic!("{sql}: {err}")))
}

pub fn text(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = vec![];
    for b in batches {
        for i in 0..b.num_rows() {
            let cell = |c: &Arc<dyn Array>| if c.is_null(i) { "∅".into() } else { array_value_to_string(c, i).unwrap() };
            out.push(b.columns().iter().map(cell).collect::<Vec<_>>().join("|"));
        }
    }
    out
}

pub async fn error(e: &Engine, sql: &str) -> String {
    run(e, sql, vec![]).await.expect_err(sql)
}

/// Sending a filter to the database never changes the result. A LIMIT below the
/// filter keeps it from being sent. Gives the number of conditions checked.
pub async fn filters_agree(e: &Engine, apart: &Engine, tables: &[&'static str]) -> usize {
    let mut conditions: Vec<(&str, String, Vec<ScalarValue>)> = vec![];
    for &table in tables {
        for batch in run(e, &format!("select * from {table}"), vec![]).await.unwrap() {
            for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
                let name = field.name();
                conditions.push((table, format!("{name} is null"), vec![]));
                conditions.push((table, format!("{name} is not null"), vec![]));
                for row in 0..batch.num_rows() {
                    let value = ScalarValue::try_from_array(column, row).unwrap();
                    if value.is_null() {
                        continue;
                    }
                    for op in ["=", "<>", "<", "<=", ">", ">="] {
                        conditions.push((table, format!("{name} {op} $1"), vec![value.clone()]));
                    }
                    conditions.push((table, format!("{name} in ($1, $2)"), vec![value.clone(), value]));
                }
            }
        }
    }
    let checked = conditions.len();
    let count = |e, from: String, condition: String, params| async move {
        let sql = format!("select count(*) from {from} where {condition}");
        let batches = run(e, &sql, params).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
        array_value_to_string(batches[0].column(0), 0).unwrap()
    };
    let checks = conditions.into_iter().map(|(table, condition, params)| async move {
        let local = count(e, format!("(select * from {table} limit 1000000)"), condition.clone(), params.clone()).await;
        // All in the database, and only as a sieve that Trevo applies again.
        let exact = count(e, table.into(), condition.clone(), params.clone()).await;
        let sieved = count(apart, table.into(), condition.clone(), params.clone()).await;
        (exact != local || sieved != local)
            .then(|| format!("{table}: {condition} {params:?}: {exact} and {sieved} instead of {local}"))
    });
    let wrong: Vec<String> = futures::stream::iter(checks).buffer_unordered(8).filter_map(|r| async { r }).collect().await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    checked
}

/// A join, a group or the first rows give the same whether they run in the
/// database or here. Gives the number of queries checked.
pub async fn sources_agree(e: &Engine, apart: &Engine, tables: &[&'static str]) -> usize {
    let mut queries: Vec<String> = vec![];
    for &table in tables {
        let id = if table == "metas.metas" { "cliente_id" } else { "id" };
        let sample = run(e, &format!("select * from {table} limit 1"), vec![]).await.unwrap();
        for field in sample[0].schema().fields() {
            let c = field.name();
            queries.push(format!("select {c}, count(*) from {table} group by {c}"));
            queries.push(format!("select distinct {c}, {id} from {table}"));
            queries.push(format!("select count({c}), count(distinct {c}) from {table}"));
            queries.push(format!("select a.{id}, b.{id}, b.{c} from {table} a join {table} b on a.{c} = b.{c}"));
            queries.push(format!("select a.{id}, b.{c} from {table} a left join {table} b on a.{c} = b.{c} and b.{id} > 1"));
            for order in ["asc nulls first", "asc nulls last", "desc nulls first", "desc nulls last"] {
                queries.push(format!("select {id}, {c} from {table} order by {c} {order}, {id} limit 2"));
            }
            for f in ["min", "max"] {
                queries.push(format!("select {f}({c}) from {table}"));
                queries.push(format!("select {f}({c}) from {table} where {id} > 1000"));
            }
            if field.data_type().is_numeric() {
                // Averaging integers beyond 2^53, PostgreSQL is exact and Trevo is not.
                let exact = !(field.data_type().is_integer() && c.ends_with("i8"));
                for f in ["sum", "avg"].into_iter().filter(|f| exact || *f == "sum") {
                    queries.push(format!("select {f}({c}) from {table}"));
                    queries.push(format!("select {f}({c}) from {table} where {id} > 1000"));
                    queries.push(format!("select {id} % 2, {f}({c}) from {table} group by 1"));
                }
            }
        }
    }
    let total = queries.len();
    let checks = queries.into_iter().map(|sql| async move {
        let of = |r: Result<Vec<RecordBatch>, String>| {
            r.map(|batches| {
                let mut rows = text(&batches);
                rows.sort();
                rows
            })
        };
        let (there, here) = (of(run(e, &sql, vec![]).await), of(run(apart, &sql, vec![]).await));
        let both_fail = there.is_err() && here.is_err();
        (there != here && !both_fail).then(|| format!("{sql}\n    there: {there:?}\n    here:  {here:?}"))
    });
    let wrong: Vec<String> = futures::stream::iter(checks).buffer_unordered(8).filter_map(|r| async { r }).collect().await;
    assert!(wrong.is_empty(), "{} of {total}\n{}", wrong.len(), wrong.join("\n"));
    total
}

/// Each step of EXPLAIN against what really came out of it. An estimate may be
/// wrong by the factor given, and small numbers by a few rows.
/// Gives the wrong steps.
pub async fn estimates_agree(e: &Engine, sql: &str, factor: f64) -> Vec<String> {
    let number = |text: &str| -> f64 {
        let mut parts = text.split(' ');
        let n: f64 = parts.next().unwrap().replace(',', "").parse().unwrap_or(f64::NAN);
        n * match parts.next() {
            Some("K") => 1e3,
            Some("M") => 1e6,
            _ => 1.0,
        }
    };
    let last = |rows: Vec<String>| rows.into_iter().next_back().unwrap();
    let estimate = last(rows(e, &format!("explain {sql}")).await);
    let real = last(rows(e, &format!("explain analyze {sql}")).await);
    let steps: Vec<(&str, f64)> = estimate
        .lines()
        .filter_map(|l| l.split_once(": rows="))
        .map(|(name, rest)| (name.trim(), number(rest.split(", cost").next().unwrap())))
        .collect();
    let found = real.split("metrics=[").skip(1).map(|m| match m.strip_prefix("output_rows=") {
        Some(rest) => number(rest.split([',', ']']).next().unwrap()),
        None => f64::NAN,
    });
    let found = found.collect::<Vec<_>>();
    assert_eq!(steps.len(), found.len(), "{sql}\n{estimate}\n{real}");
    let mut wrong = vec![];
    for (i, ((name, guess), real_rows)) in steps.iter().zip(&found).enumerate() {
        // Some steps don't count.
        if real_rows.is_nan() {
            continue;
        }
        // How the threads share the work, and so the groups that several of them find, changes every time.
        let shared = *name == "Repartition" || i > 0 && steps[i - 1].0 == "Repartition";
        let factor = if shared { factor.max(4.5) } else { factor };
        let close = (guess - real_rows).abs() <= 3.0 || (guess / real_rows <= factor && real_rows / guess <= factor);
        if !close {
            wrong.push(format!("{name}: {guess} instead of {real_rows}"));
        }
    }
    if !wrong.is_empty() {
        wrong.push(format!("{sql}\n{estimate}\n{real}\n"));
    }
    wrong
}

/// What each database received.
pub async fn sent(e: &Engine, sql: &str) -> String {
    rows(e, &format!("explain analyze {sql}")).await.join("\n")
}

const TEXTS: [&str; 24] = [
    "upper(T) = 'ABC'",
    "upper(T) = 'AÇÃO'",
    "upper(T) = 'JOSÉ'",
    "lower(T) = 'ana'",
    "lower(T) in ('ana', 'abc', 'josé')",
    "upper(T) like 'A%'",
    "upper(T) like '%N_'",
    "T like 'A%'",
    "T like '%a_'",
    "trim(T) = 'x'",
    "trim(T) = ''",
    "ltrim(rtrim(T)) = 'Ana'",
    "replace(T, 'a', 'b') = 'bnb'",
    "replace(T, 'A', '') = 'na'",
    "substr(T, 2) = 'na'",
    "substr(T, 2, 1) = 'n'",
    "left(T, 2) = 'Jo'",
    "right(T, 2) = 'na'",
    "T || '!' = 'Ana!'",
    "upper(T || '-' || T) = 'ANA-ANA'",
    "position('n' in T) = 2",
    "position('A' in T) = 0",
    "length(T) = 3",
    "length(upper(T)) > 2",
];

/// The same rows come out whether the condition runs there or here.
pub async fn texts_agree(e: &Engine, table: &str, column: &str, id: &str) {
    for condition in TEXTS {
        let condition = condition.replace('T', column);
        let there = rows(e, &format!("select {id} from {table} where {condition} order by 1")).await;
        // A LIMIT keeps the condition here.
        let all = format!("(select * from {table} offset 0 limit 1000) x");
        let here = rows(e, &format!("select {id} from {all} where {condition} order by 1")).await;
        assert_eq!(there, here, "{table}: {condition}");
    }
}

/// Dates and numbers over the table `tipos` that the tests of JDBC create.
pub async fn numbers_agree(e: &Engine, alone: &Engine, source: &str) {
    for query in [
        "select id from T where year(d) = 2026 and month(d) = 2 and day(d) = 28",
        "select id from T where hour(ts) = 13 and date_part('minute', ts) = 14 order by 1",
        "select id from T where quarter(d) = 1 order by 1",
        "select id from T where date_part('doy', d) = 59 or date_part('dow', d) = 1 order by 1",
        "select id from T where i8 + 1 > 0 or n * 2 < 0 order by 1",
        "select id from T where id % 2 = 1 and n + 0.5 > 1 order by 1",
        "select id % 2 as k, count(*), sum(n * 2) from T group by 1 order by 1",
        "select year(d) as y, count(*), max(id) from T group by 1 order by 1 nulls first",
    ] {
        let sql = query.replace('T', &format!("{source}.tipos"));
        assert_eq!(rows(e, &sql).await, rows(alone, &sql).await, "{sql}");
    }
}
