//! PostgreSQL as the judge of the random queries.

use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use futures::StreamExt;
use sqlx::postgres::{PgPool, PgPoolOptions, PgRow};
use sqlx::{Column, Executor, Row, TypeInfo, ValueRef};
use trevo::application::engine::{message, Engine, Options, Outcome};

use super::random::{inserts, Cell, Query, Shape, Writer, COLUMNS};

const SERVER: &str = "postgres://trevo:trevo@127.0.0.1:56432";

pub fn seed() -> u64 {
    std::env::var("TREVO_RANDOM_SEED").ok().and_then(|s| s.parse().ok()).unwrap_or(1)
}

/// How many queries, when nobody says.
pub fn count(usual: usize) -> usize {
    let percent: usize = std::env::var("TREVO_RANDOM_QUERIES").ok().and_then(|s| s.parse().ok()).unwrap_or(100);
    usual * percent / 100
}

/// What Trevo says that it doesn't do.
pub fn refused(error: &str) -> bool {
    [
        "can't use columns of both sides of the join",
        "more than one new value for the same row",
        "has no primary key",
        "non UTF-8 data",
        "the date is outside the years",
    ]
    .iter()
    .any(|known| error.contains(known))
}

fn fell(error: &str) -> bool {
    ["ASE is terminating this process", "DB server closed connection"].iter().any(|known| error.contains(known))
}

#[derive(Clone, Copy, Debug)]
pub enum Way {
    /// Each database does what it can.
    There,
    /// Trevo does the joins and the groups.
    Here,
    /// With the constants as parameters.
    Parameters,
}

#[derive(Clone, Debug, PartialEq)]
enum Value {
    Null,
    Exact(String),
    Float(f64),
    Other(String),
}

impl Value {
    fn number(&self) -> Option<f64> {
        match self {
            Value::Exact(t) => t.parse().ok(),
            Value::Float(v) => Some(*v),
            _ => None,
        }
    }

    /// The judge gives more decimal places than Trevo.
    fn same(&self, ours: &Value) -> bool {
        if self == ours {
            return true;
        }
        let (Some(a), Some(b)) = (self.number(), ours.number()) else { return false };
        let close = (a - b).abs() <= 1e-9 * a.abs().max(b.abs()) || (a.is_nan() && b.is_nan());
        match (self, ours) {
            (Value::Exact(x), Value::Exact(y)) => {
                let places = |t: &str| t.split_once('.').map_or(0, |p| p.1.len()) as i32;
                let trim =
                    |t: &str| if t.contains('.') { t.trim_end_matches('0').trim_end_matches('.').to_string() } else { t.into() };
                // An average or a division, that never ends: half of the last place.
                trim(x) == trim(y) || (places(x) > 6 && (close || (a - b).abs() <= 0.501 * 10f64.powi(-places(y).max(4))))
            }
            _ => close || (a - b).abs() <= 1e-6,
        }
    }

    fn key(&self) -> (u8, String) {
        match (self, self.number()) {
            (Value::Null, _) => (0, String::new()),
            (_, Some(n)) => (1, format!("{:+030.5}", if n == 0.0 { 0.0 } else { n })),
            (Value::Other(t), _) => (2, t.clone()),
            _ => (3, String::new()),
        }
    }
}

fn moment(text: &str) -> String {
    let text = text.replace(' ', "T").replace("+00:00", "Z").replace("+00", "Z");
    let (text, zone) = text.strip_suffix('Z').map_or((text.as_str(), ""), |t| (t, "Z"));
    let text = if text.contains('.') { text.trim_end_matches('0').trim_end_matches('.') } else { text };
    format!("{text}{zone}")
}

fn judged(row: &PgRow) -> Vec<Value> {
    let cell = |i: usize| {
        let raw = row.try_get_raw(i).unwrap();
        if raw.is_null() {
            return Value::Null;
        }
        let text = raw.as_str().unwrap().to_string();
        match row.column(i).type_info().name() {
            "INT2" | "INT4" | "INT8" | "NUMERIC" => Value::Exact(text),
            "FLOAT4" | "FLOAT8" => Value::Float(text.parse().unwrap()),
            "BOOL" => Value::Other((text == "t").to_string()),
            "BYTEA" => Value::Other(text.trim_start_matches("\\x").to_string()),
            "TIME" | "TIMESTAMP" | "TIMESTAMPTZ" => Value::Other(moment(&text)),
            _ => Value::Other(text),
        }
    };
    (0..row.len()).map(cell).collect()
}

fn found(batches: &[RecordBatch]) -> Vec<Vec<Value>> {
    let cell = |c: &dyn Array, row: usize| {
        if c.is_null(row) {
            return Value::Null;
        }
        let text = array_value_to_string(c, row).unwrap();
        match c.data_type() {
            DataType::Null => Value::Null,
            DataType::Float32 | DataType::Float64 => Value::Float(text.parse().unwrap()),
            t if t.is_numeric() => Value::Exact(text),
            DataType::Timestamp(..) | DataType::Time64(_) => Value::Other(moment(&text)),
            _ => Value::Other(text),
        }
    };
    let rows = |b: &RecordBatch| (0..b.num_rows()).map(|r| b.columns().iter().map(|c| cell(c, r)).collect()).collect::<Vec<_>>();
    batches.iter().flat_map(rows).collect()
}

fn same_row(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.same(b))
}

fn same_rows(mut right: Vec<Vec<Value>>, mut ours: Vec<Vec<Value>>, ordered: bool) -> bool {
    if right.len() != ours.len() {
        return false;
    }
    let equal = |a: &[Vec<Value>], b: &[Vec<Value>]| a.iter().zip(b).all(|(a, b)| same_row(a, b));
    if ordered {
        return equal(&right, &ours);
    }
    let key = |r: &Vec<Value>| r.iter().map(Value::key).collect::<Vec<_>>();
    right.sort_by_cached_key(key);
    ours.sort_by_cached_key(key);
    // Rounding may have changed the order.
    equal(&right, &ours)
        || right.len() < 2000
            && right.iter().all(|r| match ours.iter().position(|o| same_row(r, o)) {
                Some(i) => {
                    ours.swap_remove(i);
                    true
                }
                None => false,
            })
}

fn shown(rows: &[Vec<Value>]) -> String {
    let cell = |v: &Value| match v {
        Value::Null => "∅".to_string(),
        Value::Exact(t) => t.clone(),
        Value::Float(v) => format!("{v:?}"),
        Value::Other(t) => format!("'{t}'"),
    };
    let line = |r: &Vec<Value>| r.iter().map(cell).collect::<Vec<_>>().join("|");
    format!("[{}] {:.400}", rows.len(), rows.iter().map(line).collect::<Vec<_>>().join(" ; "))
}

async fn ask(engine: &Engine, query: &Query, way: Way) -> Result<Vec<Vec<Value>>, String> {
    let (sql, params) = match way {
        Way::Parameters => query.with_parameters(),
        _ => (query.text(), vec![]),
    };
    let options = Options { params, run_at_source: Some(!matches!(way, Way::Here)), ..Options::default() };
    let rows = async {
        let Outcome::Rows(mut stream) = engine.perform(&sql, options).await? else { return Err("no rows".into()) };
        let mut batches = vec![];
        while let Some(batch) = stream.next().await {
            batches.push(batch.map_err(message)?);
        }
        Ok(found(&batches))
    };
    // What takes this long would never end with the tables of a company. A subquery that compares
    // every row with thousands of others needs more, without optimizations and in a slow machine.
    let limit = std::time::Duration::from_secs(if sql.contains(".r_l") { 120 } else { 20 });
    tokio::time::timeout(limit, rows).await.unwrap_or_else(|_| Err(format!("still running after {limit:?}")))
}

pub fn fixed(sql: &str) -> Query {
    Query::plain(sql)
}

pub struct Judge {
    pool: PgPool,
}

pub struct Trial(sqlx::Transaction<'static, sqlx::Postgres>);

impl Trial {
    pub async fn change(&mut self, sql: &str) -> Result<u64, String> {
        self.0.execute(sqlx::raw_sql(sql)).await.map(|r| r.rows_affected()).map_err(|e| e.to_string())
    }
    async fn returned(&mut self, sql: &str) -> Result<Vec<Vec<Value>>, String> {
        let rows = self.0.fetch_all(sqlx::raw_sql(sql)).await.map_err(|e| e.to_string())?;
        Ok(rows.iter().map(judged).collect())
    }
    pub async fn commit(self) {
        self.0.commit().await.unwrap();
    }
    pub async fn rollback(self) {
        self.0.rollback().await.unwrap();
    }
}

impl Judge {
    /// A database of its own, that compares texts by their bytes as Trevo does.
    pub async fn new(test: &str) -> Judge {
        let main = PgPoolOptions::new().max_connections(1).connect(&format!("{SERVER}/vendas")).await.unwrap();
        let name = format!("trevo_judge_{test}");
        main.execute(sqlx::raw_sql(&format!("drop database if exists {name} with (force)"))).await.unwrap();
        let create = format!("create database {name} template template0 encoding 'UTF8' lc_collate 'C' lc_ctype 'en_US.utf8'");
        main.execute(sqlx::raw_sql(&create)).await.unwrap();
        main.close().await;
        let options = PgPoolOptions::new().max_connections(6).acquire_timeout(std::time::Duration::from_secs(300));
        let options = options.after_connect(|c, _| {
            Box::pin(async move { c.execute("set time zone 'UTC'; set statement_timeout = '60s'").await.map(|_| ()) })
        });
        Judge { pool: options.connect(&format!("{SERVER}/{name}")).await.unwrap() }
    }

    pub async fn put(&self, shape: &Shape, table: &str, rows: &[Vec<Cell>]) {
        let name = format!("{}.{table}", shape.name);
        let mut all = vec![format!("create schema if not exists {}", shape.name), shape.create(&name, true)];
        if shape.name == "ora" {
            // Oracle keeps an empty text, and empty bytes, as NULL.
            all.push(format!(
                "create or replace function {0}.empty() returns trigger language plpgsql as $$ begin \
                 new.txt := nullif(new.txt, ''); new.gid := nullif(new.gid, ''); new.bin := nullif(new.bin, ''); \
                 return new; end $$; \
                 create trigger empty before insert or update on {name} for each row execute function {0}.empty()",
                shape.name
            ));
        }
        all.extend(inserts("copy", &name, rows));
        all.push(format!("analyze {name}"));
        for sql in all {
            self.pool.execute(sqlx::raw_sql(&sql)).await.unwrap_or_else(|e| panic!("{e}\n{sql:.900}"));
        }
    }

    pub async fn begin(&self) -> Trial {
        Trial(self.pool.begin().await.unwrap())
    }

    async fn right(&self, sql: &str) -> Result<Vec<Vec<Value>>, String> {
        let rows = self.pool.fetch_all(sqlx::raw_sql(sql)).await.map_err(|e| e.to_string())?;
        Ok(rows.iter().map(judged).collect())
    }

    /// What is wrong, if anything is.
    pub async fn difference(&self, engine: &Engine, query: &Query, way: Way) -> Option<String> {
        let right = self.right(&query.for_judge()).await;
        compare(&right, ask(engine, query, way).await, query)
    }
}

fn compare(right: &Result<Vec<Vec<Value>>, String>, ours: Result<Vec<Vec<Value>>, String>, query: &Query) -> Option<String> {
    let sql = query.text();
    match (right, ours) {
        (Err(_), _) => None,
        (Ok(_), Err(e)) if refused(&e) => None,
        (Ok(right), Err(e)) => Some(format!("  judge {}\n  trevo {e:.600}", shown(right))),
        (Ok(right), Ok(ours)) => {
            let (mut right, mut ours) = (right.clone(), ours);
            // Of a moment with a time zone and another without, these keep the type of the first.
            if [" except ", " intersect ", "nullif("].iter().any(|word| sql.contains(word)) {
                [&mut right, &mut ours].into_iter().flatten().flatten().for_each(|v| {
                    if let Value::Other(t) = v {
                        *t = t.trim_end_matches('Z').to_string();
                    }
                });
            }
            let texts = (shown(&right), shown(&ours));
            (!same_rows(right, ours, query.ordered)).then(|| format!("  judge {}\n  trevo {}", texts.0, texts.1))
        }
    }
}

/// Every query, in every way, gives what the judge gives.
pub async fn check(judge: &Judge, queries: Vec<Query>, ways: &[(&Engine, Way)], at_once: usize) {
    let total = queries.len();
    let one = async |query: &Query| {
        let right = judge.right(&query.for_judge()).await;
        if let Err(e) = &right {
            return (Some(e.clone()), vec![]);
        }
        let mut wrong = vec![];
        for (engine, way) in ways {
            let mut given = ask(engine, query, *way).await;
            // The small Sybase of the tests falls now and then. If the query is the reason, it falls again.
            if given.as_ref().is_err_and(|e| fell(e)) {
                eprintln!("the server ended the connection, once more: {way:?}: {}", query.text());
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                given = ask(engine, query, *way).await;
            }
            if let Some(difference) = compare(&right, given, query) {
                // One way is enough to see it.
                wrong.push(format!("{way:?}: {}\n{difference}", query.text()));
                break;
            }
        }
        (None, wrong)
    };
    // Planning takes most of the time, and doesn't wait for anything: it needs threads.
    let runtime = tokio::runtime::Handle::current();
    let next = std::sync::atomic::AtomicUsize::new(0);
    let worker = || {
        let mut done: Vec<(Option<String>, Vec<String>)> = vec![];
        while let Some(query) = queries.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)) {
            done.push(runtime.block_on(one(query)));
        }
        done
    };
    let results: Vec<_> = tokio::task::block_in_place(|| {
        std::thread::scope(|scope| {
            let workers: Vec<_> = (0..at_once).map(|_| scope.spawn(worker)).collect();
            workers.into_iter().flat_map(|w| w.join().unwrap()).collect()
        })
    });
    let failed: Vec<&String> = results.iter().filter_map(|r| r.0.as_ref()).collect();
    let wrong: Vec<&String> = results.iter().flat_map(|r| &r.1).collect();
    println!("{total} queries, {} that PostgreSQL refuses, {} wrong", failed.len(), wrong.len());
    // Otherwise nothing would be tested.
    assert!(failed.len() * 10 <= total, "{failed:#?}");
    let some: Vec<String> = wrong.iter().take(show()).map(|w| w.to_string()).collect();
    assert!(wrong.is_empty(), "{} wrong, with TREVO_RANDOM_SEED={}\n{}", wrong.len(), seed(), some.join("\n\n"));
}

/// Random changes in the table `r_w` of each of these. After each one, the whole table
/// is as in the judge. After a failure, it is as it was.
pub async fn changes(judge: &Judge, engine: &Engine, shapes: &[&Shape], targets: &[usize], tables: &'static [&'static str]) {
    let work = targets.iter().map(|target| async move {
        let s = shapes[*target];
        let mut writer = Writer::new(seed() + *target as u64, shapes.to_vec(), tables);
        writer.no_empty = s.name == "ora";
        let list: Vec<String> = COLUMNS.iter().map(|(c, _)| format!("{} as {c}", s.column("o", c))).collect();
        let everything = fixed(&format!("select {} from {}.r_w o order by 1", list.join(", "), s.name));
        let (mut done, mut refusals, mut wrong) = (0, 0, vec![]);
        for n in 0..count(120) {
            let change = writer.change(*target, "r_w", 1000 + n * 50);
            let (sql, params) = if n % 2 == 0 { (change.text(), vec![]) } else { change.with_parameters() };
            let mut trial = judge.begin().await;
            let mut given = None;
            let (right, ours) = match change.gives_rows() {
                true => {
                    let right = trial.returned(&change.for_judge()).await;
                    let ours = match engine.run(&sql, params, None).await {
                        Ok(Outcome::Rows(rows)) => {
                            let batches: Result<Vec<_>, _> = rows.collect::<Vec<_>>().await.into_iter().collect();
                            batches.map(|b| found(&b)).map_err(message)
                        }
                        Ok(_) => panic!("{sql} gave no rows"),
                        Err(e) => Err(e),
                    };
                    let count = |r: &Result<Vec<Vec<Value>>, String>| r.as_ref().map(|r| r.len() as u64).map_err(String::clone);
                    let counts = (count(&right), count(&ours));
                    if ours.is_ok() {
                        given = compare(&right, ours, &change);
                    }
                    counts
                }
                false => {
                    let right = trial.change(&change.for_judge()).await;
                    let ours = match engine.run(&sql, params, None).await {
                        Ok(Outcome::Changed(n)) => Ok(n),
                        Ok(_) => panic!("{sql} gave rows"),
                        Err(e) => Err(e),
                    };
                    (right, ours)
                }
            };
            // `big` is a number(19) there, with room for more than a bigint. Both start again, empty.
            if s.name == "ora" && ours.is_ok() && right.as_ref().is_err_and(|e| e.contains("bigint out of range")) {
                trial.rollback().await;
                let clear = fixed("delete from ora.r_w");
                engine.run(&clear.text(), vec![], None).await.map(drop).unwrap();
                let mut trial = judge.begin().await;
                trial.change(&clear.for_judge()).await.unwrap();
                trial.commit().await;
                refusals += 1;
                continue;
            }
            if let Some(difference) = given {
                wrong.push(format!("the rows of {}\n{difference}", change.text()));
            }
            match (&right, &ours) {
                (Ok(a), Ok(b)) if a == b => done += 1,
                (_, Err(e)) if right.is_err() || refused(e) => refusals += 1,
                _ => wrong.push(format!("{}\n  judge {right:?}\n  trevo {ours:?}", change.text())),
            }
            match ours.is_ok() && right.is_ok() {
                true => trial.commit().await,
                false => trial.rollback().await,
            }
            if let Some(difference) = judge.difference(engine, &everything, Way::There).await {
                wrong.push(format!("the table after {}\n  {right:?} {ours:?}\n{difference}", change.text()));
                // From here on, everything would be different.
                break;
            }
            if wrong.len() > 5 {
                break;
            }
        }
        println!("{}: {done} changes, {refusals} refused", s.name);
        // ClickHouse has no keys, and most of its updates need one.
        assert!(done * 3 >= count(120) || !wrong.is_empty(), "{}: only {done}", s.name);
        wrong.into_iter().map(|w| format!("{}: {w}", s.name)).collect::<Vec<_>>()
    });
    let wrong = futures::future::join_all(work).await.concat();
    assert!(wrong.is_empty(), "TREVO_RANDOM_SEED={}\n{}", seed(), wrong.join("\n\n"));
}

/// How many of the wrong ones are shown.
fn show() -> usize {
    std::env::var("TREVO_RANDOM_SHOW").ok().and_then(|v| v.parse().ok()).unwrap_or(12)
}
