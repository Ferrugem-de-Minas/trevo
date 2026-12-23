//! Random queries and changes over every database of dev/docker-compose.yml at the
//! same time. PostgreSQL has a copy of the tables, and says what is right.
//! See tests/common/random.rs, and tests/federation.rs for how to run them.

mod common;

use std::path::{Path, PathBuf};

use common::judge::{changes, check, seed, Judge, Way};
use common::random::{inserts, kept, large, small, Cell, Dice, Shape, Writer, COLUMNS, SHAPES, STATE};
use mongodb::bson::{doc, Binary, Bson, Document};
use trevo::application::engine::Engine;
use trevo::infrastructure::{config::Config, sources::Connector};

const SMALL: [&str; 2] = ["r_a", "r_b"];
const LARGE: [&str; 1] = ["r_l"];

fn folder(name: &str) -> PathBuf {
    Path::new(env!("CARGO_TARGET_TMPDIR")).join(name)
}

async fn open(test: &str, options: &str) -> Engine {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let place = folder(&format!("random-{test}"));
    std::fs::create_dir_all(place.join("csv")).unwrap();
    let toml = format!(
        "{options}
        [sources]
        pg = {{ url = 'postgres://trevo:trevo@127.0.0.1:56432/vendas', writable = true }}
        my = {{ url = 'mysql://trevo:trevo@127.0.0.1:56306/crm', writable = true }}
        ma = {{ url = 'mariadb://trevo:trevo@127.0.0.1:56307/crm', writable = true }}
        ch = {{ url = 'clickhouse://trevo:trevo@127.0.0.1:56123/eventos', writable = true }}
        lt = {{ url = 'sqlite:{0}/lt.db', writable = true }}
        cs = 'file:{0}/csv'
        mg = 'mongodb://trevo:trevo@127.0.0.1:56017/loja?authSource=admin'",
        place.display()
    );
    let engine = Engine::open(&Config::from_toml(&toml).unwrap(), std::sync::Arc::new(Connector::default())).await.unwrap();
    for m in engine.members.all() {
        assert!(m.tables.is_ok(), "{}: {:?}", m.name, m.tables);
    }
    engine
}

fn document(row: &[Cell]) -> Document {
    let mut out = Document::new();
    for ((name, _), cell) in COLUMNS.iter().zip(row) {
        let value = match (*name, cell) {
            (_, None) => Bson::Null,
            ("id" | "k", Some(v)) => Bson::Int32(v.parse().unwrap()),
            ("big", Some(v)) => Bson::Int64(v.parse().unwrap()),
            ("amt" | "dbl", Some(v)) => Bson::Double(v.parse().unwrap()),
            ("ok", Some(v)) => Bson::Boolean(v == "true"),
            ("bin", Some(v)) => {
                let bytes = (0..v.len() / 2).map(|i| u8::from_str_radix(&v[i * 2..i * 2 + 2], 16).unwrap()).collect();
                Bson::Binary(Binary { subtype: mongodb::bson::spec::BinarySubtype::Generic, bytes })
            }
            (_, Some(v)) => Bson::String(v.clone()),
        };
        out.insert(*name, value);
    }
    out
}

/// The same tables in the seven sources and in the judge.
async fn fill(test: &str, judge: &Judge, tables: &[(&str, Vec<Vec<Cell>>)], shapes: &[&Shape]) {
    let _ = std::fs::remove_dir_all(folder(&format!("random-{test}")));
    let place = folder(&format!("random-{test}"));
    std::fs::create_dir_all(&place).unwrap();
    std::fs::File::create(place.join("lt.db")).unwrap();
    let engine = open(test, "").await;
    let mongo = mongodb::Client::with_uri_str("mongodb://trevo:trevo@127.0.0.1:56017/loja?authSource=admin").await.unwrap();
    engine.execute_on("pg", STATE).await.unwrap();
    for shape in shapes {
        for (n, (table, data)) in tables.iter().enumerate() {
            // Not the same rows in every source.
            let data = match data.is_empty() {
                true => small(
                    &mut Dice(seed() ^ (n as u64 * 100 + shape.name.as_bytes()[0] as u64 * 7 + shape.name.as_bytes()[1] as u64)),
                    14,
                ),
                false => data.clone(),
            };
            let data = kept(shape.name, data);
            judge.put(shape, table, &data).await;
            match shape.name {
                "cs" => {
                    let mut file = csv::Writer::from_path(place.join("csv").join(format!("{table}.csv"))).unwrap();
                    file.write_record(COLUMNS.map(|c| c.0)).unwrap();
                    for row in &data {
                        let line = row.iter().zip(COLUMNS).map(|(cell, (name, _))| match (name, cell.as_deref()) {
                            ("bin", Some("61")) => "a",
                            ("bin", Some("5c27")) => "\\'",
                            (_, cell) => cell.unwrap_or(""),
                        });
                        file.write_record(line).unwrap();
                    }
                    file.flush().unwrap();
                }
                "mg" => {
                    let collection = mongo.database("loja").collection::<Document>(table);
                    collection.drop().await.unwrap();
                    collection.insert_many(data.iter().map(|r| document(r))).await.unwrap();
                    collection.create_index(mongodb::IndexModel::builder().keys(doc! { "id": 1 }).build()).await.unwrap();
                }
                name => {
                    let _ = engine.execute_on(name, &format!("drop table if exists {table}")).await;
                    let create = [shape.create(table, false)].into_iter().chain(inserts(name, table, &data));
                    for sql in create {
                        engine.execute_on(name, &sql).await.unwrap_or_else(|e| panic!("{name}: {e}\n{sql:.900}"));
                    }
                }
            }
        }
    }
}

async fn queries(large_tables: bool) {
    if std::env::var("TREVO_TEST_DATABASES").is_err() {
        return;
    }
    let test = if large_tables { "large" } else { "small" };
    let judge = Judge::new(test).await;
    let shapes: Vec<&Shape> = SHAPES.iter().collect();
    let tables: Vec<(&str, Vec<Vec<Cell>>)> = match large_tables {
        true => LARGE.map(|t| (t, large(12_000, 7919))).to_vec(),
        false => SMALL.map(|t| (t, vec![])).to_vec(),
    };
    fill(test, &judge, &tables, &shapes).await;
    let engine = open(test, "").await;
    let mut writer = Writer::new(seed(), shapes, if large_tables { &LARGE } else { &SMALL });
    if large_tables {
        let few = open(test, "memory_limit_mb = 32").await;
        let all = (0..common::judge::count(120)).map(|_| writer.large_query()).collect();
        check(&judge, all, &[(&engine, Way::There), (&few, Way::Here), (&few, Way::Parameters)], 4).await;
    } else {
        let all = (0..common::judge::count(900)).map(|_| writer.query()).collect();
        check(&judge, all, &[(&engine, Way::There), (&engine, Way::Here), (&engine, Way::Parameters)], 8).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn random_queries() {
    queries(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn random_queries_over_large_tables() {
    queries(true).await;
}

/// After each change, the whole table is as in the judge. After a failure, it is as it was.
#[tokio::test(flavor = "multi_thread")]
async fn random_changes() {
    if std::env::var("TREVO_TEST_DATABASES").is_err() {
        return;
    }
    let judge = Judge::new("changes").await;
    let shapes: Vec<&Shape> = SHAPES.iter().collect();
    fill("changes", &judge, &[("r_x", vec![]), ("r_y", vec![])], &shapes).await;
    let writable: Vec<&Shape> = SHAPES.iter().filter(|s| s.writable).collect();
    fill_targets(&judge, &writable).await;
    let engine = open("changes", "").await;
    let targets: Vec<usize> = (0..shapes.len()).filter(|i| shapes[*i].writable).collect();
    changes(&judge, &engine, &shapes, &targets, &["r_x", "r_y"]).await;
}

async fn fill_targets(judge: &Judge, shapes: &[&Shape]) {
    let engine = open("changes", "").await;
    for shape in shapes {
        judge.put(shape, "r_w", &[]).await;
        let _ = engine.execute_on(shape.name, "drop table if exists r_w").await;
        engine.execute_on(shape.name, &shape.create("r_w", false)).await.unwrap();
    }
}

/// Several connections change the same rows at the same time. What went well is there,
/// once, and what failed left nothing behind.
#[tokio::test(flavor = "multi_thread")]
async fn random_changes_at_the_same_time() {
    if std::env::var("TREVO_TEST_DATABASES").is_err() {
        return;
    }
    let place = folder("random-together");
    let _ = std::fs::remove_dir_all(&place);
    std::fs::create_dir_all(&place).unwrap();
    std::fs::File::create(place.join("lt.db")).unwrap();
    let first = open("together", "").await;
    const SOURCES: [&str; 4] = ["pg", "my", "ma", "lt"];
    for s in SOURCES {
        let _ = first.execute_on(s, "drop table if exists r_t").await;
        let sql = "create table r_t (id int primary key, n bigint not null, t varchar(20))";
        first.execute_on(s, sql).await.unwrap_or_else(|e| panic!("{s}: {e}"));
    }
    // Each one as another program would be, with connections of its own.
    let engines = futures::future::join_all((0..3).map(|_| open("together", ""))).await;
    let work = SOURCES.iter().flat_map(|s| (0..6).map(move |worker| (*s, worker)));
    let done = futures::future::join_all(work.map(|(s, worker)| {
        let engine = &engines[worker % engines.len()];
        async move {
            let mut dice = Dice(seed() * 1000 + worker as u64 + s.as_bytes()[0] as u64 * 50);
            // What each row should have, by what this worker added.
            let mut added = std::collections::BTreeMap::<usize, i64>::new();
            let mut failures = vec![];
            for _ in 0..common::judge::count(25) {
                let (a, b, n) = (1 + dice.below(6), 7 + dice.below(6), 1 + dice.below(9) as i64);
                let returning = dice.of(&["", " returning id, n"]);
                // Another table makes Trevo find the rows here, and change them by key.
                let from = dice.of(&["", " from (values (1), (2)) v(x)"]);
                let and = if from.is_empty() { "" } else { " and v.x = 1" };
                let (sql, changes) = match dice.below(4) {
                    0 | 1 => (
                        format!(
                            "insert into {s}.r_t (id, n) values ({a}, {n}), ({b}, {n}) \
                             on conflict (id) do update set n = r_t.n + excluded.n{returning}"
                        ),
                        vec![(a, n), (b, n)],
                    ),
                    2 => (
                        // From one to the other, so that the sum stays.
                        format!(
                            "update {s}.r_t as o set n = case when o.id = {a} then o.n - {n} else o.n + {n} end{from} \
                             where o.id in ({a}, {b}){and} and (select count(*) from {s}.r_t c where c.id in ({a}, {b})) = 2{returning}"
                        ),
                        vec![(a, -n), (b, n)],
                    ),
                    _ => (format!("update {s}.r_t as o set n = n + {n}{from} where o.id = {a}{and}{returning}"), vec![(a, n)]),
                };
                let changed = match engine.run(&sql, vec![], None).await {
                    Ok(trevo::application::engine::Outcome::Changed(n)) => n as usize,
                    Ok(trevo::application::engine::Outcome::Rows(rows)) => {
                        let batches = futures::StreamExt::collect::<Vec<_>>(rows).await;
                        batches.into_iter().map(|b| b.unwrap().num_rows()).sum()
                    }
                    Err(e) => {
                        failures.push(e);
                        continue;
                    }
                };
                // Before the first INSERT there may be nothing to update.
                assert!(changed == 0 || changed == changes.len(), "{s}: {sql} changed {changed}");
                if changed > 0 {
                    changes.into_iter().for_each(|(id, n)| *added.entry(id).or_default() += n);
                }
            }
            (s, added, failures)
        }
    }))
    .await;
    for s in SOURCES {
        let mut expected = std::collections::BTreeMap::<usize, i64>::new();
        let (mut failures, mut all) = (vec![], 0);
        for (_, added, failed) in done.iter().filter(|d| d.0 == s) {
            added.iter().for_each(|(id, n)| *expected.entry(*id).or_default() += n);
            failures.extend(failed);
            all += common::judge::count(25);
        }
        println!("{s}: {} of {all} failed: {:.200}", failures.len(), failures.first().map_or("", |f| f.as_str()));
        let expected: Vec<String> = expected.iter().map(|(id, n)| format!("{id}|{n}")).collect();
        assert_eq!(
            common::rows(&first, &format!("select id, n from {s}.r_t order by id")).await,
            expected,
            "{s}, seed {}",
            seed()
        );
        // Losing a race is an error that says so, and never one about something else.
        for f in failures {
            let known = [
                "a row changed",
                "deadlock",
                "Deadlock",
                "duplicate",
                "Duplicate",
                "UNIQUE",
                "locked",
                "Lock",
                "serialize",
                "changed since",
            ];
            assert!(known.iter().any(|k| f.contains(k)), "{s}: {f}");
        }
        first.execute_on(s, "drop table r_t").await.unwrap();
    }
}
