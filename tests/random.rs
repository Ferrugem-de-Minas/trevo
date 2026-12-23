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
