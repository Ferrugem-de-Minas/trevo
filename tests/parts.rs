//! A big table of PostgreSQL is read in parts, through a few connections, and nobody notices:
//! no row is lost or comes twice, even while others change it.
//! See tests/federation.rs for how to run them.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{rows, run};
use sqlx::postgres::PgPool;
use sqlx::Executor;
use trevo::application::engine::Engine;
use trevo::infrastructure::{config::Config, sources::Connector};

const SERVER: &str = "127.0.0.1:56432";
const ROWS: usize = 200_000;

/// Without a log, because this is a lot to write on a slow disk.
const BIG: &str = "
create unlogged table grande (id int primary key, conta int not null, valor numeric(20,4), nome text, dia date,
                              momento timestamptz, medida float8, foto bytea, certo bool);
insert into grande select i, i % 1000, case when i % 7 > 0 then (i * 37 % 100003) / 10000.0 - 3 end,
  case when i % 5 > 0 then repeat('ação ', i % 9) || i end, date '1999-12-31' + i % 9000,
  timestamptz '2024-02-29 23:59:59.999999+00' + i * interval '1 minute', i / 3.0, decode(md5(i::text), 'hex'), i % 3 = 0
from generate_series(1, 200000) i;
analyze;";

const OTHERS: &str = "
create table folhas (id int not null, conta int not null, nome text) partition by hash (id);
create unlogged table folhas_0 partition of folhas for values with (modulus 2, remainder 0);
create unlogged table folhas_1 partition of folhas for values with (modulus 2, remainder 1);
insert into folhas select id, conta, repeat('y', 120) from grande;
create view vista as select id, conta, nome from grande where id > 10;";

const HIDDEN: &str = "
create unlogged table regra as select id, conta, repeat('z', 120) as nome from grande;
alter table regra enable row level security;
create policy pares on regra using (id % 2 = 0);
grant select on all tables in schema public to public;
analyze;";

const ACCOUNTS: &str = "
create unlogged table contas (id int primary key, saldo int not null, resto text);
insert into contas select i, 100, repeat('x', 90) from generate_series(1, 200000) i;
analyze;";

/// A database only for one test, and an engine that joins and groups here.
async fn database(name: &str, tables: &[&str]) -> Option<(PgPool, Engine)> {
    if std::env::var("TREVO_TEST_DATABASES").is_err() {
        return None;
    }
    let server = PgPool::connect(&format!("postgres://trevo:trevo@{SERVER}/postgres")).await.unwrap();
    server.execute(format!("drop database if exists {name} with (force)").as_str()).await.unwrap();
    server.execute(format!("create database {name}").as_str()).await.unwrap();
    server.close().await;
    let pool = PgPool::connect(&format!("postgres://trevo:trevo@{SERVER}/{name}")).await.unwrap();
    for sql in tables {
        pool.execute(*sql).await.unwrap();
    }
    Some((pool, engine("trevo:trevo", name).await))
}

async fn engine(user: &str, name: &str) -> Engine {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let config = format!("run_at_source = false\n[sources]\np = \"postgres://{user}@{SERVER}/{name}\"");
    Engine::open(&Config::from_toml(&config).unwrap(), Arc::new(Connector::default())).await.unwrap()
}

async fn finish(pool: PgPool, name: &str) {
    pool.close().await;
    let server = PgPool::connect(&format!("postgres://trevo:trevo@{SERVER}/postgres")).await.unwrap();
    server.execute(format!("drop database {name} with (force)").as_str()).await.unwrap();
}

/// The server stops what nobody is waiting for.
async fn quiet(pool: &PgPool) {
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if connections(pool, "state <> 'idle'").await == 0 {
            return;
        }
    }
    panic!("a query is still running");
}

/// How many connections of Trevo there are, doing something or waiting for the next query.
async fn connections(pool: &PgPool, which: &str) -> i64 {
    let sql = format!(
        "select count(*) from pg_stat_activity where datname = current_database() and application_name = 'trevo' and {which}"
    );
    sqlx::query_scalar(&sql).fetch_one(pool).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_rows_are_the_same() {
    let Some((pool, e)) = database("trevo_partes_iguais", &[BIG, OTHERS, "analyze"]).await else { return };
    // The first rows of a table come from a single connection.
    let one = rows(&e, "select * from (select * from p.grande limit 1000000) t order by id").await;
    assert_eq!((one.len(), connections(&pool, "true").await), (ROWS, 1));
    let parts = rows(&e, "select * from p.grande order by id").await;
    assert!(connections(&pool, "true").await > 1, "it wasn't read in parts");
    assert!(one == parts);

    // Those that can't be read in parts, or that need care.
    for (from, count) in [("folhas", ROWS), ("vista", ROWS - 10), ("grande where id > 1000", ROWS - 1000)] {
        let of = |t: &str| format!("select count(*), count(distinct id), sum(conta) from {t}");
        let ours = rows(&e, &of(&format!("p.{from}"))).await;
        let (n, ids, sum): (i64, i64, i64) = sqlx::query_as(&of(from)).fetch_one(&pool).await.unwrap();
        assert_eq!(ours, [format!("{n}|{ids}|{sum}")], "{from}");
        assert_eq!(n, count as i64, "{from}");
    }
    let or = "select count(*) from p.grande where id < 50000 or conta = 7";
    let expected: i64 = sqlx::query_scalar(&or.replace("p.", "")).fetch_one(&pool).await.unwrap();
    assert_eq!(rows(&e, or).await, [expected.to_string()]);
    drop(e);
    finish(pool, "trevo_partes_iguais").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn every_part_sees_the_same_moment() {
    let Some((pool, e)) = database("trevo_partes_momento", &[ACCOUNTS]).await else { return };
    // Each change moves money, and the rows it touches go to the end of the table.
    let changing = tokio::spawn({
        let pool = pool.clone();
        async move {
            for i in (0i32..360).cycle() {
                let sql =
                    "update contas set saldo = saldo + case when id % 2 = 0 then $1 else -$1 end where (id - 1) / 2 % 40 = $2";
                sqlx::query(sql).bind(i % 9 + 1).bind(i % 40).execute(&pool).await.unwrap();
            }
        }
    });
    for _ in 0..15 {
        let all = rows(&e, "select count(*), count(distinct id), sum(saldo) from p.contas").await;
        assert_eq!(all, [format!("{ROWS}|{ROWS}|{}", ROWS * 100)]);
    }
    assert!(connections(&pool, "true").await > 1, "it wasn't read in parts");
    assert!(!changing.is_finished());
    changing.abort();
    let _ = changing.await;
    drop(e);
    finish(pool, "trevo_partes_momento").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn limits_failures_and_queries_that_stop() {
    let name = "trevo_partes_limites";
    let Some((pool, e)) = database(name, &[BIG, HIDDEN]).await else { return };
    // Without room for more connections, the first one reads everything.
    let role = "drop role if exists trevo_pouco; create role trevo_pouco login password 'x' connection limit 1";
    pool.execute(role).await.unwrap();
    let few = engine("trevo_pouco:x", name).await;
    assert_eq!(rows(&few, "select count(*), sum(id) from p.grande").await, [format!("{ROWS}|{}", ROWS * (ROWS + 1) / 2)]);
    // Only the rows that the policy shows.
    assert_eq!(rows(&few, "select count(*) from p.regra").await, [(ROWS / 2).to_string()]);
    drop(few);

    // One part has a value that the type doesn't hold.
    pool.execute("update grande set dia = 'infinity' where id = 150000").await.unwrap();
    let wrong = run(&e, "select count(*), max(dia) from p.grande", vec![]).await.unwrap_err();
    assert!(wrong.contains("source p"), "{wrong}");
    quiet(&pool).await;
    assert_eq!(rows(&e, "select count(*) from p.grande").await, [ROWS.to_string()]);

    // Whoever asked gave up.
    for wait in [5, 20, 60] {
        let sql = "select sum(length(nome)), max(foto), sum(valor) from p.grande";
        let _ = tokio::time::timeout(Duration::from_millis(wait), run(&e, sql, vec![])).await;
        quiet(&pool).await;
    }
    drop(e);
    pool.execute("drop owned by trevo_pouco; drop role trevo_pouco").await.unwrap();
    finish(pool, name).await;
}
