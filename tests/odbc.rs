//! Databases reached through ODBC. TREVO_TEST_ODBC says that the driver manager
//! is installed, with the drivers "SQLite3" and "PostgreSQL Unicode".

mod common;

use std::sync::Arc;

use common::{error, rows, run};
use trevo::application::engine::Engine;
use trevo::infrastructure::{config::Config, sources::Connector};

const POSTGRES: &str = "url = 'odbc:Driver={PostgreSQL Unicode};Server=127.0.0.1;Port=56432;Database=vendas', user = 'trevo'";

async fn open(toml: &str) -> Engine {
    let e = Engine::open(&Config::from_toml(toml).unwrap(), Arc::new(Connector::default())).await.unwrap();
    for m in e.members.all() {
        assert!(m.tables.is_ok(), "{}: {:?}", m.name, m.tables);
    }
    e
}

fn ready() -> bool {
    std::env::var("TREVO_TEST_ODBC").is_ok()
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres() {
    if !ready() || std::env::var("TREVO_TEST_DATABASES").is_err() {
        return;
    }
    let toml = format!("[sources]\np = {{ {POSTGRES}, password = 'trevo', writable = true }}");
    let native = open("[sources]\np = 'postgres://trevo:trevo@127.0.0.1:56432/vendas'").await;
    let e = open(&toml).await;
    let apart = open(&format!("run_at_source = false\n{toml}")).await;
    let same = "select id, i2, i8, f4, n, livre, d, ts, txt, vc, bin from p.tipos where id <= 3 order by id";
    assert_eq!(rows(&e, same).await, rows(&native, same).await);
    assert_eq!(
        rows(&e, "select count(*), sum(total) from p.pedidos").await,
        rows(&native, "select count(*), sum(total) from p.pedidos").await
    );
    assert_eq!(rows(&e, "select \"Número\" from p.\"Arquivo\".\"Nota Fiscal\"").await, ["1"]);
    let tables = ["p.tipos"];
    assert!(common::filters_agree(&e, &apart, &tables).await > 50);
    assert!(common::sources_agree(&e, &apart, &tables).await > 50);
    let table = &e.members.get("p").unwrap();
    let orders = table.tables.as_ref().unwrap().iter().find(|t| t.name == "pedidos").unwrap();
    assert_eq!(orders.columns[0].pk, Some(1));
    assert_eq!(rows(&e, "select a from remote('p', 'select 1 as a -- end') where a = 1").await, ["1"]);
    assert!(error(&e, "select * from remote('p', 'select nada')").await.contains("nada"));

    // A text longer than a buffer, and a NULL.
    let long = "select length(t), n from remote('p', 'select repeat(''çã'', 70000) as t, null::int as n') x";
    assert_eq!(rows(&e, long).await, ["140000|∅"]);

    run(&e, "execute on p drop table if exists odbc_escreve", vec![]).await.unwrap();
    run(&e, "execute on p create table odbc_escreve (id int primary key, v varchar(20))", vec![]).await.unwrap();
    run(&e, "insert into p.odbc_escreve values (1, 'ação'), (2, null)", vec![]).await.unwrap();
    // All or nothing.
    assert!(run(&e, "insert into p.odbc_escreve values (3, 'a'), (1, 'b')", vec![]).await.is_err());
    run(&e, "update p.odbc_escreve set v = 'x' where id = 2", vec![]).await.unwrap();
    assert_eq!(rows(&e, "select * from p.odbc_escreve order by id").await, ["1|ação", "2|x"]);
    run(&e, "execute on p drop table odbc_escreve", vec![]).await.unwrap();

    // The one who stops waiting also stops the query.
    let sleeping = "select * from remote('p', 'select 1 as a, pg_sleep(60)::text as s, ''trevo odbc'' as nome')";
    assert!(tokio::time::timeout(std::time::Duration::from_secs(2), rows(&e, sleeping)).await.is_err());
    let running = "select count(*) from remote('p', 'select query, state from pg_stat_activity') q
        where state = 'active' and query like '%trevo odbc%' and query not like '%pg_stat_activity%'";
    let mut left = String::new();
    for _ in 0..20 {
        left = rows(&native, running).await.remove(0);
        if left == "0" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    assert_eq!(left, "0");
}

#[tokio::test(flavor = "multi_thread")]
async fn sqlite_and_failures() {
    if !ready() {
        return;
    }
    let e = open("[sources]\ns = 'odbc:Driver=SQLite3;Database=dev/metas.sqlite'\nn = 'sqlite:dev/metas.sqlite'").await;
    assert_eq!(
        rows(&e, "select cliente_id, obs from s.metas order by 1").await,
        rows(&e, "select cliente_id, obs from n.metas order by 1").await
    );
    assert_eq!(rows(&e, "select count(*) from s.metas a join n.metas b on a.cliente_id = b.cliente_id").await, ["3"]);
    let toml = format!("[sources]\np = {{ {POSTGRES}, password = 'segredo;}}' }}");
    let e = Engine::open(&Config::from_toml(&toml).unwrap(), Arc::new(Connector::default())).await.unwrap();
    let said = e.members.get("p").unwrap().tables.as_ref().unwrap_err().clone();
    assert!(said.contains("password") && !said.contains("segredo"), "{said}");
}
