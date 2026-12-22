//! Against real databases: docker compose -f dev/docker-compose.yml up -d --wait
//! and TREVO_TEST_DATABASES=1. Without the variable these tests do nothing.

use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::ScalarValue;
use futures::StreamExt;
use trevo::{
    application::engine::{message, Engine},
    infrastructure::{config::Config, sources::Connector},
};

/// The same sources, but every join and aggregation runs in Trevo.
async fn engine_apart() -> Option<Engine> {
    configured("run_at_source = false\n", "").await
}

async fn engine(extra: &str) -> Option<Engine> {
    configured("", extra).await
}

async fn configured(before: &str, extra: &str) -> Option<Engine> {
    if std::env::var("TREVO_TEST_DATABASES").is_err() {
        return None;
    }
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let config = before.to_string() + &std::fs::read_to_string("dev/trevo.toml").unwrap() + extra;
    let engine = Engine::open(&Config::from_toml(&config).unwrap(), &Connector).await.unwrap();
    for m in engine.members.values().filter(|m| m.name != "fora") {
        assert!(m.tables.is_ok(), "{}: {:?}", m.name, m.tables);
    }
    Some(engine)
}

async fn run(e: &Engine, sql: &str, params: Vec<ScalarValue>) -> Result<Vec<RecordBatch>, String> {
    let mut stream = e.query(sql, params, None).await?;
    let mut out = vec![];
    while let Some(b) = stream.next().await {
        out.push(b.map_err(message)?);
    }
    Ok(out)
}

/// Rows as "a|b|c", with NULL as "∅".
async fn rows(e: &Engine, sql: &str) -> Vec<String> {
    text(&run(e, sql, vec![]).await.unwrap_or_else(|err| panic!("{sql}: {err}")))
}

fn text(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = vec![];
    for b in batches {
        for i in 0..b.num_rows() {
            let cell = |c: &Arc<dyn Array>| if c.is_null(i) { "∅".into() } else { array_value_to_string(c, i).unwrap() };
            out.push(b.columns().iter().map(cell).collect::<Vec<_>>().join("|"));
        }
    }
    out
}

async fn error(e: &Engine, sql: &str) -> String {
    run(e, sql, vec![]).await.expect_err(sql)
}

const TYPES: [&str; 5] = ["vendas.tipos", "crm.tipos", "crm_maria.tipos", "eventos.tipos", "metas.metas"];

/// The promise the whole design rests on: sending a filter to the database never
/// changes the result. A LIMIT below the filter keeps it from being sent.
#[tokio::test(flavor = "multi_thread")]
async fn sending_filters_never_changes_the_result() {
    let (Some(e), Some(apart)) = (engine("").await, engine_apart().await) else { return };
    let mut conditions: Vec<(&str, String, Vec<ScalarValue>)> = vec![];
    for table in TYPES {
        for batch in run(&e, &format!("select * from {table}"), vec![]).await.unwrap() {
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
    let (e, apart) = (&e, &apart);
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
    assert!(checked > 800, "only {checked}");
}

/// The other half of the promise: a join, a group or the first rows give the same
/// whether they run in the database or here.
#[tokio::test(flavor = "multi_thread")]
async fn running_at_the_source_never_changes_the_result() {
    let (Some(e), Some(apart)) = (engine("").await, engine_apart().await) else { return };
    let mut queries: Vec<String> = vec![];
    for table in TYPES {
        let id = if table == "metas.metas" { "cliente_id" } else { "id" };
        let sample = run(&e, &format!("select * from {table} limit 1"), vec![]).await.unwrap();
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
    let (e, apart) = (&e, &apart);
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
    assert!(total > 800, "only {total}");
}

#[tokio::test(flavor = "multi_thread")]
async fn one_source_answers_alone() {
    let Some(e) = engine("").await else { return };
    let plan = |sql: &'static str| {
        let e = &e;
        async move { rows(e, &format!("explain {sql}")).await.join("\n") }
    };
    for sql in [
        "select cliente_id, count(*), sum(total) from vendas.pedidos where total > 10 group by 1",
        "select a.cliente_id, count(*) from vendas.pedidos a join vendas.pedidos b on a.id = b.id group by 1",
        "select nome, count(*) from crm.clientes group by nome",
        "select cliente_id, count(*) from eventos.acessos group by 1 order by 2 desc limit 3",
    ] {
        let plan = plan(sql).await;
        assert!(!plan.contains("HashJoinExec") && !plan.contains("AggregateExec") && plan.contains("GROUP BY"), "{plan}");
    }
    // The aggregation runs there and the join with another database, here.
    let mixed = "select c.nome, t.n from crm.clientes c
                 join (select cliente_id, count(*) n from vendas.pedidos group by 1) t on t.cliente_id = c.id";
    let plan = plan(mixed).await;
    assert!(plan.contains("HashJoinExec") && !plan.contains("AggregateExec"), "{plan}");
    let e2 = rows(&e, &format!("{mixed} order by 1")).await;
    assert_eq!(e2, ["Ana|6", "José|6", "Zé d'Ávila \\ Cia|6", "ana|6"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn joins_send_the_keys_they_found() {
    let Some(e) = engine("").await else { return };
    let sql = "select c.nome, count(*) from crm.clientes c join eventos.acessos a on a.cliente_id = c.id
               join metas.metas m on m.cliente_id = c.id group by 1 order by 1";
    assert_eq!(rows(&e, sql).await, ["Ana|20", "Zé d'Ávila \\ Cia|20", "ana|20"]);
    let plan = rows(&e, &format!("explain analyze {sql}")).await.join("\n");
    assert!(plan.contains("`cliente_id` IN (1, 2, 49999)") || plan.contains("`cliente_id` IN (1, 2, 3, 49999)"), "{plan}");

    // A uuid on one side and text, some of it not a uuid, on the other.
    let sql = "select c.id, p.id from crm.clientes c join vendas.pedidos p on p.chave = c.chave order by 1";
    assert_eq!(rows(&e, sql).await, ["2|1", "49999|3"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn outer_joins_and_sets_across_databases() {
    let Some(e) = engine("").await else { return };
    let sql = "select c.id, m.meta from crm.clientes c left join metas.metas m on m.cliente_id = c.id order by 1";
    assert_eq!(rows(&e, sql).await, ["1|100.5", "2|200.0", "3|∅", "49999|∅"]);
    let sql = "select c.id from metas.metas m right join crm_maria.clientes c on m.cliente_id = c.id where m.cliente_id is null";
    assert_eq!(rows(&e, sql).await, ["3"]);
    let sql = "select id from crm.clientes where id not in (select cliente_id from metas.metas)";
    assert_eq!(rows(&e, sql).await, ["3"]);
    let sql = "select id from crm.clientes except select cliente_id from metas.metas";
    assert_eq!(rows(&e, sql).await, ["3"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_limit_before_a_filter_keeps_its_meaning() {
    let Some(e) = engine("").await else { return };
    let sql = "select count(*) from (select id from vendas.pedidos limit 10) where id > 299990";
    assert_eq!(rows(&e, sql).await, ["0"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn names() {
    let Some(e) = engine("").await else { return };
    assert_eq!(rows(&e, "select * from vendas.\"Arquivo\".\"Nota Fiscal\"").await, ["1|x"]);
    assert_eq!(rows(&e, "select count(*) from vendas.vazia").await, ["0"]);
    assert_eq!(rows(&e, "select count(*) from vendas.pedidos_recentes").await, ["10"]);
    assert_eq!(rows(&e, "select n, soma from metas.main.resumo").await, ["3|300.5"]);
    e.set_default(Some("crm".into()), Some("crm".into()));
    assert_eq!(rows(&e, "select count(*) from clientes c join vendas.pedidos p on p.id = c.id").await, ["4"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn remote_runs_the_sql_of_each_database() {
    let Some(e) = engine("").await else { return };
    let cases = [
        (
            "vendas",
            "select count(*) n, sum(total) t, max(criado) m from pedidos -- end",
            "300000|14998500.00000000000000000000|2026-07-28T08:00:00Z",
        ),
        (
            "crm",
            "select count(*) n, sum(n) s, max(u8) u, group_concat(e order by id) g from tipos;",
            "4|12.29|18446744073709551615|B,a,a",
        ),
        ("crm_maria", "select count(*) n, max(d) d from tipos", "4|2026-02-28"),
        ("eventos", "select count() n, uniqExact(pagina) p from acessos", "1000000|10"),
        ("metas", "select count(*) n, sum(meta) s, group_concat(cliente_id) g from metas", "3|300.5|1,2,49999"),
    ];
    for (source, sql, expected) in cases {
        let got = rows(&e, &format!("select * from remote('{source}', '{sql}')")).await;
        assert_eq!(got.len(), 1, "{source}");
        // The scale of a sum varies between databases.
        let trim = |s: &str| {
            s.split('|').map(|c| if c.contains('.') { c.trim_end_matches('0') } else { c }).collect::<Vec<_>>().join("|")
        };
        assert_eq!(trim(&got[0]), trim(expected), "{source}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_can_be_written() {
    let Some(e) = engine("").await else { return };
    let path = std::env::temp_dir().join("trevo-must-not-exist.csv");
    for sql in [
        "insert into vendas.vazia values (1)".to_string(),
        "delete from vendas.vazia".into(),
        "create table x as select 1".into(),
        "drop table vendas.vazia".into(),
        format!("copy (select 1) to '{}'", path.display()),
        format!("explain analyze copy (select 1) to '{}' stored as csv", path.display()),
        "create external table t stored as csv location '/etc/passwd'".into(),
        "select * from '/etc/passwd'".into(),
        "select * from remote('vendas', 'delete from vazia returning id')".into(),
        "select * from remote('vendas', 'select lo_create(0)')".into(),
        "select * from remote('vendas', 'select 1) x; delete from vazia; --')".into(),
        "select * from remote('crm', 'delete from clientes')".into(),
        "select * from remote('eventos', 'drop table tipos')".into(),
        "select * from remote('metas', 'delete from metas')".into(),
    ] {
        let message = error(&e, &sql).await;
        assert!(!message.is_empty(), "{sql}");
    }
    let message = error(&e, "select * from remote('vendas', 'select lo_create(0)')").await;
    assert!(message.contains("read-only transaction"), "{message}");
    assert!(!path.exists());
    assert_eq!(rows(&e, "select count(*) from metas.metas").await, ["3"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn errors_say_what_and_where() {
    let Some(e) = engine("\nfora = \"postgres://u:segredo@127.0.0.1:1/x\"\n").await else { return };
    let message = error(&e, "select * from metas.bagunca").await;
    assert_eq!(
        message,
        "source metas: column valor: expected an integer but SQLite stored text in this column; convert it with remote()"
    );
    let message = error(&e, "select * from remote('eventos', 'select nada')").await;
    assert!(message.contains("source eventos: ") && message.contains("nada"), "{message}");
    // Fails after some rows are already on their way.
    let message =
        error(&e, "select * from remote('eventos', 'select throwIf(number = 900000) as x from numbers(1000000)')").await;
    assert!(message.contains("throwIf"), "{message}");
    // One source down doesn't stop the others, and its password stays out of the message.
    for sql in ["select * from fora.t", "select * from fora.public.t", "select * from remote('fora', 'select 1')"] {
        let message = error(&e, sql).await;
        assert!(message.contains("source fora is unavailable") && !message.contains("segredo"), "{message}");
    }
    assert_eq!(rows(&e, "select count(*) from crm.clientes").await, ["4"]);
}

/// Dropping the result stops the query in the server, not only here.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_a_result_stops_the_server() {
    let Some(e) = engine("").await else { return };
    let slow = [
        ("vendas", "select pg_sleep(30)::text as trevo_lento", "select count(*) n from pg_stat_activity where state = ''active'' and query like ''%pg_sleep(30)%'' and pid <> pg_backend_pid()"),
        ("crm", "select sleep(30) as trevo_lento", "select count(*) n from information_schema.processlist where info like ''%sleep(30)%'' and id <> connection_id()"),
        ("crm_maria", "select sleep(30) as trevo_lento", "select count(*) n from information_schema.processlist where info like ''%sleep(30)%'' and id <> connection_id()"),
        ("eventos", "select count() c from numbers(1000000000000) where sipHash64(number) = 1", "select count() n from system.processes where query like ''%sipHash64(number) = 1%'' and query not like ''%system.processes%''"),
    ];
    let checks = slow.iter().map(|(source, sql, watch)| async {
        let (source, sql, watch) = (*source, *sql, *watch);
        let running = || async {
            let found = rows(&e, &format!("select * from remote('{source}', '{watch}')")).await;
            found[0] != "0"
        };
        let mut stream = e.query(&format!("select * from remote('{source}', '{sql}')"), vec![], None).await.unwrap();
        let waited = tokio::time::timeout(Duration::from_millis(1500), stream.next()).await;
        assert!(waited.is_err(), "{source}: finished too early");
        assert!(running().await, "{source}: never started");
        drop(stream);
        let start = Instant::now();
        while running().await {
            assert!(start.elapsed() < Duration::from_secs(8), "{source}: still running");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    futures::future::join_all(checks).await;
}
