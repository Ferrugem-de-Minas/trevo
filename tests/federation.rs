//! Against real databases: docker compose -f dev/docker-compose.yml up -d --wait
//! and TREVO_TEST_DATABASES=1. Without the variable these tests do nothing.

mod common;

use std::time::{Duration, Instant};

use common::{configured, error, rows};
use futures::StreamExt;
use trevo::application::engine::Engine;

/// The same sources, but every join and aggregation runs in Trevo.
async fn engine_apart() -> Option<Engine> {
    configured(|toml| format!("run_at_source = false\n{toml}")).await
}

async fn engine(extra: &str) -> Option<Engine> {
    configured(|toml| format!("{toml}{extra}")).await
}

const TYPES: [&str; 5] = ["vendas.tipos", "crm.tipos", "crm_maria.tipos", "eventos.tipos", "metas.metas"];

/// The promise the whole design rests on.
#[tokio::test(flavor = "multi_thread")]
async fn sending_filters_never_changes_the_result() {
    let (Some(e), Some(apart)) = (engine("").await, engine_apart().await) else { return };
    let checked = common::filters_agree(&e, &apart, &TYPES).await;
    assert!(checked > 800, "only {checked}");
}

/// The other half of the promise.
#[tokio::test(flavor = "multi_thread")]
async fn running_at_the_source_never_changes_the_result() {
    let (Some(e), Some(apart)) = (engine("").await, engine_apart().await) else { return };
    let checked = common::sources_agree(&e, &apart, &TYPES).await;
    assert!(checked > 800, "only {checked}");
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

#[tokio::test(flavor = "multi_thread")]
async fn functions_of_other_databases_and_of_the_user() {
    let Some(e) = engine("\n[functions]\ndobro = \"$1 * 2\"\n").await else { return };
    for (sql, expected) in [
        ("select dobro(dobro(3))", "12"),
        ("select year('2011-07-06'), month(date '2011-07-06'), day(timestamp '2011-07-06 10:00:00')", "2011|7|6"),
        ("select dateadd(date '2011-07-06', interval 3 days)", "2011-07-09"),
        ("select iif(1 > 2, 'a', 'b'), ifnull(null, 'c'), len('água'), charindex('J', 'UnityJDBC')", "b|c|4|6"),
        ("select true xor false, true xor true", "true|false"),
        (
            "select ascii('xyz'), ceil(-42.8), power(9, 3), sqrt(4.0), replace('abUab', 'ab', 'X'), log(100.0)",
            "120|-42.0|729.0|2.0|XUX|2.0",
        ),
        ("select match_text(' Ana', 'ANA'), match_number(1.0, 1.05, 0.1), similarity('José', 'Jose')", "true|true|0.75"),
        ("select match_date(date '2026-01-01', timestamp '2026-01-01 00:00:05', 10)", "true"),
    ] {
        assert_eq!(rows(&e, sql).await, [expected], "{sql}");
    }
    let sql = "select group_concat(id) from (select id from crm.clientes order by id)";
    assert_eq!(rows(&e, sql).await, ["1,2,3,49999"]);
    // The definition reaches the database.
    let plan = rows(&e, "explain select count(*) from vendas.tipos where year(ts) = 2026 and len(txt) > 3").await.join("\n");
    assert!(plan.contains("TIMESTAMP '2027-01-01") && plan.contains("length("), "{plan}");
}

#[tokio::test(flavor = "multi_thread")]
async fn joins_larger_than_the_memory_go_to_the_disk() {
    let small = |toml: &str| format!("run_at_source = false\nmemory_limit_mb = 24\n{toml}");
    let Some(e) = configured(small).await else { return };
    let sql =
        "select count(*), sum(length(a.chave) + length(b.chave)) from vendas.pedidos a join vendas.pedidos b on a.id = b.id";
    assert_eq!(rows(&e, sql).await, ["300000|21600000"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn results_are_reused_only_when_asked_and_never_after_a_write() {
    let cached = |toml: &str| {
        let toml =
            toml.replace("metas = \"sqlite:dev/metas.sqlite\"", "metas = { url = \"sqlite:dev/metas.sqlite\", writable = true }");
        format!("cache_seconds = 60\n{toml}")
    };
    let (Some(e), Some(other)) = (configured(cached).await, configured(cached).await) else { return };
    e.run("execute on metas drop table if exists guarda", vec![], None).await.unwrap();
    e.run("execute on metas create table guarda (id integer primary key)", vec![], None).await.unwrap();
    other.refresh("metas").await.unwrap();
    let sql = "select count(*) from metas.guarda";
    assert_eq!(rows(&e, sql).await, ["0"]);
    other.run("insert into metas.guarda values (1)", vec![], None).await.unwrap();
    assert_eq!(rows(&e, sql).await, ["0"], "kept");
    assert_eq!(rows(&other, sql).await, ["1"]);
    e.run("insert into metas.guarda values (2)", vec![], None).await.unwrap();
    assert_eq!(rows(&e, sql).await, ["2"]);
    assert_ne!(rows(&e, "select random()").await, rows(&e, "select random()").await);
}

#[tokio::test(flavor = "multi_thread")]
async fn sources_come_and_go() {
    let only = |toml: &str| {
        toml.replace(
            "vendas = \"postgres",
            "vendas = { include = [\"p*\", \"Arquivo.*\"], exclude = [\"*recentes\"], url = \"postgres",
        )
        .replace("/vendas\"", "/vendas\" }")
    };
    let Some(e) = configured(only).await else { return };
    let tables = "select table_name from information_schema.tables where table_catalog = 'vendas' and table_schema <> 'information_schema' order by 1";
    assert_eq!(rows(&e, tables).await, ["Nota Fiscal", "pedidos"]);
    assert!(e.remove_source("vendas") && !e.remove_source("vendas"));
    assert!(error(&e, "select * from vendas.pedidos").await.contains("not found"));
    let settings = |url: &str| trevo::application::ports::SourceSettings { url: url.into(), ..Default::default() };
    e.put_source("outra", settings("sqlite:dev/metas.sqlite")).await.unwrap();
    assert_eq!(rows(&e, "select count(*) from outra.metas").await, rows(&e, "select count(*) from metas.metas").await);
    assert!(e.put_source("ruim", settings("sqlite:nao/existe")).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn native_expressions() {
    let Some(e) = engine("").await else { return };
    let all = |sql: &'static str| rows(&e, sql);
    // By the alias, by the table and by the source.
    for (name, from) in [("p", "vendas.pedidos p"), ("pedidos", "vendas.public.pedidos"), ("vendas", "vendas.pedidos p")] {
        let sql = format!(
            "select np('{name}', 'id::text || ''x''') as t from {from} where np('{name}', 'id % 7') = 3 and id < 20 order by id"
        );
        assert_eq!(rows(&e, &sql).await, ["3x", "10x", "17x"], "{name}");
    }
    // Two databases, a join, a group, an outer query and a type.
    let sql = "select np('c', 'char_length(nome)', 'bigint') n, count(np('p', 'nullif(id % 2, 0)')) from crm.clientes c
               join vendas.pedidos p on p.cliente_id = c.id where p.id < 9 group by np('c', 'char_length(nome)', 'bigint') order by 1";
    assert!(!all(sql).await.is_empty());
    let sql = "select c.id from crm.clientes c where exists (select 1 from vendas.pedidos p where p.cliente_id = np('c', 'id + 0')) and c.id = 1";
    assert_eq!(all(sql).await, ["1"]);
    // The other columns don't notice.
    let (with, without) =
        ("select * from metas.metas m where np('m', '1') = 1 order by 1, 2", "select * from metas.metas m order by 1, 2");
    assert_eq!(all(with).await, all(without).await);
    let plan = all("explain select np('p', 'id % 7') from vendas.pedidos p where np('p', 'id % 7') = 3").await.join("\n");
    assert!(plan.matches("AS trevo_np_").count() == 1 && !plan.contains("trevo_np_2"), "one column for both: {plan}");
    for (sql, part) in [
        ("select np('x', '1') from vendas.pedidos", "no table x"),
        ("select np('vendas', '1') from vendas.pedidos a, vendas.pedidos b", "several"),
        ("select np('p', nome) from vendas.pedidos p", "constant texts"),
        ("select np('p', 'nada') from vendas.pedidos p", "source vendas: "),
        ("select np('p', '1) from pedidos; drop table pedidos; --') from vendas.pedidos p", "source vendas: "),
    ] {
        let failure = error(&e, sql).await;
        assert!(failure.contains(part), "{sql}: {failure}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_estimates_each_step() {
    let (Some(e), Some(apart)) = (engine("").await, engine_apart().await) else { return };
    let mut wrong = vec![];
    for sql in [
        "select * from vendas.pedidos where id < 1000",
        "select c.nome, count(*) from crm.clientes c join vendas.pedidos p on p.cliente_id = c.id where p.id > 9 group by 1",
        "select c.nome from crm.clientes c join eventos.acessos a on a.cliente_id = c.id join metas.metas m on m.cliente_id = c.id",
        "select c.nome, p.id from crm.clientes c left join vendas.pedidos p on p.cliente_id = c.id and p.id < 100",
        "select p.id from vendas.pedidos p where not exists (select 1 from eventos.acessos a where a.cliente_id = p.cliente_id)",
        "select p.id from vendas.pedidos p where p.cliente_id in (select cliente_id from metas.metas)",
        "select cliente_id, count(*) from vendas.pedidos group by 1 order by 2 desc limit 5",
        "select pagina, count(*) from eventos.acessos where ms < 1000 group by 1",
        "select count(*) from vendas.pedidos p join eventos.acessos a on a.cliente_id = p.cliente_id where a.cliente_id < 20000",
        "select id % 7, count(*) from vendas.pedidos group by 1",
        "select distinct cliente_id from vendas.pedidos union all select cliente_id from metas.metas",
        "select t.v, p.id from (values (1), (2), (3), (4), (5)) t(v) cross join (select id from vendas.pedidos where id <= 30) p",
        "select * from vendas.vazia",
        "select np('p', 'id % 7'), count(*) from vendas.pedidos p where np('p', 'id % 3') = 1 group by 1",
    ] {
        wrong.extend(common::estimates_agree(&e, sql, 2.0).await);
        wrong.extend(common::estimates_agree(&apart, sql, 2.0).await);
    }
    // Here the total depends on the customer, and nobody can guess that.
    let related =
        "select c.nome, count(*) from crm.clientes c join vendas.pedidos p on p.cliente_id = c.id where p.total > 10 group by 1";
    wrong.extend(common::estimates_agree(&apart, related, 5.0).await);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Without counting, from what each database already knows.
#[tokio::test(flavor = "multi_thread")]
async fn explain_estimates_without_counting() {
    let apart = |toml: &str| format!("run_at_source = false\nexplain_seconds = 0\n{toml}");
    let Some(e) = configured(apart).await else { return };
    let mut wrong = vec![];
    for sql in [
        "select c.nome, count(*) from crm.clientes c join vendas.pedidos p on p.cliente_id = c.id group by 1",
        "select cliente_id, count(*) from vendas.pedidos where id < 1000 group by 1",
        "select * from vendas.pedidos where cliente_id = 7",
        "select * from eventos.acessos",
    ] {
        wrong.extend(common::estimates_agree(&e, sql, 3.0).await);
        let text = rows(&e, &format!("explain {sql}")).await.join("\n");
        assert!(text.contains("(statistics)") && !text.contains("(counted)"), "{text}");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
