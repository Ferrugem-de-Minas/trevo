//! Oracle, SQL Server, Db2, Cassandra, Sybase and Splunk, of dev/servers.yml. Only with TREVO_TEST_SERVERS, besides
//! what tests/jdbc.rs needs: `dev/drivers.sh DIR all` downloads the drivers.

mod common;

use std::sync::Arc;

use common::judge::{changes, check, count, seed, Judge, Way};
use common::random::{inserts, kept, large, small, Dice, Shape, Writer, SERVERS, SHAPES};
use common::{error, rows, run};
use futures::StreamExt;
use trevo::application::engine::Engine;
use trevo::infrastructure::{config::Config, sources::Connector};

const ORACLE: [&str; 6] = [
    "create table tipos (id number(9) primary key, i2 number(4), i8 number(18), f8 binary_double, n number(10, 2), livre number,
     d date, ts timestamp, tz timestamp with time zone, vc varchar2(30 char), ch char(5), txt clob, bin raw(9))",
    "insert into tipos values (1, 7, 123456789012345678, 0.1, 12.34, 1.5, date '2026-02-28', timestamp '2026-02-28 13:14:15.123456',
     timestamp '2026-02-28 10:14:15.123456 -03:00', 'Ação d''água \\ 100%', 'ab', 'texto', hextoraw('00ff'))",
    "insert into tipos values (2, -7, -1, -1.5, -0.05, -3, date '1900-01-01', timestamp '1969-12-31 23:59:59.999999',
     timestamp '1969-12-31 23:59:59.999999 +00:00', 'ABC', 'AB', 'x', hextoraw('01'))",
    "insert into tipos (id) values (3)",
    "insert into tipos (id, vc, ch) values (4, 'abc', 'ab')",
    "create table \"Nota Fiscal\" (\"Número\" number(9), \"id\" number(9), ID number(9))",
];

const SQL_SERVER: [&str; 6] = [
    "create table tipos (id int primary key, i2 smallint, i8 bigint, f4 real, f8 float, n decimal(10, 2), b bit, d date, t time(6),
     ts datetime2(6), dt datetime, tz datetimeoffset(6), vc varchar(30), nv nvarchar(30), ch char(5), txt nvarchar(max),
     bin varbinary(9), u uniqueidentifier, m money)",
    "insert into tipos values (1, 7, 9007199254740993, 0.1, 0.1, 12.34, 1, '2026-02-28', '13:14:15.123456', '2026-02-28 13:14:15.123456',
     '2026-02-28T13:14:15.123', '2026-02-28 10:14:15.123456 -03:00', 'Acao d''agua \\ 100%', N'Ação ☘', 'ab', N'texto', 0x00ff,
     '0b8a3f0e-1111-4222-8333-444455556666', 1.2345)",
    "insert into tipos values (2, -7, -1, -1.5, -1.5, -0.05, 0, '1900-01-01', '00:00:00', '1969-12-31 23:59:59.999999',
     '1969-12-31T23:59:59.997', '1969-12-31 23:59:59.999999 +00:00', 'ABC', N'ABC', 'AB', N'', 0x01, newid(), -1)",
    "insert into tipos (id) values (3)",
    "insert into tipos (id, vc, nv, ch) values (4, 'abc', N'ABC ', 'ab')",
    "create table \"Nota Fiscal\" (\"Número\" int, id int)",
];

const DB2: [&str; 6] = [
    "create table tipos (id int not null primary key, i2 smallint, i8 bigint, f4 real, f8 double, n decimal(10, 2), b boolean, d date, t time,
     ts timestamp(6), tz timestamp(6), vc varchar(30), ch char(5), txt clob, bin varbinary(9))",
    "insert into tipos values (1, 7, 9007199254740993, 0.1, 0.1, 12.34, true, '2026-02-28', '13:14:15', '2026-02-28 13:14:15.123456',
     '2026-02-28 13:14:15.123456', 'Ação d''água \\ 100%', 'ab', 'texto', varbinary(x'00ff'))",
    "insert into tipos values (2, -7, -1, -1.5, -1.5, -0.05, false, '1900-01-01', '00:00:00', '1969-12-31 23:59:59.999999',
     '1969-12-31 23:59:59.999999', 'ABC', 'AB', '', varbinary(x'01'))",
    "insert into tipos (id) values (3)",
    "insert into tipos (id, vc, ch) values (4, 'abc', 'ab')",
    "create table \"Nota Fiscal\" (\"Número\" int, \"id\" int, ID int)",
];

const CASSANDRA: [&str; 9] = [
    "create keyspace if not exists trevo with replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
    "drop table if exists trevo.tipos",
    "create table trevo.tipos (id int primary key, i2 smallint, i8 bigint, f4 float, f8 double, n decimal, v varint, b boolean, d date,
     t time, ts timestamp, vc text, bin blob, u uuid, l list<int>)",
    "create table if not exists trevo.notas (\"Número\" int primary key, id int)",
    "insert into trevo.notas (\"Número\", id) values (5, 6)",
    "insert into trevo.tipos (id, i2, i8, f4, f8, n, v, b, d, t, ts, vc, bin, u, l) values (1, 7, 9007199254740993, 0.1, 0.1,
     12.34, 99, true, '2026-02-28', '13:14:15.123456', '2026-02-28 10:14:15.123-0300', 'Ação d''água \\ 100%', 0x00ff,
     0b8a3f0e-1111-4222-8333-444455556666, [1, 2])",
    "insert into trevo.tipos (id, i2, i8, f8, n, b, d, t, ts, vc) values (2, -7, -1, -1.5, -0.05, false, '1900-01-01', '00:00:00',
     '1969-12-31 23:59:59.999+0000', 'ABC')",
    "insert into trevo.tipos (id) values (3)",
    "insert into trevo.tipos (id, vc) values (4, 'abc')",
];

fn source(name: &str) -> Option<String> {
    std::env::var("TREVO_TEST_SERVERS").ok()?;
    let dir = std::env::var("TREVO_TEST_DRIVERS").expect("TREVO_TEST_DRIVERS");
    let jar = |start: &str| {
        let mut files = std::fs::read_dir(&dir).unwrap().map(|f| f.unwrap().path().display().to_string());
        files.find(|f| f.rsplit('/').next().unwrap().starts_with(start)).unwrap_or_else(|| panic!("no {start} in {dir}"))
    };
    Some(match name {
        "oracle" => format!(
            "{{ url = 'jdbc:oracle:thin:@127.0.0.1:56521/FREEPDB1', driver = '{}', user = 'trevo', password = 'trevo', writable = true, include = ['TREVO.*'] }}",
            jar("ojdbc")
        ),
        "db2" => format!(
            "{{ url = 'jdbc:db2://127.0.0.1:56500/trevo', driver = '{}', user = 'db2inst1', password = 'trevo', writable = true, include = ['DB2INST1.*'] }}",
            jar("jcc-")
        ),
        "cassandra" => format!(
            "{{ url = 'jdbc:cassandra://127.0.0.1:56942/system?localdatacenter=datacenter1&requesttimeout=30000', driver = '{}', writable = true, include = ['trevo.*'] }}",
            jar("cassandra-jdbc")
        ),
        "sybase" => format!(
            "{{ url = 'jdbc:jtds:sybase://127.0.0.1:56050/testdb', driver = '{}', user = 'sa', password = 'myPassword', writable = true, include = ['dbo.*'] }}",
            jar("jtds")
        ),
        "splunk" => "{ url = 'splunk://admin:Trevo-2026@127.0.0.1:56089/?verify=false', include = ['main'] }".into(),
        _ => format!(
            "{{ url = 'jdbc:sqlserver://127.0.0.1:56433;encrypt=false', driver = '{}', user = 'sa', password = 'Trevo-2026', writable = true, include = ['dbo.*'] }}",
            jar("mssql")
        ),
    })
}

async fn sessions(name: &str) -> Option<(Engine, Engine)> {
    let source = source(name)?;
    let toml = format!("[sources]\n{name} = {source}");
    let connector = Arc::new(Connector::default());
    let first = Engine::open(&Config::from_toml(&toml).unwrap(), connector.clone()).await.unwrap();
    assert!(first.members.all()[0].tables.is_ok(), "{:?}", first.members.all()[0].tables);
    let (before, commands): (&[&str], &[&str]) = match name {
        "oracle" => (&["tipos", "\"Nota Fiscal\""], &ORACLE),
        "db2" => (&["tipos", "\"Nota Fiscal\""], &DB2),
        "cassandra" => (&[], &CASSANDRA),
        _ => (&["tipos", "\"Nota Fiscal\""], &SQL_SERVER),
    };
    for table in before {
        let _ = first.execute_on(name, &format!("drop table {table}")).await;
    }
    for sql in commands {
        first.execute_on(name, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let apart = Config::from_toml(&format!("run_at_source = false\n{toml}")).unwrap();
    let apart = Engine::open(&apart, connector).await.unwrap();
    Some((first, apart))
}

async fn everything(name: &'static str, table: &'static str, expected: [&str; 2]) {
    let Some((e, apart)) = sessions(name).await else { return };
    let sql = format!("select id, i8, n, d, ts, tz, vc, txt from {table} where id < 3 order by id");
    assert_eq!(rows(&e, &sql).await, expected);
    assert_eq!(rows(&e, &format!("select \"Número\", id from {name}.\"Nota Fiscal\"")).await.len(), 0);
    let native =
        format!("select a from remote('{name}', 'select cast(id + 1 as int) as \"a\" from tipos') where a > 3 order by a");
    assert_eq!(rows(&e, &native).await, ["4", "5"]);
    assert!(error(&e, &format!("select * from remote('{name}', 'select nada from tipos')")).await.starts_with("source "));

    let filters = common::filters_agree(&e, &apart, &[table]).await;
    let queries = common::sources_agree(&e, &apart, &[table]).await;
    assert!(filters > 100 && queries > 100, "only {filters} and {queries}");

    for column in ["vc", "txt"] {
        common::texts_agree(&e, table, column, "id").await;
    }
    common::numbers_agree(&e, &apart, name).await;
    let plan = common::sent(&e, &format!("select id from {table} where upper(vc) = 'ABC'")).await;
    assert!(plan.contains("upper("), "{plan}");

    let mut wrong = vec![];
    for sql in [
        format!("select * from {table} where id < 3"),
        format!("select n, count(*) from {table} group by n"),
        format!("select a.id from {table} a join {table} b on a.i8 = b.i8"),
    ] {
        wrong.extend(common::estimates_agree(&e, &sql, 2.0).await);
        wrong.extend(common::estimates_agree(&apart, &sql, 2.0).await);
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    let change = |sql: String| {
        let e = &e;
        async move { run(e, &sql, vec![]).await.map(|_| ()).unwrap_or_else(|err| panic!("{sql}: {err}")) }
    };
    let all = format!("select * from {table} where id <= 10 order by id");
    let before = rows(&e, &all).await;
    change(format!("insert into {table} (id, vc, n, ts) select id + 10, vc, n, ts from {table}")).await;
    let check = format!("select count(*) from {table} a join {table} b on a.id = b.id + 10 and a.ts = b.ts and a.n = b.n");
    assert_eq!(rows(&e, &check).await, ["2"]);
    change(format!("update {table} set n = n * 2, vc = upper(vc) where id = 11 or vc = 'nada'")).await;
    assert_eq!(rows(&e, &format!("select n from {table} where id = 11")).await, ["24.68"]);
    let failure = error(&e, &format!("insert into {table} (id) values (50), (51), (1)")).await;
    assert!(failure.starts_with("source ") || failure.contains(name), "{failure}");
    change(format!("delete from {table} where id > 10")).await;
    assert_eq!(rows(&e, &all).await, before);
    assert_eq!(rows(&e, &format!("select count(*) from {table}")).await, ["4"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn oracle() {
    let expected = [
        "1|123456789012345678|12.34|2026-02-28T00:00:00|2026-02-28T13:14:15.123456|2026-02-28T13:14:15.123456Z|Ação d'água \\ 100%|texto",
        "2|-1|-0.05|1900-01-01T00:00:00|1969-12-31T23:59:59.999999|1969-12-31T23:59:59.999999Z|ABC|x",
    ];
    everything("oracle", "oracle.tipos", expected).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_server() {
    let expected = [
        "1|9007199254740993|12.34|2026-02-28|2026-02-28T13:14:15.123456|2026-02-28T13:14:15.123456Z|Acao d'agua \\ 100%|texto",
        "2|-1|-0.05|1900-01-01|1969-12-31T23:59:59.999999|1969-12-31T23:59:59.999999Z|ABC|",
    ];
    everything("sqlserver", "sqlserver.tipos", expected).await;
    // It shows them in uppercase, and nothing would be equal to the ones of another database.
    let Some((e, apart)) = sessions("sqlserver").await else { return };
    let key = "0b8a3f0e-1111-4222-8333-444455556666";
    for e in [&e, &apart] {
        for condition in [format!("t.u = '{key}'"), format!("t.u in (select '{key}')"), "t.u like '0b8a%-444455556666'".into()] {
            let sql = format!("select t.u from sqlserver.tipos t where {condition}");
            assert_eq!(rows(e, &sql).await, [key], "{sql}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn db2() {
    let expected = [
        "1|9007199254740993|12.34|2026-02-28|2026-02-28T13:14:15.123456|2026-02-28T13:14:15.123456|Ação d'água \\ 100%|texto",
        "2|-1|-0.05|1900-01-01|1969-12-31T23:59:59.999999|1969-12-31T23:59:59.999999|ABC|",
    ];
    everything("db2", "db2.tipos", expected).await;
}

/// No joins, no transactions and hardly any filter: everything else is up to Trevo.
#[tokio::test(flavor = "multi_thread")]
async fn cassandra() {
    let Some((e, apart)) = sessions("cassandra").await else { return };
    let t = "cassandra.trevo.tipos";
    let sql = format!("select id, i2, i8, f4, f8, n, v, b, d, t, ts, vc, u, l from {t} where id < 3 order by id");
    let expected = [
        "1|7|9007199254740993|0.1|0.1|12.34000000000000000000|99.00000000000000000000|true|2026-02-28|13:14:15.123456|\
         2026-02-28T13:14:15.123Z|Ação d'água \\ 100%|0b8a3f0e-1111-4222-8333-444455556666|[1, 2]",
        "2|-7|-1|∅|-1.5|-0.05000000000000000000|∅|false|1900-01-01|00:00:00|1969-12-31T23:59:59.999Z|ABC|∅|∅",
    ];
    assert_eq!(rows(&e, &sql).await, expected);
    assert_eq!(rows(&e, "select id from cassandra.trevo.notas where \"Número\" = 5").await, ["6"]);
    let filters = common::filters_agree(&e, &apart, &[t]).await;
    let queries = common::sources_agree(&e, &apart, &[t]).await;
    assert!(filters > 100 && queries > 100, "only {filters} and {queries}");
    for (condition, sent) in [
        ("id = 1 and vc = 'ABC'", "WHERE \"id\" = 1 AND \"vc\" = 'ABC' ALLOW FILTERING"),
        ("id in (1, 2)", "WHERE \"id\" IN (1, 2)"),
        ("vc = 'it''s'", "WHERE \"vc\" = 'it''s' ALLOW FILTERING"),
    ] {
        let plan = rows(&e, &format!("explain select id from {t} where {condition}")).await.join("\n");
        assert!(plan.contains(sent), "{plan}");
    }
    assert_eq!(rows(&e, &format!("select a.id from {t} a join {t} b on a.id = b.id + 1 order by 1")).await, ["2", "3", "4"]);
    let counted = common::estimates_agree(&e, &format!("select b, count(*) from {t} where id > 1 group by b"), 3.0).await;
    assert!(counted.is_empty(), "{}", counted.join("\n"));
    let native = "select vc from remote('cassandra', 'select id, vc from trevo.tipos where id = 1') where vc like 'A%'";
    assert_eq!(rows(&e, native).await, ["Ação d'água \\ 100%"]);
    assert_eq!(rows(&e, &native.replace("'A%'", "'x%'")).await.len(), 0);
    assert!(error(&e, &format!("select np('cassandra', 'id') from {t}")).await.contains("no expressions"));
    assert!(error(&e, &format!("delete from {t}")).await.contains("no transactions"));
}

/// Random queries and changes over one of these and a PostgreSQL. See tests/random.rs.
async fn random(name: &str, short: &str) {
    let Some(source) = source(name) else { return };
    let toml = format!("[sources]\n{short} = {source}\npg = 'postgres://trevo:trevo@127.0.0.1:56432/vendas'");
    let open = async |options: &str| {
        let writable = format!("{options}\n{toml}")
            .replace("'postgres:", "{ url = 'postgres:")
            .replace("/vendas'", "/vendas', writable = true }");
        let e = Engine::open(&Config::from_toml(&writable).unwrap(), Arc::new(Connector::default())).await.unwrap();
        for m in e.members.all() {
            assert!(m.tables.is_ok(), "{}: {:?}", m.name, m.tables);
        }
        e
    };
    let judge = Judge::new(short).await;
    let server = SERVERS.iter().find(|s| s.name == short).unwrap();
    let shapes: Vec<&Shape> = vec![server, &SHAPES[0]];
    let engine = open("").await;
    engine.execute_on("pg", common::random::STATE).await.unwrap();
    for shape in &shapes {
        for (n, table) in ["r_a", "r_b", "r_w", "r_l"].into_iter().enumerate() {
            let rows = match table {
                "r_w" => vec![],
                // The Sybase of the tests is small, and closes the connection when it is too much.
                "r_l" if shape.name == "sy" => large(6_000, 7919),
                "r_l" => large(12_000, 7919),
                _ => small(&mut Dice(seed().wrapping_mul(1000) + n as u64), 14),
            };
            let rows = kept(shape.name, rows);
            judge.put(shape, table, &rows).await;
            let mut all = vec![];
            if shape.name == "sy" {
                all.push(format!("delete from {table}"));
            } else {
                let _ = engine.execute_on(shape.name, &format!("drop table {table}")).await;
                all.push(shape.create(table, false));
            }
            for sql in all {
                engine.execute_on(shape.name, &sql).await.unwrap_or_else(|e| panic!("{}: {e}\n{sql}", shape.name));
            }
            // Some take one row at a time.
            let (count, mut rows) = (rows.len(), inserts(shape.name, table, &rows));
            let mut at_once = 8;
            // Each statement opens a connection, so they go together.
            match shape.name {
                "sy" => {
                    rows = rows.chunks(50).map(|some| some.join("\n")).collect();
                    at_once = 1;
                }
                "ora" => rows = rows.chunks(50).map(|some| format!("begin {}; end;", some.join("; "))).collect(),
                _ => {}
            }
            let done = futures::stream::iter(&rows).map(|sql| engine.execute_on(shape.name, sql)).buffer_unordered(at_once);
            let done: Vec<Result<u64, String>> = done.collect().await;
            if let Some(e) = done.into_iter().find_map(Result::err) {
                panic!("{}, {table}: {e:.600}", shape.name);
            }
            let there = format!("select count(*) as n from {table}");
            let there = common::rows(&engine, &format!("select * from remote('{}', '{there}')", shape.name)).await;
            assert_eq!(there.concat().parse(), Ok(count as f64), "{}, {table}", shape.name);
        }
    }
    let engine = open("").await;
    let mut writer = Writer::new(seed(), shapes.clone(), &["r_a", "r_b"]);
    let queries = (0..count(900)).map(|_| writer.query()).collect();
    check(&judge, queries, &[(&engine, Way::There), (&engine, Way::Here), (&engine, Way::Parameters)], 4).await;
    let few = open("memory_limit_mb = 32").await;
    let mut writer = Writer::new(seed(), shapes.clone(), &["r_l"]);
    let queries = (0..count(80)).map(|_| writer.large_query()).collect();
    check(&judge, queries, &[(&engine, Way::There), (&few, Way::Here), (&few, Way::Parameters)], 4).await;
    if server.writable {
        changes(&judge, &engine, &shapes, &[0], &["r_a", "r_b"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn oracle_random() {
    random("oracle", "ora").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_server_random() {
    random("sqlserver", "ms").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn db2_random() {
    random("db2", "d2").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sybase_random() {
    random("sybase", "sy").await;
}

/// Without counting, from the statistics that each database keeps.
async fn remembers(name: &str, prepare: &[&str]) {
    let Some(source) = source(name) else { return };
    let toml = format!("run_at_source = false\nexplain_seconds = 0\n[sources]\n{name} = {source}");
    let open = || async { Engine::open(&Config::from_toml(&toml).unwrap(), Arc::new(Connector::default())).await.unwrap() };
    let first = open().await;
    for sql in prepare {
        first.execute_on(name, sql).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
    }
    // The sizes of the tables are read when it opens.
    let e = open().await;
    let sql = format!("select grupo, count(*) from {name}.muitos group by grupo");
    let wrong = common::estimates_agree(&e, &sql, 2.0).await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    let text = rows(&e, &format!("explain {sql}")).await.join("\n");
    assert!(text.contains("rows=20,000") && text.contains("(statistics)"), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn oracle_remembers() {
    remembers(
        "oracle",
        &[
            "begin execute immediate 'drop table muitos'; exception when others then null; end;",
            "create table muitos as select level id, mod(level, 50) grupo from dual connect by level <= 20000",
            "begin dbms_stats.gather_table_stats(user, 'MUITOS'); end;",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_server_remembers() {
    remembers("sqlserver", &[
        "drop table if exists muitos",
        "with n(id) as (select 1 union all select id + 1 from n where id < 20000) select id, id % 50 grupo into muitos from n option (maxrecursion 0)",
        "create statistics grupo on muitos (grupo) with fullscan",
    ]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn db2_remembers() {
    remembers("db2", &[
        "drop table if exists muitos",
        "create table muitos (id int, grupo int)",
        "insert into muitos with n(id) as (values 1 union all select id + 1 from n where id < 20000) select id, mod(id, 50) from n",
        "call sysproc.admin_cmd('runstats on table db2inst1.muitos with distribution on all columns')",
    ]).await;
}

/// Its tables come from dev/fixtures/sybase.sql, because it refuses CREATE TABLE inside a transaction.
#[tokio::test(flavor = "multi_thread")]
async fn sybase() {
    let Some(source) = source("sybase") else { return };
    let toml = format!("[sources]\nsybase = {source}");
    let connector = Arc::new(Connector::default());
    let e = Engine::open(&Config::from_toml(&toml).unwrap(), connector.clone()).await.unwrap();
    assert!(e.members.all()[0].tables.is_ok(), "{:?}", e.members.all()[0].tables);
    let apart = Config::from_toml(&format!("run_at_source = false\n{toml}")).unwrap();
    let apart = Engine::open(&apart, connector).await.unwrap();
    let t = "sybase.tipos";
    for table in e.members.all()[0].tables.as_ref().unwrap().iter().filter(|t| !t.is_view) {
        assert!(table.columns.iter().any(|c| c.pk.is_some()), "no key: {table:?}");
    }
    assert_eq!(
        rows(&e, &format!("select id, i2, i8, f8, n, d, ts, bt, dt, u8, vc, txt from {t} where id < 3 order by id")).await,
        [
            "1|7|9007199254740993|0.1|12.34|2026-02-28|2026-02-28T13:14:15.123456|13:14:15.123456|2026-02-28T13:14:15|18446744073709551615|Acao d'agua \\ 100%|texto",
            "2|-7|-1|-1.5|-0.05|1900-01-01|1969-12-31T23:59:59.999999|23:59:59.999999|1969-12-31T23:59:59|0|ABC|x",
        ]
    );
    let filters = common::filters_agree(&e, &apart, &[t]).await;
    let queries = common::sources_agree(&e, &apart, &[t]).await;
    assert!(filters > 100 && queries > 100, "only {filters} and {queries}");
    for column in ["vc", "txt"] {
        common::texts_agree(&e, t, column, "id").await;
    }
    run(&e, "delete from sybase.notas", vec![]).await.unwrap();
    run(&e, "insert into sybase.notas values (1, 'um'), (2, 'dois')", vec![]).await.unwrap();
    assert!(run(&e, "insert into sybase.notas values (3, 'x'), (1, 'y')", vec![]).await.is_err());
    run(&e, "update sybase.notas set nome = 'tres' where id = 2", vec![]).await.unwrap();
    assert_eq!(rows(&e, "select * from sybase.notas order by id").await, ["1|um", "2|tres"]);
    let native = "select a from remote('sybase', 'select id + 1 as a from tipos') where a > 3 order by a";
    assert_eq!(rows(&e, native).await, ["4", "5"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn splunk() {
    let Some(source) = source("splunk") else { return };
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let http = reqwest::Client::builder().danger_accept_invalid_certs(true).build().unwrap();
    // A new name each time, because what Splunk indexes stays there.
    let run = format!("r{}", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis());
    let events: String = (0..300)
        .map(|i| {
            let minute = i / 60;
            let status = ["200", "404", "OK"][i % 3];
            format!("2026-02-28T13:{minute:02}:{:02}.000Z corrida={run} n={i} status={status} uri=\"/a b/{i}\"\n", i % 60)
        })
        .collect();
    // One at a time and each from its own source, because Splunk joins what looks like the lines of one event.
    for (i, line) in events.lines().enumerate() {
        let url = format!("https://127.0.0.1:56089/services/receivers/simple?index=main&sourcetype=trevo&source=trevo{i}");
        let answer = http.post(url).basic_auth("admin", Some("Trevo-2026")).body(line.to_string()).send().await.unwrap();
        assert!(answer.status().is_success(), "{answer:?}");
    }
    let toml = format!("[sources]\nlogs = {source}");
    let config = Config::from_toml(&toml).unwrap();
    let e = Engine::open(&config, Arc::new(Connector::default())).await.unwrap();
    let all = format!("select count(*) from logs.main where corrida = '{run}'");
    let mut found = vec![];
    for _ in 0..60 {
        // The columns come from the events, so the first ones have to be there.
        let _ = e.refresh("logs").await;
        found = common::run(&e, &all, vec![]).await.map(|b| common::text(&b)).unwrap_or_else(|e| vec![e.to_string()]);
        if found == ["300"] {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    let native = common::run(&e, "select * from remote('logs', 'search index=main | stats count, sum(linecount)')", vec![])
        .await
        .map(|b| common::text(&b));
    assert_eq!(found, ["300"], "{:?} {native:?}", e.members.all()[0].tables);
    let of =
        |rest: &str| format!("select n, status, uri from logs.main where corrida = '{run}' and {rest} order by cast(n as int)");
    assert_eq!(rows(&e, &of("uri = '/a b/7'")).await, ["7|404|/a b/7"]);
    // Splunk ignores case, and Trevo doesn't.
    assert_eq!(rows(&e, &of("status = 'ok'")).await.len(), 0);
    let some = of("_time >= timestamp '2026-02-28 13:02:00' and _time < timestamp '2026-02-28 13:02:03'");
    assert_eq!(rows(&e, &some).await, ["120|200|/a b/120", "121|404|/a b/121", "122|OK|/a b/122"]);
    let grouped = format!("select status, count(*) from logs.main where corrida = '{run}' group by status order by 1");
    assert_eq!(rows(&e, &grouped).await, ["200|100", "404|100", "OK|100"]);
    let native = format!("select total from remote('logs', 'search index=main corrida={run} | stats count as total')");
    assert_eq!(rows(&e, &native).await, ["300"]);
    assert!(error(&e, "select * from remote('logs', 'search index=main | naoexiste')").await.starts_with("source logs: "));
}
