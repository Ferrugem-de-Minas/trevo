//! Oracle and SQL Server, of dev/servers.yml. Only with TREVO_TEST_SERVERS, besides
//! what tests/jdbc.rs needs: `dev/drivers.sh DIR all` downloads the drivers.

mod common;

use std::sync::Arc;

use common::{error, rows, run};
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

async fn sessions(name: &str) -> Option<(Engine, Engine)> {
    std::env::var("TREVO_TEST_SERVERS").ok()?;
    let dir = std::env::var("TREVO_TEST_DRIVERS").expect("TREVO_TEST_DRIVERS");
    let jar = |start: &str| {
        let mut files = std::fs::read_dir(&dir).unwrap().map(|f| f.unwrap().path().display().to_string());
        files.find(|f| f.rsplit('/').next().unwrap().starts_with(start)).unwrap_or_else(|| panic!("no {start} in {dir}"))
    };
    let source = match name {
        "oracle" => format!(
            "{{ url = 'jdbc:oracle:thin:@127.0.0.1:56521/FREEPDB1', driver = '{}', user = 'trevo', password = 'trevo', writable = true, include = ['TREVO.*'] }}",
            jar("ojdbc")
        ),
        _ => format!(
            "{{ url = 'jdbc:sqlserver://127.0.0.1:56433;encrypt=false', driver = '{}', user = 'sa', password = 'Trevo-2026', writable = true, include = ['dbo.*'] }}",
            jar("mssql")
        ),
    };
    let toml = format!("[sources]\n{name} = {source}");
    let connector = Arc::new(Connector::default());
    let first = Engine::open(&Config::from_toml(&toml).unwrap(), connector.clone()).await.unwrap();
    assert!(first.members.all()[0].tables.is_ok(), "{:?}", first.members.all()[0].tables);
    for table in ["tipos", "\"Nota Fiscal\""] {
        let _ = first.execute_on(name, &format!("drop table {table}")).await;
    }
    for sql in if name == "oracle" { ORACLE } else { SQL_SERVER } {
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
}
