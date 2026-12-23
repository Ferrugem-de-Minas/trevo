//! Databases reached through their JDBC drivers, in the memory of the bridge.
//! TREVO_JAR is the classpath of the bridge and TREVO_TEST_DRIVERS a directory
//! with the JARs of H2, HSQLDB and Derby. Without them these tests do nothing.

mod common;

use std::sync::Arc;

use common::{error, rows};
use trevo::application::engine::{Engine, Outcome};
use trevo::infrastructure::{config::Config, sources::Connector};

const SOURCES: [&str; 3] = ["h2", "hsqldb", "derby"];

/// Two sessions over the same databases; the second does joins and aggregations by itself.
async fn sessions(name: &str) -> Option<(Engine, Engine)> {
    let dir = std::env::var("TREVO_TEST_DRIVERS").ok()?;
    std::env::var("TREVO_JAR").ok()?;
    let jar = |start: &str| {
        let files = std::fs::read_dir(&dir).unwrap().map(|f| f.unwrap().path().display().to_string());
        files
            .filter(|f| f.rsplit('/').next().unwrap().starts_with(start))
            .map(|f| format!("{f:?}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let toml = format!(
        "[sources]
h2 = {{ url = 'jdbc:h2:mem:{name};DB_CLOSE_DELAY=-1', driver = [{}], user = 'sa', writable = true }}
hsqldb = {{ url = 'jdbc:hsqldb:mem:{name}', driver = [{}], user = 'SA', writable = true }}
derby = {{ url = 'jdbc:derby:memory:{name};create=true', driver = [{}], class = 'org.apache.derby.iapi.jdbc.AutoloadedDriver', user = 'app', writable = true }}",
        jar("h2-"),
        jar("hsqldb-"),
        jar("derby")
    );
    let connector = Arc::new(Connector::default());
    let first = Engine::open(&Config::from_toml(&toml).unwrap(), connector.clone()).await.unwrap();
    for m in first.members.all() {
        assert!(m.tables.is_ok(), "{}: {:?}", m.name, m.tables);
    }
    for (source, bytes) in [("h2", "varbinary(9)"), ("hsqldb", "varbinary(9)"), ("derby", "varchar(9) for bit data")] {
        for sql in [
            format!(
                "create table tipos (id int primary key, i2 smallint, i8 bigint, f4 real, f8 double precision, n decimal(10, 2),
                 b boolean, d date, t time, ts timestamp, vc varchar(30), ch char(5), txt clob, bin {bytes})"
            ),
            "insert into tipos values (1, 7, 9007199254740993, 0.1, 0.1, 12.34, true, date('2026-02-28'), time('13:14:15'),
             timestamp('2026-02-28 13:14:15.123456'), 'Ação d''água \\ 100%', 'ab', 'texto', null)"
                .to_string(),
            "insert into tipos values (2, -7, -1, -1.5, -0.0, -0.05, false, date('1900-01-01'), time('00:00:00'),
             timestamp('1969-12-31 23:59:59.999999'), 'ABC', 'AB', '', null)"
                .to_string(),
            "insert into tipos (id) values (3)".to_string(),
            "insert into tipos (id, vc, ch) values (4, 'abc', 'ab')".to_string(),
            "create table \"Nota Fiscal\" (\"Número\" int, \"id\" int, \"ID\" int)".to_string(),
        ] {
            // Only Derby takes the functions, and the others take the standard literals.
            let sql = if source == "derby" { sql } else { literals(&sql) };
            first.execute_on(source, &sql).await.unwrap();
        }
    }
    let apart = Config::from_toml(&format!("run_at_source = false\n{toml}")).unwrap();
    let apart = Engine::open(&apart, connector).await.unwrap();
    Some((first, apart))
}

fn literals(sql: &str) -> String {
    let mut out = sql.to_string();
    for word in ["date", "timestamp", "time"] {
        out = out.replace(&format!("{word}('"), &format!("{word} '")).replace("')", "'");
    }
    // The parenthesis that closes VALUES may have gone with the others.
    if out.contains("values (") && !out.trim_end().ends_with(')') {
        out.push(')');
    }
    out
}

const TABLES: [&str; 3] = ["h2.tipos", "hsqldb.tipos", "derby.tipos"];

#[tokio::test(flavor = "multi_thread")]
async fn running_there_never_changes_the_result() {
    let Some((e, apart)) = sessions("iguais").await else { return };
    let filters = common::filters_agree(&e, &apart, &TABLES).await;
    let queries = common::sources_agree(&e, &apart, &TABLES).await;
    assert!(filters > 500 && queries > 500, "only {filters} and {queries}");
}

#[tokio::test(flavor = "multi_thread")]
async fn names_values_and_errors() {
    let Some((e, _)) = sessions("nomes").await else { return };
    for s in SOURCES {
        let sql = format!("select id, i8, n, b, d, t, ts, vc, txt from {s}.tipos where id < 3 order by id");
        let expected = [
            "1|9007199254740993|12.34|true|2026-02-28|13:14:15|2026-02-28T13:14:15.123456|Ação d'água \\ 100%|texto",
            "2|-1|-0.05|false|1900-01-01|00:00:00|1969-12-31T23:59:59.999999|ABC|",
        ];
        assert_eq!(rows(&e, &sql).await, expected, "{s}");
        assert_eq!(rows(&e, &format!("select \"Número\", id, \"ID\" from {s}.\"Nota Fiscal\"")).await.len(), 0, "{s}");
        // The database does it alone, although the case of the names is another.
        let plan = rows(&e, &format!("explain select n, count(*) from {s}.tipos group by n")).await.join("\n");
        assert!(plan.contains("GROUP BY \"N\"") && !plan.contains("AggregateExec"), "{plan}");
        let sql = format!("select a from remote('{s}', 'select id + 1 as \"a\" from tipos') where a > 3 order by a");
        assert_eq!(rows(&e, &sql).await, ["4", "5"], "{s}");
        let failure = error(&e, &format!("select * from remote('{s}', 'select nada from tipos')")).await;
        assert!(failure.starts_with(&format!("source {s}: ")), "{failure}");
    }
    let sql = "select count(*) from h2.tipos a join derby.tipos b on a.id = b.id join hsqldb.tipos c on c.i8 = b.i8";
    assert_eq!(rows(&e, sql).await, ["2"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn writes() {
    let Some((e, _)) = sessions("escreve").await else { return };
    let e = &e;
    let change = |sql: String| async move {
        match e.run(&sql, vec![], None).await? {
            Outcome::Changed(n) => Ok(n),
            Outcome::Rows(_) => Err("rows".to_string()),
        }
    };
    for s in SOURCES {
        let t = format!("{s}.tipos");
        for from in SOURCES.iter().filter(|f| **f != s) {
            assert_eq!(change(format!("delete from {t}")).await, Ok(4), "{s}");
            assert_eq!(change(format!("insert into {t} select * from {from}.tipos")).await, Ok(4), "{from} to {s}");
            let all = |s: &str| format!("select id, i2, i8, f8, n, b, d, t, ts, vc, txt from {s}.tipos order by id");
            assert_eq!(rows(e, &all(s)).await, rows(e, &all(from)).await, "{from} to {s}");
        }
    }
    for s in SOURCES {
        let t = format!("{s}.tipos");
        assert_eq!(change(format!("update {t} set n = n * 2, vc = upper(vc) where vc = 'abc' or id = 1")).await, Ok(2), "{s}");
        assert_eq!(rows(e, &format!("select n, vc from {t} where id = 1")).await, ["24.68|AÇÃO D'ÁGUA \\ 100%"], "{s}");
        assert_eq!(change(format!("update {t} set n = 1 where id = 2")).await, Ok(1), "{s}");
        let failure = change(format!("insert into {t} (id) values (50), (51), (1)")).await;
        assert!(failure.is_err(), "{s}");
        assert_eq!(rows(e, &format!("select count(*) from {t}")).await, ["4"], "{s}");
        // None of these databases has this SQL.
        let sql = format!(
            "insert into {t} (id, n, vc) values (2, 5, 'x'), (9, 90, 'y') \
             on conflict (id) do update set n = tipos.n + excluded.n returning id, n, vc"
        );
        let mut got = rows(e, &sql).await;
        got.sort();
        assert_eq!(got, ["2|6.00|ABC", "9|90.00|y"], "{s}");
        assert_eq!(rows(e, &format!("delete from {t} where id = 9 returning vc, id + 1")).await, ["y|10"], "{s}");
        assert_eq!(rows(e, &format!("update {t} set n = 1 where id = 2 returning n")).await, ["1.00"], "{s}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_estimates_each_step() {
    let Some((e, apart)) = sessions("estima").await else { return };
    let mut wrong = vec![];
    for s in SOURCES {
        for sql in [
            format!("select * from {s}.tipos where id < 3"),
            format!("select b, count(*) from {s}.tipos group by b"),
            format!("select a.id from {s}.tipos a join {s}.tipos b on a.i8 = b.i8 where b.f8 > 0"),
            format!("select a.id from {s}.tipos a join h2.tipos b on a.id = b.id and b.vc = 'abc'"),
            format!("select a from remote('{s}', 'select id + 1 as \"a\" from tipos') where a > 3"),
        ] {
            wrong.extend(common::estimates_agree(&e, &sql, 2.0).await);
            wrong.extend(common::estimates_agree(&apart, &sql, 2.0).await);
            let text = rows(&e, &format!("explain {sql}")).await.join("\n");
            assert!(!text.contains("rows=?"), "{text}");
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A count that takes too long stops in the database too, not only here.
#[tokio::test(flavor = "multi_thread")]
async fn explain_gives_up_on_a_long_count() {
    let Some((e, _)) = sessions("demora").await else { return };
    let start = std::time::Instant::now();
    let sql = "explain select x from remote('h2', 'select x from system_range(1, 1000000000000) where x % 7 = 9')";
    let text = rows(&e, sql).await.join("\n");
    assert!(text.contains("reading h2: rows=?"), "{text}");
    assert!((4..12).contains(&start.elapsed().as_secs()), "{:?}", start.elapsed());
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    let running = "select n from remote('h2', 'select count(*) as \"n\" from information_schema.sessions
                   where executing_statement like ''%system_range(1, 1000000000000)%'' and executing_statement not like ''%sessions%''')";
    assert_eq!(rows(&e, running).await, ["0"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn functions_run_there() {
    let Some((e, apart)) = sessions("funcoes").await else { return };
    for source in SOURCES {
        for column in ["vc", "ch", "txt"] {
            common::texts_agree(&e, &format!("{source}.tipos"), column, "id").await;
        }
        common::numbers_agree(&e, &apart, source).await;
    }
    for source in ["h2", "hsqldb"] {
        let plan = common::sent(&e, &format!("select id from {source}.tipos where upper(vc) = 'ABC'")).await;
        assert!(plan.contains("upper(\"VC\") = 'ABC' OR regexp_"), "{plan}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn access() {
    let Some(dir) = std::env::var("TREVO_TEST_DRIVERS").ok().filter(|_| std::env::var("TREVO_JAR").is_ok()) else { return };
    let folder = tempfile::tempdir().unwrap();
    let toml = format!(
        "[sources]\na = {{ url = 'jdbc:ucanaccess://{}/loja.accdb;newdatabaseversion=V2010', driver = '{dir}/ucanaccess-5.1.3-uber.jar', writable = true }}",
        folder.path().display()
    );
    let connector = Arc::new(Connector::default());
    let e = Engine::open(&Config::from_toml(&toml).unwrap(), connector.clone()).await.unwrap();
    for sql in [
        "create table tipos (id long primary key, i2 integer, f8 double, n decimal(10, 2), b yesno, ts datetime, vc text(30), txt memo, m currency)",
        "insert into tipos values (1, 7, 0.1, 12.34, true, #2026-02-28 13:14:15#, 'Ação d''água \\ 100%', 'texto', 1234.5)",
        "insert into tipos values (2, -7, -1.5, -0.05, false, #1900-01-01 00:00:00#, 'ABC', 'x', -1)",
        "insert into tipos (id, vc) values (3, 'abc')",
        "create table [Nota Fiscal] (id long primary key, [Número] long)",
    ] {
        e.execute_on("a", sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    e.refresh("a").await.unwrap();
    assert_eq!(
        rows(&e, "select id, i2, f8, n, b, ts, vc, txt, m from a.tipos order by id").await,
        [
            "1|7|0.1|12.34|true|2026-02-28T13:14:15|Ação d'água \\ 100%|texto|1234.5000",
            "2|-7|-1.5|-0.05|false|1900-01-01T00:00:00|ABC|x|-1.0000",
            "3|∅|∅|∅|false|∅|abc|∅|∅",
        ]
    );
    // Another Java process reads the file, and the driver describes it in another way.
    let again = Engine::open(&Config::from_toml(&toml).unwrap(), Arc::new(Connector::default())).await.unwrap();
    assert_eq!(rows(&again, "select m, n, vc from a.tipos where m = 1234.5").await, ["1234.5000|12.34|Ação d'água \\ 100%"]);
    let apart = Config::from_toml(&format!("run_at_source = false\n{toml}")).unwrap();
    let apart = Engine::open(&apart, connector).await.unwrap();
    assert!(common::filters_agree(&e, &apart, &["a.tipos"]).await > 50);
    assert!(common::sources_agree(&e, &apart, &["a.tipos"]).await > 50);
    common::run(&e, "insert into a.\"Nota Fiscal\" (id, \"Número\") values (1, 10), (2, 20)", vec![]).await.unwrap();
    common::run(&e, "update a.\"Nota Fiscal\" set \"Número\" = 30 where id = 2", vec![]).await.unwrap();
    assert_eq!(rows(&e, "select sum(\"Número\") from a.\"Nota Fiscal\"").await, ["40"]);
}
