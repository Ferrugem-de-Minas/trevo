//! Writing to real databases: see tests/federation.rs for how to run them.

mod common;

use common::{configured, error, rows};
use trevo::application::engine::{Engine, Outcome};

/// Every source of dev/trevo.toml, now writable. The SQLite file is a copy, so
/// that the tests that read it at the same time don't wait for these.
async fn writable() -> Option<Engine> {
    static COPY: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    configured(|toml| {
        let copy = COPY.get_or_init(|| {
            let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("escrita.sqlite");
            std::fs::copy("dev/metas.sqlite", &path).unwrap();
            path.display().to_string()
        });
        let toml = toml.replace("dev/metas.sqlite", copy);
        let lines = toml.lines().map(|l| match l.split_once(" = \"") {
            Some((name, url)) => format!("{name} = {{ url = \"{}, writable = true }}", url),
            None => l.to_string(),
        });
        lines.collect::<Vec<_>>().join("\n")
    })
    .await
}

async fn change(e: &Engine, sql: &str) -> Result<u64, String> {
    match e.run(sql, vec![], None).await? {
        Outcome::Changed(n) => Ok(n),
        Outcome::Rows(_) => panic!("{sql} gave rows"),
    }
}

async fn native(e: &Engine, source: &str, statements: &[&str]) {
    for sql in statements {
        change(e, &format!("EXECUTE ON {source} {sql}")).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
    }
}

const TABLES: [(&str, &str, &str); 5] = [
    ("vendas", "create table {t} (id int primary key, n numeric(12,3), t text, d date, quando timestamp, ok boolean, padrao text default 'sim')", ""),
    ("crm", "create table {t} (id int primary key, n decimal(12,3), t text, d date, quando datetime(6), ok bit(1), padrao varchar(9) default 'sim')", ""),
    ("crm_maria", "create table {t} (id int primary key, n decimal(12,3), t text, d date, quando datetime(6), ok bit(1), padrao varchar(9) default 'sim')", ""),
    ("eventos", "create table {t} (id Int32, n Nullable(Decimal(12,3)), t Nullable(String), d Nullable(Date32), quando Nullable(DateTime64(6, 'UTC')), ok Nullable(Bool), padrao String default 'sim')", " engine = MergeTree order by id"),
    ("metas", "create table {t} (id integer primary key, n numeric, t text, d date, quando timestamp, ok boolean, padrao text default 'sim')", ""),
];

/// Tables with the same columns in the five databases, seen by a new session.
async fn tables(name: &str) -> Option<Engine> {
    let e = writable().await?;
    for (source, create, tail) in TABLES {
        native(&e, source, &[&format!("drop table if exists {name}"), &(create.replace("{t}", name) + tail)]).await;
    }
    writable().await
}

const ROWS: &str =
    "(1, 12.345, 'Ação d''água \\ 100% \"x\" `y`', date '2026-02-28', timestamp '2026-02-28 13:14:15.123456', true),
    (2, -0.001, '', date '1900-01-01', timestamp '1969-12-31 23:59:59.999999', false),
    (3, null, null, null, null, null)";

#[tokio::test(flavor = "multi_thread")]
async fn copies_between_every_pair_of_databases() {
    let Some(e) = tables("copia").await else { return };
    let list = "id, n, t, cast(d as varchar), cast(quando as varchar), ok, padrao";
    for (from, ..) in TABLES {
        let clean = change(&e, &format!("delete from {from}.copia")).await;
        assert!(clean.is_ok(), "{from}: {clean:?}");
        let sql = format!("insert into {from}.copia (id, n, t, d, quando, ok) values {ROWS}");
        assert_eq!(change(&e, &sql).await, Ok(3), "{from}");
        let original = rows(&e, &format!("select {list} from {from}.copia order by id")).await;
        assert!(original[0].starts_with("1|12.345|Ação d'água \\ 100% \"x\" `y`|2026-02-28|2026-02-28"), "{from}: {original:?}");
        assert!(original[0].ends_with("|true|sim") && original[2] == "3|∅|∅|∅|∅|∅|sim", "{from}: {original:?}");
        for (to, ..) in TABLES.iter().filter(|t| t.0 != from) {
            change(&e, &format!("delete from {to}.copia")).await.unwrap();
            // SQLite keeps dates as text, which is also how they leave it.
            let copied = change(&e, &format!("insert into {to}.copia select * from {from}.copia")).await;
            assert_eq!(copied, Ok(3), "{from} to {to}");
            let same = "select a.id from {a}.copia a join {b}.copia b on a.id = b.id
                where a.t is not distinct from b.t and a.ok is not distinct from b.ok and a.padrao = b.padrao
                  and cast(a.n as decimal(12,3)) is not distinct from cast(b.n as decimal(12,3))
                  and cast(a.d as date) is not distinct from cast(b.d as date)
                  and cast(cast(a.quando as timestamp) as varchar) is not distinct from cast(cast(b.quando as timestamp) as varchar)
                order by 1";
            let same = rows(&e, &same.replace("{a}", from).replace("{b}", to)).await;
            assert_eq!(same, ["1", "2", "3"], "{from} to {to}: {:?}", rows(&e, &format!("select {list} from {to}.copia")).await);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn updates_and_deletes() {
    let Some(e) = tables("mexe").await else { return };
    for (s, ..) in TABLES {
        let t = format!("{s}.mexe");
        change(&e, &format!("insert into {t} (id, n, t) select value, value as n, 'Ana' from generate_series(1, 1200)"))
            .await
            .unwrap();
        change(&e, &format!("update {t} set t = 'ana' where id = 7")).await.unwrap();
        // Case matters here, whatever the collation there.
        assert_eq!(change(&e, &format!("update {t} set padrao = 'x' where t = 'ana'")).await, Ok(1), "{s}");
        assert_eq!(rows(&e, &format!("select id from {t} where padrao = 'x'")).await, ["7"], "{s}");
        assert_eq!(change(&e, &format!("delete from {t} where id > 1190")).await, Ok(10), "{s}");
        assert_eq!(change(&e, &format!("delete from {t} where id > 5000")).await, Ok(0), "{s}");
        assert_eq!(rows(&e, &format!("select count(*) from {t}")).await, ["1190"], "{s}");
        if s == "eventos" {
            // Without a real primary key, only what ClickHouse can do alone.
            let e = error(&e, &format!("update {t} set n = n * 2 where id = 1")).await;
            assert!(e.contains("no primary key"), "{e}");
            continue;
        }
        assert_eq!(change(&e, &format!("update {t} set n = n * 1.5, t = upper(t) where id <= 3")).await, Ok(3), "{s}");
        let after = rows(&e, &format!("select id, cast(n as double), t from {t} where id <= 4 order by id")).await;
        assert_eq!(after, ["1|1.5|ANA", "2|3.0|ANA", "3|4.5|ANA", "4|4.0|Ana"], "{s}");
        // The rows are chosen by another database.
        let sql = format!("delete from {t} where id in (select id from crm.clientes where nome like 'J%')");
        assert_eq!(change(&e, &sql).await, Ok(1), "{s}");
        let sql = format!("update {t} as a set t = c.nome from crm.clientes c where c.id = a.id and c.id = 1");
        assert_eq!(change(&e, &sql).await, Ok(1), "{s}");
        assert_eq!(
            rows(&e, &format!("select id, t from {t} where id < 5 and id <> 2 order by 1")).await,
            ["1|Ana", "4|Ana"],
            "{s}"
        );
        assert_eq!(change(&e, &format!("delete from {t} where length(t) + id > 1000")).await, Ok(193), "{s}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_undoes_everything() {
    let Some(e) = tables("falha").await else { return };
    for (s, ..) in TABLES.iter().filter(|t| t.0 != "eventos") {
        let t = format!("{s}.falha");
        // The repeated key only shows up in the third statement.
        let sql =
            format!("insert into {t} (id) select case when value = 1200 then 1 else value end from generate_series(1, 1200)");
        assert!(change(&e, &sql).await.is_err(), "{s}");
        // And here it is the reading that fails, halfway.
        let sql = format!("insert into {t} (id) select 10 / (1000 - value) from generate_series(1, 1200)");
        assert!(change(&e, &sql).await.is_err(), "{s}");
        assert_eq!(rows(&e, &format!("select count(*) from {t}")).await, ["0"], "{s}");
        let sql = format!("update {t} set n = v.x from (values (1, 1), (1, 2)) v(id, x) where v.id = falha.id");
        change(&e, &format!("insert into {t} (id) values (1)")).await.unwrap();
        let failure = error(&e, &sql).await;
        assert!(failure.contains("more than one new value"), "{s}: {failure}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_source_is_read_only_until_told_otherwise() {
    let Some(e) = configured(str::to_string).await else { return };
    for sql in [
        "delete from crm.clientes",
        "update vendas.pedidos set total = 0",
        "insert into metas.metas (cliente_id) values (1)",
        "insert into vendas.pedidos (id) values (1) on conflict (id) do update set total = 0",
        "delete from vendas.pedidos where id = 1 returning id",
        "EXECUTE ON eventos truncate table acessos",
        "execute on vendas drop table pedidos",
    ] {
        let e = error(&e, sql).await;
        assert!(e.contains("is read-only; to allow changes, set writable = true"), "{sql}: {e}");
    }
    let Some(e) = writable().await else { return };
    let failure = error(&e, "insert or replace into vendas.pedidos (id) values (1)").await;
    assert!(failure.contains("EXECUTE ON"), "{failure}");
    let failure = error(&e, "create table vendas.x (id int)").await;
    assert!(failure.contains("DDL not supported"), "{failure}");
}

/// n = n + 1 depends on what was read. Two at the same time must never lose one.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_updates_are_never_lost() {
    let Some(e) = tables("disputa").await else { return };
    for (s, ..) in TABLES.iter().filter(|t| t.0 != "eventos") {
        let t = format!("{s}.disputa");
        change(&e, &format!("insert into {t} (id, n) values (1, 0)")).await.unwrap();
        let sql = &format!("update {t} set n = n + 1 where id = 1");
        let results = futures::future::join_all((0..12).map(|_| change(&e, sql))).await;
        let done = results.iter().filter(|r| r.is_ok()).count();
        assert!(done > 0, "{s}: {results:?}");
        assert_eq!(rows(&e, &format!("select cast(n as int) from {t}")).await, [done.to_string()], "{s}: {results:?}");
    }
}

/// A java.sql.Timestamp has the hour of a clock and is an instant. Each column takes the right one.
#[tokio::test(flavor = "multi_thread")]
async fn a_timestamp_of_java_keeps_its_instant() {
    let Some(e) = writable().await else { return };
    for (s, zoned) in [("vendas", "timestamptz"), ("crm", "timestamp(6) null")] {
        native(
            &e,
            s,
            &[
                "drop table if exists relogio",
                &format!("create table relogio (id int primary key, ts timestamp(6) null, tz {zoned})"),
            ],
        )
        .await;
    }
    native(&e, "crm", &["alter table relogio modify ts datetime(6)"]).await;
    let e = writable().await.unwrap();
    // 10:00 in São Paulo.
    let moment = || trevo::application::moments::parameter(1_772_283_600_000_000, -10800);
    for t in ["vendas.relogio", "crm.relogio"] {
        let go = |sql: String, n: usize| {
            let e = &e;
            async move {
                e.run(&sql, (0..n).map(|_| moment()).collect(), None).await.map(|_| ()).unwrap_or_else(|x| panic!("{sql}: {x}"))
            }
        };
        go(format!("insert into {t} (id, ts, tz) values (1, $1, $2), (2, null, null)"), 2).await;
        go(format!("insert into {t} (id, ts, tz) select 3, $1, $2 from {t} where id = 1 and tz = $1 and ts = $1"), 2).await;
        go(format!("update {t} set tz = $1, ts = $1 where id = 2"), 1).await;
        let got = rows(&e, &format!("select cast(ts as varchar), cast(tz as varchar) from {t} order by id")).await;
        assert_eq!(got, ["2026-02-28T10:00:00|2026-02-28T13:00:00Z"; 3], "{t}");
        for condition in
            ["tz = $1", "ts = $1", "tz in ($1)", "ts between $1 and $1", "coalesce(tz, $1) = $1", "$1 in (select tz from {t})"]
        {
            let sql = format!("select count(*) from {t} where {}", condition.replace("{t}", t));
            assert_eq!(common::text(&common::run(&e, &sql, vec![moment()]).await.unwrap()), ["3"], "{sql}");
        }
    }
}

/// Rows that already had the new value count too, as in PostgreSQL.
#[tokio::test(flavor = "multi_thread")]
async fn an_update_that_changes_nothing_counts_its_rows() {
    let Some(e) = tables("iguais").await else { return };
    for (source, ..) in TABLES.iter().filter(|t| t.0 != "eventos") {
        let t = format!("{source}.iguais");
        change(&e, &format!("insert into {t} (id, t) values (1, 'a'), (2, 'b'), (3, null)")).await.unwrap();
        assert_eq!(change(&e, &format!("update {t} set t = t where id < 3")).await, Ok(2), "{t}");
        assert_eq!(rows(&e, &format!("select count(t) from {t}")).await, ["2"], "{t}");
    }
}

/// ClickHouse keeps the closest date that it knows, and says nothing.
#[tokio::test(flavor = "multi_thread")]
async fn dates_that_clickhouse_would_change() {
    let Some(e) = writable().await else { return };
    let create = "create table datas (id Int32, d Date, d32 Date32, dt DateTime('UTC'), dt6 Nullable(DateTime64(6, 'UTC'))) engine = MergeTree order by id";
    native(&e, "eventos", &["drop table if exists datas", create]).await;
    let e = writable().await.unwrap();
    let t = "eventos.datas";
    let fine = "insert into eventos.datas values (1, date '1970-01-01', date '1900-01-01', timestamp '2106-02-07 06:28:15', timestamp '1900-01-01 00:00:00'), \
                (2, date '2149-06-06', date '2299-12-31', timestamp '1970-01-01 00:00:00', timestamp '2299-12-31 23:59:59.999999')";
    assert_eq!(change(&e, fine).await, Ok(2));
    let kept = [
        "1|1970-01-01|1900-01-01|2106-02-07T06:28:15|1900-01-01T00:00:00",
        "2|2149-06-06|2299-12-31|1970-01-01T00:00:00|2299-12-31T23:59:59.999999",
    ];
    let all = "select id, d, d32, cast(dt as timestamp), cast(dt6 as timestamp) from eventos.datas order by id";
    assert_eq!(rows(&e, all).await, kept);
    for (column, value) in [
        ("d", "date '1969-12-31'"),
        ("d", "date '2149-06-07'"),
        ("d32", "date '1899-12-31'"),
        ("d32", "date '2300-01-01'"),
        ("dt", "timestamp '1969-12-31 23:59:59'"),
        ("dt", "timestamp '2106-02-07 06:28:16'"),
        ("dt6", "timestamp '1899-12-31 23:59:59'"),
    ] {
        let failed = error(&e, &format!("insert into {t} (id, {column}) values (3, {value})")).await;
        assert!(failed.contains(&format!("column {column}")) && failed.contains("the date"), "{failed}");
    }
    assert_eq!(rows(&e, all).await, kept);
    // The first one is after 1899, and the last one before 2300.
    for condition in [
        "dt6 > timestamp '1899-01-01 00:00:00'",
        "dt6 < timestamp '2400-01-01 00:00:00'",
        "d32 > date '1899-01-01'",
        "d32 < date '2400-01-01'",
    ] {
        assert_eq!(rows(&e, &format!("select count(*) from {t} where {condition}")).await, ["2"], "{condition}");
    }
}

/// Oracle keeps a boolean in a `number(1)`, which is `numeric(1)` in PostgreSQL.
#[tokio::test(flavor = "multi_thread")]
async fn a_boolean_in_a_number() {
    let Some(e) = writable().await else { return };
    native(&e, "vendas", &["drop table if exists marcas", "create table marcas (id int primary key, ok numeric(1), t text)"])
        .await;
    let flag = vec![datafusion::common::ScalarValue::Boolean(Some(true))];
    assert_eq!(
        change(&e, "insert into vendas.marcas (id, ok, t) values (1, true, 'a'), (2, null, 'b'), (3, false, null)").await,
        Ok(3)
    );
    assert!(matches!(
        e.run("insert into vendas.marcas (id, ok) values (4, $1)", flag.clone(), None).await,
        Ok(Outcome::Changed(1))
    ));
    let select =
        "insert into vendas.marcas (t, ok, id) select 'c', id > 1, id + 10 from vendas.marcas where id < 4 order by id limit 2";
    assert_eq!(change(&e, select).await, Ok(2));
    assert_eq!(change(&e, "insert into vendas.marcas select 5, 1 = 1, 'd'").await, Ok(1));
    let shown = "select id, ok, t from vendas.marcas order by id";
    assert_eq!(rows(&e, shown).await, ["1|1|a", "2|∅|b", "3|0|∅", "4|1|∅", "5|1|d", "11|0|c", "12|1|c"]);

    assert_eq!(change(&e, "update vendas.marcas set ok = false, t = 'e' where id = 4").await, Ok(1));
    assert_eq!(
        change(&e, "update vendas.marcas m set ok = m.id > c.id from crm.clientes c where c.id = 3 and m.id in (3, 5)").await,
        Ok(2)
    );
    assert!(matches!(e.run("update vendas.marcas set ok = $1 where id = 11", flag, None).await, Ok(Outcome::Changed(1))));
    // A number still goes as it is, and a text that isn't one is still an error.
    assert_eq!(change(&e, "update vendas.marcas set ok = 7 where id = 12").await, Ok(1));
    assert!(change(&e, "update vendas.marcas set ok = 'x' where id = 12").await.is_err());
    assert_eq!(rows(&e, shown).await, ["1|1|a", "2|∅|b", "3|0|∅", "4|0|e", "5|1|d", "11|1|c", "12|7|c"]);
    native(&e, "vendas", &["drop table marcas"]).await;
}

async fn returned(e: &Engine, sql: &str) -> Result<Vec<String>, String> {
    match e.run(sql, vec![], None).await? {
        Outcome::Rows(rows) => {
            let batches: Result<Vec<_>, _> = futures::StreamExt::collect::<Vec<_>>(rows).await.into_iter().collect();
            Ok(common::text(&batches.map_err(|e| e.to_string())?))
        }
        Outcome::Changed(n) => panic!("{sql} gave no rows, and changed {n}"),
    }
}

/// The same in every database, also in those that write it in another way or can't.
#[tokio::test(flavor = "multi_thread")]
async fn on_conflict_and_returning() {
    let Some(e) = tables("conflito").await else { return };
    for (s, ..) in TABLES {
        let t = format!("{s}.conflito");
        let start = format!("insert into {t} (id, n, t) values (1, 10, 'a'), (2, 20, 'b')");
        if s == "eventos" {
            // Without a key, there is no conflict to find.
            let failure = error(&e, &format!("{start} on conflict do nothing")).await;
            assert!(failure.contains("no primary key"), "{failure}");
            continue;
        }
        let shown = format!("select id, cast(n as double), t, padrao from {t} order by id");
        assert_eq!(returned(&e, &format!("{start} returning id, padrao")).await, Ok(vec!["1|sim".into(), "2|sim".into()]), "{s}");
        // Only what isn't there, and the first of those that repeat.
        let sql = format!("insert into {t} (id, n) values (2, 0), (3, 30), (3, 31) on conflict (id) do nothing");
        assert_eq!(change(&e, &sql).await, Ok(1), "{s}");
        assert_eq!(rows(&e, &shown).await, ["1|10.0|a|sim", "2|20.0|b|sim", "3|30.0|∅|sim"], "{s}");
        // The old value, the new one, and one from another database.
        let sql = format!(
            "insert into {t} as x (id, n, t) values (2, 5, 'novo'), (4, 40, 'd') \
             on conflict (id) do update set n = x.n + excluded.n, t = (select nome from crm.clientes where id = excluded.id) \
             returning x.id, cast(n as double) * 2 as dobro, t"
        );
        let mut got = returned(&e, &sql).await.unwrap_or_else(|e| panic!("{s}: {e}"));
        got.sort();
        assert_eq!(got, ["2|50.0|ana", "4|80.0|d"], "{s}");
        // Those that the condition leaves out don't count.
        let sql = format!(
            "insert into {t} (id, n) select id, 1 from {t} on conflict (id) do update set n = excluded.n where conflito.n > 25"
        );
        assert_eq!(change(&e, &sql).await, Ok(2), "{s}");
        let sql = format!("insert into {t} (id, n) values (1, 7), (5, 50) on duplicate key update n = n + values(n)");
        assert_eq!(change(&e, &sql).await, Ok(2), "{s}");
        assert_eq!(
            rows(&e, &shown).await,
            ["1|17.0|a|sim", "2|25.0|ana|sim", "3|1.0|∅|sim", "4|1.0|d|sim", "5|50.0|∅|sim"],
            "{s}"
        );
        let sql = format!("update {t} set n = n + 1, id = id + 10 where id > 3 returning id, cast(n as double)");
        let mut got = returned(&e, &sql).await.unwrap_or_else(|e| panic!("{s}: {e}"));
        got.sort();
        assert_eq!(got, ["14|2.0", "15|51.0"], "{s}");
        let mut got = returned(&e, &format!("delete from {t} where id > 2 returning id, upper(t)")).await.unwrap();
        got.sort();
        assert_eq!(got, ["14|D", "15|∅", "3|∅"], "{s}");
        assert_eq!(returned(&e, &format!("delete from {t} where id > 2 returning *")).await, Ok(vec![]), "{s}");
        assert_eq!(rows(&e, &format!("select id from {t} order by id")).await, ["1", "2"], "{s}");
        // Compared with each row of another database.
        let sql = format!(
            "update {t} set n = n where id < 3 returning id, id > all (select c.id from crm.clientes c where c.id < conflito.id)"
        );
        let mut got = returned(&e, &sql).await.unwrap_or_else(|e| panic!("{s}: {e}"));
        got.sort();
        assert_eq!(got, ["1|true", "2|true"], "{s}");
        // An error leaves everything as it was.
        for (sql, expected) in [
            ("insert into {t} (id, n) values (1, 1), (1, 2) on conflict (id) do update set n = excluded.n", "same row twice"),
            ("insert into {t} (id, n) values (9, 1) on conflict (n) do nothing", "primary key"),
            ("insert into {t} (id, n) values (9, 1) on conflict (id) do update set n = excluded.t", "excluded.t"),
            ("insert into {t} (id, n) values (9, 1), (1, 5) returning id", ""),
            ("insert into {t} (id, n) values (9, 1) returning 1 / (id - 9)", ""),
            ("update {t} set n = 1 from (values (1)) v(x) where id = v.x returning *", "write the columns"),
        ] {
            let sql = sql.replace("{t}", &t);
            let failure = error(&e, &sql).await;
            assert!(failure.contains(expected), "{s}: {failure}");
            assert_eq!(rows(&e, &format!("select id from {t} order by id")).await, ["1", "2"], "{sql}");
        }
    }
}

/// The key that the database chooses is known only after the INSERT.
#[tokio::test(flavor = "multi_thread")]
async fn returning_a_key_that_the_database_chose() {
    let Some(e) = writable().await else { return };
    for (s, kind) in [
        ("vendas", "int generated by default as identity primary key"),
        ("crm", "int auto_increment primary key"),
        ("crm_maria", "int auto_increment primary key"),
        ("metas", "integer primary key autoincrement"),
    ] {
        native(&e, s, &["drop table if exists gerada", &format!("create table gerada (id {kind}, t varchar(20))")]).await;
        let sql = format!("insert into {s}.gerada (t) values ('a'), ('b') returning id, t");
        assert_eq!(returned(&e, &sql).await, Ok(vec!["1|a".into(), "2|b".into()]), "{s}");
        let sql = format!("insert into {s}.gerada (id, t) values (7, 'c'), (null, 'd') returning t, id > 7");
        if s != "vendas" {
            assert_eq!(returned(&e, &sql).await.map(|r| r.len()), Ok(2), "{s}");
        }
        native(&e, s, &["drop table gerada"]).await;
    }
}
