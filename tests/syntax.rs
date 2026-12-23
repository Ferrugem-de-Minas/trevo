//! SQL that people bring from other databases, against those of dev/docker-compose.yml.

mod common;

use datafusion::common::ScalarValue;

use common::{configured, error, rows, run};

#[tokio::test(flavor = "multi_thread")]
async fn functions_written_as_elsewhere() {
    let Some(e) = configured(str::to_string).await else { return };
    for (sql, expected) in [
        ("select position('J', 'UnityJDBC'), position('J' in 'UnityJDBC'), position('x', 'abc')", "6|6|0"),
        ("select locate('b', 'abcb'), locate('b', 'abcb', 3), locate('z', 'abcb', 3), charindex('b', 'abcb', 3)", "2|4|0|4"),
        ("select trim('aaaUnitybbb', 'BOTH', 'ab'), trim('aaaUnitybbb', 'leading', 'ab'), trim('aaaUnitybbb', 'TRAILING', 'ab')", "Unity|Unitybbb|aaaUnity"),
        ("select '[' || trim(' x ', 'LEADING') || ']', '[' || trim(' x ', 'TRAILING') || ']', trim('xax', 'x')", "[x ]|[ x]|a"),
        ("select 'Unity' + 'JDBC', 'a' + null, 'a' + 'b' + 'c', 1 + 2", "UnityJDBC|∅|abc|3"),
        ("select cast(45, 'VARCHAR') + 'x', cast('7', 'INT') + 1, cast(cast('2024-02-01', 'DATE'), 'VARCHAR')", "45x|8|2024-02-01"),
        ("select dateadd('2011-07-06', interval 3 days), datesub('2011-07-06 10:00:00', interval '1 hour')", "2011-07-09T00:00:00|2011-07-06T09:00:00"),
        ("select datediff('2024-03-01', '2024-02-28'), dayofweek(date '2024-02-25'), mod(7, 4), sign(-3), truncate(2.79, 1)", "2|1|3|-1.0|2.7"),
        ("select 1 = 1 xor 2 = 2, 1 = 1 xor 2 = 3, 1 = 2 xor 1 = 2 or 1 = 1, null xor true", "false|true|true|∅"),
    ] {
        assert_eq!(rows(&e, sql).await, [expected], "{sql}");
    }
    assert_eq!(rows(&e, "select count(*) from vendas.pedidos where id < 10 xor cliente_id = 3 and id < 3").await, ["8"]);
    assert_eq!(rows(&e, "select nome + '!' from crm.clientes where id = 1").await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn tables_without_their_source() {
    let Some(e) = configured(str::to_string).await else { return };
    assert_eq!(rows(&e, "select pedidos.id from pedidos where pedidos.id = 7").await, ["7"]);
    let both = "select p.id, m.cliente_id from pedidos p join metas m on m.cliente_id = p.cliente_id where p.id = 1";
    let full = both.replace("from pedidos", "from vendas.pedidos").replace("join metas ", "join metas.metas ");
    assert_eq!(rows(&e, both).await, rows(&e, &full).await);
    // Two databases have this one.
    let several = error(&e, "select * from clientes").await;
    assert!(several.contains("crm.crm.clientes, crm_maria.crm.clientes"), "{several}");
    assert_eq!(rows(&e, "select count(*) from \"Nota Fiscal\"").await, ["1"]);
    assert_eq!(rows(&e, "select count(*) from \"Arquivo\".\"Nota Fiscal\"").await, ["1"]);
    assert_eq!(rows(&e, "with pedidos as (select 1 as x) select * from pedidos").await, ["1"]);
    assert!(error(&e, "select * from no_such_table").await.contains("no_such_table"));
    // A source chosen by the connection comes first.
    e.set_default(Some("crm".into()), Some("crm".into()));
    assert_eq!(rows(&e, "select count(*) from clientes where id = 1").await, ["1"]);
    assert_eq!(rows(&e, "select id from pedidos where id = 7").await, ["7"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn np_in_a_from() {
    let Some(e) = configured(str::to_string).await else { return };
    let sql = "select n1.id, n2.nome is not null from np('vendas', '(select id, cliente_id from pedidos where id < 3)', 'id,cliente_id') n1,
               NP('crm', '(select id, nome from clientes)', 'id,nome') as n2 where n1.cliente_id = n2.id order by 1";
    assert_eq!(rows(&e, sql).await, ["1|true", "2|true"]);
    assert_eq!(rows(&e, "select * from np('vendas', 'select 1 as a, 2 as b', 'b')").await, ["2"]);
    assert_eq!(rows(&e, "select * from np('vendas', '(select 1 as a) union all (select 2)') order by 1").await, ["1", "2"]);
    assert!(error(&e, "select * from np(1)").await.contains("constant texts"));
}

/// Functions that only the database has go to it, with its names and its texts.
#[tokio::test(flavor = "multi_thread")]
async fn functions_of_the_databases() {
    let config = "[functions]
code = { at = { postgres = \"to_hex($1) || $2\", crm = \"concat(hex($1), $2)\" } }
size = { sql = \"length($1) * 10\", at = { mysql = \"char_length($1) + 1000\" } }

[sources]";
    let Some(e) = configured(|toml| toml.replacen("[sources]", config, 1)).await else { return };
    for (sql, expected) in [
        ("select to_char(criado, 'YYYY-MM') from vendas.pedidos where id = 1", "2026-01"),
        ("select quote_literal(id) from vendas.pedidos where id = 1", "'1'"),
        ("select to_date('28/02/2024', 'DD/MM/YYYY')", "2024-02-28"),
        ("select upper(quote_ident(p.id::text)) as m, c.id from vendas.pedidos p join crm.clientes c on c.id = p.cliente_id where p.id = 1", "\"1\"|2"),
        ("select soundex('d''água') is not null, soundex(nome) is not null from crm.clientes where id = 1", "true|true"),
        ("select count(*) from crm.clientes where soundex(nome) = soundex('x') and soundex(nome) <> soundex(nome)", "0"),
        ("select code(id, '''x') from vendas.pedidos where id = 255", "ff'x"),
        ("select code(id, 'x') from crm.clientes where id = 49999", "C34Fx"),
        ("select size(txt) from vendas.tipos where id = 2", "0"),
        ("select size('abc')", "30"),
        ("select size(chave) from crm.clientes where id = 1", "1036"),
    ] {
        assert_eq!(rows(&e, sql).await, [expected], "{sql}");
    }
    let name = common::run(&e, "select soundex(nome) from crm.clientes where id = 1", vec![]).await.unwrap();
    assert_eq!(name[0].schema().field(0).name(), "soundex(nome)");
    let lost = error(&e, "select code(id, 'x') from metas.metas").await;
    assert!(lost.contains("code() runs only in"), "{lost}");
    let unknown = error(&e, "select no_such_function(id) from vendas.pedidos").await;
    assert!(unknown.contains("no_such_function"), "{unknown}");
}

/// What a random comparison with PostgreSQL found that Trevo refused.
#[tokio::test(flavor = "multi_thread")]
async fn the_same_column_twice() {
    let Some(e) = configured(str::to_string).await else { return };
    let twice = "select p.id, p.id from vendas.pedidos p join crm.clientes c on c.id = p.id where p.id < 3 order by p.id";
    for (sql, expected) in [
        ("select count(*), count(*) from vendas.pedidos where id < 4", vec!["3|3"]),
        (twice, vec!["1|1", "2|2"]),
        ("select id, id from vendas.pedidos where id < 3 union all select 7, 8 order by 1", vec!["1|1", "2|2", "7|8"]),
        ("select 1 as x, 2 as x", vec!["1|2"]),
        (
            "select t.* from (select a.id, b.id from vendas.pedidos a join crm.clientes b on a.id = b.id where a.id = 2) t",
            vec!["2|2"],
        ),
        (
            "select count(*) from (select a.id, b.id from vendas.pedidos a join crm.clientes b on a.id = b.id where a.id < 5) t",
            vec!["3"],
        ),
    ] {
        assert_eq!(rows(&e, sql).await, expected, "{sql}");
    }
    // Nobody sees how they were told apart.
    for (sql, names) in [
        ("select count(*), count(*) from vendas.pedidos where id < 4", ["count(*)", "count(*)"]),
        (twice, ["id", "id"]),
        ("select max(id) as x, 1 as X from vendas.pedidos where id < 4", ["x", "x"]),
    ] {
        let batches = run(&e, sql, vec![]).await.unwrap();
        let schema = batches[0].schema();
        assert_eq!(schema.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), names, "{sql}");
    }
    // Choosing one in silence would be worse than an error.
    let which = "select t.id from (select a.id, b.id from vendas.pedidos a join crm.clientes b on a.cliente_id = b.id) t";
    let answer = error(&e, which).await;
    assert!(answer.contains("id") && !answer.contains("trevo"), "{answer}");
}

#[tokio::test(flavor = "multi_thread")]
async fn subqueries_in_joins_and_aggregations() {
    let Some(e) = configured(str::to_string).await else { return };
    let has = "exists (select 1 from metas.metas m where m.cliente_id =";
    let from = "from vendas.pedidos p";
    let few = "where p.id < 40";
    // Each one, and the same question asked in another way.
    for (sql, same) in [
        (
            format!("select p.id, c.id {from} join crm.clientes c on c.id = p.id and {has} c.id) {few}"),
            format!("select p.id, c.id {from} join crm.clientes c on c.id = p.id {few} and {has} c.id)"),
        ),
        (
            format!("select p.id, c.id {from} left join crm.clientes c on c.id = p.id and {has} p.id) {few}"),
            format!("select p.id, case when c.id in (select cliente_id from metas.metas) then c.id end {from} left join crm.clientes c on c.id = p.id {few}"),
        ),
        (
            format!("select p.id, c.id {from} left join crm.clientes c on c.id = p.id and not {has} c.id) {few}"),
            format!("select p.id, case when c.id not in (select cliente_id from metas.metas where cliente_id is not null) then c.id end {from} left join crm.clientes c on c.id = p.id {few}"),
        ),
        (
            format!("select count(case when {has} p.id) then 1 end) {from} {few}"),
            format!("select count(*) {from} {few} and {has} p.id)"),
        ),
        // The column of the subquery is also in its condition.
        (
            format!("select p.id {from} {few} and (p.id = 1 or p.cliente_id in (select m.cliente_id from metas.metas m where m.cliente_id < p.id + 5))"),
            format!("select p.id {from} {few} and (p.id = 1 or {has} p.cliente_id and m.cliente_id < p.id + 5))"),
        ),
    ] {
        let sorted = |mut r: Vec<String>| {
            r.sort();
            r
        };
        let got = sorted(rows(&e, &sql).await);
        assert!(!got.is_empty());
        assert_eq!(got, sorted(rows(&e, &same).await), "{sql}");
    }
    let both = format!("select p.id {from} left join crm.clientes c on c.id = p.id and p.id in (select m.cliente_id from metas.metas m where m.cliente_id = c.id)");
    assert!(error(&e, &both).await.contains("both sides"));
}

#[tokio::test(flavor = "multi_thread")]
async fn dates_as_texts_in_coalesce() {
    let Some(e) = configured(str::to_string).await else { return };
    for (sql, expected) in [
        ("select coalesce(cast(null as date), '2024-01-02'), coalesce(date '2024-02-29', '2024-01-02')", "2024-01-02|2024-02-29"),
        ("select coalesce(cast(null as timestamp), null, '2024-01-02 03:04:05')", "2024-01-02T03:04:05"),
        ("select ifnull(cast(null as date), '2024-01-02')", "2024-01-02"),
        ("select coalesce(null, 'a'), coalesce(null, 2)", "a|2"),
    ] {
        assert_eq!(rows(&e, sql).await, [expected], "{sql}");
    }
    assert!(error(&e, "select coalesce(max(d), 'soon') from vendas.tipos where id < 0").await.contains("soon"));
}

/// The last digit is rounded, not cut.
#[tokio::test(flavor = "multi_thread")]
async fn decimals_are_rounded() {
    let Some(e) = configured(str::to_string).await else { return };
    let n = "cast(2.675 as decimal(12, 3))";
    let list = format!("(select {n} as n union all select 0 union all select 0) t");
    for (sql, expected) in [
        (format!("select avg(n), avg(-n), sum(n) from {list}"), "0.8916667|-0.8916667|2.675"),
        (format!("select {n} / 3, -{n} / 3, {n} / 2"), "0.8916667|-0.8916667|1.3375000"),
        (
            "select avg(n), sum(n / 3) from (select cast(2.675 as decimal(38, 3)) as n union all select 1) t".into(),
            "1.8375000|1.2250000",
        ),
        ("select cast(2 as decimal(38, 10)) / cast(3 as decimal(38, 10))".into(), "0.66666666666667"),
        (format!("select n / 3 as x, avg(n) from {list} group by n / 3 order by 1 desc limit 1"), "0.8916667|2.6750000"),
    ] {
        assert_eq!(rows(&e, &sql).await, [expected], "{sql}");
    }
}

/// SQLite keeps an amount as floating point, and the others as a decimal.
#[tokio::test(flavor = "multi_thread")]
async fn a_float_equals_the_same_decimal() {
    let Some(e) = configured(str::to_string).await else { return };
    let float = "(select 1 as id, cast('999999999.999' as double) as n) f";
    let decimal = "(select 2 as id, cast('999999999.999' as decimal(12, 3)) as n) d";
    for (sql, expected) in [
        (format!("select f.id, d.id from {float} join {decimal} on f.n = d.n"), vec!["1|2"]),
        (
            format!("select f.id, d.id from {float}, {decimal} where f.n >= d.n and f.n between d.n and d.n and f.n in (d.n)"),
            vec!["1|2"],
        ),
        (format!("select id from {float} where n in (select n from {decimal})"), vec!["1"]),
        (format!("select id from {float} where exists (select 1 from {decimal} where d.n = f.n)"), vec!["1"]),
        (format!("select n from {float} union select n from {decimal}"), vec!["999999999.999"]),
        (format!("select n from {float} intersect select n from {decimal}"), vec!["999999999.999"]),
        (format!("select n from {decimal} except select n from {float}"), vec![]),
        (
            format!("select coalesce(f.n, d.n), case when f.id = 1 then f.n else d.n end from {float}, {decimal}"),
            vec!["999999999.999|999999999.999"],
        ),
        // What somebody writes is still exact, however large.
        (
            format!("select id, coalesce(n, 0.5) from {decimal} where n = 999999999.999 and n < 99999999999999999999"),
            vec!["2|999999999.999"],
        ),
    ] {
        let got = rows(&e, &sql).await;
        let got: Vec<&str> = got.iter().map(|r| r.trim_end_matches('0')).collect();
        assert_eq!(got, expected, "{sql}");
    }
}

/// The keys of a join may not fit in the column of the other side.
#[tokio::test(flavor = "multi_thread")]
async fn keys_too_large_for_clickhouse() {
    let Some(e) = configured(str::to_string).await else { return };
    let keys = "(select cast('9223372036854775807' as decimal(20, 0)) as n union all select 1 union all select 2) k";
    let count = rows(&e, "select count(*) from eventos.tipos where id in (1, 2)").await;
    assert_ne!(count, ["0"]);
    assert_eq!(rows(&e, &format!("select count(*) from {keys} join eventos.tipos t on t.id = k.n")).await, count);
}

/// The database can't fail in a row that the query doesn't use.
#[tokio::test(flavor = "multi_thread")]
async fn the_smallest_integer_has_no_positive() {
    let Some(e) = configured(str::to_string).await else { return };
    let table = "remote('vendas', 'select -9223372036854775808 as n union all select -3')";
    let sql = format!("select t.n from {table} t join (select -3 as k) k on t.n = k.k where abs(k.k) < 7");
    assert_eq!(rows(&e, &sql).await, ["-3"]);
}

/// Each of these was once refused, or gave something else: random queries found them.
#[tokio::test(flavor = "multi_thread")]
async fn what_random_queries_found() {
    let (Some(e), Some(apart)) =
        (configured(str::to_string).await, configured(|toml| format!("run_at_source = false\n{toml}")).await)
    else {
        return;
    };
    let moment = "timestamp '2026-02-28 13:14:15.123456'";
    for (sql, expected) in [
        // Moments keep their zone and their microseconds, and times are compared as such.
        ("select cast(cast(tz as timestamptz) as varchar) from vendas.tipos where id = 1", vec!["2026-02-28T13:14:15.123456Z"]),
        ("select id from vendas.tipos where t = time '13:14:15.123456'", vec!["1"]),
        ("select id from vendas.tipos where ts <= timestamp '9999-12-31 00:00:00' order by id", vec!["1", "2"]),
        // The same column, once as it is and once with another type.
        ("select t.d, cast(t.d as date) from vendas.tipos t where id = 1", vec!["2026-02-28|2026-02-28"]),
        (
            "select cast(max(d) as varchar), cast(max(cast(d as timestamp)) as varchar) from vendas.tipos",
            vec!["2026-02-28|2026-02-28T00:00:00"],
        ),
        // Whether the CASE can be null is known in one place and not in the other.
        (
            "select count(*) from (select distinct a.id, case when a.n >= b.id then a.n else 0.001 end as c \
             from vendas.tipos a join eventos.tipos b on a.id = b.id) w",
            vec!["2"],
        ),
        // A date with some hours, and with whole days.
        ("select d + interval '12 hours', d + interval '1 month' from vendas.tipos where id = 1", vec!["2026-02-28T12:00:00|2026-03-28"]),
        ("select count(*) from vendas.tipos where d + interval '12 hours' > timestamp '2026-02-28 11:00:00'", vec!["1"]),
        ("select variance(id), var_samp(id) from vendas.tipos", vec!["1.0|1.0"]),
        (
            "select string_agg(vc, ',' order by vc), string_agg(vc, ',' order by id), string_agg(vc, ',' order by vc desc) from vendas.tipos",
            vec!["ABC,abc|abc,ABC|abc,ABC"],
        ),
        // A subquery inside a window.
        (
            "select a.id, max(case when exists (select 1 from eventos.tipos b where b.id = a.id) then a.id else 0 end) over (), \
             row_number() over (order by a.id in (select 3), a.id) from vendas.tipos a order by 1",
            vec!["1|2|1", "2|2|2", "3|2|3"],
        ),
        // Rounded, not cut.
        ("select avg(cast(t.n as decimal(9, 3))) over () from (values (1), (1), (0.675)) t(n) limit 1", vec!["0.8916667"]),
        // Two subqueries that only differ in what the source does.
        ("select id from vendas.tipos where d <> any (select s.d from vendas.tipos s) order by id", vec!["1", "2"]),
        (
            "select id, case when d <> (select min(d) from vendas.tipos) then (select min(d) from vendas.tipos) \
             when d <> (select max(d) from vendas.tipos) then (select max(d) from vendas.tipos) end from vendas.tipos order by id",
            vec!["1|1900-01-01", "2|2026-02-28", "3|∅"],
        ),
        // The column that both sides share comes from the one that has the row.
        ("select id, a.t from (values (1, 'x'), (2, 'y')) a(id, t) right join vendas.tipos using (id) order by id", vec!["1|x", "2|y", "3|∅"]),
        ("select * from (values (9, 'x'), (2, 'y')) a(id, t) natural full join (select id, i2 from vendas.tipos) b order by id", vec!["1|∅|7", "2|y|-7", "3|∅|∅", "9|x|∅"]),
        (
            "select id, count(*) from vendas.tipos a join crm.tipos b using (id) left join eventos.tipos c using (id) \
             where id < 3 group by id order by id",
            vec!["1|1", "2|1"],
        ),
        // A time has microseconds, whoever wrote it.
        ("select id from vendas.tipos where t = cast('13:14:15.123456' as time)", vec!["1"]),
        ("select id from vendas.tipos where t in (select cast(ts as time) from vendas.tipos)", vec!["1"]),
        // What ANY takes is also in the condition.
        ("select id from vendas.tipos x where id >= any (select s.id from crm.tipos s where s.id > x.id - 1) order by id", vec!["1", "2", "3"]),
        // ClickHouse can't turn the larger number into the type of the decimal.
        ("select count(*) from eventos.tipos where n < u8 or n >= u8", vec!["2"]),
    ] {
        for e in [&e, &apart] {
            assert_eq!(rows(e, sql).await, expected, "{sql}");
        }
    }
    let number = |n: i64| ScalarValue::Int64(Some(n));
    let time = ScalarValue::Time64Microsecond(Some(47_655_123_456));
    let micros = ScalarValue::TimestampMicrosecond(Some(1_772_284_455_123_456), None);
    for (sql, params, expected) in [
        ("select sum($1), coalesce(null, $1) from vendas.tipos where id < $2", vec![number(5), number(3)], "10|5"),
        ("select id from vendas.tipos where t = $1", vec![time], "1"),
        (&*format!("select id from vendas.tipos where ts = $1 and $1 = {moment}"), vec![micros], "1"),
        ("select count(*) from vendas.tipos where $1 is null", vec![ScalarValue::Null], "3"),
    ] {
        for e in [&e, &apart] {
            let got = common::run(e, sql, params.clone()).await.unwrap_or_else(|x| panic!("{sql}: {x}"));
            assert_eq!(common::text(&got), [expected], "{sql}");
        }
    }
}

/// `x op any (select …)` and `all`, with NULLs and with no rows at all.
#[tokio::test(flavor = "multi_thread")]
async fn compared_with_any_and_all() {
    let Some(e) = configured(str::to_string).await else { return };
    let x = "(values (1), (2), (3), (cast(null as int))) t(x)";
    let some = "(select y from (values (1), (3)) s(y))";
    let holes = "(select y from (values (1), (3), (cast(null as int))) s(y))";
    let none = "(select y from (values (1)) s(y) where y > 5)";
    for (condition, expected) in [
        (format!("x <> any {some}"), "true true true null"),
        (format!("x < any {some}"), "true true false null"),
        (format!("x >= any {some}"), "true true true null"),
        (format!("x = any {some}"), "true false true null"),
        (format!("x <> all {some}"), "false true false null"),
        (format!("x <= all {some}"), "true false false null"),
        (format!("x > all {some}"), "false false false null"),
        (format!("x = all {some}"), "false false false null"),
        (format!("x <> any {holes}"), "true true true null"),
        (format!("x < any {holes}"), "true true null null"),
        (format!("x <= all {holes}"), "null false false null"),
        (format!("x < any {none}"), "false false false false"),
        (format!("x < all {none}"), "true true true true"),
        (
            "x <> (select min(y) from (values (1), (3)) s(y)) or x <> (select max(y) from (values (1), (3)) s(y))".into(),
            "true true true null",
        ),
    ] {
        let shown = format!("select coalesce(cast({condition} as varchar), 'null') from {x} order by x nulls last");
        let got = rows(&e, &shown).await;
        assert_eq!(got.join(" "), expected, "{condition}");
        let kept = rows(&e, &format!("select x from {x} where {condition}")).await;
        assert_eq!(kept.len(), expected.matches("true").count(), "where {condition}");
    }
}

/// `(select …)` as a value of each row, which the planner only takes when it is
/// aggregated and its conditions are all `=`.
#[tokio::test(flavor = "multi_thread")]
async fn a_subquery_as_a_value() {
    let (Some(e), Some(apart)) =
        (configured(str::to_string).await, configured(|toml| format!("run_at_source = false\n{toml}")).await)
    else {
        return;
    };
    for (value, expected) in [
        ("select c.vc from vendas.tipos c where c.id = p.id", "abc ABC ∅ ∅"),
        ("select c.nome from crm.clientes c where c.id = p.id and p.id < 3", "Ana ana ∅ ∅"),
        ("select distinct c.id from vendas.tipos c where c.id = p.id", "1 2 3 ∅"),
        ("select c.id from vendas.tipos c where c.id = p.id limit 1", "1 2 3 ∅"),
        ("select c.id from vendas.tipos c where c.id <= p.id order by c.id desc limit 1", "1 2 3 3"),
        ("select c.id from vendas.tipos c where c.i2 = p.id or c.id = 1 order by c.id desc limit 1", "1 1 1 1"),
        // None counts as 0, and adds up to NULL.
        ("select count(*) from vendas.tipos c where c.id < p.id", "0 1 2 3"),
        ("select sum(c.id) from vendas.tipos c where c.id < p.id", "∅ 1 3 6"),
        ("select sum(c.id) filter (where c.id <> 2) from vendas.tipos c where c.id <= p.id", "1 1 4 4"),
        ("select coalesce(sum(c.id), 0) + p.id from vendas.tipos c where c.id < p.id having count(*) <> 1", "1 ∅ 6 10"),
        ("select max(p2.id) from crm.tipos p2 where p2.id < p.id", "∅ 1 2 3"),
    ] {
        let sql = format!("select p.id, ({value}) as v from crm.tipos p order by p.id");
        let wanted: Vec<String> = expected.split(' ').enumerate().map(|(i, v)| format!("{}|{v}", i + 1)).collect();
        for e in [&e, &apart] {
            assert_eq!(rows(e, &sql).await, wanted, "{sql}");
            let found = expected.split(' ').enumerate().filter(|(_, v)| *v != "∅").map(|(i, _)| (i + 1).to_string());
            let kept = format!("select p.id from crm.tipos p where ({value}) is not null order by p.id");
            assert_eq!(rows(e, &kept).await, found.collect::<Vec<_>>(), "{kept}");
        }
    }
    // The name of the column is the one of the subquery, as in PostgreSQL.
    let same = "select id, (select id from vendas.tipos c where c.id = p.id) from crm.tipos p order by id";
    assert_eq!(rows(&e, same).await, ["1|1", "2|2", "3|3", "4|∅"]);
    // `p.i1` is only used by the other subquery.
    let both = "select id, (select count(*) from vendas.tipos c where c.id < p.id), exists (select 1 from vendas.tipos c where c.i2 = p.i1) \
                from crm.tipos p where id < 3 order by id";
    assert_eq!(rows(&e, both).await.len(), 2);
    // Its type changes, to be compared with the other one.
    let text = vec![ScalarValue::Utf8(Some("z".into()))];
    for one in ["c.id <= p.id order by c.id desc limit 1", "c.id = p.id"] {
        let sql =
            format!("select id from crm.tipos p where id < 3 and (select c.vc from vendas.tipos c where {one}) < $1 order by id");
        let got = run(&e, &sql, text.clone()).await.unwrap_or_else(|x| panic!("{sql}: {x}"));
        assert_eq!(common::text(&got), ["1", "2"], "{sql}");
    }
    // Two rows are only an error for who needs them.
    let two = |k: i32| {
        format!("select id, (select c.v from (values ({k}, 1), ({k}, 2)) c(k, v) where c.k = p.id) as v from crm.tipos p where id = 1")
    };
    assert!(error(&e, &two(1)).await.contains("more than one row"));
    assert_eq!(rows(&e, &two(9)).await, ["1|∅"]);
}

/// As in PostgreSQL, over texts, because every database gives them as text.
#[tokio::test(flavor = "multi_thread")]
async fn json_and_lists() {
    let Some(e) = configured(str::to_string).await else { return };
    let js = r#"'{"bb": [1, 2.50, null], "a": {"x": "é"}, "t": null}'"#;
    for (sql, expected) in [
        (
            "select J -> 'bb', J ->> 'a', J -> 'a' ->> 'x', J -> 'no', J ->> 't', J -> 't'",
            r#"[1, 2.50, null]|{"x": "é"}|é|∅|∅|null"#,
        ),
        (
            "select J -> 'bb' -> 1, J -> 'bb' ->> -3, J -> 0, J #> '{bb,-1}', J #>> '{a,x}', J #> '{}' is null",
            "2.50|1|∅|null|é|false",
        ),
        (
            "select J ? 'a', J ? 'x', J ?| array['x', 't'], J ?& '{a,x}', '[\"q\"]' ? 'q', J ? 'a' and false",
            "true|false|true|false|true|false",
        ),
        (r#"select J @> '{"bb": [2.5]}', '{"a": {}}' <@ J, J @> '[]', '[1, 2]' @> '1', null @> J"#, "true|true|false|true|∅"),
        ("select 1 = any('{1,2}'), 3 = any('[1, 2]'), 3 = any('{1,null}'), 1.0 = any('{1,x}' ) is null", "true|false|∅|∅"),
        (
            "select 5 > all('{1,2}'), 5 <> all('{5}'), null = any('{}'), 'a b' = any('{\"a b\",c}'), true = any('{f,t}')",
            "true|false|false|true|true",
        ),
        ("select date '2024-01-02' = any('{2024-01-01,2024-01-02}'), 1.5 = any('{1.50}'), 1 < any('{1.5}')", "true|true|true"),
        (
            "select ('{7,8,9}')[2], ('{7}')[3], cardinality('{7,8}'), array_length('{7,8,null}', 1), cardinality('{}'), array_length('{}', 1)",
            "8|∅|2|3|0|∅",
        ),
        (
            "select '{1,2}' @> '{2}', array[1, 2] @> '{2,3}', '{1,2}' && array[2.0], '{1,null}' @> '{null}', '{1}' <@ '[1, 5]'",
            "true|false|true|false|true",
        ),
        ("select x from unnest('{b,a}') t(x) order by 1 limit 1", "a"),
    ] {
        let sql = sql.replace('J', js);
        match sql.contains("{1,x}") {
            true => assert!(error(&e, &sql).await.contains('x'), "{sql}"),
            false => assert_eq!(rows(&e, &sql).await, [expected], "{sql}"),
        }
    }
    for sql in ["select 'a' -> 'b'", "select 1 = any('1')", "select '{1' && '{1}'"] {
        let failure = error(&e, sql).await;
        assert!(failure.contains("this text isn't"), "{sql}: {failure}");
    }
    // What one column has to be says nothing about the text that it is compared with.
    let sql = "select count(*) from (values ('{\"a\": 1}'), ('{}')) a(doc) join (values ('note'), ('{\"a\": 1}')) b(t) on a.doc = b.t where a.doc ? 'a'";
    assert_eq!(rows(&e, sql).await, ["1"]);
    for value in ["(select max(b.n) from b where b.doc = a.doc)", "(select b.n from b where a.doc = b.doc)"] {
        let sql = format!(
            "with a as (select * from (values ('{{\"a\": 1}}'), ('{{}}')) v(doc)), b as (select * from (values ('note', 5), ('{{\"a\": 1}}', 7)) v(doc, n)) \
             select {value} from a where a.doc ? 'a'"
        );
        assert_eq!(rows(&e, &sql).await, ["7"], "{sql}");
    }
    // Without rows, and with an empty list that could be an empty object.
    assert!(rows(&e, "select 1 where 1 = any(case when random() > 2 then '{1}' end)").await.is_empty());
    let sql = "select count(*) from remote('vendas', 'select array[]::int[] as a, ''[1, 2]'' as t') where a <@ t and not t <@ a";
    assert_eq!(rows(&e, sql).await, ["1"]);
    // The names of the columns are those of the query, and a parameter may be the list.
    let sql = "select id, id = any($1) as there from vendas.pedidos where id = any($1) and '{\"a\": 1}' ? 'a' order by id";
    let got = run(&e, sql, vec![ScalarValue::from("{2,3}")]).await.unwrap();
    assert_eq!(common::text(&got), ["2|true", "3|true"]);
}

/// Past the largest number there is nothing, and not everything.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_next_to_the_largest_number() {
    let Some(e) = configured(str::to_string).await else { return };
    let sql = "select n, count(*) over (order by n range between current row and 3 following), \
               count(*) over (order by n desc range between 1 preceding and current row) \
               from (values (1), (3), (9223372036854775807), (-9223372036854775808), (null)) t(n) order by n";
    let expected = ["-9223372036854775808|1|1", "1|2|1", "3|1|1", "9223372036854775807|1|1", "∅|1|1"];
    assert_eq!(rows(&e, sql).await, expected);
}

/// An error, as in the databases, and never a number that starts again from the smallest.
#[tokio::test(flavor = "multi_thread")]
async fn what_does_not_fit_is_an_error() {
    let Some(e) = configured(str::to_string).await else { return };
    let from = "from (values (9223372036854775807, 2), (1, 1)) t(v, n)";
    for wrong in [
        format!("select v + n {from}"),
        format!("select n - 4 - v {from}"),
        format!("select v * n {from}"),
        format!("select sum(v) {from}"),
        format!("select sum(v) over () {from}"),
        format!("select n {from} where v + n > 0"),
        format!("select max(v + n) {from}"),
        "select 9223372036854775807 + 1".into(),
        "select cast(2147483647 as int) + cast(n as int) from (values (1)) t(n)".into(),
    ] {
        let failure = error(&e, &wrong).await;
        assert!(
            ["doesn't fit", "Overflow", "overflow", "Can't cast", "out of range"].iter().any(|t| failure.contains(t)),
            "{wrong}: {failure}"
        );
    }
    let fine =
        format!("select sum(v) - 1, sum(n), sum(cast(v as decimal(38,0)) + n), min(v - 1) {from} where n > 0 and v - n < v");
    let fine = fine.replace("sum(v) - 1", "sum(v - 2)");
    assert_eq!(rows(&e, &fine).await, ["9223372036854775804|3|9223372036854775811|0"]);
}

/// The sign of a zero doesn't decide an order: the next key does.
#[tokio::test(flavor = "multi_thread")]
async fn zeros_are_the_same_in_an_order() {
    let Some(e) = configured(str::to_string).await else { return };
    let from = "from (values (-0.0::double precision, 3), (0.0::double precision, 1), (-0.0::double precision, 0)) t(f, i)";
    for (sql, expected) in [
        (format!("select i {from} order by f, i"), vec!["0", "1", "3"]),
        (format!("select i {from} order by f desc, i limit 2"), vec!["0", "1"]),
        (format!("select rank() over (order by f) {from}"), vec!["1", "1", "1"]),
        (format!("select array_agg(i order by f, i) {from}"), vec!["[0, 1, 3]"]),
    ] {
        assert_eq!(rows(&e, &sql).await, expected, "{sql}");
    }
}

/// A filter that computes something isn't tried over the rows that the join leaves out.
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_computes_only_its_own_rows() {
    let Some(e) = configured(str::to_string).await else { return };
    let from = "from (values (1), (2)) a(id) join (values (2), (9223372036854775807)) b(big) on a.id = b.big";
    assert_eq!(rows(&e, &format!("select a.id {from} where a.id * 2 is not null")).await, ["2"]);
    assert_eq!(rows(&e, &format!("select a.id {from} and a.id * 2 > 1")).await, ["2"]);
    // One that can't fail still goes to both databases.
    let sql = "select p.id from vendas.pedidos p join crm.clientes c on c.id = p.cliente_id where c.id > 2";
    let plan = common::sent(&e, sql).await;
    assert!(plan.matches("> 2").count() >= 2, "{plan}");
}
