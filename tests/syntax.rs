//! SQL that people bring from other databases, against those of dev/docker-compose.yml.

mod common;

use common::{configured, error, rows};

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
