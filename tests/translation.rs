//! Conditions, functions and arithmetic that the databases do. Each query is
//! compared with the one where Trevo does everything over the same rows.

mod common;

use common::{configured, rows, sent, texts_agree};

#[tokio::test(flavor = "multi_thread")]
async fn texts() {
    let Some(e) = configured(str::to_string).await else { return };
    for (table, column, id) in [
        ("vendas.tipos", "txt", "id"),
        ("vendas.tipos", "vc", "id"),
        ("vendas.tipos", "ch", "id"),
        ("crm.clientes", "nome", "id"),
        ("crm_maria.clientes", "nome", "id"),
        ("crm.tipos", "txt", "id"),
        ("crm.tipos", "e", "id"),
        ("eventos.tipos", "txt", "id"),
        ("eventos.tipos", "lc", "id"),
        ("metas.resumo", "cast(n as varchar)", "n"),
    ] {
        texts_agree(&e, table, column, id).await;
    }
    for table in ["vendas.tipos", "crm.tipos", "eventos.tipos"] {
        let plan = sent(&e, &format!("select id from {table} where upper(trim(txt)) = 'X'")).await;
        assert!(plan.contains("upper(trim("), "{plan}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn numbers_and_dates() {
    let Some(e) = configured(str::to_string).await else { return };
    let Some(alone) = configured(|toml| format!("run_at_source = false\n{toml}")).await else { return };
    for sql in [
        "select count(*), sum(id) from vendas.pedidos where total * 2 > 100 and id % 7 = 3 and id + 1 < 250000",
        "select count(*) from vendas.pedidos where total + 0.5 = 10.55 or id - 5 = 1",
        "select count(*) from vendas.tipos where i8 + 1 > 0 or i2 * 3 = -21",
        "select id from crm.tipos where i8 * 2 < 0 or n * 100 = 1234 order by 1",
        "select id from eventos.tipos where n + 1 = 13.34 or id % 2 = 0 order by 1",
        "select id from vendas.tipos where quarter(ts) = 1 and hour(ts) = 13 and date_part('minute', ts) = 14 and date_part('doy', d) = 59",
        "select id from vendas.tipos where date_part('dow', d) = 6",
        "select id from crm.tipos where quarter(dt) = 1 and hour(dt) = 13 and date_part('dow', dt) = 6 and date_part('doy', d) = 59",
        "select year(d) as y, count(*), max(id) from vendas.tipos group by 1 order by 1 nulls first",
        "select id % 10 as k, sum(total * 2), sum(id + 1), avg(cliente_id) from vendas.pedidos group by 1 order by 1",
        "select sum(total * cliente_id), min(total + 1) from vendas.pedidos",
        "select id % 3, count(distinct n) from crm.tipos group by 1 order by 1",
        "select year(d32) as y, count(*) from eventos.tipos group by 1 order by 1",
        "select cliente_id % 5 as k, count(*) from eventos.acessos group by 1 order by 1",
        "select x.k, count(*) from (select cliente_id + 1 as k from vendas.pedidos) x where x.k < 5 group by 1 order by 1",
    ] {
        assert_eq!(rows(&e, sql).await, rows(&alone, sql).await, "{sql}");
    }
    for (sql, part) in [
        ("select id % 10 as k, sum(total * 2) from vendas.pedidos group by 1", "GROUP BY"),
        ("select year(d) as y, count(*) from vendas.tipos group by 1", "extract(year from"),
        ("select count(*) from vendas.pedidos where total * 2 > 100", "* (2)"),
        ("select id from crm.tipos where i8 + 1 > 5", "CAST(`i8` AS decimal(65, 0))"),
    ] {
        let plan = sent(&e, sql).await;
        assert!(plan.contains(part), "{plan}");
    }
}
