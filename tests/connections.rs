//! A connection serves more than one query, and nothing of a query is left for the next.
//! See tests/federation.rs for how to run them.

mod common;

use std::time::Duration;

use common::{configured, rows};
use trevo::application::engine::Engine;

/// The connection goes back after the last row has arrived.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(200)).await;
}

async fn engine() -> Option<Engine> {
    configured(str::to_string).await
}

async fn number(e: &Engine, source: &str) -> String {
    let function = if source == "vendas" { "pg_backend_pid()" } else { "connection_id()" };
    let found = rows(e, &format!("select n from remote('{source}', 'select {function} as n')")).await;
    settle().await;
    found.concat()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_next_query_uses_the_same_connection() {
    let Some(e) = engine().await else { return };
    for source in ["vendas", "crm", "crm_maria"] {
        let first = number(&e, source).await;
        assert_eq!(first, number(&e, source).await, "{source}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_left_in_a_connection() {
    let Some(e) = engine().await else { return };
    // A setting, a lock and an open transaction, in PostgreSQL.
    let same = number(&e, "vendas").await;
    let leaves =
        "select set_config(''datestyle'', ''German'', false) as a, set_config(''search_path'', ''pg_catalog'', false) as b,
        pg_advisory_lock(424242)::text as c";
    rows(&e, &format!("select * from remote('vendas', '{leaves}')")).await;
    settle().await;
    let other = engine().await.unwrap();
    let locks = "select count(*) as n from pg_locks where locktype = ''advisory'' and objid = 424242";
    assert!(rows(&other, &format!("select n from remote('vendas', '{locks}')")).await.concat().contains('0'));
    let open = format!("select count(*) as n from pg_stat_activity where pid = {} and state <> ''idle''", digits(&same));
    assert!(rows(&other, &format!("select n from remote('vendas', '{open}')")).await.concat().contains('0'));
    assert_eq!(same, number(&e, "vendas").await);
    let settings = "select current_setting(''datestyle'') || current_setting(''search_path'') as s";
    let settings = format!("select s from remote('vendas', '{settings}')");
    assert_eq!(rows(&e, &settings).await, rows(&engine().await.unwrap(), &settings).await);

    // A lock and a variable, in MySQL.
    for source in ["crm", "crm_maria"] {
        rows(&e, &format!("select * from remote('{source}', 'select get_lock(''trevo_teste'', 5) as l')")).await;
        settle().await;
        let free = format!("select f from remote('{source}', 'select is_free_lock(''trevo_teste'') as f')");
        assert!(rows(&other, &free).await.concat().contains('1'), "{source}");
        rows(&e, &format!("select * from remote('{source}', 'select @trevo_teste := 7 as v')")).await;
        settle().await;
        let left = format!("select v from remote('{source}', 'select @trevo_teste is null as v')");
        assert!(rows(&e, &left).await.concat().contains('1'), "{source}");
    }
}

fn digits(text: &str) -> String {
    text.chars().filter(char::is_ascii_digit).collect()
}

/// A server that restarted, or that closes who is quiet.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_that_died_waiting_is_replaced() {
    let (Some(e), Some(other)) = (engine().await, engine().await) else { return };
    for source in ["vendas", "crm", "crm_maria"] {
        let first = digits(&number(&e, source).await);
        match source {
            "vendas" => {
                let kill = format!("select n from remote('vendas', 'select pg_terminate_backend({first})::text as n')");
                rows(&other, &kill).await;
            }
            _ => {
                // KILL is no query, so it goes through a source that may change things.
                let own = configured(|toml| {
                    let line = |l: &str| match l.split_once(" = \"") {
                        Some((name, url)) => format!("{name} = {{ url = \"{url}, writable = true }}"),
                        None => l.to_string(),
                    };
                    toml.lines().map(line).collect::<Vec<_>>().join("\n")
                });
                let own = own.await.unwrap();
                own.run(&format!("EXECUTE ON {source} KILL {first}"), vec![], None).await.unwrap();
            }
        }
        settle().await;
        assert_ne!(first, digits(&number(&e, source).await), "{source}");
    }
}
