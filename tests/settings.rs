//! Where the configuration comes from, and what is kept between sessions.

mod common;

use std::sync::Arc;

use common::rows;
use trevo::application::engine::Engine;
use trevo::infrastructure::config::{self, Config};
use trevo::infrastructure::sources::Connector;

#[tokio::test(flavor = "multi_thread")]
async fn configuration_from_an_address() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    #[allow(deprecated)] // the same as main
    let _ = rustls::crypto::ring::default_provider().install_default();
    let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = server.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = server.accept().await {
            let mut request = [0; 4096];
            let n = client.read(&mut request).await.unwrap();
            let found = request[..n].starts_with(b"GET /trevo.toml ");
            let (status, body) =
                if found { ("200 OK", "[sources]\na = 'sqlite:dev/metas.sqlite'\n") } else { ("404 Not Found", "") };
            let answer = format!("HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
            client.write_all(answer.as_bytes()).await.unwrap();
        }
    });
    let text = config::read(&format!("http://{at}/trevo.toml")).await.unwrap();
    assert!(Config::from_toml(&text).unwrap().sources.contains_key("a"));
    let wrong = config::read(&format!("http://u:segredo@{at}/nada")).await.unwrap_err();
    assert!(wrong.contains("404") && !wrong.contains("segredo"), "{wrong}");
}

#[tokio::test(flavor = "multi_thread")]
async fn tables_kept_in_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let (db, file) = (dir.path().join("a.sqlite"), dir.path().join("tables.json"));
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(&db).create_if_missing(true);
    use sqlx::{ConnectOptions, Connection};
    let mut conn = options.connect().await.unwrap();
    sqlx::query("create table t (id integer primary key, v text)").execute(&mut conn).await.unwrap();
    let toml = format!("tables_file = '{}'\n[sources]\na = 'sqlite:{}'", file.display(), db.display());
    let open = || async { Engine::open(&Config::from_toml(&toml).unwrap(), Arc::new(Connector::default())).await.unwrap() };
    assert_eq!(rows(&open().await, "select count(*) from a.t").await, ["0"]);

    let saved = std::fs::read_to_string(&file).unwrap();
    assert!(saved.contains("\"v\"") && !saved.contains("a.sqlite"), "{saved}");
    sqlx::query("create table u (id integer)").execute(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    let e = open().await;
    assert!(common::error(&e, "select * from a.u").await.contains('u'));
    e.refresh("a").await.unwrap();
    assert_eq!(rows(&e, "select count(*) from a.u").await, ["0"]);
    // What the refresh found is what the next session opens with, and a broken file is only read again.
    assert_eq!(rows(&open().await, "select count(*) from a.u").await, ["0"]);
    std::fs::write(&file, "{").unwrap();
    assert_eq!(rows(&open().await, "select count(*) from a.u").await, ["0"]);
}
