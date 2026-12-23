//! The network drops in the middle of a result: an error, and never fewer rows.
//! See tests/federation.rs for how to run them.

mod common;

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use common::{configured, rows, run};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const PORTS: [u16; 5] = [56432, 56306, 56307, 56123, 56017];

/// Passes everything on to `port`, until the database has sent `left` more bytes.
async fn proxy(port: u16, left: Arc<AtomicI64>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let own = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let left = left.clone();
            tokio::spawn(async move {
                let Ok(server) = TcpStream::connect(("127.0.0.1", port)).await else { return };
                let (mut asks, mut gets) = client.into_split();
                let (mut answers, mut takes) = server.into_split();
                let there = tokio::spawn(async move { tokio::io::copy(&mut asks, &mut takes).await });
                let mut buffer = vec![0; 16 * 1024];
                while let Ok(n @ 1..) = answers.read(&mut buffer).await {
                    let before = left.fetch_sub(n as i64, Ordering::SeqCst);
                    let passes = before.clamp(0, n as i64) as usize;
                    if gets.write_all(&buffer[..passes]).await.is_err() || passes < n {
                        break;
                    }
                }
                there.abort();
            });
        }
    });
    own
}

#[tokio::test(flavor = "multi_thread")]
async fn a_result_cut_in_the_middle_is_an_error() {
    let writable = |toml: &str| {
        let line = |l: &str| match l.split_once(" = \"") {
            Some((name, url)) => format!("{name} = {{ url = \"{url}, writable = true }}"),
            None => l.to_string(),
        };
        toml.lines().map(line).collect::<Vec<_>>().join("\n")
    };
    let Some(direct) = configured(writable).await else { return };
    let mut tables = vec!["loja.vendas".to_string()];
    for (source, after) in [("vendas", ""), ("crm", ""), ("crm_maria", ""), ("eventos", " engine = MergeTree order by id")] {
        let create = format!("create table queda (id int not null, t varchar(200) not null){after}");
        for sql in ["drop table if exists queda", &create] {
            direct.run(&format!("EXECUTE ON {source} {sql}"), vec![], None).await.unwrap();
        }
        let fill = format!("insert into {source}.queda select n, repeat('x', 150) from generate_series(1, 5000) t(n)");
        direct.run(&fill, vec![], None).await.unwrap();
        tables.push(format!("{source}.queda"));
    }
    let left = Arc::new(AtomicI64::new(i64::MAX));
    let mut ports = vec![];
    for port in PORTS {
        ports.push((port.to_string(), proxy(port, left.clone()).await.to_string()));
    }
    let Some(e) = configured(|toml| ports.iter().fold(toml.to_string(), |toml, (old, new)| toml.replace(old, new))).await else {
        return;
    };
    for table in &tables {
        let sql = format!("select * from {table}");
        let whole = rows(&e, &sql).await.len();
        assert!(whole > 1000, "{table} has only {whole} rows");
        for bytes in [0, 100, 20_000, 60_000] {
            left.store(bytes, Ordering::SeqCst);
            let cut = tokio::time::timeout(std::time::Duration::from_secs(40), run(&e, &sql, vec![])).await;
            left.store(i64::MAX, Ordering::SeqCst);
            match cut {
                Ok(Err(error)) => assert!(!error.contains("@127"), "{table}: {error}"),
                Ok(Ok(batches)) => {
                    let got: usize = batches.iter().map(|b| b.num_rows()).sum();
                    assert_eq!(got, whole, "{table}, after {bytes} bytes");
                    panic!("{table}: nothing was cut after {bytes} bytes");
                }
                Err(_) => panic!("{table}: still waiting, after {bytes} bytes"),
            }
            // The next one connects again.
            assert_eq!(rows(&e, &sql).await.len(), whole, "{table}, after a cut at {bytes}");
        }
        if let Some(source) = table.strip_suffix(".queda") {
            direct.run(&format!("EXECUTE ON {source} drop table queda"), vec![], None).await.unwrap();
        }
    }
}
