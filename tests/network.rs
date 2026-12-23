//! The network drops in the middle of a result: an error, and never fewer rows.
//! In the middle of a change: all of it or nothing, and an error unless it is all there.
//! See tests/federation.rs for how to run them.

mod common;

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use common::judge::seed;
use common::random::Dice;
use common::{configured, rows, run};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use trevo::application::engine::{Engine, Outcome};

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

fn writable(toml: &str) -> String {
    let line = |l: &str| match l.split_once(" = \"") {
        Some((name, url)) => format!("{name} = {{ url = \"{url}, writable = true }}"),
        None => l.to_string(),
    };
    toml.lines().map(line).collect::<Vec<_>>().join("\n")
}

/// The sources through a network that stops when `left` bytes have come.
async fn behind(left: &Arc<AtomicI64>) -> Option<Engine> {
    let mut ports = vec![];
    for port in PORTS {
        ports.push((port.to_string(), proxy(port, left.clone()).await.to_string()));
    }
    configured(|toml| ports.iter().fold(writable(toml), |toml, (old, new)| toml.replace(old, new))).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_result_cut_in_the_middle_is_an_error() {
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
    let Some(e) = behind(&left).await else { return };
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

#[tokio::test(flavor = "multi_thread")]
async fn a_change_cut_in_the_middle_is_whole_or_nothing() {
    let Some(direct) = configured(writable).await else { return };
    const SOURCES: [&str; 3] = ["vendas", "crm", "crm_maria"];
    let mut dice = Dice(seed());
    for s in SOURCES {
        for sql in ["drop table if exists cortada", "create table cortada (id int not null primary key, n int, t varchar(200))"] {
            direct.run(&format!("EXECUTE ON {s} {sql}"), vec![], None).await.unwrap();
        }
    }
    let left = Arc::new(AtomicI64::new(i64::MAX));
    let Some(e) = behind(&left).await else { return };
    let many = "select n, n, repeat('x', 100) from generate_series";
    for s in SOURCES {
        let t = format!("{s}.cortada");
        let state = format!("select count(*), sum(n), min(n), sum(id) from {t}");
        let changes = [
            format!("insert into {t} {many}(101, 3000) g(n)"),
            format!("update {t} set n = n + 1"),
            // By key, one statement for each row.
            format!("update {t} set n = v.x from (values (1, 50), (2, 60), (3, 70)) v(id, x) where cortada.id = v.id"),
            format!("insert into {t} (id, n) values (1, 9), (500, 9) on conflict (id) do update set n = excluded.n"),
            format!("delete from {t} where id > 10 returning id, n"),
            format!("delete from {t}"),
        ];
        let (mut undone, mut unsure, mut fine) = (0, 0, 0);
        for change in &changes {
            // How many bytes come when nothing is cut, so that the cuts are inside of it.
            let reset = async || {
                direct.run(&format!("delete from {t}"), vec![], None).await.unwrap();
                direct.run(&format!("insert into {t} {many}(1, 100) g(n)"), vec![], None).await.unwrap();
            };
            reset().await;
            let before = rows(&direct, &state).await;
            const PLENTY: i64 = 1 << 40;
            left.store(PLENTY, Ordering::SeqCst);
            all(&e, change).await.unwrap_or_else(|e| panic!("{change}: {e}"));
            let bytes = (PLENTY - left.load(Ordering::SeqCst)).max(2) as usize;
            let after = rows(&direct, &state).await;
            assert_ne!(before, after, "{change}");
            for turn in 0..7 {
                reset().await;
                // The last bytes are the answer of the COMMIT.
                let cut = if turn == 0 { bytes - 1 } else { dice.below(bytes) };
                left.store(cut as i64, Ordering::SeqCst);
                let result = tokio::time::timeout(std::time::Duration::from_secs(40), all(&e, change)).await;
                left.store(i64::MAX, Ordering::SeqCst);
                let result = result.unwrap_or_else(|_| panic!("{change}: still waiting, after {cut} of {bytes} bytes"));
                let now = rows(&direct, &state).await;
                let place = format!("{change}, cut after {cut} of {bytes} bytes: {result:?}");
                match result {
                    Ok(()) => {
                        assert_eq!(now, after, "{place}");
                        fine += 1;
                    }
                    Err(error) => {
                        assert!(now == before || now == after, "{place}: {now:?}");
                        assert!(!error.contains("@127"), "{place}");
                        if now == before {
                            undone += 1
                        } else {
                            unsure += 1
                        }
                    }
                }
                // The next one connects again.
                assert_eq!(rows(&e, &state).await, now, "{place}");
            }
        }
        println!("{s}: {undone} undone, {unsure} done with an error, {fine} done");
        assert!(undone > 10, "{s}: only {undone} were cut");
        direct.run(&format!("EXECUTE ON {s} drop table cortada"), vec![], None).await.unwrap();
    }
}

/// Runs it to the end.
async fn all(e: &Engine, sql: &str) -> Result<(), String> {
    if let Outcome::Rows(rows) = e.run(sql, vec![], None).await? {
        for batch in futures::StreamExt::collect::<Vec<_>>(rows).await {
            batch.map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}
