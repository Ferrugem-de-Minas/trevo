//! Transactions over several statements and several databases: see tests/federation.rs for how to run them.

mod common;

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::{error, rows};
use trevo::application::engine::{Engine, Outcome};
use trevo::application::ports::Callable;
use trevo::application::ports::{Branch, Connect, JavaFunction, Journal, Record, Settings, Source, SourceSettings};
use trevo::infrastructure::journal::Folder;
use trevo::infrastructure::{config::Config, sources::Connector};

const TOGETHER: [&str; 3] = ["vendas", "crm", "crm_maria"];

fn folder(name: &str) -> PathBuf {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transactions-{name}"));
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::copy("dev/metas.sqlite", folder.join("metas.sqlite")).unwrap();
    folder
}

fn enabled() -> bool {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    std::env::var("TREVO_TEST_DATABASES").is_ok()
}

fn config(folder: &Path, more: &str) -> Settings {
    let sqlite = folder.join("metas.sqlite").display().to_string();
    let toml = std::fs::read_to_string("dev/trevo.toml").unwrap().replace("dev/metas.sqlite", &sqlite);
    let lines = toml.lines().filter(|l| !l.starts_with("loja")).map(|l| match l.split_once(" = \"") {
        Some((name, url)) => format!("{name} = {{ url = \"{url}, writable = true }}"),
        None => l.to_string(),
    });
    Config::from_toml(&(more.to_string() + &lines.collect::<Vec<_>>().join("\n"))).unwrap()
}

async fn open_with(folder: &Path, more: &str) -> Engine {
    Engine::open(&config(folder, more), Arc::new(Connector::keeping(folder.join("pending")))).await.unwrap()
}

async fn change(e: &Engine, sql: &str) -> Result<u64, String> {
    match e.run(sql, vec![], None).await? {
        Outcome::Changed(n) => Ok(n),
        Outcome::Rows(_) => panic!("{sql} gave rows"),
    }
}

async fn done(e: &Engine, sql: &str) -> u64 {
    change(e, sql).await.unwrap_or_else(|err| panic!("{sql}: {err}"))
}

/// A table with the same name in each source, and somebody else to look at it.
async fn tables(name: &str, sources: &[&str]) -> Option<(PathBuf, Engine, Engine)> {
    if !enabled() {
        return None;
    }
    let folder = folder(name);
    let e = open_with(&folder, "").await;
    for source in sources {
        done(&e, &format!("execute on {source} drop table if exists {name}")).await;
        done(&e, &format!("execute on {source} create table {name} (id int primary key, t varchar(20))")).await;
    }
    Some((folder.clone(), open_with(&folder, "").await, open_with(&folder, "cache_seconds = 0\n").await))
}

fn records(folder: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(folder.join("pending")).map_or(vec![], |files| files.flatten().map(|f| f.path()).collect())
}

fn waiting(folder: &Path) -> usize {
    records(folder).len()
}

#[tokio::test(flavor = "multi_thread")]
async fn several_statements_in_each_database() {
    let sources = ["vendas", "crm", "crm_maria", "metas"];
    let Some((_, e, other)) = tables("tx_um", &sources).await else { return };
    for source in sources {
        let t = format!("{source}.tx_um");
        let all = format!("select id, t from {t} order by id");
        done(&e, "begin").await;
        assert_eq!(done(&e, &format!("insert into {t} values (1, 'a'), (2, 'b'), (3, 'c')")).await, 3);
        assert_eq!(done(&e, &format!("update {t} set t = 'x' where id = 1")).await, 1);
        // By key, with values that come from the same table.
        assert_eq!(done(&e, &format!("update {t} set t = reverse(t) || id where id > 1")).await, 2, "{source}");
        assert_eq!(done(&e, &format!("delete from {t} where id = 3")).await, 1);
        assert_eq!(done(&e, &format!("insert into {t} select id + 10, t from {t}")).await, 2, "{source}");
        // It sees its own changes, and nobody else does.
        assert_eq!(rows(&e, &all).await, ["1|x", "2|b2", "11|x", "12|b2"], "{source}");
        assert_eq!(rows(&e, &format!("select a.id from {t} a join {t} b on a.id = b.id + 10 order by 1")).await, ["11", "12"]);
        assert!(rows(&other, &all).await.is_empty(), "{source}");
        done(&e, "rollback").await;
        assert!(rows(&e, &all).await.is_empty() && rows(&other, &all).await.is_empty(), "{source}");

        done(&e, "start transaction").await;
        done(&e, &format!("insert into {t} values (1, 'a')")).await;
        // Only the statement that fails is undone.
        assert!(change(&e, &format!("insert into {t} values (2, 'b'), (1, 'again')")).await.is_err(), "{source}");
        assert_eq!(rows(&e, &all).await, ["1|a"], "{source}");
        done(&e, &format!("insert into {t} values (3, 'c') on conflict (id) do nothing")).await;
        assert_eq!(
            rows(&e, &format!("insert into {t} values (3, 'd') on conflict (id) do update set t = excluded.t returning id, t"))
                .await,
            ["3|d"]
        );
        done(&e, "commit").await;
        assert_eq!(rows(&other, &all).await, ["1|a", "3|d"], "{source}");
        // Out of a transaction again.
        done(&e, &format!("delete from {t}")).await;
        assert!(rows(&other, &all).await.is_empty(), "{source}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn all_the_databases_or_none() {
    let Some((folder, e, other)) = tables("tx_todos", &TOGETHER).await else { return };
    let count = "select (select count(*) from vendas.tx_todos), (select count(*) from crm.tx_todos), (select count(*) from crm_maria.tx_todos)";
    e.autocommit(false).await.unwrap();
    for source in TOGETHER {
        done(&e, &format!("insert into {source}.tx_todos values (1, '{source}')")).await;
    }
    assert_eq!(rows(&e, count).await, ["1|1|1"]);
    assert_eq!(rows(&other, count).await, ["0|0|0"]);
    e.end(true).await.unwrap();
    assert_eq!(rows(&other, count).await, ["1|1|1"]);
    // The next one begins by itself. A copy between two databases takes part too.
    done(&e, "insert into crm.tx_todos select id + 1, t from vendas.tx_todos").await;
    done(&e, "delete from vendas.tx_todos").await;
    e.end(false).await.unwrap();
    assert_eq!(rows(&other, count).await, ["1|1|1"]);
    done(&e, "delete from vendas.tx_todos").await;
    done(&e, "delete from crm.tx_todos").await;
    e.autocommit(true).await.unwrap();
    assert_eq!(rows(&other, count).await, ["0|0|1"]);
    assert_eq!(waiting(&folder), 0);
}

/// A constraint that is only checked at the end makes PostgreSQL refuse to prepare.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_at_the_end_undoes_the_others() {
    let Some((folder, e, other)) = tables("tx_recusa", &TOGETHER).await else { return };
    done(&e, "execute on vendas alter table tx_recusa add column pai int references tx_recusa deferrable initially deferred")
        .await;
    done(&e, "begin").await;
    done(&e, "insert into crm.tx_recusa values (1, 'a')").await;
    done(&e, "execute on vendas insert into tx_recusa values (1, 'a', 99)").await;
    done(&e, "insert into crm_maria.tx_recusa values (1, 'a')").await;
    let e1 = change(&e, "commit").await.unwrap_err();
    assert!(e1.contains("nothing was saved") && e1.contains("vendas") && !e1.contains("trevo:trevo"), "{e1}");
    for source in TOGETHER {
        assert_eq!(rows(&other, &format!("select count(*) from {source}.tx_recusa")).await, ["0"], "{source}");
        // And no lock stays.
        done(&other, &format!("insert into {source}.tx_recusa (id, t) values (1, 'b')")).await;
    }
    assert_eq!(waiting(&folder), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_can_not_take_part_is_refused() {
    let Some((_, e, other)) = tables("tx_fora", &["vendas", "crm", "metas"]).await else { return };
    done(&e, "begin").await;
    done(&e, "insert into vendas.tx_fora values (1, 'a')").await;
    let refused = error(&e, "insert into metas.tx_fora values (1, 'a')").await;
    assert!(refused.contains("vendas") && refused.contains("can't take part"), "{refused}");
    let refused = error(&e, "insert into eventos.acessos select * from eventos.acessos limit 0").await;
    assert!(refused.contains("can't take part"), "{refused}");
    let refused = error(&e, "execute on crm create table tx_nada (id int)").await;
    assert!(refused.contains("COMMIT first"), "{refused}");
    // None of that harms what was already there.
    done(&e, "insert into crm.tx_fora values (1, 'a')").await;
    done(&e, "commit").await;
    for (source, n) in [("vendas", "1"), ("crm", "1"), ("metas", "0")] {
        assert_eq!(rows(&other, &format!("select count(*) from {source}.tx_fora")).await, [n], "{source}");
    }
    // The same with SQLite first, and ClickHouse alone.
    done(&e, "begin").await;
    done(&e, "insert into metas.tx_fora values (1, 'a')").await;
    let refused = error(&e, "insert into crm.tx_fora values (2, 'a')").await;
    assert!(refused.contains("metas"), "{refused}");
    done(&e, "rollback").await;
    done(&e, "begin").await;
    let refused = error(&e, "execute on eventos insert into nada values (1)").await;
    assert!(refused.contains("no transactions"), "{refused}");
    done(&e, "commit").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_connection_saves_nothing() {
    let Some((folder, e, other)) = tables("tx_queda", &TOGETHER).await else { return };
    done(&e, "begin").await;
    for source in TOGETHER {
        done(&e, &format!("insert into {source}.tx_queda values (1, 'a')")).await;
    }
    let kill =
        "select pg_terminate_backend(pid) from pg_stat_activity where state = 'idle in transaction' and query ~ 'SAVEPOINT' \
                and pid in (select pid from pg_locks where relation = 'tx_queda'::regclass)";
    let said = Command::new("docker")
        .args(["exec", "trevo-dev-postgres-1", "psql", "-U", "trevo", "vendas", "-Atc", kill])
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&said.stdout).trim(), "t");
    let failed = change(&e, "insert into vendas.tx_queda values (2, 'b')").await;
    assert!(failed.is_err());
    let failed = change(&e, "insert into crm.tx_queda values (2, 'b')").await.unwrap_err();
    assert!(failed.contains("ROLLBACK"), "{failed}");
    let failed = change(&e, "commit").await.unwrap_err();
    assert!(failed.contains("nothing was saved"), "{failed}");
    for source in TOGETHER {
        assert_eq!(rows(&other, &format!("select count(*) from {source}.tx_queda")).await, ["0"], "{source}");
    }
    assert_eq!(waiting(&folder), 0);
    done(&e, "insert into vendas.tx_queda values (3, 'c')").await;
}

/// Stops the program at the decision: before it is written, or right after.
struct Cut {
    inner: Connector,
    folder: PathBuf,
    after: bool,
}

struct CutFolder(Folder, bool);
struct CutRecord(Box<dyn Record>, bool);

#[async_trait::async_trait]
impl Connect for Cut {
    fn journal(&self) -> Arc<dyn Journal> {
        Arc::new(CutFolder(Folder(Some(self.folder.clone())), self.after))
    }
    fn connect(&self, settings: &SourceSettings) -> Result<Arc<dyn Source>, String> {
        self.inner.connect(settings)
    }
    fn function(&self, function: &JavaFunction) -> Arc<dyn Callable> {
        self.inner.function(function)
    }
}

impl Journal for CutFolder {
    fn start(&self, branches: Vec<Branch>) -> Result<Box<dyn Record>, String> {
        Ok(Box::new(CutRecord(self.0.start(branches)?, self.1)))
    }
    fn pending(&self) -> Vec<Box<dyn Record>> {
        self.0.pending()
    }
}

impl Record for CutRecord {
    fn branches(&self) -> &[Branch] {
        self.0.branches()
    }
    fn decided(&self) -> bool {
        self.0.decided()
    }
    fn age(&self) -> Duration {
        self.0.age()
    }
    fn decide(&mut self) -> Result<(), (String, bool)> {
        if self.1 {
            self.0.decide()?;
        }
        panic!("the program stops here, as the test wants");
    }
    fn close(self: Box<Self>) {
        self.0.close()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_next_one_ends_what_a_crash_left() {
    let Some((folder, _, _)) = tables("tx_corte", &TOGETHER).await else { return };
    for after in [false, true] {
        let cut = Cut { inner: Connector::default(), folder: folder.join("pending"), after };
        let e = Engine::open(&config(&folder, ""), Arc::new(cut)).await.unwrap();
        done(&e, "begin").await;
        for source in TOGETHER {
            done(&e, &format!("insert into {source}.tx_corte values (1, 'a')")).await;
        }
        assert!(change(&e, "commit").await.is_err());
        drop(e);
        assert_eq!(waiting(&folder), 1);
        let next = open_with(&folder, "").await;
        let what = if after { "now saved in " } else { "now undone in " };
        assert!(next.recovered.len() == 1 && next.recovered[0].contains(what), "{:?}", next.recovered);
        let expected = if after { "1" } else { "0" };
        for source in TOGETHER {
            assert_eq!(rows(&next, &format!("select count(*) from {source}.tx_corte")).await, [expected], "{source} {after}");
        }
        assert!(open_with(&folder, "").await.recovered.is_empty());
        assert_eq!(waiting(&folder), 0);
    }
}

/// Not a test: the program that `killed_at_any_moment` kills.
#[tokio::test(flavor = "multi_thread")]
async fn worker() {
    let Ok(folder) = std::env::var("TREVO_TEST_WORKER") else { return };
    assert!(enabled());
    let first: u32 = std::env::var("TREVO_TEST_FIRST").unwrap().parse().unwrap();
    let e = open_with(Path::new(&folder), "").await;
    println!("\nready");
    for id in first..=u32::MAX {
        done(&e, "begin").await;
        for source in TOGETHER {
            done(&e, &format!("insert into {source}.tx_morte values ({id}, 'a')")).await;
        }
        done(&e, "commit").await;
        println!("\nsaved {id}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn killed_at_any_moment() {
    let Some((folder, ..)) = tables("tx_morte", &TOGETHER).await else { return };
    static LAST: AtomicU32 = AtomicU32::new(0);
    let (mut saved_later, mut undone_later) = (0, 0);
    for round in 0..15u64 {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "worker", "--nocapture"])
            .env("TREVO_TEST_WORKER", &folder)
            .env("TREVO_TEST_FIRST", (round * 100_000 + 1).to_string())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines().map_while(Result::ok);
        lines.find(|l| l == "ready").unwrap();
        let reader = std::thread::spawn(move || {
            for line in lines {
                if let Some(id) = line.strip_prefix("saved ") {
                    LAST.store(id.parse().unwrap(), Ordering::SeqCst);
                }
            }
        });
        while LAST.load(Ordering::SeqCst) as u64 <= round * 100_000 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // How long the record of a COMMIT lives, and then at another point of a later one each time.
        let known = records(&folder);
        let fresh = || records(&folder).into_iter().find(|r| !known.contains(r) && r.extension().unwrap() != "new");
        let appears = || loop {
            match fresh() {
                Some(record) => return record,
                None => std::thread::sleep(Duration::from_micros(100)),
            }
        };
        let (first, start) = (appears(), std::time::Instant::now());
        while first.exists() {
            std::thread::sleep(Duration::from_micros(100));
        }
        let life = start.elapsed();
        appears();
        std::thread::sleep(life * round as u32 / 15);
        // SIGKILL: nothing of it runs after this.
        child.kill().unwrap();
        child.wait().unwrap();
        reader.join().unwrap();
        // The databases still have to notice.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let next = open_with(&folder, "").await;
        saved_later += next.recovered.iter().filter(|r| r.contains("is now saved")).count();
        undone_later += next.recovered.iter().filter(|r| r.contains("is now undone")).count();
        let ids = |source| format!("select count(*), sum(id), max(id) from {source}.tx_morte");
        let expected = rows(&next, &ids("vendas")).await;
        for source in &TOGETHER[1..] {
            assert_eq!(rows(&next, &ids(source)).await, expected, "round {round}, {source}: {:?}", next.recovered);
        }
        // What was said to be saved is there.
        let last = LAST.load(Ordering::SeqCst);
        assert_eq!(rows(&next, &format!("select count(*) from vendas.tx_morte where id = {last}")).await, ["1"]);
        let saved = rows(&next, &format!("select count(*) from vendas.tx_morte where id > {}", round * 100_000)).await;
        let saved: u32 = saved[0].parse().unwrap();
        let said = last - round as u32 * 100_000;
        assert!(saved == said || saved == said + 1, "round {round}: {saved} saved, {said} said");
    }
    println!("{saved_later} transactions were saved by the next program, and {undone_later} undone");
    assert!(saved_later + undone_later > 2, "the kills didn't hit the interesting part");
}
