//! `trevo postgres` with a real client, over SQLite files, and over the databases of
//! dev/trevo.toml when they are there.

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

use sqlx::postgres::{PgConnectOptions, PgConnection, PgRow};
use sqlx::{Connection, Executor, Row};

struct Server {
    process: Child,
    at: PgConnectOptions,
    folder: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
        let _ = std::fs::remove_dir_all(&self.folder);
    }
}

fn serve(name: &str, config: &str) -> Server {
    let folder = std::env::temp_dir().join(format!("trevo-pg-{name}-{}", std::process::id())).display().to_string();
    std::fs::create_dir_all(&folder).unwrap();
    ["a.db", "b.db"].iter().for_each(|file| drop(std::fs::File::create(format!("{folder}/{file}")).unwrap()));
    let file = format!("{folder}/trevo.toml");
    std::fs::write(&file, config.replace("FOLDER", &folder)).unwrap();
    let mut process = Command::new(env!("CARGO_BIN_EXE_trevo"))
        .args(["postgres", &file, "127.0.0.1:0"])
        .env("TREVO_TRANSACTIONS", format!("{folder}/transactions"))
        .env_remove("TREVO_PASSWORD")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(process.stderr.take().unwrap()).lines().map_while(Result::ok);
    let url = lines.find_map(|line| Some(line.split_once("psql ")?.1.to_string())).expect("the address");
    std::thread::spawn(move || lines.for_each(drop));
    Server { process, at: url.parse().unwrap(), folder }
}

/// Two SQLite databases, which can't be in one transaction.
async fn files(name: &str) -> (Server, PgConnection) {
    let server = serve(
        name,
        "[sources]\na = { url = 'sqlite:FOLDER/a.db', writable = true }\n\
         b = { url = 'sqlite:FOLDER/b.db', writable = true }\nc = 'sqlite:FOLDER/b.db'",
    );
    let mut c = connect(&server).await;
    for sql in [
        "execute on a create table t (id integer primary key, name text not null, price real)",
        "execute on b create table u (x integer not null, y integer not null, note text, primary key (y, x))",
        "insert into a.t values (1, 'one', 1.5), (2, 'two', null), (3, 'três', 0.1)",
        "insert into b.u values (1, 10, 'n'), (2, 20, null)",
    ] {
        c.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // For the tables of c, which is the same file as b.
    let c = connect(&server).await;
    (server, c)
}

async fn connect(server: &Server) -> PgConnection {
    PgConnection::connect_with(&server.at).await.unwrap()
}

/// With the simple protocol, where everything is text.
async fn ask(c: &mut PgConnection, sql: &str) -> Vec<String> {
    let rows = c.fetch_all(sqlx::raw_sql(sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.iter().map(shown).collect()
}

fn shown(row: &PgRow) -> String {
    let cell = |i| row.try_get_raw(i).unwrap().as_str().map_or("∅".to_string(), String::from);
    (0..row.len()).map(cell).collect::<Vec<_>>().join("|")
}

async fn code(c: &mut PgConnection, sql: &str) -> String {
    let error = c.fetch_all(sqlx::raw_sql(sql)).await.expect_err(sql);
    error.as_database_error().unwrap_or_else(|| panic!("{sql}: {error}")).code().unwrap().into_owned()
}

#[tokio::test]
async fn queries_and_parameters() {
    let (server, mut c) = files("queries").await;
    let sql = "select t.name, u.note from a.t join b.u on u.x = t.id order by 1";
    assert_eq!(ask(&mut c, sql).await, ["one|n", "two|∅"]);
    let row = sqlx::query("select id, name, price from a.t where id = $1 and name <> $2").bind(3i64).bind("x");
    let row = row.fetch_one(&mut c).await.unwrap();
    assert_eq!((row.get::<i64, _>(0), row.get::<String, _>(1), row.get::<f64, _>(2)), (3, "três".into(), 0.1));
    let row = sqlx::query("select $1::int4, $2::bytea, $3::boolean, $4::text").bind(7i32).bind(vec![0u8, 255]);
    let row = row.bind(None::<bool>).bind("it's").fetch_one(&mut c).await.unwrap();
    assert_eq!((row.get::<i32, _>(0), row.get::<Vec<u8>, _>(1)), (7, vec![0, 255]));
    assert_eq!((row.get::<Option<bool>, _>(2), row.get::<String, _>(3)), (None, "it's".into()));
    let done = sqlx::query("update a.t set price = $1 where id > $2").bind(9.5).bind(1i64).execute(&mut c).await.unwrap();
    assert_eq!(done.rows_affected(), 2);
    let row = sqlx::query("insert into a.t values ($1, $2, $3) returning id, name").bind(4i64).bind("four").bind(1.0);
    assert_eq!(row.fetch_one(&mut c).await.unwrap().get::<String, _>(1), "four");
    assert_eq!(ask(&mut c, "set search_path to b; select x from u order by x").await, ["1", "2"]);
    // Somebody else gets the engine of the one who left, without what it had set.
    c.close().await.unwrap();
    let mut other = connect(&server).await;
    assert_eq!(ask(&mut other, "show search_path").await, ["public"]);
    // Now it can be the one of b or the one of c, which didn't exist when the server began.
    assert!(other.execute("select x from u").await.is_err());
}

#[tokio::test]
async fn transactions() {
    let (server, mut c) = files("transactions").await;
    let mut other = connect(&server).await;
    let count = "select count(*) from a.t";
    ask(&mut c, "begin; insert into a.t values (10, 'x', 1)").await;
    assert_eq!((ask(&mut c, count).await, ask(&mut other, count).await), (vec!["4".into()], vec!["3".to_string()]));
    ask(&mut c, "rollback").await;
    assert_eq!(ask(&mut c, count).await, ["3"]);

    // After an error nothing else runs, and COMMIT saves nothing.
    ask(&mut c, "begin; insert into a.t values (10, 'x', 1)").await;
    assert_eq!(code(&mut c, "select nope from a.t").await, "42703");
    assert_eq!(code(&mut c, count).await, "25P02");
    ask(&mut c, "commit").await;
    assert_eq!(ask(&mut c, count).await, ["3"]);

    // Sent together, they are saved together.
    assert_eq!(code(&mut c, "insert into a.t values (11, 'x', 1); insert into a.t values (11, 'x', 1)").await, "23505");
    assert_eq!(ask(&mut c, count).await, ["3"]);
    ask(&mut c, "insert into a.t values (11, 'x', 1); insert into a.t values (12, 'x', 1)").await;
    assert_eq!(ask(&mut c, count).await, ["5"]);

    // SQLite can't promise to save, so the second database is refused.
    ask(&mut c, "begin; insert into a.t values (13, 'x', 1)").await;
    assert!(c.execute("insert into b.u values (9, 9, 'x')").await.is_err());
    ask(&mut c, "rollback").await;
    assert_eq!(ask(&mut c, "select (select count(*) from a.t), (select count(*) from b.u)").await, ["5|2"]);

    // A savepoint helps after an error, and never pretends to undo a change.
    ask(&mut c, "begin; insert into a.t values (14, 'x', 1); savepoint s").await;
    assert_eq!(code(&mut c, "select nope from a.t").await, "42703");
    ask(&mut c, "rollback to savepoint s").await;
    assert_eq!(ask(&mut c, count).await, ["6"]);
    ask(&mut c, "delete from a.t where id = 1").await;
    assert_eq!(code(&mut c, "rollback to savepoint s").await, "0A000");
    ask(&mut c, "rollback").await;
    assert_eq!(ask(&mut c, count).await, ["5"]);

    // Who leaves in the middle saved nothing, and holds nothing.
    ask(&mut c, "begin; delete from a.t").await;
    drop(c);
    for _ in 0..50 {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        if other.execute("update a.t set price = 2 where id = 1").await.is_ok() {
            break;
        }
    }
    assert_eq!(ask(&mut other, "select price, (select count(*) from a.t) from a.t where id = 1").await, ["2|5"]);
}

#[tokio::test]
async fn limits_and_errors() {
    let (server, mut c) = files("limits").await;
    for (sql, expected) in [
        ("selec 1", "42601"),
        ("select * from a.nope", "42P01"),
        ("delete from c.u", "25006"),
        ("begin read only; delete from a.t", "25006"),
        ("rollback; set client_encoding to 'latin1'", "22023"),
        ("set nope to 1", "42704"),
        ("fetch 1 from nope", "34000"),
        ("select count(*) from pg_class, a.t", "0A000"),
        (
            "set statement_timeout = 150; with recursive r as (select 1 n union all select n + 1 from r) select count(*) from r",
            "57014",
        ),
    ] {
        assert_eq!(code(&mut c, sql).await, expected, "{sql}");
    }
    assert!(sqlx::query("select $4000000000").fetch_all(&mut c).await.is_err());
    ask(&mut c, "reset statement_timeout; begin; declare k cursor for select id from a.t order by id").await;
    assert_eq!(ask(&mut c, "fetch 2 from k").await, ["1", "2"]);
    assert_eq!(ask(&mut c, "fetch all from k; commit").await, ["3"]);
    assert_eq!(code(&mut c, "fetch 1 from k").await, "34000");
    for at in [server.at.clone().password("nope"), server.at.clone().username("nope")] {
        assert!(PgConnection::connect_with(&at).await.is_err());
    }
}

/// What the programs ask to list the tables.
#[tokio::test]
async fn the_catalog() {
    let (_server, mut c) = files("catalog").await;
    for (sql, expected) in [
        ("select current_database(), current_user, current_setting('server_version_num')", vec!["trevo|trevo|160006"]),
        ("select nspname from pg_catalog.pg_namespace where nspname !~ '^pg_' and nspname not like 'inf%' escape '/' order by 1", vec!["a", "b", "c", "public"]),
        ("select c.relname from pg_class c join pg_namespace n on n.oid = c.relnamespace where n.nspname = 'b' and c.relkind = any (array['r', 'v'])", vec!["u"]),
        ("select attname, format_type(atttypid, atttypmod), attnotnull from pg_attribute where attrelid = 'a.t'::regclass and attnum > 0 order by attnum", vec!["id|bigint|t", "name|text|t", "price|double precision|f"]),
        ("select conname, pg_get_constraintdef(oid) from pg_constraint where conrelid = 'b.u'::regclass", vec!["u_pkey|PRIMARY KEY (y, x)"]),
        ("select indkey, pg_get_indexdef(indexrelid, 1, true) from pg_index where indrelid = 'b.u'::regclass", vec!["2 1|y"]),
        // As pgjdbc does.
        ("select r.name, r.seq from (select a.attname as name, (information_schema._pg_expandarray(i.indkey)).n as seq, \
          information_schema._pg_expandarray(i.indkey) as keys, a.attnum as num from pg_catalog.pg_class ct \
          join pg_catalog.pg_attribute a on (ct.oid = a.attrelid) join pg_catalog.pg_index i on (a.attrelid = i.indrelid) \
          where ct.relname = 'u' and i.indisprimary and ct.oid = 'b.u'::regclass) r where r.num = (r.keys).x order by 2", vec!["y|1", "x|2"]),
        // As SQLAlchemy does.
        ("select a.attname, case when a.atthasdef then (select pg_get_expr(d.adbin, d.adrelid) from pg_attrdef d \
          where d.adrelid = a.attrelid and d.adnum = a.attnum) else null end from pg_attribute a \
          where a.attrelid = 'b.u'::regclass and a.attnum = 1", vec!["x|∅"]),
        ("select column_name, ordinal_position from information_schema.key_column_usage where table_schema = 'b' order by 2", vec!["y|1", "x|2"]),
    ] {
        assert_eq!(ask(&mut c, sql).await, expected, "{sql}");
    }
}

/// PostgreSQL and MySQL saved together, through a third one that isn't there.
#[tokio::test]
async fn two_databases() {
    if std::env::var("TREVO_TEST_DATABASES").is_err() {
        return;
    }
    let server = serve(
        "two",
        "[sources]\npg = { url = 'postgres://trevo:trevo@127.0.0.1:56432/vendas', writable = true }\n\
         my = { url = 'mysql://trevo:trevo@127.0.0.1:56306/crm', writable = true }",
    );
    let mut c = connect(&server).await;
    for source in ["pg", "my"] {
        ask(&mut c, &format!("execute on {source} drop table if exists servido")).await;
        ask(&mut c, &format!("execute on {source} create table servido (id int primary key)")).await;
    }
    let mut other = connect(&server).await;
    let count = "select (select count(*) from pg.servido), (select count(*) from my.servido)";
    ask(&mut c, "begin; insert into pg.servido values (1); insert into my.servido values (1)").await;
    assert_eq!((ask(&mut c, count).await, ask(&mut other, count).await), (vec!["1|1".into()], vec!["0|0".to_string()]));
    ask(&mut c, "commit").await;
    assert_eq!(ask(&mut other, count).await, ["1|1"]);
    ask(&mut c, "begin; delete from pg.servido; delete from my.servido; rollback").await;
    assert_eq!(ask(&mut other, count).await, ["1|1"]);
    for source in ["pg", "my"] {
        ask(&mut c, &format!("execute on {source} drop table servido")).await;
    }
}
