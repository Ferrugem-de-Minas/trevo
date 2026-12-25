use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgRow};
use sqlx::{Column as _, Connection, Executor, Row, Statement};

use super::idle::{Idle, ANSWER};
use super::*;

#[derive(Debug, Clone)]
pub struct Postgres {
    options: PgConnectOptions,
    idle: Arc<Idle<PgConnection>>,
    /// Some servers speak like PostgreSQL but don't copy rows.
    no_copy: Arc<AtomicBool>,
}

cells!(PgRow);

transaction!(PgConnection);

const Q: Dialect = Dialect::Postgres;

const BEGIN: &str = "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY";
const PROCESS: &str = "SELECT pg_backend_pid()";

impl Postgres {
    pub fn new(url: &str) -> Result<Self, String> {
        let options = PgConnectOptions::from_str(url).map_err(sql_error)?.application_name("trevo");
        Ok(Self { options, idle: Arc::default(), no_copy: Arc::default() })
    }

    /// A connection inside a read-only transaction.
    async fn connect(&self) -> Result<PgConnection, String> {
        let mut conn = connecting(PgConnection::connect_with(&self.options)).await?;
        conn.execute(BEGIN).await.map_err(sql_error)?;
        Ok(conn)
    }

    /// The same, maybe with a connection that was waiting. `snapshot` is what it must see.
    async fn reuse(&self, snapshot: Option<&str>) -> Result<Reader, String> {
        let see = snapshot.map(|s| format!("SET TRANSACTION SNAPSHOT '{s}'; ")).unwrap_or_default();
        let start = format!("{BEGIN}; {see}{PROCESS}");
        // Without preparing anything, the numbers come as text.
        let pid = |row: PgRow| -> Result<i32, String> {
            row.try_get_unchecked::<&str, _>(0)
                .map_err(sql_error)?
                .parse()
                .map_err(|_| "the server gave no pg_backend_pid()".into())
        };
        if let Some(mut conn) = self.idle.take() {
            if let Ok(Ok(row)) = tokio::time::timeout(ANSWER, conn.fetch_one(start.as_str())).await {
                return Ok(Reader { conn, pid: pid(row)? });
            }
            self.idle.forget();
        }
        let mut conn = connecting(PgConnection::connect_with(&self.options)).await?;
        let row = conn.fetch_one(start.as_str()).await.map_err(sql_error)?;
        Ok(Reader { conn, pid: pid(row)? })
    }

    /// Ends the transaction now, and keeps the connection if nothing of the query is left in it:
    /// settings, locks and temporary tables that a function of the user may have made.
    fn release(&self, mut conn: PgConnection) {
        let idle = self.idle.clone();
        tokio::spawn(async move {
            let clean = async {
                conn.execute("ROLLBACK").await?;
                conn.execute("DISCARD ALL").await
            };
            match tokio::time::timeout(ANSWER, clean).await {
                Ok(Ok(_)) => idle.keep(conn),
                _ => drop(conn),
            }
        });
    }
}

/// `exact` is false when texts that differ may be equal for the column, or when that is unknown.
fn column(name: String, native: String, nullable: bool, pk: Option<u16>, exact: bool) -> Column {
    let base = native.split('(').next().unwrap_or_default().trim_end();
    let with_zone = native.ends_with("with time zone");
    let same = |ty, select: &str| Mapping::new(ty, &select.replace("{}", X), Filter::Expr(X.into()), Key::plain());
    let opaque = |ty, select: &str| Mapping::opaque(ty, &select.replace("{}", X));
    let map = match base {
        "boolean" => same(ColType::Bool, "{}::int::int8"),
        "smallint" => same(ColType::Int16, "{}::int8"),
        "integer" => same(ColType::Int32, "{}::int8"),
        "bigint" | "oid" => same(ColType::Int64, "{}::int8"),
        // A float4 compared with a float8 constant rarely matches.
        "real" => opaque(ColType::Float32, "{}::float8"),
        "double precision" => Mapping { key: None, ..same(ColType::Float64, "{}") },
        "numeric" => match type_args(&native)[..] {
            [p, s] if (1..=76).contains(&p) && (0..=p).contains(&s) => same(ColType::Decimal(p as u8, s as i8), "{}::text"),
            // Trevo rounds these, so the database has to compare the rounded value.
            _ => Mapping::new(WIDE_DECIMAL, &format!("{X}::text"), Filter::Expr(format!("round({X}, 20)")), None),
        },
        "date" => same(ColType::Date, "({} - DATE '1970-01-01')::int8"),
        "timestamp" | "timestamp without time zone" | "timestamp with time zone" => {
            same(if with_zone { ColType::TimestampTz } else { ColType::Timestamp }, "(extract(epoch from {}) * 1000000)::int8")
        }
        "time" | "time without time zone" if !with_zone => opaque(ColType::Time, "(extract(epoch from {}) * 1000000)::int8"),
        "bytea" => opaque(ColType::Binary, "{}"),
        "text" | "character varying" | "name" if exact => same(ColType::Text, "{}::text"),
        "text" | "character varying" | "character" | "name" | "citext" => {
            Mapping { key: None, ..same(ColType::Text, "{}::text") }
        }
        "uuid" => Mapping { filter: Filter::Uuid(X.into()), ..same(ColType::Text, "{}::text") },
        _ => opaque(ColType::Text, "{}::text"),
    };
    Column { name, real: None, native, nullable, pk, map }
}

const TABLES: &str = "
select n.nspname::text, c.relname::text, c.relkind in ('v', 'm'), c.reltuples::float8, a.attname::text,
       case when t.typtype = 'd' then format_type(t.typbasetype, t.typtypmod)
            else format_type(a.atttypid, a.atttypmod) end,
       not a.attnotnull,
       array_position(string_to_array(i.indkey::text, ' '), a.attnum::text)::int,
       -- Through JSON because the column only exists since PostgreSQL 12.
       coalesce((select (to_jsonb(l) ->> 'collisdeterministic')::bool from pg_collation l where l.oid = a.attcollation), true)
from pg_class c
join pg_namespace n on n.oid = c.relnamespace
join pg_attribute a on a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped
join pg_type t on t.oid = a.atttypid
left join pg_index i on i.indrelid = c.oid and i.indisprimary
where c.relkind in ('r', 'p', 'v', 'm', 'f')
  and n.nspname not in ('pg_catalog', 'information_schema') and n.nspname !~ '^pg_(toast|temp)'
  and has_schema_privilege(n.oid, 'USAGE') and has_any_column_privilege(c.oid, 'SELECT')
order by 1, 2, a.attnum";

#[async_trait]
impl Source for Postgres {
    fn dialect(&self) -> Dialect {
        Q
    }

    fn product(&self) -> String {
        "PostgreSQL".into()
    }

    fn default_schema(&self) -> String {
        "public".into()
    }

    async fn tables(&self) -> Result<Vec<Table>, String> {
        let mut conn = self.connect().await?;
        let rows = sqlx::query(TABLES).persistent(false).fetch_all(&mut conn).await.map_err(sql_error)?;
        let _ = conn.close().await;
        let mut tables = vec![];
        for r in rows {
            let estimate: f64 = r.get(3);
            let pk: Option<i32> = r.get(7);
            let col = column(r.get(4), r.get(5), r.get(6), pk.map(|p| p as u16), r.get(8));
            // -1: never analyzed.
            let estimate = (estimate >= 0.0).then_some(estimate as u64);
            group(&mut tables, r.get(0), r.get(1), r.get(2), estimate, col);
        }
        Ok(tables)
    }

    async fn describe(&self, sql: &str) -> Result<Vec<Column>, String> {
        let mut conn = self.connect().await?;
        let found: Vec<(String, u32)> = {
            let statement = conn.prepare(sql).await.map_err(sql_error)?;
            let columns = statement.columns().iter();
            columns.map(|c| (c.name().to_string(), c.type_info().oid().map_or(25, |o| o.0))).collect()
        };
        let mut columns = vec![];
        for (name, oid) in found {
            let native = sqlx::query_scalar("select format_type($1::int8::oid, null)")
                .bind(oid as i64)
                .fetch_one(&mut conn)
                .await
                .map_err(sql_error)?;
            columns.push(column(name, native, true, None, false));
        }
        let _ = conn.close().await;
        Ok(columns)
    }

    async fn estimate(&self, sql: &str) -> Option<u64> {
        let mut conn = self.connect().await.ok()?;
        let plan: String = sqlx::query_scalar(&format!("EXPLAIN {sql}")).persistent(false).fetch_one(&mut conn).await.ok()?;
        let _ = conn.close().await;
        // Seq Scan on orders  (cost=0.00..18.50 rows=850 width=64)
        plan.split(" rows=").nth(1)?.split(' ').next()?.parse().ok()
    }

    async fn distinct(&self, table: &Table) -> BTreeMap<String, u64> {
        let sql = "select s.attname::text, (case when s.n_distinct < 0 then -s.n_distinct * greatest(c.reltuples, 0) else s.n_distinct end)::float8
                   from pg_stats s join pg_namespace n on n.nspname = s.schemaname
                   join pg_class c on c.relnamespace = n.oid and c.relname = s.tablename where s.schemaname = $1 and s.tablename = $2";
        let Ok(mut conn) = self.connect().await else { return BTreeMap::new() };
        let query = sqlx::query(sql).persistent(false).bind(&table.schema).bind(&table.name);
        let rows = query.fetch_all(&mut conn).await.unwrap_or_default();
        let _ = conn.close().await;
        rows.iter().map(|r| (r.get(0), r.get::<f64, _>(1) as u64)).filter(|(_, n)| *n > 0).collect()
    }

    async fn begin(&self) -> Result<Box<dyn Writer>, String> {
        let mut conn = connecting(PgConnection::connect_with(&self.options)).await?;
        conn.execute("BEGIN").await.map_err(sql_error)?;
        Ok(Box::new(Transaction::simple(conn)))
    }

    async fn join(&self, id: &str) -> Result<Box<dyn Writer>, String> {
        let mut conn = connecting(PgConnection::connect_with(&self.options)).await?;
        conn.execute("BEGIN").await.map_err(sql_error)?;
        let ends = Ends {
            commit: "COMMIT".into(),
            rollback: "ROLLBACK".into(),
            prepare: format!("PREPARE TRANSACTION '{id}'"),
            save: format!("COMMIT PREPARED '{id}'"),
            undo: format!("ROLLBACK PREPARED '{id}'"),
        };
        Ok(Box::new(Transaction { conn, ends }))
    }

    async fn place(&self) -> Result<String, String> {
        let mut conn = connecting(PgConnection::connect_with(&self.options)).await?;
        let row = sqlx::query("select current_setting('max_prepared_transactions')::int, current_database()::text")
            .persistent(false)
            .fetch_one(&mut conn)
            .await
            .map_err(sql_error)?;
        if row.get::<i32, _>(0) == 0 {
            return Err("this PostgreSQL has max_prepared_transactions = 0, which is how it comes; \
                 its administrator has to set it to the number of connections, such as 100, and restart it"
                .into());
        }
        let database: String = row.get(1);
        // The same server at another address is the same place.
        let server = "select system_identifier::text from pg_control_system()";
        let server = sqlx::query_scalar(server).persistent(false).fetch_one(&mut conn).await;
        let server = server.unwrap_or_else(|_| format!("{}:{}", self.options.get_host(), self.options.get_port()));
        let _ = conn.close().await;
        Ok(format!("{database} of the PostgreSQL {server}"))
    }

    async fn finish(&self, id: &str, save: bool) -> Result<bool, String> {
        let mut conn = connecting(PgConnection::connect_with(&self.options)).await?;
        let sql = format!("{} PREPARED '{id}'", if save { "COMMIT" } else { "ROLLBACK" });
        let done = conn.execute(sql.as_str()).await;
        let _ = conn.close().await;
        match done {
            Ok(_) => Ok(true),
            // undefined_object
            Err(e) if code(&e) == "42704" => Ok(false),
            Err(e) => Err(sql_error(e)),
        }
    }

    async fn stream(&self, sql: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        let reader = self.reuse(None).await?;
        self.whole(reader, sql, columns, &out).await
    }

    async fn stream_table(
        &self,
        table: &Table,
        request: &str,
        filtered: bool,
        columns: &[Column],
        out: Batches,
    ) -> Result<(), String> {
        if table.rows.is_none_or(|n| n < MANY) || self.no_copy.load(Ordering::Relaxed) {
            return self.stream(request, columns, out).await;
        }
        let mut reader = self.reuse(None).await?;
        match reader.divide(table, request).await {
            Ok(Some((snapshot, pages))) => {
                match self.parts(reader, &snapshot, pages, (request, filtered), columns, &out).await? {
                    true => Ok(()),
                    false => self.stream(request, columns, out).await,
                }
            }
            Ok(None) => self.whole(reader, request, columns, &out).await,
            // The transaction can't go on, but this was only to go faster.
            Err(_) => {
                drop(reader);
                self.stream(request, columns, out).await
            }
        }
    }
}

/// From how many rows it is worth reading a table in parts.
const MANY: u64 = 100_000;
/// How many read it at the same time.
const READERS: usize = 4;
/// The least that a part has: 8 MB, with the usual size of a page.
const PART: u64 = 1024;

/// A connection inside a read-only transaction, and the number of its process.
struct Reader {
    conn: PgConnection,
    pid: i32,
}

impl Reader {
    /// How many pages the table has, if it can be read in parts, and the name of what this
    /// transaction sees, for others to see the same.
    async fn divide(&mut self, table: &Table, request: &str) -> sqlx::Result<Option<(String, u64)>> {
        let text = |t: &str| format!("'{}'", t.replace('\'', "''"));
        // PostgreSQL finds a range of pages by itself since the version 14. With security by
        // row, it might read the whole table for each part.
        let pages = format!(
            "SELECT pg_relation_size(c.oid) / current_setting('block_size')::int8 FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_am a ON a.oid = c.relam \
             WHERE n.nspname = {} AND c.relname = {} AND a.amname = 'heap' AND NOT c.relrowsecurity \
             AND current_setting('server_version_num')::int >= 140000",
            text(&table.schema),
            text(&table.name)
        );
        // The statements go together, to not wait for the network twice.
        let rows = self.conn.fetch_all(format!("{pages}; EXPLAIN (FORMAT JSON) {request}").as_str()).await?;
        let [pages, plan] = &rows[..] else { return Ok(None) };
        let pages = pages.try_get_unchecked::<&str, _>(0)?.parse().unwrap_or(0);
        let plan: serde_json::Value = serde_json::from_str(plan.try_get_unchecked(0)?).unwrap_or_default();
        let mut plan = &plan[0]["Plan"];
        if plan["Node Type"] == "Gather" {
            plan = &plan["Plans"][0];
        }
        // Another plan is one that knows how to find few rows, or a table made of others.
        let all = plan["Node Type"] == "Seq Scan" && plan["Relation Name"] == table.name.as_str();
        if !all || pages < 2 * PART || plan["Plan Rows"].as_f64().is_none_or(|n| n < MANY as f64) {
            return Ok(None);
        }
        let snapshot = self.conn.fetch_one("SELECT pg_export_snapshot()").await?.try_get(0)?;
        Ok(Some((snapshot, pages)))
    }
}

enum Copy {
    /// Whether the receiver took everything.
    Done(bool),
    /// The server didn't start. Nothing was read.
    Refused(sqlx::Error),
}

impl Postgres {
    /// Every row, through one connection.
    async fn whole(&self, mut reader: Reader, sql: &str, columns: &[Column], out: &Batches) -> Result<(), String> {
        let mut refused = false;
        if !self.no_copy.load(Ordering::Relaxed) {
            let guard = self.guard(&reader);
            match copy(&mut reader, sql, columns, out).await {
                Ok(Copy::Done(all)) => {
                    if all {
                        guard.finished();
                        self.release(reader.conn);
                    }
                    return Ok(());
                }
                Err(e) => {
                    // The server already knows, or the connection is gone.
                    guard.finished();
                    return Err(e);
                }
                Ok(Copy::Refused(_)) => guard.finished(),
            }
            refused = true;
            reader = self.reuse(None).await?;
        }
        let guard = self.guard(&reader);
        // If the query is what is wrong, this gives the reason.
        let done = pump(sqlx::query(sql).persistent(false).fetch(&mut reader.conn), columns, out).await;
        if done != Ok(false) {
            guard.finished();
        }
        if done? {
            self.release(reader.conn);
        }
        if refused {
            self.no_copy.store(true, Ordering::Relaxed);
        }
        Ok(())
    }

    /// The table in parts, through a few connections that see the same moment of it.
    /// `Ok(false)` when the server refused to copy and nothing was read.
    async fn parts(
        &self,
        first: Reader,
        snapshot: &str,
        pages: u64,
        (request, filtered): (&str, bool),
        columns: &[Column],
        out: &Batches,
    ) -> Result<bool, String> {
        // Each one takes another part when it ends. None waits long for the last.
        let size = PART.max(pages / 64);
        let more = if filtered { "AND" } else { "WHERE" };
        let part = move |from: u64| match from + size < pages {
            true => format!("{more} ctid >= '({from},0)'::tid AND ctid < '({},0)'::tid", from + size),
            // The table may have grown.
            false => format!("{more} ctid >= '({from},0)'::tid"),
        };
        let parts: Vec<String> = (0..pages).step_by(size as usize).map(|from| format!("{request} {}", part(from))).collect();
        let work = Arc::new((parts, AtomicUsize::new(0), AtomicBool::new(false)));
        let columns: Arc<[Column]> = columns.into();
        // Dropping them stops all.
        let mut readers = tokio::task::JoinSet::new();
        let mut first = Some(first);
        for _ in 0..READERS.min(work.0.len()) {
            let (source, work, columns, out) = (self.clone(), work.clone(), columns.clone(), out.clone());
            let (reader, snapshot) = (first.take(), snapshot.to_string());
            readers.spawn(async move {
                let mut reader = match reader {
                    Some(reader) => reader,
                    // Without room for one more connection, the others do its work.
                    None => match source.reuse(Some(&snapshot)).await {
                        Ok(reader) => reader,
                        Err(_) => return Ok(None),
                    },
                };
                let guard = source.guard(&reader);
                while let Some(sql) = work.0.get(work.1.fetch_add(1, Ordering::Relaxed)) {
                    let error = match copy(&mut reader, sql, &columns, &out).await {
                        Ok(Copy::Done(true)) => {
                            work.2.store(true, Ordering::Relaxed);
                            continue;
                        }
                        Ok(Copy::Done(false)) => return Ok(None),
                        Ok(Copy::Refused(e)) => {
                            guard.finished();
                            return Ok(Some(sql_error(e)));
                        }
                        Err(e) => e,
                    };
                    guard.finished();
                    return Err(error);
                }
                guard.finished();
                source.release(reader.conn);
                Ok::<_, String>(None)
            });
        }
        let mut refused = None;
        while let Some(done) = readers.join_next().await {
            refused = done.map_err(|e| e.to_string())??.or(refused);
        }
        match refused {
            Some(e) if work.2.load(Ordering::Relaxed) => Err(e),
            refused => Ok(refused.is_none()),
        }
    }

    /// Asks the server to stop what the connection is doing, unless it is told that it finished.
    fn guard(&self, reader: &Reader) -> StopOnDrop<impl std::future::Future<Output = ()> + Send + 'static> {
        let (options, pid) = (self.options.clone(), reader.pid);
        StopOnDrop(Some(async move {
            if let Ok(mut other) = PgConnection::connect_with(&options).await {
                let _ = sqlx::query("select pg_cancel_backend($1)").bind(pid).execute(&mut other).await;
                let _ = other.close().await;
            }
        }))
    }
}

async fn copy(reader: &mut Reader, sql: &str, columns: &[Column], out: &Batches) -> Result<Copy, String> {
    match reader.conn.copy_out_raw(&format!("COPY ({sql}) TO STDOUT (FORMAT binary)")).await {
        Ok(parts) => copied::pump(parts, columns, out).await.map(Copy::Done),
        Err(e @ sqlx::Error::Io(_)) => Err(sql_error(e)),
        Err(e) => Ok(Copy::Refused(e)),
    }
}
