use std::collections::BTreeMap;
use std::str::FromStr;

use async_trait::async_trait;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgRow};
use sqlx::{Column as _, Connection, Executor, Row, Statement};

use super::idle::{Idle, ANSWER};
use super::*;

#[derive(Debug)]
pub struct Postgres {
    options: PgConnectOptions,
    idle: Arc<Idle<PgConnection>>,
}

cells!(PgRow);

transaction!(PgConnection);

const Q: Dialect = Dialect::Postgres;

const BEGIN: &str = "BEGIN TRANSACTION READ ONLY";
const PROCESS: &str = "SELECT pg_backend_pid()";

impl Postgres {
    pub fn new(url: &str) -> Result<Self, String> {
        let options = PgConnectOptions::from_str(url).map_err(sql_error)?.application_name("trevo");
        Ok(Self { options, idle: Arc::default() })
    }

    /// A connection inside a read-only transaction.
    async fn connect(&self) -> Result<PgConnection, String> {
        let mut conn = connecting(PgConnection::connect_with(&self.options)).await?;
        conn.execute(BEGIN).await.map_err(sql_error)?;
        Ok(conn)
    }

    /// The same, maybe with a connection that was waiting, and the number of its process.
    async fn reuse(&self) -> Result<(PgConnection, i32), String> {
        if let Some(mut conn) = self.idle.take() {
            let both = format!("{BEGIN}; {PROCESS}");
            if let Ok(Ok(row)) = tokio::time::timeout(ANSWER, conn.fetch_one(both.as_str())).await {
                return Ok((conn, row.try_get(0).map_err(sql_error)?));
            }
            self.idle.forget();
        }
        let mut conn = self.connect().await?;
        let row = conn.fetch_one(PROCESS).await.map_err(sql_error)?;
        Ok((conn, row.try_get(0).map_err(sql_error)?))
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
        Ok(Box::new(Transaction(conn)))
    }

    async fn stream(&self, sql: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        let (mut conn, pid) = self.reuse().await?;
        let options = self.options.clone();
        let guard = StopOnDrop(Some(async move {
            if let Ok(mut other) = PgConnection::connect_with(&options).await {
                let _ = sqlx::query("select pg_cancel_backend($1)").bind(pid).execute(&mut other).await;
                let _ = other.close().await;
            }
        }));
        let done = match pump(sqlx::query(sql).persistent(false).fetch(&mut conn), columns, &out).await {
            Ok(done) => done,
            Err(e) => {
                // The server already knows, or the connection is gone.
                guard.finished();
                return Err(e);
            }
        };
        if done {
            guard.finished();
            self.release(conn);
        }
        Ok(())
    }
}
