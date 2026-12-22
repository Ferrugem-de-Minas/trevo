use std::str::FromStr;

use async_trait::async_trait;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgRow};
use sqlx::{Column as _, Connection, Executor, Row, Statement};

use super::*;
use crate::types::{ColType, Filter, WIDE_DECIMAL};

#[derive(Debug)]
pub struct Postgres {
    options: PgConnectOptions,
}

cells!(PgRow);

const Q: Dialect = Dialect::Postgres;

impl Postgres {
    pub fn new(url: &str) -> Result<Self, String> {
        let options = PgConnectOptions::from_str(url).map_err(sql_error)?.application_name("trevo");
        Ok(Self { options })
    }

    /// A connection inside a read-only transaction.
    async fn connect(&self) -> Result<PgConnection, String> {
        let mut conn = connecting(PgConnection::connect_with(&self.options)).await?;
        conn.execute("BEGIN TRANSACTION READ ONLY").await.map_err(sql_error)?;
        Ok(conn)
    }
}

fn column(name: String, native: String, nullable: bool, pk: Option<u16>) -> Column {
    let q = Q.quote(&name);
    let base = native.split('(').next().unwrap_or_default().trim_end();
    let with_zone = native.ends_with("with time zone");
    let expr = Filter::Expr(q.clone());
    let (ty, select, filter) = match base {
        "boolean" => (ColType::Bool, format!("{q}::int::int8"), expr),
        "smallint" => (ColType::Int16, format!("{q}::int8"), expr),
        "integer" => (ColType::Int32, format!("{q}::int8"), expr),
        "bigint" | "oid" => (ColType::Int64, format!("{q}::int8"), expr),
        // A float4 compared with a float8 constant rarely matches.
        "real" => (ColType::Float32, format!("{q}::float8"), Filter::No),
        "double precision" => (ColType::Float64, q.clone(), expr),
        "numeric" => {
            let args = type_args(&native);
            match args[..] {
                [p, s] if (1..=76).contains(&p) && (0..=p).contains(&s) => {
                    (ColType::Decimal(p as u8, s as i8), format!("{q}::text"), expr)
                }
                // Trevo rounds these, so the database has to compare the rounded value.
                _ => (WIDE_DECIMAL, format!("{q}::text"), Filter::Expr(format!("round({q}, 20)"))),
            }
        }
        "date" => (ColType::Date, format!("({q} - DATE '1970-01-01')::int8"), expr),
        "timestamp" | "timestamp without time zone" | "timestamp with time zone" => {
            let ty = if with_zone { ColType::TimestampTz } else { ColType::Timestamp };
            (ty, format!("(extract(epoch from {q}) * 1000000)::int8"), expr)
        }
        "time" | "time without time zone" if !with_zone => {
            (ColType::Time, format!("(extract(epoch from {q}) * 1000000)::int8"), Filter::No)
        }
        "bytea" => (ColType::Binary, q.clone(), Filter::No),
        "text" | "character varying" | "character" | "name" | "citext" => (ColType::Text, format!("{q}::text"), expr),
        "uuid" => (ColType::Text, format!("{q}::text"), Filter::Uuid(q.clone())),
        _ => (ColType::Text, format!("{q}::text"), Filter::No),
    };
    Column { name, ty, native, nullable, pk, select, filter, null_filter: true }
}

const TABLES: &str = "
select n.nspname::text, c.relname::text, c.relkind in ('v', 'm'), c.reltuples::float8, a.attname::text,
       case when t.typtype = 'd' then format_type(t.typbasetype, t.typtypmod)
            else format_type(a.atttypid, a.atttypmod) end,
       not a.attnotnull,
       array_position(string_to_array(i.indkey::text, ' '), a.attnum::text)::int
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
            let col = column(r.get(4), r.get(5), r.get(6), pk.map(|p| p as u16));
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
            columns.push(column(name, native, true, None));
        }
        let _ = conn.close().await;
        Ok(columns)
    }

    async fn stream(&self, sql: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        let mut conn = self.connect().await?;
        let pid: i32 = sqlx::query_scalar("select pg_backend_pid()").fetch_one(&mut conn).await.map_err(sql_error)?;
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
            let _ = conn.close().await;
        }
        Ok(())
    }
}
