use std::str::FromStr;

use async_trait::async_trait;
use sqlx::mysql::{MySqlConnectOptions, MySqlConnection, MySqlRow};
use sqlx::{Column as _, Connection, Executor, Row, Statement, TypeInfo};

use super::*;
use crate::types::{ColType, Filter};

#[derive(Debug)]
pub struct Mysql {
    options: MySqlConnectOptions,
}

cells!(MySqlRow);

const Q: Dialect = Dialect::Mysql;

impl Mysql {
    pub fn new(url: &str) -> Result<Self, String> {
        let url = match url.strip_prefix("mariadb://") {
            Some(rest) => format!("mysql://{rest}"),
            None => url.to_string(),
        };
        Ok(Self { options: MySqlConnectOptions::from_str(&url).map_err(sql_error)? })
    }

    /// A connection inside a read-only transaction. sqlx already sets the time zone to UTC.
    async fn connect(&self) -> Result<MySqlConnection, String> {
        let mut conn = connecting(MySqlConnection::connect_with(&self.options)).await?;
        conn.execute("START TRANSACTION READ ONLY").await.map_err(sql_error)?;
        Ok(conn)
    }
}

fn column(name: String, native: String, nullable: bool, pk: Option<u16>) -> Column {
    let q = Q.quote(&name);
    let lower = native.to_lowercase();
    let base = lower.split(['(', ' ']).next().unwrap_or_default();
    let unsigned = lower.contains("unsigned");
    let int = format!("CAST({q} AS SIGNED)");
    let text = format!("CONVERT({q} USING utf8mb4)");
    let expr = Filter::Expr(q.clone());
    let mut null_filter = true;
    let (ty, select, filter) = match base {
        // tinyint(1) is only a boolean by convention: it holds up to 127.
        "tinyint" | "boolean" => (ColType::Int16, int, expr),
        "smallint" if !unsigned => (ColType::Int16, int, expr),
        "smallint" | "mediumint" | "year" => (ColType::Int32, int, expr),
        "int" | "integer" if !unsigned => (ColType::Int32, int, expr),
        "int" | "integer" => (ColType::Int64, int, expr),
        "bigint" if !unsigned => (ColType::Int64, int, expr),
        "bigint" => (ColType::Decimal(20, 0), text, expr),
        "decimal" | "numeric" => match type_args(&lower)[..] {
            [p, s] => (ColType::Decimal(p as u8, s as i8), text, expr),
            // Result of a query, where the server's limits are all that is known.
            _ => (ColType::Decimal(65, 30), text, expr),
        },
        "float" => (ColType::Float32, format!("({q} + 0e0)"), Filter::No),
        "double" | "real" => (ColType::Float64, format!("({q} + 0e0)"), expr),
        "bit" if type_args(&lower) == [1] => (ColType::Bool, int, Filter::No),
        "bit" => (ColType::Decimal(20, 0), format!("CONVERT(CAST({q} AS UNSIGNED) USING utf8mb4)"), Filter::No),
        // '0000-00-00' has no place in a calendar and arrives as NULL.
        "date" => {
            null_filter = false;
            (ColType::Date, format!("DATEDIFF({q}, '1970-01-01')"), expr)
        }
        "datetime" | "timestamp" => {
            null_filter = false;
            let ty = if base == "datetime" { ColType::Timestamp } else { ColType::TimestampTz };
            (ty, format!("TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', {q})"), expr)
        }
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "geometry" | "point" | "linestring"
        | "polygon" | "multipoint" | "multilinestring" | "multipolygon" | "geomcollection" | "geometrycollection" => {
            (ColType::Binary, q.clone(), Filter::No)
        }
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" => (ColType::Text, text, expr),
        // time goes from -838h to 838h, so it is not a time of day.
        _ => (ColType::Text, text, Filter::No),
    };
    Column { name, ty, native, nullable, pk, select, filter, null_filter }
}

const TABLES: &str = "
select c.table_schema, c.table_name, t.table_type, cast(t.table_rows as signed), c.column_name, c.column_type,
       c.is_nullable, cast(k.seq_in_index as signed)
from information_schema.columns c
join information_schema.tables t on t.table_schema = c.table_schema and t.table_name = c.table_name
left join information_schema.statistics k on k.table_schema = c.table_schema and k.table_name = c.table_name
  and k.column_name = c.column_name and k.index_name = 'PRIMARY'
where c.table_schema not in ('information_schema', 'mysql', 'performance_schema', 'sys')
order by c.table_schema, c.table_name, c.ordinal_position";

#[async_trait]
impl Source for Mysql {
    fn dialect(&self) -> Dialect {
        Q
    }

    fn default_schema(&self) -> String {
        self.options.get_database().unwrap_or_default().to_string()
    }

    async fn tables(&self) -> Result<Vec<Table>, String> {
        let mut conn = self.connect().await?;
        let rows = sqlx::query(TABLES).persistent(false).fetch_all(&mut conn).await.map_err(sql_error)?;
        let _ = conn.close().await;
        let mut tables = vec![];
        for r in rows {
            // Unchecked: MySQL 8 reports some of these texts as binary.
            let text = |i: usize| r.try_get_unchecked::<String, _>(i).map_err(|e| e.to_string());
            let int = |i: usize| r.try_get_unchecked::<Option<i64>, _>(i).map_err(|e| e.to_string());
            let col = column(text(4)?, text(5)?, text(6)? == "YES", int(7)?.map(|p| p as u16));
            group(&mut tables, &text(0)?, &text(1)?, text(2)?.contains("VIEW"), int(3)?.map(|n| n as u64), col);
        }
        Ok(tables)
    }

    async fn describe(&self, sql: &str) -> Result<Vec<Column>, String> {
        let mut conn = self.connect().await?;
        let columns = {
            let statement = conn.prepare(sql).await.map_err(sql_error)?;
            let columns = statement.columns().iter();
            columns.map(|c| column(c.name().into(), c.type_info().name().into(), true, None)).collect()
        };
        let _ = conn.close().await;
        Ok(columns)
    }

    async fn stream(&self, sql: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        let mut conn = self.connect().await?;
        let id: i64 =
            sqlx::query_scalar("select cast(connection_id() as signed)").fetch_one(&mut conn).await.map_err(sql_error)?;
        let options = self.options.clone();
        let guard = StopOnDrop(Some(async move {
            if let Ok(mut other) = MySqlConnection::connect_with(&options).await {
                let _ = other.execute(format!("KILL {id}").as_str()).await;
                let _ = other.close().await;
            }
        }));
        let done = match pump(sqlx::query(sql).persistent(false).fetch(&mut conn), columns, &out).await {
            Ok(done) => done,
            Err(e) => {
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
