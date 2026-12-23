use std::collections::BTreeMap;
use std::str::FromStr;

use async_trait::async_trait;
use sqlx::mysql::{MySqlConnectOptions, MySqlConnection, MySqlRow};
use sqlx::{Column as _, Connection, Executor, Row, Statement, TypeInfo};

use super::idle::{Idle, ANSWER};
use super::*;

#[derive(Debug)]
pub struct Mysql {
    options: MySqlConnectOptions,
    idle: Arc<Idle<MySqlConnection>>,
}

cells!(MySqlRow);

transaction!(MySqlConnection);

const Q: Dialect = Dialect::Mysql;

const BEGIN: &str = "START TRANSACTION READ ONLY";
/// The number of the connection, and the settings that change what a query gives.
const ABOUT: &str = "SELECT CONCAT(CONNECTION_ID()), CONCAT_WS('|', @@sql_mode, @@time_zone, @@character_set_connection, \
     @@collation_connection, @@character_set_results, @@group_concat_max_len, @@div_precision_increment, @@sql_select_limit)";

impl Mysql {
    pub fn new(url: &str) -> Result<Self, String> {
        let url = match url.strip_prefix("mariadb://") {
            Some(rest) => format!("mysql://{rest}"),
            None => url.to_string(),
        };
        Ok(Self { options: MySqlConnectOptions::from_str(&url).map_err(sql_error)?, idle: Arc::default() })
    }

    /// A connection inside a read-only transaction. sqlx already sets the time zone to UTC.
    async fn connect(&self) -> Result<MySqlConnection, String> {
        let mut conn = connecting(MySqlConnection::connect_with(&self.options)).await?;
        conn.execute(BEGIN).await.map_err(sql_error)?;
        Ok(conn)
    }

    /// The same, maybe with a connection that was waiting, and what `ABOUT` says of it.
    async fn reuse(&self) -> Result<(MySqlConnection, i64, String), String> {
        let about = |row: MySqlRow| -> Result<(i64, String), String> {
            let id: String = row.try_get_unchecked(0).map_err(sql_error)?;
            Ok((id.parse().map_err(|_| "the server gave no connection_id()")?, row.try_get_unchecked(1).map_err(sql_error)?))
        };
        if let Some(mut conn) = self.idle.take() {
            let both = format!("{BEGIN}; {ABOUT}");
            if let Ok(Ok(row)) = tokio::time::timeout(ANSWER, conn.fetch_one(both.as_str())).await {
                let (id, settings) = about(row)?;
                return Ok((conn, id, settings));
            }
            self.idle.forget();
        }
        let mut conn = self.connect().await?;
        let (id, settings) = about(conn.fetch_one(ABOUT).await.map_err(sql_error)?)?;
        Ok((conn, id, settings))
    }

    /// Ends the transaction now, and keeps the connection if nothing of the query is left in it.
    fn release(&self, mut conn: MySqlConnection, sql: &str, settings: String) {
        // Variables of the user, and the number that last_insert_id(n) keeps, can't be cleaned.
        let traces = sql.contains('@') || sql.to_lowercase().contains("last_insert_id");
        let idle = self.idle.clone();
        tokio::spawn(async move {
            let clean = async {
                conn.execute("ROLLBACK").await?;
                conn.execute("DO RELEASE_ALL_LOCKS()").await?;
                let row = conn.fetch_one(ABOUT).await?;
                // A function of the user may change them.
                Ok::<_, sqlx::Error>(row.try_get_unchecked::<String, _>(1)? == settings)
            };
            match tokio::time::timeout(ANSWER, clean).await {
                Ok(Ok(true)) if !traces => idle.keep(conn),
                _ => drop(conn.close().await),
            }
        });
    }
}

fn column(name: String, native: String, nullable: bool, pk: Option<u16>) -> Column {
    let lower = native.to_lowercase();
    let base = lower.split(['(', ' ']).next().unwrap_or_default();
    let unsigned = lower.contains("unsigned");
    let int = &format!("CAST({X} AS SIGNED)");
    let text = &format!("CONVERT({X} USING utf8mb4)");
    let same = |ty, select: &str| Mapping::new(ty, select, Filter::Expr(X.into()), Key::plain());
    let map = match base {
        // tinyint(1) is only a boolean by convention: it holds up to 127.
        "tinyint" | "boolean" => same(ColType::Int16, int),
        "smallint" if !unsigned => same(ColType::Int16, int),
        "smallint" | "mediumint" | "year" => same(ColType::Int32, int),
        "int" | "integer" if !unsigned => same(ColType::Int32, int),
        "int" | "integer" => same(ColType::Int64, int),
        "bigint" if !unsigned => same(ColType::Int64, int),
        "bigint" => same(ColType::Decimal(20, 0), text),
        "decimal" | "numeric" => match type_args(&lower)[..] {
            [p, s] => same(ColType::Decimal(p as u8, s as i8), text),
            // Result of a query, where the server's limits are all that is known.
            _ => same(ColType::Decimal(65, 30), text),
        },
        "float" => Mapping::opaque(ColType::Float32, &format!("({X} + 0e0)")),
        "double" | "real" => Mapping { key: None, ..same(ColType::Float64, &format!("({X} + 0e0)")) },
        "bit" if type_args(&lower) == [1] => Mapping::opaque(ColType::Bool, int),
        "bit" => Mapping::opaque(ColType::Decimal(20, 0), &format!("CONVERT(CAST({X} AS UNSIGNED) USING utf8mb4)")),
        // '0000-00-00' has no place in a calendar and arrives as NULL.
        "date" => {
            let map = same(ColType::Date, &format!("DATEDIFF({X}, '1970-01-01')"));
            Mapping { null_filter: false, key: None, ..map }
        }
        "datetime" | "timestamp" => {
            let ty = if base == "datetime" { ColType::Timestamp } else { ColType::TimestampTz };
            let map = same(ty, &format!("TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', {X})"));
            Mapping { null_filter: false, key: None, ..map }
        }
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "geometry" | "point" | "linestring"
        | "polygon" | "multipoint" | "multilinestring" | "multipolygon" | "geomcollection" | "geometrycollection" => {
            Mapping::opaque(ColType::Binary, X)
        }
        // Collations ignore case and accents, so only the bytes tell texts apart.
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" => {
            let key = Key { expr: format!("CAST({text} AS BINARY)"), back: text.clone() };
            Mapping::new(ColType::Text, text, Filter::Expr(X.into()), Some(key))
        }
        // time goes from -838h to 838h, so it is not a time of day.
        _ => Mapping::opaque(ColType::Text, text),
    };
    Column { name, real: None, native, nullable, pk, map }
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

    fn product(&self) -> String {
        "MySQL".into()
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

    async fn estimate(&self, sql: &str) -> Option<u64> {
        // Only the steps of a join are known, not what an aggregation gives.
        if sql.contains(" GROUP BY ") || sql.contains(" LIMIT ") {
            return None;
        }
        let mut conn = self.connect().await.ok()?;
        let steps = sqlx::query(&format!("EXPLAIN {sql}")).persistent(false).fetch_all(&mut conn).await.ok()?;
        let _ = conn.close().await;
        let mut total = 1.0;
        for step in &steps {
            let rows = step
                .try_get::<Option<u64>, _>("rows")
                .or_else(|_| step.try_get::<Option<i64>, _>("rows").map(|r| r.map(|r| r as u64)));
            // Without tables, or without matches.
            let Some(rows) = rows.ok()? else { continue };
            // MariaDB doesn't tell this.
            let kept = step.try_get::<Option<f64>, _>("filtered").ok().flatten().unwrap_or(100.0);
            total *= rows as f64 * kept / 100.0;
        }
        Some(total.ceil() as u64)
    }

    async fn distinct(&self, table: &Table) -> BTreeMap<String, u64> {
        // Only the columns that start an index.
        let sql = "select convert(column_name using utf8mb4), cast(max(cardinality) as signed) from information_schema.statistics
                   where table_schema = ? and table_name = ? and seq_in_index = 1 and cardinality > 0 group by column_name";
        let Ok(mut conn) = self.connect().await else { return BTreeMap::new() };
        let query = sqlx::query(sql).persistent(false).bind(&table.schema).bind(&table.name);
        let rows = query.fetch_all(&mut conn).await.unwrap_or_default();
        let _ = conn.close().await;
        rows.iter().filter_map(|r| Some((r.try_get(0).ok()?, r.try_get::<i64, _>(1).ok()? as u64))).collect()
    }

    async fn begin(&self) -> Result<Box<dyn Writer>, String> {
        let mut conn = connecting(MySqlConnection::connect_with(&self.options)).await?;
        conn.execute("START TRANSACTION").await.map_err(sql_error)?;
        Ok(Box::new(Transaction(conn)))
    }

    async fn stream(&self, sql: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        let (mut conn, id, settings) = self.reuse().await?;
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
            self.release(conn, sql, settings);
        }
        Ok(())
    }
}
