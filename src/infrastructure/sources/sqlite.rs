use std::borrow::Cow;
use std::str::FromStr;

use async_trait::async_trait;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection, SqliteRow};
use sqlx::{Column as _, Connection, Executor, Row, Statement, TypeInfo, ValueRef};

use super::*;

#[derive(Debug)]
pub struct Sqlite {
    options: SqliteConnectOptions,
}

transaction!(SqliteConnection);

const Q: Dialect = Dialect::Sqlite;

impl Sqlite {
    pub fn new(url: &str) -> Result<Self, String> {
        let options = SqliteConnectOptions::from_str(url).map_err(sql_error)?;
        Ok(Self {
            options: options
                .busy_timeout(Duration::from_secs(30))
                .read_only(true)
                .create_if_missing(false)
                .pragma("query_only", "on"),
        })
    }

    async fn connect(&self) -> Result<SqliteConnection, String> {
        connecting(SqliteConnection::connect_with(&self.options)).await
    }
}

fn kind(row: &SqliteRow, i: usize) -> Result<String, String> {
    Ok(row.try_get_raw(i).map_err(|e| e.to_string())?.type_info().name().to_string())
}

fn get<'r, T: sqlx::Decode<'r, sqlx::Sqlite> + sqlx::Type<sqlx::Sqlite>>(
    row: &'r SqliteRow,
    i: usize,
) -> Result<Option<T>, String> {
    row.try_get_unchecked(i).map_err(|e| e.to_string())
}

/// SQLite lets any value into any column. What doesn't match the declared type is
/// an error that says so, never a silent NULL or zero.
impl Cells for SqliteRow {
    fn int(&self, i: usize) -> Result<Option<i64>, String> {
        match kind(self, i)?.as_str() {
            "NULL" => Ok(None),
            "INTEGER" => get(self, i),
            other => Err(mismatch("an integer", other)),
        }
    }
    fn float(&self, i: usize) -> Result<Option<f64>, String> {
        match kind(self, i)?.as_str() {
            "NULL" => Ok(None),
            "INTEGER" => Ok(get::<i64>(self, i)?.map(|v| v as f64)),
            "REAL" => get(self, i),
            other => Err(mismatch("a number", other)),
        }
    }
    fn text(&self, i: usize) -> Result<Option<Cow<'_, str>>, String> {
        Ok(get::<String>(self, i)?.map(Cow::Owned))
    }
    fn bytes(&self, i: usize) -> Result<Option<Cow<'_, [u8]>>, String> {
        Ok(get::<Vec<u8>>(self, i)?.map(Cow::Owned))
    }
}

fn mismatch(expected: &str, found: &str) -> String {
    format!("expected {expected} but SQLite stored {} in this column; convert it with remote()", found.to_lowercase())
}

fn column(name: String, native: String, nullable: bool, pk: Option<u16>) -> Column {
    let upper = native.to_uppercase();
    let has = |words: &[&str]| words.iter().any(|w| upper.contains(w));
    let text = &format!("CAST({X} AS TEXT)");
    // The + makes it an expression, so that sqlx reports the type of the value
    // and not the declared one.
    let raw = &format!("+{X}");
    let comparable = |ty, select: &str| Mapping::new(ty, select, Filter::Expr(X.into()), None);
    // The affinity rules of SQLite, plus booleans; dates stay as the text that is stored.
    let map = if upper.is_empty() || upper == "NULL" {
        Mapping::opaque(ColType::Text, text)
    } else if has(&["BOOL"]) {
        Mapping::new(ColType::Bool, raw, Filter::Expr(format!("({X} <> 0)")), None)
    } else if has(&["INT"]) {
        comparable(ColType::Int64, raw)
    } else if has(&["CHAR", "CLOB", "TEXT"]) {
        comparable(ColType::Text, text)
    } else if has(&["BLOB"]) {
        Mapping::opaque(ColType::Binary, &format!("CAST({X} AS BLOB)"))
    } else if has(&["REAL", "FLOA", "DOUB", "DEC", "NUM"]) {
        comparable(ColType::Float64, raw)
    } else if has(&["DATE", "TIME"]) {
        comparable(ColType::Text, text)
    } else {
        Mapping::opaque(ColType::Text, text)
    };
    Column { name, real: None, native, nullable, pk, map }
}

const TABLES: &str = "
select m.name, m.type = 'view', p.name, p.type, p.\"notnull\" = 0 and p.pk = 0, p.pk
from sqlite_schema m join pragma_table_xinfo(m.name) p
where m.type in ('table', 'view') and m.name not like 'sqlite\\_%' escape '\\' and p.hidden <> 1
order by m.name, p.cid";

#[async_trait]
impl Source for Sqlite {
    fn dialect(&self) -> Dialect {
        Q
    }

    fn product(&self) -> String {
        "SQLite".into()
    }

    fn default_schema(&self) -> String {
        "main".into()
    }

    async fn tables(&self) -> Result<Vec<Table>, String> {
        let mut conn = self.connect().await?;
        let rows = sqlx::query(TABLES).fetch_all(&mut conn).await.map_err(sql_error)?;
        let mut tables = vec![];
        for r in rows {
            let pk: i64 = r.get(5);
            let col = column(r.get(2), r.get(3), r.get(4), (pk > 0).then_some(pk as u16));
            group(&mut tables, "main", r.get(0), r.get(1), None, col);
        }
        Ok(tables)
    }

    async fn describe(&self, sql: &str) -> Result<Vec<Column>, String> {
        let mut conn = self.connect().await?;
        let mut columns: Vec<Column> = {
            let statement = conn.prepare(sql).await.map_err(sql_error)?;
            let columns = statement.columns().iter();
            columns.map(|c| column(c.name().into(), c.type_info().name().into(), true, None)).collect()
        };
        // An expression such as count(*) declares no type, so look at some values.
        if columns.iter().any(|c| c.native == "NULL") {
            let sample = format!("SELECT * FROM ({sql}) LIMIT 100");
            let rows = sqlx::query(&sample).fetch_all(&mut conn).await.map_err(sql_error)?;
            for (i, c) in columns.iter_mut().enumerate().filter(|(_, c)| c.native == "NULL") {
                let kinds = rows.iter().map(|r| kind(r, i)).collect::<Result<Vec<_>, _>>()?;
                let has = |k: &str| kinds.iter().any(|x| x == k);
                let native = match (has("TEXT"), has("BLOB"), has("REAL"), has("INTEGER")) {
                    (false, false, true, _) => "REAL",
                    (false, false, false, true) => "INTEGER",
                    (false, true, false, false) => "BLOB",
                    _ => "TEXT",
                };
                *c = column(c.name.clone(), native.into(), true, None);
                c.map.filter = Filter::No;
            }
        }
        Ok(columns)
    }

    async fn begin(&self) -> Result<Box<dyn Writer>, String> {
        let options = self.options.clone().read_only(false).pragma("query_only", "off");
        let mut conn = connecting(SqliteConnection::connect_with(&options)).await?;
        conn.execute("BEGIN IMMEDIATE").await.map_err(sql_error)?;
        Ok(Box::new(Transaction::simple(conn)))
    }

    async fn stream(&self, sql: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        let mut conn = self.connect().await?;
        pump(sqlx::query(sql).persistent(false).fetch(&mut conn), columns, &out).await?;
        Ok(())
    }

    async fn estimate_rows(&self, table: &Table) -> Option<u64> {
        if table.is_view {
            return None;
        }
        let mut conn = self.connect().await.ok()?;
        // Immediate, unlike count(*). Fails on WITHOUT ROWID tables, which is fine.
        let sql = format!("SELECT max(rowid) FROM {}", Q.quote(&table.name));
        let max: Option<i64> = sqlx::query_scalar(&sql).fetch_one(&mut conn).await.ok()?;
        Some(max.unwrap_or(0).max(0) as u64)
    }
}
