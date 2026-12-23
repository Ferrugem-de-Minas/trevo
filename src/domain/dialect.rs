//! The differences between the SQL of each database.

use super::types::{ColType, Filter, Key, Mapping, X};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    Postgres,
    Mysql,
    Sqlite,
    Clickhouse,
    Oracle,
    SqlServer,
    /// One of those that follow the standard closely.
    Ansi(Ansi),
    /// A database Trevo knows nothing about except what it uses to quote names,
    /// reached through its JDBC driver.
    Unknown(char),
    /// Microsoft Access, through UCanAccess.
    Access,
    /// CQL looks like SQL, but has no joins, subqueries or free conditions. The
    /// JDBC connector writes its queries.
    Cassandra,
    /// Not SQL: MongoDB, Splunk, ServiceNow. Their connectors translate filters themselves.
    Documents,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ansi {
    Db2,
    H2,
    Hsqldb,
    Derby,
    Other,
}

impl Dialect {
    /// How the configuration calls it.
    pub fn name(self) -> &'static str {
        match self {
            Dialect::Postgres => "postgres",
            Dialect::Mysql => "mysql",
            Dialect::Sqlite => "sqlite",
            Dialect::Clickhouse => "clickhouse",
            Dialect::Oracle => "oracle",
            Dialect::SqlServer => "sqlserver",
            Dialect::Ansi(Ansi::Db2) => "db2",
            Dialect::Ansi(Ansi::H2) => "h2",
            Dialect::Ansi(Ansi::Hsqldb) => "hsqldb",
            Dialect::Ansi(Ansi::Derby) => "derby",
            Dialect::Ansi(Ansi::Other) => "ansi",
            Dialect::Unknown(_) => "other",
            Dialect::Access => "access",
            Dialect::Cassandra => "cassandra",
            Dialect::Documents => "documents",
        }
    }

    /// The dialect for the name a JDBC driver gives, or that the user wrote.
    pub fn from_product(name: &str, quote: char) -> Dialect {
        let name = name.to_lowercase();
        let has = |words: &[&str]| words.iter().any(|w| name.contains(w));
        if has(&["access"]) {
            // Its driver names the database that it uses inside, too.
            Dialect::Access
        } else if has(&["oracle"]) {
            Dialect::Oracle
        } else if has(&["sql server", "sqlserver"]) {
            Dialect::SqlServer
        } else if name.starts_with("db2") {
            Dialect::Ansi(Ansi::Db2)
        } else if has(&["hsql"]) {
            Dialect::Ansi(Ansi::Hsqldb)
        } else if has(&["h2"]) {
            Dialect::Ansi(Ansi::H2)
        } else if has(&["derby"]) {
            Dialect::Ansi(Ansi::Derby)
        } else if name.starts_with("ansi") {
            Dialect::Ansi(Ansi::Other)
        } else if has(&["cassandra"]) {
            Dialect::Cassandra
        } else {
            Dialect::Unknown(quote)
        }
    }

    pub fn quote(self, ident: &str) -> String {
        match self {
            Dialect::Mysql | Dialect::Access => format!("`{}`", ident.replace('`', "``")),
            Dialect::Clickhouse => format!("`{}`", ident.replace('\\', "\\\\").replace('`', "\\`")),
            Dialect::Unknown(q) if q != '"' => format!("{q}{}{q}", ident.replace(q, &format!("{q}{q}"))),
            _ => format!("\"{}\"", ident.replace('"', "\"\"")),
        }
    }

    pub fn string(self, value: &str) -> String {
        let doubled = || value.replace('\'', "''");
        match self {
            Dialect::Postgres if value.contains('\\') => format!("E'{}'", doubled().replace('\\', "\\\\")),
            Dialect::Mysql | Dialect::Clickhouse => {
                format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
            }
            Dialect::SqlServer => format!("N'{}'", doubled()),
            _ => format!("'{}'", doubled()),
        }
    }

    /// Text in the form that `Key::expr` has, where equal means the same characters.
    pub fn exact_string(self, value: &str) -> String {
        match self {
            Dialect::Mysql => format!("CAST({} AS BINARY)", self.string(value)),
            _ => self.string(value),
        }
    }

    /// The parts that go right after SELECT and at the end of the query to keep `n` rows.
    pub fn limit(self, n: usize) -> (String, String) {
        match self {
            Dialect::SqlServer => (format!("TOP ({n}) "), String::new()),
            Dialect::Oracle | Dialect::Ansi(_) => (String::new(), format!(" FETCH FIRST {n} ROWS ONLY")),
            // The driver is told to stop instead.
            Dialect::Unknown(_) | Dialect::Access | Dialect::Documents | Dialect::Cassandra => Default::default(),
            _ => (String::new(), format!(" LIMIT {n}")),
        }
    }

    /// What an aggregation gives back: a value that has no declared column.
    pub fn result(self, ty: ColType) -> Option<Mapping> {
        let select = match (self, ty) {
            (Dialect::Postgres, ColType::Int32 | ColType::Int64) => format!("{X}::int8"),
            (Dialect::Postgres, ColType::Float64) => format!("{X}::float8"),
            (Dialect::Postgres, ColType::Decimal(..)) => format!("{X}::text"),
            (Dialect::Mysql, ColType::Int32 | ColType::Int64) => format!("CAST({X} AS SIGNED)"),
            (Dialect::Mysql, ColType::Float64) => format!("({X} + 0e0)"),
            (Dialect::Mysql, ColType::Decimal(..)) => format!("CONVERT({X} USING utf8mb4)"),
            (Dialect::Clickhouse, ColType::Int64) => format!("toInt64({X})"),
            (Dialect::Clickhouse, ColType::Int32) => format!("toInt32({X})"),
            (_, ColType::Int32 | ColType::Int64 | ColType::Float64 | ColType::Decimal(..)) => X.to_string(),
            _ => return None,
        };
        let filter = if ty == ColType::Float64 { Filter::No } else { Filter::Expr(X.into()) };
        let key = if ty == ColType::Float64 { None } else { Key::plain() };
        Some(Mapping::new(ty, &select, filter, key))
    }

    /// An expression as a column of type `ty`: a part of a date, for example, is not always an integer.
    pub fn computed(self, sql: &str, ty: ColType) -> String {
        let name = match (self, ty) {
            (Dialect::Mysql | Dialect::Clickhouse | Dialect::Oracle, _) => return sql.into(),
            (_, ColType::Int32) => "int",
            (_, ColType::Int64) => "bigint",
            _ => return sql.into(),
        };
        format!("CAST({sql} AS {name})")
    }

    /// An aggregate function over `arg`, in a form that gives what Trevo would.
    /// `ty` is the type of the argument.
    pub fn aggregate(self, name: &str, arg: &str, ty: ColType) -> Option<String> {
        let integer = matches!(ty, ColType::Int16 | ColType::Int32 | ColType::Int64);
        // Without rows, ClickHouse gives 0 instead of NULL.
        let or_null = if self == Dialect::Clickhouse { "OrNull" } else { "" };
        match name {
            "min" | "max" => Some(format!("{name}{or_null}({arg})")),
            "sum" => match self {
                // MySQL would silently cut a sum that doesn't fit.
                Dialect::Mysql if ty == ColType::Int64 => None,
                Dialect::SqlServer if integer => Some(format!("sum(CAST({arg} AS bigint))")),
                _ => Some(format!("sum{or_null}({arg})")),
            },
            "avg" if integer || ty == ColType::Float64 => Some(match self {
                Dialect::Postgres => format!("avg({arg})"),
                Dialect::Mysql => format!("avg({arg} + 0e0)"),
                Dialect::Clickhouse => format!("avgOrNull({arg})"),
                Dialect::SqlServer => format!("avg(CAST({arg} AS float))"),
                Dialect::Oracle => format!("avg(CAST({arg} AS binary_double))"),
                _ => format!("avg(CAST({arg} AS double precision))"),
            }),
            _ => None,
        }
    }

    pub fn count_rows(self) -> &'static str {
        match self {
            Dialect::Clickhouse => "toInt64(count())",
            Dialect::SqlServer => "count_big(*)",
            _ => "count(*)",
        }
    }

    pub fn count_filled(self, column: &str) -> String {
        match self {
            Dialect::Clickhouse => format!("toInt64(count({column}))"),
            _ => format!("count({column})"),
        }
    }

    /// Close enough is enough: this is for estimates.
    pub fn count_distinct(self, column: &str) -> String {
        match self {
            Dialect::Clickhouse => format!("toInt64(uniq({column}))"),
            // Otherwise the collation decides, and Ana is the same as ana.
            Dialect::Mysql => format!("count(DISTINCT CAST({column} AS BINARY))"),
            _ => format!("count(DISTINCT {column})"),
        }
    }

    pub fn many_rows_per_insert(self) -> bool {
        !matches!(self, Dialect::Oracle | Dialect::Unknown(_) | Dialect::Access)
    }

    pub fn delete(self, table: &str, condition: &str) -> String {
        match self {
            Dialect::Clickhouse if condition.is_empty() => format!("DELETE FROM {table} WHERE true"),
            _ => format!("DELETE FROM {table}{condition}"),
        }
    }

    pub fn update(self, table: &str, set: &str, condition: &str) -> String {
        match self {
            Dialect::Clickhouse if condition.is_empty() => format!("ALTER TABLE {table} UPDATE {set} WHERE true"),
            Dialect::Clickhouse => format!("ALTER TABLE {table} UPDATE {set}{condition}"),
            _ => format!("UPDATE {table} SET {set}{condition}"),
        }
    }

    pub fn max_list(self) -> usize {
        match self {
            Dialect::Oracle => 1000,
            _ => usize::MAX,
        }
    }

    /// Whether joins and aggregations may run there. SQLite is out because it can
    /// add up a text as zero without complaining.
    pub fn runs_whole_queries(self) -> bool {
        !matches!(self, Dialect::Sqlite | Dialect::Unknown(_) | Dialect::Access | Dialect::Documents | Dialect::Cassandra)
    }

    /// Whether `np()` may put an expression there.
    pub fn takes_expressions(self) -> bool {
        !matches!(self, Dialect::Documents | Dialect::Cassandra)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn products() {
        assert_eq!(Dialect::from_product("Microsoft SQL Server", '['), Dialect::SqlServer);
        assert_eq!(Dialect::from_product("DB2/LINUXX8664", '"'), Dialect::Ansi(Ansi::Db2));
        let access = "UCanAccess driver for Microsoft Access databases using HSQLDB";
        assert_eq!(Dialect::from_product(access, '`'), Dialect::Access);
        assert_eq!(Dialect::from_product("Teradata", '"'), Dialect::Unknown('"'));
    }

    #[test]
    fn strings_cannot_escape() {
        assert_eq!(Dialect::Mysql.string("a'\\"), "'a\\'\\\\'");
        assert_eq!(Dialect::Postgres.string("a'\\"), "E'a''\\\\'");
        assert_eq!(Dialect::Oracle.string("a'\\"), "'a''\\'");
    }
}
