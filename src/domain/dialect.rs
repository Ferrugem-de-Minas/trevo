//! The differences between the SQL of each database.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    Postgres,
    Mysql,
    Sqlite,
    Clickhouse,
    Oracle,
    SqlServer,
    /// Db2, H2, HSQLDB, Derby and others that follow the standard closely.
    Ansi,
    /// A database Trevo knows nothing about, reached through its JDBC driver.
    Unknown,
    /// Not SQL: MongoDB, Splunk, ServiceNow. Their connectors translate filters themselves.
    Documents,
}

impl Dialect {
    /// The dialect for the name a JDBC driver gives, or that the user wrote.
    pub fn from_product(name: &str) -> Dialect {
        let name = name.to_lowercase();
        let has = |words: &[&str]| words.iter().any(|w| name.contains(w));
        if has(&["oracle"]) {
            Dialect::Oracle
        } else if has(&["sql server", "sqlserver"]) {
            Dialect::SqlServer
        } else if name.starts_with("ansi") || name.starts_with("db2") || has(&["h2", "hsql", "derby"]) {
            Dialect::Ansi
        } else {
            Dialect::Unknown
        }
    }

    pub fn quote(self, ident: &str) -> String {
        match self {
            Dialect::Mysql => format!("`{}`", ident.replace('`', "``")),
            Dialect::Clickhouse => format!("`{}`", ident.replace('\\', "\\\\").replace('`', "\\`")),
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
            Dialect::Oracle | Dialect::Ansi => (String::new(), format!(" FETCH FIRST {n} ROWS ONLY")),
            // The driver is told to stop instead.
            Dialect::Unknown | Dialect::Documents => Default::default(),
            _ => (String::new(), format!(" LIMIT {n}")),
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
        !matches!(self, Dialect::Sqlite | Dialect::Unknown | Dialect::Documents)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn products() {
        assert_eq!(Dialect::from_product("Microsoft SQL Server"), Dialect::SqlServer);
        assert_eq!(Dialect::from_product("DB2/LINUXX8664"), Dialect::Ansi);
        assert_eq!(Dialect::from_product("Teradata"), Dialect::Unknown);
    }

    #[test]
    fn strings_cannot_escape() {
        assert_eq!(Dialect::Mysql.string("a'\\"), "'a\\'\\\\'");
        assert_eq!(Dialect::Postgres.string("a'\\"), "E'a''\\\\'");
        assert_eq!(Dialect::Oracle.string("a'\\"), "'a''\\'");
    }
}
