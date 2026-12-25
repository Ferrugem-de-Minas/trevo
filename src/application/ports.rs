//! What the application needs from the outside. The infrastructure implements it.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, RecordBatch};
use tokio::sync::mpsc::Sender;

use super::scan::Scan;
use crate::domain::dialect::Dialect;
use crate::domain::types::{ColType, Column, Table};

pub const DEFAULT_MEMORY_MB: usize = 1024;

pub type Batches = Sender<datafusion::error::Result<RecordBatch>>;

/// How to reach a source and what may be done with it.
#[derive(Debug, Clone, Default)]
pub struct SourceSettings {
    pub url: String,
    pub writable: bool,
    /// Patterns over `schema.table`, where `*` is any text. Empty includes everything.
    pub include: Vec<String>,
    pub exclude: Vec<String>,
    /// For the databases that Trevo reaches through their own JDBC driver.
    pub jdbc: JdbcSettings,
    /// Where the description of the tables is saved, to open faster.
    pub tables_file: Option<std::path::PathBuf>,
}

#[derive(Debug, Clone, Default)]
pub struct JdbcSettings {
    /// The JARs of the driver.
    pub driver: Vec<String>,
    /// Only for drivers that don't announce themselves.
    pub class: String,
    pub properties: BTreeMap<String, String>,
}

impl SourceSettings {
    pub fn shows(&self, table: &Table) -> bool {
        let name = format!("{}.{}", table.schema, table.name);
        let any = |patterns: &[String]| patterns.iter().any(|p| like(p, if p.contains('.') { &name } else { &table.name }));
        (self.include.is_empty() || any(&self.include)) && !any(&self.exclude)
    }
}

/// `*` is any text; upper and lower case are the same.
fn like(pattern: &str, text: &str) -> bool {
    let (pattern, text) = (pattern.to_lowercase(), text.to_lowercase());
    let mut parts = pattern.split('*');
    let first = parts.next().unwrap_or_default();
    let Some(mut rest) = text.strip_prefix(first) else { return false };
    let mut parts: Vec<&str> = parts.collect();
    let Some(last) = parts.pop() else { return rest.is_empty() };
    for part in parts {
        match rest.find(part) {
            Some(at) => rest = &rest[at + part.len()..],
            None => return false,
        }
    }
    rest.ends_with(last)
}

/// What a session needs to know before it opens.
#[derive(Debug, Clone)]
pub struct Settings {
    pub sources: BTreeMap<String, SourceSettings>,
    pub memory_limit_mb: usize,
    /// Whether joins and aggregations over a single source may run there.
    pub run_at_source: bool,
    /// How long each database may take to count rows for EXPLAIN. Zero uses only
    /// the statistics it already has.
    pub explain: std::time::Duration,
    /// How long a result may be reused. Zero turns it off.
    pub cache: std::time::Duration,
    pub functions: BTreeMap<String, FunctionSettings>,
}

/// A function of the user.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FunctionSettings {
    /// How Trevo computes it, if it can.
    pub local: Option<Definition>,
    /// How to write it in the SQL of a database, by the name of the source or by
    /// `Dialect::name`.
    pub at: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Definition {
    /// In SQL, with the arguments as $1, $2...
    Sql(String),
    Java(JavaFunction),
}

#[derive(Debug, Clone, PartialEq)]
pub struct JavaFunction {
    pub class: String,
    pub jars: Vec<String>,
    pub returns: ColType,
    /// Whether it takes a group of rows instead of one.
    pub aggregate: bool,
}

/// A function that runs outside the engine.
#[async_trait]
pub trait Callable: Send + Sync {
    /// Gives an array with `rows` values. The arrays have the type `ty.arrow()`. With `groups`,
    /// there is one argument, and each result takes the values in those positions.
    async fn call(
        &self,
        arguments: &[(ColType, ArrayRef)],
        groups: Option<&[Range<usize>]>,
        rows: usize,
    ) -> Result<ArrayRef, String>;
}

/// Finds the adapter for a source.
pub trait Connect: Send + Sync {
    fn journal(&self) -> Arc<dyn Journal>;

    fn connect(&self, settings: &SourceSettings) -> Result<Arc<dyn Source>, String>;

    fn function(&self, settings: &JavaFunction) -> Arc<dyn Callable>;
}

/// A database: lists its tables, describes a query and streams rows as Arrow batches.
#[async_trait]
pub trait Source: Send + Sync + std::fmt::Debug {
    fn dialect(&self) -> Dialect;

    /// The name of the database system, for people.
    fn product(&self) -> String;

    /// The schema (or database) that `source.table` refers to.
    fn default_schema(&self) -> String;

    /// Connects, when that is needed to know the dialect.
    async fn prepare(&self) -> Result<(), String> {
        Ok(())
    }

    async fn tables(&self) -> Result<Vec<Table>, String>;

    /// The columns of a query written in the database's own SQL.
    async fn describe(&self, sql: &str) -> Result<Vec<Column>, String>;

    /// What to send for a reading, in the language of the source.
    fn request(&self, scan: &Scan) -> String {
        scan.sql(self.dialect())
    }

    /// A query of the user in the place of a table.
    fn subquery(&self, query: &str) -> String {
        // On its own lines, in case the query ends in a comment. As a subquery,
        // it can't be anything other than a SELECT.
        format!("(\n{query}\n) trevo_q")
    }

    /// Runs a `request`, which gives the `select` of each column, in order.
    async fn stream(&self, request: &str, columns: &[Column], out: Batches) -> Result<(), String>;

    /// The same, when the `request` takes rows straight from a table, and in any order: the
    /// source may read it in parts. `filtered` tells whether the request ends in a WHERE.
    async fn stream_table(
        &self,
        _table: &Table,
        request: &str,
        _filtered: bool,
        columns: &[Column],
        out: Batches,
    ) -> Result<(), String> {
        self.stream(request, columns, out).await
    }

    /// A quick guess of the size of a table that `tables` could not tell.
    async fn estimate_rows(&self, _table: &Table) -> Option<u64> {
        None
    }

    /// How many rows the database expects a `request` to give, without running it.
    async fn estimate(&self, _request: &str) -> Option<u64> {
        None
    }

    /// How many different values each column of a table has, by its real name,
    /// if the database already knows.
    async fn distinct(&self, _table: &Table) -> BTreeMap<String, u64> {
        BTreeMap::new()
    }

    /// Starts a transaction. Only called for sources that the user made writable.
    async fn begin(&self) -> Result<Box<dyn Writer>, String> {
        Err(format!("Trevo can't write to {}", self.product()))
    }

    /// The same, for a transaction that may be saved together with others under this name.
    async fn join(&self, _id: &str) -> Result<Box<dyn Writer>, String> {
        self.begin().await
    }

    /// Whether changes wait for the end of a transaction of the session.
    fn in_transaction(&self) -> bool {
        false
    }

    /// Which database this is, for whoever has to end a promise made there, if it can make any.
    async fn place(&self) -> Result<String, String> {
        Err(format!(
            "{} can't take part in a transaction with other databases; PostgreSQL, MySQL and MariaDB can",
            self.product()
        ))
    }

    /// Ends what `Writer::prepare` promised, in a new connection. False when there is no such
    /// promise, and an error when that can't be known.
    async fn finish(&self, _id: &str, _save: bool) -> Result<bool, String> {
        Err(format!("{} has no promises to end", self.product()))
    }
}

/// What a transaction over several databases left in one of them.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Branch {
    /// The name of the source, for people.
    pub source: String,
    pub place: String,
    pub id: String,
}

/// Remembers the transactions over several databases, so that a crash leaves none halfway.
pub trait Journal: Send + Sync {
    /// Written in the disk before it returns.
    fn start(&self, branches: Vec<Branch>) -> Result<Box<dyn Record>, String>;

    /// Those whose program is gone.
    fn pending(&self) -> Vec<Box<dyn Record>>;
}

pub trait Record: Send + Sync {
    fn branches(&self) -> &[Branch];

    /// Whether they have to be saved. Otherwise, undone.
    fn decided(&self) -> bool;

    fn age(&self) -> std::time::Duration;

    /// From here on they have to be saved. The error says whether it is certain that they don't.
    fn decide(&mut self) -> Result<(), (String, bool)>;

    /// Nothing is left to do.
    fn close(self: Box<Self>);
}

/// A transaction. Dropping it before `commit` undoes what it did, in the
/// databases that can undo.
#[async_trait]
pub trait Writer: Send {
    /// Gives the number of rows changed.
    async fn execute(&mut self, sql: &str) -> Result<u64, String>;

    /// The rows of a query, which sees what the transaction did, or of a change that
    /// gives rows. `sql` gives the `select` of each column, in order.
    async fn read(&mut self, _sql: &str, _columns: &[Column]) -> Result<Vec<RecordBatch>, String> {
        Err("this source can't read what it has just written".into())
    }

    async fn commit(self: Box<Self>) -> Result<(), String>;

    /// Whether the database can undo it.
    fn undoes(&self) -> bool {
        true
    }

    /// Undoes it now, instead of when the database notices that nobody is there.
    async fn rollback(self: Box<Self>) -> Result<(), String> {
        Ok(())
    }

    /// Remembers this point, and forgets the one before. False when the database can't.
    async fn mark(&mut self) -> Result<bool, String> {
        Ok(false)
    }

    /// Undoes what came after `mark`.
    async fn back(&mut self) -> Result<(), String> {
        Err("this source can't undo a part of a transaction".into())
    }

    /// Forgets the point of `mark`.
    async fn keep(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Promises that the transaction can be saved, whatever happens. Only for a source with a `place`.
    async fn prepare(&mut self) -> Result<(), String> {
        Err("this source can't promise to save".into())
    }

    /// Ends what `prepare` promised.
    async fn finish(&mut self, _save: bool) -> Result<(), String> {
        Err("this source has no promises to end".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn patterns() {
        for (p, t) in
            [("*", ""), ("a*", "ABC"), ("*c", "abc"), ("a*c", "abbc"), ("*b*", "abc"), ("abc", "abc"), ("a*b*c", "axbxc")]
        {
            assert!(like(p, t), "{p} {t}");
        }
        for (p, t) in [("a", "ab"), ("a*c", "ab"), ("ab*bc", "abc"), ("", "a"), ("*x*", "abc")] {
            assert!(!like(p, t), "{p} {t}");
        }
    }
}
