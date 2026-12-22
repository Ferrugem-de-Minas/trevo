//! What the application needs from the outside. The infrastructure implements it.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use tokio::sync::mpsc::Sender;

use crate::domain::dialect::Dialect;
use crate::domain::types::{Column, Table};

pub const DEFAULT_MEMORY_MB: usize = 1024;

pub type Batches = Sender<datafusion::error::Result<RecordBatch>>;

/// What a session needs to know before it opens.
#[derive(Debug, Clone)]
pub struct Settings {
    /// Source name -> connection URL.
    pub sources: BTreeMap<String, String>,
    pub memory_limit_mb: usize,
    /// Whether joins and aggregations over a single source may run there.
    pub run_at_source: bool,
}

/// Finds the adapter for a URL.
pub trait Connect: Send + Sync {
    fn connect(&self, url: &str) -> Result<Arc<dyn Source>, String>;
}

/// A database: lists its tables, describes a query and streams rows as Arrow batches.
#[async_trait]
pub trait Source: Send + Sync + std::fmt::Debug {
    fn dialect(&self) -> Dialect;

    /// The name of the database system, for people.
    fn product(&self) -> String;

    /// The schema (or database) that `source.table` refers to.
    fn default_schema(&self) -> String;

    async fn tables(&self) -> Result<Vec<Table>, String>;

    /// The columns of a query written in the database's own SQL.
    async fn describe(&self, sql: &str) -> Result<Vec<Column>, String>;

    /// Runs `sql`, whose output must be the `select` of each column, in order.
    async fn stream(&self, sql: &str, columns: &[Column], out: Batches) -> Result<(), String>;

    /// A quick guess of the size of a table that `tables` could not tell.
    async fn estimate_rows(&self, _table: &Table) -> Option<u64> {
        None
    }
}
