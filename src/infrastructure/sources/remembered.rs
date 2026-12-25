//! A source whose tables were already described in a file, so that opening it
//! doesn't read the catalog of the database again.

use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::Mutex;

use async_trait::async_trait;
use ring::digest;
use serde::{Deserialize, Serialize};

use super::*;
use crate::application::scan::Scan;

#[derive(Serialize, Deserialize)]
struct Saved {
    /// The descriptions may change with the version.
    version: String,
    /// So that a key says nothing about a URL.
    salt: String,
    sources: std::collections::BTreeMap<String, Vec<Table>>,
}

/// One reader and writer at a time in this process. Between processes, the last one wins.
static FILE: Mutex<()> = Mutex::new(());

fn read(path: &Path) -> Saved {
    let saved = std::fs::read(path).ok().and_then(|text| serde_json::from_slice::<Saved>(&text).ok());
    saved.filter(|s| s.version == env!("CARGO_PKG_VERSION")).unwrap_or_else(|| Saved {
        version: env!("CARGO_PKG_VERSION").into(),
        salt: format!(
            "{:?}",
            ring::rand::generate::<[u8; 16]>(&ring::rand::SystemRandom::new()).map(|r| r.expose()).unwrap_or_default()
        ),
        sources: Default::default(),
    })
}

fn write(path: &Path, saved: &Saved) -> std::io::Result<()> {
    let directory = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    // Only for this user, and never half written.
    let file = tempfile::NamedTempFile::new_in(directory)?;
    serde_json::to_writer(&file, saved)?;
    file.persist(path).map_err(|e| e.error)?;
    Ok(())
}

#[derive(Debug)]
pub struct Remembered {
    inner: Arc<dyn Source>,
    path: PathBuf,
    /// What identifies the database, never written as it is.
    identity: String,
    /// The first time comes from the file. After that, somebody asked for news.
    asked: AtomicBool,
}

impl Remembered {
    pub fn new(inner: Arc<dyn Source>, path: PathBuf, settings: &SourceSettings) -> Self {
        let identity = format!("{}\n{}\n{:?}", settings.url, settings.jdbc.class, settings.jdbc.properties.get("user"));
        Self { inner, path, identity, asked: AtomicBool::new(false) }
    }

    fn key(&self, salt: &str) -> String {
        let hash = digest::digest(&digest::SHA256, format!("{salt}\n{}", self.identity).as_bytes());
        hash.as_ref().iter().map(|b| format!("{b:02x}")).collect()
    }
}

#[async_trait]
impl Source for Remembered {
    fn dialect(&self) -> Dialect {
        self.inner.dialect()
    }

    fn product(&self) -> String {
        self.inner.product()
    }

    fn default_schema(&self) -> String {
        self.inner.default_schema()
    }

    async fn prepare(&self) -> Result<(), String> {
        self.inner.prepare().await
    }

    async fn tables(&self) -> Result<Vec<Table>, String> {
        if !self.asked.swap(true, Ordering::SeqCst) {
            let known = {
                let _one = FILE.lock().unwrap();
                let mut saved = read(&self.path);
                let key = self.key(&saved.salt);
                saved.sources.remove(&key)
            };
            if let Some(tables) = known {
                self.inner.prepare().await?;
                return Ok(tables);
            }
        }
        let tables = self.inner.tables().await?;
        let _one = FILE.lock().unwrap();
        let mut saved = read(&self.path);
        saved.sources.insert(self.key(&saved.salt), tables.clone());
        write(&self.path, &saved).map_err(|e| format!("can't write the tables_file {}: {e}", self.path.display()))?;
        Ok(tables)
    }

    async fn describe(&self, sql: &str) -> Result<Vec<Column>, String> {
        self.inner.describe(sql).await
    }

    fn request(&self, scan: &Scan) -> String {
        self.inner.request(scan)
    }

    fn subquery(&self, query: &str) -> String {
        self.inner.subquery(query)
    }

    async fn stream(&self, request: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        self.inner.stream(request, columns, out).await
    }

    async fn stream_table(
        &self,
        table: &Table,
        request: &str,
        filtered: bool,
        columns: &[Column],
        out: Batches,
    ) -> Result<(), String> {
        self.inner.stream_table(table, request, filtered, columns, out).await
    }

    async fn estimate_rows(&self, table: &Table) -> Option<u64> {
        self.inner.estimate_rows(table).await
    }

    async fn estimate(&self, request: &str) -> Option<u64> {
        self.inner.estimate(request).await
    }

    async fn distinct(&self, table: &Table) -> std::collections::BTreeMap<String, u64> {
        self.inner.distinct(table).await
    }

    async fn begin(&self) -> Result<Box<dyn Writer>, String> {
        self.inner.begin().await
    }

    async fn join(&self, id: &str) -> Result<Box<dyn Writer>, String> {
        self.inner.join(id).await
    }

    async fn place(&self) -> Result<String, String> {
        self.inner.place().await
    }

    async fn finish(&self, id: &str, save: bool) -> Result<bool, String> {
        self.inner.finish(id, save).await
    }
}
