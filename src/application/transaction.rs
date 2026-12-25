//! Several statements that are saved, or undone, together.
//!
//! The first change to a source opens a transaction there, and from then on everything
//! that the session reads from that source goes through the same connection, so that it
//! sees its own changes. With one source, the database does the rest. With more, each one
//! first promises that it can save (prepares), the decision goes to a file, and only then
//! they save. Whoever opens Trevo after a crash finds the file and ends the work.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use ring::rand::SystemRandom;
use tokio::sync::{OnceCell, OwnedMutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use super::ports::{Batches, Branch, Journal, Source, Writer};
use super::scan::Scan;
use crate::domain::dialect::Dialect;
use crate::domain::types::{Column, Table};

/// How long a database has to end what it promised, each time.
const ANSWER: Duration = Duration::from_secs(10);
const ATTEMPTS: u32 = 3;
/// A promise may still be on its way to a database for this long after its program died.
const LATE: Duration = Duration::from_secs(60);

/// What a session changed and didn't save yet.
pub struct Ledger {
    /// Autocommit is off: there is always a transaction.
    manual: AtomicBool,
    /// Somebody said BEGIN.
    begun: AtomicBool,
    /// Why nothing else can be done but undo.
    broken: Mutex<Option<String>>,
    /// Inside a transaction, a change runs alone, and so do its beginning and its end.
    gate: RwLock<()>,
    /// The sources with something to save.
    joined: Mutex<BTreeMap<String, Arc<Part>>>,
    journal: Arc<dyn Journal>,
}

/// Permission to change something.
pub enum Turn<'a> {
    Shared(#[allow(dead_code)] RwLockReadGuard<'a, ()>),
    Alone(#[allow(dead_code)] RwLockWriteGuard<'a, ()>),
}

/// What a source has open.
struct Open {
    id: String,
    writer: Box<dyn Writer>,
    /// Nothing was changed yet.
    fresh: bool,
    /// The last statement failed, and what it did is still there.
    undo: bool,
}

impl Open {
    /// Takes back what a statement that failed left.
    async fn settle(&mut self) -> Result<(), String> {
        if self.undo {
            self.writer.back().await?;
            self.undo = false;
        }
        Ok(())
    }
}

struct Part {
    name: String,
    source: Arc<dyn Source>,
    ledger: Arc<Ledger>,
    open: Arc<tokio::sync::Mutex<Option<Open>>>,
    place: OnceCell<String>,
}

impl Part {
    async fn place(&self) -> Result<&String, String> {
        self.place.get_or_try_init(|| self.source.place()).await
    }

    /// Ends a promise, with the connection that made it or with another one.
    async fn finish(&self, id: &str, writer: Option<Box<dyn Writer>>, save: bool) -> Result<(), String> {
        if let Some(mut writer) = writer {
            if let Ok(Ok(())) = tokio::time::timeout(ANSWER, writer.finish(save)).await {
                return Ok(());
            }
        }
        let mut why = String::new();
        for attempt in 0..ATTEMPTS {
            tokio::time::sleep(Duration::from_millis(300) * attempt).await;
            match tokio::time::timeout(ANSWER, self.source.finish(id, save)).await {
                Ok(Ok(_)) => return Ok(()),
                Ok(Err(e)) => why = e,
                Err(_) => why = "the database took too long to answer".into(),
            }
        }
        Err(why)
    }
}

/// A name for a transaction that nobody else has.
fn new_id() -> Result<String, String> {
    let bytes = ring::rand::generate::<[u8; 16]>(&SystemRandom::new()).map_err(|_| "no source of random numbers")?;
    Ok(format!("trevo-{}", bytes.expose().iter().map(|b| format!("{b:02x}")).collect::<String>()))
}

impl Ledger {
    pub fn new(journal: Arc<dyn Journal>) -> Arc<Self> {
        Arc::new(Self {
            manual: false.into(),
            begun: false.into(),
            broken: Mutex::default(),
            gate: RwLock::default(),
            joined: Mutex::default(),
            journal,
        })
    }

    /// Whether a change waits for COMMIT.
    pub fn active(&self) -> bool {
        self.manual.load(Ordering::SeqCst) || self.begun.load(Ordering::SeqCst)
    }

    /// Whether the source has something to save.
    pub fn has(&self, name: &str) -> bool {
        self.joined.lock().unwrap().contains_key(name)
    }

    pub async fn turn(&self) -> Turn<'_> {
        let shared = self.gate.read().await;
        if !self.active() {
            return Turn::Shared(shared);
        }
        drop(shared);
        Turn::Alone(self.gate.write().await)
    }

    /// Waits for a COMMIT that is halfway.
    pub async fn quiet(&self) {
        let _ = tokio::time::timeout(ANSWER, self.gate.write()).await;
    }

    pub async fn begin(&self) {
        let _alone = self.gate.write().await;
        self.begun.store(true, Ordering::SeqCst);
    }

    /// Turning autocommit on saves what was waiting.
    pub async fn autocommit(self: &Arc<Self>, on: bool) -> Result<(), String> {
        let saved = if on { self.commit().await } else { Ok(()) };
        let _alone = self.gate.write().await;
        self.manual.store(!on, Ordering::SeqCst);
        saved
    }

    pub async fn commit(self: &Arc<Self>) -> Result<(), String> {
        self.end(true).await
    }

    pub async fn rollback(self: &Arc<Self>) -> Result<(), String> {
        self.end(false).await
    }

    /// In a task of its own, because whoever asked may give up in the middle.
    async fn end(self: &Arc<Self>, save: bool) -> Result<(), String> {
        let ledger = self.clone();
        let done = tokio::spawn(async move {
            let _alone = ledger.gate.write().await;
            let result = ledger.close(save).await;
            ledger.begun.store(false, Ordering::SeqCst);
            result
        });
        done.await.unwrap_or_else(|_| Err("internal error at the end of the transaction".into()))
    }

    async fn close(&self, save: bool) -> Result<(), String> {
        let joined = std::mem::take(&mut *self.joined.lock().unwrap());
        let mut all = vec![];
        for part in joined.into_values() {
            // A reading that is still running keeps it.
            let open = part.open.lock().await.take();
            all.extend(open.map(|open| (part, open)));
        }
        let mut broken = self.broken.lock().unwrap().take();
        if save && broken.is_none() {
            for (part, open) in &mut all {
                if let Err(e) = open.settle().await {
                    broken = Some(format!("source {}: {e}", part.name));
                    break;
                }
            }
        }
        if !save || broken.is_some() {
            futures::future::join_all(all.into_iter().map(|(_, open)| open.writer.rollback())).await;
            return match broken {
                Some(why) if save => Err(format!("nothing was saved, because the transaction had already failed: {why}")),
                _ => Ok(()),
            };
        }
        if all.len() > 1 {
            return self.save_together(all).await;
        }
        match all.pop() {
            Some((part, open)) => open.writer.commit().await.map_err(|e| format!("source {}: {e}", part.name)),
            None => Ok(()),
        }
    }

    /// In two phases: nobody saves before everybody promised to.
    async fn save_together(&self, mut all: Vec<(Arc<Part>, Open)>) -> Result<(), String> {
        let mut branches = vec![];
        for (part, open) in &mut all {
            branches.push(Branch { source: part.name.clone(), place: part.place().await?.clone(), id: open.id.clone() });
        }
        // Before the first promise: a database keeps one until somebody ends it.
        let mut record = match self.journal.start(branches) {
            Ok(record) => record,
            Err(e) => {
                futures::future::join_all(all.into_iter().map(|(_, open)| open.writer.rollback())).await;
                return Err(format!("nothing was saved: {e}"));
            }
        };
        let mut promised = 0;
        let mut failure = None;
        for (part, open) in &mut all {
            // Even when it fails, the database may have done it and only the answer got lost.
            promised += 1;
            if let Err(e) = open.writer.prepare().await {
                failure = Some(format!("source {}: {e}", part.name));
                break;
            }
        }
        if failure.is_none() {
            match record.decide() {
                Ok(()) => {}
                Err((e, true)) => failure = Some(e),
                Err((e, false)) => {
                    return Err(format!(
                        "it isn't known whether the transaction is going to be saved: {e}. Trevo decides the next time it opens"
                    ));
                }
            }
        }
        let save = failure.is_none();
        let mut left = vec![];
        for (n, (part, open)) in all.into_iter().enumerate() {
            if n < promised {
                if let Err(e) = part.finish(&open.id, Some(open.writer), save).await {
                    left.push(format!("source {}: {e}", part.name));
                }
            } else {
                let _ = open.writer.rollback().await;
            }
        }
        let waiting = "Trevo ends it there the next time it opens these sources, and until then the rows stay locked";
        match (failure, left.is_empty()) {
            (None, true) => {
                record.close();
                Ok(())
            }
            (Some(e), true) => {
                record.close();
                Err(format!("nothing was saved: {e}"))
            }
            (None, false) => {
                Err(format!("the transaction is saved, but one part of it isn't visible yet: {}. {waiting}", left.join("; ")))
            }
            (Some(e), false) => Err(format!("nothing was saved: {e}. It couldn't be undone yet: {}. {waiting}", left.join("; "))),
        }
    }

    /// Ends what a program that died left halfway. Gives what there is to tell about it.
    pub async fn recover(&self, sources: &[Arc<dyn Source>]) -> Vec<String> {
        let mut said = vec![];
        for record in self.journal.pending() {
            let (save, mut left, mut ended) = (record.decided(), vec![], vec![]);
            let mut late = false;
            for branch in record.branches() {
                match end_branch(branch, save, sources).await {
                    Ok(true) => ended.push(branch.source.as_str()),
                    // It never got there, or somebody already ended it.
                    Ok(false) => late |= !save && record.age() < LATE,
                    Err(e) => left.push(format!("source {}: {e}", branch.source)),
                }
            }
            let what = if save { "saved" } else { "undone" };
            if !ended.is_empty() {
                said.push(format!("A transaction that was interrupted is now {what} in {}", ended.join(", ")));
            }
            if !left.is_empty() {
                said.push(format!("A transaction that was interrupted still has to be {what}: {}", left.join("; ")));
            } else if !late {
                record.close();
            }
        }
        said
    }

    fn sound(&self) -> Result<(), String> {
        match self.broken.lock().unwrap().as_ref() {
            Some(why) => Err(format!("the transaction already failed, so it can only be undone, with ROLLBACK: {why}")),
            None => Ok(()),
        }
    }

    fn fail(&self, part: &Part, why: &str) {
        self.broken.lock().unwrap().get_or_insert_with(|| format!("source {}: {why}", part.name));
    }

    /// Nobody is going to save it.
    pub fn abandon(&self) {
        self.joined.lock().unwrap().clear();
    }

    fn leave(&self, name: &str) {
        self.joined.lock().unwrap().remove(name);
    }
}

/// Whether there was something to end.
async fn end_branch(branch: &Branch, save: bool, sources: &[Arc<dyn Source>]) -> Result<bool, String> {
    let mut why = format!("no writable source of this configuration is the database {}", branch.place);
    for source in sources {
        if source.place().await.is_ok_and(|place| place == branch.place) {
            match tokio::time::timeout(ANSWER, source.finish(&branch.id, save)).await {
                Ok(Ok(found)) => return Ok(found),
                Ok(Err(e)) => why = e,
                Err(_) => why = "the database took too long to answer".into(),
            }
        }
    }
    Err(why)
}

/// A source whose changes may wait for the end of a transaction.
pub struct Transacted(Arc<Part>);

impl Transacted {
    pub fn new(name: &str, source: Arc<dyn Source>, ledger: Arc<Ledger>) -> Self {
        Self(Arc::new(Part { name: name.into(), source, ledger, open: Arc::default(), place: OnceCell::new() }))
    }

    /// Reads inside the transaction. Nothing when the source has none open.
    async fn within(&self, request: &str, columns: &[Column]) -> Result<Option<Vec<RecordBatch>>, String> {
        if self.0.open.lock().await.is_none() {
            return Ok(None);
        }
        let (part, request, columns) = (self.0.clone(), request.to_string(), columns.to_vec());
        // To the end, even if nobody wants the rows anymore: half an answer in the
        // connection would be the end of the transaction.
        let reading = tokio::spawn(async move {
            let mut slot = part.open.lock().await;
            let Some(open) = slot.as_mut() else { return Ok(None) };
            part.ledger.sound()?;
            let broken = |e: String| {
                part.ledger.fail(&part, &e);
                e
            };
            open.settle().await.map_err(broken)?;
            let marked = open.writer.mark().await.map_err(broken)?;
            match open.writer.read(&request, &columns).await {
                Ok(rows) => {
                    if marked {
                        open.writer.keep().await.map_err(broken)?;
                    }
                    Ok(Some(rows))
                }
                Err(e) if marked => {
                    open.writer.back().await.map_err(broken)?;
                    Err(e)
                }
                // Some databases go on after an error and others don't.
                Err(e) => Err(broken(e)),
            }
        });
        reading.await.unwrap_or_else(|_| Err("internal error while reading".into()))
    }
}

impl std::fmt::Debug for Transacted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.source.fmt(f)
    }
}

async fn send(rows: Vec<RecordBatch>, out: Batches) -> Result<(), String> {
    for batch in rows {
        if out.send(Ok(batch)).await.is_err() {
            break;
        }
    }
    Ok(())
}

#[async_trait]
impl Source for Transacted {
    fn dialect(&self) -> Dialect {
        self.0.source.dialect()
    }

    fn product(&self) -> String {
        self.0.source.product()
    }

    fn default_schema(&self) -> String {
        self.0.source.default_schema()
    }

    async fn prepare(&self) -> Result<(), String> {
        self.0.source.prepare().await
    }

    async fn tables(&self) -> Result<Vec<Table>, String> {
        self.0.source.tables().await
    }

    async fn describe(&self, sql: &str) -> Result<Vec<Column>, String> {
        self.0.source.describe(sql).await
    }

    fn request(&self, scan: &Scan) -> String {
        self.0.source.request(scan)
    }

    fn subquery(&self, query: &str) -> String {
        self.0.source.subquery(query)
    }

    async fn stream(&self, request: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        match self.within(request, columns).await? {
            Some(rows) => send(rows, out).await,
            None => self.0.source.stream(request, columns, out).await,
        }
    }

    async fn stream_table(
        &self,
        table: &Table,
        request: &str,
        filtered: bool,
        columns: &[Column],
        out: Batches,
    ) -> Result<(), String> {
        match self.within(request, columns).await? {
            Some(rows) => send(rows, out).await,
            None => self.0.source.stream_table(table, request, filtered, columns, out).await,
        }
    }

    async fn estimate_rows(&self, table: &Table) -> Option<u64> {
        self.0.source.estimate_rows(table).await
    }

    async fn estimate(&self, request: &str) -> Option<u64> {
        self.0.source.estimate(request).await
    }

    async fn distinct(&self, table: &Table) -> BTreeMap<String, u64> {
        self.0.source.distinct(table).await
    }

    fn in_transaction(&self) -> bool {
        self.0.ledger.active()
    }

    async fn place(&self) -> Result<String, String> {
        self.0.place().await.cloned()
    }

    async fn finish(&self, id: &str, save: bool) -> Result<bool, String> {
        self.0.source.finish(id, save).await
    }

    async fn begin(&self) -> Result<Box<dyn Writer>, String> {
        let part = &self.0;
        let ledger = &part.ledger;
        if !ledger.active() {
            return part.source.begin().await;
        }
        ledger.sound()?;
        let mut slot = part.open.clone().lock_owned().await;
        if slot.is_none() {
            let others: Vec<_> = ledger.joined.lock().unwrap().values().cloned().collect();
            for one in others.iter().chain([part]).filter(|_| !others.is_empty()) {
                if let Err(e) = one.place().await {
                    let names: Vec<_> = others.iter().map(|o| o.name.as_str()).collect();
                    return Err(format!(
                        "it can't be saved together with what this transaction already changed in {}, because of {}: {e}",
                        names.join(", "),
                        one.name
                    ));
                }
            }
            let id = new_id()?;
            let writer = part.source.join(&id).await?;
            if !writer.undoes() {
                return Err(format!(
                    "{} has no transactions, so a ROLLBACK couldn't undo this; turn autocommit on to change it",
                    part.source.product()
                ));
            }
            *slot = Some(Open { id, writer, fresh: true, undo: false });
            ledger.joined.lock().unwrap().insert(part.name.clone(), part.clone());
        }
        let mut share = Share { slot, part: part.clone(), marked: false, busy: true, kept: false };
        let open = share.open()?;
        let ready = match open.settle().await {
            Ok(()) => open.writer.mark().await,
            Err(e) => Err(e),
        };
        let marked = ready.inspect_err(|e| share.lost(e))?;
        (share.marked, share.busy) = (marked, false);
        Ok(Box::new(share))
    }
}

/// One statement inside the transaction. Without its `commit`, only it is undone.
struct Share {
    slot: OwnedMutexGuard<Option<Open>>,
    part: Arc<Part>,
    /// The database knows the point to go back to.
    marked: bool,
    /// Waiting for the database, whose answer has to arrive.
    busy: bool,
    kept: bool,
}

impl Share {
    fn open(&mut self) -> Result<&mut Open, String> {
        self.slot.as_mut().ok_or_else(|| "the transaction already ended".into())
    }
}

impl Share {
    /// Unless this statement is all that there is, the transaction ends here.
    fn lost(&self, why: &str) {
        if self.slot.as_ref().is_some_and(|open| !open.fresh) {
            self.part.ledger.fail(&self.part, why);
        }
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        let Some(open) = self.slot.as_mut().filter(|_| !self.kept) else { return };
        if open.fresh {
            // Nothing else is in it.
            *self.slot = None;
            self.part.ledger.leave(&self.part.name);
        } else if self.marked && !self.busy {
            open.undo = true;
        } else {
            let why = if self.busy { "a change was interrupted" } else { "a change failed, and here it can't be undone alone" };
            self.part.ledger.fail(&self.part, why);
        }
    }
}

#[async_trait]
impl Writer for Share {
    async fn execute(&mut self, sql: &str) -> Result<u64, String> {
        self.busy = true;
        let result = self.open()?.writer.execute(sql).await;
        self.busy = false;
        result
    }

    async fn read(&mut self, sql: &str, columns: &[Column]) -> Result<Vec<RecordBatch>, String> {
        self.busy = true;
        let result = self.open()?.writer.read(sql, columns).await;
        self.busy = false;
        result
    }

    /// The end of the statement, and not of the transaction.
    async fn commit(mut self: Box<Self>) -> Result<(), String> {
        if self.marked {
            self.busy = true;
            if let Err(e) = self.open()?.writer.keep().await {
                // As after a COMMIT sent with EXECUTE ON.
                self.open()?.fresh = false;
                let why = format!("the transaction ended before its time, and what it did here may be saved: {e}");
                self.lost(&why);
                return Err(why);
            }
            self.busy = false;
        }
        self.open()?.fresh = false;
        self.kept = true;
        Ok(())
    }
}
