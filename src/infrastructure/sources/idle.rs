//! Connections that wait a little for the next query: opening one, with its
//! password and its encryption, takes longer than a small query.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sqlx::Connection;

/// How many wait in each source.
const MOST: usize = 4;
const WAIT: Duration = Duration::from_secs(30);
/// How long one that waited has to answer. A firewall may have forgotten it in silence.
pub const ANSWER: Duration = Duration::from_secs(2);

struct Waiting<C> {
    /// Since when. The oldest are at the start.
    all: Vec<(Instant, C)>,
    /// Somebody is already looking after the old ones.
    watched: bool,
}

/// They are outside any transaction, and as clean as new ones: that is up to who keeps them.
pub struct Idle<C>(Arc<Mutex<Waiting<C>>>);

impl<C> Default for Idle<C> {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Waiting { all: vec![], watched: false })))
    }
}

impl<C> std::fmt::Debug for Idle<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} waiting", self.0.lock().unwrap().all.len())
    }
}

impl<C: Connection + 'static> Idle<C> {
    /// The one that waited the least.
    pub fn take(&self) -> Option<C> {
        let (since, conn) = self.0.lock().unwrap().all.pop()?;
        (since.elapsed() < WAIT).then_some(conn)
    }

    /// When one is broken, the others probably are too.
    pub fn forget(&self) {
        self.0.lock().unwrap().all.clear();
    }

    pub fn keep(&self, conn: C) {
        let mut waiting = self.0.lock().unwrap();
        if waiting.all.len() >= MOST {
            return;
        }
        waiting.all.push((Instant::now(), conn));
        if std::mem::replace(&mut waiting.watched, true) {
            return;
        }
        let source = Arc::downgrade(&self.0);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(WAIT / 4).await;
                let Some(waiting) = source.upgrade() else { return };
                let old: Vec<_> = {
                    let mut waiting = waiting.lock().unwrap();
                    let end = waiting.all.iter().take_while(|(since, _)| since.elapsed() >= WAIT * 3 / 4).count();
                    let old = waiting.all.drain(..end).collect();
                    if end == 0 && waiting.all.is_empty() {
                        waiting.watched = false;
                        return;
                    }
                    old
                };
                for (_, conn) in old {
                    let _ = conn.close().await;
                }
            }
        });
    }
}
