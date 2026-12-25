//! One file for each transaction over several databases, from before the first promise until
//! every database ended it. Its program keeps it locked, so a file that nobody locks belongs
//! to a program that died.

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::secrets;
use crate::application::ports::{Branch, Journal, Record};

const DECIDED: &[u8] = b"commit\n";
const ENDING: &str = "transaction";

#[derive(Serialize, Deserialize)]
struct Head {
    branches: Vec<Branch>,
}

/// The files are in this folder.
pub struct Folder(pub Option<PathBuf>);

impl Default for Folder {
    /// The one of TREVO_TRANSACTIONS, or else next to the key of this user.
    fn default() -> Self {
        let set = std::env::var("TREVO_TRANSACTIONS").ok().filter(|v| !v.is_empty()).map(PathBuf::from);
        Self(set.or_else(|| Some(secrets::folder()?.join("transactions"))))
    }
}

struct Entry {
    file: File,
    path: PathBuf,
    branches: Vec<Branch>,
    decided: bool,
}

/// So that a file that was just created, renamed or deleted stays like that.
fn sync(folder: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    File::open(folder)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = folder;
    Ok(())
}

impl Journal for Folder {
    fn start(&self, branches: Vec<Branch>) -> Result<Box<dyn Record>, String> {
        let folder = self.0.as_ref().ok_or("can't find the home directory to keep the transaction in; set TREVO_TRANSACTIONS")?;
        let name = branches.first().ok_or("a transaction over no database")?.id.clone();
        let (new, path) = (folder.join(format!("{name}.new")), folder.join(format!("{name}.{ENDING}")));
        let write = || -> std::io::Result<File> {
            std::fs::create_dir_all(folder)?;
            let mut options = OpenOptions::new();
            options.read(true).write(true).create_new(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
            let mut file = options.open(&new)?;
            // Whoever looks for lost files only sees it complete and locked.
            file.lock()?;
            let mut head = serde_json::to_vec(&Head { branches: branches.clone() })?;
            head.push(b'\n');
            file.write_all(&head)?;
            file.sync_all()?;
            std::fs::rename(&new, &path)?;
            sync(folder)?;
            Ok(file)
        };
        match write() {
            Ok(file) => Ok(Box::new(Entry { file, path, branches, decided: false })),
            Err(e) => {
                let _ = std::fs::remove_file(&new);
                let _ = std::fs::remove_file(&path);
                Err(format!("a transaction over several databases needs a file in {}: {e}", folder.display()))
            }
        }
    }

    fn pending(&self) -> Vec<Box<dyn Record>> {
        let Some(files) = self.0.as_ref().and_then(|f| std::fs::read_dir(f).ok()) else { return vec![] };
        let paths = files.flatten().map(|f| f.path()).filter(|p| p.extension().is_some_and(|e| e == ENDING));
        paths.filter_map(|path| open(path).map(|entry| Box::new(entry) as Box<dyn Record>)).collect()
    }
}

fn open(path: PathBuf) -> Option<Entry> {
    let mut file = OpenOptions::new().read(true).write(true).open(&path).ok()?;
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock | TryLockError::Error(_)) => return None,
    }
    let mut text = vec![];
    file.read_to_end(&mut text).ok()?;
    let end = text.iter().position(|b| *b == b'\n')?;
    let Head { branches } = serde_json::from_slice(&text[..end]).ok()?;
    // They go into statements.
    let plain = |id: &str| id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-');
    // Half of the word doesn't count: nobody saved before it was all in the disk.
    let decided = text[end + 1..] == *DECIDED;
    branches.iter().all(|b| plain(&b.id)).then_some(Entry { file, path, branches, decided })
}

impl Record for Entry {
    fn branches(&self) -> &[Branch] {
        &self.branches
    }

    fn decided(&self) -> bool {
        self.decided
    }

    fn age(&self) -> Duration {
        let written = self.file.metadata().and_then(|m| m.modified()).ok();
        written.and_then(|t| t.elapsed().ok()).unwrap_or_default()
    }

    fn decide(&mut self) -> Result<(), (String, bool)> {
        let before = self.file.metadata().map_err(|e| (e.to_string(), true))?.len();
        if let Err(e) = self.file.write_all(DECIDED).and_then(|()| self.file.sync_all()) {
            let undone = self.file.set_len(before).and_then(|()| self.file.sync_all());
            return Err((format!("can't write {}: {e}", self.path.display()), undone.is_ok()));
        }
        self.decided = true;
        Ok(())
    }

    fn close(self: Box<Self>) {
        // If it stays, the next one finds nothing left to end and tries again.
        let _ = std::fs::remove_file(&self.path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_what_was_left_behind() {
        let folder = tempfile::tempdir().unwrap();
        let journal = Folder(Some(folder.path().join("deep/transactions")));
        let branch = |id: &str| Branch { source: "a".into(), place: "b".into(), id: id.into() };
        assert!(journal.pending().is_empty());

        let mut record = journal.start(vec![branch("trevo-1"), branch("trevo-2")]).unwrap();
        assert!(journal.pending().is_empty(), "its program is still here");
        drop(record);
        let found = journal.pending();
        assert_eq!((found.len(), found[0].decided(), found[0].branches().len()), (1, false, 2));
        assert!(journal.pending().is_empty(), "somebody is taking care of it");
        drop(found);

        record = journal.pending().pop().unwrap();
        // The lock of the one that recovers is as good as the one of the owner.
        record.close();
        assert!(journal.pending().is_empty());

        record = journal.start(vec![branch("trevo-3")]).unwrap();
        record.decide().unwrap();
        drop(record);
        assert!(journal.pending()[0].decided());

        // Cut in the middle of the decision, and with something that isn't a name.
        let path = journal.0.as_ref().unwrap().join("trevo-3.transaction");
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::write(&path, &text[..text.len() - 3]).unwrap();
        assert!(!journal.pending()[0].decided());
        std::fs::write(&path, text.replace("trevo-3", "x'; drop")).unwrap();
        assert!(journal.pending().is_empty());
    }
}
