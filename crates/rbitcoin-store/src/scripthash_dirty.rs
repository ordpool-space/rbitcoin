//! The `scripthash.dirty` mark of one open table, and the token that shows a
//! write runs under it. Only [`ShDirty::mark`] makes the token.

use std::marker::PhantomData;
use std::path::Path;

use crate::error::StoreError;
use crate::scripthash::ShFiles;
#[cfg(doc)]
use crate::scripthash::{ScriptHashTable, SH_DIRTY_NAME};

/// Sync the directories whose files index writes and wipes create or
/// remove (ingest seal, sealed and packed heads, compaction), so those
/// entries are durable before [`SH_DIRTY_NAME`] goes.
fn fsync_sh_dirs(store_dir: &Path, files: ShFiles) -> Result<(), StoreError> {
    for d in [
        files.body_dir(store_dir),
        files.head(store_dir),
        files.ovf_dir(store_dir),
    ] {
        if d.is_dir() {
            crate::file::fsync_parent_dir(&d).map_err(|e| StoreError::io(&d, e))?;
        }
    }
    Ok(())
}

/// The read side of [`ShDirty`]'s scope. Nothing clears the mark while one is
/// held.
pub struct ShScope<'a>(#[allow(dead_code)] crate::sync::RwLockReadGuard<'a, ()>);

/// `scripthash.dirty` is on disk and stays there while the scope it borrows is
/// held. A crash before the mark is cleared refuses the index.
#[derive(Debug)]
pub struct ShMarked<'s> {
    /// Counts the marked writes, this one included.
    gen: u64,
    scope: PhantomData<&'s ()>,
}

#[cfg(feature = "testutil")]
impl ShMarked<'static> {
    /// A token with no mark behind it.
    pub(crate) fn unmarked() -> Self {
        Self {
            gen: 0,
            scope: PhantomData,
        }
    }
}

/// [`SH_DIRTY_NAME`] for one open table. A writer marks before it writes
/// and holds `scope` for the write. A stage holds that scope from the
/// allocator move until the commit publishes or puts the words back.
/// [`ScriptHashTable::flush`] and [`ScriptHashTable::flush_async`] store
/// allocators under the write side, so they wait out that stage. A flush
/// clears the mark only if no write started since its sync began (`gen`
/// unchanged).
/// That full flush is what clears `flush_owed`. It never clears `held`:
/// a mark found at open, or one a failed write left, stays until a wipe.
pub(crate) struct ShDirty {
    files: ShFiles,
    scope: crate::sync::RwLock<()>,
    state: crate::sync::Mutex<ShDirtyState>,
}

struct ShDirtyState {
    marked: bool,
    /// A failed write. Stays until a wipe. A later flush does not clear it.
    held: bool,
    /// An unlink or a deferred empty-head commit returned. Its alloc header
    /// is not synced. A full flush clears this. An append does not.
    flush_owed: bool,
    gen: u64,
}

impl ShDirty {
    pub(crate) fn open(store_dir: &Path, files: ShFiles) -> Self {
        let marked = files.dirty(store_dir).is_file();
        Self {
            files,
            scope: crate::sync::RwLock::new(()),
            state: crate::sync::Mutex::new(ShDirtyState {
                marked,
                held: marked,
                flush_owed: false,
                gen: 0,
            }),
        }
    }

    /// A write returned an error partway: keep the mark until a wipe.
    pub(crate) fn hold(&self) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).held = true;
    }

    /// An unlink or deferred empty-head commit returned. Only a full flush
    /// may drop the mark.
    pub(crate) fn owe_flush(&self) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .flush_owed = true;
    }

    pub(crate) fn lock_read(&self) -> ShScope<'_> {
        ShScope(self.scope.read().unwrap_or_else(|e| e.into_inner()))
    }

    pub(crate) fn lock_write(&self) -> crate::sync::RwLockWriteGuard<'_, ()> {
        self.scope.write().unwrap_or_else(|e| e.into_inner())
    }

    /// Bump `gen` and create the mark when it is absent. The caller holds
    /// `scope`: taking it again here deadlocks. The token borrows that scope,
    /// so it ends before a flush or a wipe can clear the mark.
    pub(crate) fn mark<'s>(
        &self,
        _scope: &'s ShScope<'_>,
        store_dir: &Path,
    ) -> Result<ShMarked<'s>, StoreError> {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        s.gen = s.gen.wrapping_add(1);
        let gen = s.gen;
        if !s.marked {
            crate::file::write_synced_tmp_rename(&self.files.dirty(store_dir), &[1])?;
            s.marked = true;
        }
        Ok(ShMarked {
            gen,
            scope: PhantomData,
        })
    }

    /// Mark, run `write`, and on error `hold` before returning. The caller
    /// holds `scope`, so that `hold` lands before the guard drops.
    pub(crate) fn mark_and_run<T>(
        &self,
        scope: &ShScope<'_>,
        store_dir: &Path,
        write: impl FnOnce(&ShMarked<'_>) -> Result<T, StoreError>,
    ) -> (Result<T, StoreError>, u64) {
        let mark = match self.mark(scope, store_dir) {
            Ok(mark) => mark,
            Err(err) => return (Err(err), 0),
        };
        let out = write(&mark);
        if out.is_err() {
            self.hold();
        }
        (out, mark.gen)
    }

    /// The write count with no write in progress.
    pub(crate) fn quiet_gen(&self) -> u64 {
        let _quiet = self.lock_write();
        self.state.lock().unwrap_or_else(|e| e.into_inner()).gen
    }

    pub(crate) fn is_marked(&self) -> bool {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).marked
    }

    /// The index files were wiped and the wipe synced: nothing is left to
    /// distrust.
    pub(crate) fn clear_after_wipe(&self, store_dir: &Path) -> Result<(), StoreError> {
        let _quiet = self.lock_write();
        fsync_sh_dirs(store_dir, self.files)?;
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        self.remove_marker(&mut s, store_dir)?;
        s.held = false;
        s.flush_owed = false;
        Ok(())
    }

    /// Remove the file and sync its directory. `marked` follows the file:
    /// once the unlink lands it is false even if the sync then fails, so the
    /// next write creates the mark again instead of trusting a missing one.
    fn remove_marker(&self, s: &mut ShDirtyState, store_dir: &Path) -> Result<(), StoreError> {
        let path = self.files.dirty(store_dir);
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(StoreError::io(&path, e)),
        }
        s.marked = false;
        crate::file::fsync_parent_dir(store_dir).map_err(|e| StoreError::io(store_dir, e))
    }

    /// Drop the mark when `gen` is still the sampled one.
    ///
    /// A publish synced only its own bytes, so it leaves a mark an earlier
    /// unlink still owes. A full flush synced every body and head, so it
    /// clears that debt when no newer write has started.
    pub(crate) fn clear_if_unchanged(
        &self,
        store_dir: &Path,
        gen: u64,
        full_flush: bool,
    ) -> Result<(), StoreError> {
        let _quiet = self.lock_write();
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if full_flush && s.gen == gen {
            s.flush_owed = false;
        }
        if s.marked && !s.held && !s.flush_owed && s.gen == gen {
            fsync_sh_dirs(store_dir, self.files)?;
            self.remove_marker(&mut s, store_dir)?;
        }
        Ok(())
    }
}
