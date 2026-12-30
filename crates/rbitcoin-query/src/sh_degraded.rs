//! Degraded scripthash index.
//!
//! The SH index is optional. A fault in it (a torn extent page after ENOSPC,
//! a failed unlink, a failed write-behind append, a history read that trips
//! over a torn key) must not stop the chain. [`Query::mark_sh_degraded`]
//! records the fault, publishes a durable marker next to the store, and turns
//! SH work into a no-op: connect and disconnect keep going with SH deferred
//! (the `IndexMode::Direct` behaviour), address routes answer 503
//! ([`SCRIPTHASH_INDEX_REBUILDING`]), and [`Query::rebuild_sh_if_degraded`]
//! waits for in-flight reads, wipes the index and rebuilds it from Class A in
//! the background. The marker also makes a restart wipe the broken index at
//! open, so a node that cannot reach tip never has to. It goes only after the
//! replacement head's SEAL and `include_hwm` are durable.
//!
//! One owner builds the index at a time ([`Query::sh_build_acquire`]): the
//! rebuild holds it for a whole pass and tip entry holds it for its SH step, so
//! the two never write the run and unsorted files together.
//!
//! Readers hold a [`ShReadGuard`] for the whole read. The guard carries a
//! generation that the fault, the rebuild and every unlink batch bump, so a
//! read that overlapped any of them answers 503 even if the flag is clear by
//! the time it returns.
//!
//! No schema change: the marker is a plain file, not part of the store format.

use super::*;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// How often a wait that must end at `stop` looks at it.
const STOP_POLL: Duration = Duration::from_millis(100);
/// First retry wait after a failed rebuild; doubles up to [`REBUILD_BACKOFF_MAX`].
const REBUILD_BACKOFF_INITIAL: Duration = Duration::from_secs(5);
const REBUILD_BACKOFF_MAX: Duration = Duration::from_secs(300);
/// Pause when degraded but there is nothing the supervisor may do.
const IDLE_WAIT: Duration = Duration::from_millis(250);

struct EpochSlot {
    id: u64,
    n: usize,
}

/// Reader bookkeeping shared by the guards and the rebuild.
#[derive(Default)]
struct ShReaders {
    /// Requests that passed the SH gate and are still reading.
    n: AtomicUsize,
    /// Bumped whenever the index changes under readers: degrade, rebuild end,
    /// each unlink batch's start and end.
    generation: AtomicU64,
    /// Current pack epoch. A publish advances it after the new header is visible.
    epoch: AtomicU64,
    /// Readers registered in each epoch that still has one.
    epoch_slots: Mutex<Vec<EpochSlot>>,
    /// Unlink batches in progress: readers are refused while it is not 0.
    frozen: AtomicUsize,
    /// True while a rebuild is parked waiting for in-flight readers to drain.
    draining: AtomicBool,
    m: Mutex<()>,
    cv: Condvar,
}

fn enter_epoch(readers: &ShReaders) -> u64 {
    let mut slots = readers
        .epoch_slots
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let id = readers.epoch.load(Ordering::SeqCst);
    if let Some(slot) = slots.iter_mut().rev().find(|slot| slot.id == id) {
        slot.n += 1;
    } else {
        slots.push(EpochSlot { id, n: 1 });
    }
    id
}

fn leave_epoch(readers: &ShReaders, id: u64) {
    let mut slots = readers
        .epoch_slots
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(slot) = slots.iter_mut().find(|slot| slot.id == id) {
        slot.n = slot.n.saturating_sub(1);
    }
    slots.retain(|slot| slot.n > 0);
}

/// Held for the whole SH read of one request. The rebuild's wipe waits for
/// every guard taken before the index degraded, so no reader walks the head
/// while it is reset and refilled underneath it. `still_valid` says whether
/// anything changed under the read: when it does not, the answer is a 503.
/// `Send`: an async handler can hold it across awaits.
pub struct ShReadGuard {
    readers: Arc<ShReaders>,
    seen: u64,
    epoch: u64,
}

impl ShReadGuard {
    /// True when no fault, rebuild step or unlink batch began or ended since
    /// this guard was taken. A read judged after this returns false must not
    /// be answered.
    pub fn still_valid(&self) -> bool {
        self.readers.generation.load(Ordering::SeqCst) == self.seen
    }

    /// Epoch this guard registered in.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
}

impl Drop for ShReadGuard {
    fn drop(&mut self) {
        leave_epoch(&self.readers, self.epoch);
        if self.readers.n.fetch_sub(1, Ordering::SeqCst) == 1 {
            let _g = self.readers.m.lock().unwrap_or_else(|e| e.into_inner());
            self.readers.cv.notify_all();
        }
    }
}

/// Readers are refused while an unlink batch rewrites keys, and a read that
/// overlapped it fails its guard. Dropping it ends the refusal.
///
/// A freeze dropped without [`ShFreeze::release`] (an error or panic left the
/// disconnect between the unlink and the strong-bit clear) degrades the index
/// first, so readers stay out and the rebuild rereads Class A.
#[doc(hidden)]
pub struct ShFreeze<'a> {
    query: &'a Query,
    released: bool,
}

impl ShFreeze<'_> {
    /// End the freeze: the disconnect finished what the unlink began.
    pub(crate) fn release(mut self) {
        self.released = true;
    }
}

impl Drop for ShFreeze<'_> {
    fn drop(&mut self) {
        if !self.released {
            self.query
                .mark_sh_degraded("disconnect left its unlink window early");
        }
        let r = &self.query.sh_degraded.readers;
        // Generation first: a reader that sees the batch over has the new one.
        r.generation.fetch_add(1, Ordering::SeqCst);
        r.frozen.fetch_sub(1, Ordering::SeqCst);
    }
}

/// One owner of the SH build at a time. The in-place rebuild and tip entry's
/// cold build both write `scripthash.runs` and `scripthash.unsorted`; whoever
/// holds this lock is the only one that does.
#[derive(Default)]
struct ShBuildOwner {
    busy: Mutex<bool>,
    waiters: AtomicUsize,
    cv: Condvar,
}

struct BuildWaiterGuard<'a>(&'a AtomicUsize);

impl<'a> BuildWaiterGuard<'a> {
    fn enter(waiters: &'a AtomicUsize) -> Self {
        waiters.fetch_add(1, Ordering::SeqCst);
        Self(waiters)
    }
}

impl Drop for BuildWaiterGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct DrainWaitGuard<'a>(&'a AtomicBool);

impl<'a> DrainWaitGuard<'a> {
    fn enter(draining: &'a AtomicBool) -> Self {
        draining.store(true, Ordering::SeqCst);
        Self(draining)
    }
}

impl Drop for DrainWaitGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Active phased scripthash rebuild, holding ownership of the SH build.
#[must_use]
#[doc(hidden)]
pub struct ShRebuild<'a> {
    query: &'a Query,
    _owner: ShBuildGuard<'a>,
    t0: std::time::Instant,
}

/// Ownership of the SH build, released on drop. Take it with
/// [`Query::sh_build_acquire`].
#[must_use]
pub struct ShBuildGuard<'a> {
    query: &'a Query,
}

impl Drop for ShBuildGuard<'_> {
    fn drop(&mut self) {
        let o = &self.query.sh_degraded.build;
        *o.busy.lock().unwrap_or_else(|e| e.into_inner()) = false;
        o.cv.notify_all();
    }
}

/// 503 body while the SH index is degraded and being rebuilt.
pub const SCRIPTHASH_INDEX_REBUILDING: &str = "scripthash index rebuilding";

/// 503 body for a read that overlapped a disconnect's unlink batch.
pub const SCRIPTHASH_INDEX_UPDATING: &str = "scripthash index updating";

/// Marker file name inside the store directory.
pub const SH_DEGRADED_MARKER: &str = "scripthash.degraded";

/// A store error that says the scripthash tables are bad (a torn page, a
/// failed read or write), not that a request was refused or cancelled.
pub(crate) fn is_sh_fault(e: &StoreError) -> bool {
    matches!(e, StoreError::Corrupt(_) | StoreError::Io { .. })
}

/// In-memory degraded state.
pub struct ShDegraded {
    flag: AtomicBool,
    reason: Mutex<Option<String>>,
    wake: Mutex<()>,
    cv: Condvar,
    auto: AtomicBool,
    readers: Arc<ShReaders>,
    build: ShBuildOwner,
    rebuild_failures: AtomicU64,
}

impl Default for ShDegraded {
    fn default() -> Self {
        Self {
            flag: AtomicBool::new(false),
            reason: Mutex::new(None),
            wake: Mutex::new(()),
            cv: Condvar::new(),
            auto: AtomicBool::new(true),
            readers: Arc::new(ShReaders::default()),
            build: ShBuildOwner::default(),
            rebuild_failures: AtomicU64::new(0),
        }
    }
}

impl Query {
    /// True while the SH index is known bad (or being rebuilt).
    #[inline]
    pub fn sh_degraded(&self) -> bool {
        self.sh_degraded.flag.load(Ordering::Acquire)
    }

    /// True while a disconnect's unlink batch is rewriting scripthash keys.
    #[inline]
    pub fn sh_frozen(&self) -> bool {
        self.sh_degraded.readers.frozen.load(Ordering::SeqCst) > 0
    }

    fn sh_bump_generation(&self) {
        self.sh_degraded
            .readers
            .generation
            .fetch_add(1, Ordering::SeqCst);
    }

    /// Admit one SH read. `None` when the index is off, degraded or frozen
    /// (answer 503). The count goes up and the generation is read before the
    /// flags, and the rebuild sets the flag before it waits for the count, so
    /// a reader is either refused, waited for, or finds its guard stale.
    /// A first look at the flags keeps the refusals of a long rebuild off the
    /// count, whose last reader takes a lock and wakes the rebuild.
    pub fn sh_read_enter(&self) -> Option<ShReadGuard> {
        if !self.sh_history_available() {
            return None;
        }
        let readers = Arc::clone(&self.sh_degraded.readers);
        readers.n.fetch_add(1, Ordering::SeqCst);
        let seen = readers.generation.load(Ordering::SeqCst);
        let epoch = enter_epoch(&readers);
        let g = ShReadGuard {
            readers,
            seen,
            epoch,
        };
        self.sh_history_available().then_some(g)
    }

    /// Epoch a pack reader registers in. A publish advances this after the
    /// header that stopped naming the old slab is visible.
    #[doc(hidden)]
    pub fn sh_current_epoch(&self) -> u64 {
        self.sh_degraded.readers.epoch.load(Ordering::SeqCst)
    }

    /// Tag every untagged retired slab with the epoch readers are in now, then
    /// advance that epoch. The slot lock is the same one [`enter_epoch`] holds,
    /// so a reader cannot enter a newer epoch between the sample and the advance.
    #[doc(hidden)]
    pub fn pin_retired_epoch(&self) {
        let readers = &self.sh_degraded.readers;
        let _slots = readers
            .epoch_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let epoch = readers.epoch.load(Ordering::SeqCst);
        if self.store.scripthash.tag_retired_utxo(epoch) > 0 {
            readers.epoch.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// True when no guard remains in `tag` or any earlier epoch.
    #[doc(hidden)]
    pub fn sh_epochs_through_empty(&self, tag: u64) -> bool {
        let slots = self
            .sh_degraded
            .readers
            .epoch_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        !slots.iter().any(|slot| slot.id <= tag && slot.n > 0)
    }

    /// Freeze readers for one unlink batch. The count and generation move
    /// before the batch touches a key.
    #[doc(hidden)]
    pub fn freeze_sh_readers(&self) -> ShFreeze<'_> {
        let r = &self.sh_degraded.readers;
        r.frozen.fetch_add(1, Ordering::SeqCst);
        r.generation.fetch_add(1, Ordering::SeqCst);
        ShFreeze {
            query: self,
            released: false,
        }
    }

    /// Readers that passed the gate and have not finished.
    #[doc(hidden)]
    pub fn sh_readers_in_flight(&self) -> usize {
        self.sh_degraded.readers.n.load(Ordering::SeqCst)
    }

    /// True while a rebuild is waiting for in-flight SH readers to drain.
    #[doc(hidden)]
    pub fn sh_drain_waiting(&self) -> bool {
        self.sh_degraded.readers.draining.load(Ordering::SeqCst)
    }

    /// Threads currently waiting to acquire ownership of the SH build.
    #[doc(hidden)]
    pub fn sh_build_waiters(&self) -> usize {
        self.sh_degraded.build.waiters.load(Ordering::SeqCst)
    }

    /// Failed rebuild passes observed by [`sh_rebuild_pass`].
    #[doc(hidden)]
    pub fn sh_rebuild_failures(&self) -> u64 {
        self.sh_degraded.rebuild_failures.load(Ordering::SeqCst)
    }

    /// Wait until no reader is in flight. The flag is already set, so no new
    /// one is admitted and this ends when the last one drops its guard. There
    /// is no give-up: a wipe under a reader would hand it garbage. `cancel`
    /// ends the wait with `Cancelled`.
    fn drain_sh_readers(&self, cancel: Option<&AtomicBool>) -> Result<(), QueryError> {
        let r = &self.sh_degraded.readers;
        let mut _draining = None;
        loop {
            let g = r.m.lock().unwrap_or_else(|e| e.into_inner());
            if r.n.load(Ordering::SeqCst) == 0 {
                return Ok(());
            }
            if cancel.is_some_and(|c| c.load(Ordering::Relaxed)) {
                return Err(StoreError::Cancelled(
                    "scripthash rebuild stopped while waiting for readers",
                ));
            }
            if _draining.is_none() {
                _draining = Some(DrainWaitGuard::enter(&r.draining));
            }
            let _ = r.cv.wait_timeout(g, STOP_POLL);
        }
    }

    /// Take ownership of the SH build, waiting for the current owner. The wait
    /// ends with `Cancelled` when `cancel` is set. Held by the in-place rebuild
    /// for the whole pass and by tip entry for the whole of its SH step, so the
    /// two never write the run and unsorted files together.
    pub fn sh_build_acquire(
        &self,
        cancel: Option<&AtomicBool>,
    ) -> Result<ShBuildGuard<'_>, QueryError> {
        let o = &self.sh_degraded.build;
        let mut busy = o.busy.lock().unwrap_or_else(|e| e.into_inner());
        let mut _waiter = None;
        while *busy {
            if cancel.is_some_and(|c| c.load(Ordering::Relaxed)) {
                return Err(StoreError::Cancelled(
                    "scripthash build stopped while waiting for its owner",
                ));
            }
            if _waiter.is_none() {
                _waiter = Some(BuildWaiterGuard::enter(&o.waiters));
            }
            busy =
                o.cv.wait_timeout(busy, STOP_POLL)
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
        }
        *busy = true;
        Ok(ShBuildGuard { query: self })
    }

    /// Why the index was marked degraded.
    pub fn sh_degraded_reason(&self) -> Option<String> {
        self.sh_degraded
            .reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Whether the node supervisor rebuilds on its own (default on).
    pub fn sh_auto_rebuild(&self) -> bool {
        self.sh_degraded.auto.load(Ordering::Relaxed)
    }

    pub fn set_sh_auto_rebuild(&self, on: bool) {
        self.sh_degraded.auto.store(on, Ordering::Relaxed);
    }

    fn sh_degraded_marker(&self) -> std::path::PathBuf {
        self.store.path().join(SH_DEGRADED_MARKER)
    }

    /// True when a previous run left the marker.
    pub fn sh_degraded_marker_present(&self) -> bool {
        self.sh_degraded_marker().exists()
    }

    /// Mark the SH index degraded. Idempotent. Drops queued SH work; the chain
    /// carries on without SH until the rebuild flips the flag back.
    pub fn mark_sh_degraded(&self, reason: &str) {
        let first = !self.sh_degraded.flag.swap(true, Ordering::AcqRel);
        if first {
            // After the flag: a reader that reads this generation also reads
            // the flag set, so it is refused rather than admitted unchecked.
            self.sh_bump_generation();
            rbitcoin_log::error!(
                "scripthash index DEGRADED: {reason}; chain continues without SH, \
                 address routes answer 503 until the index is rebuilt"
            );
            *self
                .sh_degraded
                .reason
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(reason.to_owned());
        }
        let path = self.sh_degraded_marker();
        if first || !path.exists() {
            if let Err(e) = rbitcoin_store::file::write_synced_tmp_rename(&path, reason.as_bytes())
            {
                rbitcoin_log::error!(
                    "scripthash degraded marker {}: {e}; a restart will not wipe the index",
                    path.display()
                );
            }
        }
        // Queued jobs would append onto a bad head.
        self.sh.pending.lock().unwrap().clear();
        *self.sh.applying.lock().unwrap() = None;
        self.sh.ram_head.lock().unwrap().clear();
        let _w = self
            .sh_degraded
            .wake
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.sh_degraded.cv.notify_all();
        self.sh.pending_cv.notify_all();
    }

    /// Run one scripthash read for a request. A fault is latched only when it
    /// survives a second read with the appender held out: an append rewrites a
    /// slab in place, so a read that lands inside it can see a torn row that
    /// is gone a moment later, and that must not wipe the index. The error of
    /// a fault that holds still goes back to the caller, whose guard is then
    /// stale.
    #[doc(hidden)]
    pub fn sh_read_latching<T>(
        &self,
        read: impl Fn() -> Result<T, StoreError>,
    ) -> Result<T, QueryError> {
        // A freeze bumps the generation before it rewrites pages. A fault
        // across that bump is the rewrite, and the caller's guard is stale.
        // Degrading here would wipe a healthy index.
        let seen = self.sh_degraded.readers.generation.load(Ordering::SeqCst);
        let first = read();
        if !first.as_ref().is_err_and(is_sh_fault) {
            return first;
        }
        let _quiet = self.sh.appender.lock().unwrap();
        let second = read();
        if let Err(e) = &second {
            let gen = self.sh_degraded.readers.generation.load(Ordering::SeqCst);
            if is_sh_fault(e) && gen == seen {
                self.mark_sh_degraded(&format!("read: {e}"));
            }
        }
        second
    }

    /// `ScriptHashTable::create_fks` for a request: a torn key degrades the
    /// index instead of failing every read of it until something else notices.
    pub(crate) fn sh_create_fks(&self, scripthash: &[u8; 32]) -> Result<Vec<Fk>, QueryError> {
        self.sh_read_latching(|| self.store.scripthash.create_fks(scripthash))
    }

    /// `ScriptHashTable::last_create_fk` for a request, latching like
    /// [`Self::sh_create_fks`].
    pub(crate) fn sh_last_create_fk(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<Option<Fk>, QueryError> {
        self.sh_read_latching(|| self.store.scripthash.last_create_fk(scripthash))
    }

    /// `ScriptHashTable::create_count` for a request, latching like
    /// [`Self::sh_create_fks`].
    pub(crate) fn sh_create_count(&self, scripthash: &[u8; 32]) -> Result<u32, QueryError> {
        self.sh_read_latching(|| self.store.scripthash.create_count(scripthash))
    }

    /// A fault that straddles a reader freeze is the rewrite, not a bad index.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    #[doc(hidden)]
    pub fn prove_sh_read_across_freeze_does_not_degrade(&self) {
        let n = std::cell::Cell::new(0u32);
        let this = self as *const Self;
        let err: Result<(), StoreError> = self.sh_read_latching(|| {
            if n.get() == 0 {
                n.set(1);
                // SAFETY: `this` is `self`. The closure runs on this thread
                // before `self` is dropped, re-entering the shared borrow.
                let q = unsafe { &*this };
                let freeze = q.freeze_sh_readers();
                freeze.release();
            }
            Err(StoreError::Corrupt("torn scripthash page"))
        });
        match err {
            Err(StoreError::Corrupt(m)) if m.contains("torn") => {}
            other => panic!("the torn read is returned: {other:?}"),
        }
        assert!(
            !self.sh_degraded(),
            "a freeze between the two reads is a rewrite, not a bad index: {}",
            self.sh_degraded_reason().unwrap_or_default()
        );
    }

    /// Settle one write-behind append. A scripthash `Corrupt` or I/O error
    /// degrades the index and drops the job (`Ok(false)`); any other error goes
    /// back to the write-behind loop, which requeues the job and halts.
    #[doc(hidden)]
    pub fn settle_sh_apply(
        &self,
        height: Height,
        r: Result<(), QueryError>,
    ) -> Result<bool, QueryError> {
        match r {
            Ok(()) => Ok(true),
            Err(e) if is_sh_fault(&e) => {
                self.mark_sh_degraded(&format!("write-behind h={}: {e}", height.0));
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    pub(crate) fn wake_sh_supervisor(&self) {
        drop(
            self.sh_degraded
                .wake
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
        );
        self.sh_degraded.cv.notify_all();
    }

    /// Block until degraded, `stop`, or `timeout`. For the rebuild supervisor.
    pub fn wait_sh_degraded(&self, timeout: Duration, stop: &AtomicBool) -> bool {
        let g = self
            .sh_degraded
            .wake
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if stop.load(Ordering::Relaxed) {
            return false;
        }
        if self.sh_degraded() {
            return true;
        }
        let _ = self.sh_degraded.cv.wait_timeout(g, timeout);
        !stop.load(Ordering::Relaxed) && self.sh_degraded()
    }

    /// Wait `d` on the degrade condvar, looking at `stop` every
    /// `STOP_POLL`, and return as soon as it is set. Wakes from a new
    /// degrade do not cut the wait short.
    pub fn sh_wait_unless_stopped(&self, d: Duration, stop: &AtomicBool) {
        let end = std::time::Instant::now() + d;
        // `stop` is read under the lock `wake_sh_supervisor` takes.
        let mut g = self
            .sh_degraded
            .wake
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        while !stop.load(Ordering::Relaxed) {
            let Some(left) = end.checked_duration_since(std::time::Instant::now()) else {
                return;
            };
            g = self
                .sh_degraded
                .cv
                .wait_timeout(g, left.min(STOP_POLL))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    /// SH 503 / error text for the current state.
    pub fn sh_unavailable_message(&self) -> &'static str {
        if self.sh_degraded() {
            SCRIPTHASH_INDEX_REBUILDING
        } else if self.sh_index_enabled() {
            SCRIPTHASH_INDEX_UPDATING
        } else {
            SCRIPTHASH_INDEX_DISABLED
        }
    }

    fn reset_sh_memory(&self) {
        self.set_sh_indexed_through_height(None);
        self.sh.applied_max_fk.store(0, Ordering::Release);
        self.sh.pending.lock().unwrap().clear();
        *self.sh.applying.lock().unwrap() = None;
        self.sh.ram_head.lock().unwrap().clear();
    }

    fn wipe_sh_for_rebuild(&self) -> Result<(), QueryError> {
        let paused = self.utxo_ckpt.enter_rebuild();
        let wiped = self.wipe_sh_tables();
        self.utxo_ckpt.leave_rebuild(paused);
        wiped
    }

    fn wipe_sh_tables(&self) -> Result<(), QueryError> {
        self.sh_run.prepare_force_full_rebuild(&self.store)?;
        self.store.scripthash.clear_dirty_after_wipe()?;
        rbitcoin_store::clear_unsorted_shard_dir(&rbitcoin_store::unsorted_shard_dir(
            self.store.path(),
        ));
        self.reset_sh_memory();
        Ok(())
    }

    /// Make the head's SEAL and `include_hwm` durable: sync the SH tables,
    /// then the directories their renames landed in.
    fn sync_sh_publish(&self) -> Result<(), QueryError> {
        self.store.scripthash.flush()?;
        for dir in [self.store.path(), self.sh_run.runs_dir.as_path()] {
            rbitcoin_store::file::fsync_parent_dir(dir).map_err(|e| StoreError::io(dir, e))?;
        }
        Ok(())
    }

    /// Remove the marker and sync its removal. Missing is fine.
    fn clear_sh_degraded_marker(&self) -> Result<(), QueryError> {
        let path = self.sh_degraded_marker();
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(StoreError::io(&path, e)),
        }
        let dir = self.store.path();
        rbitcoin_store::file::fsync_parent_dir(dir).map_err(|e| StoreError::io(dir, e))
    }

    /// A packed head with a durable inclusion floor (or no creates to cover).
    fn sh_replacement_head_published(&self) -> bool {
        if !self.store.scripthash.has_durable_index() {
            return false;
        }
        self.sh_run.refresh_seal();
        self.store.txs.count() == 0
            || crate::sh_builder::durable_sh_inclusion_floor(
                self.store.scripthash.include_hwm(),
                self.sh_run.sealed_max_create_fk(),
            ) > 0
    }

    /// Drop a marker left by a previous run once the cold rebuild it caused
    /// has sealed a head: the head's SEAL and `include_hwm` are synced first.
    /// Runs at the end of tip-entry finalize. A marker kept until then means a
    /// kill between the open wipe and this point wipes again at the next open.
    pub(crate) fn settle_sh_marker_after_finalize(&self) -> Result<(), QueryError> {
        if self.sh_degraded() || !self.sh_degraded_marker_present() {
            return Ok(());
        }
        if !self.sh_replacement_head_published() {
            return Ok(());
        }
        self.sync_sh_publish()?;
        self.clear_sh_degraded_marker()
    }

    /// Why the node must not start: the last run stopped with scripthash
    /// writes not yet synced ([`rbitcoin_store::scripthash::SH_DIRTY_NAME`]),
    /// and no wipe was asked for. Some of those writes land in place over
    /// bytes a durable head still points at, so the index can read as valid
    /// and be wrong. The operator chooses the rebuild; it is not started here.
    pub fn sh_dirty_refusal(&self, shindex: bool) -> Option<String> {
        let dirty = self
            .store
            .path()
            .join(rbitcoin_store::scripthash::SH_DIRTY_NAME);
        if !shindex
            || !dirty.is_file()
            || self.sh_degraded_marker_present()
            || self.sh_force_rebuild()
        {
            return None;
        }
        Some(format!(
            "scripthash index: {} is present, so the node stopped while index writes were not yet synced. The index may hold a torn write that reads as valid and answers address and scripthash queries wrongly. Start once with RBITCOIN_SH_FORCE_REBUILD=1 to wipe and rebuild it (those queries answer 503 until the rebuild finishes at tip), or start without --sh-index.",
            dirty.display()
        ))
    }

    /// Open-time wipe. Runs before IBD / resume, so a node whose SH head is
    /// broken (marker left by a previous run, or `RBITCOIN_SH_FORCE_REBUILD`)
    /// never has to reach tip to start the rebuild. The start then proceeds as
    /// a cold SH build: Direct, then Class A collect + pack at tip entry. The
    /// marker stays until that build has sealed a head
    /// (`settle_sh_marker_after_finalize`). Returns true when it wiped.
    pub fn startup_sh_rebuild(&self, shindex: bool) -> Result<bool, QueryError> {
        if !shindex {
            return Ok(false);
        }
        let marked = self.sh_degraded_marker_present();
        if !marked && !self.sh_force_rebuild() {
            return Ok(false);
        }
        rbitcoin_log::warn!(
            "scripthash index: wiping at open ({}); cold rebuild follows at tip entry",
            if marked {
                "degraded marker from a previous run"
            } else {
                "RBITCOIN_SH_FORCE_REBUILD"
            }
        );
        self.wipe_sh_for_rebuild()?;
        self.sh_degraded.flag.store(false, Ordering::Release);
        Ok(true)
    }

    /// Acquire ownership for one phased rebuild. Returns `Ok(None)` when there
    /// is nothing to rebuild.
    #[doc(hidden)]
    pub fn begin_sh_rebuild(
        &self,
        cancel: Option<&AtomicBool>,
    ) -> Result<Option<ShRebuild<'_>>, QueryError> {
        if !self.sh_degraded() || !self.sh_index_enabled() {
            return Ok(None);
        }
        // Tip entry may be mid-build; its end can leave nothing to rebuild.
        let owner = self.sh_build_acquire(cancel)?;
        if !self.sh_degraded() {
            return Ok(None);
        }
        rbitcoin_log::warn!("scripthash index: rebuild start (wipe, then Class A collect + pack)");
        Ok(Some(ShRebuild {
            query: self,
            _owner: owner,
            t0: std::time::Instant::now(),
        }))
    }

    /// Rebuild a degraded index in place while the node keeps running.
    ///
    /// Waits for every in-flight reader, wipes the SH tables under the
    /// appender lock, runs the Class A collect + pack (SH enqueue is off while
    /// degraded), syncs the new head's SEAL and `include_hwm`, re-arms
    /// write-behind from the new `include_hwm` as a restart does, and only
    /// then clears the flag and removes the marker. Returns `Ok(false)` when
    /// there was nothing to do.
    /// On error the node stays degraded and the caller may retry. Cancel
    /// leaves it degraded.
    pub fn rebuild_sh_if_degraded(&self, cancel: Option<&AtomicBool>) -> Result<bool, QueryError> {
        let Some(rebuild) = self.begin_sh_rebuild(cancel)? else {
            return Ok(false);
        };
        rebuild.drain_and_wipe(cancel)?;
        rebuild.collect(cancel)?;
        rebuild.publish()?;
        Ok(true)
    }
}

impl ShRebuild<'_> {
    /// Drain in-flight SH readers and wipe the SH tables under `sh.appender`.
    #[doc(hidden)]
    pub fn drain_and_wipe(&self, cancel: Option<&AtomicBool>) -> Result<(), QueryError> {
        self.query.drain_sh_readers(cancel)?;
        // The worker holds `exec` and then takes the appender. Take `exec` first.
        let paused = self.query.utxo_ckpt.enter_rebuild();
        let wiped = {
            let _appender = self.query.sh.appender.lock().unwrap();
            self.query.wipe_sh_tables()
        };
        self.query.utxo_ckpt.leave_rebuild(paused);
        wiped
    }

    /// Run the Class A collect and pack phase for this rebuild.
    #[doc(hidden)]
    pub fn collect(&self, cancel: Option<&AtomicBool>) -> Result<(), QueryError> {
        self.query.finalize_sh_unsorted_cancellable(cancel)?;
        Ok(())
    }

    /// Publish the rebuilt head, re-arm write-behind, and admit readers again.
    #[doc(hidden)]
    pub fn publish(self) -> Result<(), QueryError> {
        self.publish_observed(|_| {})
    }

    /// Like [`Self::publish`], invoking `on_serving` right after readers are
    /// re-admitted and before the degraded marker is cleared.
    #[doc(hidden)]
    pub fn publish_observed(self, on_serving: impl FnOnce(&Query)) -> Result<(), QueryError> {
        let q = self.query;
        {
            let _commit = q.lock_tip_commit()?;
            let appender = q.sh.appender.lock().unwrap();
            q.sh_run.refresh_seal();
            q.sync_sh_seal_from_include_hwm_locked()?;
            q.sync_sh_publish()?;
            // Re-arm while still degraded: readers are admitted only once
            // the heights after the collect are in the RAM head, and the
            // held appender cannot drop those jobs as degraded first.
            if let Err(e) = q.requeue_sh_writebehind() {
                drop(appender);
                // Still flagged: this drops what the walk queued. Name the
                // re-arm, since the flag being set skips the reason update.
                let reason = format!("rebuild re-arm failed: {e}");
                q.mark_sh_degraded(&reason);
                *q.sh_degraded
                    .reason
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = Some(reason);
                return Err(e);
            }
            q.sh_bump_generation();
            q.sh_degraded.flag.store(false, Ordering::Release);
            drop(appender);
            on_serving(q);
            if let Err(e) = q.clear_sh_degraded_marker() {
                // Kept: the next open wipes a healthy index, which is safe.
                rbitcoin_log::warn!("scripthash degraded marker not removed: {e}");
            }
            *q.sh_degraded
                .reason
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = None;
        }
        rbitcoin_log::warn!(
            "scripthash index: rebuild done in {:?}; address routes serve again",
            self.t0.elapsed()
        );
        q.request_sh_promote();
        Ok(())
    }
}

/// One supervisor pass while the index is degraded. `backoff` is the wait
/// after the next failure: it doubles on a failure and resets on a rebuild.
/// Every wait ends at `stop`.
#[doc(hidden)]
pub fn sh_rebuild_pass(query: &Query, stop: &AtomicBool, backoff: &mut Duration) {
    if !query.sh_auto_rebuild() {
        query.sh_wait_unless_stopped(IDLE_WAIT, stop);
        return;
    }
    match query.rebuild_sh_if_degraded(Some(stop)) {
        Ok(true) => *backoff = REBUILD_BACKOFF_INITIAL,
        // Flagged but not rebuildable (index switched off): do not spin.
        Ok(false) => query.sh_wait_unless_stopped(IDLE_WAIT, stop),
        Err(StoreError::Cancelled(_)) => {}
        Err(e) => {
            query
                .sh_degraded
                .rebuild_failures
                .fetch_add(1, Ordering::SeqCst);
            rbitcoin_log::error!("scripthash index rebuild failed: {e}; retrying");
            query.sh_wait_unless_stopped(*backoff, stop);
            *backoff = (*backoff * 2).min(REBUILD_BACKOFF_MAX);
        }
    }
}

/// Supervisor: rebuild whenever the index degrades. One thread per node. It
/// is joined at shutdown, so every wait here ends at `stop`.
pub fn spawn_sh_rebuild_supervisor(
    query: std::sync::Arc<Query>,
    stop: std::sync::Arc<AtomicBool>,
) -> std::thread::JoinHandle<()> {
    std::thread::Builder::new()
        .name("rbtc-sh-rebuild".into())
        .spawn(move || {
            let mut backoff = REBUILD_BACKOFF_INITIAL;
            while !stop.load(Ordering::Relaxed) {
                if query.wait_sh_degraded(STOP_POLL, &stop) {
                    sh_rebuild_pass(&query, &stop, &mut backoff);
                }
            }
        })
        .expect("spawn sh rebuild supervisor")
}
