//! Tip confirm / connect / disconnect.

use super::*;
use std::sync::atomic::Ordering;

/// One height of SH creates waiting for the Class B appender.
pub struct ShPendingJob {
    pub height: Height,
    pub header_fk: Fk,
    pub min_create_fk: u64,
    pub records: Vec<ScriptHashRecord>,
}

/// Create fks in one block are one strong range when each key is the next integer.
#[doc(hidden)]
pub fn tx_fks_are_contiguous(tx_fks: &[Fk]) -> bool {
    tx_fks
        .windows(2)
        .all(|w| w[1].0 == w[0].0.saturating_add(1))
}

#[doc(hidden)]
pub fn index_sh_ram_head(head: &mut HashMap<[u8; 32], Vec<Fk>>, job: &ShPendingJob) {
    for r in &job.records {
        head.entry(r.scripthash).or_default().push(r.create_tx_fk);
    }
}

pub(crate) struct ShPublishGuard<'a>(&'a std::sync::atomic::AtomicU64);

impl<'a> ShPublishGuard<'a> {
    fn enter(seq: &'a std::sync::atomic::AtomicU64) -> Self {
        seq.fetch_add(1, Ordering::Relaxed);
        std::sync::atomic::fence(Ordering::Release);
        Self(seq)
    }
}

impl Drop for ShPublishGuard<'_> {
    fn drop(&mut self) {
        std::sync::atomic::fence(Ordering::Release);
        self.0.fetch_add(1, Ordering::Release);
    }
}

impl Query {
    /// Odd `publish_seq` for one header write. Drop turns it even again.
    pub(crate) fn enter_sh_publish(&self) -> ShPublishGuard<'_> {
        ShPublishGuard::enter(&self.sh.publish_seq)
    }
}

/// Outputs removed from one scripthash on disconnect, plus spends of a history key.
#[derive(Default)]
struct UnlinkAcc {
    fks: Vec<Fk>,
    /// Transaction fks that pay this script in the disconnected block.
    pays: Vec<u64>,
    funded_n: i64,
    funded_sum: i64,
    spent_n: i64,
    spent_sum: i64,
}

/// One history key's rows in a single connected block.
#[derive(Default)]
struct HistoryBlock {
    rows: std::collections::BTreeMap<u64, bool>,
    funded_n: i64,
    funded_sum: i64,
    spent_n: i64,
    spent_sum: i64,
}

fn note_history_fund(row: &mut HistoryBlock, fk: Fk, value: u64) -> Result<(), StoreError> {
    row.rows.insert(fk.0, true);
    row.funded_n = row
        .funded_n
        .checked_add(1)
        .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?;
    let value = i64::try_from(value).map_err(|_| StoreError::Corrupt("output value too large"))?;
    row.funded_sum = row
        .funded_sum
        .checked_add(value)
        .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?;
    Ok(())
}

fn note_history_spend(row: &mut HistoryBlock, fk: Fk, value: u64) -> Result<(), StoreError> {
    row.rows.entry(fk.0).or_insert(false);
    row.spent_n = row
        .spent_n
        .checked_add(1)
        .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?;
    let value = i64::try_from(value).map_err(|_| StoreError::Corrupt("output value too large"))?;
    row.spent_sum = row
        .spent_sum
        .checked_add(value)
        .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?;
    Ok(())
}

fn build_unlink_groups(
    by_sh: HashMap<[u8; 32], UnlinkAcc>,
) -> Vec<rbitcoin_store::scripthash::unlink::ShUnlinkGroup> {
    let mut groups = Vec::with_capacity(by_sh.len());
    for (sh, acc) in by_sh {
        let mut fks = acc.fks;
        fks.sort_by_key(|fk| fk.0);
        fks.dedup();
        let mut pays = acc.pays;
        pays.sort_unstable();
        pays.dedup();
        let pay_rows = fks
            .iter()
            .filter(|fk| pays.binary_search(&fk.0).is_ok())
            .count() as u32;
        let dropped = (pay_rows != fks.len() as u32).then_some(pay_rows);
        groups.push((
            sh,
            fks,
            rbitcoin_store::scripthash_pages::ShStatDelta {
                funded_txo_count: acc.funded_n,
                funded_txo_sum: acc.funded_sum,
                spent_txo_count: acc.spent_n,
                spent_txo_sum: acc.spent_sum,
            },
            dropped,
        ));
    }
    groups
}

/// A pending scripthash job at `from` or above is dropped on a reorg.
///
/// `drop_sh_pending_from` is the connect path. Net disconnect reaches it.
#[doc(hidden)]
pub fn sh_pending_height_dropped(job_h: u32, from: u32) -> bool {
    if job_h > from {
        return true;
    }
    job_h == from
}

#[doc(hidden)]
pub fn unindex_sh_ram_head(head: &mut HashMap<[u8; 32], Vec<Fk>>, job: &ShPendingJob) {
    for r in &job.records {
        let Some(v) = head.get_mut(&r.scripthash) else {
            continue;
        };
        if let Some(i) = v.iter().position(|fk| *fk == r.create_tx_fk) {
            v.swap_remove(i);
        }
        if v.is_empty() {
            head.remove(&r.scripthash);
        }
    }
}

/// One height ready for Class C (header + body already archived).
///
/// Callers that already resolved `header_fk` / `tx_fks` (e.g. multi-block confirm)
/// pass them here to avoid redoing hash lookups.
#[derive(Debug, Clone)]
pub struct ConfirmPrepared {
    pub height: Height,
    pub header_fk: Fk,
    pub tx_fks: Vec<Fk>,
    /// Block hash. Published as the tip when this run extends `confirmed[]`.
    pub hash: [u8; 32],
}

/// Last tip a Class A seal made durable (`u32::MAX` = none).
///
/// [`Self::landed`] is the only upward move, and it takes the height the
/// seal returned. [`Self::shrunk_to`] stores a disconnect tip only when
/// that tip is below the current seal, so an unsealed block cannot become
/// the seqsigwit prune anchor.
pub struct SealedTip(std::sync::atomic::AtomicU32);

impl SealedTip {
    pub fn at_open(tip: Option<Height>) -> Self {
        Self(std::sync::atomic::AtomicU32::new(
            tip.map(|h| h.0).unwrap_or(u32::MAX),
        ))
    }

    pub fn get(&self) -> Option<Height> {
        match self.0.load(Ordering::Acquire) {
            u32::MAX => None,
            h => Some(Height(h)),
        }
    }

    fn store(&self, height: Option<Height>) {
        let v = height.map(|h| h.0).unwrap_or(u32::MAX);
        self.0.store(v, Ordering::Release);
    }

    pub fn landed(&self, height: Height) {
        self.store(Some(height));
    }

    pub fn shrunk_to(&self, now: Option<Height>) {
        match self.get() {
            None => self.store(now),
            Some(sealed) if now.is_none_or(|tip| tip.0 < sealed.0) => self.store(now),
            Some(_) => {}
        }
    }

    /// Height prune may advance to. `landed` is the height this flush sealed.
    /// `before` fills in only when this process has not sealed a tip yet.
    pub fn for_prune(&self, before: Option<Height>, landed: Option<Height>) -> Option<Height> {
        if let Some(height) = landed {
            self.landed(height);
            return Some(height);
        }
        if let Some(height) = self.get() {
            return Some(height);
        }
        self.store(before);
        before
    }
}

/// IBD tip barrier. One `rbtc-tip-flush` thread runs each barrier; the next
/// `tip_commit` taker waits for the in-flight one.
#[derive(Default)]
pub enum TipFlush {
    #[default]
    Idle,
    /// Committed batches no barrier has covered yet. IBD starts one barrier
    /// per [`Query::IBD_TIP_SEAL_PERIOD`], not one per batch.
    Owed,
    Running(InflightFlush),
    Failed,
}

/// Run the IBD barrier and note when it finished: [`Query::flush_tip`] paces
/// the next one from there.
fn seal_tip(
    store: &Store,
    sealed: &std::sync::Mutex<Option<std::time::Instant>>,
) -> Result<Option<Height>, StoreError> {
    let landed = store.flush_class_c_tip()?;
    *sealed.lock().unwrap_or_else(|e| e.into_inner()) = Some(std::time::Instant::now());
    Ok(landed)
}

pub struct InflightFlush {
    rx: std::sync::mpsc::Receiver<Result<Option<Height>, StoreError>>,
    done: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl InflightFlush {
    fn still_running(&self) -> bool {
        !self.done.load(Ordering::Acquire)
    }
}

pub struct TipFlushJob {
    reply: std::sync::mpsc::Sender<Result<Option<Height>, StoreError>>,
    done: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

/// The confirm engine's Class C barrier thread. Tests start it on the first
/// IBD flush. Tip mode does not use it.
pub struct TipFlushWorker {
    tx: std::sync::Mutex<Option<std::sync::mpsc::Sender<TipFlushJob>>>,
    thread: std::sync::Mutex<Option<std::thread::JoinHandle<()>>>,
    /// When the last IBD barrier finished, on this thread or inline.
    sealed: Arc<std::sync::Mutex<Option<std::time::Instant>>>,
    /// Live threads of this worker. A second spawn would leave this above one.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    alive: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// Linux tid of this worker. Zero until the thread publishes it.
    #[cfg(all(debug_assertions, feature = "testutil", target_os = "linux"))]
    os_tid: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// Set after `os_tid` is stored. The name is already the builder name.
    #[cfg(all(debug_assertions, feature = "testutil", target_os = "linux"))]
    published: std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    /// Set when `join_tip_flush` is blocked on the in-flight barrier.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    blocked: std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
}

impl Default for TipFlushWorker {
    fn default() -> Self {
        Self {
            tx: std::sync::Mutex::new(None),
            thread: std::sync::Mutex::new(None),
            sealed: Arc::new(std::sync::Mutex::new(None)),
            #[cfg(all(debug_assertions, feature = "testutil"))]
            alive: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            #[cfg(all(debug_assertions, feature = "testutil", target_os = "linux"))]
            os_tid: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            #[cfg(all(debug_assertions, feature = "testutil", target_os = "linux"))]
            published: std::sync::Arc::new((
                std::sync::Mutex::new(false),
                std::sync::Condvar::new(),
            )),
            #[cfg(all(debug_assertions, feature = "testutil"))]
            blocked: std::sync::Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new())),
        }
    }
}

/// Decrements the worker's live count when the barrier thread exits.
#[cfg(all(debug_assertions, feature = "testutil"))]
struct TipFlushAlive(std::sync::Arc<std::sync::atomic::AtomicUsize>);

#[cfg(all(debug_assertions, feature = "testutil"))]
impl TipFlushAlive {
    fn arm(alive: std::sync::Arc<std::sync::atomic::AtomicUsize>) -> Self {
        alive.fetch_add(1, Ordering::Release);
        Self(alive)
    }
}

#[cfg(all(debug_assertions, feature = "testutil"))]
impl Drop for TipFlushAlive {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

#[cfg(target_os = "linux")]
fn linux_task_id() -> Option<u64> {
    let path = std::fs::read_link("/proc/thread-self").ok()?;
    path.file_name()?.to_str()?.parse().ok()
}

thread_local! {
    static TIP_MOVE_HOOK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Run `body` with `hook` armed on this thread. A confirm commit on this
/// thread that is about to move the tip calls `hook` first, before any write
/// a reader can see at the new tip (strong marks, `confirmed[]`, the
/// published tip, scripthash records). A commit that finds its blocks
/// already confirmed does not call it. The hook that was armed before is
/// back when `body` returns or unwinds.
///
/// The tip-follow connect uses it to start the API settle window at the tip
/// move rather than at the start of block validation.
pub fn with_tip_move_hook<R>(hook: Box<dyn FnMut()>, body: impl FnOnce() -> R) -> R {
    struct Restore(Option<Box<dyn FnMut()>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let prev = self.0.take();
            TIP_MOVE_HOOK.with(|h| *h.borrow_mut() = prev);
        }
    }
    let prev = TIP_MOVE_HOOK.with(|h| h.borrow_mut().replace(hook));
    let _restore = Restore(prev);
    body()
}

/// See [`Query::set_tip_move_reads_held`].
#[cfg(debug_assertions)]
#[doc(hidden)]
pub type TipMoveReadsHeld = std::sync::Arc<dyn Fn() -> bool + Send + Sync>;

fn note_tip_move() {
    TIP_MOVE_HOOK.with(|h| {
        if let Some(hook) = h.borrow_mut().as_mut() {
            hook();
        }
    });
}

impl Query {
    /// Debug builds: register the check `assert_tip_move_reads_held`
    /// runs. The mempool registers one that is true when no block connect
    /// hold is out or the API settle generation is odd.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn set_tip_move_reads_held(&self, check: Option<TipMoveReadsHeld>) {
        *self
            .tip_move_reads_held
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = check;
    }

    /// Debug builds: a write a reader sees at the new tip (strong marks,
    /// `confirmed[]`, the published tip) made while a block connect's hold
    /// is out must find API reads held. Checked on whatever thread makes the
    /// write, so a tip move outside the connect's settle window fails here
    /// even if the tip-move hook never ran for it.
    #[inline]
    fn assert_tip_move_reads_held(&self, at: &str) {
        #[cfg(debug_assertions)]
        {
            let check = self
                .tip_move_reads_held
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some(check) = check {
                assert!(check(), "{at} under a connect hold with API reads not held");
            }
        }
        #[cfg(not(debug_assertions))]
        let _ = at;
    }

    /// Tip hash from the last confirm or disconnect, if it still matches `height`.
    pub fn published_tip(&self) -> Option<PublishedTip> {
        self.published_tip.load_full().as_deref().copied()
    }

    /// Publish `hash` as the confirmed tip at `height`. Called in the same
    /// confirm that advanced `confirmed[]`, before the Class C flush.
    pub fn publish_confirmed_tip(&self, height: u32, hash: [u8; 32]) {
        self.publish_confirmed_rows(&[(hash, height)]);
    }

    /// Publish `rows` (height order) as the new tip and index every height
    /// from the previous index tip through the last row, when that span is
    /// contiguous. A gap still waits for the catch-up walk.
    pub fn publish_confirmed_rows(&self, rows: &[([u8; 32], u32)]) {
        let Some(&(hash, height)) = rows.last() else {
            return;
        };
        self.assert_tip_move_reads_held("tip publish");
        self.published_tip
            .store(Some(std::sync::Arc::new(PublishedTip { height, hash })));
        let gen = self.disconnect_gen.load(Ordering::Acquire);
        let expected = self.read_height_index(|index| index.tip);
        let start = match expected {
            None => {
                if rows.len() == 1 && height == 0 {
                    let _ = self.extend_height_index(rows, 0, None, false, gen);
                }
                return;
            }
            Some(prev) => prev.saturating_add(1),
        };
        if height < start {
            return;
        }
        let mut seq = Vec::with_capacity((height - start) as usize + 1);
        for h in start..=height {
            let Some(row) = rows.iter().find(|(_, rh)| *rh == h) else {
                return;
            };
            seq.push(*row);
        }
        if self.extend_height_index(&seq, height, expected, false, gen) {
            // Same counter the catch-up walk records, so a span publish is
            // still an incremental extend and not a silent index update.
            crate::note_confirm(&self.confirm_stats().height_index_delta_n, seq.len() as u64);
        }
    }

    pub fn clear_published_tip(&self) {
        self.published_tip.store(None);
    }

    /// Block until the in-flight tip flush or disconnect releases the commit,
    /// then join an IBD tip flush that is still running and seal an owed one.
    pub fn lock_tip_commit(&self) -> Result<std::sync::MutexGuard<'_, ()>, QueryError> {
        let commit = self.tip_commit.lock().unwrap_or_else(|e| e.into_inner());
        self.join_tip_flush()?;
        Ok(commit)
    }

    /// [`Self::lock_tip_commit`] for a confirm batch. A paced IBD batch
    /// leaves an owed barrier owed: its own [`Self::flush_tip`] decides.
    fn lock_batch_commit(&self) -> Result<std::sync::MutexGuard<'_, ()>, QueryError> {
        let commit = self.tip_commit.lock().unwrap_or_else(|e| e.into_inner());
        if !(self.tip_flush_owed() && self.paces_tip_flush()?) {
            self.join_tip_flush()?;
        }
        Ok(commit)
    }

    fn tip_flush_owed(&self) -> bool {
        matches!(
            &*self.tip_flush.lock().unwrap_or_else(|e| e.into_inner()),
            TipFlush::Owed
        )
    }

    /// An IBD batch that commits less than this long after the last tip
    /// barrier finished leaves its barrier owed. A kill loses the batches
    /// committed since that barrier, and restart downloads them again.
    pub const IBD_TIP_SEAL_PERIOD: std::time::Duration = std::time::Duration::from_secs(2);

    /// A batch may leave its barrier owed only while the confirm writer is
    /// attached (it seals when it idles or exits) and every barrier table is
    /// a RAM image, so the unsealed commits have written nothing to disk.
    /// Seqsigwit prune keeps its window below the sealed tip and is not paced.
    fn paces_tip_flush(&self) -> Result<bool, QueryError> {
        Ok(!self.index_mode()?.is_tip()
            && self.confirm_write_attached()
            && !self.prune_seqsigwit()
            && self.store.class_c_in_ram())
    }

    /// Run the barrier that paced batches left owed. The confirm writer
    /// calls this when it has no batch to write, and when it exits.
    pub fn seal_owed_tip(&self) -> Result<(), QueryError> {
        let _commit = self.tip_commit.lock().unwrap_or_else(|e| e.into_inner());
        if !self.tip_flush_owed() {
            return Ok(());
        }
        self.join_tip_flush()
    }

    /// `None` while a confirm flush or disconnect holds the commit, while an
    /// IBD tip flush is still running or owed (this starts the owed one), or
    /// after one failed.
    /// Rewind uses this so the orchestration task does not wait on that disk.
    pub fn try_lock_tip_commit(&self) -> Option<std::sync::MutexGuard<'_, ()>> {
        let commit = match self.tip_commit.try_lock() {
            Ok(g) => g,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return None,
        };
        let running = matches!(
            &*self.tip_flush.lock().unwrap_or_else(|e| e.into_inner()),
            TipFlush::Running(job) if job.still_running()
        );
        if running {
            return None;
        }
        if self.tip_flush_owed() {
            let _ = self.spawn_tip_flush();
            return None;
        }
        if self.join_tip_flush().is_err() {
            return None;
        }
        Some(commit)
    }

    /// Wait for the IBD tip barrier, or run the one that is owed. Its failure
    /// sticks: a failed `fsync` is not retried, so every later commit fails
    /// until restart.
    pub fn join_tip_flush(&self) -> Result<(), QueryError> {
        let mut state = self.tip_flush.lock().unwrap_or_else(|e| e.into_inner());
        let flushed = match std::mem::take(&mut *state) {
            TipFlush::Idle => return Ok(()),
            TipFlush::Failed => Err(StoreError::io(
                self.store.path(),
                std::io::Error::other("an earlier IBD tip flush failed; restart the node"),
            )),
            TipFlush::Owed => seal_tip(&self.store, &self.tip_flush_worker.sealed),
            TipFlush::Running(flush) => {
                #[cfg(all(debug_assertions, feature = "testutil"))]
                self.note_tip_commit_blocked();
                let t = std::time::Instant::now();
                let r = flush
                    .rx
                    .recv()
                    .unwrap_or(Err(StoreError::Corrupt("IBD tip flush thread panicked")));
                crate::note_confirm(
                    &self.confirm_stats().write_tip_flush_wait_ns,
                    t.elapsed().as_nanos() as u64,
                );
                r
            }
        };
        match flushed {
            Ok(landed) => {
                if let Some(h) = landed {
                    self.sealed_tip.landed(h);
                }
                Ok(())
            }
            Err(e) => {
                *state = TipFlush::Failed;
                Err(e)
            }
        }
    }

    /// L2 write-behind barrier: the complete-or-fail Class C image to disk.
    /// Tip mode returns after it. IBD returns before it and may dequeue the
    /// RAM body queue, and a paced batch ([`Self::paces_tip_flush`]) leaves
    /// it owed while the last barrier finished less than
    /// [`Self::IBD_TIP_SEAL_PERIOD`] ago: a kill then loses the unsealed
    /// batches to download again. Returns the last sealed tip. Seqsigwit
    /// prune keeps its window below that tip.
    #[doc(hidden)]
    pub fn flush_tip(&self, before: Option<Height>) -> Result<Option<Height>, QueryError> {
        self.require_pruned_keep_spills()?;
        if self.index_mode()?.is_tip() {
            let landed = self.store.flush_class_c_tip()?;
            return Ok(self.sealed_tip.for_prune(before, landed));
        }
        let sealed = *self
            .tip_flush_worker
            .sealed
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if sealed.is_some_and(|at| at.elapsed() < Self::IBD_TIP_SEAL_PERIOD)
            && self.paces_tip_flush()?
        {
            *self.tip_flush.lock().unwrap_or_else(|e| e.into_inner()) = TipFlush::Owed;
            return Ok(self.sealed_tip.for_prune(before, None));
        }
        self.spawn_tip_flush()?;
        Ok(self.sealed_tip.for_prune(before, None))
    }

    /// IBD: the next batch's archive and checks run while this batch's
    /// barrier syncs. That batch's commit joins it first, so the disk order
    /// stays the same. One thread serves every barrier.
    #[doc(hidden)]
    pub fn spawn_tip_flush(&self) -> Result<(), QueryError> {
        if self.tip_flush_spawn_fails() {
            return self.flush_tip_inline("test hook: no tip flush thread");
        }
        self.ensure_tip_flush_worker();
        let (reply_tx, reply_rx) = std::sync::mpsc::channel();
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let job = TipFlushJob {
            reply: reply_tx,
            done: Arc::clone(&done),
        };
        let sent = {
            let tx = self
                .tip_flush_worker
                .tx
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match tx.as_ref() {
                Some(tx) => tx.send(job).is_ok(),
                None => false,
            }
        };
        if sent {
            let mut state = self.tip_flush.lock().unwrap_or_else(|e| e.into_inner());
            *state = TipFlush::Running(InflightFlush { rx: reply_rx, done });
            return Ok(());
        }
        self.flush_tip_inline("rbtc-tip-flush is not running")
    }

    fn flush_tip_inline(&self, why: &str) -> Result<(), QueryError> {
        rbitcoin_log::warn!("store: no IBD tip flush thread ({why}); flushing inline");
        let mut state = self.tip_flush.lock().unwrap_or_else(|e| e.into_inner());
        *state = TipFlush::Idle;
        match seal_tip(&self.store, &self.tip_flush_worker.sealed) {
            Ok(Some(h)) => {
                self.sealed_tip.landed(h);
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(e) => {
                *state = TipFlush::Failed;
                Err(e)
            }
        }
    }

    /// Start the IBD barrier thread if this query does not already have one.
    #[doc(hidden)]
    pub fn ensure_tip_flush_worker(&self) {
        let mut slot = self
            .tip_flush_worker
            .thread
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if slot.is_some() {
            return;
        }
        let (tx, rx) = std::sync::mpsc::channel();
        *self
            .tip_flush_worker
            .tx
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(tx);
        let store = Arc::clone(&self.store);
        let sealed = Arc::clone(&self.tip_flush_worker.sealed);
        #[cfg(all(debug_assertions, feature = "testutil"))]
        let hold = Arc::clone(&self.tip_flush_hold);
        #[cfg(all(debug_assertions, feature = "testutil"))]
        let alive = Arc::clone(&self.tip_flush_worker.alive);
        #[cfg(all(debug_assertions, feature = "testutil", target_os = "linux"))]
        let os_tid = Arc::clone(&self.tip_flush_worker.os_tid);
        #[cfg(all(debug_assertions, feature = "testutil", target_os = "linux"))]
        let published = Arc::clone(&self.tip_flush_worker.published);
        let handle = std::thread::Builder::new()
            .name("rbtc-tip-flush".into())
            .spawn(move || {
                #[cfg(all(debug_assertions, feature = "testutil"))]
                let _alive = TipFlushAlive::arm(alive);
                #[cfg(all(debug_assertions, feature = "testutil", target_os = "linux"))]
                if let Some(tid) = linux_task_id() {
                    os_tid.store(tid, Ordering::Release);
                    let (lock, cv) = &*published;
                    *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
                    cv.notify_all();
                }
                while let Ok(job) = rx.recv() {
                    // Pause after the flush excludes stores, not before it starts.
                    #[cfg(all(debug_assertions, feature = "testutil"))]
                    rbitcoin_store::bind_tip_flush_hold(Some(Arc::clone(&hold)));
                    let result = seal_tip(&store, &sealed);
                    #[cfg(all(debug_assertions, feature = "testutil"))]
                    rbitcoin_store::bind_tip_flush_hold(None);
                    let _ = job.reply.send(result);
                    job.done.store(true, Ordering::Release);
                }
            })
            .expect("rbtc-tip-flush thread");
        *slot = Some(handle);
    }

    /// Drop the job sender and join the barrier thread.
    #[doc(hidden)]
    pub fn stop_tip_flush_worker(&self) {
        let mut slot = self
            .tip_flush_worker
            .thread
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *self
            .tip_flush_worker
            .tx
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        if let Some(handle) = slot.take() {
            let _ = handle.join();
        }
    }

    #[cfg(all(debug_assertions, feature = "testutil"))]
    #[doc(hidden)]
    pub fn tip_flush_spawn_fails(&self) -> bool {
        self.tip_flush_spawn_fail.swap(false, Ordering::SeqCst)
    }

    #[cfg(not(all(debug_assertions, feature = "testutil")))]
    #[doc(hidden)]
    pub fn tip_flush_spawn_fails(&self) -> bool {
        false
    }

    /// Live `rbtc-tip-flush` threads of this query. Other queries do not count.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    #[doc(hidden)]
    pub fn tip_flush_alive(&self) -> usize {
        self.tip_flush_worker
            .alive
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Linux tid once the barrier thread has published it and its name.
    #[cfg(all(debug_assertions, feature = "testutil", target_os = "linux"))]
    #[doc(hidden)]
    pub fn wait_tip_flush_published(&self, timeout: std::time::Duration) -> Option<u64> {
        let (lock, cv) = &*self.tip_flush_worker.published;
        let mut ready = lock.lock().unwrap_or_else(|e| e.into_inner());
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if *ready {
                let tid = self.tip_flush_os_tid();
                return (tid != 0).then_some(tid);
            }
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                return None;
            }
            let (guard, status) = cv
                .wait_timeout(ready, left)
                .unwrap_or_else(|e| e.into_inner());
            ready = guard;
            if status.timed_out() && !*ready {
                return None;
            }
        }
    }

    /// Linux tid of this query's barrier thread, or zero before it publishes.
    #[cfg(all(debug_assertions, feature = "testutil", target_os = "linux"))]
    #[doc(hidden)]
    pub fn tip_flush_os_tid(&self) -> u64 {
        self.tip_flush_worker
            .os_tid
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[cfg(all(debug_assertions, feature = "testutil"))]
    fn note_tip_commit_blocked(&self) {
        let (lock, cv) = &*self.tip_flush_worker.blocked;
        let mut blocked = lock.lock().unwrap_or_else(|e| e.into_inner());
        *blocked = true;
        cv.notify_all();
    }

    /// `true` once a commit is inside [`Self::join_tip_flush`] for a running barrier.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    #[doc(hidden)]
    pub fn wait_tip_commit_blocked(&self, timeout: std::time::Duration) -> bool {
        let (lock, cv) = &*self.tip_flush_worker.blocked;
        let mut blocked = lock.lock().unwrap_or_else(|e| e.into_inner());
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if *blocked {
                return true;
            }
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                return false;
            }
            let (guard, status) = cv
                .wait_timeout(blocked, left)
                .unwrap_or_else(|e| e.into_inner());
            blocked = guard;
            if status.timed_out() && !*blocked {
                return false;
            }
        }
    }

    /// IBD tip flush threads pause after they exclude stores, until this flag clears.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    #[doc(hidden)]
    pub fn hold_tip_flushes(&self) -> Arc<rbitcoin_store::TipFlushHold> {
        self.tip_flush_hold.store(true, Ordering::SeqCst);
        Arc::clone(&self.tip_flush_hold)
    }

    /// The next IBD tip flush thread fails to start.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    #[doc(hidden)]
    pub fn fail_next_tip_flush_spawn(&self) {
        self.tip_flush_spawn_fail.store(true, Ordering::SeqCst);
    }

    /// One header read at open, so the first orchestration pass does not
    /// re-read the tip. Later tips come from [`Self::publish_confirmed_tip`].
    /// A tip height with no header row is corrupt: leaving the snapshot empty
    /// would make every later `tip_hash` miss.
    pub fn seed_published_tip(&self) -> Result<(), QueryError> {
        let Some(tip) = self.tip_height() else {
            self.clear_published_tip();
            return Ok(());
        };
        let Some((_, rec)) = self.header_at_height(tip)? else {
            return Err(StoreError::Corrupt("confirmed tip has no header"));
        };
        self.publish_confirmed_tip(tip.0, rec.hash);
        Ok(())
    }

    pub fn confirm_block(&self, height: Height, header_hash: &[u8; 32]) -> Result<Fk, QueryError> {
        let annotate_pending = self
            .store
            .spend_annotate_pending()
            .is_some_and(|pending| pending <= height.0);
        if let Some(h) = self.height_of_hash(header_hash)? {
            if h == height {
                if let Some((fk, _)) = self.get_header_by_hash(header_hash)? {
                    // Same header at this height, but the witness file or spend
                    // annotations are still pending. Fall through and finish them.
                    if self.pruned_spill_covers(fk)? && !annotate_pending {
                        return Ok(fk);
                    }
                }
            }
        }

        let (header_fk, _rec) = self
            .get_header_by_hash(header_hash)?
            .ok_or(StoreError::NotFound)?;
        let tx_fks = self
            .store
            .header_txs
            .get_list(header_fk)?
            .ok_or(StoreError::Corrupt("confirm without archived body"))?;

        let prepared = ConfirmPrepared {
            height,
            header_fk,
            tx_fks,
            hash: *header_hash,
        };
        let prior_pending = self.store.spend_annotate_pending();
        let pending = self.store.note_spend_annotate_pending(height.0);
        let out = self
            .confirm_blocks_run(std::slice::from_ref(&prepared))
            .inspect_err(|_| {
                let unpublished =
                    matches!(self.store.confirmed.get(height), Ok(got) if got != Some(header_fk));
                if prior_pending.is_none() && unpublished {
                    self.store.clear_spend_annotate_pending(pending);
                }
            })?;
        self.annotate_spends_for_confirmed(std::slice::from_ref(&prepared))?;
        if prior_pending.is_none_or(|h| h >= height.0)
            && self.tip_height().is_some_and(|tip| height >= tip)
        {
            self.store.clear_spend_annotate_pending(pending);
        }
        Ok(out[0])
    }

    /// Class C-only abs-meta annotate. Wire confirm uses `post_commit` instead;
    /// do not call from [`Self::confirm_blocks_run_with_create_pins`].
    #[doc(hidden)]
    pub fn annotate_spends_for_confirmed(
        &self,
        items: &[ConfirmPrepared],
    ) -> Result<(), QueryError> {
        if !self.spend_index_enabled() {
            return Ok(());
        }
        let mut abs_edges: Vec<(u64, Fk, u32, Fk, u32)> = Vec::new();
        for item in items {
            for &spend_fk in &item.tx_fks {
                let tx = self.get_tx(spend_fk)?;
                let ins = self.tx_input_run_class_a(spend_fk, &tx)?;
                for (vin, inp) in ins.into_iter().enumerate() {
                    if inp.is_coinbase() {
                        continue;
                    }
                    let create_fk = if inp.create_fk().is_null() {
                        self.store
                            .get_fk_by_txid_tip(&inp.prev_txid)?
                            .unwrap_or(Fk::NULL)
                    } else {
                        self.store
                            .connected_row(inp.create_fk(), item.height.0)?
                            .ok_or(StoreError::Corrupt(
                                "invariant: spend annotate parent not connected",
                            ))?
                    };
                    if create_fk.is_null() {
                        continue;
                    }
                    let (off, len) = self.store.tx_spent_range(create_fk)?;
                    let abs = rbitcoin_store::spent_abs(off, inp.prev_index());
                    if abs.saturating_add(rbitcoin_store::OutputRecord::SPENT_SLOT_LEN as u64)
                        > off.saturating_add(len)
                    {
                        return Err(StoreError::Corrupt(
                            "invariant: confirm_block spend slot OOB",
                        ));
                    }
                    abs_edges.push((abs, create_fk, inp.prev_index(), spend_fk, vin as u32));
                }
            }
        }
        if abs_edges.is_empty() {
            return Ok(());
        }
        let cold = {
            self.store.wait_spend_edge_room()?;
            let _utxo_view = self.store.hold_utxo_view();
            self.store.put_spend_batch_by_abs_meta(&abs_edges)?
        };
        if !cold.is_empty() {
            return Err(StoreError::Corrupt(
                "invariant: confirm_block spend annotate abs cold",
            ));
        }
        Ok(())
    }

    /// Confirm a contiguous tip-extension run of already-archived bodies.
    ///
    /// Skips per-block `height_of_hash` / `get_header_by_hash` (caller supplies fks).
    ///
    /// # Class C write order (crash atomicity)
    ///
    /// Per block we write `strong_tx`, then **last** advance `confirmed[]` for
    /// the whole run. Scripthash creates are enqueued after that commit and
    /// applied by [`Self::apply_sh_pending`]. The confirmed tip is the commit
    /// point: [`rbitcoin_store::Store::spenders`] /
    /// [`rbitcoin_store::Store::is_confirmed_strong`] only treat a spend as
    /// best-chain once the height fence (confirmed + header_txs) contains the
    /// spender. A hard kill after strong bits but before tip advance leaves
    /// recoverable state — open repairs strong not on the fence, and re-confirm
    /// of tip+1 does not see false PrevoutSpent.
    ///
    /// # Spend annotations
    ///
    /// When `spend_index` is on, durable spend annotations land on create outputs
    /// (schema v5+). Wire confirm (`post_commit`) writes them after Class C.
    /// [`Self::confirm_block`] does the same abs-meta annotate for the Query
    /// Class C-only path. [`Self::confirm_blocks_run`] itself does not annotate
    /// (the wire write stage would double-walk).
    pub fn confirm_blocks_run(&self, items: &[ConfirmPrepared]) -> Result<Vec<Fk>, QueryError> {
        self.confirm_blocks_run_with_create_pins(items, None, &[])
    }

    /// The run must be contiguous, start at tip+1 (genesis on an empty
    /// chain), and name real headers. `Some(fk)` is a one-block retry of the
    /// block already confirmed at that height.
    #[doc(hidden)]
    pub fn check_run_extends_tip(
        &self,
        items: &[ConfirmPrepared],
    ) -> Result<Option<Fk>, QueryError> {
        for w in items.windows(2) {
            if w[1].height.0 != w[0].height.0.saturating_add(1) {
                return Err(StoreError::Corrupt("confirm run not contiguous heights"));
            }
        }

        match self.tip_height() {
            None => {
                if items[0].height != Height::GENESIS {
                    return Err(StoreError::Corrupt("first block must be genesis height"));
                }
            }
            Some(tip) => {
                let expect = tip.next().ok_or(StoreError::Corrupt("height overflow"))?;
                if items[0].height != expect {
                    if items.len() == 1 {
                        if let Some(fk) = self.store.confirmed.get(items[0].height)? {
                            if fk == items[0].header_fk {
                                return Ok(Some(fk));
                            }
                        }
                    }
                    return Err(StoreError::Stale("connect height not tip+1"));
                }
            }
        }

        for item in items {
            if item.header_fk.is_null() {
                return Err(StoreError::InvalidFk);
            }
        }
        Ok(None)
    }

    /// Pending or stored create range for `header_fk`.
    fn header_range_with_pending(
        &self,
        header_fk: Fk,
        header_ranges: &[(Fk, Fk, u32)],
    ) -> Result<Option<(Fk, u32)>, QueryError> {
        if let Some((_, first, n)) = header_ranges
            .iter()
            .rev()
            .find(|(hfk, first, n)| *hfk == header_fk && *n > 0 && !first.is_null())
        {
            return Ok(Some((*first, *n)));
        }
        self.store.header_txs.get_range(header_fk)
    }

    /// Reject a confirm run whose first create fk is not strictly above its
    /// parent's last create fk, before any Class C mutation.
    fn check_confirmed_fks_monotonic(
        &self,
        durable_before: Option<Height>,
        items: &[ConfirmPrepared],
        header_ranges: &[(Fk, Fk, u32)],
    ) -> Result<(), QueryError> {
        let mut parent_header = match durable_before {
            Some(tip) => self.store.confirmed.get(tip)?,
            None => None,
        };
        for item in items {
            if let Some(parent) = parent_header {
                let (pfirst, pn) = self
                    .header_range_with_pending(parent, header_ranges)?
                    .ok_or(StoreError::Corrupt(
                        "confirmed block parent missing header_txs range",
                    ))?;
                let prev_last = pfirst.0.saturating_add(u64::from(pn - 1));
                let (first, _n) = self
                    .header_range_with_pending(item.header_fk, header_ranges)?
                    .ok_or(StoreError::Corrupt(
                        "confirmed block missing header_txs range",
                    ))?;
                if first.0 <= prev_last {
                    return Err(StoreError::Corrupt("confirmed block fk not above parent"));
                }
            }
            parent_header = Some(item.header_fk);
        }
        Ok(())
    }

    /// Like [`Self::confirm_blocks_run`], with optional write-batch create pins.
    ///
    /// `create_pins` is `create_fk → CreatePin` for creates committed on this write
    /// path. Collect runs after tip (cheap); records sit on the job so queries
    /// join them before durable seed. Enqueue is after the tip commit: a collect
    /// failure can surface after `confirmed[]` advanced; retry is the heal
    /// (re-confirm at the same height is idempotent).
    pub fn confirm_blocks_run_with_create_pins(
        &self,
        items: &[ConfirmPrepared],
        create_pins: Option<&crate::FkMap<CreatePin>>,
        header_ranges: &[(Fk, Fk, u32)],
    ) -> Result<Vec<Fk>, QueryError> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let commit = self.lock_batch_commit()?;
        let durable_before = self.tip_height();
        if let Some(fk) = self.check_run_extends_tip(items)? {
            // Already confirmed. Do not apply Class C again. A missing spill
            // is still a failed confirm, not a successful retry.
            self.seal_missing_pruned_spills(items)?;
            return Ok(vec![fk]);
        }

        // A new confirm's first fk must be strictly above its parent's last fk.
        // Checked before sealing spills or mutating Class C state.
        self.check_confirmed_fks_monotonic(durable_before, items, header_ranges)?;

        // The spill is the witness. Write it before any tip publish, so a
        // failed write leaves the old tip in place and the append cache intact.
        // No read reaches it before the tip moves, so it runs before the hook
        // and its sync does not hold API reads.
        self.seal_confirmed_seqsigwit_spills(items)?;

        // Strong marks, `confirmed[]` and the tip publish below all run in this
        // body on this thread, after the hook.
        note_tip_move();

        let write = rbitcoin_store::ClassCWrite::new();
        if !header_ranges.is_empty() {
            self.store.put_header_ranges(&write, header_ranges)?;
        }

        self.assert_tip_move_reads_held("strong marks");
        let t_strong = std::time::Instant::now();
        let mut confirmed_pairs = Vec::with_capacity(items.len());
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let contiguous = tx_fks_are_contiguous(&item.tx_fks);
            if contiguous {
                if let Some(&first) = item.tx_fks.first() {
                    self.store.strong_tx.set_strong_range(
                        &write,
                        first,
                        item.tx_fks.len() as u32,
                        item.header_fk,
                    )?;
                }
            } else {
                for &tx_fk in &item.tx_fks {
                    self.store
                        .strong_tx
                        .set_strong(&write, tx_fk, item.header_fk)?;
                }
            }
            confirmed_pairs.push((item.height, item.header_fk));
            out.push(item.header_fk);
        }
        crate::note_confirm(
            &self.confirm_stats().strong_ns,
            t_strong.elapsed().as_nanos() as u64,
        );

        // Fence first: missing header_txs is Corrupt. Publishing confirmed[]
        // before extend would leave tip ahead of height_of (leftover TipOnly hole).
        let t_tip = std::time::Instant::now();
        for item in items {
            self.store
                .height_fence_extend(item.height, item.header_fk)?;
        }
        self.assert_tip_move_reads_held("confirmed[] write");
        self.store.confirmed.set_many(&write, &confirmed_pairs)?;
        // Same commit as `confirmed[]`, before the flush. `tip_height` is
        // already the new tip; the orchestration loop reads this snapshot.
        if !items.is_empty() {
            let rows: Vec<([u8; 32], u32)> = items
                .iter()
                .map(|item| (item.hash, item.height.0))
                .collect();
            self.publish_confirmed_rows(&rows);
            self.forget_reconnected(items.iter().map(|item| &item.hash));
        }
        // Do not forget pending here: drain may still be inserting tx.head
        // (67438). Write forgets after drain.join() *and* this extend.
        // The spill was sealed before the tip moved. This flush commits it.
        let durable = self.flush_tip(durable_before)?;
        drop(commit);
        crate::note_confirm(
            &self.confirm_stats().tip_ns,
            t_tip.elapsed().as_nanos() as u64,
        );

        self.enqueue_sh_pending(items, create_pins)?;

        if let Some(tip) = self.tip_height() {
            let _ = self.ensure_height_by_hash_index(tip);
        }
        self.record_confirmed_seqsigwit_window(items, durable)?;

        Ok(out)
    }

    /// Advance the prune watermark after the tip flush.
    ///
    /// [`Self::seal_confirmed_seqsigwit_spills`] wrote the keep-window
    /// files before that flush. Heights that fell out of the window are
    /// deleted here.
    #[doc(hidden)]
    pub fn record_confirmed_seqsigwit_window(
        &self,
        _items: &[ConfirmPrepared],
        durable: Option<Height>,
    ) -> Result<(), QueryError> {
        // The tweak row for a height in this batch is sealed after the tip
        // is published. Deleting the witness first leaves that row with
        // nothing to rebuild from.
        if self.tweak_seal_blocks_prune(durable)? {
            return Ok(());
        }
        self.prune_seqsigwit_below(durable)
    }

    /// Drop witnesses the sealed tip no longer keeps, once those tweak rows
    /// exist. The RAM tip can be a batch whose Class C flush has not landed.
    /// Pruning to it deletes files that tip still has to keep.
    #[doc(hidden)]
    pub fn prune_seqsigwit_after_tweak_seal(&self) -> Result<(), QueryError> {
        if !self.sptweaks_enabled() {
            return Ok(());
        }
        let tip = self.sealed_tip.get();
        if self.tweak_seal_blocks_prune(tip)? {
            return Ok(());
        }
        self.prune_seqsigwit_below(tip)
    }

    fn seal_confirmed_seqsigwit_spills(&self, items: &[ConfirmPrepared]) -> Result<(), QueryError> {
        if !self.prune_seqsigwit() {
            return Ok(());
        }
        for item in items {
            self.note_seqsigwit_ram_at(item.height, item.hash, &item.tx_fks)?;
        }
        // One directory sync for the batch, after every file is synced and
        // before the tip flush. `store/` is synced when this batch created
        // the window directory.
        self.sync_spill_dir()
    }

    /// Retry of a block that is already the tip. Seal only a height whose
    /// file does not already hold that block.
    pub(crate) fn seal_missing_pruned_spills(
        &self,
        items: &[ConfirmPrepared],
    ) -> Result<(), QueryError> {
        if !self.prune_seqsigwit() {
            return Ok(());
        }
        let mut wrote = false;
        for item in items {
            if !self.pruned_spill_covers(item.header_fk)? {
                self.note_seqsigwit_ram_at(item.height, item.hash, &item.tx_fks)?;
                wrote = true;
            }
        }
        if wrote {
            self.sync_spill_dir()?;
        }
        Ok(())
    }

    /// Queue the scripthash rows of blocks that just became the tip, in height
    /// order with no gap. A store fault after an earlier block's tip move
    /// leaves that block unqueued, and applying a later one would move the
    /// watermark over it for good, so the missing blocks are queued first.
    #[doc(hidden)]
    pub fn enqueue_sh_pending(
        &self,
        items: &[ConfirmPrepared],
        create_pins: Option<&crate::FkMap<CreatePin>>,
    ) -> Result<(), QueryError> {
        if !self.enqueues_sh_writebehind() {
            return Ok(());
        }
        // Queue before watermark: a job applied between the two reads is
        // then in the watermark.
        let queued = self.sh_pending_max_height();
        let held = queued.max(self.sh_indexed_through_height());
        let first = items.first().map_or(0, |item| item.height.0);
        match held {
            Some(held) if first > held + 1 => {
                let missing = self.confirmed_items(held + 1, first - 1);
                if let Err(e) = missing.and_then(|missing| self.enqueue_sh_jobs(&missing, None)) {
                    // These blocks are connected and sound. Readers see an
                    // index behind the tip, and the next block tries again.
                    rbitcoin_log::warn!("scripthash: heights from {} not queued: {e}", held + 1);
                    return Ok(());
                }
            }
            // Nothing is indexed to go on from. A walk from height 0 here
            // would be the rebuild on the block path. With a floor and no
            // watermark, the tail backfill is still running and covers it.
            None if first > 0 && self.sh_inclusion_floor() == 0 => {
                self.mark_sh_degraded(&format!("no rows below height {first}"));
                return Ok(());
            }
            _ => {}
        }
        self.enqueue_sh_jobs(items, create_pins)
    }

    /// [`Self::enqueue_sh_pending`] without the degraded gate, for
    /// [`Self::requeue_sh_writebehind`]: the open-time recovery (behind its
    /// own degraded check) and the rebuild's re-arm, which runs before it
    /// lets readers back in.
    fn enqueue_sh_jobs(
        &self,
        items: &[ConfirmPrepared],
        create_pins: Option<&crate::FkMap<CreatePin>>,
    ) -> Result<(), QueryError> {
        let through = self.sh_indexed_through_height();
        let mut jobs = Vec::new();
        for item in items {
            if through.map(|t| item.height.0 <= t).unwrap_or(false) {
                continue;
            }
            let t_collect = std::time::Instant::now();
            let mut records: Vec<ScriptHashRecord> =
                Vec::with_capacity(item.tx_fks.len().saturating_mul(2));
            for &fk in &item.tx_fks {
                let pin = create_pins.and_then(|m| m.get(&fk));
                self.collect_scripthash_creates(fk, &mut records, pin)?;
            }
            let min_create_fk = records
                .iter()
                .filter_map(|r| r.create_tx_fk.get())
                .min()
                .unwrap_or(0);
            self.confirm_stats().add_sh_part(
                &self.confirm_stats().sh_collect_ns,
                t_collect.elapsed().as_nanos() as u64,
            );
            jobs.push(Arc::new(ShPendingJob {
                height: item.height,
                header_fk: item.header_fk,
                min_create_fk,
                records,
            }));
        }
        if jobs.is_empty() {
            return Ok(());
        }
        let mut pending = self.sh.pending.lock().unwrap();
        let mut head = self.sh.ram_head.lock().unwrap();
        for job in &jobs {
            index_sh_ram_head(&mut head, job);
        }
        pending.extend(jobs);
        Ok(())
    }

    /// Allow index write-behind appenders to durable-apply through `through`.
    ///
    /// Enqueue publishes RAM records; seed waits for this so tip connect and
    /// block announce do not share disk with `locate_head`.
    pub fn release_index_writebehind(&self, through: Height) {
        let v = through.0.saturating_add(1);
        self.index_released_through.fetch_max(v, Ordering::Release);
        self.sh.pending_cv.notify_one();
        self.bf_wb.notify();
    }

    /// Wake the write-behind threads and the rebuild supervisor to see a stop
    /// flag the caller has set.
    pub fn wake_for_stop(&self) {
        // Each lock pairs with the waiter's check of its flag: a stop set
        // before this cannot fall between that check and the park.
        drop(self.sh.pending.lock().unwrap_or_else(|e| e.into_inner()));
        self.sh.pending_cv.notify_all();
        drop(self.bf_wb.wake.lock().unwrap_or_else(|e| e.into_inner()));
        self.bf_wb.wake_cv.notify_all();
        self.wake_sh_supervisor();
    }

    /// Last height durable apply is allowed to run (`None` until first release).
    pub fn index_released_through_height(&self) -> Option<u32> {
        let v = self.index_released_through.load(Ordering::Acquire);
        v.checked_sub(1)
    }

    #[doc(hidden)]
    pub fn release_queued_sh_writebehind(&self) {
        if let Some(h) = self.sh_pending_max_height() {
            self.release_index_writebehind(Height(h));
        }
    }

    #[doc(hidden)]
    pub fn clamp_index_released_before(&self, height: Height) {
        let cap = height.0;
        loop {
            let cur = self.index_released_through.load(Ordering::Acquire);
            if cur < cap {
                return;
            }
            if cur == cap {
                return;
            }
            if self
                .index_released_through
                .compare_exchange(cur, cap, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
    }

    #[doc(hidden)]
    pub fn sh_job_released(&self, job: &ShPendingJob) -> bool {
        let rel = self.index_released_through.load(Ordering::Acquire);
        let next = job.height.0.saturating_add(1);
        if next < rel {
            return true;
        }
        next == rel
    }

    pub fn pending_sh_create_fks(&self, scripthash: &[u8; 32]) -> Vec<Fk> {
        self.sh
            .ram_head
            .lock()
            .unwrap()
            .get(scripthash)
            .cloned()
            .unwrap_or_default()
    }

    pub fn sh_pending_max_height(&self) -> Option<u32> {
        let queued = self
            .sh
            .pending
            .lock()
            .unwrap()
            .iter()
            .map(|j| j.height.0)
            .max();
        let applying = self
            .sh
            .applying
            .lock()
            .unwrap()
            .as_ref()
            .map(|j| j.height.0);
        match (queued, applying) {
            (None, None) => None,
            (Some(a), None) | (None, Some(a)) => Some(a),
            (Some(a), Some(b)) => Some(a.max(b)),
        }
    }

    /// Durable watermark plus pending jobs (RAM records already collected),
    /// never above the live tip (reorg may leave pending jobs until mempool reaccept).
    ///
    /// The order of the reads keeps the answer covered while they move. Tip
    /// first: a stale job of a disconnected height cannot meet the tip that
    /// replaces it. Watermark last: a job that leaves the queue has moved it.
    pub fn sh_visible_through_height(&self) -> Option<u32> {
        let tip = self.tip_height()?;
        let pending = self.sh_pending_max_height();
        let vis = pending.max(self.sh_indexed_through_height())?;
        Some(vis.min(tip.0))
    }

    /// Apply queued SH write-behind jobs in height order (one Class B appender).
    ///
    /// Production: the tip-follow worker. Tests / `Self::connect_block`: drain
    /// so SH history is visible immediately after the fixture connect.
    pub fn apply_sh_pending(&self) -> Result<(), QueryError> {
        self.release_queued_sh_writebehind();
        loop {
            if let Some(job) = self.take_sh_job_for_apply() {
                let result = self.apply_sh_job(&job);
                if result.is_err() {
                    self.requeue_sh_job_front(Arc::clone(&job));
                }
                self.finish_sh_job(&job);
                result?;
                continue;
            }
            let pending = self.sh.pending.lock().unwrap();
            let applying = self.sh.applying.lock().unwrap();
            if pending.is_empty() && applying.is_none() {
                return Ok(());
            }
            drop(applying);
            let _ = self
                .sh
                .pending_cv
                .wait_timeout(pending, std::time::Duration::from_millis(200))
                .unwrap();
        }
    }

    /// Pop queue → `sh.applying` so readers still join pending at live tip.
    pub fn take_sh_job_for_apply(&self) -> Option<Arc<ShPendingJob>> {
        let mut pending = self.sh.pending.lock().unwrap();
        let mut applying = self.sh.applying.lock().unwrap();
        if applying.is_some() {
            return None;
        }
        let job = pending.front()?;
        if !self.sh_job_released(job) {
            return None;
        }
        let job = pending.pop_front()?;
        *applying = Some(Arc::clone(&job));
        Some(job)
    }

    #[doc(hidden)]
    pub fn requeue_sh_job_front(&self, job: Arc<ShPendingJob>) {
        self.sh.pending.lock().unwrap().push_front(job);
        self.sh.pending_cv.notify_one();
    }

    pub fn finish_sh_job(&self, job: &Arc<ShPendingJob>) {
        let mut applying = self.sh.applying.lock().unwrap();
        applying.take_if(|j| Arc::ptr_eq(j, job));
        self.sh.pending_cv.notify_all();
    }

    pub fn apply_sh_job(&self, job: &Arc<ShPendingJob>) -> Result<(), QueryError> {
        match self.apply_sh_job_inner(job) {
            Ok(true) => {}
            Ok(false) => self.drop_unapplied_sh_job(job),
            // The single appender read a torn slab: it is on disk, not a
            // reader racing an append. The next start rebuilds the index.
            Err(e @ StoreError::Corrupt(_)) => {
                rbitcoin_log::warn!(
                    "node: scripthash apply at height {} hit {e} — full rebuild on next start",
                    job.height.0
                );
                rbitcoin_store::scripthash::mark_sh_rebuild(self.store.path())?;
                return Err(e);
            }
            Err(e) => return Err(e),
        }
        Ok(())
    }

    /// Forget the RAM rows of a job that appended nothing. A disconnect that
    /// took the job out of `applying` first has already forgotten them.
    fn drop_unapplied_sh_job(&self, job: &Arc<ShPendingJob>) {
        let mut applying = self.sh.applying.lock().unwrap();
        if applying.take_if(|j| Arc::ptr_eq(j, job)).is_some() {
            unindex_sh_ram_head(&mut self.sh.ram_head.lock().unwrap(), job);
        }
    }

    /// A scripthash `Corrupt` or I/O error from the append does not stop the
    /// chain or the appender: the index is marked degraded and the job is
    /// dropped (`Ok(false)`); the rebuild supervisor restores the index. Any
    /// other error, including the Class C read of the job's height, is
    /// returned for the write-behind loop to requeue and halt on.
    #[doc(hidden)]
    pub fn apply_sh_job_inner(&self, job: &ShPendingJob) -> Result<bool, QueryError> {
        let appended = {
            let _appender = self.sh.appender.lock().unwrap();
            if !self.enqueues_sh_writebehind() {
                return Ok(false);
            }
            if self
                .sh_indexed_through_height()
                .is_some_and(|t| job.height.0 <= t)
            {
                return Ok(false);
            }
            if self.store.confirmed.get(job.height)? != Some(job.header_fk) {
                return Ok(false);
            }
            self.append_sh_job(job)
        };
        // Reclaim takes the appender itself. An error marks the index degraded
        // and still settles the job, so a freelist I/O fault does not stop the node.
        if appended.is_ok() {
            if let Err(e) = self.finish_utxo_slab_retirement() {
                self.mark_sh_degraded(&format!(
                    "scripthash apply at height {} retire pages: {e}",
                    job.height.0
                ));
            }
        }
        self.settle_sh_apply(job.height, appended)
    }

    /// The scripthash half of a write-behind job: collect Class A history rows
    /// while `publish_seq` is even, publish creates + history writes + watermark
    /// under one odd `publish_seq` window, then enqueue worker jobs and
    /// auto-promote live `256 -> 257` spills.
    fn append_sh_job(&self, job: &ShPendingJob) -> Result<(), QueryError> {
        let sh_creates = &job.records;
        if !sh_creates.is_empty() {
            crate::note_confirm(&self.confirm_stats().sh_create_n, sh_creates.len() as u64);
            let mut uniq = std::collections::HashSet::with_capacity(sh_creates.len());
            for r in sh_creates {
                uniq.insert(r.scripthash);
            }
            crate::note_confirm(&self.confirm_stats().sh_unique_n, uniq.len() as u64);
        }

        let has_history = self.store.scripthash.utxo_side_exists();
        let mut tip_sh_max_fk = 0u64;
        let mut plain = Vec::new();
        if !sh_creates.is_empty() {
            let mut history = HashMap::new();
            for r in sh_creates {
                tip_sh_max_fk = tip_sh_max_fk.max(r.create_tx_fk.0);
                if has_history && self.history_key(&mut history, &r.scripthash)? {
                    continue;
                }
                plain.push(ScriptHashRecord::from_fk(r.scripthash, r.create_tx_fk));
            }
        }
        // Decode block outputs and cached parent outputs BEFORE publish_seq goes odd.
        let history_rows = if has_history {
            self.collect_history_block(job.header_fk)?
        } else {
            HashMap::new()
        };

        // Odd across the append, history flush, RAM drop, and watermark move.
        // Readers that sampled an even seq before this cannot pair the old
        // durable list with the post-drop RAM list or new watermark.
        let publish = ShPublishGuard::enter(&self.sh.publish_seq);
        let mut spilled = Vec::new();
        if !plain.is_empty() {
            let (n, timing, got_spills) = self
                .store
                .scripthash
                .put_create_batch_append_with_spills(&plain)?;
            spilled = got_spills;
            crate::note_confirm(&self.confirm_stats().sh_written_n, n as u64);
            let st = self.confirm_stats();
            st.add_sh_part(&st.sh_sort_ns, timing.sort_ns);
            st.add_sh_part(&st.sh_seed_ns, timing.seed_ns);
            st.add_sh_part(&st.sh_body_ns, timing.body_ns);
            st.add_sh_part(&st.sh_head_ns, timing.head_ns);
        }
        let mut updated_history = Vec::with_capacity(history_rows.len());
        for (sh, row) in &history_rows {
            if self.flush_history_block_write(sh, row)? {
                updated_history.push(*sh);
            }
        }
        unindex_sh_ram_head(&mut self.sh.ram_head.lock().unwrap(), job);
        self.set_sh_indexed_through_height(Some(job.height.0));
        drop(publish);

        for sh in &updated_history {
            self.note_utxo_reseed(sh)?;
            self.note_utxo_compact(sh)?;
            self.note_history_repack(sh)?;
        }
        self.promote_spilled_extents(&spilled, job.height.0)?;
        self.sh
            .applied_max_fk
            .fetch_max(tip_sh_max_fk, Ordering::AcqRel);
        self.advance_sh_include_hwm()
    }

    /// Replay one confirmed block's creates and `ver=3` history rows (filtered
    /// to `min_fk..=max_fk`) while the caller already holds `sh.appender`.
    /// Used by Class A tail backfill after an inline cold `ver=3` build.
    pub(crate) fn apply_sh_backfill_block_locked(
        &self,
        header_fk: Fk,
        height: Height,
        min_fk: u64,
        max_fk: u64,
    ) -> Result<u64, QueryError> {
        let Some((blk_first, blk_n)) = self.store.header_txs.get_range(header_fk)? else {
            return Ok(0);
        };
        if blk_n == 0 {
            return Ok(0);
        }
        let lo = blk_first.0.max(min_fk);
        let hi = blk_first.0.saturating_add(u64::from(blk_n - 1)).min(max_fk);
        if lo > hi {
            return Ok(0);
        }
        let has_history = self.store.scripthash.utxo_side_exists();
        let mut plain = Vec::new();
        let mut history = HashMap::new();
        let mut scan_err = None;
        self.store
            .txs
            .for_each_script_hashes_in_fk_span(lo, hi, |fk, sh| {
                if has_history {
                    match self.history_key(&mut history, &sh) {
                        Ok(true) => return Ok(()),
                        Ok(false) => {}
                        Err(e) => {
                            scan_err = Some(e);
                            return Ok(());
                        }
                    }
                }
                plain.push(ScriptHashRecord::from_fk(sh, fk));
                Ok(())
            })?;
        if let Some(e) = scan_err {
            return Err(e);
        }
        let history_rows = if has_history {
            self.collect_history_block_span(header_fk, lo, hi)?
        } else {
            HashMap::new()
        };
        let publish = ShPublishGuard::enter(&self.sh.publish_seq);
        let mut added = 0u64;
        let mut spilled = Vec::new();
        if !plain.is_empty() {
            let (n, _timing, got_spills) = self
                .store
                .scripthash
                .put_create_batch_append_with_spills(&plain)?;
            added = n as u64;
            spilled = got_spills;
        }
        let mut updated_history = Vec::with_capacity(history_rows.len());
        for (sh, row) in &history_rows {
            if self.flush_history_block_write(sh, row)? {
                updated_history.push(*sh);
            }
        }
        if hi == blk_first.0.saturating_add(u64::from(blk_n - 1)) {
            self.set_sh_indexed_through_height(Some(height.0));
        }
        drop(publish);
        for sh in &updated_history {
            self.note_utxo_reseed(sh)?;
            self.note_utxo_compact(sh)?;
            self.note_history_repack(sh)?;
        }
        self.promote_spilled_extents(&spilled, height.0)?;
        self.sh.applied_max_fk.fetch_max(hi, Ordering::AcqRel);
        Ok(added)
    }

    /// Auto-promote keys that spilled from `Slab` (256) to `Extent` (257+) in
    /// this live block directly to `ver=3` history pages (leaving `ckpt = None`
    /// and queueing a background reseed if sparse).
    fn promote_spilled_extents(
        &self,
        spilled: &[[u8; 32]],
        through_height: u32,
    ) -> Result<(), QueryError> {
        for sh in spilled {
            self.promote_one_spilled_extent(sh, through_height)?;
        }
        Ok(())
    }

    pub(crate) fn promote_one_spilled_extent(
        &self,
        sh: &[u8; 32],
        through_height: u32,
    ) -> Result<(), QueryError> {
        if !self.spend_index_enabled() {
            return Ok(());
        }
        if self
            .store
            .spend_annotate_pending()
            .is_some_and(|h| h <= through_height)
        {
            self.utxo_ckpt
                .try_push(sh, crate::utxo_ckpt::UtxoCkptOp::Promote);
            return Ok(());
        }
        if self.store.scripthash.history_stats(sh)?.is_some() {
            return Ok(());
        }
        let Some((fks, creates, stats)) = self.collect_spilled_history(sh, through_height)? else {
            return Ok(());
        };
        self.store.scripthash.install_history_around(
            sh,
            &fks,
            creates,
            &stats,
            None,
            &mut |publish| {
                let _seq = self.enter_sh_publish();
                publish()
            },
        )?;
        self.note_utxo_reseed(sh)?;
        Ok(())
    }

    fn collect_spilled_history(
        &self,
        sh: &[u8; 32],
        through_height: u32,
    ) -> Result<
        Option<(
            Vec<Fk>,
            u32,
            rbitcoin_store::scripthash_pages::ShHistoryStats,
        )>,
        QueryError,
    > {
        let create_fks = self.store.scripthash.create_fks(sh)?;
        let heights = self.store.tx_height_get_batch(&create_fks)?;
        let genesis = self.genesis_coinbase_fk()?;
        let mut block = HistoryBlock::default();
        let mut heights_by_fk: HashMap<u64, u32> = HashMap::new();
        for (fk, height) in create_fks.into_iter().zip(heights) {
            let Some(c_height) = height else {
                continue;
            };
            if c_height > through_height || Some(fk) == genesis {
                continue;
            }
            let (_tx, outs) = self.store.get_tx_meta_and_outputs(fk)?;
            for (vout, out) in outs.iter().enumerate() {
                if script_hash(&out.script) != *sh
                    || !crate::scripthash::history_script_pays_script(&out.script)
                {
                    continue;
                }
                note_history_fund(&mut block, fk, out.value)?;
                heights_by_fk.insert(fk.0, c_height);
                if let Some((s_fk, s_height)) =
                    self.active_spender_through(fk, vout as u32, through_height, genesis)?
                {
                    note_history_spend(&mut block, s_fk, out.value)?;
                    heights_by_fk.insert(s_fk.0, s_height);
                }
            }
        }
        if (block.rows.len() as u32) < rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS {
            return Ok(None);
        }
        let mut prev_height: Option<u32> = None;
        for fk in block.rows.keys() {
            if let Some(&h) = heights_by_fk.get(fk) {
                if prev_height.is_some_and(|p| p > h) {
                    return Ok(None);
                }
                prev_height = Some(h);
            }
        }
        let fks: Vec<Fk> = block.rows.keys().copied().map(Fk).collect();
        let creates = u32::try_from(block.rows.values().filter(|pays| **pays).count())
            .map_err(|_| StoreError::Corrupt("scripthash history stat overflow"))?;
        let tx_count = u32::try_from(fks.len())
            .map_err(|_| StoreError::Corrupt("scripthash history stat overflow"))?;
        let funded_txo_count = u32::try_from(block.funded_n)
            .map_err(|_| StoreError::Corrupt("scripthash history stat overflow"))?;
        let spent_txo_count = u32::try_from(block.spent_n)
            .map_err(|_| StoreError::Corrupt("scripthash history stat overflow"))?;
        let stats = rbitcoin_store::scripthash_pages::ShHistoryStats {
            tx_count,
            funded_txo_count,
            funded_txo_sum: block.funded_sum,
            spent_txo_count,
            spent_txo_sum: block.spent_sum,
        };
        Ok(Some((fks, creates, stats)))
    }

    fn active_spender_through(
        &self,
        create_fk: Fk,
        vout: u32,
        through_height: u32,
        genesis: Option<Fk>,
    ) -> Result<Option<(Fk, u32)>, QueryError> {
        for s_fk in self.store.spenders_create(create_fk, vout)? {
            if Some(s_fk) == genesis || !self.store.strong_tx.is_strong(s_fk)? {
                continue;
            }
            if let Some(s_height) = self
                .store
                .tx_height_get(s_fk)?
                .filter(|&h| h <= through_height)
            {
                return Ok(Some((s_fk, s_height)));
            }
        }
        Ok(None)
    }

    /// Collect this block's paying and spending rows for existing `ver=3`
    /// history keys. Called while `publish_seq` is even; caches parent output
    /// runs per `create_fk`.
    fn collect_history_block(
        &self,
        header_fk: Fk,
    ) -> Result<HashMap<[u8; 32], HistoryBlock>, QueryError> {
        self.collect_history_block_span(header_fk, 0, u64::MAX)
    }

    fn collect_history_block_span(
        &self,
        header_fk: Fk,
        lo: u64,
        hi: u64,
    ) -> Result<HashMap<[u8; 32], HistoryBlock>, QueryError> {
        let mut rows: HashMap<[u8; 32], HistoryBlock> = HashMap::new();
        let Some((first, n)) = self.store.header_txs.get_range(header_fk)? else {
            return Ok(rows);
        };
        let genesis = self.genesis_coinbase_fk()?;
        let mut is_history: HashMap<[u8; 32], bool> = HashMap::new();
        let mut parent_cache: HashMap<Fk, Vec<rbitcoin_store::OutputRecord>> = HashMap::new();
        for i in 0..n {
            let tx_fk = Fk(first.0.saturating_add(u64::from(i)));
            if tx_fk.0 < lo || tx_fk.0 > hi || Some(tx_fk) == genesis {
                continue;
            }
            for (sh, pays, value) in self.tx_history_touches(tx_fk, &mut parent_cache)? {
                if !self.history_key(&mut is_history, &sh)? {
                    continue;
                }
                let row = rows.entry(sh).or_default();
                if pays {
                    note_history_fund(row, tx_fk, value)?;
                } else {
                    note_history_spend(row, tx_fk, value)?;
                }
            }
        }
        Ok(rows)
    }

    /// Paying and spending outputs of one tx. The bool is true when this tx
    /// creates the output. Parent edges come from the input table, which
    /// prune does not drop. The witness stem does, and a `NotFound` from it
    /// is not an index fault, so write-behind would requeue the block and halt.
    fn tx_history_touches(
        &self,
        tx_fk: Fk,
        parent_cache: &mut HashMap<Fk, Vec<rbitcoin_store::OutputRecord>>,
    ) -> Result<Vec<([u8; 32], bool, u64)>, QueryError> {
        let mut touches = Vec::new();
        let (_tx, outs) = self.store.get_tx_meta_and_outputs(tx_fk)?;
        for out in &outs {
            if !crate::scripthash::history_script_pays_script(&out.script) {
                continue;
            }
            touches.push((script_hash(&out.script), true, out.value));
        }
        let (_meta, prevs) = self.store.get_tx_meta_and_prevouts(tx_fk)?;
        for (create_fk, vout) in prevs {
            if create_fk.is_null() {
                continue;
            }
            let parent = match parent_cache.entry(create_fk) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert(self.tx_output_run_class_a(create_fk)?)
                }
            };
            let Some(out) = parent.get(vout as usize) else {
                return Err(StoreError::Corrupt("scripthash history spend vout"));
            };
            if !crate::scripthash::history_script_pays_script(&out.script) {
                continue;
            }
            touches.push((script_hash(&out.script), false, out.value));
        }
        Ok(touches)
    }

    /// Rows in `(indexed, view_height]`. `indexed` is the watermark copied
    /// with the history header. This does not read the live watermark.
    pub(crate) fn history_gap_after(
        &self,
        scripthash: &[u8; 32],
        indexed: u32,
        view_height: u32,
    ) -> Result<(Vec<Fk>, rbitcoin_store::scripthash_pages::ShStatDelta), QueryError> {
        let empty = rbitcoin_store::scripthash_pages::ShStatDelta::default();
        if view_height <= indexed {
            return Ok((Vec::new(), empty));
        }
        let genesis = self.genesis_coinbase_fk()?;
        let mut row = HistoryBlock::default();
        let mut parent_cache: HashMap<Fk, Vec<rbitcoin_store::OutputRecord>> = HashMap::new();
        for h in indexed.saturating_add(1)..=view_height {
            let Some(header_fk) = self.store.confirmed.get(Height(h))? else {
                return Err(StoreError::Stale(
                    "scripthash history view height disconnected",
                ));
            };
            let Some((first, n)) = self.store.header_txs.get_range(header_fk)? else {
                return Err(StoreError::Corrupt(
                    "scripthash history view height has no txs",
                ));
            };
            for i in 0..n {
                let tx_fk = Fk(first.0.saturating_add(u64::from(i)));
                if Some(tx_fk) == genesis {
                    continue;
                }
                for (sh, pays, value) in self.tx_history_touches(tx_fk, &mut parent_cache)? {
                    if sh != *scripthash {
                        continue;
                    }
                    if pays {
                        note_history_fund(&mut row, tx_fk, value)?;
                    } else {
                        note_history_spend(&mut row, tx_fk, value)?;
                    }
                }
            }
        }
        let fks = row.rows.keys().copied().map(Fk).collect();
        let delta = rbitcoin_store::scripthash_pages::ShStatDelta {
            funded_txo_count: row.funded_n,
            funded_txo_sum: row.funded_sum,
            spent_txo_count: row.spent_n,
            spent_txo_sum: row.spent_sum,
        };
        Ok((fks, delta))
    }

    fn history_key(
        &self,
        cache: &mut HashMap<[u8; 32], bool>,
        sh: &[u8; 32],
    ) -> Result<bool, QueryError> {
        if let Some(known) = cache.get(sh) {
            return Ok(*known);
        }
        let known = self.store.scripthash.history_stats(sh)?.is_some();
        cache.insert(*sh, known);
        Ok(known)
    }

    /// `None` after a scripthash read fault: the index is degraded and the
    /// caller must not unlink. A Class A error is not handled here.
    fn history_key_or_degrade(
        &self,
        cache: &mut HashMap<[u8; 32], bool>,
        sh: &[u8; 32],
        height: Height,
    ) -> Result<Option<bool>, QueryError> {
        match self.history_key(cache, sh) {
            Ok(known) => Ok(Some(known)),
            Err(e) if crate::sh_degraded::is_sh_fault(&e) => {
                self.mark_sh_degraded(&format!("disconnect h={} history read: {e}", height.0));
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// Write one history block while `publish_seq` is odd. Returns `true` when
    /// a forward append landed and the caller should check worker queues after
    /// dropping the publish guard.
    fn flush_history_block_write(
        &self,
        sh: &[u8; 32],
        row: &HistoryBlock,
    ) -> Result<bool, QueryError> {
        if row.rows.is_empty() {
            return Ok(false);
        }
        // ver=2 keys never reach this function. A forward block is every fk
        // above the last page's last fk: one page read, then append. A block
        // at or below that tail is a replay when every row is already stored.
        // Splicing a missing lower fk would put it before newer rows, so
        // newest-first seek would skip it, and carrying the old pack would
        // omit the coin. That block is a fault. The chain confirm stands.
        let delta = rbitcoin_store::scripthash_pages::ShStatDelta {
            funded_txo_count: row.funded_n,
            funded_txo_sum: row.funded_sum,
            spent_txo_count: row.spent_n,
            spent_txo_sum: row.spent_sum,
        };
        let new_creates = u32::try_from(row.rows.values().filter(|pays| **pays).count())
            .map_err(|_| StoreError::Corrupt("scripthash history stat overflow"))?;
        let tail = self.store.scripthash.last_create_fk(sh)?;
        let forward = match tail {
            None => true,
            Some(last) => row.rows.keys().all(|fk| *fk > last.0),
        };
        if forward {
            let fks: Vec<Fk> = row.rows.keys().copied().map(Fk).collect();
            self.store
                .scripthash
                .append_history(sh, &fks, new_creates, &delta)?;
            self.store
                .scripthash
                .sync_utxo_track(sh, self.utxo_track_max())?;
            return Ok(true);
        }
        let have = self.store.scripthash.create_fks(sh)?;
        let missing = row
            .rows
            .keys()
            .any(|fk| have.binary_search_by_key(fk, |stored| stored.0).is_err());
        if !missing {
            return Ok(false);
        }
        Err(StoreError::Corrupt(
            "scripthash history block is not a forward suffix",
        ))
    }

    /// Sync the SH tables, then advance `include_hwm` (and SEAL) to the
    /// applied max create fk.
    ///
    /// `include_hwm` tells recovery which creates are already durable, so it
    /// must never lead the body/head bytes: a power cut after an unsynced
    /// append would otherwise lose those creates for good. Runs when no job
    /// waits behind this one (a tip block, or the end of a catch-up burst) or
    /// a second after the last advance; recovery replays the idempotent
    /// appends above a lagging HWM.
    #[doc(hidden)]
    pub fn advance_sh_include_hwm(&self) -> Result<(), QueryError> {
        const EVERY: std::time::Duration = std::time::Duration::from_secs(1);
        let want = self.sh.applied_max_fk.load(Ordering::Acquire);
        if want == 0 {
            return Ok(());
        }
        let (queued, min_pending_fk) = {
            let pending = self.sh.pending.lock().unwrap();
            let min_fk = pending
                .iter()
                .filter_map(|job| (job.min_create_fk > 0).then_some(job.min_create_fk))
                .min();
            (!pending.is_empty(), min_fk)
        };
        let mut last = self.sh.last_durable.lock().unwrap();
        if queued && last.elapsed() < EVERY {
            return Ok(());
        }
        let want = match min_pending_fk {
            Some(min_fk) => want.min(min_fk.saturating_sub(1)),
            None => want,
        };
        if want <= self.store.scripthash.include_hwm() {
            return Ok(());
        }
        let t0 = std::time::Instant::now();
        self.store.scripthash.flush()?;
        let st = self.confirm_stats();
        crate::note_confirm(&st.sh_sync_ns, t0.elapsed().as_nanos() as u64);
        crate::note_confirm(&st.sh_sync_n, 1);
        self.store.scripthash.note_include_hwm(want)?;
        self.sh_run.publish_seal_watermark(want)?;
        *last = std::time::Instant::now();
        Ok(())
    }

    pub fn drop_sh_pending_from(&self, height: Height) {
        let mut pending = self.sh.pending.lock().unwrap();
        let dropped: Vec<Arc<ShPendingJob>> = pending
            .iter()
            .filter(|job| sh_pending_height_dropped(job.height.0, height.0))
            .cloned()
            .collect();
        pending.retain(|job| !sh_pending_height_dropped(job.height.0, height.0));
        drop(pending);
        let mut applying = self.sh.applying.lock().unwrap();
        let applying_job = if applying
            .as_ref()
            .is_some_and(|j| sh_pending_height_dropped(j.height.0, height.0))
        {
            applying.take()
        } else {
            None
        };
        drop(applying);
        {
            let mut head = self.sh.ram_head.lock().unwrap();
            for job in &dropped {
                unindex_sh_ram_head(&mut head, job);
            }
            if let Some(job) = applying_job.as_ref() {
                unindex_sh_ram_head(&mut head, job);
            }
        }
        self.clamp_index_released_before(height);
    }

    /// Restore SH watermark from durable `include_hwm` and re-queue heights the
    /// RAM write-behind lost on restart.
    pub fn recover_sh_writebehind(&self) -> Result<(), QueryError> {
        if self.sh_degraded() || self.sh_degraded_marker_present() {
            return Ok(());
        }
        let _appender = self.sh.appender.lock().unwrap();
        // A packed head clamps a watermark that survived a tip cut. A ver=3
        // page does too: its totals still count the cut block, and the next
        // archive of that block would append the delta again.
        if self.store.scripthash.has_durable_index() || self.store.scripthash.utxo_side_exists() {
            self.clamp_sh_watermark_at_open();
            if self.sh_degraded() {
                return Ok(());
            }
        }
        self.requeue_sh_writebehind()
    }

    fn clamp_sh_watermark_at_open(&self) {
        let cap = self.store.fence_max_connected_fk();
        let count = self.store.txs.count();
        let watermarks = self
            .sh_run
            .try_seal_watermark()
            .and_then(|seal| Ok((self.store.scripthash.try_include_hwm()?, seal)));
        match watermarks {
            Ok((hwm, seal)) => {
                // Only clamp stale watermarks that still lie within the archive;
                // a watermark past `txs.count()` is left for
                // `discard_unproven_scripthash_head` to wipe and recollect.
                let max_wm = hwm.max(seal);
                if max_wm > cap && max_wm <= count {
                    // The ver=3 header still counts the cut block. A reader
                    // would answer from those totals, and the re-archived
                    // block would append the same delta again. ver=2 checks
                    // confirmation as it walks, so only a history store degrades.
                    if self.store.scripthash.utxo_side_exists() {
                        self.mark_sh_degraded(
                            "open clamp: history pages still include a block above the tip",
                        );
                    }
                    self.clamp_sh_inclusion_watermark_at(cap, "open");
                }
            }
            Err(e) => {
                let _ = self.store.scripthash.hold_dirty();
                self.mark_sh_degraded(&format!("open clamp hwm: {e}"));
            }
        }
    }

    /// The last create the index files name as included, `0` for none.
    fn sh_inclusion_floor(&self) -> u64 {
        self.sh_run.refresh_seal();
        crate::sh_builder::durable_sh_inclusion_floor(
            self.store.scripthash.include_hwm(),
            self.sh_run.sealed_max_create_fk(),
        )
    }

    /// The connected blocks `from..=through`, read back from the store.
    fn confirmed_items(&self, from: u32, through: u32) -> Result<Vec<ConfirmPrepared>, QueryError> {
        let mut items = Vec::new();
        for h in from..=through {
            let header_fk = self
                .store
                .confirmed
                .get(Height(h))?
                .ok_or(StoreError::Corrupt(
                    "invariant: confirmed height missing header",
                ))?;
            let tx_fks = match self.store.header_txs.get_list(header_fk)? {
                Some(tx_fks) => tx_fks,
                None if self.tip_height() == Some(Height(h)) => break,
                None => {
                    return Err(StoreError::Corrupt(
                        "invariant: confirmed height missing header_txs",
                    ));
                }
            };
            let hash = self.store.get_header(header_fk)?.hash;
            items.push(ConfirmPrepared {
                height: Height(h),
                header_fk,
                tx_fks,
                hash,
            });
        }
        Ok(items)
    }

    /// [`Self::recover_sh_writebehind`] while the index may still be
    /// degraded. The rebuild runs it under the appender lock before it
    /// clears the flag, so the first reader it admits already sees the
    /// heights connected after its Class A collect in the RAM head.
    pub(crate) fn requeue_sh_writebehind(&self) -> Result<(), QueryError> {
        let recovered = self.recover_sh_indexed_through()?;
        self.set_sh_indexed_through_height(recovered);
        if !self.store.scripthash.has_durable_index() {
            return Ok(());
        }
        let Some(tip) = self.tip_height() else {
            return Ok(());
        };
        // No include mark and no SEAL: the head is not a prefix append can
        // extend. Tip entry deletes it and materializes. Walking every
        // height here is that rebuild on the per-block path.
        let floor = self.sh_inclusion_floor();
        if floor == 0 {
            return Ok(());
        }
        let from = recovered.map(|h| h.saturating_add(1)).unwrap_or(0);
        if from > tip.0 {
            return Ok(());
        }
        let items = self.confirmed_items(from, tip.0)?;
        if !items.is_empty() && self.sh_writebehind_wanted() {
            self.enqueue_sh_jobs(&items, None)?;
            if let Some(last) = items.last() {
                self.release_index_writebehind(last.height);
            }
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn recover_sh_indexed_through(&self) -> Result<Option<u32>, QueryError> {
        let Some(tip) = self.tip_height() else {
            return Ok(None);
        };
        let floor = self.sh_inclusion_floor();
        if floor == 0 {
            return Ok(None);
        }
        let mut floor_bound = match self.store.fence_min_height_above_fk(floor) {
            Some(uncovered) if uncovered <= tip.0 => uncovered.checked_sub(1),
            _ => Some(tip.0),
        };
        let mut h = tip.0;
        loop {
            let header_fk = self
                .store
                .confirmed
                .get(Height(h))?
                .ok_or(StoreError::Corrupt(
                    "invariant: confirmed height missing header",
                ))?;
            let range = match self.store.header_txs.get_range(header_fk)? {
                Some(range) => range,
                None if h == tip.0 => {
                    if h == 0 {
                        return Ok(None);
                    }
                    floor_bound = floor_bound.map(|b| b.min(h - 1));
                    h -= 1;
                    continue;
                }
                None => {
                    return Err(StoreError::Corrupt(
                        "invariant: confirmed height missing header_txs",
                    ));
                }
            };
            let max_fk = range
                .0
                .get()
                .map(|first| first.saturating_add(u64::from(range.1)).saturating_sub(1))
                .unwrap_or(0);
            if max_fk > floor {
                floor_bound = h
                    .checked_sub(1)
                    .and_then(|prev| floor_bound.map(|b| b.min(prev)));
            }
            if floor_bound.is_some_and(|b| h <= b) {
                return Ok(floor_bound);
            }
            if h == 0 {
                return Ok(None);
            }
            h -= 1;
        }
    }

    /// Collect thin scripthash create pointers for one tx's outputs (no spend marks).
    ///
    /// Source order (first hit wins):
    /// 1. **Write-batch CreatePin** — outs already on the confirm write path
    /// 2. **Cold store** — Class A body pread/decode
    ///
    /// Same-batch creates must hit (1) or SH collect re-reads every body.
    /// `write_pin` is the pin Arc for this `tx_fk` when the write path has it.
    pub fn collect_scripthash_creates(
        &self,
        tx_fk: Fk,
        out: &mut Vec<ScriptHashRecord>,
        write_pin: Option<&CreatePin>,
    ) -> Result<(), QueryError> {
        if let Some(pin) = write_pin {
            pin.for_each_script(|script| {
                out.push(ScriptHashRecord::from_fk(script_hash(script), tx_fk));
            });
            crate::note_confirm(&self.confirm_stats().sh_collect_pin, 1);
            return Ok(());
        }
        let outputs = self.tx_output_run_class_a(tx_fk)?;
        if outputs.is_empty() {
            crate::note_confirm(&self.confirm_stats().sh_collect_cold, 1);
            return Ok(());
        }
        for o in outputs.iter() {
            out.push(ScriptHashRecord::from_fk(script_hash(&o.script), tx_fk));
        }
        crate::note_confirm(&self.confirm_stats().sh_collect_cold, 1);
        Ok(())
    }

    /// Input run keyed by known create fk (packed body works without `tx.head`).
    pub fn tx_input_run_class_a(
        &self,
        create_fk: Fk,
        tx: &TxRecord,
    ) -> Result<Vec<InputRecord>, QueryError> {
        if tx.input_count == 0 {
            return Ok(Vec::new());
        }
        let inputs = if let Some(v) = self.seqsigwit_cached_inputs(create_fk, tx.input_count)? {
            v
        } else {
            let (_, inputs, _) = self.store.get_tx_full(create_fk)?;
            inputs
        };
        if inputs.len() as u32 != tx.input_count {
            return Err(StoreError::Corrupt("packed input count mismatch"));
        }
        Ok(inputs)
    }

    /// Output run from store (keyed by known create fk — no txid lookup).
    ///
    /// Outs-only Class A (`get_tx_meta_and_outputs`); does not zip `seqsigwit`.
    pub fn tx_output_run_class_a(&self, create_fk: Fk) -> Result<Vec<OutputRecord>, QueryError> {
        let (_meta, outs) = self.store.get_tx_meta_and_outputs(create_fk)?;
        Ok(outs)
    }

    /// Drop `height` from `confirmed[]`, publish the new tip, and make the
    /// shrink durable.
    fn shrink_tip_for_disconnect(
        &self,
        write: &rbitcoin_store::ClassCWrite,
        height: Height,
    ) -> Result<(), QueryError> {
        self.store.confirmed.disconnect_tip(write, height)?;
        self.store.height_fence_pop_tip(height);
        self.note_disconnect_height(height.0);
        let _ = self.on_load_pack();
        if let Some(new_tip) = self.tip_height() {
            let (_, rec) = self
                .header_at_height(new_tip)
                .and_then(|row| {
                    row.ok_or(StoreError::Corrupt("disconnect left a tip with no header"))
                })
                .inspect_err(|_| self.clear_published_tip())?;
            self.publish_confirmed_tip(new_tip.0, rec.hash);
            let _ = self.ensure_height_by_hash_index(new_tip);
        } else {
            self.clear_published_tip();
            self.invalidate_height_by_hash_index();
        }
        self.store.flush_confirmed_only()?;
        Ok(())
    }

    /// Disconnect the current tip (Class C + scripthash create unlink; archive remains).
    ///
    /// Durable point edges remain for archive history; strong bits cleared below.
    ///
    /// # Crash order (**tip first** — opposite of connect)
    ///
    /// 1. SH unlink (index only; filtered by strong+tip at query time).
    /// 2. `confirmed` truncate in RAM → **`flush_confirmed_only`** (durable tip shrink).
    /// 3. Then `set_unstrong` for disconnected txs → flush strong.
    ///
    /// Unstrong-before-tip would make tip txs fail `is_confirmed_strong` while
    /// tip is still high (permanent if kill). Mid-kill after tip shrink leaves
    /// strong **not on the new fence** → `repair_class_c_above_tip` heals.
    ///
    /// Logs [`format_disconnect_tip_line`] at **warn** once, after the tip
    /// shrink commits (`clamp_spend_durable`).
    pub fn disconnect_tip(&self) -> Result<(), QueryError> {
        let _commit = self.lock_tip_commit()?;
        self.disconnect_tip_body(true)
    }

    /// [`Self::disconnect_tip`] for a caller that already holds
    /// [`Self::lock_tip_commit`].
    pub fn disconnect_tip_in_commit(&self) -> Result<(), QueryError> {
        self.disconnect_tip_body(true)
    }

    /// Class C disconnect without dropping RAM SH pending (reorg reaccept
    /// first), for a caller that already holds [`Self::lock_tip_commit`].
    pub fn disconnect_tip_keep_pending_in_commit(&self) -> Result<(), QueryError> {
        self.disconnect_tip_body(false)
    }

    /// Unlink the block's creates from the SH index, with readers held off:
    /// the batch rewrites each key before it returns, while the tip has not
    /// shrunk and those creates still read as strong, so a read until the
    /// strong bits are cleared would show outputs the best chain no longer
    /// has. The freeze is handed back: the caller keeps it until the strong
    /// bits are flushed and then releases it. A failed batch marks the index
    /// degraded, and so does a freeze dropped unreleased, so readers stay out.
    fn unlink_sh_creates_of(
        &self,
        height: Height,
        tx_fks: &[Fk],
    ) -> Result<crate::sh_degraded::ShFreeze<'_>, QueryError> {
        let genesis = self.genesis_coinbase_fk()?;
        let mut is_history: HashMap<[u8; 32], bool> = HashMap::new();
        let mut by_sh: HashMap<[u8; 32], UnlinkAcc> = HashMap::new();
        if !self.collect_unlink_creates(height, tx_fks, genesis, &mut is_history, &mut by_sh)? {
            return Ok(self.freeze_sh_readers());
        }
        if !self.collect_unlink_spends(height, tx_fks, genesis, &mut is_history, &mut by_sh)? {
            return Ok(self.freeze_sh_readers());
        }
        let groups = build_unlink_groups(by_sh);
        let freeze = self.freeze_sh_readers();
        self.apply_sh_unlink_batch(height, &groups, &freeze);
        Ok(freeze)
    }

    fn collect_unlink_creates(
        &self,
        height: Height,
        tx_fks: &[Fk],
        genesis: Option<Fk>,
        is_history: &mut HashMap<[u8; 32], bool>,
        by_sh: &mut HashMap<[u8; 32], UnlinkAcc>,
    ) -> Result<bool, QueryError> {
        for &tx_fk in tx_fks {
            let outputs = self.tx_output_run_class_a(tx_fk)?;
            let skip_genesis = Some(tx_fk) == genesis;
            for o in &outputs {
                let sh = script_hash(&o.script);
                let Some(is_hist) = self.history_key_or_degrade(is_history, &sh, height)? else {
                    return Ok(false);
                };
                // A history key never stored an unspendable or skipped script,
                // so disconnect must not subtract one.
                if is_hist
                    && (skip_genesis || !crate::scripthash::history_script_pays_script(&o.script))
                {
                    continue;
                }
                let value = i64::try_from(o.value)
                    .map_err(|_| StoreError::Corrupt("output value too large"))?;
                let acc = by_sh.entry(sh).or_default();
                acc.fks.push(tx_fk);
                acc.pays.push(tx_fk.0);
                acc.funded_n -= 1;
                acc.funded_sum = acc
                    .funded_sum
                    .checked_sub(value)
                    .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?;
            }
        }
        Ok(true)
    }

    fn collect_unlink_spends(
        &self,
        height: Height,
        tx_fks: &[Fk],
        genesis: Option<Fk>,
        is_history: &mut HashMap<[u8; 32], bool>,
        by_sh: &mut HashMap<[u8; 32], UnlinkAcc>,
    ) -> Result<bool, QueryError> {
        for &tx_fk in tx_fks {
            if Some(tx_fk) == genesis {
                continue;
            }
            let (_meta, prevs) = self.store.get_tx_meta_and_prevouts(tx_fk)?;
            for (create_fk, vout) in prevs {
                if create_fk.is_null() {
                    continue;
                }
                let parent = self.tx_output_run_class_a(create_fk)?;
                let Some(out) = parent.get(vout as usize) else {
                    return Err(StoreError::Corrupt("scripthash history spend vout"));
                };
                if !crate::scripthash::history_script_pays_script(&out.script) {
                    continue;
                }
                let sh = script_hash(&out.script);
                let Some(is_hist) = self.history_key_or_degrade(is_history, &sh, height)? else {
                    return Ok(false);
                };
                if !is_hist {
                    continue;
                }
                let value = i64::try_from(out.value)
                    .map_err(|_| StoreError::Corrupt("output value too large"))?;
                let acc = by_sh.entry(sh).or_default();
                if !acc.pays.contains(&tx_fk.0) {
                    acc.fks.push(tx_fk);
                }
                acc.spent_n -= 1;
                acc.spent_sum = acc
                    .spent_sum
                    .checked_sub(value)
                    .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?;
            }
        }
        Ok(true)
    }

    fn apply_sh_unlink_batch(
        &self,
        height: Height,
        groups: &[rbitcoin_store::scripthash::unlink::ShUnlinkGroup],
        _freeze: &crate::sh_degraded::ShFreeze<'_>,
    ) {
        if let Err(e) = self.store.scripthash.unlink_creates_batch_delta(groups) {
            self.mark_sh_degraded(&format!("disconnect h={} unlink: {e}", height.0));
        }
    }

    #[doc(hidden)]
    pub fn disconnect_tip_body(&self, drop_pending: bool) -> Result<(), QueryError> {
        let _utxo_view = self.store.hold_utxo_view();
        let height = self
            .tip_height()
            .ok_or(StoreError::Corrupt("no tip to disconnect"))?;
        self.forget_bip34_ancestor_if_reorged(height.0);
        // A pin serves this height. It does not let a reorg pass the prune
        // height. The replacement block would have no keep file, and the
        // next open would delete the one this connect just wrote.
        if self.pruneheight().is_some_and(|ph| height.0 <= ph.0) {
            return Err(StoreError::Pruned { height: height.0 });
        }
        self.drop_seqsigwit_ram_height(height.0);
        let _appender = self.sh.appender.lock().unwrap();
        let _bf_appender = self.bf_wb.lock_appender();
        if drop_pending {
            self.drop_sh_pending_from(height);
        } else {
            self.clamp_index_released_before(height);
        }
        let disconnected = self.header_at_height(height)?.map(|(_, rec)| rec);
        let hash = disconnected
            .as_ref()
            .map(|rec| rec.hash)
            .unwrap_or([0u8; 32]);
        let tx_fks = self.block_tx_fks(height)?;

        // SH is optional: a fault here degrades the index, it never fails the
        // disconnect. While degraded the unlink is skipped; the rebuild reads
        // Class A and readers filter creates that are no longer confirmed.
        let sh_window = self.prepare_sh_for_disconnect(height, &tx_fks)?;

        let write = rbitcoin_store::ClassCWrite::new();
        let shrunk = self.shrink_tip_for_disconnect(&write, height);
        if shrunk.is_err() && sh_window.is_some() {
            // The unlinks name a block the disk tip may still hold. A later
            // sync would make that index look whole, so only a rebuild may
            // clear the mark.
            if let Err(e) = self.store.scripthash.hold_dirty() {
                self.mark_sh_degraded(&format!("disconnect h={} hold mark: {e}", height.0));
            }
        }
        // A shrink can lower the tip and then fail the flush. Drop the pin
        // when the tip has moved. A failure that leaves this height in place
        // keeps it.
        if shrunk.is_ok() || self.tip_height() != Some(height) {
            self.forget_disconnected_seqsigwit_pin(height.0);
        }
        shrunk?;
        // The tip is already lower. Clear the flush list and move the seal
        // before any later error. A seal that still names this height would
        // prune a file the new tip still keeps.
        self.keep_pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.sealed_tip.shrunk_to(self.tip_height());
        self.settle_sh_after_disconnect_shrink(height, &tx_fks, sh_window.is_some());
        self.store.clamp_spend_durable()?;
        log_disconnect_tip(height.0, &hash, tx_fks.len());

        for &tx_fk in &tx_fks {
            self.store.strong_tx.set_unstrong(&write, tx_fk)?;
        }
        self.store.flush_class_c_after_disconnect_tip()?;
        // Strong bits are cleared and durable: the unlinked creates no longer
        // read as confirmed, so readers may return (unless degraded).
        if let Some(window) = sh_window {
            window.release();
        }

        if self.sh_indexed_through_height() == Some(height.0) {
            self.set_sh_indexed_through_height(self.tip_height().map(|h| h.0));
        }
        self.truncate_sp_tweaks_through_tip(self.tip_height())?;
        self.truncate_basic_filters_to_tip()?;
        if disconnected.is_some() {
            self.disconnected
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(hash);
        }
        // A sidecar error must not skip the strong-bit, tweak, filter, or
        // disconnected-set updates above, and it must not fail this
        // disconnect after those updates. The reorg caller would drop the
        // transactions it already read. The flag stays set. Open drops a
        // pin above the tip, and the next flush writes the live map. The
        // write stays on this thread: the confirm-write channel deadlocks
        // when that thread is the caller. The next connect writes a new
        // keep file over this height. This drop does not unlink that file.
        if let Err(e) = self.persist_dirty_seqsigwit_pins() {
            rbitcoin_log::warn!(
                "seqsigwit: disconnect at height {} left the pin sidecar dirty ({e})",
                height.0
            );
        }
        // Cap and sample the tip before the view drops. A checkpoint
        // waiting on this view would otherwise freeze the old tip, and
        // a reconnect can raise the ring before this write takes the
        // delta writer. The write is after the view: the checkpoint
        // holds that writer and then this view. The newest ring tip
        // has to fall to the sampled height, or a copy of this
        // directory paired with a later marker skips replacement
        // spends at or below the old tip. A failed write leaves the
        // tip high until a filter runs while the chain is still below
        // it. Failing this disconnect would drop transactions the
        // reorg caller already read.
        self.store.cap_spend_sealed_tip();
        let ring_tip = self.tip_height().map_or(0, |h| h.0);
        drop(_utxo_view);
        if let Err(e) = self.store.lower_spend_ring_tip(ring_tip) {
            rbitcoin_log::warn!(
                "spend delta: disconnect at height {} left the ring tip unchanged ({e})",
                height.0
            );
        }
        Ok(())
    }

    fn prepare_sh_for_disconnect(
        &self,
        height: Height,
        tx_fks: &[Fk],
    ) -> Result<Option<crate::sh_degraded::ShFreeze<'_>>, QueryError> {
        if self.sh_index_enabled() && !self.sh_degraded() {
            return Ok(Some(self.unlink_sh_creates_of(height, tx_fks)?));
        }
        // Persist the degraded marker before the tip shrink so a crash after
        // the shrink still forces a rebuild when `--sh-index` is turned back
        // on, while chain-only restarts with `--sh-index` off leave SH files
        // untouched on disk. SH stays optional and never fails chain
        // disconnect: if writing the marker fails, fall back to holding
        // `scripthash.dirty` and retry marker persistence on any later
        // disconnect.
        if !self.sh_index_enabled()
            && !self.sh_degraded_marker_present()
            && self.store.scripthash.has_durable_index()
        {
            self.mark_sh_degraded(&format!(
                "disconnect h={} while --sh-index disabled",
                height.0
            ));
            if !self.sh_degraded_marker_present() {
                let _ = self.store.scripthash.hold_dirty();
            }
        }
        Ok(None)
    }

    fn settle_sh_after_disconnect_shrink(&self, height: Height, tx_fks: &[Fk], sh_active: bool) {
        if !self.sh_degraded() {
            if let Err(e) = self.store.scripthash.commit_deferred_empty_heads() {
                self.mark_sh_degraded(&format!("disconnect h={} empty heads: {e}", height.0));
            } else if let Err(e) = self.retire_utxo_slabs_locked() {
                self.mark_sh_degraded(&format!("disconnect h={} retire pages: {e}", height.0));
            }
        }
        if sh_active && !self.sh_degraded() {
            let mut cap = self.store.fence_max_connected_fk();
            if let Some(min_unlinked) = tx_fks.iter().filter_map(|f| f.get()).min() {
                cap = cap.min(min_unlinked.saturating_sub(1));
            }
            self.clamp_sh_inclusion_watermark_at(cap, &format!("disconnect h={}", height.0));
        }
    }

    fn clamp_sh_inclusion_watermark_at(&self, cap: u64, context: &str) {
        self.sh.applied_max_fk.fetch_min(cap, Ordering::AcqRel);
        // Clamp SEAL before include_hwm so a crash with cap == 0 cannot fall
        // back to a stale higher SEAL via durable_sh_inclusion_floor.
        if let Err(e) = self
            .sh_run
            .clamp_seal_watermark(cap)
            .and_then(|()| self.store.scripthash.clamp_include_hwm(cap))
        {
            let _ = self.store.scripthash.hold_dirty();
            self.mark_sh_degraded(&format!("{context} clamp hwm: {e}"));
        }
    }

    fn forget_reconnected<'a>(&self, hashes: impl Iterator<Item = &'a [u8; 32]>) {
        let mut disconnected = self.disconnected.lock().unwrap_or_else(|e| e.into_inner());
        if disconnected.is_empty() {
            return;
        }
        for hash in hashes {
            disconnected.remove(hash);
        }
    }

    /// This process connected `hash` and later disconnected it.
    pub fn was_disconnected(&self, hash: &[u8; 32]) -> bool {
        self.disconnected
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(hash)
    }
}

/// Operator line for one confirmed-block disconnect (reorg / restore).
///
/// Hash is Core display-order hex (`BlockHash` `Display`).
pub fn format_disconnect_tip_line(height: u32, hash: &[u8; 32], tx_count: usize) -> String {
    let hash = BlockHash::from_byte_array(*hash);
    format!("DisconnectTip: hash={hash} height={height} tx={tx_count}")
}

#[doc(hidden)]
pub fn log_disconnect_tip(height: u32, hash: &[u8; 32], tx_count: usize) {
    rbitcoin_log::warn!("{}", format_disconnect_tip_line(height, hash, tx_count));
}

pub fn request_sh_writebehind_halt(
    stop: &std::sync::atomic::AtomicBool,
    h: u32,
    e: &impl std::fmt::Display,
) {
    rbitcoin_log::error!("scripthash write-behind h={h}: {e}");
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
}

/// Class B scripthash appender. The builder name is `rbtc-sh-wb`.
pub struct ShWritebehind {
    join: std::thread::JoinHandle<()>,
    #[cfg(target_os = "linux")]
    os_tid: std::sync::Arc<std::sync::atomic::AtomicU64>,
    #[cfg(target_os = "linux")]
    published: std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
}

impl ShWritebehind {
    pub fn join(self) -> std::thread::Result<()> {
        self.join.join()
    }

    pub fn thread(&self) -> &std::thread::Thread {
        self.join.thread()
    }

    /// Linux tid after the appender has published it. The name is already set.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn wait_published(&self, timeout: std::time::Duration) -> Option<u64> {
        let (lock, cv) = &*self.published;
        let mut ready = lock.lock().unwrap_or_else(|e| e.into_inner());
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if *ready {
                let tid = self.os_tid.load(std::sync::atomic::Ordering::Acquire);
                return (tid != 0).then_some(tid);
            }
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                return None;
            }
            let (guard, status) = cv
                .wait_timeout(ready, left)
                .unwrap_or_else(|e| e.into_inner());
            ready = guard;
            if status.timed_out() && !*ready {
                return None;
            }
        }
    }
}

/// One Class B appender for SH write-behind. Tests drain via [`Query::apply_sh_pending`].
///
/// Apply errors request `stop` and `on_fatal` so the process exits instead of
/// leaving a dead worker with a growing pending queue.
pub fn spawn_sh_writebehind(
    query: std::sync::Arc<Query>,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    on_fatal: impl FnOnce() + Send + 'static,
) -> ShWritebehind {
    #[cfg(target_os = "linux")]
    let os_tid = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    #[cfg(target_os = "linux")]
    let published = std::sync::Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    #[cfg(target_os = "linux")]
    let thread_tid = std::sync::Arc::clone(&os_tid);
    #[cfg(target_os = "linux")]
    let thread_published = std::sync::Arc::clone(&published);
    let join = std::thread::Builder::new()
        .name("rbtc-sh-wb".into())
        .spawn(move || {
            #[cfg(target_os = "linux")]
            if let Some(tid) = linux_task_id() {
                thread_tid.store(tid, std::sync::atomic::Ordering::Release);
                let (lock, cv) = &*thread_published;
                *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
                cv.notify_all();
            }
            let mut on_fatal = Some(on_fatal);
            loop {
                if stop.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
                let job = loop {
                    if stop.load(std::sync::atomic::Ordering::Relaxed) {
                        return;
                    }
                    if let Some(job) = query.take_sh_job_for_apply() {
                        break job;
                    }
                    let g = query.sh.pending.lock().unwrap();
                    if stop.load(std::sync::atomic::Ordering::Relaxed) {
                        return;
                    }
                    let (g2, wait) = query
                        .sh
                        .pending_cv
                        .wait_timeout(g, std::time::Duration::from_millis(200))
                        .unwrap();
                    drop(g2);
                    if wait.timed_out() {
                        continue;
                    }
                };
                let t0 = std::time::Instant::now();
                let h = job.height.0;
                if let Err(e) = query.apply_sh_job(&job) {
                    query.requeue_sh_job_front(Arc::clone(&job));
                    query.finish_sh_job(&job);
                    request_sh_writebehind_halt(&stop, h, &e);
                    if let Some(f) = on_fatal.take() {
                        f();
                    }
                    return;
                }
                query.finish_sh_job(&job);
                let wall_ms = t0.elapsed().as_millis();
                let lag = query.sh_lag_heights();
                rbitcoin_log::info!("sh: apply h={h} wall={wall_ms}ms lag={lag}");
            }
        })
        .expect("spawn sh write-behind");
    ShWritebehind {
        join,
        #[cfg(target_os = "linux")]
        os_tid,
        #[cfg(target_os = "linux")]
        published,
    }
}
