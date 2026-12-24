//! Kept chain stats of scripts above `--max-sh-creates` (`--sh-totals`).
//!
//! Summed over the best chain, the rows of one script ([`ShBlockRows`]) give
//! the same [`ScriptHashChainStats`] as the full join
//! ([`Query::chain_stats_from_joined`]): every create of the script on the
//! best chain is an output of exactly one block there, and every spend of it
//! is an input of exactly one block. A block's rows are subtracted on
//! disconnect the same way they were added on connect.
//!
//! With `--sh-totals` ([`Query::set_sh_totals`]) the node keeps the chain
//! stats of scripts above `--max-sh-creates` ([`ShTotals`]), so Esplora
//! answers their `/address` and `/scripthash` stats instead of refusing the
//! join. A script's totals are seeded once, then moved by each block's
//! rows. The totals name the block they are at, and one step
//! (`Query::sh_stats_step`) leads from any block toward the best chain: a
//! block that left it is subtracted, else the next one is added. So a
//! disconnect needs no work of its own, and a file from before a stop, a
//! reorg or a run without the flag catches up. The write-behind takes the
//! few steps to the block it applies; a longer way is the background
//! thread's. A read whose view is a few blocks from the kept height takes
//! those steps for its one script.
//!
//! No read seeds. One background thread ([`Query::sh_totals_seed_next`])
//! seeds at the read budget of the spend-index backfill, so every script the
//! spend index tracks above the cap gets its totals without being asked for.
//! A read of a script without kept totals queues it ([`ShTotals`], at most
//! [`SH_TOTALS_SEED_QUEUE`] scripts, each once) and is refused with
//! [`StoreError::ShTotalsSeeding`]; a queued script is seeded before the
//! tracked ones, and a tracked script's seed yields to it. A request that
//! gives up therefore leaves no work running on its behalf beyond the one
//! queued seed.

use super::*;
use crate::scripthash::{ScriptHashChainStats, ShJoinNeed};
use crate::sh_block::ShBlockRows;
use crate::sh_spend_backfill::{ReadPace, ShSpendBackfillThrottle, ShSpendPacer};
use crate::sh_spend_index::{sh_spend_history_key, sh_spend_live_key, ShSpendCoverage};
use crate::sh_spend_reader::{
    sh_spend_reader_page_limit, ShSpendReadBudget, SH_SPEND_READER_MAX_GAP,
};
use rbitcoin_store::error::ShSpendRefusal;
use rbitcoin_store::script_hash;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Condvar, Mutex, RwLock};
use std::time::Duration;

/// Kept totals file next to the scripthash head.
pub const SH_TOTALS_NAME: &str = "scripthash.totals";
const SH_TOTALS_MAGIC: &[u8; 8] = b"SHTOTAL1";
/// Header: magic, height, block hash, record count.
const SH_TOTALS_HEAD_LEN: usize = 8 + 4 + 32 + 4;
/// Record: scripthash, three `u32` counts, two `i64` sums.
const SH_TOTALS_RECORD_LEN: usize = 32 + 4 * 3 + 8 * 2;
/// Scripts the node keeps totals for: every script the spend index tracks
/// fits. A record is
/// `SH_TOTALS_RECORD_LEN` bytes and the whole set is rewritten at each
/// durable scripthash sync and after each seed. A script asked for while the set is full is
/// refused as one over the cap.
pub const SH_TOTALS_MAX_KEYS: usize = 65536;
/// Blocks a read may add to or take from the kept totals to reach its view
/// (the write-behind lag at the tip and a short `?asof=`), and blocks the
/// write-behind moves them over at once. A view farther below takes the
/// join.
pub const SH_TOTALS_MAX_GAP: u32 = 8;
/// Fks a seed asks for per list read, and transactions it decodes at once.
/// A list read returns whole list pages, and a transaction is decoded
/// whole, so the seed holds one list page of fks and at most this many
/// transactions' outputs, whatever the script's history.
pub const SH_TOTALS_FOLD_WINDOW: usize = 16;
/// Scripts waiting for the background seed, counting the one being
/// seeded. A read of a script that finds the queue full is refused as one
/// that queued it, and queues it on a later read.
pub const SH_TOTALS_SEED_QUEUE: usize = 64;
/// Least time between two passes over the tracked scripts
/// ([`Query::sh_totals_queue_tracked`]). A pass takes each tracked script
/// without kept totals once, fewest creates first, so a script whose seed
/// fails is tried again at most once per this. A script whose spend
/// history the index completes after a pass begins the next pass once the
/// current one has none left, without waiting for this.
pub const SH_TOTALS_PASS_EVERY: Duration = Duration::from_secs(600);

/// One side of a fold over a script's list reads: transaction fks still to
/// merge, ascending, each once, and where the next list read starts.
#[derive(Default)]
pub(crate) struct FoldSide {
    pub(crate) pending: VecDeque<u64>,
    pub(crate) lo: u64,
    pub(crate) done: bool,
}

impl FoldSide {
    /// Move past a list read of `n` that returned `fks`: fewer than `n`
    /// means none is left above the last.
    pub(crate) fn advance(&mut self, fks: &[Fk], n: usize) {
        match fks.last() {
            Some(last) if fks.len() >= n => self.lo = last.0.saturating_add(1),
            _ => self.done = true,
        }
    }
}

/// The running sums of [`Query::sh_totals_fold`] and its pacing.
struct ShFold<'v> {
    sh: [u8; 32],
    view: &'v ChainView,
    pace: ReadPace,
    stats: ScriptHashChainStats,
    tx_count: u64,
}

/// Height and hash of one best-chain block.
pub type ShTotalsThrough = (u32, [u8; 32]);

/// The rows of one block on the way between two blocks, summed per script
/// ([`Query::sh_stats_step`]).
struct ShStatsStep {
    /// The block the stats are at after the step.
    to: ShTotalsThrough,
    /// The rows are subtracted.
    undo: bool,
    rows: HashMap<[u8; 32], ScriptHashChainStats>,
}

impl ShStatsStep {
    /// Move `stats` over the block. A script whose counts or sums would
    /// leave their range disagrees with the chain and is removed.
    fn apply(&self, stats: &mut HashMap<[u8; 32], ScriptHashChainStats>) {
        for (sh, block) in &self.rows {
            let Some(next) = stats.get(sh).map(|s| s.checked_apply(block, self.undo)) else {
                continue;
            };
            match next {
                Some(next) => stats.insert(*sh, next),
                None => stats.remove(sh),
            };
        }
    }
}

/// Kept chain stats of some scripts, all as of one block.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShTotalsState {
    /// The last block in every record. `None` until the totals are
    /// anchored at the scripthash watermark.
    pub through: Option<ShTotalsThrough>,
    pub records: HashMap<[u8; 32], ScriptHashChainStats>,
}

impl ShTotalsState {
    fn encode(&self) -> Option<Vec<u8>> {
        let (height, hash) = self.through?;
        let mut keys: Vec<&[u8; 32]> = self.records.keys().collect();
        keys.sort_unstable();
        let mut buf = Vec::with_capacity(SH_TOTALS_HEAD_LEN + keys.len() * SH_TOTALS_RECORD_LEN);
        buf.extend_from_slice(SH_TOTALS_MAGIC);
        buf.extend_from_slice(&height.to_le_bytes());
        buf.extend_from_slice(&hash);
        buf.extend_from_slice(&(keys.len() as u32).to_le_bytes());
        for key in keys {
            let r = &self.records[key];
            buf.extend_from_slice(key);
            buf.extend_from_slice(&r.tx_count.to_le_bytes());
            buf.extend_from_slice(&r.funded_txo_count.to_le_bytes());
            buf.extend_from_slice(&r.spent_txo_count.to_le_bytes());
            buf.extend_from_slice(&r.funded_txo_sum.to_le_bytes());
            buf.extend_from_slice(&r.spent_txo_sum.to_le_bytes());
        }
        Some(buf)
    }

    fn decode(buf: &[u8]) -> Option<Self> {
        let head = buf.get(..SH_TOTALS_HEAD_LEN)?;
        if &head[..8] != SH_TOTALS_MAGIC {
            return None;
        }
        let u32_at = |b: &[u8], at: usize| -> u32 {
            u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
        };
        let i64_at = |b: &[u8], at: usize| -> i64 {
            let mut w = [0u8; 8];
            w.copy_from_slice(&b[at..at + 8]);
            i64::from_le_bytes(w)
        };
        let height = u32_at(head, 8);
        let mut hash = [0u8; 32];
        hash.copy_from_slice(&head[12..44]);
        let n = u32_at(head, 44) as usize;
        let body = &buf[SH_TOTALS_HEAD_LEN..];
        if body.len() != n.checked_mul(SH_TOTALS_RECORD_LEN)? {
            return None;
        }
        let mut records = HashMap::with_capacity(n);
        for r in body.as_chunks::<SH_TOTALS_RECORD_LEN>().0 {
            let mut key = [0u8; 32];
            key.copy_from_slice(&r[..32]);
            records.insert(
                key,
                ScriptHashChainStats {
                    tx_count: u32_at(r, 32),
                    funded_txo_count: u32_at(r, 36),
                    spent_txo_count: u32_at(r, 40),
                    funded_txo_sum: i64_at(r, 44),
                    spent_txo_sum: i64_at(r, 52),
                },
            );
        }
        Some(Self {
            through: Some((height, hash)),
            records,
        })
    }
}

/// The kept totals ([`ShTotalsState`]) and whether they changed since they
/// were last written.
#[derive(Default)]
pub struct ShTotals {
    enabled: AtomicBool,
    state: RwLock<ShTotalsState>,
    dirty: AtomicBool,
    /// Held while the file is written: the scripthash sync and the seeder's
    /// thread both write it.
    writing: Mutex<()>,
    seeds: SeedQueue<SH_TOTALS_SEED_QUEUE>,
    tracked: Mutex<TrackedPass>,
    /// The shared pass ([`crate::sh_totals_pass`]): its position for the
    /// status, its sizes and a forced path for tests.
    pub(crate) pass: crate::sh_totals_pass::ShTotalsPassCtl,
}

/// The tracked scripts the current pass has still to seed, fewest creates
/// first, their creates together, when the pass began, and the generation
/// of the set of scripts with a complete spend history then
/// ([`crate::sh_spend_index::ShSpendIndex::history_generation`]).
#[derive(Default)]
struct TrackedPass {
    order: VecDeque<[u8; 32]>,
    creates: u64,
    began: Option<std::time::Instant>,
    history_generation: u64,
    /// Its scripts together cost more than a shared pass, which waits for
    /// the histories the spend index has still to complete.
    waiting: bool,
    /// The script whose seed made way for a read. Its next seed runs to the
    /// end, so reads that keep coming cost it one fold, not all of them.
    yielded: Option<[u8; 32]>,
}

impl TrackedPass {
    /// The pass has nothing left, and [`SH_TOTALS_PASS_EVERY`] has gone by
    /// since it began or the set of scripts with a complete spend history
    /// changed since (`history_generation`, the generation now): a script
    /// that crosses the cap after a pass is seeded as soon as its history
    /// is there, also when another script left the set meanwhile. A pass
    /// that waits for the spend histories is due once they are `complete`.
    fn due(&self, history_generation: u64, complete: bool) -> bool {
        if self.waiting && complete {
            return true;
        }
        self.order.is_empty()
            && (history_generation != self.history_generation
                || self
                    .began
                    .is_none_or(|t| t.elapsed() >= SH_TOTALS_PASS_EVERY))
    }
}

/// The pacer of a tracked script's seed: cancelled also when a read has
/// queued another script, so the queued one is seeded first.
struct YieldToReads<'a> {
    inner: &'a mut dyn ShSpendPacer,
    reads: &'a SeedQueue<SH_TOTALS_SEED_QUEUE>,
    sh: [u8; 32],
}

impl YieldToReads<'_> {
    /// The seed stopped for a queued script, not for the caller.
    fn yielded(&self) -> bool {
        !self.inner.cancelled() && self.reads.waiting_besides(&self.sh)
    }
}

impl ShSpendPacer for YieldToReads<'_> {
    fn io(&mut self) -> Option<crate::sh_spend_backfill::ProcIo> {
        self.inner.io()
    }
    fn own_bytes(&mut self) -> u64 {
        self.inner.own_bytes()
    }
    fn elapsed(&mut self) -> Duration {
        self.inner.elapsed()
    }
    fn sleep(&mut self, d: Duration) {
        self.inner.sleep(d);
    }
    fn cancelled(&self) -> bool {
        self.inner.cancelled() || self.reads.waiting_besides(&self.sh)
    }
}

/// Scripts waiting for a background thread, oldest first, at most `CAP`.
/// `members` holds the queued scripts and the one being worked on, so
/// neither is queued twice.
#[derive(Default)]
pub struct SeedQueue<const CAP: usize> {
    state: Mutex<SeedQueueState>,
    ready: Condvar,
}

#[derive(Default)]
struct SeedQueueState {
    order: VecDeque<[u8; 32]>,
    members: HashSet<[u8; 32]>,
}

impl<const CAP: usize> SeedQueue<CAP> {
    fn lock(&self) -> std::sync::MutexGuard<'_, SeedQueueState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Queue `sh`. `false` when the queue is full; a script already queued
    /// or being worked on stays where it is.
    pub fn queue(&self, sh: &[u8; 32]) -> bool {
        let mut q = self.lock();
        if q.members.contains(sh) {
            return true;
        }
        if q.members.len() >= CAP {
            return false;
        }
        q.members.insert(*sh);
        q.order.push_back(*sh);
        self.ready.notify_all();
        true
    }

    /// Scripts queued or being worked on.
    pub fn pending(&self) -> usize {
        self.lock().members.len()
    }

    /// Wait up to `d` for a queued script. `true` when one is queued.
    pub fn wait(&self, d: Duration) -> bool {
        let q = self.lock();
        if !q.order.is_empty() {
            return true;
        }
        let (q, _) = self
            .ready
            .wait_timeout(q, d)
            .unwrap_or_else(|e| e.into_inner());
        !q.order.is_empty()
    }

    /// A script other than `sh` is queued and not yet taken.
    pub(crate) fn waiting_besides(&self, sh: &[u8; 32]) -> bool {
        self.lock().order.iter().any(|q| q != sh)
    }

    /// The oldest queued script. It stays a member until [`Self::done`].
    pub(crate) fn take(&self) -> Option<[u8; 32]> {
        self.lock().order.pop_front()
    }

    pub(crate) fn done(&self, sh: &[u8; 32]) {
        self.lock().members.remove(sh);
    }
}

impl ShTotals {
    fn read(&self) -> std::sync::RwLockReadGuard<'_, ShTotalsState> {
        self.state.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, ShTotalsState> {
        self.state.write().unwrap_or_else(|e| e.into_inner())
    }

    /// A copy of the kept totals.
    pub fn snapshot(&self) -> ShTotalsState {
        self.read().clone()
    }

    /// Queue `sh` for the background seed ([`SeedQueue::queue`]).
    pub fn queue_seed(&self, sh: &[u8; 32]) -> bool {
        self.seeds.queue(sh)
    }

    /// Scripts queued or being seeded.
    pub fn seeds_pending(&self) -> usize {
        self.seeds.pending()
    }

    /// Wait up to `d` for a queued script. `true` when one is queued.
    pub fn wait_for_seed(&self, d: Duration) -> bool {
        self.seeds.wait(d)
    }

    /// The oldest queued script, a member until [`Self::seed_done`].
    pub(crate) fn take_seed(&self) -> Option<[u8; 32]> {
        self.seeds.take()
    }

    pub(crate) fn seed_done(&self, sh: &[u8; 32]) {
        self.seeds.done(sh);
    }

    /// The kept totals hold `sh`.
    pub(crate) fn holds(&self, sh: &[u8; 32]) -> bool {
        self.read().records.contains_key(sh)
    }

    /// Scripts the kept totals hold.
    pub(crate) fn kept_len(&self) -> usize {
        self.read().records.len()
    }

    /// The block the kept totals are at.
    pub(crate) fn snapshot_through(&self) -> Option<ShTotalsThrough> {
        self.read().through
    }

    /// Store `seeds`, taken at `through`, for the scripts not kept yet while
    /// fewer than `max` are kept. The scripts stored; `None`, and nothing
    /// stored, when the kept totals are no longer at `through`.
    pub(crate) fn insert_seeds(
        &self,
        through: ShTotalsThrough,
        seeds: &HashMap<[u8; 32], ScriptHashChainStats>,
        max: usize,
    ) -> Option<u64> {
        let mut s = self.write();
        if s.through != Some(through) {
            return None;
        }
        let mut n = 0u64;
        let mut order: Vec<&[u8; 32]> = seeds.keys().collect();
        order.sort_unstable();
        for sh in order {
            if s.records.len() >= max {
                break;
            }
            if let std::collections::hash_map::Entry::Vacant(e) = s.records.entry(*sh) {
                e.insert(seeds[sh].clone());
                n += 1;
            }
        }
        if n > 0 {
            self.dirty.store(true, AtomicOrdering::SeqCst);
        }
        Some(n)
    }

    /// Put totals without records, last seen at `from`, at block `to`.
    fn anchor(&self, from: Option<ShTotalsThrough>, to: ShTotalsThrough) {
        let mut s = self.write();
        if s.records.is_empty() && s.through == from && from != Some(to) {
            s.through = Some(to);
            self.dirty.store(true, AtomicOrdering::SeqCst);
        }
    }

    /// Make the next pass over the tracked scripts due now.
    pub(crate) fn tracked_reset(&self) {
        let mut pass = self.tracked();
        pass.order.clear();
        pass.began = None;
    }

    fn tracked(&self) -> std::sync::MutexGuard<'_, TrackedPass> {
        self.tracked.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Height and hash of the kept totals, and the scripts they hold.
    fn keys(&self) -> (Option<ShTotalsThrough>, HashSet<[u8; 32]>) {
        let s = self.read();
        (s.through, s.records.keys().copied().collect())
    }
}

impl ShBlockRows {
    /// Chain stats of these rows alone. `tx_count` counts each tx of the
    /// block once, whether it creates, spends, or both. A tx is in one block,
    /// so the counts of different blocks add up.
    pub fn stats(&self) -> ScriptHashChainStats {
        let mut txs: HashSet<Fk> = HashSet::new();
        let mut stats = ScriptHashChainStats::default();
        for c in &self.creates {
            txs.insert(c.tx_fk);
            if c.unspendable {
                continue;
            }
            stats.funded_txo_count = stats.funded_txo_count.saturating_add(1);
            stats.funded_txo_sum = stats.funded_txo_sum.saturating_add(c.value);
        }
        for s in &self.spends {
            txs.insert(s.spender_fk);
            stats.spent_txo_count = stats.spent_txo_count.saturating_add(1);
            stats.spent_txo_sum = stats.spent_txo_sum.saturating_add(s.value);
        }
        stats.tx_count = u32::try_from(txs.len()).unwrap_or(u32::MAX);
        stats
    }
}

impl ScriptHashChainStats {
    /// `self` plus `delta`, or minus it when `undo`. `None` when a count or
    /// sum leaves its range: totals that disagree with the chain.
    pub fn checked_apply(&self, delta: &Self, undo: bool) -> Option<Self> {
        let n = |a: u32, b: u32| {
            if undo {
                a.checked_sub(b)
            } else {
                a.checked_add(b)
            }
        };
        let v = |a: i64, b: i64| {
            if undo {
                a.checked_sub(b).filter(|r| *r >= 0)
            } else {
                a.checked_add(b)
            }
        };
        Some(Self {
            tx_count: n(self.tx_count, delta.tx_count)?,
            funded_txo_count: n(self.funded_txo_count, delta.funded_txo_count)?,
            funded_txo_sum: v(self.funded_txo_sum, delta.funded_txo_sum)?,
            spent_txo_count: n(self.spent_txo_count, delta.spent_txo_count)?,
            spent_txo_sum: v(self.spent_txo_sum, delta.spent_txo_sum)?,
        })
    }
}

impl Query {
    /// Keep the chain stats of scripts above `--max-sh-creates`
    /// (`--sh-totals`). Turning it on loads the kept totals from the store.
    pub fn set_sh_totals(&self, on: bool) {
        let was = self.sh_totals.enabled.swap(on, AtomicOrdering::SeqCst);
        if on && !was {
            self.load_sh_totals();
        }
    }

    /// Totals are kept and served: `--sh-totals` with the scripthash and
    /// spend indexes. The join's spent counts and spender txs need the spend
    /// index.
    pub fn sh_totals_enabled(&self) -> bool {
        self.sh_totals.enabled.load(AtomicOrdering::SeqCst)
            && self.sh_index_enabled()
            && self.spend_index_enabled()
    }

    fn sh_totals_path(&self) -> std::path::PathBuf {
        self.store.path().join(SH_TOTALS_NAME)
    }

    /// Read the kept totals. Their block need not be on the best chain: the
    /// blocks between it and the scripthash height are added or subtracted
    /// ([`Self::step_sh_totals`]). A file that does not read, or whose block
    /// the store does not hold, is dropped: the totals are seeded again.
    fn load_sh_totals(&self) {
        let path = self.sh_totals_path();
        let Ok(buf) = std::fs::read(&path) else {
            return;
        };
        let loaded = ShTotalsState::decode(&buf).filter(|state| {
            state
                .through
                .is_some_and(|(_, hash)| matches!(self.get_header_by_hash(&hash), Ok(Some(_))))
        });
        match loaded {
            Some(state) => *self.sh_totals.write() = state,
            None => {
                rbitcoin_log::warn!(
                    "scripthash totals: {} does not match the chain, dropped",
                    path.display()
                );
                let _ = std::fs::remove_file(&path);
            }
        }
    }

    /// Write the kept totals when they changed. A failed write is logged and
    /// keeps them dirty.
    pub(crate) fn persist_sh_totals(&self) {
        if let Err(e) = self.write_sh_totals() {
            rbitcoin_log::warn!("scripthash totals: write failed ({e})");
        }
    }

    /// [`Self::persist_sh_totals`] for a caller that needs them on disk.
    pub(crate) fn write_sh_totals(&self) -> Result<(), QueryError> {
        let _one = self
            .sh_totals
            .writing
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !self.sh_totals.dirty.swap(false, AtomicOrdering::SeqCst) {
            return Ok(());
        }
        let path = self.sh_totals_path();
        let bytes = self.sh_totals.read().encode();
        let res = match bytes {
            Some(bytes) => rbitcoin_store::file::write_synced_tmp_rename(&path, &bytes),
            None => match std::fs::remove_file(&path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(StoreError::io(&path, e)),
                _ => Ok(()),
            },
        };
        if res.is_err() {
            self.sh_totals.dirty.store(true, AtomicOrdering::SeqCst);
        }
        res
    }

    /// Move the kept totals to the block the write-behind applies at
    /// `height`: a block a reorg took out is subtracted, the ones after the
    /// fork are added. At most [`SH_TOTALS_MAX_GAP`] blocks, so the apply
    /// does not wait for a long way; the seeder's thread goes that way
    /// ([`Self::sh_totals_behind`]). Totals never fail the scripthash apply:
    /// after an error they stay at their block.
    #[doc(hidden)]
    pub fn advance_sh_totals(&self, height: Height) {
        if !self.sh_totals_enabled() {
            return;
        }
        let far = self
            .sh_totals
            .snapshot_through()
            .is_some_and(|(at, _)| at.saturating_add(SH_TOTALS_MAX_GAP) < height.0);
        if far && self.sh_totals.kept_len() > 0 {
            return;
        }
        for _ in 0..SH_TOTALS_MAX_GAP {
            match self.step_sh_totals(height.0) {
                Ok(true) => {}
                Ok(false) => return,
                Err(e) => {
                    rbitcoin_log::warn!(
                        "scripthash totals: apply at height {} failed ({e})",
                        height.0
                    );
                    return;
                }
            }
        }
    }

    /// Move the kept totals one block on their way to best-chain height
    /// `to`. `false` when there is nothing to move: they hold the best-chain
    /// block at `to` or one above it. Empty totals go there at once. Totals
    /// whose way leads through a block the store does not hold, or cannot
    /// decode, are dropped. The rows are read without a lock and count only
    /// when the totals are still what they were read for, so the write-behind
    /// and the seeder's thread may both step.
    pub(crate) fn step_sh_totals(&self, to: u32) -> Result<bool, QueryError> {
        let (through, keys) = self.sh_totals.keys();
        let Some(at) = through.filter(|_| !keys.is_empty()) else {
            let rec = self
                .header_at_height(Height(to))?
                .ok_or(StoreError::Stale("chain view moved"))?
                .1;
            self.sh_totals.anchor(through, (to, rec.hash));
            return Ok(false);
        };
        if at.0 >= to && self.on_best_chain(at)? {
            return Ok(false);
        }
        let step = match self.sh_stats_step(at, to, |k| keys.contains(k)) {
            Ok(Some(step)) => step,
            Ok(None) | Err(StoreError::Corrupt(_)) => {
                rbitcoin_log::warn!(
                    "scripthash totals: no rows for the block after height {}, dropped",
                    at.0
                );
                self.drop_sh_totals();
                return Ok(true);
            }
            Err(e) => return Err(e),
        };
        let mut s = self.sh_totals.write();
        // Totals another thread moved, or a script seeded meanwhile that the
        // rows do not cover: read again.
        if s.through == Some(at) && s.records.keys().all(|k| keys.contains(k)) {
            step.apply(&mut s.records);
            s.through = Some(step.to);
            self.sh_totals.dirty.store(true, AtomicOrdering::SeqCst);
        }
        Ok(true)
    }

    /// The kept totals are below the scripthash height, or at a block a
    /// reorg took out.
    pub(crate) fn sh_totals_behind(&self) -> Result<Option<u32>, QueryError> {
        if !self.sh_totals_enabled() || self.sh_totals.kept_len() == 0 {
            return Ok(None);
        }
        let (Some(at), Some(to)) = (
            self.sh_totals.snapshot_through(),
            self.sh_indexed_through_height(),
        ) else {
            return Ok(None);
        };
        Ok((at.0 < to || !self.on_best_chain(at)?).then_some(to))
    }

    /// The block the kept totals are at. Totals without one start, empty, at
    /// the scripthash height; `None` while that is unknown.
    fn sh_totals_through(&self) -> Result<Option<ShTotalsThrough>, QueryError> {
        if let Some(at) = self.sh_totals.snapshot_through() {
            return Ok(Some(at));
        }
        let Some(h) = self.sh_indexed_through_height() else {
            return Ok(None);
        };
        let Some((_, rec)) = self.header_at_height(Height(h))? else {
            return Ok(None);
        };
        self.sh_totals.anchor(None, (h, rec.hash));
        Ok(self.sh_totals.snapshot_through())
    }

    fn drop_sh_totals(&self) {
        let mut s = self.sh_totals.write();
        s.records.clear();
        s.through = None;
        self.sh_totals.dirty.store(true, AtomicOrdering::SeqCst);
    }

    pub(crate) fn on_best_chain(&self, at: ShTotalsThrough) -> Result<bool, QueryError> {
        Ok(matches!(self.header_at_height(Height(at.0))?, Some((_, rec)) if rec.hash == at.1))
    }

    /// The next block on the way from block `at` to best-chain height `to`,
    /// with its rows for the scripts `keep` takes: `at` itself, to subtract,
    /// when it is off the best chain or above `to`, else the block after it,
    /// to add. `None` when the store no longer holds a block that left the
    /// chain. `at` is not the best-chain block at `to`.
    fn sh_stats_step(
        &self,
        at: ShTotalsThrough,
        to: u32,
        keep: impl Fn(&[u8; 32]) -> bool,
    ) -> Result<Option<ShStatsStep>, QueryError> {
        const MOVED: StoreError = StoreError::Stale("chain view moved");
        let up = at.0 < to && self.on_best_chain(at)?;
        let (fks, next) = if up {
            let (fk, rec) = self.header_at_height(Height(at.0 + 1))?.ok_or(MOVED)?;
            if rec.prev_fk.is_null() || self.get_header(rec.prev_fk)?.hash != at.1 {
                return Err(MOVED);
            }
            let fks = self.header_tx_fks(fk, None)?.ok_or(MOVED)?;
            (fks, (at.0 + 1, rec.hash))
        } else {
            let Some((fk, rec)) = self.get_header_by_hash(&at.1)? else {
                return Ok(None);
            };
            let Some(fks) = self.header_tx_fks(fk, Some(&at.1))? else {
                return Ok(None);
            };
            let Some(below) = at.0.checked_sub(1).filter(|_| !rec.prev_fk.is_null()) else {
                return Ok(None);
            };
            (fks, (below, self.get_header(rec.prev_fk)?.hash))
        };
        let rows = self.sh_block_rows(&fks, keep)?;
        Ok(Some(ShStatsStep {
            to: next,
            undo: !up,
            rows: rows.into_iter().map(|(sh, r)| (sh, r.stats())).collect(),
        }))
    }

    /// `stats` of `sh` as of block `from` moved to the best-chain block `to`
    /// for a request: at most [`SH_TOTALS_MAX_GAP`] blocks, read under the
    /// heavy turn and one page budget checked before each. `None` when `to`
    /// is farther or not on the best chain.
    fn shift_sh_stats(
        &self,
        sh: &[u8; 32],
        stats: ScriptHashChainStats,
        from: ShTotalsThrough,
        to: ShTotalsThrough,
    ) -> Result<Option<ScriptHashChainStats>, QueryError> {
        if from == to {
            return Ok(Some(stats));
        }
        if from.0.abs_diff(to.0) > SH_TOTALS_MAX_GAP || !self.on_best_chain(to)? {
            return Ok(None);
        }
        self.require_heavy_turn()?;
        let budget = ShSpendReadBudget {
            start: rbitcoin_store::read_count::now(),
            limit: sh_spend_reader_page_limit(self.max_sh_creates()),
        };
        let mut one = HashMap::from([(*sh, stats)]);
        let mut at = from;
        for _ in 0..SH_TOTALS_MAX_GAP {
            if budget.check().is_err() {
                return Err(StoreError::ShSpendUnavailable(if at.0 < to.0 {
                    ShSpendRefusal::ViewAhead
                } else {
                    ShSpendRefusal::PageBudget
                }));
            }
            let Some(step) = self.sh_stats_step(at, to.0, |k| k == sh)? else {
                return Ok(None);
            };
            step.apply(&mut one);
            at = step.to;
            if at == to {
                return Ok(one.remove(sh));
            }
        }
        Ok(None)
    }

    /// Chain stats of `sh` as of `view` from the kept totals. `None` sends
    /// the caller to the join: totals off, a script the cap does not hold
    /// (at or under it, or a caller it is lifted for) and not kept, a view
    /// too far below the kept height, a full set, the spend index off, a
    /// script the index does not track
    /// ([`ShSpendCoverage::BelowThreshold`]), or one small enough for the
    /// spend reader ([`Self::sh_spend_reader_serves`]) while its totals are
    /// not there.
    ///
    /// With a complete spend history a script above the cap without kept
    /// totals is queued for the background seed. Unless the reader serves
    /// it, the read is [`StoreError::ShTotalsSeeding`], as it is for kept
    /// totals far behind the view; without a complete history it is
    /// [`StoreError::ShSpendUnavailable`] with
    /// [`ShSpendRefusal::Building`].
    #[doc(hidden)]
    pub fn sh_totals_stats(
        &self,
        sh: &[u8; 32],
        view: &ChainView,
    ) -> Result<Option<ScriptHashChainStats>, QueryError> {
        if !self.sh_totals_enabled() {
            return Ok(None);
        }
        let at = (view.height.0, view.hash);
        let Some(through) = self.sh_totals_through()? else {
            return Ok(None);
        };
        let (through, kept) = {
            let s = self.sh_totals.read();
            (s.through.unwrap_or(through), s.records.get(sh).cloned())
        };
        let is_kept = kept.is_some();
        if let Some(stats) = kept {
            if let Some(stats) = self.shift_sh_stats(sh, stats, through, at)? {
                return Ok(Some(stats));
            }
        }
        let creates = self.scripthash_create_count(sh)?;
        if !self.sh_creates_over_cap(creates) {
            return Ok(None);
        }
        // An `asof` view far below the kept height gets no totals, now or
        // later; a view above it does once they have caught up.
        if through.0 > at.0.saturating_add(SH_TOTALS_MAX_GAP)
            || (is_kept && through.0 >= at.0)
            || (!is_kept && self.sh_totals.kept_len() >= SH_TOTALS_MAX_KEYS)
        {
            return Ok(None);
        }
        match self.sh_spend.coverage(sh, creates) {
            None | Some(ShSpendCoverage::BelowThreshold) => Ok(None),
            Some(ShSpendCoverage::Building) => {
                Err(StoreError::ShSpendUnavailable(ShSpendRefusal::Building))
            }
            Some(ShSpendCoverage::Complete { .. }) => {
                if !is_kept {
                    self.sh_totals.queue_seed(sh);
                }
                if self.sh_spend_reader_serves(sh, creates)? {
                    return Ok(None);
                }
                Err(StoreError::ShTotalsSeeding)
            }
        }
    }

    /// Remove the kept totals of `sh`, if any.
    fn drop_sh_totals_of(&self, sh: &[u8; 32]) {
        if self.sh_totals.write().records.remove(sh).is_some() {
            self.sh_totals.dirty.store(true, AtomicOrdering::SeqCst);
        }
    }

    /// One step of the seeder's thread. Kept totals that are behind the chain
    /// move one block first (`Self::sh_totals_behind`). Then the oldest
    /// queued script is seeded ([`ShTotals::queue_seed`]); with none queued,
    /// the shared pass under way runs ([`Self::sh_totals_pass_run`]), or the
    /// next tracked script of the pass is seeded
    /// ([`Self::sh_totals_queue_tracked`], begun here when it is due). `None`
    /// when no script was seeded. A queued script leaves the queue whatever
    /// the outcome; a read that finds it still unkept queues it again. One
    /// whose creates alone cost more than a shared pass is left to that pass,
    /// which is made due. A tracked script's seed stops when a read queues
    /// another script, and the script goes back to the front of the pass; it
    /// stops so once, and its next seed runs to the end.
    pub fn sh_totals_seed_next(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<Option<[u8; 32]>, QueryError> {
        if let Some(to) = self.sh_totals_behind()? {
            let mut pace = ReadPace::new(throttle, pacer);
            self.step_sh_totals(to)?;
            pace.wait(pacer);
            return Ok(None);
        }
        if let Some(sh) = self.sh_totals.seeds.take() {
            let res = if self.sh_totals_left_to_pass(&sh)? {
                Ok(None)
            } else {
                self.sh_totals_seed(&sh, throttle, pacer).map(|()| Some(sh))
            };
            self.sh_totals.seeds.done(&sh);
            return res;
        }
        if self.sh_totals_pass_pending() {
            self.sh_totals_pass_run(throttle, pacer)?;
            return Ok(None);
        }
        let Some(sh) = self.sh_totals_next_tracked()? else {
            return Ok(None);
        };
        if self.sh_totals.tracked().yielded.take() == Some(sh) {
            return self.sh_totals_seed(&sh, throttle, pacer).map(|()| Some(sh));
        }
        let mut pacer = YieldToReads {
            inner: pacer,
            reads: &self.sh_totals.seeds,
            sh,
        };
        let res = self.sh_totals_seed(&sh, throttle, &mut pacer);
        if pacer.yielded() && !self.sh_totals.holds(&sh) {
            let mut pass = self.sh_totals.tracked();
            pass.order.push_front(sh);
            pass.yielded = Some(sh);
        }
        res.map(|()| Some(sh))
    }

    /// `sh` alone costs more seeded on its own than a shared pass, which
    /// seeds every tracked script: it is not seeded on its own, and the next
    /// pass over the tracked scripts is due.
    pub(crate) fn sh_totals_left_to_pass(&self, sh: &[u8; 32]) -> Result<bool, QueryError> {
        let creates = self.scripthash_create_count(sh)?;
        if self.sh_totals.holds(sh) || !self.sh_totals_pass_wanted(u64::from(creates)) {
            return Ok(false);
        }
        let mut pass = self.sh_totals.tracked();
        if !pass.waiting {
            pass.order.clear();
            pass.began = None;
        }
        Ok(true)
    }

    /// The seeder's wait: `true` at once when kept totals are behind, a
    /// script is queued, a shared pass is under way, or the pass over the
    /// tracked scripts has one left or is due, else after waiting up to
    /// `timeout` for a queued script.
    pub fn sh_totals_wait(&self, timeout: Duration) -> bool {
        let ready = !matches!(self.sh_totals_behind(), Ok(None))
            || (self.sh_totals_passes()
                && (self.sh_totals_pass_pending() || {
                    let (generation, complete) = self.sh_spend.histories();
                    let pass = self.sh_totals.tracked();
                    !pass.order.is_empty() || pass.due(generation, complete)
                }));
        ready || self.sh_totals.wait_for_seed(timeout)
    }

    /// Kept totals are on and there is a cap to keep them above.
    pub(crate) fn sh_totals_passes(&self) -> bool {
        self.sh_totals_enabled() && self.max_sh_creates() > 0
    }

    /// Begin a pass: every script the spend index tracks with a complete
    /// history, more creates than `--max-sh-creates` (at or under it the
    /// join answers) and no kept totals, at most as many as the kept set
    /// has room for, fewest creates first and by scripthash
    /// among equals, so the scripts that cost the least leave the 503
    /// first. A script electrs does not index
    /// ([`crate::scripthash::electrs_skips_script`]) is left out and its
    /// kept totals, if any, removed. The scripts the pass holds.
    pub fn sh_totals_queue_tracked(&self) -> Result<usize, QueryError> {
        let mut creates = 0u64;
        let epoch = self.sh_epoch()?;
        let cap = self.max_sh_creates();
        let room = SH_TOTALS_MAX_KEYS.saturating_sub(self.sh_totals.kept_len());
        let (keys, history_generation) = self.sh_spend.snapshot_with_generation();
        let todo: VecDeque<[u8; 32]> = match keys {
            Some(keys) if self.sh_totals_passes() && room > 0 => {
                let mut todo = Vec::new();
                for sh in keys
                    .history_done
                    .iter()
                    .filter(|sh| keys.keys.contains_key(*sh))
                {
                    if self.sh_seed_skips(sh)? {
                        self.drop_sh_totals_of(sh);
                    } else if !self.sh_totals.holds(sh) {
                        let n = self.scripthash_create_count(sh)?;
                        if n > cap {
                            todo.push((n, *sh));
                        }
                    }
                }
                self.sh_epoch_holds(epoch)?;
                todo.sort_unstable();
                todo.truncate(room);
                creates = todo.iter().map(|(n, _)| u64::from(*n)).sum();
                todo.into_iter().map(|(_, sh)| sh).collect()
            }
            _ => VecDeque::new(),
        };
        let mut pass = self.sh_totals.tracked();
        pass.began = Some(std::time::Instant::now());
        pass.order = todo;
        pass.creates = creates;
        pass.history_generation = history_generation;
        Ok(pass.order.len())
    }

    /// The next script of the pass still without kept totals and above
    /// `--max-sh-creates`; a script the spend index tracks from a lower
    /// threshold, at or under the cap now, keeps the join. A pass that is
    /// due begins here; when its scripts' creates read more than one shared
    /// pass ([`Self::sh_totals_pass_wanted`]), the shared pass starts with
    /// them instead and this is `None`. The scripts of a shared pass are
    /// fixed when it starts, so it waits until the spend index has found
    /// every script and completed every history
    /// ([`crate::sh_spend_index::ShSpendIndex::histories`]). Until then the
    /// scripts are seeded one at a time, without those that alone cost more
    /// than a shared pass.
    fn sh_totals_next_tracked(&self) -> Result<Option<[u8; 32]>, QueryError> {
        if !self.sh_totals_passes() {
            return Ok(None);
        }
        let (generation, complete) = self.sh_spend.histories();
        if self.sh_totals.tracked().due(generation, complete) {
            self.sh_totals_queue_tracked()?;
            let shared = {
                let mut pass = self.sh_totals.tracked();
                let wanted = !pass.order.is_empty() && self.sh_totals_pass_wanted(pass.creates);
                pass.waiting = wanted && !complete;
                if wanted && complete {
                    let mut scripts: Vec<[u8; 32]> = pass.order.drain(..).collect();
                    scripts.sort_unstable();
                    Some(scripts)
                } else {
                    None
                }
            };
            if let Some(scripts) = shared {
                self.sh_totals_pass_start(&scripts)?;
                return Ok(None);
            }
        }
        loop {
            let Some(sh) = self.sh_totals.tracked().order.pop_front() else {
                return Ok(None);
            };
            let creates = self.scripthash_create_count(&sh)?;
            if !self.sh_totals.holds(&sh)
                && creates > self.max_sh_creates()
                && !self.sh_totals_pass_wanted(u64::from(creates))
            {
                return Ok(Some(sh));
            }
        }
    }

    /// Seed the kept totals of `sh`: its chain stats at the pinned
    /// scripthash view, moved to the kept height and stored
    /// ([`Self::keep_sh_totals`]). Nothing for a script already kept,
    /// without a complete spend history, or with totals off. A script
    /// electrs does not index ([`Self::sh_seed_skips`]) is not folded and
    /// its kept totals, if any, are removed.
    pub(crate) fn sh_totals_seed(
        &self,
        sh: &[u8; 32],
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<(), QueryError> {
        if !self.sh_totals_enabled() || self.sh_spend.history_complete(sh) != Some(true) {
            return Ok(());
        }
        if self.sh_seed_skips(sh)? {
            self.drop_sh_totals_of(sh);
            return Ok(());
        }
        let Some(view) = self.pin_sh_chain_view()? else {
            return Ok(());
        };
        if self.sh_totals.holds(sh) {
            return Ok(());
        }
        let Some(stats) = self.sh_totals_fold(sh, &view, throttle, pacer)? else {
            return Ok(());
        };
        let mut stats = HashMap::from([(*sh, stats)]);
        let mut at = (view.height.0, view.hash);
        let mut pace = ReadPace::new(throttle, pacer);
        self.keep_sh_totals(&mut stats, &mut at, &mut pace, pacer)?;
        Ok(())
    }

    /// Move `stats`, taken at block `at`, to the block of the kept totals,
    /// store them while the set has room and write the set to disk. `stats`
    /// and `at` move together, one block at a time, paced, so what a stop
    /// interrupts can go on from there. Totals that are behind the chain
    /// move first. The scripts stored; `None` when `pacer` is cancelled.
    /// [`StoreError::Stale`] while the scripthash height is unknown.
    pub(crate) fn keep_sh_totals(
        &self,
        stats: &mut HashMap<[u8; 32], ScriptHashChainStats>,
        at: &mut ShTotalsThrough,
        pace: &mut ReadPace,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<Option<u64>, QueryError> {
        if stats.is_empty() {
            self.write_sh_totals()?;
            return Ok(Some(0));
        }
        loop {
            if pacer.cancelled() {
                return Ok(None);
            }
            let through = self
                .sh_totals_through()?
                .ok_or(StoreError::Stale("scripthash height unknown"))?;
            if let Some(to) = self.sh_totals_behind()? {
                self.step_sh_totals(to)?;
            } else if *at == through {
                if let Some(n) = self
                    .sh_totals
                    .insert_seeds(through, stats, SH_TOTALS_MAX_KEYS)
                {
                    self.write_sh_totals()?;
                    return Ok(Some(n));
                }
            } else if self.on_best_chain(through)? {
                let step = self
                    .sh_stats_step(*at, through.0, |k| stats.contains_key(k))?
                    .ok_or(StoreError::Corrupt(
                        "disconnected block without a body list",
                    ))?;
                step.apply(stats);
                *at = step.to;
            } else {
                // Empty totals at a block a reorg took out.
                let to = self
                    .sh_indexed_through_height()
                    .ok_or(StoreError::Stale("scripthash height unknown"))?;
                self.step_sh_totals(to)?;
            }
            pace.wait(pacer);
        }
    }

    /// Chain stats of `sh` at `view`, folded from its creates and its spend
    /// lists a window at a time, so the memory it holds is bounded by
    /// [`SH_TOTALS_FOLD_WINDOW`] and not by the script's history. Paced to
    /// the read budget after every window. `None` when `pacer` is
    /// cancelled.
    ///
    /// Funded counts and sums come from the creates, read with
    /// [`ScriptHashTable::create_fks_from`] and expanded to the outputs
    /// paying `sh` exactly, so a create of another script with the same
    /// head word adds nothing. Spent counts and sums come from the spending
    /// transactions in the spend index (history, live list, and the blocks
    /// above its applied height up to `view`): each input of a spender
    /// confirmed-strong at `view` whose output pays `sh`. `tx_count` is the
    /// union of the funding and the spending transactions, counted by
    /// merging the two ascending fk streams. The same stats as
    /// [`Query::chain_stats_from_joined`] of the full join.
    ///
    /// Needs a complete spend history ([`ShSpendRefusal::Building`]
    /// otherwise) and a view at most [`SH_SPEND_READER_MAX_GAP`] blocks
    /// above the index's applied height ([`ShSpendRefusal::ViewAhead`]). A
    /// view a disconnect took out meanwhile is [`StoreError::Stale`], and so
    /// is a fold during which the scripthash index was rebuilt.
    ///
    /// [`ScriptHashTable::create_fks_from`]: rbitcoin_store::scripthash::ScriptHashTable::create_fks_from
    #[doc(hidden)]
    pub fn sh_totals_fold(
        &self,
        sh: &[u8; 32],
        view: &ChainView,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<Option<ScriptHashChainStats>, QueryError> {
        let epoch = self.sh_epoch()?;
        let gap = self.sh_spend_fold_gap(sh, view)?;
        let genesis = self.genesis_coinbase_fk()?;
        let keys = (sh_spend_history_key(sh), sh_spend_live_key(sh));
        let mut fold = ShFold {
            sh: *sh,
            view,
            pace: ReadPace::new(throttle, pacer),
            stats: ScriptHashChainStats::default(),
            tx_count: 0,
        };
        let (mut creates, mut spends) = (FoldSide::default(), FoldSide::default());
        loop {
            if creates.pending.is_empty() && !creates.done {
                if !self.fold_creates(&mut fold, &mut creates, genesis, pacer)? {
                    return Ok(None);
                }
                continue;
            }
            if spends.pending.is_empty() && !spends.done {
                if !self.fold_spends(&mut fold, &mut spends, &keys, &gap, pacer)? {
                    return Ok(None);
                }
                continue;
            }
            let next = match (creates.pending.front(), spends.pending.front()) {
                (None, None) => break,
                (Some(&c), Some(&s)) => c.min(s),
                (Some(&c), None) => c,
                (None, Some(&s)) => s,
            };
            for side in [&mut creates, &mut spends] {
                if side.pending.front() == Some(&next) {
                    side.pending.pop_front();
                }
            }
            fold.tx_count = fold.tx_count.saturating_add(1);
        }
        if !view.still_live(self)? {
            return Err(StoreError::Stale("chain view moved"));
        }
        self.sh_epoch_holds(epoch)?;
        let mut stats = fold.stats;
        stats.tx_count = u32::try_from(fold.tx_count).unwrap_or(u32::MAX);
        Ok(Some(stats))
    }

    /// The spending transactions of `sh` in the blocks above the spend
    /// index's applied height up to `view`, for a fold that reads every
    /// spender of a script with a complete spend history
    /// ([`ShSpendRefusal::Building`] otherwise) at a view at most
    /// [`SH_SPEND_READER_MAX_GAP`] blocks above that height
    /// ([`ShSpendRefusal::ViewAhead`] otherwise). A block missing from the
    /// chain meanwhile is [`StoreError::Stale`].
    pub(crate) fn sh_spend_fold_gap(
        &self,
        sh: &[u8; 32],
        view: &ChainView,
    ) -> Result<Vec<Fk>, QueryError> {
        if self.sh_spend.history_complete(sh) != Some(true) {
            return Err(StoreError::ShSpendUnavailable(ShSpendRefusal::Building));
        }
        let Some(applied) = self.sh_spend.applied_height() else {
            return Err(StoreError::ShSpendUnavailable(ShSpendRefusal::Building));
        };
        if view.height.0 > applied.saturating_add(SH_SPEND_READER_MAX_GAP) {
            return Err(StoreError::ShSpendUnavailable(ShSpendRefusal::ViewAhead));
        }
        let mut gap = Vec::new();
        for h in applied.saturating_add(1)..=view.height.0 {
            let Some((header_fk, _)) = self.header_at_height(Height(h))? else {
                return Err(StoreError::Stale("chain view moved"));
            };
            let Some(fks) = self.header_tx_fks(header_fk, None)? else {
                return Err(StoreError::Stale("chain view moved"));
            };
            if let Some(rows) = self.sh_block_rows(&fks, |k| k == sh)?.get(sh) {
                gap.extend(rows.spends.iter().map(|s| s.spender_fk));
            }
        }
        Ok(gap)
    }

    /// Read the next window of `sh`'s creates, add the outputs paying it to
    /// the funded counts and queue their transactions on `side`. `false`
    /// when cancelled.
    fn fold_creates(
        &self,
        fold: &mut ShFold<'_>,
        side: &mut FoldSide,
        genesis: Option<Fk>,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<bool, QueryError> {
        let fks = self.stable_sh_create_fks_from(&fold.sh, side.lo, SH_TOTALS_FOLD_WINDOW)?;
        side.advance(&fks, SH_TOTALS_FOLD_WINDOW);
        let mut wave = Vec::with_capacity(SH_TOTALS_FOLD_WINDOW);
        for chunk in fks.chunks(SH_TOTALS_FOLD_WINDOW) {
            if pacer.cancelled() {
                return Ok(false);
            }
            wave.clear();
            for &fk in chunk {
                if Some(fk) != genesis && self.confirmed_strong_in(fk, fold.view)? {
                    wave.push(fk);
                }
            }
            // Decode the window's creates in output-bounded waves and fold
            // each wave's outputs before the next is decoded, so the fold
            // holds one wave of outputs, not every output of the window.
            let sh = fold.sh;
            let stats = &mut fold.stats;
            self.for_each_expanded_wave(
                &sh,
                &wave,
                ShJoinNeed::BALANCE,
                |_| Ok(()),
                |outs| {
                    for out in outs {
                        if side.pending.back() != Some(&out.create_tx_fk.0) {
                            side.pending.push_back(out.create_tx_fk.0);
                        }
                        if out.unspendable {
                            continue;
                        }
                        stats.funded_txo_count = stats.funded_txo_count.saturating_add(1);
                        stats.funded_txo_sum = stats.funded_txo_sum.saturating_add(out.value);
                    }
                    Ok(())
                },
            )?;
            fold.pace.wait(pacer);
        }
        Ok(true)
    }

    /// Read the next window of `sh`'s spending transactions (history, live
    /// list and `gap`), add each input spending an output of `sh` to the
    /// spent counts and queue the spenders on `side`. `false` when
    /// cancelled.
    fn fold_spends(
        &self,
        fold: &mut ShFold<'_>,
        side: &mut FoldSide,
        (history_key, live_key): &([u8; 32], [u8; 32]),
        gap: &[Fk],
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<bool, QueryError> {
        let n = SH_TOTALS_FOLD_WINDOW;
        let fks = self.sh_spend_window(&(*history_key, *live_key), gap, side.lo, n)?;
        side.advance(&fks, n);
        for (i, spender) in fks.into_iter().enumerate() {
            if i % n == 0 && i > 0 {
                fold.pace.wait(pacer);
            }
            if pacer.cancelled() {
                return Ok(false);
            }
            if !self.confirmed_strong_in(spender, fold.view)? {
                continue;
            }
            let mut by_parent: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
            for (parent, vout) in self.tx_prevouts_for_fk(spender)? {
                if !parent.is_null() {
                    by_parent.entry(parent.0).or_default().push(vout);
                }
            }
            let mut spends = false;
            for (parent, mut vouts) in by_parent {
                vouts.sort_unstable();
                vouts.dedup();
                for (_, o) in self.tx_outputs_at_fk(Fk(parent), &vouts)? {
                    if script_hash(&o.script) != fold.sh {
                        continue;
                    }
                    spends = true;
                    let st = &mut fold.stats;
                    st.spent_txo_count = st.spent_txo_count.saturating_add(1);
                    st.spent_txo_sum = st.spent_txo_sum.saturating_add(o.value as i64);
                }
            }
            if spends {
                side.pending.push_back(spender.0);
            }
        }
        fold.pace.wait(pacer);
        Ok(true)
    }

    /// At least `n` of the oldest spenders at or above fk `lo` in a
    /// script's history and live lists (`keys`) and in `gap`
    /// ([`Self::sh_spend_fold_gap`]), in fk order, or every one from `lo`
    /// when there are fewer.
    pub(crate) fn sh_spend_window(
        &self,
        (history_key, live_key): &([u8; 32], [u8; 32]),
        gap: &[Fk],
        lo: u64,
        n: usize,
    ) -> Result<Vec<Fk>, QueryError> {
        let (history, live) = {
            let guard = self.sh_spend.table_read();
            let Some(table) = guard.as_ref() else {
                return Err(StoreError::ShSpendUnavailable(ShSpendRefusal::Building));
            };
            (
                table.create_fks_from(history_key, lo, n)?,
                table.create_fks_from(live_key, lo, n)?,
            )
        };
        let gap: Vec<Fk> = gap.iter().copied().filter(|f| f.0 >= lo).collect();
        Ok(crate::scripthash::merge_from(
            n,
            vec![(history, false), (live, false), (gap, true)],
        ))
    }

    /// The join for `sh` would refuse above `--max-sh-creates` and the kept
    /// totals answer its stats instead. A listunspent of such a script is
    /// still refused, so the mempool half of its stats reads each mempool
    /// spender's prevouts ([`Self::sh_confirmed_coin`]). That needs the tx
    /// index to find a prevout's create.
    pub fn sh_totals_over_cap(&self, sh: &[u8; 32]) -> Result<bool, QueryError> {
        if !self.sh_totals_enabled() || !self.tx_index_enabled() {
            return Ok(false);
        }
        let cap = self.max_sh_creates();
        Ok(cap > 0 && self.scripthash_create_count(sh)? > cap)
    }

    /// Value of output `vout` of `txid` when it is a coin of `sh` confirmed
    /// on the best chain at or below `view`: the coin a listunspent of `sh`
    /// at `view` lists, if a mempool tx spends it. `None` for any other
    /// output.
    pub fn sh_confirmed_coin(
        &self,
        sh: &[u8; 32],
        txid: &[u8; 32],
        vout: u32,
        view: &ChainView,
    ) -> Result<Option<i64>, QueryError> {
        let Some((fk, height)) = self.store.get_fk_by_txid_tip_height(txid)? else {
            return Ok(None);
        };
        if height > view.height.0
            || Some(fk) == self.genesis_coinbase_fk()?
            || !self.confirmed_strong_in(fk, view)?
        {
            return Ok(None);
        }
        Ok(self
            .tx_outputs_at_fk(fk, &[vout])?
            .into_iter()
            .find(|(v, o)| {
                *v == vout
                    && script_hash(&o.script) == *sh
                    && !rbitcoin_consensus::policy::is_unspendable(&o.script)
            })
            .map(|(_, o)| o.value as i64))
    }

    /// [`Self::sh_confirmed_coin`] for each of `prevs` (txid, vout), in
    /// order. Each parent is resolved and its body read once for all the
    /// vouts `prevs` spend of it, parents in first-spent order. The first
    /// error ends the call; whether a body read fails does not depend on
    /// the vouts asked, so it is an error [`Self::sh_confirmed_coin`] meets
    /// for every outpoint of that parent. `prevs` are whatever the pooled txs
    /// of a request spend, so the parents are read under the heavy turn when
    /// they are more than `--heavy-sh-creates` and within the page budget of
    /// a reader page ([`ShSpendRefusal::PageBudget`] past it).
    pub fn sh_confirmed_coins(
        &self,
        sh: &[u8; 32],
        prevs: &[([u8; 32], u32)],
        view: &ChainView,
    ) -> Result<Vec<Option<i64>>, QueryError> {
        let mut parents: Vec<([u8; 32], Vec<u32>)> = Vec::new();
        let mut at: HashMap<[u8; 32], usize> = HashMap::new();
        for (txid, vout) in prevs {
            let next = parents.len();
            let i = *at.entry(*txid).or_insert(next);
            if i == next {
                parents.push((*txid, Vec::new()));
            }
            parents[i].1.push(*vout);
        }
        let _turn = self.heavy_turn(u32::try_from(parents.len()).unwrap_or(u32::MAX))?;
        let budget = ShSpendReadBudget {
            start: rbitcoin_store::read_count::now(),
            limit: sh_spend_reader_page_limit(self.max_sh_creates()),
        };
        let mut coins: HashMap<([u8; 32], u32), i64> = HashMap::new();
        for (txid, vouts) in &parents {
            budget.check()?;
            let Some((fk, height)) = self.store.get_fk_by_txid_tip_height(txid)? else {
                continue;
            };
            if height > view.height.0
                || Some(fk) == self.genesis_coinbase_fk()?
                || !self.confirmed_strong_in(fk, view)?
            {
                continue;
            }
            for (vout, o) in self.tx_outputs_at_fk(fk, vouts)? {
                if script_hash(&o.script) == *sh
                    && !rbitcoin_consensus::policy::is_unspendable(&o.script)
                {
                    coins.insert((*txid, vout), o.value as i64);
                }
            }
        }
        Ok(prevs
            .iter()
            .map(|(txid, vout)| coins.get(&(*txid, *vout)).copied())
            .collect())
    }
}
