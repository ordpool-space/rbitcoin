//! Per-block scripthash rows: what one block adds to the confirmed history
//! of each script it creates or spends.
//!
//! [`Query::sh_block_rows`] reads a block's transactions from Class A: every
//! output with its value, and every input with the value of the output it
//! spends. Summed over the best chain, the rows of one script give the same
//! [`ScriptHashChainStats`] as the full join
//! ([`Query::chain_stats_from_joined`]): every create of the script on the
//! best chain is an output of exactly one block there, and every spend of it
//! is an input of exactly one block. A block's rows are subtracted on
//! disconnect the same way they were added on connect.
//!
//! With `--sh-totals` ([`Query::set_sh_totals`]) the node keeps the chain
//! stats of scripts above `--max-sh-creates` ([`ShTotals`]), so Esplora
//! answers their `/address` and `/scripthash` stats instead of refusing the
//! join. A script's totals are seeded once, then moved by each block's
//! rows: the write-behind adds a block when it applies it, a disconnect
//! subtracts it. A read whose view is a few blocks from the kept height adds
//! or subtracts those blocks' rows for its one script.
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
use crate::sh_spend_backfill::{throttle_wait, ShSpendBackfillThrottle, ShSpendPacer};
use crate::sh_spend_index::{sh_spend_history_key, sh_spend_live_key};
use crate::sh_spend_reader::SH_SPEND_READER_MAX_GAP;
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
/// fits, as for the kept unspent sets
/// ([`crate::sh_unspent::SH_UNSPENT_MAX_KEYS`]). A record is
/// `SH_TOTALS_RECORD_LEN` bytes and the whole set is rewritten at each
/// durable scripthash sync. A script asked for while the set is full is
/// refused as one over the cap.
pub const SH_TOTALS_MAX_KEYS: usize = 65536;
/// Blocks a read may add to or take from the kept totals to reach its view:
/// the write-behind lag at the tip and a short `?asof=`. A farther view
/// takes the join.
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
    /// A side whose first list read starts at fk `lo`.
    pub(crate) fn from(lo: u64) -> Self {
        Self {
            lo,
            ..Self::default()
        }
    }

    /// Move past a list read of `n` that returned `fks`: fewer than `n`
    /// means none is left above the last.
    pub(crate) fn advance(&mut self, fks: &[Fk], n: usize) {
        match fks.last() {
            Some(last) if fks.len() >= n => self.lo = last.0.saturating_add(1),
            _ => self.done = true,
        }
    }

    /// Queue the fks of a list read of `n` below `hi`; the first at or
    /// above `hi` ends the side.
    pub(crate) fn take_below(&mut self, fks: Vec<Fk>, n: usize, hi: Option<u64>) {
        self.advance(&fks, n);
        for fk in fks {
            if hi.is_some_and(|h| fk.0 >= h) {
                self.done = true;
                break;
            }
            self.pending.push_back(fk.0);
        }
    }
}

/// Sleep until the reads since `start` fit `throttle`'s read budget, then
/// for its fixed pause.
pub(crate) fn pace_reads(
    start: Option<crate::sh_spend_backfill::ProcIo>,
    throttle: ShSpendBackfillThrottle,
    pacer: &mut dyn ShSpendPacer,
) {
    let read = match (start, pacer.io()) {
        (Some(a), Some(b)) => b.since(a).read_bytes,
        _ => 0,
    };
    let wait = throttle_wait(read, pacer.elapsed(), throttle.read_kib_s) + throttle.pause;
    if !wait.is_zero() {
        pacer.sleep(wait);
    }
}

/// The running sums of [`Query::sh_totals_fold`] and its pacing.
struct ShFold<'v> {
    sh: [u8; 32],
    view: &'v ChainView,
    throttle: ShSpendBackfillThrottle,
    start: Option<crate::sh_spend_backfill::ProcIo>,
    stats: ScriptHashChainStats,
    tx_count: u64,
}

impl ShFold<'_> {
    /// Sleep until the reads since the fold began fit the read budget, then
    /// for the fixed pause.
    fn pace(&self, pacer: &mut dyn ShSpendPacer) {
        pace_reads(self.start, self.throttle, pacer);
    }
}

/// Height and hash of one best-chain block.
pub type ShTotalsThrough = (u32, [u8; 32]);

/// Kept chain stats of some scripts, all as of one best-chain block.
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
}

impl TrackedPass {
    /// The pass has nothing left, and [`SH_TOTALS_PASS_EVERY`] has gone by
    /// since it began or the set of scripts with a complete spend history
    /// changed since (`history_generation`, the generation now): a script
    /// that crosses the cap after a pass is seeded as soon as its history
    /// is there, also when another script left the set meanwhile.
    fn due(&self, history_generation: u64) -> bool {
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

    /// Queue `sh` ahead of every queued script, or move it there when it
    /// is queued. `false` when the queue is full; a script being worked on
    /// stays as it is.
    pub fn queue_first(&self, sh: &[u8; 32]) -> bool {
        let mut q = self.lock();
        if q.members.contains(sh) {
            if let Some(at) = q.order.iter().position(|o| o == sh) {
                q.order.remove(at);
                q.order.push_front(*sh);
            }
            return true;
        }
        if q.members.len() >= CAP {
            return false;
        }
        q.members.insert(*sh);
        q.order.push_front(*sh);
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
    /// fewer than `max` are kept; nothing when the kept totals are no
    /// longer at `through`. The scripts stored.
    pub(crate) fn insert_seeds(
        &self,
        through: ShTotalsThrough,
        seeds: HashMap<[u8; 32], ScriptHashChainStats>,
        max: usize,
    ) -> u64 {
        let mut s = self.write();
        if s.through != Some(through) {
            return 0;
        }
        let mut n = 0u64;
        let mut seeds: Vec<([u8; 32], ScriptHashChainStats)> = seeds.into_iter().collect();
        seeds.sort_unstable_by_key(|(sh, _)| *sh);
        for (sh, stats) in seeds {
            if s.records.len() >= max {
                break;
            }
            if let std::collections::hash_map::Entry::Vacant(e) = s.records.entry(sh) {
                e.insert(stats);
                n += 1;
            }
        }
        if n > 0 {
            self.dirty.store(true, AtomicOrdering::SeqCst);
        }
        n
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

/// One output of the block paying a script.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShBlockCreate {
    pub tx_fk: Fk,
    pub vout: u32,
    pub value: i64,
    /// Core `CScript::IsUnspendable`: the tx is history, the output funds no
    /// coin.
    pub unspendable: bool,
}

/// One input of the block spending an output of a script.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShBlockSpend {
    pub spender_fk: Fk,
    pub parent_fk: Fk,
    pub vout: u32,
    /// Value of the spent output.
    pub value: i64,
}

/// The rows one block adds to one script.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShBlockRows {
    pub creates: Vec<ShBlockCreate>,
    pub spends: Vec<ShBlockSpend>,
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
    /// Rows of the block whose transactions are `tx_fks`, for every script
    /// `keep` accepts.
    ///
    /// The genesis coinbase is left out, as every scripthash view leaves it
    /// out ([`Query::set_genesis_coinbase_txid`]). A spend is matched by the
    /// script of the output it spends, read from Class A by the input's
    /// parent fk; a coinbase input has none.
    pub fn sh_block_rows(
        &self,
        tx_fks: &[Fk],
        keep: impl Fn(&[u8; 32]) -> bool,
    ) -> Result<HashMap<[u8; 32], ShBlockRows>, QueryError> {
        let genesis = self.genesis_coinbase_fk()?;
        let mut rows: HashMap<[u8; 32], ShBlockRows> = HashMap::new();
        let mut spent: HashMap<Fk, Vec<(u32, Fk)>> = HashMap::new();
        for &fk in tx_fks {
            if Some(fk) == genesis {
                continue;
            }
            for (vout, o) in self.tx_output_run_class_a(fk)?.iter().enumerate() {
                let sh = script_hash(&o.script);
                if !keep(&sh) {
                    continue;
                }
                rows.entry(sh).or_default().creates.push(ShBlockCreate {
                    tx_fk: fk,
                    vout: vout as u32,
                    value: o.value as i64,
                    unspendable: rbitcoin_consensus::policy::is_unspendable(&o.script),
                });
            }
            for (parent, vout) in self.tx_prevouts_for_fk(fk)? {
                if parent.is_null() {
                    continue;
                }
                spent.entry(parent).or_default().push((vout, fk));
            }
        }
        for (parent, inputs) in spent {
            let mut vouts: Vec<u32> = inputs.iter().map(|(vout, _)| *vout).collect();
            vouts.sort_unstable();
            vouts.dedup();
            for (vout, o) in self.tx_outputs_at_fk(parent, &vouts)? {
                let sh = script_hash(&o.script);
                if !keep(&sh) {
                    continue;
                }
                let entry = rows.entry(sh).or_default();
                for (_, spender) in inputs.iter().filter(|(v, _)| *v == vout) {
                    entry.spends.push(ShBlockSpend {
                        spender_fk: *spender,
                        parent_fk: parent,
                        vout,
                        value: o.value as i64,
                    });
                }
            }
        }
        Ok(rows)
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

    /// Read the kept totals. They load only when their block is still at
    /// its height on the best chain. Any other file is dropped: the totals
    /// are seeded again on demand.
    fn load_sh_totals(&self) {
        let path = self.sh_totals_path();
        let Ok(buf) = std::fs::read(&path) else {
            return;
        };
        let loaded = ShTotalsState::decode(&buf).filter(|state| {
            state.through.is_some_and(|(h, hash)| {
                matches!(self.header_at_height(Height(h)), Ok(Some((_, rec))) if rec.hash == hash)
            })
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

    /// Write the kept totals when they changed. Called before the
    /// scripthash `include_hwm` moves, so the file is never behind the
    /// height a restart replays from. A failed write keeps them dirty.
    pub(crate) fn persist_sh_totals(&self) {
        if !self.sh_totals.dirty.swap(false, AtomicOrdering::SeqCst) {
            return;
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
        if let Err(e) = res {
            rbitcoin_log::warn!("scripthash totals: write failed ({e})");
            self.sh_totals.dirty.store(true, AtomicOrdering::SeqCst);
        }
    }

    /// Add the block the write-behind applies at `height` to the kept
    /// totals. A block that does not follow the kept one (a gap the
    /// write-behind skipped, or a block of another branch) drops every
    /// record. Totals never fail the scripthash apply: an error drops them.
    #[doc(hidden)]
    pub fn advance_sh_totals(&self, height: Height, header_fk: Fk) {
        if !self.sh_totals_enabled() {
            return;
        }
        if let Err(e) = self.advance_sh_totals_inner(height, header_fk) {
            rbitcoin_log::warn!(
                "scripthash totals: apply at height {} failed ({e}), dropped",
                height.0
            );
            self.drop_sh_totals();
        }
    }

    fn advance_sh_totals_inner(&self, height: Height, header_fk: Fk) -> Result<(), QueryError> {
        let rec = self.get_header(header_fk)?;
        let (through, keys) = self.sh_totals.keys();
        let follows = match through {
            None => false,
            Some((t, t_hash)) if height.0 <= t => {
                // A replay after a restart of a block the totals hold.
                if matches!(self.header_at_height(Height(t))?, Some((_, r)) if r.hash == t_hash) {
                    return Ok(());
                }
                false
            }
            Some((t, t_hash)) => {
                height.0 == t.saturating_add(1)
                    && !rec.prev_fk.is_null()
                    && self.get_header(rec.prev_fk)?.hash == t_hash
            }
        };
        let rows = if follows && !keys.is_empty() {
            let fks = self
                .header_tx_fks(header_fk, None)?
                .ok_or(StoreError::Corrupt("confirmed header missing body list"))?;
            self.sh_block_rows(&fks, |k| keys.contains(k))?
        } else {
            HashMap::new()
        };
        let mut s = self.sh_totals.write();
        if s.through != through || !follows {
            s.records.clear();
        }
        // A seed taken after the key list missed this block's rows.
        s.records.retain(|k, _| keys.contains(k));
        let mut lost = false;
        for (key, block) in rows {
            if let Some(r) = s.records.get_mut(&key) {
                match r.checked_apply(&block.stats(), false) {
                    Some(next) => *r = next,
                    None => lost = true,
                }
            }
        }
        if lost {
            s.records.clear();
        }
        s.through = Some((height.0, rec.hash));
        self.sh_totals.dirty.store(true, AtomicOrdering::SeqCst);
        Ok(())
    }

    /// Subtract the block a disconnect removes at `height` from the kept
    /// totals, while its transactions are still readable. Holds the
    /// scripthash appender lock, as the apply does.
    pub(crate) fn undo_sh_totals(&self, height: Height, hash: [u8; 32], tx_fks: &[Fk]) {
        if !self.sh_totals_enabled() {
            return;
        }
        if let Err(e) = self.undo_sh_totals_inner(height, hash, tx_fks) {
            rbitcoin_log::warn!(
                "scripthash totals: disconnect at height {} failed ({e}), dropped",
                height.0
            );
            self.drop_sh_totals();
        }
    }

    fn undo_sh_totals_inner(
        &self,
        height: Height,
        hash: [u8; 32],
        tx_fks: &[Fk],
    ) -> Result<(), QueryError> {
        let (through, keys) = self.sh_totals.keys();
        let Some((t, t_hash)) = through else {
            return Ok(());
        };
        if t < height.0 {
            return Ok(());
        }
        if t > height.0 || t_hash != hash {
            self.drop_sh_totals();
            return Ok(());
        }
        let below = match height.0.checked_sub(1) {
            Some(h) => self.header_at_height(Height(h))?.map(|(_, r)| (h, r.hash)),
            None => None,
        };
        let rows = if keys.is_empty() {
            HashMap::new()
        } else {
            self.sh_block_rows(tx_fks, |k| keys.contains(k))?
        };
        let mut s = self.sh_totals.write();
        if s.through != through {
            s.records.clear();
        }
        s.records.retain(|k, _| keys.contains(k));
        let mut lost = false;
        for (key, block) in rows {
            if let Some(r) = s.records.get_mut(&key) {
                match r.checked_apply(&block.stats(), true) {
                    Some(prev) => *r = prev,
                    None => lost = true,
                }
            }
        }
        if lost || below.is_none() {
            s.records.clear();
        }
        s.through = below;
        self.sh_totals.dirty.store(true, AtomicOrdering::SeqCst);
        Ok(())
    }

    /// Totals with no height yet start, empty, at the scripthash watermark:
    /// the write-behind applies the next block on top of it. Holds the
    /// appender lock so no apply moves the watermark meanwhile; a busy
    /// appender leaves them unanchored for this read.
    fn anchor_sh_totals(&self) -> Result<Option<ShTotalsThrough>, QueryError> {
        let Ok(_appender) = self.sh.appender.try_lock() else {
            return Ok(None);
        };
        self.anchor_sh_totals_locked()
    }

    /// [`Self::anchor_sh_totals`] for a caller that holds the appender lock.
    pub(crate) fn anchor_sh_totals_locked(&self) -> Result<Option<ShTotalsThrough>, QueryError> {
        let mut s = self.sh_totals.write();
        if s.through.is_some() {
            return Ok(s.through);
        }
        let Some(h) = self.sh_indexed_through_height() else {
            return Ok(None);
        };
        let Some((_, rec)) = self.header_at_height(Height(h))? else {
            return Ok(None);
        };
        s.records.clear();
        s.through = Some((h, rec.hash));
        Ok(s.through)
    }

    fn drop_sh_totals(&self) {
        let mut s = self.sh_totals.write();
        s.records.clear();
        s.through = None;
        self.sh_totals.dirty.store(true, AtomicOrdering::SeqCst);
    }

    /// `stats` of `sh` as of block `from` moved to block `to` by the rows of
    /// the blocks between them. `None` when they are more than
    /// [`SH_TOTALS_MAX_GAP`] apart or either is no longer on the best chain.
    /// The ends are checked after the rows are read: a block between them
    /// that changed would have changed the higher end too.
    #[doc(hidden)]
    pub fn shift_sh_stats(
        &self,
        sh: &[u8; 32],
        stats: ScriptHashChainStats,
        from: (u32, [u8; 32]),
        to: (u32, [u8; 32]),
    ) -> Result<Option<ScriptHashChainStats>, QueryError> {
        self.shift_sh_stats_within(sh, stats, from, to, SH_TOTALS_MAX_GAP)
    }

    /// [`Self::shift_sh_stats`] for ends at most `max_gap` blocks apart. A
    /// seed reads for as long as its read budget makes it, so the blocks
    /// applied meanwhile are not bounded by [`SH_TOTALS_MAX_GAP`].
    fn shift_sh_stats_within(
        &self,
        sh: &[u8; 32],
        stats: ScriptHashChainStats,
        from: (u32, [u8; 32]),
        to: (u32, [u8; 32]),
        max_gap: u32,
    ) -> Result<Option<ScriptHashChainStats>, QueryError> {
        if from.0.abs_diff(to.0) > max_gap {
            return Ok(None);
        }
        let one = HashMap::from([(*sh, stats)]);
        Ok(self
            .shift_sh_stats_many(one, from, to)?
            .and_then(|mut moved| moved.remove(sh)))
    }

    /// `stats` of several scripts as of block `from` moved to block `to` by
    /// the rows of the blocks between them, each block read once for all of
    /// them ([`Self::sh_block_rows`]). A script whose counts or sums would
    /// leave their range is left out. `None` when either end is no longer
    /// on the best chain; the ends are checked after the rows are read, as
    /// a block between them that changed would have changed the higher end
    /// too.
    pub(crate) fn shift_sh_stats_many(
        &self,
        mut stats: HashMap<[u8; 32], ScriptHashChainStats>,
        from: (u32, [u8; 32]),
        to: (u32, [u8; 32]),
    ) -> Result<Option<HashMap<[u8; 32], ScriptHashChainStats>>, QueryError> {
        let (lo, hi, undo) = if to.0 >= from.0 {
            (from.0, to.0, false)
        } else {
            (to.0, from.0, true)
        };
        for h in lo.saturating_add(1)..=hi {
            if stats.is_empty() {
                break;
            }
            let fks = self.block_tx_fks(Height(h))?;
            for (sh, rows) in self.sh_block_rows(&fks, |k| stats.contains_key(k))? {
                let block = rows.stats();
                let next = stats.get(&sh).and_then(|s| s.checked_apply(&block, undo));
                match next {
                    Some(next) => {
                        stats.insert(sh, next);
                    }
                    None => {
                        stats.remove(&sh);
                    }
                }
            }
        }
        for (h, hash) in [from, to] {
            match self.header_at_height(Height(h))? {
                Some((_, rec)) if rec.hash == hash => {}
                _ => return Ok(None),
            }
        }
        Ok(Some(stats))
    }

    /// Chain stats of `sh` as of `view` from the kept totals. `None` sends
    /// the caller to the join: totals off, a script at or under the cap and
    /// not kept, a view too far from the kept height, a full set, or the
    /// spend index off.
    ///
    /// A script above the cap without kept totals is never joined here.
    /// With a complete spend history it is queued for the background seed
    /// and the read is [`StoreError::ShTotalsSeeding`]; without one it is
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
        let (through, kept) = {
            let s = self.sh_totals.read();
            (s.through, s.records.get(sh).cloned())
        };
        let through = match through {
            Some(t) => t,
            None => match self.anchor_sh_totals()? {
                Some(t) => t,
                None => return Ok(None),
            },
        };
        if let Some(stats) = kept {
            return self.shift_sh_stats(sh, stats, through, at);
        }
        let cap = self.max_sh_creates();
        if cap == 0 || self.scripthash_create_count(sh)? <= cap {
            return Ok(None);
        }
        if through.0.abs_diff(at.0) > SH_TOTALS_MAX_GAP
            || self.sh_totals.read().records.len() >= SH_TOTALS_MAX_KEYS
        {
            return Ok(None);
        }
        match self.sh_spend.history_complete(sh) {
            None => Ok(None),
            Some(false) => Err(StoreError::ShSpendUnavailable(ShSpendRefusal::Building)),
            Some(true) => {
                self.sh_totals.queue_seed(sh);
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

    /// Seed the oldest queued script ([`ShTotals::queue_seed`]); with none
    /// queued, run the shared pass under way ([`Self::sh_totals_pass_run`]),
    /// or seed the next tracked script of the pass
    /// ([`Self::sh_totals_queue_tracked`], begun here when it is due; when
    /// its scripts cost more than one shared pass it starts that instead).
    /// `None` when there is no script seeded. A queued script leaves the queue
    /// whatever the outcome; a read that finds it still unkept queues it
    /// again. A tracked script's seed stops when a read queues another
    /// script, and the script goes back to the front of the pass.
    pub fn sh_totals_seed_next(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<Option<[u8; 32]>, QueryError> {
        if let Some(sh) = self.sh_totals.seeds.take() {
            let res = self.sh_totals_seed(&sh, throttle, pacer);
            self.sh_totals.seeds.done(&sh);
            return res.map(|()| Some(sh));
        }
        if self.sh_totals_pass_pending() {
            self.sh_totals_pass_run(throttle, pacer)?;
            return Ok(None);
        }
        let Some(sh) = self.sh_totals_next_tracked()? else {
            return Ok(None);
        };
        let mut pacer = YieldToReads {
            inner: pacer,
            reads: &self.sh_totals.seeds,
            sh,
        };
        let res = self.sh_totals_seed(&sh, throttle, &mut pacer);
        if pacer.yielded() && !self.sh_totals.read().records.contains_key(&sh) {
            self.sh_totals.tracked().order.push_front(sh);
        }
        res.map(|()| Some(sh))
    }

    /// The seeder's wait: `true` at once when a script is queued, a shared
    /// pass is under way, or the pass over the tracked scripts has one left
    /// or is due, else after
    /// waiting up to `timeout` for a queued script.
    pub fn sh_totals_wait(&self, timeout: Duration) -> bool {
        if self.sh_totals_passes()
            && (self.sh_totals_pass_pending() || {
                let generation = self.sh_spend.history_generation();
                let pass = self.sh_totals.tracked();
                !pass.order.is_empty() || pass.due(generation)
            })
        {
            return true;
        }
        self.sh_totals.wait_for_seed(timeout)
    }

    /// Kept totals are on and there is a cap to keep them above.
    pub(crate) fn sh_totals_passes(&self) -> bool {
        self.sh_totals_enabled() && self.max_sh_creates() > 0
    }

    /// Begin a pass: every script the spend index tracks with a complete
    /// history and no kept totals, fewest creates first and by scripthash
    /// among equals, so the scripts that cost the least leave the 503
    /// first. A script electrs does not index
    /// ([`crate::scripthash::electrs_skips_script`]) is left out and its
    /// kept totals, if any, removed. The scripts the pass holds.
    pub fn sh_totals_queue_tracked(&self) -> Result<usize, QueryError> {
        let mut creates = 0u64;
        let (keys, history_generation) = self.sh_spend.snapshot_with_generation();
        let todo: VecDeque<[u8; 32]> = match keys {
            Some(keys) if self.sh_totals_passes() => {
                let mut todo = Vec::new();
                for sh in keys
                    .history_done
                    .iter()
                    .filter(|sh| keys.keys.contains_key(*sh))
                {
                    if self.sh_seed_skips(sh)? {
                        self.drop_sh_totals_of(sh);
                    } else if !self.sh_totals.holds(sh) {
                        todo.push((self.scripthash_create_count(sh)?, *sh));
                    }
                }
                todo.sort_unstable();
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
    /// them instead and this is `None`.
    fn sh_totals_next_tracked(&self) -> Result<Option<[u8; 32]>, QueryError> {
        if !self.sh_totals_passes() {
            return Ok(None);
        }
        let generation = self.sh_spend.history_generation();
        if self.sh_totals.tracked().due(generation) {
            self.sh_totals_queue_tracked()?;
            let shared = {
                let mut pass = self.sh_totals.tracked();
                if !pass.order.is_empty() && self.sh_totals_pass_wanted(pass.creates) {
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
            if !self.sh_totals.read().records.contains_key(&sh)
                && self.scripthash_create_count(&sh)? > self.max_sh_creates()
            {
                return Ok(Some(sh));
            }
        }
    }

    /// Seed the kept totals of `sh`: its chain stats at the pinned
    /// scripthash view, moved to the kept height and stored only if both
    /// blocks are still on the best chain, the kept height did not change
    /// meanwhile, and the set has room. Nothing for a script already kept,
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
        if self.anchor_sh_totals()?.is_none() || self.sh_totals.read().records.contains_key(sh) {
            return Ok(());
        }
        let Some(stats) = self.sh_totals_fold(sh, &view, throttle, pacer)? else {
            return Ok(());
        };
        let Some(through) = self.sh_totals.read().through else {
            return Ok(());
        };
        let at = (view.height.0, view.hash);
        let Some(seed) = self.shift_sh_stats_within(sh, stats, at, through, u32::MAX)? else {
            return Ok(());
        };
        let mut s = self.sh_totals.write();
        if s.through == Some(through) && s.records.len() < SH_TOTALS_MAX_KEYS {
            s.records.insert(*sh, seed);
            self.sh_totals.dirty.store(true, AtomicOrdering::SeqCst);
        }
        Ok(())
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
    /// view a disconnect took out meanwhile is [`StoreError::Stale`].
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
        let gap = self.sh_spend_fold_gap(sh, view)?;
        let genesis = self.genesis_coinbase_fk()?;
        let keys = (sh_spend_history_key(sh), sh_spend_live_key(sh));
        let mut fold = ShFold {
            sh: *sh,
            view,
            throttle,
            start: pacer.io(),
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
            fold.pace(pacer);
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
        let fks = self.sh_spend_window(&fold.sh, &(*history_key, *live_key), gap, side.lo, n)?;
        side.advance(&fks, n);
        for (i, spender) in fks.into_iter().enumerate() {
            if i % n == 0 && i > 0 {
                fold.pace(pacer);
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
        fold.pace(pacer);
        Ok(true)
    }

    /// At least `n` of the oldest spenders at or above fk `lo` in a
    /// script's history and live lists (`keys`) and in `gap`
    /// ([`Self::sh_spend_fold_gap`]), in fk order, or every one from `lo`
    /// when there are fewer.
    pub(crate) fn sh_spend_window(
        &self,
        sh: &[u8; 32],
        (history_key, live_key): &([u8; 32], [u8; 32]),
        gap: &[Fk],
        lo: u64,
        n: usize,
    ) -> Result<Vec<Fk>, QueryError> {
        use crate::sh_rows::ShRowsList;
        let hints = [
            self.sh_rows_hints(sh, ShRowsList::History),
            self.sh_rows_hints(sh, ShRowsList::Live),
        ];
        let (history, live) = {
            let guard = self.sh_spend.table_read();
            let Some(table) = guard.as_ref() else {
                return Err(StoreError::ShSpendUnavailable(ShSpendRefusal::Building));
            };
            (
                table.create_fks_from_hints(history_key, lo, n, &hints[0])?,
                table.create_fks_from_hints(live_key, lo, n, &hints[1])?,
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
    /// for every outpoint of that parent.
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
        let mut coins: HashMap<([u8; 32], u32), i64> = HashMap::new();
        for (txid, vouts) in &parents {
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
