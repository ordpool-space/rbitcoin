//! Tip-mode transaction relay (P4): inv/getdata/tx + mempool announce.
//!
//! Heavy relay is **gated** on [`MempoolHub::set_relay_enabled`] (false during IBD).
//! Package admit is RPC `submitpackage` / Esplora `POST /txs/package` /
//! [`MempoolHub::accept_package_async`]. There is no P2P package command (BIP331
//! is not in rust-bitcoin 0.32 `NetworkMessage`).

use crate::broadcast_reject::BroadcastReject;
use crate::fee_history::{FeeHistory, HistoricalFeeBlock};
use crate::fee_history_file;
use crate::inv_bucket::{InvBuckets, InvDirection};
use crate::lock_order::{ConnectTurn, LockRank, Ordered, OrderedMutex, OrderedRwLock};
use crate::perf_meter::PerfCounter;
use arc_swap::ArcSwap;
use bitcoin::hashes::Hash;
use bitcoin::p2p::message_blockdata::Inventory;
use bitcoin::{Amount, OutPoint, ScriptBuf, Transaction, TxOut, Txid, Wtxid};
use rbitcoin_consensus::policy::DEFAULT_MAX_RAW_TX_FEE_SAT_KVB;
use rbitcoin_consensus::TxRules;
use rbitcoin_mempool::{
    fee_at_target_sat_kvb, fine_candidate_rates, flow_for_depth, frontier_feerate_from_chunks,
    hold_defined_then_monotone, min_rate_for_capacity, percentile_sat, published_depth_rate,
    weight_above_from_chunks, AcceptError, AcceptResult, ActiveMempool, ChainPrevout, ChainTipCtx,
    Chunk, Coin, FeeFlowMeter, OrphanSnapshot, PackageMembers, PrepareOpts, Removal, RemovalReason,
    SelectBudget, Selected, StockAbove, UtxoProvider, BLOCK_WEIGHT_WU, MAX_PACKAGE_COUNT,
};
use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::{ConnectedOutputs, Query};
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
#[cfg(all(debug_assertions, feature = "testutil"))]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, Notify};

/// Bridge used only when a sync production caller (`remove_for_block*`,
/// `reorg_reaccept`, `load_core_mempool_dat`/`import_tx`) must promote orphans
/// or restore replaced conflicts via the async admission engine.
///
/// Runs directly on a `current_thread` runtime when the caller has no Tokio
/// runtime, or on a one-shot OS thread when called from inside one (e.g.
/// `spawn_blocking` or `#[tokio::test]`), so it avoids nesting runtimes and
/// never starves a shared worker pool. Panics in `fut` propagate on both paths.
///
/// `fut` waits for `rbtc-off-pool`. The check is here because the bridge
/// thread does not know what its caller holds.
#[track_caller]
fn run_mempool_sync<F>(fut: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    crate::reactor::reject_off_pool_deadlock();
    let run = move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("mempool bridge runtime")
            .block_on(fut);
    };
    if tokio::runtime::Handle::try_current().is_ok() {
        std::thread::Builder::new()
            .name("rbtc-mempool-bridge".into())
            .spawn(run)
            .expect("mempool bridge thread")
            .join()
            .unwrap_or_else(|p| std::panic::resume_unwind(p));
    } else {
        run();
    }
}

thread_local! {
    /// `None` locks [`MempoolHub::template_prev`]. `Some` is a sample taken
    /// before the store-read permit: `Some(None)` is a pool with no stripped tip.
    static TEMPLATE_PREV_SAMPLE: Cell<Option<Option<[u8; 32]>>> = const { Cell::new(None) };
}

/// This thread's [`MempoolHub::template_prev`] returns `sample` and does not lock.
///
/// Connect holds that mutex from before the tip moves until the strip is
/// recorded. Callers sample on `rbtc-off-pool` with no store permit, then arm
/// the sample around the header and mempool reads.
#[doc(hidden)]
pub fn arm_template_prev_sample(sample: Option<[u8; 32]>) -> TemplatePrevSample {
    TEMPLATE_PREV_SAMPLE.with(|c| c.set(Some(sample)));
    TemplatePrevSample(())
}

/// Clears [`arm_template_prev_sample`] on drop.
#[doc(hidden)]
pub struct TemplatePrevSample(());

impl Drop for TemplatePrevSample {
    fn drop(&mut self) {
        TEMPLATE_PREV_SAMPLE.with(|c| c.set(None));
    }
}

/// Tip sample for one template build, and the store-read permit for that build.
#[doc(hidden)]
pub struct TemplateBuildSample {
    /// `None` means this request has no mempool, so the build must not arm a
    /// sample. `Some` is armed, including `Some(None)` when the pool has no
    /// stripped tip.
    pub armed: Option<Option<[u8; 32]>>,
    pub permit: Option<rbitcoin_query::StorePermit>,
}

/// Sample the stripped tip once no [`TemplateHold`] owns `template_prev`.
///
/// The sample runs on `rbtc-off-pool` with `try_template_prev`, so a connect
/// holding the mutex never parks the one off-pool thread. A waiter sleeps
/// on the hub's template-change notification and retries after the hold drops.
async fn sample_template_prev_stable(mp: &Arc<MempoolHub>) -> (Option<[u8; 32]>, u64) {
    loop {
        let changed = mp.template_prev_changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let hub = Arc::clone(mp);
        let (sample, mark) = crate::reactor::off_pool(move || {
            let sample = hub.try_template_prev();
            let mark = hub.template_mark_gen();
            (sample, mark)
        })
        .await;
        if let Some(sample) = sample {
            if mark & 1 == 0 {
                return (sample, mark);
            }
        } else if mark & 1 == 0 {
            // The mutex is only held transiently by another reader or a
            // direct note; a template hold always keeps the mark odd.
            tokio::task::yield_now().await;
            continue;
        }
        #[cfg(all(debug_assertions, feature = "testutil"))]
        mp.template_prev_waiters.fetch_add(1, Ordering::SeqCst);
        #[cfg(all(debug_assertions, feature = "testutil"))]
        let _leave = LeaveWait(&mp.template_prev_waiters);
        changed.await;
    }
}

/// The stripped tip, waiting for any active [`TemplateHold`] without
/// occupying `rbtc-off-pool`.
#[doc(hidden)]
pub async fn sample_template_prev(mp: Option<Arc<MempoolHub>>) -> Option<[u8; 32]> {
    let mp = mp?;
    sample_template_prev_stable(&mp).await.0
}

/// Read the template tip for a build.
///
/// The first read runs on `rbtc-off-pool` with no store permit, and it waits
/// asynchronously if connect holds the tip mutex. After one permit, the same
/// thread reads again with `try_lock`. The build keeps that permit only when
/// both reads match and the template mark generation is even and unchanged. A
/// miss drops the permit and reads again. No mempool only takes the permit.
#[doc(hidden)]
pub async fn sample_template_prev_for_build(mp: Option<Arc<MempoolHub>>) -> TemplateBuildSample {
    let Some(mp) = mp else {
        return TemplateBuildSample {
            armed: None,
            permit: crate::reactor::acquire_armed_store_budget().await,
        };
    };
    loop {
        let (sample, settle) = sample_template_prev_stable(&mp).await;
        let permit = crate::reactor::acquire_armed_store_budget().await;
        let hub = Arc::clone(&mp);
        let (peek, settle_now) = crate::reactor::off_pool(move || {
            let peek = hub.try_template_prev();
            let settle_now = hub.template_mark_gen();
            (peek, settle_now)
        })
        .await;
        if peek == Some(sample) && settle_now == settle && settle_now % 2 == 0 {
            return TemplateBuildSample {
                armed: Some(sample),
                permit,
            };
        }
        drop(permit);
        tokio::task::yield_now().await;
    }
}

tokio::task_local! {
    /// Walk queue on the async admit task. An `off_pool` thread cannot see it,
    /// so publish records txids only after that join. A mutex keeps the admit
    /// future `Send`: a `RefCell` guard is not.
    static ASYNC_PROMOTE_NOTES: std::sync::Mutex<Option<Vec<Txid>>>;
}

/// Most orphans announced by the delivering peer that `admit_then_promote`
/// verifies inline before answering `on_tx`: capped at one maximal ancestor
/// chain ([`MAX_PACKAGE_COUNT`]) so larger floods and other peers' parked trees
/// stay deferred under [`OrphanTurn::Shared`].
const MAX_INLINE_OWN_ORPHANS: usize = MAX_PACKAGE_COUNT;

/// Whether promoted orphans wait for each other across tasks.
#[derive(Clone, Copy)]
enum OrphanTurn {
    /// Something waits for the promotion: a block connect, or a local submit.
    Now,
    /// Nothing does. One orphan at a time among the shared turns, so peers cannot
    /// fill the script pool with them.
    Shared,
}

#[path = "parent_req.rs"]
#[doc(hidden)]
pub mod parent_req;
pub use parent_req::{DueParent, InvSource, ParentNote};

pub(crate) enum WtxidInvState<P> {
    NeedFetch,
    Have,
    NewOrphanAnnouncer(P, Vec<Txid>),
    Contended,
}

/// Lock `m` without blocking a Tokio worker outside [`crate::reactor::BlockingRegion`].
/// Returns `None` on reactor contention; waits when off-reactor or inside a blocking region.
pub(crate) fn lock_or_contended<T>(
    m: &std::sync::Mutex<T>,
) -> Option<std::sync::MutexGuard<'_, T>> {
    match m.try_lock() {
        Ok(g) => Some(g),
        Err(std::sync::TryLockError::Poisoned(e)) => Some(e.into_inner()),
        Err(std::sync::TryLockError::WouldBlock) => {
            if crate::reactor::on_tokio_worker() && !crate::reactor::in_blocking_region() {
                return None;
            }
            Some(m.lock().unwrap_or_else(|e| e.into_inner()))
        }
    }
}

enum WtxidReadHit<P> {
    Graph(Txid),
    Have,
    Orphan(P, Vec<Txid>),
    Miss,
}

fn has_parent_in_mempool_or_orphanage(g: &ActiveMempool, txid: &Txid) -> bool {
    g.graph.contains(txid)
        || g.orphanage
            .contains_wtxid(&Wtxid::from_byte_array(txid.to_byte_array()))
}

/// Classify an incoming `WTx` inv under a single mempool read lock.
///
/// Mirrors Bitcoin Core `TxOrphanage::HaveTxFromPeer`
/// (`txdownloadman_impl.cpp:179-198, 229-234`): once a peer is recorded as an
/// orphan announcer, repeat `WTx` invs for that orphan return `Have` in O(1)
/// without reading inputs or locking `ParentTracker`. That intentionally stays
/// true after a parent request expires (`expire_peer_inflight`, matching Core
/// `TxRequestTracker::MakeCompleted` at `txrequest.cpp:455-469, 492-495`) or
/// gets `notfound`; the timed-out peer is not retried via repeat orphan invs
/// (`take_due_parent_getdata_waits_inbound_txid_delay`), while a direct parent
/// inv or another peer's orphan inv still requests the missing parent.
fn classify_wtxid_read<P>(
    g: &ActiveMempool,
    wtxid: &Wtxid,
    peer: Option<(u64, P)>,
) -> WtxidReadHit<P> {
    if let Some(txid) = g.graph.txid_for_wtxid(wtxid) {
        return WtxidReadHit::Graph(txid);
    }
    if !g.orphanage.contains_wtxid(wtxid) {
        return WtxidReadHit::Miss;
    }
    let Some((peer_id, ctx)) = peer else {
        return WtxidReadHit::Have;
    };
    if g.orphanage.has_announcer_for(wtxid, peer_id) {
        return WtxidReadHit::Have;
    }
    let mut parents = g.orphanage.input_parents_of(wtxid);
    parents.retain(|txid| !has_parent_in_mempool_or_orphanage(g, txid));
    if parents.is_empty() {
        WtxidReadHit::Have
    } else {
        WtxidReadHit::Orphan(ctx, parents)
    }
}

/// DEBUG line for a tx dropped because `parent`, one of the inputs it
/// misses, was recently rejected (Core `fRejectedParents`).
fn log_rejected_parent_drop(tx: &Transaction, parent: &Txid) {
    rbitcoin_log::debug!(
        Txrelay,
        "drop {} (wtxid={}): parent {parent} was recently rejected",
        tx.compute_txid(),
        tx.compute_wtxid()
    );
}

/// [`log_rejected_parent_drop`] for a missing input whose parent the pool
/// holds as invalid: admit then fails with `MissingPrevout` instead of
/// `Orphaned`.
fn log_invalid_parent_drop(pool: &ActiveMempool, tx: &Transaction, e: &AcceptError) {
    if let AcceptError::MissingPrevout(op) = e {
        if pool.recent_invalid.contains(&op.txid) {
            log_rejected_parent_drop(tx, &op.txid);
        }
    }
}

/// DEBUG line for a promoted orphan that did not enter the mempool. A
/// duplicate is not a failure, and a repark or a rejected parent logs itself.
fn log_promote_failure(txid: &Txid, wtxid: &Wtxid, result: &Result<AcceptResult, AcceptError>) {
    let Err(e) = result else {
        return;
    };
    if matches!(e, AcceptError::Duplicate(_) | AcceptError::Orphaned { .. }) {
        return;
    }
    rbitcoin_log::debug!(
        Txrelay,
        "orphan {txid} (wtxid={wtxid}) not accepted after its parent: {}",
        e.mempool_reject_reason()
    );
}

fn orphan_parent_reqtime(preferred: bool, now: u64) -> u64 {
    let delay = TXID_RELAY_DELAY_SECS
        + if preferred {
            0
        } else {
            NONPREF_PEER_TX_DELAY_SECS
        };
    now.saturating_add(delay)
}

fn schedule_parents_locked(
    g: &mut parent_req::ParentTracker,
    missing: &[Txid],
    peer: u64,
    preferred: bool,
    now: u64,
) {
    let reqtime = orphan_parent_reqtime(preferred, now);
    for p in missing {
        g.schedule(p.to_byte_array(), peer, preferred, reqtime);
    }
}

/// Max age of a published fee snapshot before a lazy refresh (see
/// [`MempoolHub::maybe_refresh_fee_snapshot`]).
#[doc(hidden)]
pub const FEE_SNAPSHOT_MAX_AGE: Duration = Duration::from_secs(1);

/// Dirty, older than `max_age`, or computed after `now`. Shared by the fee
/// and tx snapshot gates.
#[doc(hidden)]
pub fn is_stale(computed_at: Instant, now: Instant, dirty: bool, max_age: Duration) -> bool {
    dirty
        || now
            .checked_duration_since(computed_at)
            .map(|age| age >= max_age)
            .unwrap_or(true)
}

/// Local txs no peer has requested yet.
#[doc(hidden)]
pub const UNBROADCAST_FILE: &str = "unbroadcast";
/// Local txs whose private broadcast has not ended.
const PRIVATE_BROADCAST_FILE: &str = "private_broadcast";

/// The txids in `name` under the mempool directory. No file is an empty set.
#[doc(hidden)]
pub fn load_txid_file(dir: &Path, name: &str) -> HashSet<Txid> {
    let Ok(bytes) = std::fs::read(dir.join(name)) else {
        return HashSet::new();
    };
    bytes
        .as_chunks::<32>()
        .0
        .iter()
        .map(|c| {
            let mut a = [0u8; 32];
            a.copy_from_slice(c);
            Txid::from_byte_array(a)
        })
        .collect()
}

#[doc(hidden)]
pub fn persist_txid_file(
    dir: &Path,
    name: &str,
    set: &HashSet<Txid>,
) -> Result<(), rbitcoin_store::StoreError> {
    let mut buf = Vec::with_capacity(set.len() * 32);
    for t in set {
        buf.extend_from_slice(&t.to_byte_array());
    }
    // Replaced whole: a crash keeps the previous set, never a truncated one.
    rbitcoin_store::file::write_synced_tmp_rename(&dir.join(name), &buf)
}

/// `prioritisetransaction` deltas in the mempool dir: a 32-byte txid and an
/// `i64` LE for each, then an 8-byte sha256d prefix of those rows. No file is
/// no deltas.
#[doc(hidden)]
pub const FEE_DELTAS_FILE: &str = "fee_deltas";

fn load_fee_deltas(dir: &Path) -> HashMap<Txid, i64> {
    let bytes = match std::fs::read(dir.join(FEE_DELTAS_FILE)) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return HashMap::new(),
        Err(e) => {
            rbitcoin_log::warn!("mempool: prioritised fees not read: {e}");
            return HashMap::new();
        }
    };
    let rows = bytes
        .split_last_chunk::<8>()
        .filter(|(rows, sum)| crate::fee_history_file::check(rows)[..8] == sum[..])
        .and_then(|(rows, _)| match rows.as_chunks::<40>() {
            (rows, []) => Some(rows),
            _ => None,
        });
    let Some(rows) = rows else {
        rbitcoin_log::warn!("mempool: prioritised fees dropped: {FEE_DELTAS_FILE} is damaged");
        return HashMap::new();
    };
    rows.iter()
        .filter_map(|row| {
            let (txid, delta) = row.split_first_chunk::<32>()?;
            let delta = i64::from_le_bytes(delta.try_into().ok()?);
            Some((Txid::from_byte_array(*txid), delta))
        })
        .collect()
}

/// Depths the refresh evaluates. Every other confirm target is
/// [`fee_at_target_sat_kvb`] on this table (after target 0 → default map).
#[doc(hidden)]
pub const FEE_SNAPSHOT_DEPTHS: &[u32] = &[1, 2, 3, 4, 5, 6, 10, 20, 144, 504, 1008];
/// Txstat body bytes scanned and retained for historical fee estimates.
#[doc(hidden)]
pub const FEE_HISTORY_TXSTAT_BYTE_BUDGET: u64 = 1 << 30;

/// Journal of connects since the last fee history snapshot.
#[derive(Debug)]
#[doc(hidden)]
pub struct FeeJournal {
    pub file: std::fs::File,
    pub since_snapshot: u32,
}

/// Result summary for the asynchronous historical txstat preload.
#[derive(Clone, Debug, Default)]
pub struct FeeHistoryBackfillStats {
    pub tip_height: Option<u32>,
    pub oldest_height: Option<u32>,
    pub heights_scanned: u64,
    pub valid_samples: u64,
    pub skipped_heights: u64,
    pub failed_heights: u64,
    pub txstat_bytes: u64,
    /// Heights restored from the fee history file before the scan.
    pub file_heights: u64,
    /// Snapshot targets whose historical estimate answers after the preload.
    pub ready_targets: u64,
    pub total_targets: u64,
    pub history_exhausted: bool,
    /// Heights the history already held, counted without a chain read.
    pub retained_heights: u64,
    pub first_error: Option<String>,
}

/// Immutable published fee table + mining chunks (request path never walks the graph).
#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct FeeSnapshot {
    /// sat/kvB at [`FEE_SNAPSHOT_DEPTHS`], same order. `None` is no rate.
    pub depth_rates_sat_kvb: Vec<Option<u64>>,
    /// Best-first mining chunks from the last refresh (histogram / frontier).
    pub chunks: Vec<Chunk>,
    /// Per-chunk Σ raw member vsize, parallel to [`Self::chunks`] (histogram).
    pub chunk_raw_vsize: Vec<u64>,
    /// Live tx count from the same graph read as [`Self::chunks`].
    pub count: usize,
    /// Σ `(weight + 3) / 4` over live entries (GET `/mempool` `vsize`).
    pub vsize: u64,
    /// Σ `fee_sat` over live entries.
    pub total_fee: u64,
    /// Flow fullness α at this refresh (`0.0..=1.0`; see `FeeFlowMeter::fullness`).
    pub flow_fullness: f64,
    pub computed_at: Instant,
}

impl FeeSnapshot {
    #[doc(hidden)]
    pub fn empty(now: Instant) -> Self {
        Self {
            depth_rates_sat_kvb: vec![None; FEE_SNAPSHOT_DEPTHS.len()],
            chunks: Vec::new(),
            chunk_raw_vsize: Vec::new(),
            count: 0,
            vsize: 0,
            total_fee: 0,
            flow_fullness: 0.0,
            computed_at: now,
        }
    }

    /// `target`'s rate in sat/kvB, at least `floor_sat_kvb`; `None` without one.
    #[doc(hidden)]
    pub fn rate_sat_kvb(&self, target: u32, floor_sat_kvb: u64) -> Option<u64> {
        fee_at_target_sat_kvb(FEE_SNAPSHOT_DEPTHS, &self.depth_rates_sat_kvb, target)
            .map(|sat| sat.max(floor_sat_kvb))
    }

    #[doc(hidden)]
    pub fn histogram(&self) -> Vec<(u64, u64)> {
        let mut by_rate: std::collections::BTreeMap<u64, u64> = std::collections::BTreeMap::new();
        // Raw vsize (electrs `tx.vsize()`), so buckets sum to GET `/mempool` `vsize`.
        for (ch, vsize) in self.chunks.iter().zip(&self.chunk_raw_vsize) {
            let rate = ch.fee_rate_sat_per_kvb();
            *by_rate.entry(rate).or_insert(0) += vsize;
        }
        by_rate.into_iter().rev().collect()
    }
}

/// What [`MempoolHub::liveness_candidates`] found.
#[derive(Default)]
pub(crate) struct Unlisted {
    /// Pooled txs the reply would list if the peer had them.
    pub(crate) comparable: usize,
    /// Those of them it did not list.
    pub(crate) missing: usize,
    /// Every pooled tx it did not list, also those it never lists.
    pub(crate) ask: Vec<(Txid, Wtxid)>,
}

/// One live tx in [`MempoolHub::relay_rows_in_mining_order`].
pub(crate) struct RelayRow {
    pub(crate) txid: Txid,
    pub(crate) wtxid: Wtxid,
    /// Modified fee over sigop-adjusted size, as `feefilter` compares it.
    pub(crate) rate_sat_kvb: u64,
}

/// Published live-mempool txs (txid-sorted). Lazy: unix `/internal` mempool-tx
/// pages Arc-load; admit only sets dirty. Esplora fills [`MempoolTxSnapEntry::json`]
/// once per entry. `GET /mempool` uses the fee snapshot, not this.
#[derive(Debug)]
pub struct MempoolTxSnapshot {
    pub entries: Vec<MempoolTxSnapEntry>,
    pub computed_at: Instant,
}

/// One live mempool tx in [`MempoolTxSnapshot`].
#[derive(Debug)]
pub struct MempoolTxSnapEntry {
    pub txid: Txid,
    pub fee_sat: u64,
    pub weight: u64,
    pub tx: Arc<Transaction>,
    pub json: std::sync::OnceLock<Box<str>>,
}

impl MempoolTxSnapshot {
    #[doc(hidden)]
    pub fn empty(now: Instant) -> Self {
        Self {
            entries: Vec::new(),
            computed_at: now,
        }
    }

    pub fn entries(&self) -> &[MempoolTxSnapEntry] {
        &self.entries
    }

    pub fn get(&self, txid: &Txid) -> Option<&MempoolTxSnapEntry> {
        self.entries
            .binary_search_by(|e| e.txid.cmp(txid))
            .ok()
            .map(|i| &self.entries[i])
    }

    /// Exclusive cursor: entries strictly after `last` in txid order.
    pub fn page(&self, last: Option<&Txid>, max: usize) -> &[MempoolTxSnapEntry] {
        let start = match last {
            None => 0,
            Some(tid) => match self.entries.binary_search_by(|e| e.txid.cmp(tid)) {
                Ok(i) => i.saturating_add(1),
                Err(i) => i,
            },
        };
        let end = start.saturating_add(max).min(self.entries.len());
        &self.entries[start..end]
    }
}

/// BIP68 time-form relative lock (`SEQUENCE_LOCKTIME_TYPE_FLAG`, disable unset).
#[doc(hidden)]
pub fn tx_has_bip68_time_lock(tx: &Transaction) -> bool {
    if !rbitcoin_consensus::bip68_active_for_tx(tx) {
        return false;
    }
    tx.input.iter().any(|inp| {
        let seq = inp.sequence.to_consensus_u32();
        seq & rbitcoin_consensus::SEQUENCE_LOCKTIME_DISABLE_FLAG == 0
            && seq & rbitcoin_consensus::SEQUENCE_LOCKTIME_TYPE_FLAG != 0
    })
}

/// Resolve prevouts from the relational archive (confirmed **unspent** UTXOs).
///
/// Returns no coin when the create is unknown **or** a confirmed-strong spender
/// exists (finding 010 — mirror Core coins-view spentness).
pub struct QueryUtxoProvider<'a> {
    pub query: &'a Query,
    /// Per-call and single-threaded: set by `note_spender`, read by `get_coin`.
    pub need_create_mtp: std::cell::Cell<bool>,
    pub meter_get_coin: Option<&'a AtomicU64>,
    pub meter_create_mtp: Option<&'a AtomicU64>,
    /// Test seam for the Class C coinbase read. `0` uses the store.
    /// `1` is `Ok(false)`, `2` is `Ok(true)`, anything else is a read error.
    #[cfg(debug_assertions)]
    pub coinbase_read: std::sync::atomic::AtomicU8,
}

impl<'a> QueryUtxoProvider<'a> {
    pub fn new(query: &'a Query) -> Self {
        Self {
            query,
            need_create_mtp: std::cell::Cell::new(false),
            meter_get_coin: None,
            meter_create_mtp: None,
            #[cfg(debug_assertions)]
            coinbase_read: std::sync::atomic::AtomicU8::new(0),
        }
    }

    /// Class C coinbase bit for `fk` at `create_height`.
    ///
    /// `Ok(false)` is a height with no coinbase row. `Err` is a failed read;
    /// the caller leaves the coin unavailable.
    #[doc(hidden)]
    pub fn coinbase_flag(
        &self,
        fk: Fk,
        create_height: u32,
    ) -> Result<bool, rbitcoin_query::QueryError> {
        #[cfg(debug_assertions)]
        match self.coinbase_read.load(Ordering::Relaxed) {
            0 => {}
            1 => return Ok(false),
            2 => return Ok(true),
            _ => return Err(rbitcoin_store::StoreError::Corrupt("coinbase table")),
        }
        self.query.is_coinbase_create(fk, create_height)
    }
}

#[derive(Clone, Copy)]
enum PrevoutError {
    /// The connected-output lookup failed or had no usable tip. Historical
    /// `chain_prevout` callers see `Unknown` for this class.
    Lookup,
    /// The coin's own spender/coinbase read failed. Historical callers see
    /// `KnownUnavailable`; the startup recheck defers the row instead.
    Read,
}

impl UtxoProvider for QueryUtxoProvider<'_> {
    fn note_spender(&self, tx: &Transaction) {
        self.need_create_mtp.set(tx_has_bip68_time_lock(tx));
    }

    fn utxo_view_stamp(&self) -> Option<u64> {
        self.query.store().utxo_view_stamp()
    }

    fn get_coin(&self, op: &OutPoint) -> Option<Coin> {
        match self.chain_prevout(op) {
            ChainPrevout::Unspent(c) => Some(c),
            _ => None,
        }
    }

    fn chain_prevout(&self, op: &OutPoint) -> ChainPrevout {
        match self.chain_prevout_detailed(op) {
            Ok(prevout) => prevout,
            Err(PrevoutError::Lookup) => ChainPrevout::Unknown,
            Err(PrevoutError::Read) => ChainPrevout::KnownUnavailable,
        }
    }
}

impl QueryUtxoProvider<'_> {
    fn resolve_chain_prevout(
        &self,
        op: &OutPoint,
    ) -> Result<Option<(ConnectedOutputs, u32)>, PrevoutError> {
        let resolved = self
            .query
            .connected_tx_outputs_at(&op.txid.to_byte_array(), &[op.vout])
            .map_err(|_| PrevoutError::Lookup)?;
        let Some(resolved) = resolved else {
            return Ok(None);
        };
        let Some(tip) = self.query.tip_height() else {
            return Ok(None);
        };
        Ok(Some((resolved, tip.0)))
    }

    fn chain_prevout_detailed(&self, op: &OutPoint) -> Result<ChainPrevout, PrevoutError> {
        if let Some(m) = self.meter_get_coin {
            m.fetch_add(1, Ordering::Relaxed);
        }
        let Some((resolved, tip)) = self.resolve_chain_prevout(op)? else {
            return Ok(ChainPrevout::Unknown);
        };
        if let Some(read) = self.try_read_resolved_prevout(op, resolved, tip)? {
            return Ok(read);
        }
        let Some((resolved, tip)) = self.resolve_chain_prevout(op)? else {
            return Ok(ChainPrevout::Unknown);
        };
        Ok(self
            .try_read_resolved_prevout(op, resolved, tip)?
            .unwrap_or(ChainPrevout::Unknown))
    }

    /// [`Self::chain_prevout`] that reports any store read error as `Err(())`
    /// instead of turning it into missing/spent. The startup recheck defers a
    /// row on `Err` (and on a stale/missing lookup) so a failed read cannot
    /// drop a valid saved transaction.
    #[allow(clippy::result_unit_err)] // a store fault is (); the recheck defers the row
    pub fn try_chain_prevout(&self, op: &OutPoint) -> Result<ChainPrevout, ()> {
        self.chain_prevout_detailed(op).map_err(|_| ())
    }

    /// Read the coin from the connected-output lookup. A row that left the
    /// chain, or a tip that moved, during the read is looked up once more.
    /// A second stale read is `Unknown`.
    ///
    /// A reorg that returns to the same tip during one read is not seen
    /// here. A commit reads under the pool write lock. Each connect's
    /// `remove_for_block_spent` and the reorg's `evict_after_reorg` take
    /// that lock after the store writes, so they drop what such a read let in.
    #[doc(hidden)]
    pub fn chain_prevout_from_resolved(
        &self,
        op: &OutPoint,
        resolved: ConnectedOutputs,
        tip: u32,
    ) -> ChainPrevout {
        match self.try_read_resolved_prevout(op, resolved, tip) {
            Ok(Some(prevout)) => return prevout,
            Err(PrevoutError::Read) => return ChainPrevout::KnownUnavailable,
            _ => {}
        }
        let Some((resolved, tip)) = self.resolve_chain_prevout(op).ok().flatten() else {
            return ChainPrevout::Unknown;
        };
        match self.try_read_resolved_prevout(op, resolved, tip) {
            Ok(Some(prevout)) => prevout,
            Err(PrevoutError::Read) => ChainPrevout::KnownUnavailable,
            _ => ChainPrevout::Unknown,
        }
    }

    /// `Ok(None)` means the resolved row needs a fresh lookup.
    fn try_read_resolved_prevout(
        &self,
        op: &OutPoint,
        resolved: ConnectedOutputs,
        tip: u32,
    ) -> Result<Option<ChainPrevout>, PrevoutError> {
        let (fk, create_height) = (resolved.0, resolved.1);
        if create_height > tip {
            return Ok(None);
        }
        let read = self.try_read_prevout(op, resolved, tip)?;
        // Checked after every read: a disconnect pops the row's fence height
        // (a later create may then take its fk) and a connect moves the tip.
        let same_height = self
            .query
            .store()
            .tx_height_get(fk)
            .map_err(|_| PrevoutError::Lookup)?
            == Some(create_height);
        let same_tip = self.query.tip_height() == Some(Height(tip));
        Ok((same_height && same_tip).then_some(read))
    }

    fn try_read_prevout(
        &self,
        op: &OutPoint,
        (fk, create_height, outs): ConnectedOutputs,
        tip: u32,
    ) -> Result<ChainPrevout, PrevoutError> {
        let Some((_, out)) = outs.into_iter().next() else {
            return Ok(ChainPrevout::KnownUnavailable);
        };
        if self
            .query
            .store()
            .has_confirmed_strong_spender_create_at(fk, op.vout, None, Some(tip))
            .map_err(|_| PrevoutError::Read)?
        {
            return Ok(ChainPrevout::KnownUnavailable);
        }
        // Core's coins view never stores an unspendable output.
        if rbitcoin_consensus::policy::is_unspendable(&out.script) {
            return Ok(ChainPrevout::KnownUnavailable);
        }
        let value = Amount::from_sat(out.value);
        let is_coinbase = self
            .coinbase_flag(fk, create_height)
            .map_err(|_| PrevoutError::Read)?;
        // Height 0 without a coinbase flag is not a coin. The named network
        // genesis coinbase is not a coin either. Unset, a height-0 coinbase
        // stays spendable for synthetic chains.
        if create_height == 0
            && (!is_coinbase
                || self
                    .query
                    .genesis_coinbase_txid
                    .get()
                    .is_some_and(|g| op.txid.to_byte_array() == *g))
        {
            return Ok(ChainPrevout::KnownUnavailable);
        }
        let create_mtp = if !self.need_create_mtp.get() {
            0
        } else {
            if let Some(m) = self.meter_create_mtp {
                m.fetch_add(1, Ordering::Relaxed);
            }
            rbitcoin_query::median_time_past(self.query, Height(create_height.saturating_sub(1)))
                .map_err(|_| PrevoutError::Read)?
        };
        Ok(ChainPrevout::Unspent(Coin {
            txout: TxOut {
                value,
                script_pubkey: ScriptBuf::from_bytes(out.script),
            },
            create_height,
            create_mtp,
            is_coinbase,
            create_fk: Some(fk),
        }))
    }
}

/// Mempool overlay state for one outpoint, sampled under one pool read lock.
pub enum MempoolOutpoint {
    Spent,
    Unspent(Option<TxOut>),
}

/// Verbose mempool entry captured under a single read lock of the pool.
#[derive(Debug, Clone)]
pub struct MempoolVerboseRow {
    pub txid: Txid,
    pub wtxid: Wtxid,
    pub fee: u64,
    pub weight: u64,
    pub adjusted_weight: u64,
    pub fee_delta: i64,
    pub accept_time: u64,
    pub accept_height: u32,
    pub unbroadcast: bool,
    pub signals_bip125: bool,
    pub depends: Vec<Txid>,
    pub spentby: Vec<Txid>,
    pub ancestorcount: u64,
    pub ancestorsize: u64,
    pub ancestorfees: u64,
    pub ancestor_mod_fee: i64,
    pub descendantcount: u64,
    pub descendantsize: u64,
    pub descendantfees: u64,
    pub descendant_mod_fee: i64,
    pub chunk_fee: i64,
    pub chunk_weight: u64,
}

struct VerboseRawNode {
    txid: Txid,
    wtxid: Wtxid,
    fee_sat: u64,
    weight: u64,
    sigop_cost: u64,
    fee_delta: i64,
    accept_time: u64,
    accept_height: u32,
    unbroadcast: bool,
    own_rbf: bool,
    parents: Vec<Txid>,
    children: Vec<Txid>,
}

struct VerboseCopy {
    bytes_per_sigop: u64,
    nodes: Vec<VerboseRawNode>,
    /// `None` means every entry in `nodes`, in order.
    targets: Option<Vec<usize>>,
}

#[derive(Clone, Copy)]
struct ClusterNodeStats {
    ancestorcount: u64,
    ancestorsize: u64,
    ancestorfees: u64,
    ancestor_mod_fee: i64,
    descendantcount: u64,
    descendantsize: u64,
    descendantfees: u64,
    descendant_mod_fee: i64,
    chunk_fee: i64,
    chunk_weight: u64,
    signals_bip125: bool,
}

fn verbose_relative_targets(nodes: &[VerboseRawNode], root: usize, ancestors: bool) -> Vec<usize> {
    let by_id: HashMap<Txid, usize> = nodes.iter().enumerate().map(|(i, n)| (n.txid, i)).collect();
    let mut visited = HashSet::new();
    visited.insert(root);
    let mut q = VecDeque::from([root]);
    let mut out = Vec::new();
    while let Some(cur) = q.pop_front() {
        let edges = if ancestors {
            &nodes[cur].parents
        } else {
            &nodes[cur].children
        };
        for id in edges {
            if let Some(&ni) = by_id.get(id) {
                if visited.insert(ni) {
                    out.push(ni);
                    q.push_back(ni);
                }
            }
        }
    }
    out.sort_by_key(|&i| nodes[i].txid);
    out
}

fn sum_relatives(
    positions: impl Iterator<Item = usize>,
    member_idxs: &[usize],
    nodes: &[VerboseRawNode],
    vsize: &[u64],
    mod_fee_i128: &[i128],
) -> (u64, u64, u64, i64, bool) {
    let (mut count, mut sz, mut fee, mut mod_wide, mut rbf) = (0u64, 0u64, 0u64, 0i128, false);
    for k in positions {
        let n = &nodes[member_idxs[k]];
        count += 1;
        sz = sz.saturating_add(vsize[k]);
        fee = fee.saturating_add(n.fee_sat);
        mod_wide = mod_wide.saturating_add(mod_fee_i128[k]);
        rbf |= n.own_rbf;
    }
    let mod_fee = mod_wide.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
    (count, sz, fee, mod_fee, rbf)
}

fn singleton_verbose_row(n: &VerboseRawNode, bps: u64) -> MempoolVerboseRow {
    let adjusted_weight =
        rbitcoin_mempool::graph::sigops_adjusted_weight(n.weight, n.sigop_cost, bps);
    let vsize = rbitcoin_consensus::policy::vbytes_ceil(adjusted_weight);
    let mod_fee = i128::from(n.fee_sat)
        .saturating_add(i128::from(n.fee_delta))
        .clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
    MempoolVerboseRow {
        txid: n.txid,
        wtxid: n.wtxid,
        fee: n.fee_sat,
        weight: n.weight,
        adjusted_weight,
        fee_delta: n.fee_delta,
        accept_time: n.accept_time,
        accept_height: n.accept_height,
        unbroadcast: n.unbroadcast,
        signals_bip125: n.own_rbf,
        depends: Vec::new(),
        spentby: Vec::new(),
        ancestorcount: 1,
        ancestorsize: vsize,
        ancestorfees: n.fee_sat,
        ancestor_mod_fee: mod_fee,
        descendantcount: 1,
        descendantsize: vsize,
        descendantfees: n.fee_sat,
        descendant_mod_fee: mod_fee,
        chunk_fee: mod_fee,
        chunk_weight: adjusted_weight,
    }
}

fn cluster_verbose_row(n: &VerboseRawNode, s: ClusterNodeStats, bps: u64) -> MempoolVerboseRow {
    let adjusted_weight =
        rbitcoin_mempool::graph::sigops_adjusted_weight(n.weight, n.sigop_cost, bps);
    MempoolVerboseRow {
        txid: n.txid,
        wtxid: n.wtxid,
        fee: n.fee_sat,
        weight: n.weight,
        adjusted_weight,
        fee_delta: n.fee_delta,
        accept_time: n.accept_time,
        accept_height: n.accept_height,
        unbroadcast: n.unbroadcast,
        signals_bip125: s.signals_bip125,
        depends: n.parents.clone(),
        spentby: n.children.clone(),
        ancestorcount: s.ancestorcount,
        ancestorsize: s.ancestorsize,
        ancestorfees: s.ancestorfees,
        ancestor_mod_fee: s.ancestor_mod_fee,
        descendantcount: s.descendantcount,
        descendantsize: s.descendantsize,
        descendantfees: s.descendantfees,
        descendant_mod_fee: s.descendant_mod_fee,
        chunk_fee: s.chunk_fee,
        chunk_weight: s.chunk_weight,
    }
}

/// Cap for Esplora `/mempool/recent` (newest accepts, process-local).
pub const MEMPOOL_RECENT_CAP: usize = 32;

/// Core `estimateSmartFee` treats target 1 as 2 ("not possible to get
/// reasonable estimates for confTarget of 1"). Ours does while flow is not
/// warm (`flow_fullness < 1`): until then the 1-block quote blends in the
/// cold q0.999 history, which a quiet network (signet) keeps far above
/// target 2. Electrum target 0 stays the 1-block horizon. `estimaterawfee`
/// and Esplora keep target 1.
pub fn smart_fee_target(conf_target: u32, flow_fullness: f64) -> u32 {
    if conf_target == 1 && flow_fullness < 1.0 {
        2
    } else {
        conf_target
    }
}

/// Flow fullness `0.0..=1.0` as a decile. `* 10` is the scale; `+` and `/` are not.
#[doc(hidden)]
pub fn fullness_decile(alpha: f64) -> u32 {
    (alpha * 10.0).floor().clamp(0.0, 10.0) as u32
}

/// A preload is done only when the byte budget is still open and the walk
/// reached genesis. Equality with the budget is not exhausted.
#[doc(hidden)]
pub fn fee_history_scan_exhausted(
    txstat_bytes: u64,
    budget: u64,
    oldest_height: Option<u32>,
) -> bool {
    txstat_bytes < budget && oldest_height == Some(0)
}

/// Mempool-full package stamp applies only to a remainder slot that already failed.
#[doc(hidden)]
pub fn package_full_slot(in_rest: bool, slot_err: bool) -> bool {
    in_rest && slot_err
}

/// A refused package admit. `member` is the tx whose own admit failed; a
/// refusal of the package as a whole names none.
#[derive(Debug)]
pub struct PackageReject {
    pub member: Option<Txid>,
    pub error: AcceptError,
}

impl PackageReject {
    fn member(txid: Txid, error: AcceptError) -> Self {
        Self {
            member: Some(txid),
            error,
        }
    }

    fn whole(error: AcceptError) -> Self {
        Self {
            member: None,
            error,
        }
    }
}

/// Core `package_msg` for a failed package evaluation. A package-RBF reason
/// is Core's without the detail after it. TRUC reasons carry detail this
/// layer does not build, so they stay `transaction failed`.
fn package_eval_reason(e: &AcceptError) -> Option<&'static str> {
    match e {
        AcceptError::Policy("missing-ephemeral-spends") => Some("unspent-dust"),
        AcceptError::ClusterTooLarge { .. } => Some("too-large-cluster"),
        AcceptError::PackageRbf(failure) => Some(failure.reason()),
        _ => None,
    }
}

/// Progress lines are at most once per ten seconds, including the instant the
/// window elapses.
#[doc(hidden)]
pub fn fee_progress_due(elapsed: Duration) -> bool {
    elapsed >= Duration::from_secs(10)
}

fn package_hash_wtxids(a: Wtxid, b: Wtxid) -> Wtxid {
    use bitcoin::hashes::{sha256, HashEngine};
    let mut ids = [a, b];
    ids.sort_by_key(|w| w.to_byte_array());
    let mut engine = sha256::Hash::engine();
    for w in ids {
        engine.input(w.as_byte_array());
    }
    Wtxid::from_byte_array(sha256::Hash::from_engine(engine).to_byte_array())
}

/// SHA256 over the pair's sorted wtxids, like Core's `GetPackageHash`. Kept
/// in the recent rejects so a peer pair that failed is not tried again this
/// block.
#[doc(hidden)]
pub fn package_hash(parent: &Transaction, child: &Transaction) -> Wtxid {
    package_hash_wtxids(parent.compute_wtxid(), child.compute_wtxid())
}

/// Result of attempting to admit a 1p1c `(parent, child)` pair.
enum PairOutcome {
    Admitted,
    /// Parent failed scripts or commit; the child was not rejected.
    ParentFailed(AcceptError),
    /// Child failed scripts or commit, or the pair was trimmed out.
    ChildFailed(AcceptError),
}

/// Bounded number of waiting child candidates from the same peer tried per
/// parent receipt when a newer child fails for child-specific reasons.
const MAX_1P1C_CANDIDATES_PER_PARENT: usize = 3;

enum ResentStep {
    Done(AcceptError),
    FallThrough,
    Pair {
        child: Transaction,
        floor_err: AcceptError,
    },
}

enum PairFloorStep {
    Ready { floor: u64 },
    SkipRetryNext { skip_wtxid: Option<Wtxid> },
    StopParentErr,
}

fn is_reconsiderable_fee_error(e: &AcceptError) -> bool {
    matches!(
        e,
        AcceptError::Policy("min relay fee") | AcceptError::Policy("mempool min fee")
    )
}

/// Whether a `PairOutcome::ChildFailed(e)` should cache the failed package
/// and drop the child from the orphanage (skipping transient missing-prevout,
/// concurrent duplicate, durable IO, and mempool-full errors).
fn should_record_failed_child(e: &AcceptError) -> bool {
    !matches!(
        e,
        AcceptError::MissingPrevout(_)
            | AcceptError::Duplicate(_)
            | AcceptError::Durable(_)
            | AcceptError::Policy("mempool full")
    )
}

#[doc(hidden)]
pub fn package_rpc_retry(e: &AcceptError) -> bool {
    // A parent under the dynamic mempool floor, or one that does not pay for
    // its replacement alone, is still package-eligible: Core `AcceptPackage`
    // reconsiders it when the child pays.
    matches!(
        e,
        AcceptError::Orphaned { .. }
            | AcceptError::Policy("min relay fee")
            | AcceptError::Policy("mempool min fee")
            | AcceptError::RbfInsufficient
    )
}

#[doc(hidden)]
pub fn is_hard_recent_reject(e: &AcceptError) -> bool {
    if e.is_witness_stripped() {
        return false;
    }
    !matches!(
        e,
        AcceptError::Duplicate(_)
            | AcceptError::Durable(_)
            | AcceptError::Orphaned { .. }
            | AcceptError::Policy("mempool full")
            | AcceptError::Policy("min relay fee")
            | AcceptError::Policy("mempool min fee")
            | AcceptError::RbfInsufficient
            | AcceptError::RbfInsufficientSibling
            | AcceptError::ClusterTooLarge { .. }
            // Another witness of it is pooled, so the tx is known, not bad.
            // Without a witness the wtxid is the txid, and a child that comes
            // after the pooled one left would be refused for it.
            | AcceptError::Policy("txn-same-nonwitness-data-in-mempool")
    )
}

/// Core `m_lazy_recent_rejects` size: rejects remembered until the next
/// block, oldest dropped first.
pub const RECENT_REJECTS_MAX: usize = 120_000;

/// Recent rejects as keyed 64-bit digests in insert order. A full set drops
/// its oldest entry, so new rejects are always kept (Core's rolling bloom
/// filter). The per-process random key makes a digest collision as hard to
/// aim as a bloom false positive.
#[doc(hidden)]
pub struct RecentRejects {
    key: std::collections::hash_map::RandomState,
    set: HashSet<u64>,
    order: std::collections::VecDeque<u64>,
}

impl Default for RecentRejects {
    fn default() -> Self {
        Self {
            key: std::collections::hash_map::RandomState::new(),
            set: HashSet::new(),
            order: std::collections::VecDeque::new(),
        }
    }
}

impl RecentRejects {
    fn digest(&self, wtxid: &Wtxid) -> u64 {
        use std::hash::BuildHasher;
        self.key.hash_one(wtxid.to_byte_array())
    }

    pub fn insert(&mut self, wtxid: &Wtxid) {
        let d = self.digest(wtxid);
        if !self.set.insert(d) {
            return;
        }
        self.order.push_back(d);
        if self.order.len() > RECENT_REJECTS_MAX {
            if let Some(old) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
    }

    pub fn contains(&self, wtxid: &Wtxid) -> bool {
        self.set.contains(&self.digest(wtxid))
    }

    pub fn clear(&mut self) {
        self.set.clear();
        self.order.clear();
    }
}

/// API admits and tests at once: half the script workers, at least one.
#[doc(hidden)]
pub fn api_script_lane_permits() -> usize {
    (rbitcoin_consensus::script_pool::script_workers() / 2).max(1)
}

/// One recently accepted mempool tx (for explorer "recent" strips).
#[derive(Clone, Debug)]
pub struct RecentAccept {
    pub txid: Txid,
    pub fee_sat: u64,
    /// Raw BIP141 weight (not sigop-adjusted).
    pub weight: u64,
    /// Sum of output values (sats).
    pub value_sat: u64,
}

/// Who handed a tx to [`MempoolHub::accept_tx_from_async`].
///
/// A `Local` admit is marked local origin under the write lock that commits
/// it, so with isolated broadcast on no session can see the tx live, in the
/// relay maps, or on the announce channel before
/// [`MempoolHub::skip_standing_inv`] is true. A package
/// ([`MempoolHub::accept_package_async`], `submitpackage`) is always `Local`: there
/// is no P2P package command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxOrigin {
    /// RPC, Esplora, BlindBit, or Electrum submit on this node.
    Local,
    /// Relayed, or re-entered from the orphanage. `Some` is the peer session
    /// that sent it (orphan announcer, trusted-peer waive).
    Relay(Option<u64>),
}

/// What a broadcast from this node's own client did. A txid already pooled
/// counts as success, as Core `BroadcastTransaction` does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalBroadcast {
    /// Admitted now.
    Admitted,
    /// These bytes were already pooled.
    InPool,
    /// The txid was already pooled under another witness, which stays.
    OtherWitnessInPool,
}

impl LocalBroadcast {
    /// Read a [`TxOrigin::Local`] admit: a txid already pooled is success.
    fn of(accepted: Result<AcceptResult, AcceptError>) -> Result<Self, AcceptError> {
        match accepted {
            Ok(_) => Ok(Self::Admitted),
            Err(AcceptError::Duplicate(_)) => Ok(Self::InPool),
            Err(AcceptError::Policy("txn-same-nonwitness-data-in-mempool")) => {
                Ok(Self::OtherWitnessInPool)
            }
            Err(e) => Err(e),
        }
    }
}

impl TxOrigin {
    fn peer(self) -> Option<u64> {
        match self {
            TxOrigin::Local => None,
            TxOrigin::Relay(from) => from,
        }
    }
}

fn unix_now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Whether committing a transaction records it in the unbroadcast set under
/// the commit write lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmitUnbroadcast {
    Skip,
    Record,
}

/// Tracks in-memory mutations to `Unbroadcast::live` made while holding a pool
/// lock so callers persist once after releasing the lock.
#[doc(hidden)]
#[derive(Default, Clone, Copy)]
pub struct UnbroadcastDirty {
    pub added: bool,
    pub dropped: bool,
}

impl UnbroadcastDirty {
    #[doc(hidden)]
    pub fn persist_in(self, hub: &MempoolHub) {
        if self.dropped {
            hub.persist_unbroadcast_drop();
        } else if self.added {
            hub.persist_unbroadcast();
        }
    }
}

/// Broadcast unit for mempool accepts (P2P inv, Electrum status, Esplora WS),
/// and for expired or peer-dropped txs, whose scripthashes are all in
/// `removed_scripthashes`.
///
/// `replaced` lists conflict txids removed by full-RBF/RBFR when admitting `txid`
/// (empty when there was no replacement). `removed_scripthashes` are the output
/// and spent-input scripthashes of those bodies, and of the ones the size limit
/// evicted for it: a wallet's coin can be free again.
/// Subscribers that only care about new inventory can ignore both.
#[derive(Clone, Debug)]
pub struct MempoolAnnounce {
    pub txid: Txid,
    pub replaced: Vec<Txid>,
    pub removed_scripthashes: Vec<[u8; 32]>,
    /// Output + spent-input scripthashes of the **new** body (Electrum notify filter).
    pub scripthashes: Vec<[u8; 32]>,
    /// Outpoints whose status this accept or removal may have changed: the
    /// inputs and outputs of the new body and of every replaced or removed
    /// body, sorted and deduplicated.
    /// Shared, so each receiver's clone does not copy the list.
    pub outpoints: Arc<[OutPoint]>,
}

/// The inputs and outputs of `txs`, sorted and deduplicated.
fn touched_outpoints<'a>(txs: impl Iterator<Item = &'a Transaction>) -> Arc<[OutPoint]> {
    let mut outpoints: Vec<OutPoint> = txs
        .flat_map(|t| {
            let txid = t.compute_txid();
            let created = (0..t.output.len() as u32).map(move |vout| OutPoint { txid, vout });
            t.input.iter().map(|i| i.previous_output).chain(created)
        })
        .collect();
    outpoints.sort_unstable();
    outpoints.dedup();
    outpoints.into()
}

/// Reverse index: scripthash → live mempool txids (Electrum status / listunspent).
#[doc(hidden)]
pub struct MempoolShIndex {
    pub by_sh: HashMap<[u8; 32], HashSet<Txid>>,
    pub by_tx: HashMap<Txid, Vec<[u8; 32]>>,
}

impl MempoolShIndex {
    #[doc(hidden)]
    pub fn new() -> Self {
        Self {
            by_sh: HashMap::new(),
            by_tx: HashMap::new(),
        }
    }

    #[doc(hidden)]
    pub fn insert(&mut self, txid: Txid, shs: Vec<[u8; 32]>) {
        self.remove(&txid);
        for sh in &shs {
            self.by_sh.entry(*sh).or_default().insert(txid);
        }
        self.by_tx.insert(txid, shs);
    }

    #[doc(hidden)]
    pub fn remove(&mut self, txid: &Txid) -> Vec<[u8; 32]> {
        let shs = self.by_tx.remove(txid).unwrap_or_default();
        for sh in &shs {
            if let Some(set) = self.by_sh.get_mut(sh) {
                set.remove(txid);
                if set.is_empty() {
                    self.by_sh.remove(sh);
                }
            }
        }
        shs
    }

    #[doc(hidden)]
    pub fn txs_for(&self, sh: &[u8; 32]) -> impl Iterator<Item = Txid> + '_ {
        self.by_sh.get(sh).into_iter().flatten().copied()
    }
}

/// Sample-and-reset window of tip-follow mempool/relay meters (`DEBUG tip: perf`).
#[derive(Clone, Copy, Debug, Default)]
pub struct MempoolPerfSample {
    pub accepts: u64,
    pub rejects: u64,
    /// Sum of accept_tx wall times (µs) this window.
    pub accept_us: u64,
    /// Max single accept_tx wall (µs).
    pub accept_max_us: u64,
    /// Sum of exclusive mempool-lock hold times (µs) this window.
    pub accept_lock_us: u64,
    /// Sum of prevout/UTXO resolve times (µs) this window.
    pub accept_utxo_us: u64,
    /// Sum of consensus script verify times (µs) this window.
    pub accept_script_us: u64,
    /// Sum of durable append/persist times (µs) this window.
    pub accept_durable_us: u64,
    /// Tx inventory items seen that we did not already have.
    pub inv_tx: u64,
    /// Tx getdata items we issued.
    pub getdata_tx: u64,
    /// Mempool accept announces published.
    pub announce: u64,
    /// Confirmed-chain prevouts resolved by Electrum unconfirmed-balance.
    /// Unused scripthash (sh_index miss) must stay 0.
    pub delta_prevouts: u64,
    /// Calls to [`MempoolHub::list_live`] (clones every live body).
    pub list_live: u64,
    /// Calls to [`MempoolHub::list_live_meta`] (full live-set scan).
    pub list_live_meta: u64,
    /// Calls to [`MempoolHub::list_live_wtxids`].
    pub list_live_wtxids: u64,
    /// `expire_stale` walks of live accept times.
    pub expire_full_scans: u64,
    /// Tip MTP computed for accept ctx (cache miss).
    pub tip_mtp: u64,
    /// `QueryUtxoProvider::get_coin` calls on the hub provider.
    pub get_coin: u64,
    /// Create-block MTP from `get_coin` (BIP68 time-lock spends only).
    pub get_coin_create_mtp: u64,
}

/// How long a pool loaded from disk holds `/readyz` while it waits for its
/// first check against the followed peer (`--peer-mempool-sync`), counted
/// from the first time readiness asks. A peer that never completes the check
/// does not keep the node unready.
pub const PEER_CHECK_MAX_SECS: u64 = 15 * 60;

/// Core default `-mempoolexpiry` (336 hours) in seconds.
#[doc(hidden)]
pub const DEFAULT_MEMPOOL_EXPIRY_SECS: u64 = 336 * 3600;
/// Core `NONPREF_PEER_TX_DELAY` (inbound / non-preferred).
pub const NONPREF_PEER_TX_DELAY_SECS: u64 = 2;
/// Core `TXID_RELAY_DELAY` (parent GETDATA is by txid, not wtxid).
pub const TXID_RELAY_DELAY_SECS: u64 = 2;
/// Core `OVERLOADED_PEER_TX_DELAY`.
pub const OVERLOADED_PEER_TX_DELAY_SECS: u64 = 2;
/// Core `GETDATA_TX_INTERVAL` (in-flight parent request expiry).
pub const GETDATA_TX_INTERVAL_SECS: u64 = 60;
/// Core `MAX_PEER_TX_REQUEST_IN_FLIGHT`. A peer with this many requests
/// outstanding and no relay permission is overloaded.
#[doc(hidden)]
pub const MAX_PEER_TX_REQUEST_IN_FLIGHT: usize = 100;
/// Most parent GETDATA items one flush issues to a peer.
#[doc(hidden)]
pub const MAX_PARENTS_PER_PARK: usize = 100;
/// Most released INV rows one session tick reads. A long log resumes from
/// the session's cursor on the next tick.
pub const RELEASED_INV_SCAN_MAX: usize = 1024;
/// Most dead backlog or released-log rows one `drain_inv_backlog` call drops
/// per direction.
#[doc(hidden)]
pub const INV_DEAD_CLEANUP_MAX: usize = 2_048;
/// Hard bound on one direction's released log. A live tx at the front would
/// otherwise keep every later dead row until it leaves the pool.
pub const RELEASED_INV_LOG_CAP: usize = 100_000;

/// INV AlreadyHave for recently confirmed txid/wtxid (Core rolling bloom is ~100k).
#[doc(hidden)]
pub const RECENT_CONFIRMED_CAP: usize = 65_536;

#[doc(hidden)]
pub struct RecentConfirmed {
    pub order: VecDeque<(Txid, Wtxid)>,
    pub txids: HashSet<Txid>,
    pub wtxids: HashSet<Wtxid>,
}

impl RecentConfirmed {
    #[doc(hidden)]
    pub fn new() -> Self {
        Self {
            order: VecDeque::new(),
            txids: HashSet::new(),
            wtxids: HashSet::new(),
        }
    }

    #[doc(hidden)]
    pub fn note_block(&mut self, txs: &[Transaction]) {
        self.note_block_capped(txs, RECENT_CONFIRMED_CAP);
    }

    #[doc(hidden)]
    pub fn note_block_capped(&mut self, txs: &[Transaction], cap: usize) {
        for tx in txs {
            let txid = tx.compute_txid();
            let wtxid = tx.compute_wtxid();
            if !self.txids.insert(txid) {
                continue;
            }
            self.wtxids.insert(wtxid);
            self.order.push_back((txid, wtxid));
            if self.order.len() > cap {
                if let Some((old_t, old_w)) = self.order.pop_front() {
                    self.txids.remove(&old_t);
                    self.wtxids.remove(&old_w);
                }
            }
        }
    }

    #[doc(hidden)]
    pub fn contains_txid(&self, txid: &Txid) -> bool {
        self.txids.contains(txid)
    }

    #[doc(hidden)]
    pub fn contains_wtxid(&self, wtxid: &Wtxid) -> bool {
        self.wtxids.contains(wtxid)
    }

    #[doc(hidden)]
    pub fn clear(&mut self) {
        self.order.clear();
        self.txids.clear();
        self.wtxids.clear();
    }
}

/// Core `ImportMempoolOptions` (`importmempool` options).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoreDatImport {
    /// Stamp every entry with the current time instead of the file's.
    pub use_current_time: bool,
    /// Add the file's fee deltas to `prioritisetransaction`.
    pub apply_fee_delta_priority: bool,
    /// Mark the file's unbroadcast txids that are now in the pool.
    pub apply_unbroadcast_set: bool,
}

/// Counts for Core's `importmempool` log line.
#[derive(Debug, Default)]
struct CoreDatImported {
    succeeded: u64,
    failed: u64,
    expired: u64,
    already_there: u64,
    unbroadcast: u64,
}

#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct AdmitSpec {
    pub report_orphans: bool,
    pub fee_delta: rbitcoin_mempool::IncomingDelta,
    pub time_prepare_lock: bool,
    pub min_relay: Option<u64>,
    /// This tx came from the current trusted session.
    pub waive: bool,
    /// See [`rbitcoin_mempool::SiblingEviction`].
    pub sibling_eviction: rbitcoin_mempool::SiblingEviction,
    pub replacement: rbitcoin_mempool::Replacement,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AcceptPath {
    /// Relay or a local submit: trims, parks relayed orphans, records
    /// failures, and may evict a TRUC sibling.
    Relay,
    /// In-place orphan promotion: same as [`Self::Relay`], except a still-missing
    /// orphan is returned to the promotion loop to settle in place rather than
    /// re-parked.
    Promote,
}

/// The promotion claims of one batch of orphans. Dropped with claims left, as
/// when an orphan's admit panics, it removes those orphans: a claimed orphan
/// is skipped by every later promotion and pair, so it would stay parked.
/// A peer can send them again.
struct ClaimGuard {
    hub: Arc<MempoolHub>,
    open: Vec<(Wtxid, u64)>,
}

/// Orphans claimed for promotion, with the guard that ends their claims.
struct ClaimedOrphans {
    kids: Vec<OrphanSnapshot>,
    claims: ClaimGuard,
}

impl ClaimedOrphans {
    fn partition_for_peer(self, peer: u64, limit: usize) -> (Self, Self) {
        let ClaimedOrphans { kids, mut claims } = self;
        let hub = Arc::clone(&claims.hub);
        let open = std::mem::take(&mut claims.open);
        debug_assert_eq!(kids.len(), open.len());
        let mut own_kids = Vec::new();
        let mut own_open = Vec::new();
        let mut rest_kids = Vec::new();
        let mut rest_open = Vec::new();
        let peer_trusted = hub.tx_from_trusted(Some(peer));
        for (kid, claim) in kids.into_iter().zip(open) {
            // Defer to `Shared` when another announcer is trusted: running an
            // untrusted inline pass would turn a waivable fault into a final reject.
            let defer_to_trusted =
                !peer_trusted && kid.announcers.iter().any(|&a| hub.tx_from_trusted(Some(a)));
            if !defer_to_trusted && kid.announcers.contains(&peer) && own_kids.len() < limit {
                own_kids.push(kid);
                own_open.push(claim);
            } else {
                rest_kids.push(kid);
                rest_open.push(claim);
            }
        }
        (
            Self {
                kids: own_kids,
                claims: ClaimGuard {
                    hub: Arc::clone(&hub),
                    open: own_open,
                },
            },
            Self {
                kids: rest_kids,
                claims: ClaimGuard {
                    hub,
                    open: rest_open,
                },
            },
        )
    }
}

impl ClaimGuard {
    fn new(hub: &Arc<MempoolHub>, kids: &[OrphanSnapshot]) -> Self {
        Self {
            hub: Arc::clone(hub),
            open: kids
                .iter()
                .map(|k| (k.tx.compute_wtxid(), k.claim))
                .collect(),
        }
    }

    fn settled(&mut self, wtxid: &Wtxid) {
        self.open.retain(|(w, _)| w != wtxid);
    }

    fn move_to(&mut self, target: &mut ClaimGuard, wtxid: &Wtxid) {
        if let Some(pos) = self.open.iter().position(|(w, _)| w == wtxid) {
            target.open.push(self.open.swap_remove(pos));
        }
    }
}

impl Drop for ClaimGuard {
    fn drop(&mut self) {
        if self.open.is_empty() {
            return;
        }
        let hub = Arc::clone(&self.hub);
        let open = std::mem::take(&mut self.open);
        // A drop can run on a Tokio worker, which may not take the write lock.
        crate::reactor::queue_off_pool(move || {
            let mut g = hub.lock_write();
            for (wtxid, claim) in open {
                let _ = g.finish_promote_orphan(
                    &wtxid,
                    claim,
                    rbitcoin_mempool::PromoteOutcome::Rejected,
                );
            }
        });
    }
}

fn promote_outcome_of(
    result: &Result<AcceptResult, AcceptError>,
) -> rbitcoin_mempool::PromoteOutcome {
    match result {
        Ok(_) => rbitcoin_mempool::PromoteOutcome::Admitted,
        Err(AcceptError::Orphaned { missing, .. }) => {
            rbitcoin_mempool::PromoteOutcome::StillMissing(missing.clone())
        }
        Err(_) => rbitcoin_mempool::PromoteOutcome::Rejected,
    }
}

/// Trim policy for one commit call.
#[derive(Clone, Copy)]
pub enum CommitTrim {
    Immediate,
    Defer { accept_secs: u64 },
}

/// [`MempoolHub::test_accept_async`] knobs. A dry run parks nothing, so a missing
/// parent is `missing-inputs` even for a tx already parked. A package member
/// allows no replacement (Core `m_allow_replacement`).
fn test_accept_spec(package: bool) -> AdmitSpec {
    AdmitSpec {
        report_orphans: false,
        fee_delta: rbitcoin_mempool::IncomingDelta::FromSnapshot,
        time_prepare_lock: false,
        min_relay: None,
        waive: false,
        sibling_eviction: if package {
            rbitcoin_mempool::SiblingEviction::Off
        } else {
            rbitcoin_mempool::SiblingEviction::On
        },
        replacement: if package {
            rbitcoin_mempool::Replacement::Refused
        } else {
            rbitcoin_mempool::Replacement::Priced
        },
    }
}

/// Local-origin txids. With isolated broadcast on, each is queued once for
/// the one-shot loop, in submit order. An entry leaves with its tx
/// ([`MempoolHub::unindex_txid`]), so the queue never outgrows the set and
/// never hands out a tx that left the mempool.
#[derive(Default)]
struct LocalOrigin {
    txs: HashMap<Txid, IsolatedTurn>,
    next: u64,
}

#[derive(Clone, Copy)]
enum IsolatedTurn {
    /// Marked under the admit write lock or reloaded at open, not yet handed
    /// to the loop, or isolated broadcast was off when its submit finished.
    Held,
    /// Waiting for the isolated loop. The number is submit order.
    Waiting {
        order: u64,
        sends: u32,
    },
    /// The loop has it. `turn` is the order it waited under, so no two turns
    /// of a txid share one.
    Taken {
        turn: u64,
        returned: bool,
        sends: u32,
    },
    Sent {
        due: u64,
        sends: u32,
    },
    /// Echo arrived or sends finished; row stays until relay age is restamped.
    Ending,
}

impl LocalOrigin {
    /// A committed local tx. A row left by an earlier admit of the txid
    /// starts over, so its turn does not go on for this one.
    fn mark(&mut self, txid: Txid) {
        self.txs.insert(txid, IsolatedTurn::Held);
    }

    fn forget(&mut self, txid: &Txid) {
        self.txs.remove(txid);
    }

    /// Queue a held txid for the loop. False when it is not held: never
    /// marked, gone with its tx, or already queued once.
    fn queue(&mut self, txid: &Txid) -> bool {
        let Some(turn) = self.txs.get_mut(txid) else {
            return false;
        };
        if !matches!(turn, IsolatedTurn::Held) {
            return false;
        }
        self.next += 1;
        *turn = IsolatedTurn::Waiting {
            order: self.next,
            sends: 0,
        };
        true
    }

    /// The oldest waiting txid, now taken, and how many still wait.
    fn take(&mut self) -> Option<(Txid, usize)> {
        let waiting: Vec<(u64, Txid, u32)> = self
            .txs
            .iter()
            .filter_map(|(txid, turn)| {
                let IsolatedTurn::Waiting { order, sends } = *turn else {
                    return None;
                };
                Some((order, *txid, sends))
            })
            .collect();
        let (turn, txid, sends) = waiting.iter().copied().min_by_key(|(order, _, _)| *order)?;
        self.txs.insert(
            txid,
            IsolatedTurn::Taken {
                turn,
                returned: false,
                sends,
            },
        );
        Some((txid, waiting.len() - 1))
    }
}

pub const ISOLATED_SEND_CAP: u32 = 1_000;

#[doc(hidden)]
pub enum IsolatedTake {
    Send(Transaction),
    Gone,
    InBlock,
}

fn isolated_resend_delay_secs() -> u64 {
    120 + crate::peer::rand_nonce() % 61
}

/// Relay bookkeeping for each live tx in [`MempoolHub`]. Every insert,
/// remove and restamp changes these maps together, so one mutex guards them
/// all.
#[derive(Default)]
pub struct RelayIndex {
    /// Reverse of `relay_seq` / `accept_at` so `unindex_txid` can drop them
    /// after the graph entry is already gone.
    pub wtxid_by_txid: HashMap<Txid, Wtxid>,
    /// Core mempool entry_sequence. Regular accept starts at 1; reorg is 0.
    pub relay_seq: HashMap<Wtxid, u64>,
    /// Mock/wall seconds when each live wtxid was accepted.
    pub accept_at: HashMap<Wtxid, u64>,
    /// Accept generation for `p2p_tx_privacy` (skip pre-handshake txs).
    pub accept_gen: HashMap<Wtxid, u64>,
    /// Accept-time order for expiry: `(accept_at, wtxid) → txid`, one row per
    /// live tx. Extra RAM beside `accept_at` (key + txid, plus tree nodes;
    /// about 8 MiB at 100k txs) so a 256-entry scan reads the oldest accepts
    /// and does not walk `wtxid_by_txid`.
    pub expiry_order: BTreeMap<(u64, Wtxid), Txid>,
}

/// Result of rechecking one live entry.
enum RecheckOutcome {
    Checked {
        sigop_changed: bool,
    },
    Dropped(Vec<Txid>),
    /// A lookup was missing or failed a store read. Leave the row unchecked
    /// for a later pass instead of dropping a possibly valid transaction.
    Deferred,
    Gone,
}

/// One recheck input's prevout is either an in-mempool parent's output or a
/// chain lookup.
enum RecheckSource {
    Mempool(TxOut),
    Chain(OutPoint),
}

enum RecheckSourceError {
    Gone,
    /// A store read failed or raced the tip. The row waits for a later pass.
    Unread,
    Bad(&'static str),
}

struct RecheckedPrevouts {
    prevouts: Vec<TxOut>,
    chain_coins: Vec<Option<Coin>>,
    tip: ChainTipCtx,
}

fn recheck_entry_matches(g: &ActiveMempool, txid: &Txid, wtxid: &Wtxid) -> bool {
    g.graph
        .get(txid)
        .is_some_and(|e| e.wtxid == *wtxid && !g.trust_kept.contains(txid))
}

fn recheck_chain_prevout(
    utxo: &QueryUtxoProvider<'_>,
    op: &OutPoint,
) -> Result<Coin, RecheckSourceError> {
    match utxo.try_chain_prevout(op) {
        Ok(ChainPrevout::Unspent(coin)) => Ok(coin),
        Ok(ChainPrevout::KnownUnavailable) => {
            Err(RecheckSourceError::Bad("spent or unavailable prevout"))
        }
        Ok(ChainPrevout::Unknown) | Err(()) => Err(RecheckSourceError::Unread),
    }
}

fn recheck_parent_output(g: &ActiveMempool, creator: &Txid, vout: u32) -> Option<TxOut> {
    g.bodies
        .get(creator)
        .and_then(|parent| parent.output.get(vout as usize))
        .cloned()
}

fn recheck_tx_rules(
    tx: &Transaction,
    prevouts: &[TxOut],
    chain_coins: &[Option<Coin>],
    tip: ChainTipCtx,
    rules: TxRules,
    reserved_sigops: u64,
) -> Result<u64, String> {
    recheck_tx_shape_and_value(tx, prevouts)?;
    if rules.bip54 {
        recheck_bip54(tx, prevouts)?;
    }
    let cost = rbitcoin_mempool::accept::block_fit_sigop_cost(tx, prevouts, reserved_sigops)
        .map_err(|e| e.to_string())?;
    rbitcoin_mempool::check_mempool_structural(tx, chain_coins, tip).map_err(|e| e.to_string())?;
    Ok(cost)
}

fn recheck_tx_shape_and_value(tx: &Transaction, prevouts: &[TxOut]) -> Result<(), String> {
    rbitcoin_mempool::check_transaction(tx, false).map_err(|e| e.to_string())?;
    if tx.weight().to_wu() > rbitcoin_consensus::block::MAX_BLOCK_WEIGHT {
        return Err("tx weight over block limit".into());
    }
    let input_value = prevouts
        .iter()
        .fold(0u64, |sum, o| sum.saturating_add(o.value.to_sat()));
    if rbitcoin_mempool::accept::checked_fee_sat(tx, input_value).is_err() {
        return Err("outputs exceed inputs".into());
    }
    Ok(())
}

fn recheck_bip54(tx: &Transaction, prevouts: &[TxOut]) -> Result<(), String> {
    if rbitcoin_consensus::block::reject_bip54_tx_size(tx.base_size()).is_err() {
        return Err("BIP54 tx size".into());
    }
    let spks: Vec<&[u8]> = prevouts
        .iter()
        .map(|o| o.script_pubkey.as_bytes())
        .collect();
    if rbitcoin_consensus::block::reject_bip54_sigops(tx, &spks).is_err() {
        return Err("BIP54 sigops".into());
    }
    Ok(())
}

/// The live fields the INV filter needs, read under one mempool read guard.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct RelayInvView {
    pub wtxid: Wtxid,
    pub fee_sat: u64,
    pub weight: u64,
}

/// Accept wall and per-stage time (µs) since the last perf sample. One lock
/// per accept, and the sampler takes every field in one consistent read.
#[derive(Debug, Default, Clone, Copy)]
pub struct AcceptMeter {
    pub wall_us: u64,
    pub max_us: u64,
    pub lock_us: u64,
    pub utxo_us: u64,
    pub script_us: u64,
    pub durable_us: u64,
}

/// Local txs no peer has fetched yet. Updated in memory under `inner` locks;
/// disk writes run through `unbroadcast_file` after releasing `inner`.
#[derive(Debug, Default)]
pub struct Unbroadcast {
    /// Locally submitted txids not yet requested by a peer
    /// (`getmempoolinfo.unbroadcastcount`). Persisted to the sidecar file.
    pub live: HashSet<Txid>,
}

/// Shared mempool + relay gate used by peer sessions and tip confirm.
pub struct MempoolHub {
    pub inner: OrderedRwLock<ActiveMempool>,
    pub query: Arc<Query>,
    /// When false, peers' tx inv/tx are ignored (IBD / catch-up).
    pub relay_enabled: AtomicBool,
    /// Serializes startup rechecks and waits for any in-flight background
    /// sweep. Never held across a graph lock.
    recheck_lock: Mutex<()>,
    /// A background recheck task is scheduled or running.
    recheck_scheduled: AtomicBool,
    /// Set once the pool has been purged and later blocks strip it. Stays set
    /// when peer relay is paused. `-blocksonly` never sets it.
    pool_maintained: AtomicBool,
    /// Set when relay flips off to on. The node supervisor spawns fee-history
    /// backfill and clears it. That waits for peer relay, not pool maintenance.
    fee_backfill_due: AtomicBool,
    /// Session id of the current trusted peer. [`u64::MAX`] means none.
    pub trusted_session: AtomicU64,
    /// Broadcast accepts so sessions can inv (origin exclusion is per-session).
    pub announce: broadcast::Sender<MempoolAnnounce>,
    /// `setmocktime` jump: sessions INV live mempool txs (Core scheduler).
    pub inv_flush: broadcast::Sender<()>,
    /// Newest-last ring of successful accepts (Esplora `/mempool/recent`).
    pub recent: Mutex<std::collections::VecDeque<RecentAccept>>,
    /// Recently confirmed txid/wtxid for INV AlreadyHave.
    pub recent_confirmed: Mutex<RecentConfirmed>,
    /// Test hook. Runs once right after a store read in [`Self::try_contains`]
    /// ([`Self::set_after_tip_txid_read`]). Production leaves it empty.
    #[cfg(debug_assertions)]
    after_tip_txid_read: Mutex<Option<crate::chain::TestHook>>,
    /// Test hook. Runs once after copying raw verbose mempool rows and before
    /// computing cluster stats ([`Self::set_after_verbose_copy`]).
    #[cfg(debug_assertions)]
    after_verbose_copy: Mutex<Option<crate::chain::TestHook>>,
    /// Test hook. Runs once after a `mempool` reply has collected its rows,
    /// between the two reads of [`Self::serves_unannounced`], or before the
    /// startup recheck reads an entry's inputs.
    #[cfg(debug_assertions)]
    between_relay_reads: Mutex<Option<crate::chain::TestHook>>,
    /// Test hook. Runs once on the thread that verifies the scripts of the
    /// txid it names, right before that check ([`Self::set_before_scripts`]).
    /// Production leaves it empty.
    #[cfg(debug_assertions)]
    before_scripts: Mutex<Option<(Txid, crate::chain::TestHook)>>,
    /// Core `m_lazy_recent_rejects` (wtxid). Forcerelay second-send skips ATMP.
    pub recent_rejects: Mutex<RecentRejects>,
    /// Core `m_lazy_recent_rejects_reconsiderable`: fee rejects and failed
    /// 1p1c pairs (wtxid / package hash). Suppresses peer `inv` re-downloads
    /// while still allowing orphan parent `getdata` and 1p1c reconsideration.
    pub recent_rejects_reconsiderable: Mutex<RecentRejects>,
    /// Lane for this node's own API clients' admits and tests (Esplora,
    /// Electrum, BlindBit, RPC): half the script workers, at least one, so
    /// their script work cannot fill the pool block validation shares.
    api_script_lane: Arc<tokio::sync::Semaphore>,
    /// One orphan's admit under `OrphanTurn::Shared`. Fair, so the trees of
    /// several parents alternate. A test holds it to keep that pass out.
    #[doc(hidden)]
    pub orphan_turn: tokio::sync::Mutex<()>,
    /// Own feerates (sat/kvB) of the 64 newest confirmed entries, for the N=1 floor.
    pub confirm_feerate_memory: Mutex<std::collections::VecDeque<u64>>,
    /// Per-block vsize-weighted p10 hurdle, bounded by txstat body bytes.
    pub block_p10_history: Mutex<FeeHistory>,
    /// Open once a preload wrote a snapshot. Lock order: this, then history.
    pub fee_journal: Mutex<Option<FeeJournal>>,
    /// Last logged `(flow fullness decile << 16) | ready targets`.
    pub fee_readiness: AtomicU32,
    /// Process-local admit/confirm/evict EMA for flow-aware fee estimates.
    pub fee_flow: Mutex<FeeFlowMeter>,
    /// Published fee table for Electrum/Esplora (refreshed dirty ∥ max-age, singleflight).
    pub fee_snapshot: ArcSwap<FeeSnapshot>,
    pub fee_dirty: AtomicBool,
    pub fee_refreshing: AtomicBool,
    /// Published live mempool txs for Esplora `/internal/mempool/*`.
    pub tx_snapshot: ArcSwap<MempoolTxSnapshot>,
    pub tx_snap_dirty: AtomicBool,
    pub tx_snap_refreshing: AtomicBool,
    pub meter_accepts: PerfCounter,
    pub meter_rejects: PerfCounter,
    pub meter_accept: Mutex<AcceptMeter>,
    pub meter_inv_tx: AtomicU64,
    pub meter_getdata_tx: AtomicU64,
    pub meter_announce: AtomicU64,
    /// Chain prevouts resolved by `scripthash_unconfirmed_delta`.
    pub meter_delta_prevouts: AtomicU64,
    /// Full live-set clones ([`Self::list_live`]).
    pub meter_list_live: AtomicU64,
    /// Full live-set meta scans ([`Self::list_live_meta`]).
    pub meter_list_live_meta: AtomicU64,
    /// Cluster linearizations performed by [`Self::verbose_mempool_snapshot`] /
    /// [`Self::verbose_relatives_snapshot`]. Debug builds only.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub verbose_cluster_linearizations: AtomicU64,
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub meter_live_txids_collect: AtomicU64,
    /// Rewrites of the unbroadcast file for txs that left the pool.
    #[cfg(debug_assertions)]
    pub meter_unbroadcast_drops: AtomicU64,
    pub meter_list_live_wtxids: AtomicU64,
    pub meter_expire_full_scans: AtomicU64,
    pub meter_tip_mtp: AtomicU64,
    pub meter_get_coin: AtomicU64,
    pub meter_get_coin_create_mtp: AtomicU64,
    /// Live mempool txs by Electrum scripthash (updated on accept/remove).
    pub sh_index: Mutex<MempoolShIndex>,
    /// `{datadir}/mempool` — sidecar `unbroadcast` lives here.
    pub dir: PathBuf,
    /// Local txs not yet requested by a peer. Taken under the pool lock, so
    /// never held across the file write.
    pub unbroadcast: Mutex<Unbroadcast>,
    /// The pool loaded txs from disk and no check against the followed peer
    /// has finished since (`--peer-mempool-sync`).
    peer_check_pending: AtomicBool,
    /// What the followed Core node reported (`--core-zmq-sequence`).
    #[doc(hidden)]
    pub core_reports: crate::mempool_sync::CoreReports,
    /// Start of [`Self::steady_now_secs`]: an instant and its node second.
    steady_start: (Instant, u64),
    /// When readiness first asked for a pending check.
    peer_check_since: OnceLock<Instant>,
    /// Serializes the writes of the `unbroadcast` file.
    unbroadcast_file: Mutex<()>,
    /// Core `ReattemptInitialBroadcast`: node second of the next pass. `0`
    /// schedules the first one.
    unbroadcast_reattempt_at: AtomicU64,
    local_origin: Mutex<LocalOrigin>,
    /// What [`PRIVATE_BROADCAST_FILE`] holds. Taken before `local_origin`.
    private_saved: Mutex<HashSet<Txid>>,
    pub isolated_broadcast: AtomicBool,
    /// Wakes the isolated loop when a local tx is queued for it.
    isolated_wake: tokio::sync::Notify,
    /// One isolated-broadcast lap: skipped an unknown tx, blocked on a write,
    /// or found no dial targets. The wait; the send or the skip is the assert.
    #[cfg(debug_assertions)]
    isolated_skipped_unknown: AtomicU64,
    #[cfg(debug_assertions)]
    isolated_lagged: AtomicU64,
    #[cfg(debug_assertions)]
    isolated_no_targets: AtomicU64,
    isolated_lap: tokio::sync::Notify,
    /// Wtxids re-admitted from a disconnected block. Core serves these
    /// even if this peer has not been INV'd yet (`mempool_reorg`).
    pub reorg_servable: Mutex<HashSet<Wtxid>>,
    /// Per-tx relay bookkeeping. One lock: insert, remove and restamp
    /// change every map together. Leaf lock, taken under `inner`.
    pub relay_index: Mutex<RelayIndex>,
    pub next_relay_seq: AtomicU64,
    /// `prioritisetransaction` fee deltas (sat), keyed by txid even if not live.
    /// Copy-on-write so an admission snapshot is an `Arc` clone, not a map copy.
    pub fee_deltas: Mutex<Arc<HashMap<Txid, i64>>>,
    /// Held over a write of [`FEE_DELTAS_FILE`], so the last one has the
    /// newest map. Taken before `fee_deltas`.
    fee_deltas_file: Mutex<()>,
    /// Monotonic template generation (admit / remove / prioritise). GBT longpoll.
    template_updates: AtomicU64,
    /// Same generation as [`Self::template_updates`]. Long-poll subscribes.
    template_watch: tokio::sync::watch::Sender<u64>,
    /// Tip whose mempool strip has finished. Block templates build on this.
    /// The query tip is visible earlier, before `remove_for_block_spent`.
    template_prev: OrderedMutex<Option<[u8; 32]>>,
    /// Wakes templates waiting for `template_prev` to become readable.
    template_prev_changed: Notify,
    /// Orphans claimed during a template hold, grouped by confirmed parent;
    /// the outer hold drops and then promotes them once it no longer owns
    /// `template_prev`.
    deferred_admits: Mutex<DeferredAdmits>,
    /// Readers waiting in [`Self::template_prev`] or its async sampler. The
    /// uncontended path does not touch it.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    template_prev_waiters: AtomicUsize,
    /// Hash the active [`TemplateHold`] will publish on drop. Nested holds
    /// write this; only the outer hold sends it.
    template_commit: Mutex<Option<[u8; 32]>>,
    /// Odd while a [`TemplateHold`] is out: templates must not read the tip
    /// before its pool strip is recorded.
    template_mark: AtomicU64,
    /// Debug builds: [`Self::connect_hold`]s out, for the query's check that
    /// a connect moves the tip only with API reads held.
    #[cfg(debug_assertions)]
    connect_holds: AtomicU32,
    /// The API reads' settle generation. Odd while the pool may not match the
    /// tip: for a whole disconnect or reorg, and for a connect from its tip
    /// move to the end of its pool strip ([`SettleWindow`]).
    pool_settle: SettleGate,
    /// INV immediately instead of waiting on mocktime.
    pub immediate_relay: AtomicBool,
    /// Last `setmocktime` (0 = wall). Used to age mempool txs for delayed INV.
    /// Shared with the mempool, which stamps it on each durable record.
    pub mock_now: Arc<AtomicU64>,
    /// Monotonic accept generation for `p2p_tx_privacy` (skip pre-handshake txs).
    pub next_accept_gen: AtomicU64,
    /// Mempool expiry in seconds (default 336h).
    pub expiry_secs: AtomicU64,
    /// Min-relay overlay (sat/kvB). Readers avoid `inner`.
    pub min_relay_sat_kvb: AtomicU64,
    /// Enforced admission floor (sat/kvB): configured min, the near-full
    /// bump, and the decaying eviction floor. Handshake FeeFilter and
    /// Electrum read this without taking `inner`.
    pub fee_floor_sat_kvb: AtomicU64,
    /// Min live `accept_at` (`u64::MAX` if empty). Stored under
    /// `relay_index`; read without it.
    pub min_live_accept_at: AtomicU64,
    /// Cached tip MTP for accept (`{header_fk, ctx}`).
    pub tip_ctx: Mutex<Option<(Fk, ChainTipCtx)>>,
    /// TxRequestTracker-shaped missing-parent GETDATA.
    pub parent_req: Mutex<parent_req::ParentTracker>,
    /// Global count+size INV buckets and the released wtxid logs sessions read.
    pub inv_buckets: Mutex<InvBuckets>,
    /// Serialized size captured at accept, so a rebroadcast or a private
    /// broadcast handoff can enqueue again without a body read.
    inv_sizes: Mutex<HashMap<Wtxid, u32>>,
}

#[doc(hidden)]
pub const EXPIRE_SCAN: usize = 256;

/// Oldest expired accepts, at most [`EXPIRE_SCAN`]. The map is ordered by
/// accept time, so the first still-young key ends the scan.
#[doc(hidden)]
pub fn expired_roots_in(order: &BTreeMap<(u64, Wtxid), Txid>, now: u64, lim: u64) -> Vec<Txid> {
    let mut roots = Vec::new();
    for (&(at, _), txid) in order.iter() {
        if now.saturating_sub(at) < lim {
            break;
        }
        roots.push(*txid);
        if roots.len() == EXPIRE_SCAN {
            break;
        }
    }
    roots
}

/// One `submitpackage` member after individual accept, package CPFP, and trim.
#[derive(Debug)]
pub struct SubmitPackageRow {
    pub result: Result<AcceptResult, AcceptError>,
    /// Remainder whose modified fees make up this tx's effective feerate.
    /// `None` when the tx was admitted on its own.
    pub fee_with: Option<Vec<Txid>>,
    /// The txid is live under this other witness, and `result` describes that
    /// tx (Core `DIFFERENT_WITNESS`).
    pub other_wtxid: Option<bitcoin::Wtxid>,
}

/// `submitpackage` rows, in package order, and the package-level reason.
#[derive(Debug)]
pub struct SubmitPackage {
    pub rows: Vec<SubmitPackageRow>,
    /// Core `package_msg` when the package evaluation itself failed for a
    /// reason Core names there. `None` means `transaction failed` on any
    /// failed row.
    pub reason: Option<&'static str>,
}

enum RecheckedInput {
    MempoolParent,
    ChainCoin(Coin),
    Missing,
}

/// Confirmed coins and tip sampled before the write lock. `stamp` is `None`
/// when a confirm or disconnect is already changing spentness.
struct SampledCoins {
    stamp: Option<u64>,
    tip_fk: Option<Fk>,
    tip: ChainTipCtx,
    creators: Vec<bool>,
    coins: Vec<Option<rbitcoin_mempool::Coin>>,
    fee_deltas: Arc<HashMap<Txid, i64>>,
}

impl SampledCoins {
    fn stale(fee_deltas: Arc<HashMap<Txid, i64>>) -> Self {
        Self {
            stamp: None,
            tip_fk: None,
            tip: ChainTipCtx::default(),
            creators: Vec::new(),
            coins: Vec::new(),
            fee_deltas,
        }
    }
}

/// One commit after the script checks, plus what a failure already removed.
#[doc(hidden)]
pub struct CommitOutcome {
    pub result: Result<AcceptResult, AcceptError>,
    pub failed_evict: Vec<Txid>,
    pub undone: Vec<Transaction>,
    pub prevouts: Vec<TxOut>,
}

impl CommitOutcome {
    fn err(e: AcceptError) -> Self {
        Self {
            result: Err(e),
            failed_evict: Vec::new(),
            undone: Vec::new(),
            prevouts: Vec::new(),
        }
    }
}

std::thread_local! {
    /// Holds taken on this thread. A nested hold does not lock again and
    /// does not publish. The outer drop sends the committed tip, or a
    /// generation that moved while the hold was out and nothing committed.
    static TEMPLATE_HOLD_DEPTH: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    /// Hub whose outer hold this thread entered, so orphan promotion can
    /// check that this hub owns the thread's hold.
    static TEMPLATE_HOLD_HUB: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(all(debug_assertions, feature = "testutil"))]
struct LeaveWait<'a>(&'a AtomicUsize);

#[cfg(all(debug_assertions, feature = "testutil"))]
impl Drop for LeaveWait<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn template_hold_enter() {
    TEMPLATE_HOLD_DEPTH.with(|depth| depth.set(depth.get().saturating_add(1)));
}

fn template_hold_leave() {
    let left = TEMPLATE_HOLD_DEPTH.with(|depth| {
        let left = depth.get().saturating_sub(1);
        depth.set(left);
        left
    });
    if left == 0 {
        TEMPLATE_HOLD_HUB.with(|hub| hub.set(0));
    }
}

/// Keeps `template_mark` odd while maintenance owns `template_prev`, and
/// wakes template samplers when it ends, including on unwind.
struct TemplateMarkOdd<'a> {
    mark: &'a AtomicU64,
    changed: &'a Notify,
    even: bool,
}

impl<'a> TemplateMarkOdd<'a> {
    fn enter(mark: &'a AtomicU64, changed: &'a Notify) -> Self {
        mark.fetch_add(1, Ordering::SeqCst);
        Self {
            mark,
            changed,
            even: false,
        }
    }

    fn mark_even(&mut self) {
        if !self.even {
            self.mark.fetch_add(1, Ordering::SeqCst);
            self.even = true;
        }
    }
}

impl Drop for TemplateMarkOdd<'_> {
    fn drop(&mut self) {
        self.mark_even();
        self.changed.notify_waiters();
    }
}

/// Lock held for the whole of a block connect, disconnect or reorg. `commit`
/// records the hash whose pool strip has finished. The outer drop writes
/// that hash, publishes when the generation moved while the hold was out,
/// and promotes orphans claimed during the hold after releasing its locks.
///
/// `MempoolHub::reorg_hold` also holds the API settle generation odd
/// for its whole life (disconnect, reorg). [`MempoolHub::connect_hold`] does
/// not: a connect opens a [`SettleWindow`] at its tip move instead.
#[doc(hidden)]
pub struct TemplateHold<'a> {
    updates: &'a AtomicU64,
    watch: &'a tokio::sync::watch::Sender<u64>,
    mark: &'a AtomicU64,
    /// The API settle gate this hold keeps odd, if it is a full hold.
    reads: Option<&'a SettleGate>,
    gate: &'a SettleGate,
    slot: Option<Ordered<std::sync::MutexGuard<'a, Option<[u8; 32]>>>>,
    commit: &'a std::sync::Mutex<Option<[u8; 32]>>,
    changed: &'a Notify,
    /// Set on the outer hold only, so its drop can promote deferred orphans.
    hub: Option<&'a Arc<MempoolHub>>,
    /// `template_updates` at enter, before the template mark goes odd. A
    /// note that races in before that increment still sends itself.
    updates_at_enter: u64,
    /// This thread already holds the mark. Drop does not publish.
    pub(crate) nested: bool,
    /// Debug builds: the hub's connect-hold count, for a connect hold.
    #[cfg(debug_assertions)]
    connect: Option<&'a AtomicU32>,
}

impl TemplateHold<'_> {
    pub(crate) fn commit(&mut self, hash: [u8; 32]) {
        *self.commit.lock().unwrap() = Some(hash);
    }

    /// Hold API reads too, from here to the drop, as a full hold does. A
    /// branch that only extends the tip takes a connect hold; when a failed
    /// block makes it disconnect what it connected, reads wait until the
    /// pool has those transactions back.
    pub(crate) fn hold_reads(&mut self) {
        if self.reads.is_none() {
            self.gate.enter();
            self.reads = Some(self.gate);
        }
    }
}

impl Drop for TemplateHold<'_> {
    fn drop(&mut self) {
        let deferred = self
            .hub
            .map(|hub| hub.take_deferred_admits())
            .unwrap_or_default();
        if !self.nested {
            let commit = self.commit.lock().unwrap_or_else(|e| e.into_inner()).take();
            if let Some(hash) = commit {
                // Later connects move the slot only for a maintained pool.
                // Without one, readers use the chain's own tip.
                let maintained = self.hub.is_some_and(|hub| hub.pool_maintained());
                if let Some(slot) = self.slot.as_mut().filter(|_| maintained) {
                    **slot = Some(hash);
                }
                // Before any send. A waiter blocked on this slot must read
                // the committed tip, not the stump.
                self.updates.fetch_add(1, Ordering::SeqCst);
            }
            // The mark stays odd across the first send. A concurrent note
            // skips its own send, and this drop covers that generation.
            let now = self.updates.load(Ordering::SeqCst);
            if now != self.updates_at_enter {
                self.watch.send_replace(now);
            }
            self.mark.fetch_add(1, Ordering::SeqCst);
            let after = self.updates.load(Ordering::SeqCst);
            if after != now {
                self.watch.send_replace(after);
            }
        }
        if let Some(reads) = self.reads {
            reads.leave();
        }
        #[cfg(debug_assertions)]
        if let Some(connect) = self.connect {
            connect.fetch_sub(1, Ordering::SeqCst);
        }
        // After the publish, so a re-entrant hold sees this one and does not
        // lock `template_prev` again.
        template_hold_leave();
        // Release the tip mutex before waking template readers, so one that
        // retries `try_template_prev` can acquire it.
        if let Some(slot) = self.slot.take() {
            drop(slot);
        }
        if !self.nested {
            self.changed.notify_waiters();
        }
        // Not while a panic unwinds: a second one would abort the node. The
        // claims release their orphans when they drop.
        if let Some(hub) = self.hub.filter(|_| !std::thread::panicking()) {
            hub.restore_replaced_blocking(deferred.undone);
            hub.promote_orphan_batches_blocking(deferred.orphans);
        }
    }
}

/// Admits that wait for the end of the [`TemplateHold`] they came up in.
/// An admit waits for `rbtc-off-pool`, and a job there can be waiting for
/// `template_prev`.
#[derive(Default)]
struct DeferredAdmits {
    /// Transactions a failed commit displaced.
    undone: Vec<Transaction>,
    orphans: Vec<ClaimedOrphans>,
}

/// One isolated-broadcast lap the loop can name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum IsolatedLap {
    /// `get_tx` missed: the txid was never admitted, or it left before its turn.
    SkippedUnknown,
    /// The queue was past the backlog warn, or the live read blocked on a write.
    Lagged,
    /// AddrMan had no onion or IP target.
    NoTargets,
}

/// [`MempoolHub::isolated_laps`] snapshot.
#[cfg(debug_assertions)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct IsolatedLapCounts {
    pub skipped_unknown: u64,
    pub lagged: u64,
    pub no_targets: u64,
}

/// Policy rejects that script verification raises, in the order asked.
const UNCONFIRMED_SCRIPT_POLICIES: [&str; 3] = [
    "legacy sighash work",
    "OP_CODESEPARATOR",
    "SIG_FINDANDDELETE",
];

/// Constant-scriptCode and the legacy sighash cap are policy. A consensus
/// script failure still uses [`AcceptError::Script`].
fn unconfirmed_script_policy(e: &rbitcoin_consensus::ConsensusError) -> Option<&'static str> {
    let rbitcoin_consensus::ConsensusError::Script(s) = e else {
        return None;
    };
    UNCONFIRMED_SCRIPT_POLICIES
        .into_iter()
        .find(|policy| s.contains(policy))
}

/// The admit failed in script verification, so every earlier check passed
/// (Core `PolicyScriptChecks`, after `PreChecks`).
pub(crate) fn failed_in_scripts(e: &AcceptError) -> bool {
    match e {
        AcceptError::Script(_) => true,
        AcceptError::Policy(p) => UNCONFIRMED_SCRIPT_POLICIES.contains(p),
        _ => false,
    }
}

/// How long an API read waits by default for a connect, disconnect or reorg
/// to settle before it answers "chain view moved".
pub const SETTLE_WAIT_MAX: Duration = Duration::from_secs(5);

/// The same bound for `gettxout` and REST `getutxos`. Core answers them once
/// the reorg is done, and LND stops on an error.
pub const COIN_SETTLE_WAIT_MAX: Duration = Duration::from_secs(600);

/// The API settle generation and the wake for reads waiting on it. It is
/// odd while at least one holder is in: a full [`TemplateHold`] or an open
/// [`SettleWindow`]. Holders nest, so a window inside a reorg's hold leaves
/// the generation odd and unchanged.
#[derive(Debug)]
pub struct SettleGate {
    gen: AtomicU64,
    /// Holders in. Held to move the generation, to check it before a wait
    /// and to notify after a leave, so a wake cannot fall between the two.
    wake: Mutex<u32>,
    settled: std::sync::Condvar,
    wait_max: Mutex<Duration>,
    coin_wait_max: Mutex<Duration>,
    /// The held generation a read last gave up on. Later reads during that
    /// same hold do not wait again, so a loop of reads, or a crowd of them,
    /// waits one bound per hold, not one per read.
    gave_up_on: AtomicU64,
    /// Reads parked in [`Self::wait_even`] (tests wait for one to park).
    waiting: std::sync::atomic::AtomicUsize,
}

impl SettleGate {
    fn new() -> Self {
        Self {
            gen: AtomicU64::new(0),
            wake: Mutex::new(0),
            settled: std::sync::Condvar::new(),
            wait_max: Mutex::new(SETTLE_WAIT_MAX),
            coin_wait_max: Mutex::new(COIN_SETTLE_WAIT_MAX),
            gave_up_on: AtomicU64::new(0),
            waiting: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn gen(&self) -> u64 {
        self.gen.load(Ordering::SeqCst)
    }

    /// Returns an instant taken before the store that makes the generation
    /// odd. A read checks the generation without `wake`, so the instant is
    /// at or before the moment reads are held.
    fn enter(&self) -> Instant {
        let mut holders = self.wake.lock().unwrap_or_else(|e| e.into_inner());
        let at = Instant::now();
        if *holders == 0 {
            self.gen.fetch_add(1, Ordering::SeqCst);
        }
        *holders += 1;
        at
    }

    /// Returns an instant taken after the store that makes the generation
    /// even, so it is at or after the moment reads go on.
    fn leave(&self) -> Instant {
        let mut holders = self.wake.lock().unwrap_or_else(|e| e.into_inner());
        *holders = holders.saturating_sub(1);
        if *holders == 0 {
            self.gen.fetch_add(1, Ordering::SeqCst);
            self.settled.notify_all();
        }
        Instant::now()
    }

    fn wait_max(&self, coins: bool) -> Duration {
        let max = if coins {
            &self.coin_wait_max
        } else {
            &self.wait_max
        };
        *max.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// End the hold that is out and start the next one under the same lock,
    /// so no waiting read sees the even generation between them.
    #[cfg(debug_assertions)]
    fn next_hold_unseen(&self) {
        let _holders = self.wake.lock().unwrap_or_else(|e| e.into_inner());
        assert!(!self.gen().is_multiple_of(2), "no hold is out");
        self.gen.fetch_add(2, Ordering::SeqCst);
    }

    /// An even generation, waiting for a hold to end. Returns the odd one
    /// after `wait_max`, which [`crate::JoinedRead`] refuses. On a reactor
    /// thread, or during a hold a read already gave up on, it does not wait.
    ///
    /// A coin read passes when it began. Its longer bound runs from there,
    /// and it neither sets nor follows the marker of the other reads.
    fn wait_even(&self, coins_since: Option<Instant>) -> u64 {
        let gen = self.gen();
        if gen.is_multiple_of(2) {
            return gen;
        }
        let start = gen;
        let coins = coins_since.is_some();
        let given_up = |gen| !coins && self.gave_up_on.load(Ordering::SeqCst) == gen;
        if given_up(gen) {
            return gen;
        }
        if crate::reactor::on_tokio_worker() && !crate::reactor::in_blocking_region() {
            return gen;
        }
        let t0 = Instant::now();
        let since = coins_since.unwrap_or(t0);
        let mut wake = self.wake.lock().unwrap_or_else(|e| e.into_inner());
        self.waiting.fetch_add(1, Ordering::SeqCst);
        // The bound is read on every wake, so a test that changes it moves
        // the deadline of a read that is already waiting.
        let (gen, max) = loop {
            let max = self.wait_max(coins);
            let gen = self.gen();
            let left = max.saturating_sub(since.elapsed());
            if gen.is_multiple_of(2) {
                break (gen, max);
            }
            if left.is_zero() {
                break (gen, max);
            }
            if given_up(gen) {
                break (gen, max);
            }
            wake = self
                .settled
                .wait_timeout(wake, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        };
        self.waiting.fetch_sub(1, Ordering::SeqCst);
        // Only the hold this read started in is given up on. A read that
        // slept into the next hold refuses, but reads that start in that one
        // still wait their bound. The marker is written under `wake`, which
        // every generation change takes, so `gen` is still the current hold
        // and a late read cannot overwrite a newer hold's marker.
        let gave_up = !coins && gen == start && self.gave_up_on.swap(gen, Ordering::SeqCst) != gen;
        if gave_up {
            // Reads parked before this give-up stop waiting now too.
            self.settled.notify_all();
        }
        drop(wake);
        let waited = u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX);
        SETTLE_WAITS.waits.note(waited);
        if gave_up {
            SETTLE_WAITS.gave_up.add(1);
            rbitcoin_log::warn!(
                "api: a read waited {max:?} for a block connect to settle and gave up; reads \
                 during this hold no longer wait"
            );
        }
        gen
    }
}

/// What a [`SettleWindow`] calls with its open duration when it closes.
type OnWindowClose = Box<dyn FnOnce(Duration)>;

/// A connect's span of the API settle generation: odd from the tip move to
/// the end of the pool strip. Before it the store serves the old tip and the
/// pool still holds the block's transactions; after it both are at the new
/// tip. Only in between can a read join one with the other, so only there
/// does a guarded read wait or refuse. [`Self::open`] is idempotent; the
/// window closes when the last `Rc` drops.
///
/// A window belongs to the thread that runs its connect. The tip-move hook
/// that opens it is thread-local, so every `open` runs on that thread, and
/// the window is neither `Send` nor `Sync`: an `open` that returns has
/// always made the generation odd.
///
/// ```compile_fail
/// fn send<T: Send>() {}
/// send::<rbitcoin_net::tx_relay::SettleWindow>();
/// ```
///
/// ```compile_fail
/// fn sync<T: Sync>() {}
/// sync::<rbitcoin_net::tx_relay::SettleWindow>();
/// ```
#[doc(hidden)]
pub struct SettleWindow {
    hub: Arc<MempoolHub>,
    open: Cell<bool>,
    opened_at: Cell<Option<Instant>>,
    /// Told how long API reads were held when the window closes.
    on_close: std::cell::RefCell<Option<OnWindowClose>>,
    /// Neither `Send` nor `Sync`, whatever holds it.
    _thread: std::marker::PhantomData<*const ()>,
}

impl SettleWindow {
    /// Make the settle generation odd, unless this window already did.
    pub fn open(&self) {
        if !self.open.replace(true) {
            self.opened_at.set(Some(self.hub.pool_settle.enter()));
        }
    }

    /// Call `f` with how long the window was open when it closes. A window
    /// that never opened does not call it.
    pub fn on_close(&self, f: impl FnOnce(Duration) + 'static) {
        *self.on_close.borrow_mut() = Some(Box::new(f));
    }

    /// Whether this window was opened: by the tip-move hook when its
    /// connect's commit moved the tip, or by the connect before its strip.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn is_open(&self) -> bool {
        self.open.get()
    }
}

impl Drop for SettleWindow {
    fn drop(&mut self) {
        let Some(t0) = self.opened_at.get() else {
            return;
        };
        // The ends are taken just before the generation turns odd and just
        // after it turns even, so the duration is an upper bound of the time
        // reads were held. It can include scheduling delay around the two
        // transitions.
        let t1 = self.hub.pool_settle.leave();
        if let Some(f) = self.on_close.get_mut().take() {
            f(t1.saturating_duration_since(t0));
        }
    }
}

/// Run `body`, a store write that may move the tip, with `window` opening at
/// that move ([`rbitcoin_query::connect::with_tip_move_hook`]).
#[doc(hidden)]
pub fn open_at_tip_move<R>(
    window: Option<&std::rc::Rc<SettleWindow>>,
    body: impl FnOnce() -> R,
) -> R {
    match window {
        Some(window) => {
            let window = std::rc::Rc::clone(window);
            rbitcoin_query::connect::with_tip_move_hook(Box::new(move || window.open()), body)
        }
        None => body(),
    }
}

/// API reads that met a held pool. `/metrics` reads the totals; the 5 s perf
/// tick logs a window.
#[derive(Debug, Default)]
pub struct SettleWaitMeter {
    /// Reads that found the pool held, and how long each waited.
    pub waits: crate::perf_meter::RequestMeter,
    /// Holds that outlasted the bound for a waiting read. Reads during such
    /// a hold after the first give-up do not wait.
    pub gave_up: crate::perf_meter::PerfCounter,
    /// Settle checks [`crate::joined_read_once`] refused: the read waited past the
    /// bound, or a tip move started during it. A read that samples again and
    /// retries counts each refused attempt, also when the retry answers.
    pub refused: crate::perf_meter::PerfCounter,
}

impl SettleWaitMeter {
    pub const fn new() -> Self {
        Self {
            waits: crate::perf_meter::RequestMeter::new(),
            gave_up: crate::perf_meter::PerfCounter::new(),
            refused: crate::perf_meter::PerfCounter::new(),
        }
    }
}

pub static SETTLE_WAITS: SettleWaitMeter = SettleWaitMeter::new();

/// The mempool's settle generation for a [`crate::JoinedRead`]. While a
/// connect, disconnect or reorg holds the pool this waits for it to end, up
/// to [`SETTLE_WAIT_MAX`]. It blocks, so call it off the reactor, and before
/// any pin or mempool lock. 0 without a mempool.
pub(crate) fn pool_settle(mempool: Option<&MempoolHub>) -> u64 {
    mempool.map_or(0, |m| m.pool_settle.wait_even(None))
}

/// [`pool_settle`] for a coin read that began at `since`. It waits for the
/// chain to settle up to [`COIN_SETTLE_WAIT_MAX`] from there, also during a
/// hold that other reads gave up on.
pub(crate) fn pool_settle_for_coins(mempool: &MempoolHub, since: Instant) -> u64 {
    mempool.pool_settle.wait_even(Some(since))
}

impl MempoolHub {
    #[doc(hidden)]
    pub fn lock_read(&self) -> Ordered<std::sync::RwLockReadGuard<'_, ActiveMempool>> {
        crate::reactor::assert_not_reactor("mempool inner read");
        self.inner.read().unwrap()
    }

    #[doc(hidden)]
    pub fn lock_write(&self) -> Ordered<std::sync::RwLockWriteGuard<'_, ActiveMempool>> {
        crate::reactor::assert_not_reactor("mempool inner write");
        self.inner.write().unwrap()
    }

    pub fn open(dir: impl AsRef<Path>, query: Arc<Query>) -> Result<Arc<Self>, String> {
        Self::open_with_weight(dir, query, rbitcoin_mempool::DEFAULT_MAX_MEMPOOL_WEIGHT)
    }

    /// Open with a weight budget (WU). `max_weight_wu` drives chunk eviction.
    pub fn open_with_weight(
        dir: impl AsRef<Path>,
        query: Arc<Query>,
        max_weight_wu: u64,
    ) -> Result<Arc<Self>, String> {
        Self::open_with_weight_persist(dir, query, max_weight_wu, true)
    }

    /// `persist=false` starts with an empty live set (Core `-persistmempool=0`).
    pub fn open_with_weight_persist(
        dir: impl AsRef<Path>,
        query: Arc<Query>,
        max_weight_wu: u64,
        persist: bool,
    ) -> Result<Arc<Self>, String> {
        Self::open_with_weight_persist_and_sigop_reserve(dir, query, max_weight_wu, persist, None)
    }

    /// Open with a configured reserve applied before migrated entries are
    /// recomputed, so admission and template selection share the same budget.
    pub fn open_with_weight_persist_and_sigop_reserve(
        dir: impl AsRef<Path>,
        query: Arc<Query>,
        max_weight_wu: u64,
        persist: bool,
        reserved_sigops: Option<u64>,
    ) -> Result<Arc<Self>, String> {
        let dir_buf = dir.as_ref().to_path_buf();
        let mut mp = ActiveMempool::open_with_limit_persist(dir.as_ref(), max_weight_wu, persist)
            .map_err(|e| format!("mempool open: {e}"))?;
        if let Some(reserved) = reserved_sigops {
            mp.set_block_reserved_sigops(reserved);
        }
        if !query.trust_peer() {
            mp.discard_trust_marks()
                .map_err(|e| format!("mempool open: {e}"))?;
        }
        let (announce, _) = broadcast::channel(256);
        let (inv_flush, _) = broadcast::channel(16);
        let load = |name| match persist {
            true => load_txid_file(&dir_buf, name),
            false => HashSet::new(),
        };
        let fee_deltas = match persist {
            true => load_fee_deltas(&dir_buf),
            false => HashMap::new(),
        };
        for (txid, delta) in &fee_deltas {
            mp.graph.set_fee_delta(*txid, *delta);
        }
        let unbroadcast = load(UNBROADCAST_FILE);
        let private_saved = load(PRIVATE_BROADCAST_FILE);
        let mut local_origin = LocalOrigin::default();
        for txid in private_saved.iter().filter(|t| mp.graph.contains(t)) {
            local_origin.mark(*txid);
        }
        let hub = Self {
            dir: dir_buf,
            inner: OrderedRwLock::new(LockRank::Pool, mp),
            query,
            relay_enabled: AtomicBool::new(false),
            recheck_lock: Mutex::new(()),
            recheck_scheduled: AtomicBool::new(false),
            pool_maintained: AtomicBool::new(false),
            fee_backfill_due: AtomicBool::new(false),
            trusted_session: AtomicU64::new(u64::MAX),
            announce,
            inv_flush,
            recent: Mutex::new(std::collections::VecDeque::with_capacity(
                MEMPOOL_RECENT_CAP,
            )),
            recent_confirmed: Mutex::new(RecentConfirmed::new()),
            #[cfg(debug_assertions)]
            after_tip_txid_read: Mutex::new(None),
            #[cfg(debug_assertions)]
            after_verbose_copy: Mutex::new(None),
            #[cfg(debug_assertions)]
            between_relay_reads: Mutex::new(None),
            #[cfg(debug_assertions)]
            before_scripts: Mutex::new(None),
            recent_rejects: Mutex::new(RecentRejects::default()),
            recent_rejects_reconsiderable: Mutex::new(RecentRejects::default()),
            api_script_lane: Arc::new(tokio::sync::Semaphore::new(api_script_lane_permits())),
            orphan_turn: tokio::sync::Mutex::new(()),
            confirm_feerate_memory: Mutex::new(std::collections::VecDeque::with_capacity(64)),
            block_p10_history: Mutex::new(FeeHistory::new(
                FEE_HISTORY_TXSTAT_BYTE_BUDGET,
                FEE_SNAPSHOT_DEPTHS,
            )),
            fee_journal: Mutex::new(None),
            fee_readiness: AtomicU32::new(u32::MAX),
            fee_flow: Mutex::new(FeeFlowMeter::new(Instant::now())),
            fee_snapshot: ArcSwap::from_pointee(FeeSnapshot::empty(Instant::now())),
            fee_dirty: AtomicBool::new(true),
            fee_refreshing: AtomicBool::new(false),
            tx_snapshot: ArcSwap::from_pointee(MempoolTxSnapshot::empty(Instant::now())),
            tx_snap_dirty: AtomicBool::new(true),
            tx_snap_refreshing: AtomicBool::new(false),
            meter_accepts: PerfCounter::new(),
            meter_rejects: PerfCounter::new(),
            meter_accept: Mutex::new(AcceptMeter::default()),
            meter_inv_tx: AtomicU64::new(0),
            meter_getdata_tx: AtomicU64::new(0),
            meter_announce: AtomicU64::new(0),
            meter_delta_prevouts: AtomicU64::new(0),
            meter_list_live: AtomicU64::new(0),
            meter_list_live_meta: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            verbose_cluster_linearizations: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            meter_live_txids_collect: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            meter_unbroadcast_drops: AtomicU64::new(0),
            meter_list_live_wtxids: AtomicU64::new(0),
            meter_expire_full_scans: AtomicU64::new(0),
            meter_tip_mtp: AtomicU64::new(0),
            meter_get_coin: AtomicU64::new(0),
            meter_get_coin_create_mtp: AtomicU64::new(0),
            sh_index: Mutex::new(MempoolShIndex::new()),
            unbroadcast: Mutex::new(Unbroadcast { live: unbroadcast }),
            peer_check_pending: AtomicBool::new(false),
            core_reports: crate::mempool_sync::CoreReports::default(),
            steady_start: (Instant::now(), unix_now_secs()),
            peer_check_since: OnceLock::new(),
            unbroadcast_file: Mutex::new(()),
            unbroadcast_reattempt_at: AtomicU64::new(0),
            local_origin: Mutex::new(local_origin),
            private_saved: Mutex::new(private_saved),
            isolated_broadcast: AtomicBool::new(false),
            isolated_wake: tokio::sync::Notify::new(),
            #[cfg(debug_assertions)]
            isolated_skipped_unknown: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            isolated_lagged: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            isolated_no_targets: AtomicU64::new(0),
            isolated_lap: tokio::sync::Notify::new(),
            reorg_servable: Mutex::new(HashSet::new()),
            relay_index: Mutex::new(RelayIndex::default()),
            next_relay_seq: AtomicU64::new(1),
            immediate_relay: AtomicBool::new(false),
            mock_now: Arc::new(AtomicU64::new(0)),
            next_accept_gen: AtomicU64::new(1),
            expiry_secs: AtomicU64::new(DEFAULT_MEMPOOL_EXPIRY_SECS),
            min_relay_sat_kvb: AtomicU64::new(
                rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB,
            ),
            fee_floor_sat_kvb: AtomicU64::new(
                rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB,
            ),
            fee_deltas: Mutex::new(Arc::new(fee_deltas)),
            fee_deltas_file: Mutex::new(()),
            template_updates: AtomicU64::new(0),
            template_watch: tokio::sync::watch::channel(0).0,
            template_prev: OrderedMutex::new(LockRank::TemplatePrev, None),
            template_prev_changed: Notify::new(),
            deferred_admits: Mutex::default(),
            #[cfg(all(debug_assertions, feature = "testutil"))]
            template_prev_waiters: AtomicUsize::new(0),
            template_commit: Mutex::new(None),
            template_mark: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            connect_holds: AtomicU32::new(0),
            pool_settle: SettleGate::new(),
            min_live_accept_at: AtomicU64::new(u64::MAX),
            tip_ctx: Mutex::new(None),
            parent_req: Mutex::new(parent_req::ParentTracker::new()),
            inv_buckets: Mutex::new(InvBuckets::new()),
            inv_sizes: Mutex::new(HashMap::new()),
        };
        // Schema ≤ 2 records carry no sigop cost: fill (or evict) before serving.
        let loaded = {
            let mut g = hub.lock_write();
            g.set_node_clock(Arc::clone(&hub.mock_now));
            g.recompute_missing_sigops(&QueryUtxoProvider::new(&hub.query));
            g.stamp_loaded_height(hub.query.tip_height().map_or(0, |h| h.0));
            g.take_loaded_accept_times()
        };
        // Stored accept times feed expiry and `getmempoolentry.time`. A loaded
        // tx is not queued for INV. Like Core's load, it takes a fresh entry
        // sequence, so a peer cannot getdata it before an INV. Its size is
        // kept for a rebroadcast, or for the end of a private broadcast.
        hub.peer_check_pending
            .store(!loaded.is_empty(), Ordering::Release);
        for (txid, wtxid, at) in loaded {
            let size = hub.lock_read().get_tx(&txid).map(Transaction::total_size);
            if let Some(size) = size {
                let seq = hub.next_relay_seq.fetch_add(1, Ordering::Relaxed);
                hub.insert_relay_maps(txid, wtxid, seq, at);
                hub.inv_sizes.lock().unwrap().insert(wtxid, size as u32);
            }
        }
        {
            let mut u = hub.unbroadcast.lock().unwrap();
            u.live.retain(|t| hub.contains(t));
        }
        hub.reindex_live_scripthashes()
            .map_err(|e| format!("mempool open: scripthash index: {e}"))?;
        hub.publish_fee_floor();
        let hub = Arc::new(hub);
        #[cfg(debug_assertions)]
        {
            let weak = Arc::downgrade(&hub);
            hub.query.set_tip_move_reads_held(Some(Arc::new(move || {
                weak.upgrade().is_none_or(|hub| {
                    hub.connect_holds.load(Ordering::SeqCst) == 0
                        || !hub.pool_settle_gen().is_multiple_of(2)
                })
            })));
        }
        Ok(hub)
    }

    /// Output + spent-input Electrum scripthashes for a live (or just-accepted) tx.
    /// An output or prevout electrs does not index
    /// ([`rbitcoin_query::scripthash::electrs_skips_script`]) adds none.
    ///
    /// A restored input's stored prevout hash carries no script, so it is
    /// used only for a tx without the trust mark: such a prevout fails every
    /// script check, and only a trusted-session script fault (which sets the
    /// mark) admits its spend. A marked tx's confirmed inputs are read from
    /// the store ([`Self::batch_fill_script_hashes`]), which checks the
    /// script. That holds for a pool record of any age.
    #[doc(hidden)]
    pub fn collect_tx_scripthashes(
        &self,
        txid: &Txid,
        tx: &Transaction,
        mp: &ActiveMempool,
        missing: &mut Vec<OutPoint>,
    ) -> Vec<[u8; 32]> {
        use rbitcoin_store::script_hash;
        let mut out = Vec::with_capacity(tx.output.len() + tx.input.len());
        for o in &tx.output {
            let script = o.script_pubkey.as_bytes();
            if !rbitcoin_query::scripthash::electrs_skips_script(script) {
                out.push(script_hash(script));
            }
        }
        let aux = mp.vin_aux(txid);
        let marked = mp.trust_kept.contains(txid);
        for (i, inp) in tx.input.iter().enumerate() {
            let op = inp.previous_output;
            if let Some(creator) = mp.graph.creator(&op) {
                if let Some(o) = mp
                    .get_tx(&creator)
                    .and_then(|t| t.output.get(op.vout as usize))
                {
                    let script = o.script_pubkey.as_bytes();
                    if !rbitcoin_query::scripthash::electrs_skips_script(script) {
                        out.push(script_hash(script));
                    }
                    continue;
                }
            }
            if let Some(sh) = aux.get(i).and_then(|a| a.script_hash).filter(|_| !marked) {
                out.push(sh);
                continue;
            }
            missing.push(op);
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    /// Build the scripthash index of every live tx and publish it. A store
    /// read error fails the rebuild and publishes nothing, so no view serves
    /// an index without that tx's prevout.
    #[doc(hidden)]
    pub fn reindex_live_scripthashes(&self) -> Result<(), rbitcoin_store::StoreError> {
        let g = self.lock_read();
        let mut idx = MempoolShIndex::new();
        let mut missing_ops: Vec<OutPoint> = Vec::new();
        let mut pending: Vec<(Txid, Vec<[u8; 32]>, Vec<OutPoint>)> = Vec::new();
        for (txid, _) in g.graph.iter() {
            let Some(tx) = g.get_tx(txid) else { continue };
            let mut miss = Vec::new();
            let shs = self.collect_tx_scripthashes(txid, tx, &g, &mut miss);
            if miss.is_empty() {
                idx.insert(*txid, shs);
            } else {
                missing_ops.extend_from_slice(&miss);
                pending.push((*txid, shs, miss));
            }
        }
        drop(g);
        let filled = self.batch_fill_script_hashes(&missing_ops)?;
        for (txid, mut shs, miss) in pending {
            for op in miss {
                if let Some(sh) = filled.get(&op) {
                    shs.push(*sh);
                }
            }
            shs.sort_unstable();
            shs.dedup();
            idx.insert(txid, shs);
        }
        *self.sh_index.lock().unwrap() = idx;
        Ok(())
    }

    /// Scripthashes of confirmed prevouts `ops`, read from the store. A
    /// prevout with no row (unknown txid, or a vout past the outputs) or
    /// whose script no scripthash view lists
    /// ([`rbitcoin_query::scripthash::electrs_skips_script`]) gets none. Any
    /// other read error is returned. Each parent's spent outputs come from
    /// one body read of that parent: a read decodes the parent's packed
    /// outputs, so a read per vout would cost the parent's output count once
    /// per pool input that spends it.
    ///
    /// After a power loss `tx.head` can miss a connected create that
    /// `txid.body` still holds. A txid the head lookup misses is read from
    /// the unsynced head tail of `txid.body`, as [`Self::chain_create_fks`]
    /// reads it, so the index keeps the spend of such a parent. That scan
    /// runs once per call, and only when a lookup missed.
    #[doc(hidden)]
    pub fn batch_fill_script_hashes(
        &self,
        ops: &[OutPoint],
    ) -> Result<HashMap<OutPoint, [u8; 32]>, rbitcoin_store::StoreError> {
        use rbitcoin_store::script_hash;
        let mut out = HashMap::new();
        if ops.is_empty() {
            return Ok(out);
        }
        let mut by_txid: HashMap<[u8; 32], Vec<u32>> = HashMap::new();
        for op in ops {
            by_txid
                .entry(op.txid.to_byte_array())
                .or_default()
                .push(op.vout);
        }
        let txids: Vec<[u8; 32]> = by_txid.keys().copied().collect();
        let store = self.query.store();
        // Read before the head read, so it bounds what that read probed.
        let unsynced_from = store.head_unsynced_first_fk();
        let mut hits: Vec<([u8; 32], Fk)> = Vec::with_capacity(txids.len());
        let mut lost: Vec<[u8; 32]> = Vec::new();
        for (tid, row) in store.get_fk_by_txid_batch(&txids)? {
            match row {
                Some((fk, _pair)) => hits.push((tid, fk)),
                None => lost.push(tid),
            }
        }
        if !lost.is_empty() {
            lost.sort_unstable();
            hits.extend(store.connected_in_unsynced_head(unsynced_from, &lost, || false)?);
        }
        for (tid, fk) in hits {
            let Some(vouts) = by_txid.get(&tid) else {
                continue;
            };
            let recs = match self.query.tx_outputs_at_fk(fk, vouts) {
                Ok(recs) => recs,
                Err(rbitcoin_store::StoreError::NotFound) => continue,
                Err(e) => return Err(e),
            };
            for (vout, rec) in recs {
                if rbitcoin_query::scripthash::electrs_skips_script(&rec.script) {
                    continue;
                }
                let op = OutPoint {
                    txid: Txid::from_byte_array(tid),
                    vout,
                };
                out.insert(op, script_hash(&rec.script));
            }
        }
        Ok(out)
    }

    /// Scripthashes indexed for `tx`: its outputs and `prevouts`, skipping
    /// scripts Electrum ignores.
    fn collect_tx_scripthashes_for_index(tx: &Transaction, prevouts: &[TxOut]) -> Vec<[u8; 32]> {
        use rbitcoin_store::script_hash;
        let mut shs = Vec::with_capacity(tx.output.len() + prevouts.len());
        for o in &tx.output {
            let script = o.script_pubkey.as_bytes();
            if !rbitcoin_query::scripthash::electrs_skips_script(script) {
                shs.push(script_hash(script));
            }
        }
        for o in prevouts {
            let script = o.script_pubkey.as_bytes();
            if !rbitcoin_query::scripthash::electrs_skips_script(script) {
                shs.push(script_hash(script));
            }
        }
        shs.sort_unstable();
        shs.dedup();
        shs
    }

    /// Index `txid` under the scripthashes of its outputs and `prevouts`,
    /// as [`Self::collect_tx_scripthashes`] collects them.
    #[doc(hidden)]
    pub fn index_txid(&self, txid: Txid, tx: &Transaction, prevouts: &[TxOut]) {
        let shs = Self::collect_tx_scripthashes_for_index(tx, prevouts);
        self.sh_index.lock().unwrap().insert(txid, shs);
    }

    #[doc(hidden)]
    pub fn utxo_provider(&self) -> QueryUtxoProvider<'_> {
        let mut p = QueryUtxoProvider::new(self.query.as_ref());
        p.meter_get_coin = Some(&self.meter_get_coin);
        p.meter_create_mtp = Some(&self.meter_get_coin_create_mtp);
        p
    }

    /// Drop every row of `txid`. Returns the scripthashes it was indexed under
    /// and `true` when the `unbroadcast` file is out of date (the caller writes
    /// it with [`Self::persist_unbroadcast_drop`] once it has released the pool).
    #[must_use]
    fn unindex_txid(&self, txid: &Txid) -> (Vec<[u8; 32]>, bool) {
        self.unindex_txids(std::slice::from_ref(txid))
    }

    /// [`Self::unindex_txid`] for txs that left together, in memory only.
    /// Returns the scripthashes they were indexed under and `true` when the
    /// `unbroadcast` file needs rewriting via [`Self::persist_unbroadcast_drop`]
    /// after releasing the pool.
    #[must_use]
    fn unindex_txids(&self, gone: &[Txid]) -> (Vec<[u8; 32]>, bool) {
        if gone.is_empty() {
            return (Vec::new(), false);
        }
        let mut scripthashes = Vec::new();
        for txid in gone {
            scripthashes.extend(self.sh_index.lock().unwrap().remove(txid));
            self.remove_relay_maps(txid);
            self.local_origin.lock().unwrap().forget(txid);
        }
        let mut u = self.unbroadcast.lock().unwrap();
        let mut dropped = false;
        for txid in gone {
            if u.live.remove(txid) {
                dropped = true;
                rbitcoin_log::info!("{}", Self::unbroadcast_removed_log(txid));
            }
        }
        (scripthashes, dropped)
    }

    /// Write the unbroadcast set as it is now. The write is synced to disk, so
    /// no caller holds the pool or the set.
    pub(crate) fn persist_unbroadcast(&self) {
        let _file = self.unbroadcast_file.lock().unwrap();
        let live = self.unbroadcast.lock().unwrap().live.clone();
        let _ = persist_txid_file(&self.dir, UNBROADCAST_FILE, &live);
    }

    /// [`Self::persist_unbroadcast`] for removals that dropped a live entry.
    fn persist_unbroadcast_drop(&self) {
        self.persist_unbroadcast();
        #[cfg(debug_assertions)]
        self.meter_unbroadcast_drops.fetch_add(1, Ordering::Relaxed);
    }

    /// Node seconds for waits: like [`Self::relay_now_secs`] at the start, but
    /// a clock that is set back or forward does not move it. Follows the
    /// mocked clock.
    pub fn steady_now_secs(&self) -> u64 {
        let mock = self.mock_now.load(Ordering::Relaxed);
        if mock != 0 {
            return mock;
        }
        let (since, at) = self.steady_start;
        at.saturating_add(since.elapsed().as_secs())
    }

    pub fn relay_now_secs(&self) -> u64 {
        let mock = self.mock_now.load(Ordering::Relaxed);
        if mock != 0 {
            return mock;
        }
        unix_now_secs()
    }

    /// Index a live tx accepted at `at` (node seconds). The global INV
    /// backlog decides when it is announced, not this index. The rows of
    /// another witness of `txid` go.
    #[doc(hidden)]
    pub fn insert_relay_maps(&self, txid: Txid, wtxid: Wtxid, seq: u64, at: u64) {
        let gen = self.next_accept_gen.fetch_add(1, Ordering::Relaxed);
        let replaced_w = {
            let mut ix = self.relay_index.lock().unwrap();
            let ix = &mut *ix;
            let replaced_w = ix.wtxid_by_txid.insert(txid, wtxid).filter(|&prev| {
                if let Some(prev_at) = ix.accept_at.remove(&prev) {
                    ix.expiry_order.remove(&(prev_at, prev));
                }
                ix.relay_seq.remove(&prev);
                ix.accept_gen.remove(&prev);
                prev != wtxid
            });
            ix.relay_seq.insert(wtxid, seq);
            ix.accept_at.insert(wtxid, at);
            ix.accept_gen.insert(wtxid, gen);
            ix.expiry_order.insert((at, wtxid), txid);
            self.min_live_accept_at.fetch_min(at, Ordering::Relaxed);
            replaced_w
        };
        if let Some(prev_w) = replaced_w {
            self.reorg_servable.lock().unwrap().remove(&prev_w);
            self.inv_sizes.lock().unwrap().remove(&prev_w);
        }
    }

    #[doc(hidden)]
    pub fn remove_relay_maps(&self, txid: &Txid) {
        self.core_reports.note_reported(txid);
        let removed = {
            let mut ix = self.relay_index.lock().unwrap();
            let ix = &mut *ix;
            let Some(w) = ix.wtxid_by_txid.remove(txid) else {
                return;
            };
            ix.relay_seq.remove(&w);
            let at = ix.accept_at.remove(&w);
            ix.accept_gen.remove(&w);
            if let Some(at) = at {
                ix.expiry_order.remove(&(at, w));
            }
            self.min_live_accept_at.store(
                ix.expiry_order
                    .first_key_value()
                    .map_or(u64::MAX, |(&(at, _), _)| at),
                Ordering::Relaxed,
            );
            w
        };
        self.inv_sizes.lock().unwrap().remove(&removed);
        self.reorg_servable.lock().unwrap().remove(&removed);
    }

    /// Next accept generation (for peer `inv_gen_floor` at register).
    pub fn next_accept_gen(&self) -> u64 {
        self.next_accept_gen.load(Ordering::Relaxed)
    }

    pub fn accept_gen(&self, wtxid: &Wtxid) -> Option<u64> {
        self.relay_index
            .lock()
            .unwrap()
            .accept_gen
            .get(wtxid)
            .copied()
    }

    /// A local tx left the unbroadcast set because it confirmed before a peer
    /// fetched it. The functional debug-log map emits Core's sentence.
    pub fn unbroadcast_removed_log(txid: &Txid) -> String {
        format!("p2p: local tx {txid} left the unbroadcast set before a peer fetched it")
    }

    /// Count peer inv of txs we do not already hold (want → getdata path).
    pub fn note_inv_tx(&self, n: u64) {
        self.meter_inv_tx.fetch_add(n, Ordering::Relaxed);
    }

    /// Count tx getdata items we issued to peers.
    pub fn note_getdata_tx(&self, n: u64) {
        self.meter_getdata_tx.fetch_add(n, Ordering::Relaxed);
    }

    #[doc(hidden)]
    pub fn meter_accept_wall(&self, us: u64, ok: bool) {
        if ok {
            self.meter_accepts.add(1);
        } else {
            self.meter_rejects.add(1);
        }
        let mut m = self.meter_accept.lock().unwrap_or_else(|p| p.into_inner());
        m.wall_us = m.wall_us.saturating_add(us);
        m.max_us = m.max_us.max(us);
    }

    #[doc(hidden)]
    pub fn meter_accept_stages(&self, lock_us: u64, stages: rbitcoin_mempool::AcceptStageUs) {
        let mut m = self.meter_accept.lock().unwrap_or_else(|p| p.into_inner());
        m.lock_us = m.lock_us.saturating_add(lock_us);
        m.utxo_us = m.utxo_us.saturating_add(stages.utxo_us);
        m.script_us = m.script_us.saturating_add(stages.script_us);
        m.durable_us = m.durable_us.saturating_add(stages.durable_us);
    }

    /// Running mempool accepts and rejects for `/metrics`. A
    /// [`Self::sample_reset_perf`] window does not reset them.
    pub fn accept_totals(&self) -> (u64, u64) {
        (self.meter_accepts.total(), self.meter_rejects.total())
    }

    /// Mempool/relay counters since the previous sample, for the tip-follow
    /// 5s DEBUG line.
    pub fn sample_reset_perf(&self) -> MempoolPerfSample {
        let accept =
            std::mem::take(&mut *self.meter_accept.lock().unwrap_or_else(|p| p.into_inner()));
        MempoolPerfSample {
            accepts: self.meter_accepts.take_window(),
            rejects: self.meter_rejects.take_window(),
            accept_us: accept.wall_us,
            accept_max_us: accept.max_us,
            accept_lock_us: accept.lock_us,
            accept_utxo_us: accept.utxo_us,
            accept_script_us: accept.script_us,
            accept_durable_us: accept.durable_us,
            inv_tx: self.meter_inv_tx.swap(0, Ordering::Relaxed),
            getdata_tx: self.meter_getdata_tx.swap(0, Ordering::Relaxed),
            announce: self.meter_announce.swap(0, Ordering::Relaxed),
            delta_prevouts: self.meter_delta_prevouts.swap(0, Ordering::Relaxed),
            list_live: self.meter_list_live.swap(0, Ordering::Relaxed),
            list_live_meta: self.meter_list_live_meta.swap(0, Ordering::Relaxed),
            list_live_wtxids: self.meter_list_live_wtxids.swap(0, Ordering::Relaxed),
            expire_full_scans: self.meter_expire_full_scans.swap(0, Ordering::Relaxed),
            tip_mtp: self.meter_tip_mtp.swap(0, Ordering::Relaxed),
            get_coin: self.meter_get_coin.swap(0, Ordering::Relaxed),
            get_coin_create_mtp: self.meter_get_coin_create_mtp.swap(0, Ordering::Relaxed),
        }
    }

    #[doc(hidden)]
    pub fn push_recent(&self, tx: &Transaction, r: &AcceptResult) {
        let value_sat: u64 = tx
            .output
            .iter()
            .map(|o| o.value.to_sat())
            .fold(0u64, |a, b| a.saturating_add(b));
        let entry = RecentAccept {
            txid: r.txid,
            fee_sat: r.fee_sat,
            // Raw: Esplora `/mempool/recent` vsize is electrs `tx.vsize()`.
            weight: tx.weight().to_wu(),
            value_sat,
        };
        let mut q = self.recent.lock().unwrap();
        q.push_back(entry);
        while q.len() > MEMPOOL_RECENT_CAP {
            q.pop_front();
        }
    }

    /// Newest-first snapshot of recent accepts (at most 10 for Esplora `/mempool/recent`).
    pub fn recent_accepts(&self) -> Vec<RecentAccept> {
        const ESPLORA_RECENT: usize = 10;
        let q = self.recent.lock().unwrap();
        q.iter().rev().take(ESPLORA_RECENT).cloned().collect()
    }

    /// Compact durable mempool files (reclaim DEAD slots / body holes).
    pub fn compact(&self) -> Result<(u32, usize), String> {
        self.lock_write()
            .compact()
            .map_err(|e| format!("mempool compact: {e}"))
    }

    /// Enable/disable peer tx inv/accept (false during IBD catch-up).
    ///
    /// **False → true** starts pool maintenance when the accept path has not
    /// already, and owes fee-history preload. Turning relay off does not stop
    /// maintenance: per-block strip keeps running. Bulk IBD still skips that
    /// strip until the pool is maintained, so catch-up is not paced by a
    /// large durable mempool before the tip leaves IBD.
    pub fn set_relay_enabled(&self, on: bool) {
        let prev = self.relay_enabled();
        // A failed purge leaves maintenance off. Do not record relay as on,
        // or this edge never runs again and the purge is skipped for good.
        if on && !self.begin_pool_maintenance() {
            return;
        }
        if on && !prev {
            self.fee_backfill_due.store(true, Ordering::Release);
        }
        self.relay_enabled.store(on, Ordering::SeqCst);
    }

    /// Move relay to `want`. `Some(backfill)` when the stored bit changed.
    /// `None` when it did not, including a purge fault that leaves relay off.
    /// The preload bit is taken only on a real off-to-on edge.
    pub fn apply_relay_edge(&self, want: bool) -> Option<bool> {
        let before = self.relay_enabled();
        self.set_relay_enabled(want);
        if self.relay_enabled() == before {
            return None;
        }
        Some(want && self.take_fee_backfill_due())
    }

    pub fn relay_enabled(&self) -> bool {
        self.relay_enabled.load(Ordering::SeqCst)
    }

    /// The pool is purged and later blocks strip it. Peer relay may still be off.
    pub fn pool_maintained(&self) -> bool {
        self.pool_maintained.load(Ordering::Acquire)
    }

    /// One-shot: purge txs the chain already confirmed and mark the template
    /// tip, then publish maintenance. Later connects strip per block. Does
    /// not enable peer relay or fee-history preload. A second call does nothing.
    ///
    /// Returns false when the purge hits a store fault. The flag stays clear
    /// so the next successful call retries. The leaving tip's fee sample and
    /// the flag are stored before `template_prev` is released, so a connect
    /// waiting on that lock strips instead of skipping the block. Callers
    /// that hold [`TemplateHold`] must drop it first.
    pub fn begin_pool_maintenance(&self) -> bool {
        if self.pool_maintained.load(Ordering::Acquire) {
            return true;
        }
        // Same lock `connect_at` holds from before the query tip moves until
        // the strip is recorded. Take it before the purge so the two never
        // invert lock order with the mempool write lock. Listing and
        // `generate` do not take this lock, so the flag has to wait until
        // the purge has finished.
        let mut slot = self.template_prev.lock().unwrap();
        if self.pool_maintained.load(Ordering::Acquire) {
            return true;
        }
        let updates_at_enter = self.template_updates.load(Ordering::SeqCst);
        let mut mark = TemplateMarkOdd::enter(&self.template_mark, &self.template_prev_changed);
        let ok = (|| {
            let n = match self.purge_confirmed() {
                Ok(n) => n,
                Err(()) => return false,
            };
            if n > 0 {
                rbitcoin_log::info!(
                    "mempool: purged {n} leftover tx(s) at tip-mode entry (deferred during IBD)"
                );
            }
            let (marked, tip_height) = if let Some(h) = self.query.tip_height() {
                let marked = if let Ok(Some((_, rec))) = self.query.header_at_height(h) {
                    let changed = *slot != Some(rec.hash);
                    *slot = Some(rec.hash);
                    changed
                } else {
                    false
                };
                (marked, Some(h))
            } else {
                (false, None)
            };
            // Publish before the unlock. `connect_at` reads the flag only after
            // it takes this mutex. Fee-history insert drops every newer height,
            // so this sample has to land before the next connect records one.
            if marked {
                self.note_template_update();
            }
            if let Some(h) = tip_height {
                self.note_block_fee_history(h);
            }
            self.pool_maintained.store(true, Ordering::Release);
            true
        })();
        mark.mark_even();
        let after = self.template_updates.load(Ordering::SeqCst);
        if after != updates_at_enter {
            self.template_watch.send_replace(after);
        }
        drop(slot);
        drop(mark);
        ok
    }

    /// One-shot: relay just turned on and fee history has not been preloaded.
    pub fn take_fee_backfill_due(&self) -> bool {
        self.fee_backfill_due.swap(false, Ordering::AcqRel)
    }

    pub fn set_immediate_relay(&self, on: bool) {
        self.immediate_relay.store(on, Ordering::Relaxed);
    }

    pub fn immediate_relay(&self) -> bool {
        self.immediate_relay.load(Ordering::Relaxed)
    }

    pub fn note_mock_now(&self, ts: u64) {
        self.mock_now.store(ts, Ordering::Relaxed);
        let _ = self.inv_flush.send(());
    }

    pub fn set_expiry_hours(&self, hours: u64) {
        let secs = hours.saturating_mul(3600).max(1);
        self.expiry_secs.store(secs, Ordering::Relaxed);
    }

    pub fn expiry_hours(&self) -> u64 {
        self.expiry_secs.load(Ordering::Relaxed) / 3600
    }

    /// Entry time for `getmempoolentry.time` (mock/wall seconds at accept).
    pub fn accept_time_txid(&self, txid: &Txid) -> Option<u64> {
        let ix = self.relay_index.lock().unwrap();
        let w = ix.wtxid_by_txid.get(txid)?;
        ix.accept_at.get(w).copied()
    }

    /// Entry height for `getmempoolentry.height`: the tip the admit's
    /// commit checked, stored on the graph entry under the write lock.
    pub fn accept_height_txid(&self, txid: &Txid) -> Option<u32> {
        self.lock_read().graph.get(txid).map(|e| e.height)
    }

    /// Drop live txs (and in-mempool descendants) older than `-mempoolexpiry`.
    /// Called when a new tx is admitted so expiry is checked on the accept path.
    pub fn expire_stale(&self) -> usize {
        self.expire_stale_inner(true)
    }

    /// Same scan as [`Self::expire_stale`]. A busy accept-time index skips
    /// this tick instead of waiting. The tick also emits a due orphanage
    /// eviction summary.
    pub fn try_expire_stale(&self) -> usize {
        self.try_summarize_orphan_evictions(rbitcoin_mempool::accept::unix_ms());
        self.expire_stale_inner(false)
    }

    /// Emit the orphanage's pending eviction summary if it is due at
    /// `now_ms`. A busy mempool lock skips this tick instead of waiting.
    #[doc(hidden)]
    pub fn try_summarize_orphan_evictions(&self, now_ms: u64) {
        if let Ok(mut g) = self.inner.try_write() {
            g.orphanage.summarize_evictions(now_ms);
        }
    }

    #[doc(hidden)]
    pub fn expire_stale_inner(&self, block: bool) -> usize {
        let now = self.relay_now_secs();
        let lim = self.expiry_secs.load(Ordering::Relaxed);
        if lim == 0 || now == 0 {
            return 0;
        }
        let min_at = self.min_live_accept_at.load(Ordering::Relaxed);
        if min_at == u64::MAX || now.saturating_sub(min_at) < lim {
            return 0;
        }
        let expired_roots = {
            let ix = if block {
                self.relay_index.lock().unwrap()
            } else {
                let Ok(ix) = self.relay_index.try_lock() else {
                    return 0;
                };
                ix
            };
            self.meter_expire_full_scans.fetch_add(1, Ordering::Relaxed);
            expired_roots_in(&ix.expiry_order, now, lim)
        };
        self.remove_expired_roots(&expired_roots)
    }

    #[doc(hidden)]
    pub fn remove_expired_roots(&self, roots: &[Txid]) -> usize {
        self.remove_roots_with(roots, RemovalReason::Expiry, |_, _| true)
    }

    /// Drop `txid`, which the followed Core node reported removed, with its
    /// in-mempool descendants, as Core's own removals take them along. A tx
    /// this node is still broadcasting stays (unbroadcast, or in isolated
    /// broadcast), and so do its ancestors: a child may be sent to bring its
    /// parent back. Returns how many left.
    #[doc(hidden)]
    pub fn remove_core_dropped(&self, txid: &Txid) -> usize {
        self.remove_roots_with(
            std::slice::from_ref(txid),
            RemovalReason::PeerDropped,
            |g, t| {
                g.graph
                    .descendant_set(t)
                    .is_some_and(|set| !set.iter().any(|d| self.is_own_broadcast(d)))
            },
        )
    }

    /// `txid` is unbroadcast, or in isolated broadcast while that is on.
    fn is_own_broadcast(&self, txid: &Txid) -> bool {
        self.unbroadcast.lock().unwrap().live.contains(txid)
            || (self.isolated_broadcast()
                && self.local_origin.lock().unwrap().txs.contains_key(txid))
    }

    /// Drop txs the followed peer no longer has, with their in-mempool
    /// descendants, as Core's removals there take descendants along. A root
    /// that came back as a new entry since the comparison stays
    /// ([`Self::peer_may_drop`] with `before`).
    pub(crate) fn remove_peer_dropped(&self, roots: &[Txid], before: u64) -> usize {
        self.remove_roots_with(roots, RemovalReason::PeerDropped, |g, t| {
            self.peer_may_drop(g, t, before)
        })
    }

    /// The pooled txs to ask a peer for after its `mempool` reply: those the
    /// reply did not list. A row counts when this node may show it to a peer
    /// ([`Self::relay_rows_in_mining_order`], so never a tx in isolated
    /// broadcast), it was accepted at or before `max_at`, and it is not in
    /// the unbroadcast set, which no peer has asked for yet. Core leaves a tx
    /// below the feefilter it was sent out of the reply
    /// (`src/net_processing.cpp:5742-5745`, v30.2) but serves it on
    /// `getdata` (`FindTxForGetData`, lines 2361-2382). So a tx below
    /// `filter_sat_kvb`, as a parent its child pays for, is asked for too,
    /// and only [`Unlisted::missing`] leaves it out. A single tx
    /// from an Esplora or Electrum client counts: it is not in that
    /// set, so nothing offers it again, and one the only peer does not hold
    /// would keep its coins out of `/utxo` until it expires. `listed` holds
    /// wtxids when `by_wtxid`, else txids.
    pub(crate) fn liveness_candidates(
        &self,
        max_at: u64,
        listed: &HashSet<[u8; 32]>,
        by_wtxid: bool,
        filter_sat_kvb: i64,
    ) -> Unlisted {
        let filter = u64::try_from(filter_sat_kvb).unwrap_or(0);
        let (mut rows, _) = self.relay_rows_in_mining_order();
        let unbroadcast = self.unbroadcast.lock().unwrap().live.clone();
        {
            let ix = self.relay_index.lock().unwrap();
            rows.retain(|row| {
                !unbroadcast.contains(&row.txid)
                    && ix.accept_at.get(&row.wtxid).is_some_and(|at| *at <= max_at)
            });
        }
        let mut out = Unlisted::default();
        for row in rows {
            let key = if by_wtxid {
                row.wtxid.to_byte_array()
            } else {
                row.txid.to_byte_array()
            };
            let comparable = row.rate_sat_kvb >= filter;
            out.comparable += usize::from(comparable);
            if !listed.contains(&key) {
                out.missing += usize::from(comparable);
                out.ask.push((row.txid, row.wtxid));
            }
        }
        out
    }

    /// The pooled `txid` is still the entry [`Self::liveness_candidates`]
    /// compared: its insert took a `mempool_sequence` below `before`, the
    /// next one at the comparison, and it is neither unbroadcast nor in
    /// isolated broadcast. The accept time does not tell: `importmempool`
    /// can admit a tx under the time its dump saved. A removal asks under
    /// its write guard `g`.
    pub(crate) fn peer_may_drop(&self, g: &ActiveMempool, txid: &Txid, before: u64) -> bool {
        g.graph.get(txid).is_some_and(|e| e.seq < before)
            && g.graph
                .descendant_set(txid)
                .is_some_and(|set| !set.iter().any(|d| self.is_own_broadcast(d)))
    }

    /// The loaded pool has not been checked against the followed peer yet,
    /// and [`PEER_CHECK_MAX_SECS`] since the first call have not passed.
    pub fn peer_check_pending(&self) -> bool {
        self.peer_check_pending_at(Instant::now())
    }

    /// [`Self::peer_check_pending`] asked at `now`. A monotonic clock keeps
    /// the bound when the node clock is set back.
    #[doc(hidden)]
    pub fn peer_check_pending_at(&self, now: Instant) -> bool {
        self.peer_check_pending.load(Ordering::Acquire)
            && now.saturating_duration_since(*self.peer_check_since.get_or_init(|| now))
                < Duration::from_secs(PEER_CHECK_MAX_SECS)
    }

    /// A full comparison with the followed peer finished.
    pub(crate) fn note_peer_check_done(&self) {
        self.peer_check_pending.store(false, Ordering::Release);
    }

    /// Remove `roots` that `still` confirms under the write guard, with their
    /// in-mempool descendants.
    fn remove_roots_with(
        &self,
        roots: &[Txid],
        reason: RemovalReason,
        still: impl Fn(&ActiveMempool, &Txid) -> bool,
    ) -> usize {
        if roots.is_empty() {
            return 0;
        }
        let mut unsaved = false;
        let (n, ann) = {
            let mut n = 0usize;
            // One write guard over collect and remove, as Core `Expire` holds
            // `cs`: a child admitted between the two would outlive its parent.
            let mut g = self.lock_write();
            let mut kill = BTreeSet::new();
            for t in roots.iter().filter(|t| still(&g, t)) {
                if let Some(set) = g.graph.descendant_set(t) {
                    kill.extend(set);
                } else {
                    kill.insert(*t);
                }
            }
            let mut present = Vec::new();
            for t in kill.iter().rev() {
                if g.graph.get(t).is_some() {
                    present.push(*t);
                } else {
                    // Already gone from the graph (fee or slot eviction that
                    // did not unindex). Drop the relay maps so the scan can
                    // move past it.
                    unsaved |= self.unindex_txid(t).1;
                    n += 1;
                }
            }
            let outpoints = touched_outpoints(present.iter().filter_map(|t| g.get_tx(t)));
            let _ = g.remove_live_txids(&present, Removal::Committed(reason));
            present.retain(|t| !g.graph.contains(t));
            n += present.len();
            let (removed_scripthashes, dropped) = self.unindex_txids(&present);
            unsaved |= dropped;
            let ann = present.first().map(|txid| MempoolAnnounce {
                txid: *txid,
                replaced: Vec::new(),
                removed_scripthashes,
                scripthashes: Vec::new(),
                outpoints,
            });
            if n > 0 {
                self.mark_fee_dirty();
                self.note_template_update();
            }
            (n, ann)
        };
        if let Some(ann) = ann {
            self.emit_announce(ann);
        }
        if unsaved {
            self.persist_unbroadcast_drop();
        }
        if n > 0 {
            self.publish_fee_floor();
        }
        n
    }

    /// Headers poll runs on `tokio-rt-worker`. Expiry takes mempool locks, so
    /// it has to enter a [`crate::reactor::BlockingRegion`] on the blocking pool.
    /// A busy index skips the tick.
    pub fn expire_stale_from_session(self: &Arc<Self>) {
        let hub = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let _g = crate::reactor::BlockingRegion::enter();
            hub.try_expire_stale()
        });
    }

    pub fn subscribe_inv_flush(&self) -> broadcast::Receiver<()> {
        self.inv_flush.subscribe()
    }

    /// Wake session loops so they INV due / unbroadcast txs now.
    pub fn notify_inv_flush(&self) {
        let _ = self.inv_flush.send(());
    }

    pub fn accept_time(&self, wtxid: &Wtxid) -> Option<u64> {
        self.relay_index
            .lock()
            .unwrap()
            .accept_at
            .get(wtxid)
            .copied()
    }

    pub fn tx_inv_due(&self, wtxid: &Wtxid) -> bool {
        let now = self.relay_now_secs();
        self.relay_index
            .lock()
            .unwrap()
            .accept_at
            .get(wtxid)
            .is_some_and(|at| now.saturating_sub(*at) >= 30)
    }

    /// Any live wtxid has passed the 30s INV age gate (mocktime when set,
    /// otherwise wall clock). Does not clone bodies.
    pub fn any_tx_inv_due(&self) -> bool {
        let min_at = self.min_live_accept_at.load(Ordering::Relaxed);
        if min_at == u64::MAX {
            return false;
        }
        let now = self.relay_now_secs();
        now.saturating_sub(min_at) >= 30
    }

    /// Live txid + wtxid from the graph (no body clone).
    pub fn list_live_wtxids(&self) -> Vec<(Txid, Wtxid)> {
        self.meter_list_live_wtxids.fetch_add(1, Ordering::Relaxed);
        let g = self.lock_read();
        g.graph.iter().map(|(txid, e)| (*txid, e.wtxid)).collect()
    }

    /// Every published live tx outside isolated broadcast with its modified fee
    /// rate, best chunk first and parents before children, and the highest
    /// relay sequence in the pool. A tx whose admit has not published it yet is
    /// left out: its own announcement follows.
    ///
    /// A local tx is marked before its relay row is added and unmarked after
    /// the row is gone. So the marks are read under the index lock: a removal
    /// cannot leave the row here without its mark.
    pub(crate) fn relay_rows_in_mining_order(&self) -> (Vec<RelayRow>, u64) {
        let deltas = self.prioritised_txs();
        let delta = |id: Txid| deltas.get(&id).copied().unwrap_or(0);
        let mut rows: Vec<RelayRow> = {
            let g = self.lock_read();
            let bytes_per_sigop = g.graph.bytes_per_sigop();
            g.graph
                .mining_order(&delta)
                .into_iter()
                .filter_map(|txid| {
                    let e = g.graph.get(&txid)?;
                    let fee = rbitcoin_consensus::policy::modified_fee_sat(e.fee_sat, delta(txid));
                    Some(RelayRow {
                        txid,
                        wtxid: e.wtxid,
                        rate_sat_kvb: rbitcoin_consensus::policy::fee_rate_sat_per_kvb(
                            fee,
                            e.adjusted_weight(bytes_per_sigop),
                        ),
                    })
                })
                .collect()
        };
        let mut last_seq = 0;
        let ix = self.relay_index.lock().unwrap();
        let isolated = self
            .isolated_broadcast()
            .then(|| self.local_origin.lock().unwrap());
        rows.retain(|row| {
            let seq = ix.relay_seq.get(&row.wtxid);
            last_seq = last_seq.max(seq.copied().unwrap_or(0));
            let hidden = isolated
                .as_ref()
                .is_some_and(|o| o.txs.contains_key(&row.txid));
            seq.is_some() && !hidden
        });
        (rows, last_seq)
    }

    /// Queue one wtxid for both direction buckets. One accept or rebroadcast
    /// calls this once, so the backlog is global rather than per peer.
    pub fn enqueue_inv(&self, wtxid: Wtxid, size: u32) {
        self.inv_sizes.lock().unwrap().insert(wtxid, size);
        let mut g = self.inv_buckets.lock().unwrap();
        g.inbound.enqueue(wtxid, size);
        g.outbound.enqueue(wtxid, size);
    }

    /// Give a live wtxid a fresh accept generation for a rebroadcast. A peer
    /// whose handshake set the floor after the original accept then passes
    /// the floor check, while a peer connecting after this stamp still skips.
    fn regen_inv(&self, txid: &Txid) -> Option<Wtxid> {
        let mut ix = self.relay_index.lock().unwrap();
        let wtxid = *ix.wtxid_by_txid.get(txid)?;
        if !ix.accept_gen.contains_key(&wtxid) {
            return None;
        }
        let gen = self.next_accept_gen.fetch_add(1, Ordering::Relaxed);
        ix.accept_gen.insert(wtxid, gen);
        Some(wtxid)
    }

    /// Enqueue by txid using the size captured at accept or at open.
    fn enqueue_inv_txid(&self, txid: &Txid) -> bool {
        let wtxid = {
            let ix = self.relay_index.lock().unwrap();
            ix.wtxid_by_txid.get(txid).copied()
        };
        let Some(wtxid) = wtxid else {
            return false;
        };
        let size = self.inv_sizes.lock().unwrap().get(&wtxid).copied();
        let Some(size) = size else {
            return false;
        };
        self.enqueue_inv(wtxid, size);
        true
    }

    /// Re-enqueue a live tx with a new generation, for a rebroadcast or the
    /// end of a private broadcast.
    fn requeue_inv(&self, txid: &Txid) -> bool {
        if self.regen_inv(txid).is_none() {
            return false;
        }
        self.enqueue_inv_txid(txid)
    }

    #[doc(hidden)]
    pub fn set_inv_tokens(&self, dir: InvDirection, count: f64, size: f64) {
        let mut g = self.inv_buckets.lock().unwrap();
        g.bucket_mut(dir).set_tokens(count, size);
    }

    /// One live mempool lookup for the INV filter path. `None` is a busy
    /// mempool read (retry), `Some(None)` is a tx that left the pool.
    #[doc(hidden)]
    pub fn try_relay_inv_view(&self, txid: &Txid) -> Option<Option<RelayInvView>> {
        let g = self.inner.try_read().ok()?;
        let Some(e) = g.graph.get(txid) else {
            return Some(None);
        };
        let Some(tx) = g.get_tx(txid) else {
            return Some(None);
        };
        Some(Some(RelayInvView {
            wtxid: tx.compute_wtxid(),
            fee_sat: e.fee_sat,
            weight: e.adjusted_weight(g.graph.bytes_per_sigop()),
        }))
    }

    /// Refill both buckets and release the wtxids the tokens cover. Dead
    /// backlog and released-log front entries are dropped without spending
    /// tokens, capped at [`INV_DEAD_CLEANUP_MAX`] per direction per call.
    /// Acquires the mempool read lock at most once per call.
    pub fn drain_inv_backlog(&self, now_ms: u64) {
        let mut g = self.inv_buckets.lock().unwrap();
        let g = &mut *g;
        g.inbound.refill(now_ms);
        g.outbound.refill(now_ms);
        let mp = self.inner.try_read().ok();
        let mut next = g.next_release;
        for dir in [InvDirection::Inbound, InvDirection::Outbound] {
            let (bucket, log) = match dir {
                InvDirection::Inbound => (&mut g.inbound, &mut g.released_inbound),
                InvDirection::Outbound => (&mut g.outbound, &mut g.released_outbound),
            };
            // `avail` starts one batch. Core then decrements past zero down
            // to the count floor, so a full bucket releases 490 rather than
            // stopping at 420.
            if !bucket.avail() {
                bucket.shrink_if_idle();
                continue;
            }
            let Some(mp) = mp.as_deref() else {
                bucket.shrink_if_idle();
                continue;
            };
            let mut dead_dropped = 0usize;
            while let Some(&(w, size)) = bucket.backlog.front() {
                let Some(txid) = mp.graph.txid_for_wtxid(&w) else {
                    bucket.dequeue();
                    dead_dropped += 1;
                    if dead_dropped >= INV_DEAD_CLEANUP_MAX {
                        break;
                    }
                    continue;
                };
                bucket.dequeue();
                let count_ok = bucket.count.decrement(1.0);
                let size_ok = bucket.size.decrement(f64::from(size));
                log.insert(next, (txid, w));
                next = next.saturating_add(1);
                if !count_ok || !size_ok {
                    break;
                }
            }
            bucket.shrink_if_idle();
        }
        g.next_release = next;
        // A released tx that confirmed or was evicted before a slow session
        // read it is not announced. Drop it from the front (bounded per call)
        // so the log stays bounded by the live pool.
        for dir in [InvDirection::Inbound, InvDirection::Outbound] {
            let log = match dir {
                InvDirection::Inbound => &mut g.released_inbound,
                InvDirection::Outbound => &mut g.released_outbound,
            };
            if let Some(mp) = mp.as_deref() {
                let mut dead_dropped = 0usize;
                while let Some(w) = log.first_key_value().map(|(_, (_, w))| *w) {
                    if mp.graph.txid_for_wtxid(&w).is_some() {
                        break;
                    }
                    log.pop_first();
                    dead_dropped += 1;
                    if dead_dropped >= INV_DEAD_CLEANUP_MAX {
                        break;
                    }
                }
            }
            while log.len() > RELEASED_INV_LOG_CAP {
                log.pop_first();
            }
        }
    }

    /// Released `(txid, wtxid)` after `cursor`, scanning at most `limit`
    /// rows (live or dead). Rows whose tx has left the pool are skipped and
    /// the cursor moves past them, so a dead row cannot block a later live
    /// one. A busy mempool read returns immediately without moving the cursor.
    pub fn take_released_invs(
        &self,
        dir: InvDirection,
        cursor: u64,
        limit: usize,
    ) -> (u64, Vec<(u64, Txid, Wtxid)>) {
        let g = self.inv_buckets.lock().unwrap();
        let Ok(mp) = self.inner.try_read() else {
            return (cursor, Vec::new());
        };
        let log = g.released(dir);
        let mut last = cursor;
        let mut scanned = 0usize;
        let mut out = Vec::new();
        for (&seq, &(txid, w)) in log.range(cursor.saturating_add(1)..) {
            if out.len() >= limit || scanned >= limit {
                break;
            }
            scanned += 1;
            if mp.graph.txid_for_wtxid(&w).is_some() {
                out.push((seq, txid, w));
            }
            last = seq;
        }
        if out.is_empty() && scanned == 0 {
            match log.first_key_value() {
                Some((&first, _)) if first > cursor.saturating_add(1) => {
                    last = first.saturating_sub(1);
                }
                None if g.next_release > cursor => {
                    last = g.next_release.saturating_sub(1);
                }
                _ => {}
            }
        }
        (last, out)
    }

    pub fn inv_backlog_len(&self, dir: InvDirection) -> usize {
        self.inv_buckets.lock().unwrap().backlog_len(dir)
    }

    /// Drop live mempool entries that are confirmed-strong on tip, then live
    /// txs whose inputs are confirmed-spent by a different txid or come from
    /// neither the active chain nor the pool.
    ///
    /// Used once when enabling relay after catch-up. Same-txid hits keep
    /// in-mempool descendants; conflicts drop the loser tree. Persists DEAD
    /// marks even when compact does not fire. Returns how many txs removed.
    /// A store fault is 0 here; [`Self::begin_pool_maintenance`] uses the
    /// fallible path and does not publish maintenance when that happens.
    pub fn purge_confirmed_on_chain(&self) -> usize {
        self.purge_confirmed().unwrap_or(0)
    }

    #[allow(clippy::result_unit_err)] // a store fault is (); maintenance stays unpublished
    pub(crate) fn purge_confirmed(&self) -> Result<usize, ()> {
        let live: Vec<Txid> = {
            let g = self.lock_read();
            g.graph.iter().map(|(t, _)| *t).collect()
        };
        if live.is_empty() {
            return Ok(0);
        }
        let to_drop = self.live_confirmed_strong(&live)?;
        let mut g = self.lock_write();
        let drop_set: HashSet<Txid> = to_drop
            .iter()
            .copied()
            .filter(|tid| g.graph.contains(tid))
            .collect();
        let remain: Vec<Txid> = g
            .graph
            .iter()
            .map(|(t, _)| *t)
            .filter(|t| !drop_set.contains(t))
            .collect();
        let spent_ops = self.dead_chain_prevouts(&g, &remain, &drop_set)?;
        let confirmed: Vec<Txid> = drop_set.into_iter().collect();
        // A store fault still unlinks conflicts before it returns, and that
        // error drops the conflict list. Snapshot the graph and unindex the
        // diff, then fail so maintenance stays unpublished.
        let before: HashSet<Txid> = g.graph.iter().map(|(t, _)| *t).collect();
        let removed = g.remove_block_txids(&confirmed, &spent_ops);
        let gone: Vec<Txid> = before
            .into_iter()
            .filter(|t| !g.graph.contains(t))
            .collect();
        let mut unsaved = false;
        if !gone.is_empty() {
            self.mark_fee_dirty();
            unsaved = self.unindex_txids(&gone).1;
            self.note_template_update();
            self.publish_fee_floor_in(&g);
        }
        drop(g);
        if unsaved {
            self.persist_unbroadcast_drop();
        }
        removed.map(|_| gone.len()).map_err(|_| ())
    }

    #[doc(hidden)]
    #[allow(clippy::result_unit_err)] // a store fault is (); confirm-drop keeps the pool
    pub fn live_confirmed_strong(&self, live: &[Txid]) -> Result<Vec<Txid>, ()> {
        let tid_bytes: Vec<[u8; 32]> = live.iter().map(|t| t.to_byte_array()).collect();
        let hits = self
            .query
            .store()
            .get_fk_by_txid_batch(&tid_bytes)
            .map_err(|_| ())?;
        let mut to_drop = Vec::new();
        for (tid_b, row) in hits {
            let Some((fk, _)) = row else { continue };
            if self.query.store().is_confirmed_strong(fk).map_err(|_| ())? {
                to_drop.push(Txid::from_byte_array(tid_b));
            }
        }
        Ok(to_drop)
    }

    /// Chain prevouts of `remain` that no block on the tip can spend: spent on
    /// the active chain, or with no confirmed create. A reloaded child whose
    /// parent's re-admit was lost after a reorg has the second kind; Core's
    /// reload rejects it as `missing-inputs`.
    #[doc(hidden)]
    #[allow(clippy::result_unit_err)] // a store fault is (); confirm-drop keeps the pool
    pub fn dead_chain_prevouts(
        &self,
        g: &ActiveMempool,
        remain: &[Txid],
        confirmed_resident: &HashSet<Txid>,
    ) -> Result<Vec<OutPoint>, ()> {
        let (op_fk, missing) = self.chain_create_fks(g, remain, confirmed_resident)?;
        let mut fk_vouts: HashMap<Fk, Vec<u32>> = HashMap::new();
        for (op, fk) in &op_fk {
            fk_vouts.entry(*fk).or_default().push(op.vout);
        }
        let items: Vec<(Fk, Vec<u32>)> = fk_vouts
            .into_iter()
            .map(|(fk, mut v)| {
                v.sort_unstable();
                v.dedup();
                (fk, v)
            })
            .collect();
        let unspent = self
            .query
            .unspent_create_vouts_batch(&items)
            .map_err(|_| ())?;
        let mut spent_pair: HashSet<(u64, u32)> = HashSet::new();
        for ((fk, vouts), keep) in items.iter().zip(unspent.iter()) {
            let keep_set: HashSet<u32> = keep.iter().copied().collect();
            for &vout in vouts {
                if !keep_set.contains(&vout) {
                    spent_pair.insert((fk.0, vout));
                }
            }
        }
        Ok(op_fk
            .into_iter()
            .filter(|(op, fk)| spent_pair.contains(&(fk.0, op.vout)))
            .map(|(op, _)| op)
            .chain(missing)
            .collect())
    }

    /// Confirmed create of each chain prevout of `remain`, and the prevouts
    /// that have none. The txid lookup returns connected rows only. A cached
    /// create a reorg disconnected is looked up again by txid, so a parent
    /// mined again in another block still counts.
    ///
    /// A lookup miss is a missing parent only when `tx.head` holds every
    /// connected create. While its drain is behind the fence the call is a
    /// store fault, and the caller retries. After a power loss the head can
    /// miss a create that `txid.body` still holds on the connected chain;
    /// that scan returns the create, so the prevout is checked for a spend
    /// like any other.
    #[doc(hidden)]
    #[allow(clippy::result_unit_err, clippy::type_complexity)] // store fault is (); creates + missing
    pub fn chain_create_fks(
        &self,
        g: &ActiveMempool,
        remain: &[Txid],
        confirmed_resident: &HashSet<Txid>,
    ) -> Result<(HashMap<OutPoint, Fk>, Vec<OutPoint>), ()> {
        let store = self.query.store();
        let mut op_fk: HashMap<OutPoint, Fk> = HashMap::new();
        let mut need_id: Vec<[u8; 32]> = Vec::new();
        let mut cached: Vec<(OutPoint, Fk)> = Vec::new();
        for tid in remain {
            let Some(tx) = g.get_tx(tid) else { continue };
            let aux = g.vin_aux(tid);
            for (i, inp) in tx.input.iter().enumerate() {
                let op = inp.previous_output;
                // Still-unconfirmed parents are mempool dependencies, not chain
                // outputs. A parent this call already knows is confirmed is on
                // chain even while it sits in the pool, so its output may be spent.
                if g.graph.contains(&op.txid) && !confirmed_resident.contains(&op.txid) {
                    continue;
                }
                match aux.get(i).and_then(|a| a.create_fk) {
                    Some(fk) if store.is_confirmed_strong(fk).map_err(|_| ())? => {
                        cached.push((op, fk));
                    }
                    _ => need_id.push(op.txid.to_byte_array()),
                }
            }
        }
        // A cached create is the parent only while it still holds the
        // parent's txid: a power cut can lose the create, and open hands the
        // number to a later block. One page-grouped read checks them all.
        let fks: Vec<Fk> = cached.iter().map(|(_, fk)| *fk).collect();
        let ids = store.txs.txids.get_many(&fks).map_err(|_| ())?;
        for ((op, fk), id) in cached.into_iter().zip(ids) {
            if id == Some(op.txid.to_byte_array()) {
                op_fk.insert(op, fk);
            } else {
                need_id.push(op.txid.to_byte_array());
            }
        }
        if need_id.is_empty() {
            return Ok((op_fk, Vec::new()));
        }
        need_id.sort_unstable();
        need_id.dedup();
        // Both read before the head read, so they bound what it probed.
        let head_complete = self.query.head_covers_fence();
        let unsynced_from = store.head_unsynced_first_fk();
        let rows = store.get_fk_by_txid_batch(&need_id).map_err(|_| ())?;
        let mut fk_of: HashMap<[u8; 32], Fk> = HashMap::new();
        for (tid, row) in rows {
            if let Some((fk, _)) = row {
                fk_of.insert(tid, fk);
            }
        }
        let mut missing = Vec::new();
        for tid in remain {
            let Some(tx) = g.get_tx(tid) else { continue };
            for inp in &tx.input {
                let op = inp.previous_output;
                if op_fk.contains_key(&op)
                    || (g.graph.contains(&op.txid) && !confirmed_resident.contains(&op.txid))
                {
                    continue;
                }
                match fk_of.get(&op.txid.to_byte_array()) {
                    Some(&fk) => {
                        op_fk.insert(op, fk);
                    }
                    None => missing.push(op),
                }
            }
        }
        if missing.is_empty() {
            return Ok((op_fk, missing));
        }
        if !head_complete {
            return Err(());
        }
        let mut lost: Vec<[u8; 32]> = missing.iter().map(|op| op.txid.to_byte_array()).collect();
        lost.sort_unstable();
        lost.dedup();
        // No stop: the query's confirm cancel stays set once catch-up ends,
        // and a stopped scan is not a result. The read is the unsynced head
        // tail of `txid.body`, once, only when a lookup missed.
        let held: HashMap<[u8; 32], Fk> = store
            .connected_in_unsynced_head(unsynced_from, &lost, || false)
            .map_err(|_| ())?
            .into_iter()
            .collect();
        missing.retain(|op| match held.get(&op.txid.to_byte_array()) {
            Some(&fk) => {
                op_fk.insert(*op, fk);
                false
            }
            None => true,
        });
        Ok((op_fk, missing))
    }

    pub fn subscribe_announces(&self) -> broadcast::Receiver<MempoolAnnounce> {
        self.announce.subscribe()
    }

    fn build_announce_and_enqueue(
        &self,
        tx: &Transaction,
        r: &AcceptResult,
        scripthashes: Vec<[u8; 32]>,
        removed_scripthashes: Vec<[u8; 32]>,
    ) -> MempoolAnnounce {
        let outpoints = touched_outpoints(std::iter::once(tx).chain(r.replaced_txs.iter()));
        self.enqueue_inv(tx.compute_wtxid(), tx.total_size() as u32);
        MempoolAnnounce {
            txid: r.txid,
            replaced: r.replaced.clone(),
            removed_scripthashes,
            scripthashes,
            outpoints,
        }
    }

    fn emit_announce(&self, ann: MempoolAnnounce) {
        let _ = self.announce.send(ann);
        self.meter_announce.fetch_add(1, Ordering::Relaxed);
    }

    pub fn live_count(&self) -> usize {
        self.lock_read().live_count()
    }

    /// Tip confirm. A live tx, a legacy tx, and a coinbase stay connect-only.
    ///
    /// The skip gate uses this pool's current rules; block connect calls
    /// [`Self::tip_script_pres_for_rules`] with the block's own consensus
    /// rules so a stored row can never skip a check it did not pass.
    pub fn tip_script_pres(
        &self,
        txs: &[Transaction],
    ) -> (
        std::sync::Arc<[rbitcoin_query::TxPrecompute]>,
        HashSet<[u8; 32]>,
    ) {
        let required = self.lock_read().rules();
        self.tip_script_pres_for_rules(txs, required)
    }

    /// [`Self::tip_script_pres`] against the exact rules a block requires.
    /// Only entries this process verified with rules covering `required`, and
    /// not trust-kept, skip the connect script check.
    pub fn tip_script_pres_for_rules(
        &self,
        txs: &[Transaction],
        required: TxRules,
    ) -> (
        std::sync::Arc<[rbitcoin_query::TxPrecompute]>,
        HashSet<[u8; 32]>,
    ) {
        if self.lock_read().live_count() == 0 {
            return rbitcoin_query::pres_for_tip(txs, true, |_| false);
        }
        let connects: Vec<_> = txs
            .iter()
            .map(|tx| rbitcoin_query::TxPrecompute::from_tx_connect(tx).into_connect())
            .collect();
        let skip = {
            let g = self.lock_read();
            connects
                .iter()
                .filter(|p| {
                    let id = Txid::from_byte_array(p.txid);
                    g.graph.get(&id).is_some_and(|e| {
                        e.wtxid.to_byte_array() == p.wtxid
                            && !g.trust_kept.contains(&id)
                            && e.checked.is_some_and(|checked| checked.covers(&required))
                    })
                })
                .map(|p| p.txid)
                .collect::<HashSet<_>>()
        };
        let v: Vec<_> = txs
            .iter()
            .zip(connects)
            .map(|(tx, c)| {
                let live = skip.contains(&c.txid);
                rbitcoin_consensus::tx_precompute::tip_precompute(tx, c, live)
            })
            .collect();
        (std::sync::Arc::from(v), skip)
    }

    pub fn generation(&self) -> u64 {
        self.lock_read().generation()
    }

    pub fn flush(&self) -> Result<(), String> {
        self.persist_private_broadcast();
        self.lock_write()
            .flush()
            .map_err(|e| format!("mempool flush: {e}"))
    }

    /// Time-based sidecar persist (5 s), which fsyncs under the write lock.
    /// No-op when clean or too soon.
    pub fn persist_due(&self) -> Result<(), String> {
        self.persist_private_broadcast();
        self.lock_write()
            .persist_due()
            .map_err(|e| format!("mempool persist: {e}"))
    }

    pub fn contains(&self, txid: &Txid) -> bool {
        self.lock_read().graph.contains(txid)
    }

    /// The node has this tx: live graph, recent-confirmed ring, or Class A
    /// at tip. Not the orphanage, which can hold any witness of a txid (Core
    /// `AlreadyHaveTx` never asks it by txid). Busy write → `false`.
    pub fn try_contains(&self, txid: &Txid) -> bool {
        if self
            .inner
            .try_read()
            .ok()
            .is_some_and(|g| g.graph.contains(txid))
        {
            return true;
        }
        if self
            .recent_confirmed
            .try_lock()
            .ok()
            .is_some_and(|r| r.contains_txid(txid))
        {
            return true;
        }
        let confirmed = self
            .query
            .tx_fk_by_txid_tip(&txid.to_byte_array())
            .ok()
            .flatten()
            .is_some();
        #[cfg(debug_assertions)]
        {
            let hook = self
                .after_tip_txid_read
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(hook) = hook {
                hook();
            }
        }
        confirmed
    }

    /// Run `hook` once right after copying raw verbose mempool rows and
    /// releasing `inner`, before computing cluster stats and row totals.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn set_after_verbose_copy(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .after_verbose_copy
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Box::new(hook));
    }

    #[cfg(debug_assertions)]
    fn fire_after_verbose_copy(&self) {
        let hook = self
            .after_verbose_copy
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(h) = hook {
            h();
        }
    }

    /// Run `hook` once, right after the next store read in
    /// [`Self::try_contains`].
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn set_after_tip_txid_read(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .after_tip_txid_read
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Box::new(hook));
    }

    #[cfg(debug_assertions)]
    pub(crate) fn run_between_relay_reads(&self) {
        let hook = self.between_relay_reads.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    /// Runs `hook` once, after the next `mempool` reply has collected its rows
    /// between the two reads of the next unannounced `getdata`, or before the
    /// next startup recheck reads its inputs.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn set_between_relay_reads(&self, hook: impl FnOnce() + Send + 'static) {
        *self.between_relay_reads.lock().unwrap() = Some(Box::new(hook));
    }

    /// Run `hook` once on the thread that next verifies `txid`'s scripts,
    /// right before that check.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn set_before_scripts(&self, txid: Txid, hook: impl FnOnce() + Send + 'static) {
        *self
            .before_scripts
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some((txid, Box::new(hook)));
    }

    /// Runs the hook [`Self::set_before_scripts`] installed for `txid`, once.
    fn run_before_scripts(&self, txid: &Txid) {
        #[cfg(debug_assertions)]
        {
            let hook = {
                let mut slot = self
                    .before_scripts
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                match slot.take() {
                    Some((id, hook)) if id == *txid => Some(hook),
                    other => {
                        *slot = other;
                        None
                    }
                }
            };
            if let Some(hook) = hook {
                hook();
            }
        }
        #[cfg(not(debug_assertions))]
        let _ = txid;
    }

    pub fn get_tx(&self, txid: &Txid) -> Option<Transaction> {
        self.lock_read().get_tx(txid).cloned()
    }

    /// One live output. The read lock covers that output's clone and then
    /// drops. A fee look must not copy the rest of the parent.
    pub(crate) fn live_output(&self, op: &OutPoint) -> Option<TxOut> {
        self.lock_read()
            .get_tx(&op.txid)
            .and_then(|tx| tx.output.get(op.vout as usize).cloned())
    }

    /// The isolated loop's read. A held write is one lagged lap, then this
    /// waits. A successful `try_read` keeps that guard: dropping it and
    /// calling [`Self::get_tx`] lets a writer arrive in the gap and block
    /// the wait with no lap.
    #[doc(hidden)]
    pub fn isolated_tx_to_send(&self, txid: &Txid) -> IsolatedTake {
        self.inner.check_order();
        let tx = {
            let guard = match self.inner.try_read() {
                Ok(guard) => guard,
                Err(_) => {
                    self.note_isolated_lap(IsolatedLap::Lagged);
                    self.lock_read()
                }
            };
            guard.get_tx(txid).cloned()
        };
        let Some(tx) = tx else {
            return IsolatedTake::Gone;
        };
        let in_block = self
            .query
            .tx_fk_by_txid_tip(&txid.to_byte_array())
            .map_or(true, |fk| fk.is_some());
        if in_block {
            if let Some(turn) = self.isolated_turn(txid) {
                self.finish_isolated(txid, turn, 0);
            }
            return IsolatedTake::InBlock;
        }
        IsolatedTake::Send(tx)
    }

    /// Never parks. `None` is an absent tx or a pool write in progress, so
    /// only a best-effort caller may use it. A `getdata` asks
    /// `take_servable_tx_or_busy`.
    pub fn try_get_tx(&self, txid: &Txid) -> Option<Transaction> {
        self.inner
            .try_read()
            .ok()
            .and_then(|g| g.get_tx(txid).cloned())
    }

    /// Look up a live mempool tx by wtxid (BIP339 / compact v2).
    pub fn get_tx_by_wtxid(&self, wtxid: &Wtxid) -> Option<Transaction> {
        let g = self.lock_read();
        let txid = g.graph.txid_for_wtxid(wtxid)?;
        g.get_tx(&txid).cloned()
    }

    /// Txid and wtxid of the live tx a `getdata` item names, from the pool
    /// entry: no body is copied or hashed. `None` is a pool write in progress
    /// on a Tokio worker: ask again from the blocking pool. `Some(None)` is a
    /// tx the pool does not hold.
    pub(crate) fn pool_ids_or_busy(&self, item: &Inventory) -> Option<Option<(Txid, Wtxid)>> {
        let g = self.read_or_contended()?;
        let txid = match item {
            Inventory::WTx(wtxid) => g.graph.txid_for_wtxid(wtxid),
            Inventory::Transaction(txid) | Inventory::WitnessTransaction(txid) => Some(*txid),
            _ => None,
        };
        Some(txid.and_then(|txid| Some((txid, g.graph.get(&txid)?.wtxid))))
    }

    /// A copy of the live tx with this wtxid, clearing its unbroadcast mark in
    /// memory under the same pool read lock so a `GETDATA` cannot race ahead
    /// of the commit-time mark. Returns `((tx, cleared))`; when `cleared` is
    /// `true`, the caller persists off the reactor with
    /// [`Self::persist_unbroadcast`].
    #[doc(hidden)]
    pub fn take_servable_tx_or_busy(&self, wtxid: &Wtxid) -> Option<Option<(Transaction, bool)>> {
        let g = self.read_or_contended()?;
        let txid = g.graph.txid_for_wtxid(wtxid);
        Some(txid.and_then(|txid| {
            let tx = g.get_tx(&txid)?.clone();
            let cleared = self.unbroadcast.lock().unwrap().live.remove(&txid);
            Some((tx, cleared))
        }))
    }

    /// True if a live mempool entry has this wtxid (BIP339 inv filter).
    pub fn contains_wtxid(&self, wtxid: &Wtxid) -> bool {
        self.lock_read().graph.contains_wtxid(wtxid)
    }

    fn try_txid_for_wtxid(&self, wtxid: &Wtxid) -> Option<Txid> {
        self.inner.try_read().ok()?.graph.txid_for_wtxid(wtxid)
    }

    pub fn try_contains_wtxid(&self, wtxid: &Wtxid) -> bool {
        if self
            .inner
            .try_read()
            .ok()
            .is_some_and(|g| g.graph.contains_wtxid(wtxid) || g.orphanage.contains_wtxid(wtxid))
        {
            return true;
        }
        self.recent_confirmed
            .try_lock()
            .ok()
            .is_some_and(|r| r.contains_wtxid(wtxid))
    }

    /// Remember confirmed bodies for INV AlreadyHave (txid + wtxid).
    pub fn note_recent_confirmed(&self, txs: &[Transaction]) {
        self.clear_recent_rejects();
        if let Ok(mut r) = self.recent_confirmed.lock() {
            r.note_block(txs);
        }
    }

    pub fn clear_recent_rejects(&self) {
        self.recent_rejects
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.recent_rejects_reconsiderable
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    pub fn clear_recent_confirmed(&self) {
        if let Ok(mut r) = self.recent_confirmed.lock() {
            r.clear();
        }
    }

    #[doc(hidden)]
    pub fn note_recent_reject(&self, wtxid: Wtxid) {
        let Ok(mut g) = self.recent_rejects.lock() else {
            return;
        };
        g.insert(&wtxid);
    }

    /// Session TX filter: never parks. Busy lock → `false` (re-ATMP).
    pub fn try_recent_reject(&self, wtxid: &Wtxid) -> bool {
        self.recent_rejects
            .try_lock()
            .ok()
            .is_some_and(|g| g.contains(wtxid))
    }

    /// Core keys `m_lazy_recent_rejects` by txid as well as wtxid. A txid is
    /// held in the same set: it equals the wtxid of a tx with no witness.
    #[doc(hidden)]
    pub fn note_recent_reject_txid(&self, txid: Txid) {
        self.note_recent_reject(Wtxid::from_byte_array(txid.to_byte_array()));
    }

    /// [`Self::try_recent_reject`] for a txid.
    pub fn try_recent_reject_txid(&self, txid: &Txid) -> bool {
        self.try_recent_reject(&Wtxid::from_byte_array(txid.to_byte_array()))
    }

    #[doc(hidden)]
    pub fn note_reconsiderable_reject(&self, wtxid: Wtxid) {
        self.recent_rejects_reconsiderable
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(&wtxid);
    }

    pub fn try_reconsiderable_reject(&self, wtxid: &Wtxid) -> bool {
        self.recent_rejects_reconsiderable
            .try_lock()
            .ok()
            .is_some_and(|g| g.contains(wtxid))
    }

    fn try_reconsiderable_reject_txid(&self, txid: &Txid) -> bool {
        self.try_reconsiderable_reject(&Wtxid::from_byte_array(txid.to_byte_array()))
    }

    fn is_recent_reject(&self, wtxid: &Wtxid) -> bool {
        self.recent_rejects
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(wtxid)
    }

    pub(crate) fn is_recent_reject_txid(&self, txid: &Txid) -> bool {
        self.is_recent_reject(&Wtxid::from_byte_array(txid.to_byte_array()))
    }

    fn is_reconsiderable_reject(&self, wtxid: &Wtxid) -> bool {
        self.recent_rejects_reconsiderable
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(wtxid)
    }

    pub(crate) fn is_reconsiderable_reject_txid(&self, txid: &Txid) -> bool {
        self.is_reconsiderable_reject(&Wtxid::from_byte_array(txid.to_byte_array()))
    }

    /// Core `MempoolRejectedTx` (`fRejectedParents`): returns a parent txid
    /// that disqualifies this orphan from parking/refetch — either any parent
    /// in hard `recent_rejects`, or the second missing parent in
    /// `recent_rejects_reconsiderable` (since 1p1c can only rescue one).
    /// Skips any parent that has since entered the live mempool (Core's
    /// `!m_mempool.exists(parent_txid)`).
    #[doc(hidden)]
    pub fn rejected_orphan_parent(&self, missing: &BTreeSet<Txid>) -> Option<Txid> {
        let still_missing: Vec<Txid> = {
            let g = self.lock_read();
            missing
                .iter()
                .copied()
                .filter(|p| !g.graph.contains(p))
                .collect()
        };
        let mut reconsiderable = 0usize;
        for parent in still_missing {
            if self.is_recent_reject_txid(&parent) {
                return Some(parent);
            }
            if self.is_reconsiderable_reject_txid(&parent) {
                reconsiderable += 1;
                if reconsiderable > 1 {
                    return Some(parent);
                }
            }
        }
        None
    }

    /// Confirmed tip snapshot for mempool structural checks (height + BIP113 MTP).
    #[doc(hidden)]
    pub fn chain_tip_ctx(&self) -> ChainTipCtx {
        self.chain_tip_snapshot().1
    }

    fn tip_height_and_fk(&self) -> (u32, Option<Fk>) {
        let Some(h) = self.query.tip_height() else {
            return (0, None);
        };
        let fk = self.query.store().confirmed.get(h).ok().flatten();
        (h.0, fk)
    }

    fn chain_tip_snapshot(&self) -> (Option<Fk>, ChainTipCtx) {
        use rbitcoin_query::median_time_past;
        let (height, fk) = self.tip_height_and_fk();
        if let Some(fk) = fk {
            if let Ok(c) = self.tip_ctx.lock() {
                if let Some((cached_fk, ctx)) = *c {
                    if cached_fk == fk && ctx.height == height {
                        return (Some(fk), ctx);
                    }
                }
            }
        }
        let mtp = if height == 0 {
            Some(0)
        } else {
            self.meter_tip_mtp.fetch_add(1, Ordering::Relaxed);
            median_time_past(self.query.as_ref(), Height(height)).ok()
        };
        let ctx = ChainTipCtx {
            height,
            mtp: mtp.unwrap_or(0),
        };
        if mtp.is_some() && self.tip_height_and_fk() == (height, fk) {
            if let Some(fk) = fk {
                if let Ok(mut c) = self.tip_ctx.lock() {
                    *c = Some((fk, ctx));
                }
            }
        }
        (fk, ctx)
    }

    /// Remember the live session that is the trusted peer. `None` clears it.
    pub fn set_trusted_session(&self, id: Option<u64>) {
        self.trusted_session
            .store(id.unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    fn tx_from_trusted(&self, from: Option<u64>) -> bool {
        let Some(id) = from else {
            return false;
        };
        id != u64::MAX && id == self.trusted_session.load(Ordering::Relaxed)
    }

    /// Hand each local tx still in the pool to the isolated broadcast loop.
    ///
    /// Runs once per submit, after its last trim: a member that trim drops
    /// was already published, and must not reach the wire.
    fn kick_isolated_if_live(&self, txids: &[Txid]) {
        for txid in txids {
            if self.contains(txid) {
                self.kick_isolated(txid);
            }
        }
    }

    /// Bring [`PRIVATE_BROADCAST_FILE`] up to date, so a restart keeps a
    /// local tx off standing peers until its private broadcast ends. An admit
    /// calls this under the pool write lock that committed the tx, so no later
    /// pool write reaches the disk before the list names it. A tx that ends or
    /// leaves is dropped at the next [`Self::persist_due`]: until then a
    /// restart only repeats its broadcast.
    fn persist_private_broadcast(&self) {
        if !self.isolated_broadcast() {
            return;
        }
        let mut saved = self.private_saved.lock().unwrap();
        let now: HashSet<Txid> = {
            let origin = self.local_origin.lock().unwrap();
            if origin.txs.len() == saved.len() && saved.iter().all(|t| origin.txs.contains_key(t)) {
                return;
            }
            origin.txs.keys().copied().collect()
        };
        match persist_txid_file(&self.dir, PRIVATE_BROADCAST_FILE, &now) {
            Ok(()) => *saved = now,
            Err(e) => rbitcoin_log::warn!(
                "private broadcast list not saved, a restart would announce these txs to peers: {e}"
            ),
        }
    }

    /// Runs under the write lock that commits `result`. A tx a peer relayed
    /// erases the parked copy of the same wtxid, as Core's `MempoolAcceptedTx`
    /// on the peer path. A local admit is marked local. Neither it nor an
    /// admit with no peer (a `testmempoolaccept` member, a `mempool.dat`
    /// load) touches the orphanage, as in Core.
    #[must_use]
    fn note_committed(
        &self,
        g: &mut ActiveMempool,
        tx: &Transaction,
        origin: TxOrigin,
        mark: AdmitUnbroadcast,
        result: &Result<AcceptResult, AcceptError>,
    ) -> UnbroadcastDirty {
        self.note_committed_inner(g, tx, origin, mark, result, true)
    }

    #[must_use]
    fn note_committed_inner(
        &self,
        g: &mut ActiveMempool,
        tx: &Transaction,
        origin: TxOrigin,
        mark: AdmitUnbroadcast,
        result: &Result<AcceptResult, AcceptError>,
        remove_orphan: bool,
    ) -> UnbroadcastDirty {
        let Ok(r) = result else {
            return UnbroadcastDirty::default();
        };
        match origin {
            TxOrigin::Local => {
                self.local_origin.lock().unwrap().mark(r.txid);
                self.persist_private_broadcast();
            }
            TxOrigin::Relay(peer) => {
                // A row here is from a local admit that left the pool.
                self.local_origin.lock().unwrap().forget(&r.txid);
                if peer.is_some() && remove_orphan {
                    let wtxid = tx.compute_wtxid();
                    if !g.orphanage.is_in_flight(&wtxid) {
                        g.orphanage.remove_wtxid(&wtxid);
                    }
                }
            }
        }
        if !matches!(origin, TxOrigin::Relay(Some(_))) {
            self.core_reports.note_taken(r.txid, self.steady_now_secs());
        }
        let mut u = self.unbroadcast.lock().unwrap();
        match mark {
            AdmitUnbroadcast::Record => UnbroadcastDirty {
                added: u.live.insert(r.txid),
                dropped: false,
            },
            AdmitUnbroadcast::Skip => {
                let dropped = u.live.remove(&r.txid);
                if dropped {
                    rbitcoin_log::info!("{}", Self::unbroadcast_removed_log(&r.txid));
                }
                UnbroadcastDirty {
                    added: false,
                    dropped,
                }
            }
        }
    }

    fn pair_parent_spec() -> AdmitSpec {
        AdmitSpec {
            report_orphans: false,
            fee_delta: rbitcoin_mempool::IncomingDelta::FromSnapshot,
            time_prepare_lock: false,
            min_relay: Some(0),
            waive: false,
            sibling_eviction: rbitcoin_mempool::SiblingEviction::Off,
            replacement: rbitcoin_mempool::Replacement::Priced,
        }
    }

    fn pair_child_spec(floor: u64) -> AdmitSpec {
        AdmitSpec {
            report_orphans: false,
            fee_delta: rbitcoin_mempool::IncomingDelta::FromSnapshot,
            time_prepare_lock: false,
            min_relay: Some(floor),
            waive: false,
            sibling_eviction: rbitcoin_mempool::SiblingEviction::Off,
            replacement: rbitcoin_mempool::Replacement::Priced,
        }
    }

    /// Prepare under the read lock. Scripts are the caller's next step.
    #[doc(hidden)]
    pub fn prepare_admit_only(
        &self,
        tx: &Transaction,
        utxo: &impl rbitcoin_mempool::UtxoProvider,
        spec: AdmitSpec,
        tested: Option<Arc<rbitcoin_mempool::TestedMembers>>,
        stages: &mut rbitcoin_mempool::AcceptStageUs,
        lock_us: &mut u64,
    ) -> Result<rbitcoin_mempool::PreparedAdmit, AcceptError> {
        self.prepare_admit_only_scoped(tx, utxo, spec, tested, None, stages, lock_us)
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_admit_only_scoped(
        &self,
        tx: &Transaction,
        utxo: &impl rbitcoin_mempool::UtxoProvider,
        spec: AdmitSpec,
        tested: Option<Arc<rbitcoin_mempool::TestedMembers>>,
        package: Option<Arc<PackageMembers>>,
        stages: &mut rbitcoin_mempool::AcceptStageUs,
        lock_us: &mut u64,
    ) -> Result<rbitcoin_mempool::PreparedAdmit, AcceptError> {
        let tip = self.chain_tip_ctx();
        let deltas = self.snapshot_fee_deltas();
        let t_prep = Instant::now();
        let prep = {
            let g = self.lock_read();
            g.prepare_admit_with_deltas_scoped(
                tx,
                utxo,
                tip,
                PrepareOpts {
                    fee_delta: 0,
                    report_orphans: spec.report_orphans,
                    min_relay: spec.min_relay,
                    waive: spec.waive,
                    sibling_eviction: spec.sibling_eviction,
                    tested,
                    replacement: spec.replacement,
                },
                spec.fee_delta,
                &deltas,
                package,
            )
        };
        if spec.time_prepare_lock {
            *lock_us = lock_us.saturating_add(t_prep.elapsed().as_micros() as u64);
        }
        match prep {
            Ok(p) => {
                stages.utxo_us = stages.utxo_us.saturating_add(p.utxo_us);
                Ok(p)
            }
            Err(e) => Err(e),
        }
    }

    /// Record script time and a warn-and-apply waiver. A hard failure stays an error.
    ///
    /// A waived failure counts the script time twice: once before the waiver
    /// check and once after.
    #[doc(hidden)]
    pub fn apply_script_admit(
        tx: &Transaction,
        mut prep: rbitcoin_mempool::PreparedAdmit,
        verified: Result<(), rbitcoin_consensus::ConsensusError>,
        script_us: u64,
        spec: &AdmitSpec,
        stages: &mut rbitcoin_mempool::AcceptStageUs,
    ) -> Result<rbitcoin_mempool::PreparedAdmit, AcceptError> {
        if let Err(e) = verified {
            stages.script_us = stages.script_us.saturating_add(script_us);
            if let Some(policy) = unconfirmed_script_policy(&e) {
                return Err(AcceptError::Policy(policy));
            }
            let err = AcceptError::script(tx, &prep.prevouts, &e);
            let reason = err.mempool_reject_reason();
            if spec.waive && rbitcoin_consensus::reason_is_warn_and_apply(&reason) {
                prep.trust_warn.get_or_insert_with(Vec::new).push(reason);
            } else {
                return Err(err);
            }
        }
        stages.script_us = stages.script_us.saturating_add(script_us);
        Ok(prep)
    }

    /// Prepare under read lock; scripts off-lock. Parking is the caller's job.
    ///
    /// Sync callers (`import_tx`, `staged_reorg_admit`) block in
    /// [`rbitcoin_consensus::verify_tx_scripts_unconfirmed`].
    /// The async admit awaits [`rbitcoin_consensus::verify_tx_scripts_rules_cpu`].
    fn admit_staged(
        &self,
        tx: &Transaction,
        utxo: &impl rbitcoin_mempool::UtxoProvider,
        spec: AdmitSpec,
        tested: Option<Arc<rbitcoin_mempool::TestedMembers>>,
        stages: &mut rbitcoin_mempool::AcceptStageUs,
        lock_us: &mut u64,
    ) -> Result<rbitcoin_mempool::PreparedAdmit, AcceptError> {
        let prep = self.prepare_admit_only(tx, utxo, spec, tested, stages, lock_us)?;
        self.run_before_scripts(&prep.txid);
        let t_script = Instant::now();
        let verified = rbitcoin_consensus::verify_tx_scripts_rules(
            prep.prevouts.clone(),
            tx.clone(),
            prep.rules,
        );
        let script_us = t_script.elapsed().as_micros() as u64;
        Self::apply_script_admit(tx, prep, verified, script_us, &spec, stages)
    }

    /// Sample confirmed coins and the matching tip off the write lock.
    ///
    /// Sets `utxo.note_spender(tx)` so BIP68 time-locks resolve `create_mtp`
    /// on both the sampled path and the locked fallback. The read stays off
    /// the write lock when the UTXO view stamp, tip, and creator set stay
    /// unchanged.
    fn sample_chain_coins(&self, tx: &Transaction, utxo: &impl UtxoProvider) -> SampledCoins {
        self.sample_chain_coins_after(tx, utxo, &[])
    }

    /// Like [`Self::sample_chain_coins`], treating outputs of `batch_parents`
    /// (earlier members of the same atomic batch commit) as expected pool
    /// creators so child members stay off the store under `inner.write()`.
    fn sample_chain_coins_after(
        &self,
        tx: &Transaction,
        utxo: &impl UtxoProvider,
        batch_parents: &[Txid],
    ) -> SampledCoins {
        utxo.note_spender(tx);
        // Snapshot before the mempool read: lock order is fee_deltas then inner.
        let fee_deltas = self.snapshot_fee_deltas();
        let Some(stamp) = utxo.utxo_view_stamp() else {
            return SampledCoins::stale(fee_deltas);
        };
        let creators: Vec<bool> = {
            let g = self.lock_read();
            tx.input
                .iter()
                .map(|inp| {
                    g.graph.creator(&inp.previous_output).is_some()
                        || batch_parents.contains(&inp.previous_output.txid)
                })
                .collect()
        };
        let coins = tx
            .input
            .iter()
            .zip(&creators)
            .map(|(inp, had_creator)| {
                if *had_creator {
                    None
                } else {
                    utxo.get_coin(&inp.previous_output)
                }
            })
            .collect();
        let (tip_fk, tip) = self.chain_tip_snapshot();
        SampledCoins {
            stamp: Some(stamp),
            tip_fk,
            tip,
            creators,
            coins,
            fee_deltas,
        }
    }

    fn sampled_coins_fresh(
        &self,
        g: &ActiveMempool,
        tx: &Transaction,
        utxo: &impl UtxoProvider,
        sample: &SampledCoins,
    ) -> bool {
        let Some(stamp) = sample.stamp else {
            return false;
        };
        if utxo.utxo_view_stamp() != Some(stamp) {
            return false;
        }
        if self.tip_height_and_fk() != (sample.tip.height, sample.tip_fk) {
            return false;
        }
        tx.input
            .iter()
            .zip(&sample.creators)
            .all(|(inp, had)| g.graph.creator(&inp.previous_output).is_some() == *had)
    }

    fn update_chain_coins(
        tx: &Transaction,
        prep: &mut rbitcoin_mempool::PreparedAdmit,
        mut resolve: impl FnMut(usize, OutPoint) -> RecheckedInput,
    ) -> Result<(), AcceptError> {
        for (i, ((inp, slot), prev)) in tx
            .input
            .iter()
            .zip(&mut prep.chain_coins)
            .zip(&mut prep.prevouts)
            .enumerate()
        {
            let op = inp.previous_output;
            match resolve(i, op) {
                RecheckedInput::MempoolParent => *slot = None,
                RecheckedInput::ChainCoin(coin) => {
                    *prev = coin.txout.clone();
                    *slot = Some(coin);
                }
                RecheckedInput::Missing => return Err(AcceptError::MissingPrevout(op)),
            }
        }
        Ok(())
    }

    fn apply_sampled_coins(
        tx: &Transaction,
        prep: &mut rbitcoin_mempool::PreparedAdmit,
        sample: &SampledCoins,
    ) -> Result<(), AcceptError> {
        Self::update_chain_coins(tx, prep, |i, _| {
            if sample.creators.get(i).copied().unwrap_or(false) {
                RecheckedInput::MempoolParent
            } else {
                match sample.coins.get(i).and_then(|c| c.clone()) {
                    Some(coin) => RecheckedInput::ChainCoin(coin),
                    None => RecheckedInput::Missing,
                }
            }
        })
    }

    fn recheck_chain_coins(
        g: &ActiveMempool,
        tx: &Transaction,
        prep: &mut rbitcoin_mempool::PreparedAdmit,
        utxo: &impl UtxoProvider,
    ) -> Result<(), AcceptError> {
        Self::update_chain_coins(tx, prep, |_, op| {
            if g.graph.creator(&op).is_some() {
                RecheckedInput::MempoolParent
            } else {
                match utxo.get_coin(&op) {
                    Some(coin) => RecheckedInput::ChainCoin(coin),
                    None => RecheckedInput::Missing,
                }
            }
        })
    }

    fn recheck_before_commit(
        &self,
        g: &ActiveMempool,
        tx: &Transaction,
        mut prep: rbitcoin_mempool::PreparedAdmit,
        utxo: &impl UtxoProvider,
        sample: &SampledCoins,
    ) -> Result<(rbitcoin_mempool::PreparedAdmit, Vec<TxOut>), AcceptError> {
        let tip = if self.sampled_coins_fresh(g, tx, utxo, sample) {
            Self::apply_sampled_coins(tx, &mut prep, sample)?;
            sample.tip
        } else {
            Self::recheck_chain_coins(g, tx, &mut prep, utxo)?;
            self.chain_tip_ctx()
        };
        prep.recheck_structural(tx, tip)?;
        let prevouts = prep.prevouts.clone();
        Ok((prep, prevouts))
    }

    /// Recheck coins and tip-dependent structural rules, then commit. A miss
    /// does not take the previous admit's eviction list: that admit already
    /// published it.
    ///
    /// `body` is the copy the pool keeps. Callers build it before taking
    /// the write lock `g` comes from.
    fn commit_rechecked(
        &self,
        g: &mut ActiveMempool,
        body: Arc<Transaction>,
        mut prep: rbitcoin_mempool::PreparedAdmit,
        utxo: &impl UtxoProvider,
        trim: CommitTrim,
        sample: &SampledCoins,
    ) -> CommitOutcome {
        let tx: &Transaction = &body;
        let defer_trim = match trim {
            CommitTrim::Immediate => false,
            CommitTrim::Defer { accept_secs } => {
                prep.keep_accept_secs.get_or_insert(accept_secs);
                true
            }
        };
        let (prep, prevouts) = match self.recheck_before_commit(g, tx, prep, utxo, sample) {
            Ok(ok) => ok,
            Err(e) => return CommitOutcome::err(e),
        };
        let result = if defer_trim {
            g.commit_after_script_defer_trim(body, prep, &sample.fee_deltas)
        } else {
            g.commit_after_script_with_deltas(body, prep, &sample.fee_deltas)
        };
        let (failed_evict, undone) = if result.is_err() {
            (g.take_failed_evictions(), g.take_undone_replacements())
        } else {
            (Vec::new(), Vec::new())
        };
        CommitOutcome {
            result,
            failed_evict,
            undone,
            prevouts,
        }
    }

    fn commit_rechecked_batch(
        &self,
        g: &mut ActiveMempool,
        body: Arc<Transaction>,
        mut prep: rbitcoin_mempool::PreparedAdmit,
        utxo: &impl UtxoProvider,
        accept_secs: u64,
        sample: &SampledCoins,
    ) -> (CommitOutcome, Vec<rbitcoin_mempool::UnlinkedVictim>) {
        let tx: &Transaction = &body;
        prep.tested = None;
        prep.keep_accept_secs.get_or_insert(accept_secs);
        let (prep, prevouts) = match self.recheck_before_commit(g, tx, prep, utxo, sample) {
            Ok(ok) => ok,
            Err(e) => return (CommitOutcome::err(e), Vec::new()),
        };
        match g.commit_after_script_batch(body, prep, &sample.fee_deltas) {
            Ok((r, victims)) => (
                CommitOutcome {
                    result: Ok(r),
                    failed_evict: Vec::new(),
                    undone: Vec::new(),
                    prevouts,
                },
                victims,
            ),
            Err(e) => (
                CommitOutcome {
                    result: Err(e),
                    failed_evict: g.take_failed_evictions(),
                    undone: g.take_undone_replacements(),
                    prevouts,
                },
                Vec::new(),
            ),
        }
    }

    /// Core `LoadMempool` admit of one `mempool.dat` entry: the relay admit,
    /// with no orphan parking or 1p1c, stamped at `accept_secs`.
    pub fn import_tx(
        self: &Arc<Self>,
        tx: &Transaction,
        accept_secs: u64,
    ) -> Result<AcceptResult, AcceptError> {
        self.import_tx_inner(tx, accept_secs, AdmitUnbroadcast::Skip)
    }

    fn import_tx_inner(
        self: &Arc<Self>,
        tx: &Transaction,
        accept_secs: u64,
        mark: AdmitUnbroadcast,
    ) -> Result<AcceptResult, AcceptError> {
        crate::reactor::assert_not_reactor("mempool import");
        let utxo = self.utxo_provider();
        let t0 = Instant::now();
        let mut stages = rbitcoin_mempool::AcceptStageUs::default();
        let mut lock_us = 0u64;
        let spec = AdmitSpec {
            report_orphans: false,
            fee_delta: rbitcoin_mempool::IncomingDelta::FromSnapshot,
            time_prepare_lock: false,
            min_relay: None,
            waive: false,
            sibling_eviction: rbitcoin_mempool::SiblingEviction::On,
            replacement: rbitcoin_mempool::Replacement::Priced,
        };
        let mut prep = match self.admit_staged(tx, &utxo, spec, None, &mut stages, &mut lock_us) {
            Ok(p) => p,
            Err(e) => {
                self.note_if_accept_failure(tx, &e, TxOrigin::Relay(None));
                self.meter_accept_stages(lock_us, stages);
                return self.finish_accept_err(t0.elapsed().as_micros() as u64, e);
            }
        };
        prep.keep_accept_secs = Some(accept_secs);
        let (committed, us, dirty, chunk_fees) = self.commit_sampled_inner(
            tx,
            prep,
            &utxo,
            TxOrigin::Relay(None),
            mark,
            CommitTrim::Immediate,
            stages,
            lock_us,
            t0,
        );
        dirty.persist_in(self);
        self.note_fee_flow_rates(&chunk_fees);
        match committed.result {
            Ok(r) => {
                self.meter_accept_wall(us, true);
                self.promote_orphans_blocking(&[r.txid]);
                let _ = self.expire_stale();
                Ok(r)
            }
            Err(e) => {
                self.restore_replaced_blocking(committed.undone);
                self.publish_fee_floor();
                self.finish_accept_err(us, e)
            }
        }
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn commit_sampled_inner(
        &self,
        tx: &Transaction,
        prep: rbitcoin_mempool::PreparedAdmit,
        utxo: &impl rbitcoin_mempool::UtxoProvider,
        origin: TxOrigin,
        mark: AdmitUnbroadcast,
        trim: CommitTrim,
        mut stages: rbitcoin_mempool::AcceptStageUs,
        mut lock_us: u64,
        t0: Instant,
    ) -> (CommitOutcome, u64, UnbroadcastDirty, Vec<(u64, u64)>) {
        let sample = self.sample_chain_coins(tx, utxo);
        let body = Arc::new(tx.clone());
        let (committed, dirty, chunk_fees, ann) = {
            let t_lock = Instant::now();
            let mut g = self.lock_write();
            g.last_accept_stages = stages;
            let committed = self.commit_rechecked(&mut g, body, prep, utxo, trim, &sample);
            let mut dirty = self.note_committed(&mut g, tx, origin, mark, &committed.result);
            let mut chunk_fees = Vec::new();
            let mut ann = None;
            match &committed.result {
                Ok(r) => {
                    let (unsaved, built) =
                        self.publish_in_lock(&g, tx, r, &committed.prevouts, &[]);
                    dirty.dropped |= unsaved;
                    ann = Some(built);
                    chunk_fees = Self::chunk_fees_in(&g, std::slice::from_ref(&r.txid));
                    self.publish_fee_floor_in(&g);
                }
                Err(_) if !committed.failed_evict.is_empty() => {
                    dirty.dropped |= self.unindex_txids(&committed.failed_evict).1;
                    self.note_template_update();
                    self.publish_fee_floor_in(&g);
                }
                Err(_) => {}
            }
            stages = g.last_accept_stages;
            lock_us = lock_us.saturating_add(t_lock.elapsed().as_micros() as u64);
            (committed, dirty, chunk_fees, ann)
        };
        if let Some(ann) = ann {
            self.emit_announce(ann);
        }
        let us = t0.elapsed().as_micros() as u64;
        self.meter_accept_stages(lock_us, stages);
        (committed, us, dirty, chunk_fees)
    }

    /// Claim orphans waiting on `parents` under one write lock. Outside a
    /// template hold promote them synchronously; inside one queue them for
    /// the outer [`TemplateHold`] drop so no admission runs while
    /// `template_prev` is owned.
    fn promote_orphans_blocking(self: &Arc<Self>, parents: &[Txid]) {
        if parents.is_empty() || self.orphan_count() == 0 {
            return;
        }
        let mut batches = Vec::new();
        {
            let mut g = self.lock_write();
            for &id in parents {
                let kids = g.claim_orphan_children(id);
                if !kids.is_empty() {
                    let claims = ClaimGuard::new(self, &kids);
                    batches.push(ClaimedOrphans { kids, claims });
                }
            }
        }
        if batches.is_empty() {
            return;
        }
        if self.template_held_here() {
            self.lock_deferred_admits().orphans.extend(batches);
            return;
        }
        self.promote_orphan_batches_blocking(batches);
    }

    /// This thread has a [`TemplateHold`] of this hub.
    fn template_held_here(self: &Arc<Self>) -> bool {
        TEMPLATE_HOLD_DEPTH.with(|depth| depth.get() > 0)
            && TEMPLATE_HOLD_HUB.with(|hub| hub.get() == Arc::as_ptr(self) as usize)
    }

    fn lock_deferred_admits(&self) -> std::sync::MutexGuard<'_, DeferredAdmits> {
        self.deferred_admits
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn take_deferred_admits(&self) -> DeferredAdmits {
        std::mem::take(&mut *self.lock_deferred_admits())
    }

    fn promote_orphan_batches_blocking(self: &Arc<Self>, batches: Vec<ClaimedOrphans>) {
        if batches.is_empty() {
            return;
        }
        let hub = Arc::clone(self);
        run_mempool_sync(async move {
            for batch in batches {
                hub.promote_batch_with_notes(batch).await;
            }
        });
    }

    /// Admit again what a failed commit displaced. Inside a template hold
    /// that waits for the outer hold's drop, as an orphan promotion does.
    fn restore_replaced_blocking(self: &Arc<Self>, undone: Vec<Transaction>) {
        if undone.is_empty() {
            return;
        }
        if self.template_held_here() {
            self.lock_deferred_admits().undone.extend(undone);
            return;
        }
        let hub = Arc::clone(self);
        run_mempool_sync(async move {
            hub.restore_replaced_async(undone).await;
        });
    }

    /// Snapshot of the priority map. Copy-on-write: the clone is O(1) and the
    /// snapshot shares the map with every other reader until a priority changes.
    fn snapshot_fee_deltas(&self) -> Arc<HashMap<Txid, i64>> {
        Arc::clone(&self.fee_deltas.lock().unwrap())
    }

    /// Snapshot `(parent_delta, child_delta)` under one `fee_deltas` lock.
    fn pair_fee_deltas(&self, parent: &Transaction, child: &Transaction) -> (i64, i64) {
        let deltas = self.snapshot_fee_deltas();
        let get = |txid: &Txid| deltas.get(txid).copied().unwrap_or(0);
        (get(&parent.compute_txid()), get(&child.compute_txid()))
    }

    fn fee_floor_policy_err(mp: &ActiveMempool) -> AcceptError {
        if mp.mempool_min_fee_sat_kvb() > mp.min_relay_sat_kvb {
            AcceptError::Policy("mempool min fee")
        } else {
            AcceptError::Policy("min relay fee")
        }
    }

    /// Pre-check for a peer resending a parent whose wtxid is already in
    /// `recent_rejects_reconsiderable`: erase pooled orphans, skip UTXO
    /// revalidation when `peer` has no waiting orphan (Core DoS filter;
    /// cleared on new tip or bypassed by a positive `prioritisetransaction`
    /// delta on this tx). When a child is waiting, fall through if the parent
    /// now clears the floor on its own without dust, or try the 1p1c pair.
    fn resent_parent_step(
        &self,
        parent: &Transaction,
        utxo: &impl rbitcoin_mempool::UtxoProvider,
        peer: u64,
        delta: i64,
    ) -> ResentStep {
        let pid = parent.compute_txid();
        let pwtxid = parent.compute_wtxid();
        let (live_err, need_erase, floor_err) = {
            let g = self.lock_read();
            let live_err = if g.graph.contains(&pid) {
                Some(if g.graph.contains_wtxid(&pwtxid) {
                    AcceptError::Duplicate(pid)
                } else {
                    AcceptError::Policy("txn-same-nonwitness-data-in-mempool")
                })
            } else {
                None
            };
            let need_erase = matches!(
                live_err,
                Some(AcceptError::Policy("txn-same-nonwitness-data-in-mempool"))
            ) && g.has_pooled_orphan_of(&pid, peer);
            (live_err, need_erase, Self::fee_floor_policy_err(&g))
        };
        if let Some(err) = live_err {
            if need_erase {
                self.lock_write().erase_pooled_orphans(&pid, peer);
            }
            return ResentStep::Done(err);
        }
        let Some(child) = self.waiting_spender_for(parent, peer, &[]) else {
            return ResentStep::Done(floor_err);
        };
        if self.lock_read().parent_clears_floor(parent, utxo, delta) {
            ResentStep::FallThrough
        } else {
            ResentStep::Pair { child, floor_err }
        }
    }

    fn check_pair_floor(
        &self,
        parent: &Transaction,
        child: &Transaction,
        utxo: &impl rbitcoin_mempool::UtxoProvider,
        key: Wtxid,
    ) -> PairFloorStep {
        if self.is_recent_reject(&parent.compute_wtxid()) || self.is_reconsiderable_reject(&key) {
            return PairFloorStep::StopParentErr;
        }
        let deltas = self.pair_fee_deltas(parent, child);
        let (clears, floor) = {
            let g = self.lock_read();
            (
                g.package_clears_floor(parent, child, utxo, deltas),
                g.mempool_min_fee_sat_kvb(),
            )
        };
        match clears {
            rbitcoin_mempool::PackageFloorCheck::Clears
            | rbitcoin_mempool::PackageFloorCheck::NegativeFee => PairFloorStep::Ready { floor },
            rbitcoin_mempool::PackageFloorCheck::BelowFloor => {
                self.record_failed_pair_fee(key);
                PairFloorStep::StopParentErr
            }
            rbitcoin_mempool::PackageFloorCheck::MissingPrevout(missing) => {
                if parent.input.iter().any(|i| i.previous_output == missing) {
                    PairFloorStep::StopParentErr
                } else if missing.txid == parent.compute_txid()
                    && (missing.vout as usize) >= parent.output.len()
                {
                    self.record_failed_pair_child(key, child);
                    PairFloorStep::SkipRetryNext { skip_wtxid: None }
                } else {
                    PairFloorStep::SkipRetryNext {
                        skip_wtxid: Some(child.compute_wtxid()),
                    }
                }
            }
        }
    }

    /// Record a `PairOutcome::ChildFailed` error and return `true` when the
    /// failure is child-specific (non-fee) so the bounded 1p1c loop may try
    /// the peer's next waiting child.
    fn finish_pair_child_failure(
        &self,
        parent: &Transaction,
        child: &Transaction,
        key: Wtxid,
        err: &AcceptError,
    ) -> bool {
        rbitcoin_log::debug!(
            Txrelay,
            "1p1c pair failed on child: parent={} child={}: {err}",
            parent.compute_txid(),
            child.compute_wtxid()
        );
        if !should_record_failed_child(err) {
            return false;
        }
        if err.is_witness_stripped() {
            // Core keeps a stripped tx out of both reject filters: its id is
            // also the signed child's txid.
            self.note_reconsiderable_reject(key);
            self.lock_write()
                .orphanage
                .remove_wtxid(&child.compute_wtxid());
            true
        } else if !is_hard_recent_reject(err) {
            self.record_failed_pair_fee(key);
            false
        } else {
            self.record_failed_pair_child(key, child);
            true
        }
    }

    /// Package-level fee/trim failure, as Core: only this pair is cached. The
    /// child stays parked for every announcer, and can still enter with
    /// another witness of the parent.
    fn record_failed_pair_fee(&self, key: Wtxid) {
        self.note_reconsiderable_reject(key);
    }

    fn record_failed_pair_child(&self, key: Wtxid, child: &Transaction) {
        self.note_reconsiderable_reject(key);
        let wtxid = child.compute_wtxid();
        if !self.is_recent_reject(&wtxid) {
            self.note_reconsiderable_reject(wtxid);
        }
        self.lock_write().orphanage.remove_wtxid(&wtxid);
    }

    /// A peer's parent that failed on a different witness of its txid
    /// already in the mempool: erase that peer's orphans of it whose txid is
    /// pooled too. Neither can enter.
    fn erase_pooled_orphans_of_resent_parent(
        &self,
        parent: &Transaction,
        e: &AcceptError,
        origin: TxOrigin,
    ) {
        let Some(peer) = origin.peer() else {
            return;
        };
        if matches!(
            e,
            AcceptError::Policy("txn-same-nonwitness-data-in-mempool")
        ) {
            self.lock_write()
                .erase_pooled_orphans(&parent.compute_txid(), peer);
        }
    }

    /// Newest untried parked child from `peer` waiting solely on `parent`
    /// (erasing any already-pooled orphans of `parent` from `peer` first, as
    /// Core `Find1P1CPackage`). `skipped` excludes children transiently
    /// skipped during the current parent's candidate scan.
    fn waiting_spender_for(
        &self,
        parent: &Transaction,
        peer: u64,
        skipped: &[Wtxid],
    ) -> Option<Transaction> {
        let pid = parent.compute_txid();
        let pwtxid = parent.compute_wtxid();
        if self.lock_read().has_pooled_orphan_of(&pid, peer) {
            self.lock_write().erase_pooled_orphans(&pid, peer);
        }
        self.lock_read()
            .pair_child(parent, peer, |child_wtxid, child_txid| {
                skipped.contains(child_wtxid)
                    || self.is_recent_reject_txid(child_txid)
                    || self.is_reconsiderable_reject(&package_hash_wtxids(pwtxid, *child_wtxid))
            })
    }

    /// First waiting child across `peers` under a single read lock (dropping
    /// to write only if a stale pooled orphan must be erased). Returns
    /// `(offset_in_peers, peer, child)`.
    fn waiting_spender_for_any(
        &self,
        parent: &Transaction,
        peers: &[u64],
    ) -> Option<(usize, u64, Transaction)> {
        let pid = parent.compute_txid();
        let pwtxid = parent.compute_wtxid();
        let mut g = self.lock_read();
        for (offset, &peer) in peers.iter().enumerate() {
            if g.has_pooled_orphan_of(&pid, peer) {
                drop(g);
                self.lock_write().erase_pooled_orphans(&pid, peer);
                g = self.lock_read();
            }
            if let Some(child) = g.pair_child(parent, peer, |child_wtxid, child_txid| {
                self.is_recent_reject_txid(child_txid)
                    || self.is_reconsiderable_reject(&package_hash_wtxids(pwtxid, *child_wtxid))
            }) {
                return Some((offset, peer, child));
            }
        }
        None
    }

    /// Put conflicts removed by a failed replacement back, with scripts off
    /// the store permit. Each conflict's coin read takes a permit and drops
    /// it before script verify.
    ///
    /// Boxed because a failed re-admit calls this again. An `async fn` would
    /// be an infinitely sized future.
    #[doc(hidden)]
    pub fn restore_replaced_async<'a>(
        self: &'a Arc<Self>,
        victims: Vec<Transaction>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if victims.is_empty() {
                return;
            }
            let order = rbitcoin_mempool::ActiveMempool::ancestor_first_order(&victims);
            for i in order {
                let tx = victims[i].clone();
                if let Ok((result, published)) = self.reaccept_waived_async(&tx).await {
                    if published {
                        self.promote_orphans_async(result.txid).await;
                    }
                }
            }
            let hub = Arc::clone(self);
            crate::reactor::off_pool(move || hub.publish_fee_floor()).await;
        })
    }

    /// Re-insert one already-admitted conflict without holding a store permit across scripts.
    /// Returns `(result, published)` where `published` is `true` when relay
    /// rows for this witness were newly inserted under the lock and announced
    /// after release.
    async fn reaccept_waived_async(
        self: &Arc<Self>,
        tx: &Transaction,
    ) -> Result<(AcceptResult, bool), AcceptError> {
        let hub = Arc::clone(self);
        let txid = tx.compute_txid();
        let (waive, keep_secs) = crate::reactor::off_pool(move || {
            let waive = hub.lock_read().trust_kept.contains(&txid);
            let keep = hub.accept_time_txid(&txid);
            (waive, keep)
        })
        .await;
        let spec = AdmitSpec {
            report_orphans: false,
            fee_delta: rbitcoin_mempool::IncomingDelta::FromSnapshot,
            time_prepare_lock: false,
            min_relay: Some(0),
            waive,
            sibling_eviction: rbitcoin_mempool::SiblingEviction::Off,
            replacement: rbitcoin_mempool::Replacement::Priced,
        };
        let mut stages = rbitcoin_mempool::AcceptStageUs::default();
        let mut lock_us = 0u64;
        let mut prep = match self
            .stage_scripts(tx, spec, None, &mut stages, &mut lock_us)
            .await
        {
            Ok(prep) => prep,
            Err(e) => {
                let hub = Arc::clone(self);
                let unsaved = crate::reactor::off_pool(move || {
                    let mut g = hub.lock_write();
                    g.kept_heights.remove(&txid);
                    if !g.graph.contains(&txid) {
                        g.trust_kept.remove(&txid);
                        let unsaved = hub.unindex_txid(&txid).1;
                        if unsaved {
                            hub.note_template_update();
                        }
                        unsaved
                    } else {
                        false
                    }
                })
                .await;
                if unsaved {
                    let hub = Arc::clone(self);
                    crate::reactor::off_pool(move || hub.persist_unbroadcast_drop()).await;
                }
                return Err(e);
            }
        };
        prep.keep_mark = waive;
        prep.keep_accept_secs = keep_secs;
        prep.restoring = true;
        let hub = Arc::clone(self);
        let tx_c = Arc::new(tx.clone());
        let (committed, published, unsaved, chunk_fees) =
            crate::reactor::off_pool_budgeted(move || {
                let utxo = hub.utxo_provider();
                let sample = hub.sample_chain_coins(&tx_c, &utxo);
                let (committed, published, unsaved, chunk_fees, ann) = {
                    let mut g = hub.lock_write();
                    let committed = hub.commit_rechecked(
                        &mut g,
                        Arc::clone(&tx_c),
                        prep,
                        &utxo,
                        CommitTrim::Immediate,
                        &sample,
                    );
                    match &committed.result {
                        Ok(r) => {
                            let wtxid = tx_c.compute_wtxid();
                            let same_witness =
                                hub.relay_index.lock().unwrap().wtxid_by_txid.get(&r.txid)
                                    == Some(&wtxid);
                            let (published, unsaved, chunk_fees, ann) = if same_witness {
                                let (_, unsaved) =
                                    hub.unindex_absent_in(&g, &r.replaced, &r.evicted);
                                hub.note_template_update();
                                (false, unsaved, Vec::new(), None)
                            } else {
                                let (unsaved, ann) =
                                    hub.publish_in_lock(&g, &tx_c, r, &committed.prevouts, &[]);
                                let chunk_fees =
                                    Self::chunk_fees_in(&g, std::slice::from_ref(&r.txid));
                                (true, unsaved, chunk_fees, Some(ann))
                            };
                            hub.publish_fee_floor_in(&g);
                            (committed, published, unsaved, chunk_fees, ann)
                        }
                        Err(_) => {
                            let mut unsaved = hub.unindex_txids(&committed.failed_evict).1;
                            g.kept_heights.remove(&txid);
                            if !g.graph.contains(&txid) {
                                g.trust_kept.remove(&txid);
                                unsaved |= hub.unindex_txid(&txid).1;
                            }
                            if !committed.failed_evict.is_empty() || unsaved {
                                hub.note_template_update();
                            }
                            hub.publish_fee_floor_in(&g);
                            (committed, false, unsaved, Vec::new(), None)
                        }
                    }
                };
                if let Some(ann) = ann {
                    hub.emit_announce(ann);
                }
                (committed, published, unsaved, chunk_fees)
            })
            .await;
        if unsaved {
            let hub = Arc::clone(self);
            crate::reactor::off_pool(move || hub.persist_unbroadcast_drop()).await;
        }
        if !chunk_fees.is_empty() {
            self.note_fee_flow_rates(&chunk_fees);
        }
        match committed.result {
            Ok(r) => Ok((r, published)),
            Err(e) => {
                let undone = committed.undone;
                self.restore_replaced_async(undone).await;
                Err(e)
            }
        }
    }

    #[doc(hidden)]
    pub fn relay_indexed(&self, txid: &Txid) -> bool {
        self.relay_index
            .lock()
            .unwrap()
            .wtxid_by_txid
            .contains_key(txid)
    }

    /// Unindex any txid in `replaced` or `evicted` that is no longer in `g`.
    #[must_use]
    fn unindex_absent_in(
        &self,
        g: &ActiveMempool,
        replaced: &[Txid],
        evicted: &[Txid],
    ) -> (Vec<[u8; 32]>, bool) {
        let absent: Vec<Txid> = replaced
            .iter()
            .chain(evicted.iter())
            .copied()
            .filter(|t| !g.graph.contains(t))
            .collect();
        self.unindex_txids(&absent)
    }

    #[doc(hidden)]
    pub fn drop_mined_fee_deltas(&self, txids: &[Txid]) {
        if txids.is_empty() {
            return;
        }
        let mut deltas = self.fee_deltas.lock().unwrap();
        if deltas.is_empty() || !txids.iter().any(|tid| deltas.contains_key(tid)) {
            return;
        }
        let map = Arc::make_mut(&mut *deltas);
        let mut g = self.lock_write();
        for tid in txids {
            if map.remove(tid).is_some() {
                g.graph.set_fee_delta(*tid, 0);
            }
        }
        drop(g);
        drop(deltas);
        self.persist_fee_deltas();
    }

    /// Write the deltas as they are now. The write is synced to disk, so no
    /// caller holds the pool or the map.
    fn persist_fee_deltas(&self) {
        let _file = self.fee_deltas_file.lock().unwrap();
        let deltas = self.snapshot_fee_deltas();
        let mut buf = Vec::with_capacity(deltas.len() * 40 + 8);
        for (txid, delta) in deltas.iter() {
            buf.extend_from_slice(&txid.to_byte_array());
            buf.extend_from_slice(&delta.to_le_bytes());
        }
        let sum = crate::fee_history_file::check(&buf);
        buf.extend_from_slice(&sum[..8]);
        // Replaced whole: a crash keeps the previous deltas.
        let path = self.dir.join(FEE_DELTAS_FILE);
        if let Err(e) = rbitcoin_store::file::write_synced_tmp_rename(&path, &buf) {
            rbitcoin_log::warn!("mempool: prioritised fees not saved: {e}");
        }
    }

    #[doc(hidden)]
    pub fn note_if_accept_failure(&self, tx: &Transaction, e: &AcceptError, origin: TxOrigin) {
        self.note_if_accept_failure_inner(tx, e, origin, true);
    }

    /// Pair-child counterpart of [`Self::note_if_accept_failure`]: keeps hard
    /// rejects and `extra_compact` side effects. A fee failure is the pair's,
    /// not the child's, and `record_failed_pair_fee` records it.
    #[doc(hidden)]
    pub fn note_if_pair_child_failure(
        &self,
        child: &Transaction,
        e: &AcceptError,
        origin: TxOrigin,
    ) {
        self.note_if_accept_failure_inner(child, e, origin, false);
    }

    fn note_if_accept_failure_inner(
        &self,
        tx: &Transaction,
        e: &AcceptError,
        origin: TxOrigin,
        record_reconsiderable: bool,
    ) {
        if is_reconsiderable_fee_error(e) {
            if record_reconsiderable && origin.peer().is_some() {
                self.note_reconsiderable_reject(tx.compute_wtxid());
            }
        } else if is_hard_recent_reject(e) {
            self.note_recent_reject(tx.compute_wtxid());
            // Core `fRejectedParents`: a child of a rejected parent is rejected
            // by txid too. A consensus-invalid parent makes the child
            // `MissingPrevout` here rather than an orphan.
            if matches!(e, AcceptError::MissingPrevout(_))
                && tx
                    .input
                    .iter()
                    .any(|i| self.is_recent_reject_txid(&i.previous_output.txid))
            {
                self.note_recent_reject_txid(tx.compute_txid());
            }
        }
        if let Some(rec) = rbitcoin_mempool::ActiveMempool::accept_failure_record(tx, e) {
            let mut g = self.lock_write();
            g.apply_accept_failure(tx, rec);
        }
    }

    /// Index, enqueue for INV, and unindex any absent replaced/evicted txids
    /// while the caller holds `inner`. Returns `(unsaved, ann)`: rewrite the
    /// `unbroadcast` file via [`Self::persist_unbroadcast_drop`] and broadcast
    /// `ann` via [`Self::emit_announce`] after releasing `inner`.
    #[must_use]
    fn publish_in_lock(
        &self,
        g: &ActiveMempool,
        tx: &Transaction,
        r: &AcceptResult,
        prevouts: &[TxOut],
        extra_removed: &[[u8; 32]],
    ) -> (bool, MempoolAnnounce) {
        debug_assert!(
            g.graph.contains(&r.txid),
            "published tx must be live in graph"
        );
        debug_assert!(
            !r.evicted.contains(&r.txid),
            "a successful admit is not in its own eviction set"
        );
        let (mut removed, unsaved) = self.unindex_absent_in(g, &r.replaced, &r.evicted);
        if !extra_removed.is_empty() {
            removed.extend_from_slice(extra_removed);
        }
        let seq = self.next_relay_seq.fetch_add(1, Ordering::Relaxed);
        let w = tx.compute_wtxid();
        self.insert_relay_maps(r.txid, w, seq, r.accept_secs);
        self.reorg_servable.lock().unwrap().remove(&w);
        self.push_recent(tx, r);
        let shs = Self::collect_tx_scripthashes_for_index(tx, prevouts);
        self.sh_index.lock().unwrap().insert(r.txid, shs.clone());
        let ann = self.build_announce_and_enqueue(tx, r, shs, removed);
        self.note_template_update();
        (unsaved, ann)
    }

    /// One frame for every already-claimed orphan batch. Nested admits only
    /// record their txid; script verify stays on `rbtc-scripts-*` and takes a
    /// store permit only around its coin reads.
    async fn promote_batch_with_notes(self: &Arc<Self>, roots: ClaimedOrphans) {
        if roots.kids.is_empty() {
            return;
        }
        ASYNC_PROMOTE_NOTES
            .scope(std::sync::Mutex::new(Some(Vec::new())), async {
                self.promote_children_async(roots, OrphanTurn::Now).await;
                self.promote_noted(OrphanTurn::Now).await;
            })
            .await;
    }

    /// Run a peer's `admit`, promote up to [`MAX_INLINE_OWN_ORPHANS`] orphans
    /// that `from` itself announced so `send_and_ping` observes them, then
    /// release `settled` before promoting other peers' orphans and overflow
    /// under [`OrphanTurn::Shared`] (#1346).
    pub(crate) async fn admit_then_promote<T>(
        self: &Arc<Self>,
        from: Option<u64>,
        settled: tokio::sync::oneshot::Sender<T>,
        admit: impl std::future::Future<Output = T>,
    ) {
        ASYNC_PROMOTE_NOTES
            .scope(std::sync::Mutex::new(Some(Vec::new())), async {
                let res = admit.await;
                let deferred = match from {
                    Some(peer) => self.promote_own_inline(peer, MAX_INLINE_OWN_ORPHANS).await,
                    None => Vec::new(),
                };
                let _ = settled.send(res);
                for batch in deferred {
                    self.promote_children_async(batch, OrphanTurn::Shared).await;
                }
                self.promote_noted(OrphanTurn::Shared).await;
            })
            .await;
    }

    fn take_promote_notes() -> Vec<Txid> {
        ASYNC_PROMOTE_NOTES.with(|slot| {
            slot.lock()
                .expect("promote notes")
                .as_mut()
                .map(std::mem::take)
                .unwrap_or_default()
        })
    }

    async fn promote_own_inline(self: &Arc<Self>, peer: u64, budget: usize) -> Vec<ClaimedOrphans> {
        let mut remaining = budget;
        let mut deferred = Vec::new();
        while remaining > 0 {
            let batch = Self::take_promote_notes();
            if batch.is_empty() {
                break;
            }
            for (idx, &id) in batch.iter().enumerate() {
                if remaining == 0 {
                    ASYNC_PROMOTE_NOTES.with(|slot| {
                        if let Some(notes) = slot.lock().expect("promote notes").as_mut() {
                            notes.extend_from_slice(&batch[idx..]);
                        }
                    });
                    return deferred;
                }
                let hub = Arc::clone(self);
                let kids = crate::reactor::off_pool(move || hub.claim_orphans_of(id)).await;
                if kids.kids.is_empty() {
                    continue;
                }
                let (own, mut rest) = kids.partition_for_peer(peer, remaining);
                if !own.kids.is_empty() {
                    remaining -= own.kids.len();
                    self.promote_own_batch_inline(own, peer, &mut rest).await;
                }
                if !rest.kids.is_empty() {
                    deferred.push(rest);
                }
            }
        }
        deferred
    }

    /// Promote `own` strictly with `peer` as the sole origin so another peer's
    /// children are never checked inline (#1346). Any fee failure or
    /// still-missing retry moves into `rest` with its claim intact so the
    /// `Shared` pass retries it alongside sibling orphans with full announcers.
    async fn promote_own_batch_inline(
        self: &Arc<Self>,
        own: ClaimedOrphans,
        peer: u64,
        rest: &mut ClaimedOrphans,
    ) {
        let ClaimedOrphans { kids, mut claims } = own;
        for child in kids {
            let wtxid = child.tx.compute_wtxid();
            let txid = child.tx.compute_txid();
            let result = self
                .accept_with_utxo_async(
                    child.tx.clone(),
                    TxOrigin::Relay(Some(peer)),
                    AdmitUnbroadcast::Skip,
                    AcceptPath::Promote,
                    None,
                )
                .await;
            if matches!(&result, Err(e) if is_reconsiderable_fee_error(e)) {
                claims.move_to(&mut rest.claims, &wtxid);
                rest.kids.push(child);
                continue;
            }
            log_promote_failure(&txid, &wtxid, &result);
            let outcome = promote_outcome_of(&result);
            let claim = child.claim;
            let hub = Arc::clone(self);
            if let Some(again) =
                crate::reactor::off_pool(move || hub.finish_promote_orphan(&wtxid, claim, outcome))
                    .await
            {
                claims.move_to(&mut rest.claims, &wtxid);
                rest.kids.push(again);
            } else {
                claims.settled(&wtxid);
            }
        }
    }

    /// Promote the orphans of every txid noted in this task, and of those
    /// this admits, until there are none.
    async fn promote_noted(self: &Arc<Self>, turn: OrphanTurn) {
        loop {
            let batch = Self::take_promote_notes();
            if batch.is_empty() {
                break;
            }
            for id in batch {
                let hub = Arc::clone(self);
                let kids = crate::reactor::off_pool(move || hub.claim_orphans_of(id)).await;
                self.promote_children_async(kids, turn).await;
            }
        }
    }

    fn claim_orphans_of(self: &Arc<Self>, parent: Txid) -> ClaimedOrphans {
        let kids = self.lock_write().claim_orphan_children(parent);
        let claims = ClaimGuard::new(self, &kids);
        ClaimedOrphans { kids, claims }
    }

    async fn promote_children_async(self: &Arc<Self>, orphans: ClaimedOrphans, turn: OrphanTurn) {
        let ClaimedOrphans { kids, mut claims } = orphans;
        let mut work: VecDeque<_> = kids.into_iter().map(|c| (c, false)).collect();
        while let Some((child, retried)) = work.pop_front() {
            let wtxid = child.tx.compute_wtxid();
            let txid = child.tx.compute_txid();
            let result = {
                let _turn = match turn {
                    OrphanTurn::Shared => Some(self.orphan_turn.lock().await),
                    OrphanTurn::Now => None,
                };
                self.promote_one_orphan_async(&child).await
            };
            let retry_later = !retried
                && !work.is_empty()
                && !child.announcers.is_empty()
                && matches!(&result, Err(e) if is_reconsiderable_fee_error(e));
            if retry_later {
                work.push_back((child, true));
                continue;
            }
            log_promote_failure(&txid, &wtxid, &result);
            let outcome = promote_outcome_of(&result);
            let claim = child.claim;
            let hub = Arc::clone(self);
            if let Some(again) =
                crate::reactor::off_pool(move || hub.finish_promote_orphan(&wtxid, claim, outcome))
                    .await
            {
                work.push_front((again, false));
            } else {
                claims.settled(&wtxid);
            }
        }
    }

    /// One frame for every orphan of `parent`. Nested admits only record
    /// their txid; script verify stays on `rbtc-scripts-*` and takes a store
    /// permit only around its coin reads.
    ///
    /// Boxed because the orphan admit calls this again.
    #[doc(hidden)]
    pub fn promote_orphans_async<'a>(
        self: &'a Arc<Self>,
        parent: Txid,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let nested = ASYNC_PROMOTE_NOTES
                .try_with(|slot| {
                    let mut notes = slot.lock().expect("promote notes");
                    if let Some(notes) = notes.as_mut() {
                        notes.push(parent);
                        true
                    } else {
                        false
                    }
                })
                .unwrap_or(false);
            if nested {
                return;
            }
            let hub = Arc::clone(self);
            let kids = crate::reactor::off_pool(move || hub.claim_orphans_of(parent)).await;
            self.promote_batch_with_notes(kids).await;
        })
    }

    fn ordered_promote_announcers(&self, announcers: &[u64]) -> Vec<u64> {
        let mut out = Vec::with_capacity(announcers.len());
        if let Some(&trusted) = announcers.iter().find(|&&p| self.tx_from_trusted(Some(p))) {
            out.push(trusted);
        }
        for &p in announcers {
            if out.first().copied() != Some(p) {
                out.push(p);
            }
        }
        out
    }

    async fn promote_one_orphan_async(
        self: &Arc<Self>,
        child: &rbitcoin_mempool::OrphanSnapshot,
    ) -> Result<AcceptResult, AcceptError> {
        let announcers = self.ordered_promote_announcers(&child.announcers);
        let primary = announcers.first().copied();
        let mut parent_err = match self
            .accept_with_utxo_async(
                child.tx.clone(),
                TxOrigin::Relay(primary),
                AdmitUnbroadcast::Skip,
                AcceptPath::Promote,
                None,
            )
            .await
        {
            Err(e) if is_reconsiderable_fee_error(&e) && announcers.len() > 1 => e,
            other => return other,
        };
        let mut remaining = MAX_1P1C_CANDIDATES_PER_PARENT;
        let mut idx = 1usize;
        while remaining > 0 && idx < announcers.len() {
            let hub = Arc::clone(self);
            let tx_c = child.tx.clone();
            let rest = announcers[idx..].to_vec();
            let found =
                crate::reactor::off_pool(move || hub.waiting_spender_for_any(&tx_c, &rest)).await;
            let Some((offset, peer, waiting)) = found else {
                break;
            };
            idx += offset + 1;
            match self
                .admit_waiting_pair_work(
                    &child.tx,
                    waiting,
                    TxOrigin::Relay(Some(peer)),
                    AdmitUnbroadcast::Skip,
                    peer,
                    parent_err,
                    &mut remaining,
                )
                .await
            {
                Ok(r) => return Ok(r),
                Err(e) if is_reconsiderable_fee_error(&e) => parent_err = e,
                Err(e) => return Err(e),
            }
        }
        Err(parent_err)
    }

    /// Accept without holding a Tokio blocking thread across script verify.
    ///
    /// Prepare and commit run on `rbtc-off-pool`. Scripts are awaited here via
    /// [`rbitcoin_consensus::verify_tx_scripts_rules_cpu`]. This is relay origin;
    /// RPC and the other local APIs pass [`TxOrigin::Local`].
    pub async fn accept_tx_async(
        self: &Arc<Self>,
        tx: Transaction,
    ) -> Result<AcceptResult, AcceptError> {
        self.accept_tx_from_async(tx, TxOrigin::Relay(None)).await
    }

    /// Prepare, scripts, and commit. A caller that must finish after the
    /// request drops runs this inside its own [`crate::reactor::spawn_with_store_budget`]
    /// task. [`Self::accept_tx_from_async`] is that task for callers with no
    /// further work.
    pub async fn accept_tx_from_work(
        self: &Arc<Self>,
        tx: Transaction,
        origin: TxOrigin,
        max_fee_sat_kvb: Option<u64>,
    ) -> Result<AcceptResult, AcceptError> {
        self.accept_tx_from_work_marked(tx, origin, AdmitUnbroadcast::Skip, max_fee_sat_kvb)
            .await
    }

    pub async fn accept_tx_from_work_marked(
        self: &Arc<Self>,
        tx: Transaction,
        origin: TxOrigin,
        mark: AdmitUnbroadcast,
        max_fee_sat_kvb: Option<u64>,
    ) -> Result<AcceptResult, AcceptError> {
        let result = self
            .accept_with_utxo_async(tx, origin, mark, AcceptPath::Relay, max_fee_sat_kvb)
            .await;
        if let (TxOrigin::Local, Ok(r)) = (origin, &result) {
            let txid = r.txid;
            let hub_k = Arc::clone(self);
            crate::reactor::off_pool(move || hub_k.kick_isolated_if_live(&[txid])).await;
        }
        result
    }

    /// [`Self::accept_tx_from_work`] on a task the caller cannot cancel.
    ///
    /// Publish and restore are separate awaits from the mempool write, so
    /// dropping the request must not skip them.
    pub async fn accept_tx_from_async(
        self: &Arc<Self>,
        tx: Transaction,
        origin: TxOrigin,
    ) -> Result<AcceptResult, AcceptError> {
        self.admit_uncancellable(tx, origin, AdmitUnbroadcast::Skip, None)
            .await
    }

    /// [`Self::accept_tx_from_work`] on a task the caller cannot cancel.
    /// `max_fee_sat_kvb` applies the caller's max-feerate cap on local admits.
    /// Peer relay passes `None`.
    async fn admit_uncancellable(
        self: &Arc<Self>,
        tx: Transaction,
        origin: TxOrigin,
        mark: AdmitUnbroadcast,
        max_fee_sat_kvb: Option<u64>,
    ) -> Result<AcceptResult, AcceptError> {
        let hub = Arc::clone(self);
        crate::reactor::finish_join(
            crate::reactor::spawn_with_store_budget(async move {
                // On the task, so a dropped request does not free the lane
                // while its scripts still run.
                let _lane = match origin {
                    TxOrigin::Local => hub.api_lane().await,
                    TxOrigin::Relay(_) => None,
                };
                hub.accept_tx_from_work_marked(tx, origin, mark, max_fee_sat_kvb)
                    .await
            })
            .await,
            "tx admit",
        )
    }

    /// Admit `tx` from this node's own client as [`Self::accept_tx_from_async`]
    /// does. A txid already pooled is a [`LocalBroadcast`] success.
    ///
    /// `max_fee_sat_kvb` is the caller's cap (`0` inside `Some` is unlimited);
    /// `None` skips the cap. Peer relay passes `None`.
    pub async fn broadcast_local_async(
        self: &Arc<Self>,
        tx: Transaction,
        max_fee_sat_kvb: Option<u64>,
    ) -> Result<LocalBroadcast, AcceptError> {
        self.broadcast_local_inner(tx, max_fee_sat_kvb, AdmitUnbroadcast::Skip)
            .await
    }

    /// [`Self::broadcast_local_async`] for `sendrawtransaction`: records the
    /// tx in `unbroadcast` under the commit write lock.
    pub async fn broadcast_local_unbroadcast_async(
        self: &Arc<Self>,
        tx: Transaction,
        max_fee_sat_kvb: Option<u64>,
    ) -> Result<LocalBroadcast, AcceptError> {
        self.broadcast_local_inner(tx, max_fee_sat_kvb, AdmitUnbroadcast::Record)
            .await
    }

    async fn broadcast_local_inner(
        self: &Arc<Self>,
        tx: Transaction,
        max_fee_sat_kvb: Option<u64>,
        mark: AdmitUnbroadcast,
    ) -> Result<LocalBroadcast, AcceptError> {
        LocalBroadcast::of(
            self.admit_uncancellable(tx, TxOrigin::Local, mark, max_fee_sat_kvb)
                .await,
        )
    }

    /// An Electrum or Esplora client's broadcast: Core's `-27` for a tx whose
    /// outputs are still coins, then the version and default max-fee checks
    /// `sendrawtransaction` runs, else [`Self::broadcast_local_async`], with a
    /// refusal answered as `sendrawtransaction` answers it. The caller holds a
    /// store budget ([`crate::with_store_budget`]).
    pub async fn broadcast_client_async(
        self: &Arc<Self>,
        tx: Transaction,
    ) -> Result<LocalBroadcast, BroadcastReject> {
        let query = Arc::clone(&self.query);
        let coins = tx.clone();
        let confirmed =
            crate::off_pool_budgeted(move || query.outputs_already_in_utxo_set(&coins)).await;
        if confirmed.map_err(BroadcastReject::query)? {
            return Err(BroadcastReject::already_in_utxo_set());
        }
        if crate::test_accept::submit_tx_version_nonstandard(&tx) {
            return Err(BroadcastReject::version());
        }
        let hub = Arc::clone(self);
        let fee_tx = tx.clone();
        let over_max = crate::off_pool_budgeted(move || {
            crate::fee_look::tx_fee_exceeds_max(&hub, &fee_tx, DEFAULT_MAX_RAW_TX_FEE_SAT_KVB)
        })
        .await;
        if over_max {
            return Err(BroadcastReject::max_fee());
        }
        self.broadcast_local_async(tx, Some(DEFAULT_MAX_RAW_TX_FEE_SAT_KVB))
            .await
            .map_err(|e| BroadcastReject::of(&e))
    }

    async fn accept_with_utxo_async(
        self: &Arc<Self>,
        tx: Transaction,
        origin: TxOrigin,
        mark: AdmitUnbroadcast,
        path: AcceptPath,
        max_fee_sat_kvb: Option<u64>,
    ) -> Result<AcceptResult, AcceptError> {
        self.accept_with_utxo_async_inner(tx, origin, mark, path, max_fee_sat_kvb, true)
            .await
    }

    async fn accept_with_utxo_async_inner(
        self: &Arc<Self>,
        tx: Transaction,
        origin: TxOrigin,
        mark: AdmitUnbroadcast,
        path: AcceptPath,
        max_fee_sat_kvb: Option<u64>,
        allow_pair: bool,
    ) -> Result<AcceptResult, AcceptError> {
        let from = origin.peer();
        let t0 = Instant::now();
        let hub = Arc::clone(self);
        let tx_fee = tx.clone();
        let (spec, delta, reconsiderable) = crate::reactor::off_pool(move || {
            let delta = hub.fee_delta(&tx_fee.compute_txid());
            let waive = hub.tx_from_trusted(from);
            let reconsiderable = allow_pair
                && from.is_some()
                && !waive
                && delta <= 0
                && hub.is_reconsiderable_reject(&tx_fee.compute_wtxid());
            (
                AdmitSpec {
                    report_orphans: true,
                    fee_delta: rbitcoin_mempool::IncomingDelta::FromSnapshot,
                    time_prepare_lock: false,
                    min_relay: None,
                    waive,
                    sibling_eviction: rbitcoin_mempool::SiblingEviction::On,
                    replacement: rbitcoin_mempool::Replacement::Priced,
                },
                delta,
                reconsiderable,
            )
        })
        .await;
        if reconsiderable {
            if let Some(peer) = from {
                if let Some(res) = self
                    .try_resent_reconsiderable_parent_work(&tx, origin, mark, peer, delta, t0)
                    .await
                {
                    return res;
                }
            }
        }
        let mut stages = rbitcoin_mempool::AcceptStageUs::default();
        let mut lock_us = 0u64;
        let prep = match self
            .stage_scripts(&tx, spec, None, &mut stages, &mut lock_us)
            .await
        {
            Ok(p) => p,
            Err(e) => {
                return self
                    .accept_prepare_failed_async(
                        tx, origin, mark, path, e, stages, lock_us, t0, allow_pair,
                    )
                    .await;
            }
        };
        // The preflight can miss a parent that is in the pool by the time
        // prepare resolves it. The cap still applies before commit. A missing
        // input never reaches here.
        if let Some(max) = max_fee_sat_kvb {
            if rbitcoin_consensus::policy::fee_exceeds_max(prep.fee_sat, prep.weight, max) {
                let hub = Arc::clone(self);
                return crate::reactor::off_pool(move || {
                    let us = t0.elapsed().as_micros() as u64;
                    hub.meter_accept_stages(lock_us, stages);
                    hub.finish_accept_err(
                        us,
                        AcceptError::Policy(crate::broadcast_reject::MAX_FEE_REASON),
                    )
                })
                .await;
            }
        }
        let hub = Arc::clone(self);
        let tx_c = tx;
        // The permit covers the coin re-read only. Promotion runs after it
        // drops, so an orphan's scripts do not hold the store budget.
        let (committed, us, dirty, chunk_fees) = crate::reactor::off_pool_budgeted(move || {
            let utxo = hub.utxo_provider();
            let (committed, us, dirty, chunk_fees) = hub.commit_sampled_inner(
                &tx_c,
                prep,
                &utxo,
                origin,
                mark,
                CommitTrim::Immediate,
                stages,
                lock_us,
                t0,
            );
            (committed, us, dirty, chunk_fees)
        })
        .await;
        match committed.result {
            Ok(r) => {
                let txid = r.txid;
                let hub = Arc::clone(self);
                crate::reactor::off_pool(move || {
                    dirty.persist_in(&hub);
                    hub.note_fee_flow_rates(&chunk_fees);
                    hub.meter_accept_wall(us, true);
                    let _ = hub.expire_stale();
                })
                .await;
                self.promote_orphans_async(txid).await;
                Ok(r)
            }
            Err(e) => {
                let undone = committed.undone;
                if dirty.added || dirty.dropped {
                    let hub = Arc::clone(self);
                    crate::reactor::off_pool(move || dirty.persist_in(&hub)).await;
                }
                self.restore_replaced_async(undone).await;
                let hub = Arc::clone(self);
                crate::reactor::off_pool(move || {
                    hub.publish_fee_floor();
                    hub.finish_accept_err(us, e)
                })
                .await
            }
        }
    }

    /// Prepare under the read lock, then await script verify off-lock.
    async fn stage_scripts(
        self: &Arc<Self>,
        tx: &Transaction,
        spec: AdmitSpec,
        tested: Option<Arc<rbitcoin_mempool::TestedMembers>>,
        stages: &mut rbitcoin_mempool::AcceptStageUs,
        lock_us: &mut u64,
    ) -> Result<rbitcoin_mempool::PreparedAdmit, AcceptError> {
        self.stage_scripts_scoped(tx, spec, tested, None, stages, lock_us)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn stage_scripts_scoped(
        self: &Arc<Self>,
        tx: &Transaction,
        spec: AdmitSpec,
        tested: Option<Arc<rbitcoin_mempool::TestedMembers>>,
        package: Option<Arc<PackageMembers>>,
        stages: &mut rbitcoin_mempool::AcceptStageUs,
        lock_us: &mut u64,
    ) -> Result<rbitcoin_mempool::PreparedAdmit, AcceptError> {
        let hub = Arc::clone(self);
        let tx_p = tx.clone();
        let stages_in = *stages;
        let lock_in = *lock_us;
        let (prepared, stages_out, lock_out) = crate::reactor::off_pool_budgeted(move || {
            let utxo = hub.utxo_provider();
            let mut stages = stages_in;
            let mut lock_us = lock_in;
            let prep = hub.prepare_admit_only_scoped(
                &tx_p,
                &utxo,
                spec,
                tested,
                package,
                &mut stages,
                &mut lock_us,
            );
            (prep, stages, lock_us)
        })
        .await;
        *stages = stages_out;
        *lock_us = lock_out;
        let prep = prepared?;
        self.run_before_scripts(&prep.txid);
        let t_script = Instant::now();
        let verified = rbitcoin_consensus::verify_tx_scripts_rules_cpu(
            prep.prevouts.clone(),
            tx.clone(),
            prep.rules,
        )
        .await;
        let script_us = t_script.elapsed().as_micros() as u64;
        Self::apply_script_admit(tx, prep, verified, script_us, &spec, stages)
    }

    #[allow(clippy::too_many_arguments)] // one call site; stage inputs stay unbundled
    async fn accept_prepare_failed_async(
        self: &Arc<Self>,
        tx: Transaction,
        origin: TxOrigin,
        mark: AdmitUnbroadcast,
        path: AcceptPath,
        e: AcceptError,
        stages: rbitcoin_mempool::AcceptStageUs,
        lock_us: u64,
        t0: Instant,
        allow_pair: bool,
    ) -> Result<AcceptResult, AcceptError> {
        if let AcceptError::Orphaned { missing, .. } = &e {
            let missing = missing.clone();
            let hub = Arc::clone(self);
            let missing_rej = missing.clone();
            let rejected_parent =
                crate::reactor::off_pool(move || hub.rejected_orphan_parent(&missing_rej)).await;
            if let Some(parent) = rejected_parent {
                let hub = Arc::clone(self);
                let tx_r = tx.clone();
                return crate::reactor::off_pool(move || {
                    log_rejected_parent_drop(&tx_r, &parent);
                    hub.note_recent_reject(tx_r.compute_wtxid());
                    hub.note_recent_reject_txid(tx_r.compute_txid());
                    let us = t0.elapsed().as_micros() as u64;
                    hub.meter_accept_stages(lock_us, stages);
                    hub.finish_accept_err(
                        us,
                        AcceptError::Orphaned {
                            txid: tx_r.compute_txid(),
                            missing: BTreeSet::new(),
                            fresh: false,
                        },
                    )
                })
                .await;
            }
            if matches!(origin, TxOrigin::Local) || path == AcceptPath::Promote {
                let hub = Arc::clone(self);
                return crate::reactor::off_pool(move || {
                    let us = t0.elapsed().as_micros() as u64;
                    hub.meter_accept_stages(lock_us, stages);
                    hub.finish_accept_err(us, e)
                })
                .await;
            }
            let from = origin.peer();
            let hub = Arc::clone(self);
            let tx_p = tx.clone();
            let parked = crate::reactor::off_pool(move || {
                let parked = {
                    let mut g = hub.lock_write();
                    // Its promotion may be over, and then none would find this.
                    if missing.iter().any(|p| g.graph.contains(p)) {
                        return None;
                    }
                    g.park_orphan_from(&tx_p, missing, from)
                };
                let us = t0.elapsed().as_micros() as u64;
                hub.meter_accept_stages(lock_us, stages);
                Some(hub.finish_accept_err(us, parked))
            })
            .await;
            return match parked {
                Some(result) => result,
                // A parent entered since the prepare.
                None => {
                    Box::pin(
                        self.accept_with_utxo_async_inner(tx, origin, mark, path, None, allow_pair),
                    )
                    .await
                }
            };
        }
        enum PrepareFailStep {
            Done(AcceptError),
            LoneRetry(Transaction),
            Pair {
                tx: Transaction,
                child: Transaction,
                peer: u64,
                parent_err: AcceptError,
            },
        }
        let hub = Arc::clone(self);
        let step = crate::reactor::off_pool_budgeted(move || {
            let pair_candidate = (allow_pair && is_reconsiderable_fee_error(&e))
                .then(|| {
                    origin
                        .peer()
                        .and_then(|peer| hub.waiting_spender_for(&tx, peer, &[]).map(|c| (peer, c)))
                })
                .flatten();
            if let Some((peer, child)) = pair_candidate {
                let fresh_delta = hub.fee_delta(&tx.compute_txid());
                let utxo = hub.utxo_provider();
                if hub.lock_read().parent_clears_floor(&tx, &utxo, fresh_delta) {
                    return PrepareFailStep::LoneRetry(tx);
                }
                log_invalid_parent_drop(&hub.lock_read(), &tx, &e);
                hub.note_if_accept_failure(&tx, &e, origin);
                hub.erase_pooled_orphans_of_resent_parent(&tx, &e, origin);
                return PrepareFailStep::Pair {
                    tx,
                    child,
                    peer,
                    parent_err: e,
                };
            }
            log_invalid_parent_drop(&hub.lock_read(), &tx, &e);
            hub.note_if_accept_failure(&tx, &e, origin);
            hub.erase_pooled_orphans_of_resent_parent(&tx, &e, origin);
            PrepareFailStep::Done(e)
        })
        .await;
        match step {
            PrepareFailStep::LoneRetry(tx) => {
                Box::pin(self.accept_with_utxo_async_inner(tx, origin, mark, path, None, false))
                    .await
            }
            PrepareFailStep::Pair {
                tx,
                child,
                peer,
                parent_err,
            } => {
                let mut budget = MAX_1P1C_CANDIDATES_PER_PARENT;
                match self
                    .admit_waiting_pair_work(
                        &tx,
                        child,
                        origin,
                        mark,
                        peer,
                        parent_err,
                        &mut budget,
                    )
                    .await
                {
                    Ok(r) => {
                        let hub = Arc::clone(self);
                        crate::reactor::off_pool(move || {
                            let us = t0.elapsed().as_micros() as u64;
                            hub.meter_accept_wall(us, true);
                            Ok(r)
                        })
                        .await
                    }
                    Err(pair_err) => {
                        let hub = Arc::clone(self);
                        crate::reactor::off_pool(move || {
                            let us = t0.elapsed().as_micros() as u64;
                            hub.meter_accept_stages(lock_us, stages);
                            hub.finish_accept_err(us, pair_err)
                        })
                        .await
                    }
                }
            }
            PrepareFailStep::Done(e) => {
                let hub = Arc::clone(self);
                crate::reactor::off_pool(move || {
                    let us = t0.elapsed().as_micros() as u64;
                    hub.meter_accept_stages(lock_us, stages);
                    hub.finish_accept_err(us, e)
                })
                .await
            }
        }
    }

    /// Core `ReceivedTx` fast-path for a peer resending a parent whose wtxid is
    /// already in `recent_rejects_reconsiderable`.
    async fn try_resent_reconsiderable_parent_work(
        self: &Arc<Self>,
        parent: &Transaction,
        origin: TxOrigin,
        mark: AdmitUnbroadcast,
        peer: u64,
        delta: i64,
        t0: Instant,
    ) -> Option<Result<AcceptResult, AcceptError>> {
        let hub = Arc::clone(self);
        let parent_c = parent.clone();
        let step = crate::reactor::off_pool_budgeted(move || {
            let utxo = hub.utxo_provider();
            hub.resent_parent_step(&parent_c, &utxo, peer, delta)
        })
        .await;
        match step {
            ResentStep::FallThrough => None,
            ResentStep::Done(err) => {
                let hub = Arc::clone(self);
                Some(
                    crate::reactor::off_pool(move || {
                        let us = t0.elapsed().as_micros() as u64;
                        hub.finish_accept_err(us, err)
                    })
                    .await,
                )
            }
            ResentStep::Pair { child, floor_err } => {
                let mut budget = MAX_1P1C_CANDIDATES_PER_PARENT;
                match self
                    .admit_waiting_pair_work(
                        parent,
                        child,
                        origin,
                        mark,
                        peer,
                        floor_err,
                        &mut budget,
                    )
                    .await
                {
                    Ok(r) => {
                        let hub = Arc::clone(self);
                        Some(
                            crate::reactor::off_pool(move || {
                                let us = t0.elapsed().as_micros() as u64;
                                hub.meter_accept_wall(us, true);
                                Ok(r)
                            })
                            .await,
                        )
                    }
                    Err(err) => {
                        let hub = Arc::clone(self);
                        Some(
                            crate::reactor::off_pool(move || {
                                let us = t0.elapsed().as_micros() as u64;
                                hub.finish_accept_err(us, err)
                            })
                            .await,
                        )
                    }
                }
            }
        }
    }

    /// Evaluate `(parent, child)` as 1p1c (Core `Find1P1CPackage`), sharing
    /// `remaining` (initialized from [`MAX_1P1C_CANDIDATES_PER_PARENT`]) across
    /// retries and across announcers during orphan promotion.
    #[allow(clippy::too_many_arguments)] // one pair plus its admit context and shared retry budget
    async fn admit_waiting_pair_work(
        self: &Arc<Self>,
        parent: &Transaction,
        mut child: Transaction,
        origin: TxOrigin,
        mark: AdmitUnbroadcast,
        peer: u64,
        parent_err: AcceptError,
        remaining: &mut usize,
    ) -> Result<AcceptResult, AcceptError> {
        let mut skipped = Vec::new();
        while *remaining > 0 {
            *remaining -= 1;
            let key = package_hash(parent, &child);
            let hub = Arc::clone(self);
            let parent_c = parent.clone();
            let child_c = child.clone();
            let check = crate::reactor::off_pool_budgeted(move || {
                let utxo = hub.utxo_provider();
                hub.check_pair_floor(&parent_c, &child_c, &utxo, key)
            })
            .await;
            let floor = match check {
                PairFloorStep::Ready { floor } => floor,
                PairFloorStep::StopParentErr => return Err(parent_err),
                PairFloorStep::SkipRetryNext { skip_wtxid } => {
                    if let Some(w) = skip_wtxid {
                        skipped.push(w);
                    }
                    if *remaining > 0 {
                        let hub = Arc::clone(self);
                        let parent_c = parent.clone();
                        let skipped_c = skipped.clone();
                        if let Some(next) = crate::reactor::off_pool(move || {
                            hub.waiting_spender_for(&parent_c, peer, &skipped_c)
                        })
                        .await
                        {
                            child = next;
                            continue;
                        }
                    }
                    return Err(parent_err);
                }
            };
            match self
                .admit_pair_work(parent.clone(), &child, origin, mark, floor)
                .await
            {
                PairOutcome::Admitted => {
                    let hub = Arc::clone(self);
                    let pid = parent.compute_txid();
                    return crate::reactor::off_pool(move || hub.live_accept_result(&pid))
                        .await
                        .ok_or(parent_err);
                }
                PairOutcome::ParentFailed(err) => return Err(err),
                PairOutcome::ChildFailed(err) => {
                    let hub = Arc::clone(self);
                    let parent_c = parent.clone();
                    let child_f = child.clone();
                    let skipped_c = skipped.clone();
                    let can_retry = *remaining > 0;
                    let next_candidate = crate::reactor::off_pool(move || {
                        let retry_next =
                            hub.finish_pair_child_failure(&parent_c, &child_f, key, &err);
                        if retry_next && can_retry {
                            hub.waiting_spender_for(&parent_c, peer, &skipped_c)
                        } else {
                            None
                        }
                    })
                    .await;
                    if let Some(next) = next_candidate {
                        child = next;
                        continue;
                    }
                    return Err(parent_err);
                }
            }
        }
        Err(parent_err)
    }

    /// Stage `parent` and `child` scripts off-lock (child seeing `parent` via
    /// `TestedMembers`), then commit, trim, and publish both atomically under
    /// one write lock with synchronous in-lock rollback.
    async fn admit_pair_work(
        self: &Arc<Self>,
        parent: Transaction,
        child: &Transaction,
        origin: TxOrigin,
        mark: AdmitUnbroadcast,
        floor: u64,
    ) -> PairOutcome {
        let mut stages = rbitcoin_mempool::AcceptStageUs::default();
        let mut lock_us = 0u64;
        let prep_p = match self
            .stage_scripts(
                &parent,
                Self::pair_parent_spec(),
                None,
                &mut stages,
                &mut lock_us,
            )
            .await
        {
            Ok(p) => p,
            Err(e) => {
                let hub = Arc::clone(self);
                let parent_f = parent.clone();
                let e = crate::reactor::off_pool(move || {
                    if !matches!(e, AcceptError::MissingPrevout(_)) {
                        hub.note_if_accept_failure(&parent_f, &e, origin);
                    }
                    e
                })
                .await;
                return PairOutcome::ParentFailed(e);
            }
        };
        let mut tested = rbitcoin_mempool::TestedMembers::default();
        tested.push(Arc::new(parent.clone()));
        tested.note_replaced(prep_p.staged_replaced.iter().copied());
        let prep_c = match self
            .stage_scripts(
                child,
                Self::pair_child_spec(floor),
                Some(Arc::new(tested)),
                &mut stages,
                &mut lock_us,
            )
            .await
        {
            Ok(p) => p,
            Err(e) => {
                let hub = Arc::clone(self);
                let child_f = child.clone();
                let e = crate::reactor::off_pool(move || {
                    if !matches!(e, AcceptError::MissingPrevout(_)) {
                        hub.note_if_pair_child_failure(&child_f, &e, origin);
                    }
                    hub.meter_accept_stages(lock_us, stages);
                    e
                })
                .await;
                return PairOutcome::ChildFailed(e);
            }
        };
        let hub = Arc::clone(self);
        let parent_c = Arc::new(parent.clone());
        let child_c = Arc::new(child.clone());
        let child_wtxid = child.compute_wtxid();
        let (outcome, dirty, chunk_fees, promoted) = crate::reactor::off_pool_budgeted(move || {
            let utxo = hub.utxo_provider();
            let sample_p = hub.sample_chain_coins(&parent_c, &utxo);
            let sample_c =
                hub.sample_chain_coins_after(&child_c, &utxo, &[parent_c.compute_txid()]);
            let accept_secs = hub.relay_now_secs();
            let (outcome, dirty, chunk_fees, promoted, anns) = {
                let mut g = hub.lock_write();
                g.last_accept_stages = stages;
                let (p_commit, victims_p) = hub.commit_rechecked_batch(
                    &mut g,
                    Arc::clone(&parent_c),
                    prep_p,
                    &utxo,
                    accept_secs,
                    &sample_p,
                );
                let parent_res = match p_commit.result {
                    Ok(r) => r,
                    Err(e) => {
                        let unsaved = if p_commit.failed_evict.is_empty() {
                            false
                        } else {
                            let u = hub.unindex_txids(&p_commit.failed_evict).1;
                            hub.note_template_update();
                            u
                        };
                        g.sync_deaths();
                        hub.publish_fee_floor_in(&g);
                        return (
                            PairOutcome::ParentFailed(e),
                            UnbroadcastDirty {
                                added: false,
                                dropped: unsaved,
                            },
                            Vec::new(),
                            None,
                        );
                    }
                };
                let (c_commit, victims_c) = hub.commit_rechecked_batch(
                    &mut g,
                    Arc::clone(&child_c),
                    prep_c,
                    &utxo,
                    accept_secs,
                    &sample_c,
                );
                let child_res = match c_commit.result {
                    Ok(r) => r,
                    Err(e) => {
                        let mut gone = p_commit.failed_evict;
                        gone.extend(c_commit.failed_evict);
                        gone.extend(parent_res.evicted.iter().copied());
                        gone.extend(g.rollback_batch(std::slice::from_ref(&parent_res), victims_p));
                        let absent: Vec<Txid> =
                            gone.into_iter().filter(|t| !g.graph.contains(t)).collect();
                        let unsaved = hub.unindex_txids(&absent).1;
                        if !absent.is_empty() {
                            hub.note_template_update();
                        }
                        hub.publish_fee_floor_in(&g);
                        return (
                            PairOutcome::ChildFailed(e),
                            UnbroadcastDirty {
                                added: false,
                                dropped: unsaved,
                            },
                            Vec::new(),
                            None,
                        );
                    }
                };
                let parent_id = parent_res.txid;
                let child_id = child_res.txid;
                let trim_gone = g.evict_to_budget();
                if !g.graph.contains(&parent_id) || !g.graph.contains(&child_id) {
                    let mut all_victims = victims_p;
                    all_victims.extend(victims_c);
                    let mut gone = trim_gone;
                    gone.extend(parent_res.evicted.iter().copied());
                    gone.extend(child_res.evicted.iter().copied());
                    gone.extend(g.rollback_batch(&[parent_res, child_res], all_victims));
                    let absent: Vec<Txid> =
                        gone.into_iter().filter(|t| !g.graph.contains(t)).collect();
                    let unsaved = hub.unindex_txids(&absent).1;
                    if !absent.is_empty() {
                        hub.note_template_update();
                    }
                    hub.publish_fee_floor_in(&g);
                    (
                        PairOutcome::ChildFailed(AcceptError::Policy("mempool min fee")),
                        UnbroadcastDirty {
                            added: false,
                            dropped: unsaved,
                        },
                        Vec::new(),
                        None,
                        None,
                    )
                } else {
                    g.sync_deaths();
                    let (trim_removed, mut unsaved) = hub.unindex_txids(&trim_gone);
                    if !trim_gone.is_empty() {
                        hub.note_template_update();
                    }
                    if matches!(origin, TxOrigin::Relay(Some(_)))
                        && !g.orphanage.is_in_flight(&child_wtxid)
                    {
                        g.orphanage.remove_wtxid(&child_wtxid);
                    }
                    let mut dirty = hub.note_committed_inner(
                        &mut g,
                        &parent_c,
                        origin,
                        mark,
                        &Ok(parent_res.clone()),
                        true,
                    );
                    let d_c = hub.note_committed_inner(
                        &mut g,
                        &child_c,
                        origin,
                        AdmitUnbroadcast::Skip,
                        &Ok(child_res.clone()),
                        false,
                    );
                    dirty.added |= d_c.added;
                    dirty.dropped |= d_c.dropped;
                    let (u_p, ann_p) = hub.publish_in_lock(
                        &g,
                        &parent_c,
                        &parent_res,
                        &p_commit.prevouts,
                        &trim_removed,
                    );
                    let (u_c, ann_c) =
                        hub.publish_in_lock(&g, &child_c, &child_res, &c_commit.prevouts, &[]);
                    unsaved |= u_p | u_c;
                    dirty.dropped |= unsaved;
                    let chunk_fees = Self::chunk_fees_in(&g, &[parent_id, child_id]);
                    hub.publish_fee_floor_in(&g);
                    (
                        PairOutcome::Admitted,
                        dirty,
                        chunk_fees,
                        Some((parent_id, child_id)),
                        Some([ann_p, ann_c]),
                    )
                }
            };
            if let Some(anns) = anns {
                for ann in anns {
                    hub.emit_announce(ann);
                }
            }
            (outcome, dirty, chunk_fees, promoted)
        })
        .await;
        let hub = Arc::clone(self);
        let parent_f = parent;
        let child_f = child.clone();
        let outcome = crate::reactor::off_pool(move || {
            dirty.persist_in(&hub);
            hub.meter_accept_stages(lock_us, stages);
            match &outcome {
                PairOutcome::Admitted => {
                    hub.note_fee_flow_rates(&chunk_fees);
                    let _ = hub.expire_stale();
                }
                PairOutcome::ParentFailed(e) if !matches!(e, AcceptError::MissingPrevout(_)) => {
                    hub.note_if_accept_failure(&parent_f, e, origin);
                }
                PairOutcome::ChildFailed(e) if !matches!(e, AcceptError::MissingPrevout(_)) => {
                    hub.note_if_pair_child_failure(&child_f, e, origin);
                }
                _ => {}
            }
            outcome
        })
        .await;
        if let Some((pid, cid)) = promoted {
            self.promote_orphans_async(pid).await;
            self.promote_orphans_async(cid).await;
        }
        outcome
    }

    /// Package accept. Each member's scripts are staged off-lock, then the
    /// whole package commits, trims, and publishes atomically under one write
    /// lock with synchronous in-lock rollback.
    pub async fn accept_package_async(
        self: &Arc<Self>,
        txs: Vec<Transaction>,
    ) -> Result<Vec<AcceptResult>, PackageReject> {
        let hub = Arc::clone(self);
        crate::reactor::spawn_with_store_budget(async move {
            let _lane = hub.api_lane().await;
            let accepted = hub.admit_package_work(txs).await?;
            let ids: Vec<Txid> = accepted.iter().map(|r| r.txid).collect();
            let hub_k = Arc::clone(&hub);
            crate::reactor::off_pool(move || hub_k.kick_isolated_if_live(&ids)).await;
            Ok(accepted)
        })
        .await
        .expect("package accept")
    }

    /// Stage every member off-lock, then commit, trim, and publish atomically
    /// under one write lock.
    async fn admit_package_work(
        self: &Arc<Self>,
        txs: Vec<Transaction>,
    ) -> Result<Vec<AcceptResult>, PackageReject> {
        let hub = Arc::clone(self);
        let txs_shape = txs.clone();
        let (member_min, package) = crate::reactor::off_pool_budgeted(move || {
            Self::check_package_shape(&txs_shape)?;
            let package = PackageMembers::new(&txs_shape)?;
            let utxo = hub.utxo_provider();
            let g = hub.lock_read();
            let sat_kvb = g.mempool_min_fee_sat_kvb();
            let bps = g.graph.bytes_per_sigop();
            let member_min = if g.package_meets_min_relay(&txs_shape, &utxo, sat_kvb, bps) {
                Some(0)
            } else {
                None
            };
            Ok::<_, AcceptError>((member_min, package))
        })
        .await
        .map_err(PackageReject::whole)?;
        let t0 = Instant::now();
        let mut stages = rbitcoin_mempool::AcceptStageUs::default();
        let mut lock_us = 0u64;
        let mut tested = rbitcoin_mempool::TestedMembers::default();
        let mut staged: Vec<rbitcoin_mempool::PreparedAdmit> = Vec::with_capacity(txs.len());
        for tx in &txs {
            let id = tx.compute_txid();
            let spec = AdmitSpec {
                report_orphans: true,
                fee_delta: rbitcoin_mempool::IncomingDelta::FromSnapshot,
                time_prepare_lock: true,
                min_relay: member_min,
                waive: false,
                sibling_eviction: rbitcoin_mempool::SiblingEviction::for_package(txs.len()),
                replacement: rbitcoin_mempool::Replacement::Priced,
            };
            let prep = match self
                .stage_scripts_scoped(
                    tx,
                    spec,
                    Some(Arc::new(tested.clone())),
                    Some(Arc::clone(&package)),
                    &mut stages,
                    &mut lock_us,
                )
                .await
            {
                Ok(p) => p,
                Err(e) => {
                    let hub = Arc::clone(self);
                    let e = crate::reactor::off_pool(move || {
                        let us = t0.elapsed().as_micros() as u64;
                        hub.meter_accept_stages(lock_us, stages);
                        hub.note_accept_failure(us, e)
                    })
                    .await;
                    return Err(PackageReject::member(id, e));
                }
            };
            tested.push(Arc::new(tx.clone()));
            tested.note_replaced(prep.staged_replaced.iter().copied());
            staged.push(prep);
        }
        let hub = Arc::clone(self);
        let txs_c = txs;
        let (result, dirty, chunk_fees, stages_out, lock_out) =
            crate::reactor::off_pool_budgeted(move || {
                let utxo = hub.utxo_provider();
                let bodies: Vec<Arc<Transaction>> =
                    txs_c.iter().map(|t| Arc::new(t.clone())).collect();
                let mut seen_txids: Vec<Txid> = Vec::with_capacity(bodies.len());
                let samples: Vec<SampledCoins> = bodies
                    .iter()
                    .map(|b| {
                        let s = hub.sample_chain_coins_after(b, &utxo, &seen_txids);
                        seen_txids.push(b.compute_txid());
                        s
                    })
                    .collect();
                let accept_secs = hub.relay_now_secs();
                let t_lock = Instant::now();
                let (result, dirty, chunk_fees, stages_out, anns) = {
                    let mut g = hub.lock_write();
                    g.last_accept_stages = stages;
                    let mut accepted: Vec<AcceptResult> = Vec::with_capacity(bodies.len());
                    let mut prevouts: Vec<Vec<TxOut>> = Vec::with_capacity(bodies.len());
                    let mut all_victims: Vec<rbitcoin_mempool::UnlinkedVictim> = Vec::new();
                    let mut fail: Option<(Txid, AcceptError, Vec<Txid>)> = None;
                    for ((body, prep), sample) in bodies.iter().zip(staged).zip(samples.iter()) {
                        let (committed, victims) = hub.commit_rechecked_batch(
                            &mut g,
                            Arc::clone(body),
                            prep,
                            &utxo,
                            accept_secs,
                            sample,
                        );
                        match committed.result {
                            Ok(r) => {
                                prevouts.push(committed.prevouts);
                                accepted.push(r);
                                all_victims.extend(victims);
                            }
                            Err(e) => {
                                fail = Some((body.compute_txid(), e, committed.failed_evict));
                                break;
                            }
                        }
                    }
                    if let Some((id, e, failed_evict)) = fail {
                        let mut gone: Vec<Txid> = failed_evict;
                        for r in &accepted {
                            gone.extend(r.evicted.iter().copied());
                        }
                        gone.extend(g.rollback_batch(&accepted, all_victims));
                        let absent: Vec<Txid> =
                            gone.into_iter().filter(|t| !g.graph.contains(t)).collect();
                        let unsaved = hub.unindex_txids(&absent).1;
                        if !absent.is_empty() {
                            hub.note_template_update();
                        }
                        hub.publish_fee_floor_in(&g);
                        (
                            Err(PackageReject::member(id, e)),
                            UnbroadcastDirty {
                                added: false,
                                dropped: unsaved,
                            },
                            Vec::new(),
                            g.last_accept_stages,
                            Vec::new(),
                        )
                    } else {
                        let trim_gone = g.evict_to_budget();
                        if accepted.iter().any(|r| !g.graph.contains(&r.txid)) {
                            let mut gone = trim_gone;
                            for r in &accepted {
                                gone.extend(r.evicted.iter().copied());
                            }
                            gone.extend(g.rollback_batch(&accepted, all_victims));
                            let absent: Vec<Txid> =
                                gone.into_iter().filter(|t| !g.graph.contains(t)).collect();
                            let unsaved = hub.unindex_txids(&absent).1;
                            if !absent.is_empty() {
                                hub.note_template_update();
                            }
                            hub.publish_fee_floor_in(&g);
                            (
                                Err(PackageReject::whole(AcceptError::Policy("mempool full"))),
                                UnbroadcastDirty {
                                    added: false,
                                    dropped: unsaved,
                                },
                                Vec::new(),
                                g.last_accept_stages,
                                Vec::new(),
                            )
                        } else {
                            g.sync_deaths();
                            let (trim_removed, mut unsaved) = hub.unindex_txids(&trim_gone);
                            if !trim_gone.is_empty() {
                                hub.note_template_update();
                            }
                            let ids_for_fee: Vec<Txid> = accepted.iter().map(|r| r.txid).collect();
                            let chunk_fees = Self::chunk_fees_in(&g, &ids_for_fee);
                            let mut dirty = UnbroadcastDirty::default();
                            let mut anns = Vec::with_capacity(accepted.len());
                            for (i, ((body, r), prev)) in bodies
                                .iter()
                                .zip(accepted.iter())
                                .zip(prevouts.iter())
                                .enumerate()
                            {
                                let d = hub.note_committed(
                                    &mut g,
                                    body,
                                    TxOrigin::Local,
                                    AdmitUnbroadcast::Skip,
                                    &Ok(r.clone()),
                                );
                                dirty.added |= d.added;
                                dirty.dropped |= d.dropped;
                                let extra = if i == 0 { trim_removed.as_slice() } else { &[] };
                                let (u, ann) = hub.publish_in_lock(&g, body, r, prev, extra);
                                unsaved |= u;
                                anns.push(ann);
                            }
                            dirty.dropped |= unsaved;
                            hub.publish_fee_floor_in(&g);
                            (Ok(accepted), dirty, chunk_fees, g.last_accept_stages, anns)
                        }
                    }
                };
                let lock_out = lock_us.saturating_add(t_lock.elapsed().as_micros() as u64);
                for ann in anns {
                    hub.emit_announce(ann);
                }
                (result, dirty, chunk_fees, stages_out, lock_out)
            })
            .await;
        let us = t0.elapsed().as_micros() as u64;
        let hub = Arc::clone(self);
        let result = crate::reactor::off_pool(move || {
            dirty.persist_in(&hub);
            hub.meter_accept_stages(lock_out, stages_out);
            match result {
                Ok(accepted) => {
                    hub.note_fee_flow_rates(&chunk_fees);
                    let per = us / (accepted.len().max(1) as u64);
                    for _ in 0..accepted.len() {
                        hub.meter_accept_wall(per, true);
                    }
                    Ok(accepted)
                }
                Err(rej) => Err(PackageReject {
                    member: rej.member,
                    error: hub.note_accept_failure(us, rej.error),
                }),
            }
        })
        .await;
        match result {
            Ok(accepted) => {
                for r in &accepted {
                    self.promote_orphans_async(r.txid).await;
                }
                Ok(accepted)
            }
            Err(rej) => Err(rej),
        }
    }

    /// The API script lane. Hidden: tests hold it.
    #[doc(hidden)]
    pub fn api_script_lane(&self) -> Arc<tokio::sync::Semaphore> {
        Arc::clone(&self.api_script_lane)
    }

    /// Held for one API admit or test, scripts included.
    async fn api_lane(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        Arc::clone(&self.api_script_lane).acquire_owned().await.ok()
    }

    /// Prepare + scripts + RBF checks, on a task the request cannot cancel:
    /// its API lane permit is held until the scripts end, not until the
    /// caller drops.
    pub async fn test_accept_async(
        self: &Arc<Self>,
        tx: Transaction,
        tested: Option<Arc<rbitcoin_mempool::TestedMembers>>,
    ) -> Result<AcceptResult, AcceptError> {
        let hub = Arc::clone(self);
        crate::reactor::finish_join(
            crate::reactor::spawn_with_store_budget(async move {
                let _lane = hub.api_lane().await;
                hub.test_accept_work(tx, tested).await
            })
            .await,
            "tx test",
        )
    }

    async fn test_accept_work(
        self: &Arc<Self>,
        tx: Transaction,
        tested: Option<Arc<rbitcoin_mempool::TestedMembers>>,
    ) -> Result<AcceptResult, AcceptError> {
        let t0 = Instant::now();
        let spec = test_accept_spec(tested.is_some());
        let mut stages = rbitcoin_mempool::AcceptStageUs::default();
        let mut lock_us = 0u64;
        let prep = match self
            .stage_scripts(&tx, spec, tested, &mut stages, &mut lock_us)
            .await
        {
            Ok(p) => p,
            Err(e) => {
                let hub = Arc::clone(self);
                return crate::reactor::off_pool(move || {
                    let us = t0.elapsed().as_micros() as u64;
                    hub.meter_accept_stages(lock_us, stages);
                    hub.finish_accept_err(us, e)
                })
                .await;
            }
        };
        let hub = Arc::clone(self);
        crate::reactor::off_pool(move || {
            let deltas = hub.snapshot_fee_deltas();
            let t_lock = Instant::now();
            let g = hub.lock_read();
            let result = g.evaluate_after_script_with_deltas(&tx, prep, &deltas);
            lock_us = lock_us.saturating_add(t_lock.elapsed().as_micros() as u64);
            drop(g);
            let us = t0.elapsed().as_micros() as u64;
            hub.meter_accept_stages(lock_us, stages);
            match result {
                Ok(r) => Ok(r),
                Err(e) => hub.finish_accept_err(us, e),
            }
        })
        .await
    }

    #[doc(hidden)]
    pub fn note_fee_flow_admit(&self, weight: u64, fee_sat: u64) {
        let rate = rbitcoin_consensus::policy::fee_rate_sat_per_kvb(fee_sat, weight);
        self.note_fee_flow_rate(weight, rate);
    }

    fn note_fee_flow_rate(&self, weight: u64, rate_sat_per_kvb: u64) {
        if weight == 0 {
            return;
        }
        if let Ok(mut m) = self.fee_flow.lock() {
            m.note_admit(weight, rate_sat_per_kvb, Instant::now());
        }
        self.mark_fee_dirty();
    }

    /// One fee-flow sample per mining chunk that contains a tx in `txids`.
    ///
    /// The rate is the chunk the template mines. The weight is only the
    /// members in `txids`, so a child that joins a parent already metered
    /// does not sample that parent again.
    fn chunk_fees_in(g: &ActiveMempool, txids: &[Txid]) -> Vec<(u64, u64)> {
        let want: std::collections::BTreeSet<Txid> = txids.iter().copied().collect();
        let mut seen = std::collections::BTreeSet::new();
        let mut out = Vec::new();
        for txid in &want {
            let Some(cluster) = g.graph.cluster_of(txid) else {
                continue;
            };
            for ch in cluster.chunks {
                let Some(key) = ch.txids.first().copied() else {
                    continue;
                };
                if !seen.insert(key) {
                    continue;
                }
                let weight: u64 = ch
                    .txids
                    .iter()
                    .filter(|t| want.contains(*t))
                    .map(|t| g.graph.adjusted_weight_of(t))
                    .sum();
                if weight == 0 {
                    continue;
                }
                out.push((weight, ch.fee_rate_sat_per_kvb()));
            }
        }
        out
    }

    fn note_fee_flow_rates(&self, admits: &[(u64, u64)]) {
        for &(weight, rate) in admits {
            self.note_fee_flow_rate(weight, rate);
        }
    }

    #[doc(hidden)]
    pub fn mark_fee_dirty(&self) {
        self.fee_dirty.store(true, Ordering::Release);
        self.tx_snap_dirty.store(true, Ordering::Release);
    }

    /// Map API target blocks → engine depth. `0` is the 1-block horizon.
    /// Targets 1 and 2 stay on the curve (`fee-target-curve`).
    #[doc(hidden)]
    pub fn fee_depth(target_blocks: u32) -> u32 {
        if target_blocks == 0 {
            Self::DEFAULT_HORIZON_BLOCKS
        } else {
            target_blocks
        }
    }

    /// Lazy singleflight refresh when dirty or older than [`FEE_SNAPSHOT_MAX_AGE`].
    #[doc(hidden)]
    pub fn maybe_refresh_fee_snapshot(&self) {
        let snap = self.fee_snapshot.load_full();
        self.singleflight_if_stale(
            snap.computed_at,
            self.fee_dirty.load(Ordering::Acquire),
            &self.fee_refreshing,
            Self::refresh_fee_snapshot,
        );
    }

    /// Stale-or-dirty gate shared by the fee and tx snapshots. The refresh body stays with the caller.
    #[doc(hidden)]
    pub fn singleflight_if_stale(
        &self,
        computed_at: Instant,
        dirty: bool,
        refreshing: &AtomicBool,
        refresh: fn(&Self),
    ) {
        if !is_stale(computed_at, Instant::now(), dirty, FEE_SNAPSHOT_MAX_AGE) {
            return;
        }
        if refreshing
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            // Another thread is refreshing; callers use the previous Arc.
            return;
        }
        refresh(self);
        refreshing.store(false, Ordering::Release);
    }

    /// One graph linearize under short read lock, then pure math off-lock → publish.
    #[doc(hidden)]
    pub fn refresh_fee_snapshot(&self) {
        // Clear before the pool read, not after the publish: a mark that lands
        // while this reads stays set for the next refresh.
        self.fee_dirty.store(false, Ordering::Release);
        let t0 = Instant::now();
        let (chunks, chunk_raw_vsize, count, vsize, total_fee) = {
            let g = self.lock_read();
            // The snapshot outlives the guard, so it keeps its own copy.
            let chunks = g.graph.mining_chunks_best_first().to_vec();
            let chunk_raw_vsize = chunks
                .iter()
                .map(|c| {
                    c.txids
                        .iter()
                        .filter_map(|t| g.graph.get(t))
                        .map(|e| e.weight.saturating_add(3) / 4)
                        .sum()
                })
                .collect();
            let mut count = 0usize;
            let mut vsize = 0u64;
            let mut total_fee = 0u64;
            for (_, e) in g.graph.iter() {
                count += 1;
                total_fee = total_fee.saturating_add(e.fee_sat);
                vsize = vsize.saturating_add(e.weight.saturating_add(3) / 4);
            }
            (chunks, chunk_raw_vsize, count, vsize, total_fee)
        };

        let now = Instant::now();
        let (inflow, alpha) = match self.fee_flow.lock() {
            Ok(mut flow) => {
                let alpha = flow.fullness(now);
                (Some(flow.admit_rates_wu_s(now)), alpha)
            }
            Err(_) => (None, 0.0),
        };
        let candidates = fine_candidate_rates();
        let stock = StockAbove::from_best_first(&chunks);
        let min_r = rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB;
        let confirm_floor = self.confirm_memory_floor_sat_per_kvb();
        let history = self.block_p10_history.lock().unwrap().rates();

        let mut ordered: Vec<(u32, Option<u64>)> = Vec::with_capacity(FEE_SNAPSHOT_DEPTHS.len());
        for &depth in FEE_SNAPSHOT_DEPTHS {
            let target_wu = u64::from(depth).saturating_mul(BLOCK_WEIGHT_WU);
            let frontier = frontier_feerate_from_chunks(&chunks, target_wu);
            let projected = inflow
                .as_ref()
                .and_then(|inf| min_rate_for_capacity(|r| stock.above(r), inf, depth, &candidates));
            let flow = flow_for_depth(projected, frontier, depth);
            let hist = history.get(&depth).copied().flatten();
            let rate = published_depth_rate(depth, alpha, flow, frontier, hist, confirm_floor);
            ordered.push((depth, rate.map(|r| r.max(min_r))));
        }
        let decile = fullness_decile(alpha);
        self.log_fee_readiness(decile, &history);
        let mut held: Vec<Option<u64>> = ordered.iter().map(|(_, r)| *r).collect();
        hold_defined_then_monotone(&mut held);

        self.fee_snapshot.store(Arc::new(FeeSnapshot {
            depth_rates_sat_kvb: held,
            chunks,
            chunk_raw_vsize,
            count,
            vsize,
            total_fee,
            flow_fullness: alpha,
            computed_at: t0,
        }));
    }

    /// Lazy singleflight rebuild of the live-tx snapshot.
    #[doc(hidden)]
    pub fn maybe_refresh_tx_snapshot(&self) {
        let snap = self.tx_snapshot.load_full();
        self.singleflight_if_stale(
            snap.computed_at,
            self.tx_snap_dirty.load(Ordering::Acquire),
            &self.tx_snap_refreshing,
            Self::refresh_tx_snapshot,
        );
    }

    #[doc(hidden)]
    pub fn refresh_tx_snapshot(&self) {
        // Clear before the pool read, as in `refresh_fee_snapshot`.
        self.tx_snap_dirty.store(false, Ordering::Release);
        let t0 = Instant::now();
        let old = self.tx_snapshot.load_full();
        let live = self.list_live_meta();
        let mut entries: Vec<MempoolTxSnapEntry> = live
            .into_iter()
            .filter_map(|(txid, fee_sat, weight)| {
                if let Some(old_e) = old.get(&txid) {
                    let json = std::sync::OnceLock::new();
                    if old_e.fee_sat == fee_sat {
                        if let Some(s) = old_e.json.get() {
                            let _ = json.set(s.clone());
                        }
                    }
                    return Some(MempoolTxSnapEntry {
                        txid,
                        fee_sat,
                        weight,
                        tx: Arc::clone(&old_e.tx),
                        json,
                    });
                }
                let tx = self.get_tx(&txid)?;
                Some(MempoolTxSnapEntry {
                    txid,
                    fee_sat,
                    weight,
                    tx: Arc::new(tx),
                    json: std::sync::OnceLock::new(),
                })
            })
            .collect();
        entries.sort_by_key(|a| a.txid);
        self.tx_snapshot.store(Arc::new(MempoolTxSnapshot {
            entries,
            computed_at: t0,
        }));
    }

    /// Txid-sorted live mempool snapshot (Arc). Does not take the admit write lock.
    pub fn mempool_tx_snapshot(&self) -> Arc<MempoolTxSnapshot> {
        self.maybe_refresh_tx_snapshot();
        self.tx_snapshot.load_full()
    }

    /// Live count / vsize / total_fee from the published fee snapshot (GET `/mempool`).
    ///
    /// Request path is one Arc load after the existing fee-engine singleflight.
    /// Does not clone bodies or walk the live graph.
    pub fn mempool_live_totals(&self) -> (usize, u64, u64) {
        self.maybe_refresh_fee_snapshot();
        let snap = self.fee_snapshot.load();
        (snap.count, snap.vsize, snap.total_fee)
    }

    /// Meter a failed admit and hand the error back. Soft outcomes (already
    /// in the pool, orphan, full) are not rejects.
    fn note_accept_failure(&self, us: u64, e: AcceptError) -> AcceptError {
        let hard = !matches!(
            e,
            AcceptError::Duplicate(_)
                | AcceptError::Orphaned { .. }
                | AcceptError::Policy("mempool full")
        );
        if hard {
            self.meter_accept_wall(us, false);
        } else {
            let mut m = self.meter_accept.lock().unwrap_or_else(|p| p.into_inner());
            m.wall_us = m.wall_us.saturating_add(us);
        }
        e
    }

    #[doc(hidden)]
    pub fn finish_accept_err(&self, us: u64, e: AcceptError) -> Result<AcceptResult, AcceptError> {
        Err(self.note_accept_failure(us, e))
    }

    /// Count / weight / topo checks for `submitpackage` / `POST /txs/package`.
    pub fn check_package_shape(txs: &[Transaction]) -> Result<(), AcceptError> {
        ActiveMempool::check_package_shape(txs)
    }

    /// Core `IsChildWithParentsTree` (submitpackage topology).
    pub fn package_is_child_with_parents_tree(txs: &[Transaction]) -> bool {
        ActiveMempool::package_is_child_with_parents_tree(txs)
    }

    /// Core ancestor package size cap (count, not weight).
    pub fn max_package_count() -> usize {
        MAX_PACKAGE_COUNT
    }

    /// Pool transactions one `generate` may put in the first block.
    ///
    /// The live set is unchanged. RPC `generate` commits them once that block
    /// is accepted, before a later block of the same call is mined. Catch-up
    /// must not call this (that block stays coinbase-only).
    /// [`Self::remove_for_block`] drops nothing until maintenance has begun.
    pub fn select_generate_txs(&self, min_sat_kvb: u64) -> Vec<Transaction> {
        let deltas = self.snapshot_fee_deltas();
        let g = self.lock_write();
        let budget = g.template_budget(min_sat_kvb);
        let selected = g.select_block_template(budget, |id| deltas.get(&id).copied().unwrap_or(0));
        selected
            .into_iter()
            .map(|(tx, _sel)| Transaction::clone(tx.as_ref()))
            .collect()
    }

    /// Remove `txids` once the block that contains them has been accepted.
    ///
    /// Entries connect already removed are left alone, so their confirm-memory
    /// sample is not recorded twice. A failure before that block must not
    /// call this. A later block in the same `generate` can still fail.
    pub fn commit_generated_txids(&self, txids: &[Txid]) -> Result<(), AcceptError> {
        if txids.is_empty() {
            return Ok(());
        }
        let unsaved = {
            let mut g = self.lock_write();
            let bps = g.graph.bytes_per_sigop();
            for tid in txids {
                if let Some(e) = g.graph.get(tid) {
                    let rate = rbitcoin_consensus::policy::fee_rate_sat_per_kvb(
                        e.fee_sat,
                        e.adjusted_weight(bps),
                    );
                    self.push_confirm_memory(rate);
                }
            }
            let removed = g.remove_live_txids(txids, Removal::Committed(RemovalReason::Block))?;
            if removed > 0 {
                let absent: Vec<Txid> = txids
                    .iter()
                    .copied()
                    .filter(|t| !g.graph.contains(t))
                    .collect();
                let unsaved = self.unindex_txids(&absent).1;
                self.note_template_update();
                self.publish_fee_floor_in(&g);
                unsaved
            } else {
                false
            }
        };
        if unsaved {
            self.persist_unbroadcast_drop();
        }
        self.drop_mined_fee_deltas(txids);
        Ok(())
    }

    /// Remove confirmed txids (tip connect / archive confirm) and re-try orphans
    /// whose parents just confirmed (Query UTXO view).
    ///
    /// Samples removed entries' feerates into confirm-memory for the standard
    /// 10-minute fee estimate floor.
    ///
    /// **Strip is a no-op until pool maintenance has begun** (the connect that
    /// leaves IBD, or [`Self::set_relay_enabled`]`(true)`). Bulk IBD does not
    /// start maintenance, so catch-up is not paced by a large pool. Mined
    /// prioritisation deltas still drop, including a tx that already left
    /// the mempool and a block that removes nothing live.
    pub fn remove_for_block(self: &Arc<Self>, txids: &[Txid]) -> usize {
        if !self.pool_maintained() {
            self.drop_mined_fee_deltas(txids);
            return 0;
        }
        let n = self.unlink_block_txids(txids);
        self.promote_orphans_blocking(txids);
        self.finish_block_removal(txids);
        n
    }

    /// Pull mined txids out of the live set and unindex them before releasing
    /// the write lock. Does not promote.
    fn unlink_block_txids(&self, txids: &[Txid]) -> usize {
        let (n, unsaved) = {
            let mut g = self.lock_write();
            let bps = g.graph.bytes_per_sigop();
            for tid in txids {
                if let Some(e) = g.graph.get(tid) {
                    // Core `CBlockPolicyEstimator` records fee over the
                    // sigop-adjusted size, like the chunk frontier.
                    let rate = rbitcoin_consensus::policy::fee_rate_sat_per_kvb(
                        e.fee_sat,
                        e.adjusted_weight(bps),
                    );
                    self.push_confirm_memory(rate);
                }
            }
            let n = g
                .remove_live_txids(txids, Removal::Committed(RemovalReason::Block))
                .unwrap_or(0);
            let unsaved = if n > 0 {
                let absent: Vec<Txid> = txids
                    .iter()
                    .copied()
                    .filter(|t| !g.graph.contains(t))
                    .collect();
                let unsaved = self.unindex_txids(&absent).1;
                self.note_template_update();
                self.publish_fee_floor_in(&g);
                unsaved
            } else {
                false
            };
            (n, unsaved)
        };
        if unsaved {
            self.persist_unbroadcast_drop();
        }
        n
    }

    /// Drop orphans the block spent, then mined fee deltas.
    fn finish_block_removal(&self, txids: &[Txid]) {
        {
            let mut g = self.lock_write();
            g.erase_orphans_for_block(txids);
        }
        self.drop_mined_fee_deltas(txids);
    }

    /// Remove confirmed txids, then evict mempool txs that spend `spent`
    /// (block inputs that conflicted with the live set).
    pub fn remove_for_block_spent(self: &Arc<Self>, txids: &[Txid], spent: &[OutPoint]) -> usize {
        if !self.pool_maintained() {
            self.drop_mined_fee_deltas(txids);
            return 0;
        }
        if spent.is_empty() {
            return self.remove_for_block(txids);
        }
        let (n, gone, unsaved) = {
            let mut g = self.lock_write();
            let bps = g.graph.bytes_per_sigop();
            for tid in txids {
                if let Some(e) = g.graph.get(tid) {
                    let rate = rbitcoin_consensus::policy::fee_rate_sat_per_kvb(
                        e.fee_sat,
                        e.adjusted_weight(bps),
                    );
                    self.push_confirm_memory(rate);
                }
            }
            let (n, gone) = g
                .remove_block_txids(txids, spent)
                .unwrap_or((0, Vec::new()));
            let mut unsaved = false;
            if n > 0 {
                let absent: Vec<Txid> = txids
                    .iter()
                    .copied()
                    .filter(|t| !g.graph.contains(t))
                    .collect();
                unsaved |= self.unindex_txids(&absent).1;
            }
            let absent_gone: Vec<Txid> = gone
                .iter()
                .copied()
                .filter(|t| !g.graph.contains(t))
                .collect();
            unsaved |= self.unindex_txids(&absent_gone).1;
            if n > 0 || !absent_gone.is_empty() {
                self.note_template_update();
                self.publish_fee_floor_in(&g);
            }
            (n, gone, unsaved)
        };
        if unsaved {
            self.persist_unbroadcast_drop();
        }
        self.promote_orphans_blocking(txids);
        {
            let mut g = self.lock_write();
            g.erase_orphans_for_block(txids);
        }
        self.drop_mined_fee_deltas(txids);
        n + gone.len()
    }

    /// Unique txs parked waiting on missing parents.
    pub fn orphan_count(&self) -> usize {
        self.lock_read().orphan_count()
    }

    /// `(count, weight WU)` of the orphanage.
    pub fn orphan_stats(&self) -> (usize, u64) {
        let g = self.lock_read();
        (g.orphanage.len(), g.orphanage.total_weight())
    }

    pub fn orphan_snapshot(&self) -> Vec<rbitcoin_mempool::OrphanSnapshot> {
        self.lock_read().orphanage.snapshot()
    }

    /// Apply orphanage announcer updates on `rbtc-off-pool` after `on_tx`
    /// schedules parent fetches, so a contended mempool write lock never
    /// blocks a Tokio reactor worker. Extra announcers are added only while
    /// still registered in `parent_req.sessions`, so a disconnect cannot be
    /// undone by a delayed add.
    #[doc(hidden)]
    pub async fn finish_parked_orphan_announcers(
        self: &Arc<Self>,
        wtxid: Wtxid,
        add: Vec<u64>,
        remove_sender: Option<u64>,
    ) {
        if add.is_empty() && remove_sender.is_none() {
            return;
        }
        let mp = Arc::clone(self);
        crate::reactor::off_pool(move || {
            let mut g = mp.lock_write();
            if !add.is_empty() {
                let pr = mp.parent_req.lock().unwrap_or_else(|e| e.into_inner());
                for p in add {
                    if pr.sessions.contains(&p) {
                        let _ = g.orphanage.add_announcer(&wtxid, p);
                    }
                }
            }
            if let Some(s) = remove_sender {
                let _ = g.orphanage.remove_announcer(&wtxid, s);
            }
        })
        .await;
    }

    fn finish_promote_orphan(
        &self,
        wtxid: &Wtxid,
        claim: u64,
        outcome: rbitcoin_mempool::PromoteOutcome,
    ) -> Option<rbitcoin_mempool::OrphanSnapshot> {
        self.lock_write()
            .finish_promote_orphan(wtxid, claim, outcome)
    }

    /// A busy pool on a Tokio worker hands the erase to `rbtc-off-pool`.
    pub fn erase_orphans_for_peer(self: &Arc<Self>, peer: u64) {
        self.forget_parent_anns_for_peer(peer);
        let skip = self
            .inner
            .try_read()
            .ok()
            .is_some_and(|g| !g.orphanage.has_announcer(peer));
        if skip {
            return;
        }
        if self
            .orphan_write(|g| g.orphanage.erase_for_peer(peer))
            .is_none()
        {
            let hub = Arc::downgrade(self);
            crate::reactor::queue_off_pool(move || {
                if let Some(hub) = hub.upgrade() {
                    hub.lock_write().orphanage.erase_for_peer(peer);
                }
            });
        }
    }

    /// Handshake/INV/disconnect run on the reactor. Prefer `try_write`; wait only off-reactor.
    #[doc(hidden)]
    pub fn orphan_write<R>(&self, f: impl FnOnce(&mut ActiveMempool) -> R) -> Option<R> {
        self.inner.check_order();
        match self.inner.try_write() {
            Ok(mut g) => Some(f(&mut g)),
            Err(std::sync::TryLockError::Poisoned(e)) => panic!("mempool inner poisoned: {e}"),
            Err(std::sync::TryLockError::WouldBlock) => {
                if crate::reactor::on_tokio_worker() && !crate::reactor::in_blocking_region() {
                    return None;
                }
                Some(f(&mut self.lock_write()))
            }
        }
    }

    fn read_or_contended(&self) -> Option<Ordered<std::sync::RwLockReadGuard<'_, ActiveMempool>>> {
        self.inner.check_order();
        match self.inner.try_read() {
            Ok(g) => Some(g),
            Err(std::sync::TryLockError::Poisoned(e)) => panic!("mempool inner poisoned: {e}"),
            Err(std::sync::TryLockError::WouldBlock) => {
                if crate::reactor::on_tokio_worker() && !crate::reactor::in_blocking_region() {
                    return None;
                }
                Some(self.lock_read())
            }
        }
    }

    pub(crate) fn try_add_orphan_announcer(&self, wtxid: &Wtxid, peer: u64) -> Option<bool> {
        self.orphan_write(|g| g.orphanage.add_announcer(wtxid, peer))
    }

    fn try_is_wtxid_rejected(&self, wtxid: &Wtxid) -> Option<bool> {
        if lock_or_contended(&self.recent_rejects)?.contains(wtxid) {
            return Some(true);
        }
        Some(lock_or_contended(&self.recent_rejects_reconsiderable)?.contains(wtxid))
    }

    fn try_skip_standing_inv(&self, txid: &Txid) -> Option<bool> {
        if !self.isolated_broadcast() {
            return Some(false);
        }
        Some(
            lock_or_contended(&self.local_origin)?
                .txs
                .contains_key(txid),
        )
    }

    fn try_retain_unconfirmed_unrejected(&self, parents: &mut Vec<Txid>) -> Option<()> {
        if parents.is_empty() {
            return Some(());
        }
        {
            let r = lock_or_contended(&self.recent_confirmed)?;
            parents.retain(|txid| !r.contains_txid(txid));
        }
        if parents.is_empty() {
            return Some(());
        }
        {
            let r = lock_or_contended(&self.recent_rejects)?;
            parents.retain(|txid| !r.contains(&Wtxid::from_byte_array(txid.to_byte_array())));
        }
        Some(())
    }

    fn parent_already_have(&self, txid: &Txid) -> bool {
        if self
            .inner
            .try_read()
            .ok()
            .is_some_and(|g| has_parent_in_mempool_or_orphanage(&g, txid))
        {
            return true;
        }
        if self
            .recent_confirmed
            .try_lock()
            .ok()
            .is_some_and(|r| r.contains_txid(txid))
        {
            return true;
        }
        self.try_recent_reject_txid(txid)
    }

    fn retain_missing_parents(&self, parents: &mut Vec<Txid>) {
        if parents.is_empty() {
            return;
        }
        if let Ok(g) = self.inner.try_read() {
            parents.retain(|txid| !has_parent_in_mempool_or_orphanage(&g, txid));
        }
        let _ = self.try_retain_unconfirmed_unrejected(parents);
    }

    pub(crate) fn classify_wtxid_inv<P>(
        &self,
        wtxid: &Wtxid,
        peer: Option<(u64, P)>,
        can_ask_back: bool,
    ) -> WtxidInvState<P> {
        let Some(rejected) = self.try_is_wtxid_rejected(wtxid) else {
            return WtxidInvState::Contended;
        };
        // A live local tx in isolated broadcast is asked back even when a
        // reject from before its local submission is still on record, so only
        // that case reads the pool past a reject.
        let local_return = if rejected && can_ask_back && self.isolated_broadcast() {
            let Some(g) = self.read_or_contended() else {
                return WtxidInvState::Contended;
            };
            let live = g.graph.txid_for_wtxid(wtxid);
            drop(g);
            match live.map(|txid| self.try_skip_standing_inv(&txid)) {
                Some(Some(local)) => local,
                Some(None) => return WtxidInvState::Contended,
                None => false,
            }
        } else {
            false
        };
        if local_return {
            return WtxidInvState::NeedFetch;
        }
        if rejected {
            let id = peer.as_ref().map_or(0, |(id, _)| *id);
            rbitcoin_log::debug!(
                Txrelay,
                "skip inv wtxid={wtxid} from peer={id}: recently rejected"
            );
            return WtxidInvState::Have;
        }
        let Some(g) = self.read_or_contended() else {
            return WtxidInvState::Contended;
        };
        let hit = classify_wtxid_read(&g, wtxid, peer);
        drop(g);
        match hit {
            WtxidReadHit::Graph(txid) => {
                if !can_ask_back {
                    WtxidInvState::Have
                } else {
                    match self.try_skip_standing_inv(&txid) {
                        Some(true) => WtxidInvState::NeedFetch,
                        Some(false) => WtxidInvState::Have,
                        None => WtxidInvState::Contended,
                    }
                }
            }
            WtxidReadHit::Have => WtxidInvState::Have,
            WtxidReadHit::Orphan(ctx, mut parents) => {
                if self
                    .try_retain_unconfirmed_unrejected(&mut parents)
                    .is_none()
                {
                    return WtxidInvState::Contended;
                }
                if parents.is_empty() {
                    WtxidInvState::Have
                } else {
                    WtxidInvState::NewOrphanAnnouncer(ctx, parents)
                }
            }
            WtxidReadHit::Miss => {
                let Some(r) = lock_or_contended(&self.recent_confirmed) else {
                    return WtxidInvState::Contended;
                };
                if r.contains_wtxid(wtxid) {
                    WtxidInvState::Have
                } else {
                    WtxidInvState::NeedFetch
                }
            }
        }
    }

    /// Return a parked orphan's still-missing unique parent txids, or `None`
    /// when `wtxid` is confirmed absent. Runs on `rbtc-off-pool` so write-lock
    /// contention never looks like absence.
    pub(crate) async fn parked_orphan_getdata_parents(
        self: &Arc<Self>,
        wtxid: Wtxid,
    ) -> Option<Vec<Txid>> {
        let mp = Arc::clone(self);
        crate::reactor::off_pool(move || {
            let mut parents = {
                let g = mp.lock_read();
                if !g.orphanage.contains_wtxid(&wtxid) {
                    return None;
                }
                let mut parents = g.orphanage.input_parents_of(&wtxid);
                parents.retain(|txid| !has_parent_in_mempool_or_orphanage(&g, txid));
                parents
            };
            let _ = mp.try_retain_unconfirmed_unrejected(&mut parents);
            Some(parents)
        })
        .await
    }

    pub(crate) fn orphan_getdata_parents(&self, tx: &Transaction) -> BTreeSet<Txid> {
        let mut parents: Vec<Txid> = tx.input.iter().map(|i| i.previous_output.txid).collect();
        parents.sort_unstable();
        parents.dedup();
        self.retain_missing_parents(&mut parents);
        parents.into_iter().collect()
    }

    pub fn try_orphan_missing(&self, wtxid: &Wtxid) -> Option<BTreeSet<Txid>> {
        self.inner
            .try_read()
            .ok()?
            .orphanage
            .missing_of(wtxid)
            .cloned()
    }

    /// Schedule already-filtered orphan parents only when `peer` has room under
    /// `MAX_PARENT_ANN_PER_PEER` (Core `MaybeAddOrphanResolutionCandidate`).
    pub(crate) fn try_schedule_orphan_parents(
        &self,
        missing: &[Txid],
        peer: u64,
        preferred: bool,
        now: u64,
    ) -> bool {
        let reqtime = orphan_parent_reqtime(preferred, now);
        let mut g = self.parent_req.lock().unwrap_or_else(|e| e.into_inner());
        g.try_schedule_orphan_parents(
            missing.iter().map(|p| p.to_byte_array()),
            peer,
            preferred,
            reqtime,
        )
    }

    /// Non-blocking reactor variant of [`Self::try_schedule_orphan_parents`].
    pub(crate) fn try_schedule_orphan_parents_nonblocking(
        &self,
        missing: &[Txid],
        peer: u64,
        preferred: bool,
        now: u64,
    ) -> Option<bool> {
        let reqtime = orphan_parent_reqtime(preferred, now);
        let mut g = lock_or_contended(&self.parent_req)?;
        Some(g.try_schedule_orphan_parents(
            missing.iter().map(|p| p.to_byte_array()),
            peer,
            preferred,
            reqtime,
        ))
    }

    /// Another announcer of the orphan is asked only while the tracker still
    /// holds its session and has room under `MAX_PARENT_ANN_PER_PEER`.
    /// `unregister` forgets a peer before it leaves the live list, and a row
    /// added in that gap would never be taken.
    pub(crate) fn try_schedule_announcer_parents(
        &self,
        missing: &[Txid],
        peer: u64,
        preferred: bool,
        now: u64,
    ) -> bool {
        let reqtime = orphan_parent_reqtime(preferred, now);
        let mut g = self.parent_req.lock().unwrap_or_else(|e| e.into_inner());
        g.sessions.contains(&peer)
            && g.try_schedule_orphan_parents(
                missing.iter().map(|p| p.to_byte_array()),
                peer,
                preferred,
                reqtime,
            )
    }

    pub fn schedule_orphan_parents<'a>(
        &self,
        missing: impl IntoIterator<Item = &'a Txid>,
        peer: u64,
        preferred: bool,
        now: u64,
    ) {
        let need: Vec<Txid> = missing.into_iter().copied().collect();
        if need.is_empty() {
            return;
        }
        let mut g = self.parent_req.lock().unwrap_or_else(|e| e.into_inner());
        schedule_parents_locked(&mut g, &need, peer, preferred, now);
    }

    /// `wtxid` records that this announcement is a wtxid inv.
    /// [`ParentNote::RequestNow`] is the one in-flight getdata.
    /// [`ParentNote::Deferred`] is recorded and not asked yet.
    /// [`ParentNote::PeerCapped`] is this peer's own cap.
    pub fn note_inv_tx_requested(
        &self,
        from: InvSource,
        hash: [u8; 32],
        now: u64,
        wtxid: bool,
    ) -> ParentNote {
        self.parent_req
            .lock()
            .unwrap()
            .note_inv(from, hash, now, wtxid)
    }

    /// Non-blocking reactor variant of [`Self::note_inv_tx_requested`].
    pub(crate) fn try_note_inv_tx_requested(
        &self,
        from: InvSource,
        hash: [u8; 32],
        now: u64,
        wtxid: bool,
    ) -> Option<ParentNote> {
        Some(lock_or_contended(&self.parent_req)?.note_inv(from, hash, now, wtxid))
    }

    /// Locks the tx request tracker, so a Tokio worker never calls it.
    #[doc(hidden)]
    pub fn peer_has_waiting_tx_requests(&self, peer: u64) -> bool {
        crate::reactor::assert_not_reactor("tx request tracker wait check");
        self.parent_req.lock().unwrap().peer_has_waiting(peer)
    }

    pub fn forget_parent_anns_for_peer(&self, peer: u64) {
        self.parent_req.lock().unwrap().forget_peer(peer);
    }

    pub fn note_tx_not_found(&self, peer: u64, hashes: impl IntoIterator<Item = [u8; 32]>) {
        self.parent_req.lock().unwrap().note_not_found(peer, hashes);
    }

    pub fn announcer_peers_for(&self, txid: &Txid, wtxid: &Wtxid) -> Vec<u64> {
        self.parent_req
            .lock()
            .unwrap()
            .announcer_peers([txid.to_byte_array(), wtxid.to_byte_array()])
    }

    pub fn resolve_tx_request(
        &self,
        peer: Option<u64>,
        txid: &Txid,
        wtxid: &Wtxid,
        admitted: bool,
    ) {
        self.parent_req.lock().unwrap().resolve(
            peer,
            [txid.to_byte_array(), wtxid.to_byte_array()],
            admitted,
        );
    }

    pub fn take_due_parent_getdata(&self, peer: u64, now: u64) -> Vec<DueParent> {
        let mut g = self.parent_req.lock().unwrap();
        g.take_due(peer, now, |hash, wtxid, orphan_parent| {
            // A local-origin tx is in the pool, but the private broadcast is
            // still asking peers who announced it. Dropping the row here
            // leaves the next announcer unasked after a notfound or a drop.
            if wtxid {
                let w = Wtxid::from_byte_array(*hash);
                if self
                    .try_txid_for_wtxid(&w)
                    .is_some_and(|txid| self.skip_standing_inv(&txid))
                {
                    return parent_req::ParentHave::Need;
                }
                if self.try_contains_wtxid(&w)
                    || self.try_recent_reject(&w)
                    || self.try_reconsiderable_reject(&w)
                {
                    parent_req::ParentHave::Have
                } else {
                    parent_req::ParentHave::Need
                }
            } else {
                let txid = Txid::from_byte_array(*hash);
                if self.skip_standing_inv(&txid) {
                    return parent_req::ParentHave::Need;
                }
                if self.parent_already_have(&txid) {
                    parent_req::ParentHave::Have
                } else if !orphan_parent && self.try_reconsiderable_reject_txid(&txid) {
                    parent_req::ParentHave::Reconsiderable
                } else {
                    parent_req::ParentHave::Need
                }
            }
        })
    }

    /// Re-admit txs after reorg disconnect (best-effort), parents first.
    ///
    /// As Core `MaybeUpdateMempoolForReorg`: the whole block comes back with
    /// the size limit bypassed, then what the new tip made non-final or
    /// immature leaves, then the pool is trimmed once. A cheap parent is not
    /// dropped before its child. Only what stays is indexed, relayed, and
    /// given its orphans, and the count is of those.
    pub fn reorg_reaccept(self: &Arc<Self>, txs: &[Transaction]) -> usize {
        let utxo = self.utxo_provider();
        let batch_secs = self.relay_now_secs();
        let unsaved = {
            let mut g = self.lock_write();
            let gone = g.begin_reorg();
            let unsaved = self.unindex_txids(&gone).1;
            if !gone.is_empty() {
                self.note_template_update();
                self.publish_fee_floor_in(&g);
            }
            unsaved
        };
        if unsaved {
            self.persist_unbroadcast_drop();
        }
        let mut admitted: Vec<(&Transaction, Vec<TxOut>)> = Vec::new();
        for tx in txs.iter().filter(|t| !t.is_coinbase()) {
            if let Ok(prevouts) = self.staged_reorg_admit(tx, &utxo, batch_secs) {
                admitted.push((tx, prevouts));
            }
        }
        let unsaved = {
            let mut g = self.lock_write();
            let gone = g.trim_joined_clusters();
            let unsaved = self.unindex_txids(&gone).1;
            if !gone.is_empty() {
                self.note_template_update();
                self.publish_fee_floor_in(&g);
            }
            unsaved
        };
        if unsaved {
            self.persist_unbroadcast_drop();
        }
        self.evict_after_reorg();
        let (ids, unsaved) = {
            let mut g = self.lock_write();
            let gone = g.end_reorg();
            let unsaved = self.unindex_txids(&gone).1;
            if !gone.is_empty() {
                self.note_template_update();
            }
            admitted.retain(|(tx, _)| g.graph.contains(&tx.compute_txid()));
            let now = self.relay_now_secs();
            let mut ids = Vec::with_capacity(admitted.len());
            for (tx, prevouts) in &admitted {
                let (txid, w) = (tx.compute_txid(), tx.compute_wtxid());
                self.reorg_servable.lock().unwrap().insert(w);
                self.insert_relay_maps(txid, w, 0, now);
                self.enqueue_inv(w, tx.total_size() as u32);
                self.index_txid(txid, tx, prevouts);
                ids.push(txid);
            }
            self.publish_fee_floor_in(&g);
            (ids, unsaved)
        };
        if unsaved {
            self.persist_unbroadcast_drop();
        }
        // An orphan's ordinary admit can evict a survivor. Every survivor is
        // indexed by now, so that eviction clears its rows.
        self.promote_orphans_blocking(&ids);
        ids.len()
    }

    fn staged_reorg_admit(
        self: &Arc<Self>,
        tx: &Transaction,
        utxo: &impl rbitcoin_mempool::UtxoProvider,
        accept_secs: u64,
    ) -> Result<Vec<TxOut>, AcceptError> {
        let mut stages = rbitcoin_mempool::AcceptStageUs::default();
        let mut lock_us = 0u64;
        // Parents come first, so a missing input is a parent that did not
        // come back or a coin the new chain spent. Core drops the tx.
        // Core's `bypass_limits` skips the fee floor: the one trim decides.
        let spec = AdmitSpec {
            report_orphans: false,
            fee_delta: rbitcoin_mempool::IncomingDelta::Fixed(0),
            time_prepare_lock: false,
            min_relay: Some(0),
            waive: false,
            sibling_eviction: rbitcoin_mempool::SiblingEviction::Off,
            replacement: rbitcoin_mempool::Replacement::Priced,
        };
        let prep = self.admit_staged(tx, utxo, spec, None, &mut stages, &mut lock_us)?;
        let sample = self.sample_chain_coins(tx, utxo);
        let body = Arc::new(tx.clone());
        let (committed, unsaved) = {
            let mut g = self.lock_write();
            let committed = self.commit_rechecked(
                &mut g,
                body,
                prep,
                utxo,
                CommitTrim::Defer { accept_secs },
                &sample,
            );
            let unsaved = match &committed.result {
                Ok(r) => {
                    let (shs, unsaved) = self.unindex_absent_in(&g, &r.replaced, &r.evicted);
                    if !shs.is_empty() || unsaved {
                        self.note_template_update();
                    }
                    unsaved
                }
                Err(_) => {
                    let unsaved = self.unindex_txids(&committed.failed_evict).1;
                    if !committed.failed_evict.is_empty() {
                        self.note_template_update();
                    }
                    unsaved
                }
            };
            self.publish_fee_floor_in(&g);
            (committed, unsaved)
        };
        if unsaved {
            self.persist_unbroadcast_drop();
        }
        let prevouts = match committed.result {
            Ok(_) => committed.prevouts,
            Err(e) => {
                self.restore_replaced_blocking(committed.undone);
                return Err(e);
            }
        };
        Ok(prevouts)
    }

    /// True if this wtxid entered the mempool from a disconnected block.
    pub fn is_reorg_servable(&self, wtxid: &Wtxid) -> bool {
        self.reorg_servable.lock().unwrap().contains(wtxid)
    }

    /// True when entry_sequence < peer's last INV sequence.
    pub fn is_relay_servable(&self, wtxid: &Wtxid, last_inv_seq: u64) -> bool {
        self.relay_index
            .lock()
            .unwrap()
            .relay_seq
            .get(wtxid)
            .is_some_and(|s| *s < last_inv_seq)
    }

    /// A peer may ask for this tx without an announcement: its INV sequence is
    /// past the entry, and the tx is not in isolated broadcast. A later tx
    /// moves the sequence past one that is.
    pub(crate) fn serves_unannounced(&self, txid: &Txid, wtxid: &Wtxid, last_inv: u64) -> bool {
        // In this order. A removal drops the relay row before the local mark, so
        // a tx whose mark is gone here has no row in the second read.
        let isolated = self.skip_standing_inv(txid);
        #[cfg(debug_assertions)]
        self.run_between_relay_reads();
        !isolated && self.is_relay_servable(wtxid, last_inv)
    }

    /// Entry sequence for a live wtxid, if we assigned one.
    pub fn relay_seq_of(&self, wtxid: &Wtxid) -> Option<u64> {
        self.relay_index
            .lock()
            .unwrap()
            .relay_seq
            .get(wtxid)
            .copied()
    }

    /// Drop live txs that are non-final / immature at the new tip (invalidate
    /// of empty blocks still has to evict mempool coinbase spends).
    pub fn evict_after_reorg(&self) {
        self.reorg_evict(|_| {});
    }

    /// Same as [`Self::evict_after_reorg`]. `between` runs after each removal
    /// and before the next coin check, while no mempool write lock is held.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn evict_after_reorg_between(&self, between: impl FnMut(&Self)) {
        self.reorg_evict(between);
    }

    #[doc(hidden)]
    pub fn reorg_evict(&self, mut between: impl FnMut(&Self)) {
        let utxo = self.utxo_provider();
        let tip = self.chain_tip_ctx();
        loop {
            let snaps: Vec<(Txid, Transaction, Vec<bool>, bool)> = {
                let g = self.lock_read();
                g.graph
                    .iter()
                    .filter_map(|(id, _)| {
                        let tx = g.get_tx(id)?.clone();
                        let in_mp: Vec<bool> = tx
                            .input
                            .iter()
                            .map(|inp| g.graph.creator(&inp.previous_output).is_some())
                            .collect();
                        Some((*id, tx, in_mp, g.trust_kept.contains(id)))
                    })
                    .collect()
            };
            let mut to_drop = Vec::new();
            for (id, tx, in_mp, trust) in snaps {
                utxo.note_spender(&tx);
                let mut chain_coins = Vec::with_capacity(tx.input.len());
                let mut missing = false;
                for (i, inp) in tx.input.iter().enumerate() {
                    if in_mp.get(i).copied().unwrap_or(false) {
                        chain_coins.push(None);
                    } else if let Some(c) = utxo.get_coin(&inp.previous_output) {
                        chain_coins.push(Some(c));
                    } else {
                        missing = true;
                        break;
                    }
                }
                if missing {
                    to_drop.push(id);
                    continue;
                }
                if let Err(err) = rbitcoin_mempool::check_mempool_structural(&tx, &chain_coins, tip)
                {
                    if !rbitcoin_mempool::trust_keeps_structural(trust, &err) {
                        to_drop.push(id);
                    }
                }
            }
            if to_drop.is_empty() {
                break;
            }
            // Parent and in-mempool descendants leave under one write lock.
            // A template read cannot observe the child after the parent is gone.
            let (gone, unsaved) = {
                let mut g = self.lock_write();
                let mut gone = Vec::new();
                for id in &to_drop {
                    if g.graph.contains(id) {
                        gone.extend(
                            g.remove_txid_tree(id, Removal::Committed(RemovalReason::Reorg)),
                        );
                    }
                }
                let unsaved = if gone.is_empty() {
                    false
                } else {
                    let u = self.unindex_txids(&gone).1;
                    self.note_template_update();
                    self.publish_fee_floor_in(&g);
                    u
                };
                (gone, unsaved)
            };
            if gone.is_empty() {
                break;
            }
            if unsaved {
                self.persist_unbroadcast_drop();
            }
            between(self);
        }
        self.publish_fee_floor();
    }

    /// This node's own block budget (GBT / `generate`): template weight and
    /// the configured sigop reserve, with a `-blockmintxfee` floor.
    pub fn template_budget(&self, min_sat_kvb: u64) -> SelectBudget {
        self.lock_read().template_budget(min_sat_kvb)
    }

    /// Block template selection: mining-order live txs that fit `budget`
    /// (best chunks first, `prioritisetransaction` deltas applied). Base fee
    /// and sigop cost come from the same read lock as the selection, so a tx
    /// evicted afterwards still reports what it was selected with.
    pub fn select_block_template(&self, budget: SelectBudget) -> Vec<(Arc<Transaction>, Selected)> {
        let deltas = self.snapshot_fee_deltas();
        let g = self.lock_read();
        g.select_block_template(budget, |id| deltas.get(&id).copied().unwrap_or(0))
    }

    /// Additive `prioritisetransaction` delta (sat). Zero total drops the entry.
    /// The pool ranks its evictions on the same total, set under this lock so
    /// that two calls cannot leave the older one there. Saved before this
    /// returns.
    pub fn prioritise_tx(&self, txid: Txid, fee_delta: i64) {
        self.add_fee_delta(txid, fee_delta);
        self.persist_fee_deltas();
    }

    fn add_fee_delta(&self, txid: Txid, fee_delta: i64) {
        let mut m = self.fee_deltas.lock().unwrap();
        let map = Arc::make_mut(&mut *m);
        let e = map.entry(txid).or_insert(0);
        *e = e.saturating_add(fee_delta);
        let total = *e;
        if total == 0 {
            map.remove(&txid);
        }
        self.lock_write().graph.set_fee_delta(txid, total);
        drop(m);
        self.note_template_update();
    }

    #[doc(hidden)]
    pub fn note_template_update(&self) {
        // SeqCst pairs with the loads in `TemplateHold::drop`, so a note
        // that skips its send is visible to that drop.
        let next = self.template_updates.fetch_add(1, Ordering::SeqCst) + 1;
        // A hold publishes once, on drop, for the tip it commits. Sending
        // here would wake a one-shot wait on the stump, or on an
        // intermediate block of a fork that is still connecting.
        if self.template_mark.load(Ordering::SeqCst) & 1 == 0 {
            self.template_watch.send_replace(next);
        }
    }

    /// Wakes when [`Self::note_template_update`] bumps the generation.
    #[doc(hidden)]
    pub fn subscribe_template(&self) -> tokio::sync::watch::Receiver<u64> {
        self.template_watch.subscribe()
    }

    /// The pool has been stripped for `hash`. Templates build on this tip.
    pub fn note_template_prev(&self, hash: [u8; 32]) {
        *self.template_prev.lock().unwrap() = Some(hash);
        self.note_template_update();
    }

    /// Held across a disconnect or reorg: from before the query tip moves
    /// until the pool has the disconnected transactions back and the strip
    /// has been recorded. The API settle generation stays odd for the whole
    /// hold. [`Self::note_template_prev`] takes the same mutex, so callers
    /// must record the hash through [`TemplateHold::commit`].
    ///
    /// The `turn` puts `connect_lock` before this one: the lock is taken
    /// first or the call does not compile.
    pub(crate) fn reorg_hold<'a>(
        self: &'a Arc<Self>,
        _turn: &'a ConnectTurn<'_>,
    ) -> TemplateHold<'a> {
        self.hold(true)
    }

    /// The hold of a disconnect or reorg on a pool whose chain does not move.
    /// Tests only: the node takes one through its connect turn.
    #[cfg(feature = "testutil")]
    #[doc(hidden)]
    pub fn template_hold<'a>(self: &'a Arc<Self>) -> TemplateHold<'a> {
        self.hold(true)
    }

    /// The hold of a block connect. Templates are held for
    /// the whole connect, but API reads are not: while the block is still
    /// being checked, the store serves the old tip and the pool is not
    /// stripped, so a read joins one consistent state. The connect opens a
    /// [`SettleWindow`] from its tip move to the end of its strip.
    #[doc(hidden)]
    pub fn connect_hold<'a>(self: &'a Arc<Self>) -> TemplateHold<'a> {
        self.hold(false)
    }

    fn hold<'a>(self: &'a Arc<Self>, reads: bool) -> TemplateHold<'a> {
        let enter_reads = || {
            reads.then(|| {
                self.pool_settle.enter();
                &self.pool_settle
            })
        };
        #[cfg(debug_assertions)]
        let enter_connect = || {
            (!reads).then(|| {
                self.connect_holds.fetch_add(1, Ordering::SeqCst);
                &self.connect_holds
            })
        };
        // Same thread already holds `template_prev`. Locking again deadlocks,
        // and a second publish would wake a one-shot wait on an intermediate tip.
        if TEMPLATE_HOLD_DEPTH.with(|depth| depth.get()) > 0 {
            template_hold_enter();
            return TemplateHold {
                updates: &self.template_updates,
                watch: &self.template_watch,
                mark: &self.template_mark,
                reads: enter_reads(),
                gate: &self.pool_settle,
                slot: None,
                commit: &self.template_commit,
                changed: &self.template_prev_changed,
                hub: None,
                updates_at_enter: 0,
                nested: true,
                #[cfg(debug_assertions)]
                connect: enter_connect(),
            };
        }
        let slot = self.template_prev.lock().unwrap();
        let updates_at_enter = self.template_updates.load(Ordering::SeqCst);
        self.template_mark.fetch_add(1, Ordering::SeqCst);
        let reads = enter_reads();
        template_hold_enter();
        TEMPLATE_HOLD_HUB.with(|hub| hub.set(Arc::as_ptr(self) as usize));
        TemplateHold {
            updates: &self.template_updates,
            watch: &self.template_watch,
            mark: &self.template_mark,
            reads,
            gate: &self.pool_settle,
            slot: Some(slot),
            commit: &self.template_commit,
            changed: &self.template_prev_changed,
            hub: Some(self),
            updates_at_enter,
            nested: false,
            #[cfg(debug_assertions)]
            connect: enter_connect(),
        }
    }

    /// A connect's API settle window ([`SettleWindow`]), not yet open.
    #[doc(hidden)]
    pub fn settle_window(self: &Arc<Self>) -> std::rc::Rc<SettleWindow> {
        std::rc::Rc::new(SettleWindow {
            hub: Arc::clone(self),
            open: Cell::new(false),
            opened_at: Cell::new(None),
            on_close: std::cell::RefCell::new(None),
            _thread: std::marker::PhantomData,
        })
    }

    /// Odd while a [`TemplateHold`] of any kind is out. Template builds wait
    /// for it to be even.
    #[doc(hidden)]
    pub fn template_mark_gen(&self) -> u64 {
        self.template_mark.load(Ordering::SeqCst)
    }

    /// The API settle generation: odd for a whole disconnect or reorg, and
    /// for a connect from its tip move to the end of its pool strip. A
    /// reader that sees one even value before and after its reads saw a
    /// pool that matches the tip.
    ///
    /// Why that holds for a connect: every reader-visible change of the
    /// connect (strong marks, `confirmed[]`, the published tip, the
    /// scripthash records and the pool strip) happens inside the window.
    /// The spill seal runs before it opens: no read reaches the spill until
    /// the tip moves. Before it, store and pool are both at the old tip; after it,
    /// both are at the new one. Readers go through [`crate::JoinedRead`],
    /// which samples before its pin and checks after its pool read. This is
    /// crate-private so that they have to.
    ///
    /// Template builds read [`Self::template_mark_gen`] instead, which stays
    /// odd for the whole connect.
    pub(crate) fn pool_settle_gen(&self) -> u64 {
        self.pool_settle.gen()
    }

    /// The hold that is out ends and the next one starts before any waiting
    /// read wakes, as when a read sleeps through a short even generation.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn settle_next_hold_unseen(&self) {
        self.pool_settle.next_hold_unseen();
    }

    /// Reads parked waiting for a hold to end on this hub.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    #[doc(hidden)]
    pub fn settle_waiters(&self) -> usize {
        self.pool_settle.waiting.load(Ordering::SeqCst)
    }

    /// The longest [`pool_settle`] waits for a hold to end on this hub.
    /// Tests that keep a hold out across requests set it low.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn set_settle_wait_max(&self, max: Duration) {
        self.set_wait_max(&self.pool_settle.wait_max, max);
    }

    /// [`Self::set_settle_wait_max`] for [`pool_settle_for_coins`].
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn set_coin_settle_wait_max(&self, max: Duration) {
        self.set_wait_max(&self.pool_settle.coin_wait_max, max);
    }

    #[cfg(debug_assertions)]
    fn set_wait_max(&self, bound: &Mutex<Duration>, max: Duration) {
        *bound.lock().unwrap_or_else(|e| e.into_inner()) = max;
        // Reads already waiting take the new bound now.
        let _wake = self
            .pool_settle
            .wake
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.pool_settle.settled.notify_all();
    }

    pub fn template_prev(&self) -> Option<[u8; 32]> {
        // An armed sample was taken on `rbtc-off-pool`. Do not lock again:
        // connect holds this mutex for the whole tip update.
        if let Some(sample) = TEMPLATE_PREV_SAMPLE.with(Cell::get) {
            return sample;
        }
        self.template_prev.check_order();
        match self.template_prev.try_lock() {
            Ok(guard) => *guard,
            Err(std::sync::TryLockError::Poisoned(poisoned)) => *poisoned.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => {
                #[cfg(all(debug_assertions, feature = "testutil"))]
                self.template_prev_waiters.fetch_add(1, Ordering::SeqCst);
                #[cfg(all(debug_assertions, feature = "testutil"))]
                let _leave = LeaveWait(&self.template_prev_waiters);
                let guard = self
                    .template_prev
                    .lock()
                    .unwrap_or_else(|err| err.into_inner());
                *guard
            }
        }
    }

    /// Whether the pool has stayed stripped for `prev` since
    /// [`Self::template_mark_gen`] read `gen`. A hold that is out or was
    /// taken since says no. This thread's sample is then dropped, so its next
    /// [`Self::template_prev`] waits for the hold and reads the new tip.
    #[doc(hidden)]
    pub fn template_still_on(&self, gen: u64, prev: &[u8; 32]) -> bool {
        let slot = match self.template_prev.try_lock() {
            Ok(slot) => Some(slot),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
            Err(std::sync::TryLockError::WouldBlock) => None,
        };
        let on = slot.is_some_and(|slot| {
            slot.is_none_or(|tip| tip == *prev) && self.template_mark_gen() == gen
        });
        if !on {
            TEMPLATE_PREV_SAMPLE.with(|c| c.set(None));
        }
        on
    }

    /// Readers parked in [`Self::template_prev`].
    #[cfg(all(debug_assertions, feature = "testutil"))]
    pub fn template_prev_waiters(&self) -> usize {
        self.template_prev_waiters.load(Ordering::SeqCst)
    }

    /// `None` when connect holds the tip mutex. An armed thread-local sample
    /// wins without locking, same as [`Self::template_prev`].
    pub(crate) fn try_template_prev(&self) -> Option<Option<[u8; 32]>> {
        if let Some(sample) = TEMPLATE_PREV_SAMPLE.with(Cell::get) {
            return Some(sample);
        }
        match self.template_prev.try_lock() {
            Ok(guard) => Some(*guard),
            Err(std::sync::TryLockError::WouldBlock) => None,
            Err(std::sync::TryLockError::Poisoned(poisoned)) => Some(*poisoned.into_inner()),
        }
    }

    /// Generation for `getblocktemplate.longpollid`.
    pub fn template_updates(&self) -> u64 {
        self.template_updates.load(Ordering::Relaxed)
    }

    /// Snapshot of non-zero deltas for `getprioritisedtransactions`.
    pub fn prioritised_txs(&self) -> HashMap<Txid, i64> {
        (*self.snapshot_fee_deltas()).clone()
    }

    /// Core `GetSigOpsAdjustedWeight` for `tx` spending `prevouts`, at this
    /// pool's `-bytespersigop`.
    pub fn sigops_adjusted_weight(&self, tx: &Transaction, prevouts: &[TxOut]) -> u64 {
        let spks: Vec<&[u8]> = prevouts
            .iter()
            .map(|o| o.script_pubkey.as_bytes())
            .collect();
        let sigops = rbitcoin_consensus::tx_sigop_cost(tx, &spks, true, true);
        let bps = self.lock_read().graph.bytes_per_sigop();
        rbitcoin_mempool::graph::sigops_adjusted_weight(tx.weight().to_wu(), sigops, bps)
    }

    pub fn fee_delta(&self, txid: &Txid) -> i64 {
        self.fee_deltas
            .lock()
            .unwrap()
            .get(txid)
            .copied()
            .unwrap_or(0)
    }

    /// Snapshot of live txs (for Electrum / RPC) — clones bodies.
    pub fn list_live(&self) -> Vec<(Txid, u64, u64, Transaction)> {
        self.meter_list_live.fetch_add(1, Ordering::Relaxed);
        let g = self.lock_read();
        g.graph
            .iter()
            .filter_map(|(txid, e)| {
                g.get_tx(txid)
                    .cloned()
                    .map(|tx| (*txid, e.fee_sat, e.weight, tx))
            })
            .collect()
    }

    /// Weight budget used for chunk eviction (WU).
    /// `getmempoolinfo.maxmempool` is this divided by 4 (virtual-size bytes).
    pub fn max_weight(&self) -> u64 {
        self.lock_read().max_weight
    }

    pub fn mempool_min_fee_sat_kvb(&self) -> u64 {
        self.publish_fee_floor()
    }

    /// Reactor-safe load of the last published admission floor (sat/kvB).
    pub fn fee_floor_sat_kvb(&self) -> u64 {
        self.fee_floor_sat_kvb.load(Ordering::Acquire)
    }

    /// Recompute the admission floor and publish it. Takes `inner` read,
    /// so callers must be off the reactor and must not already hold `inner`.
    ///
    /// The guard stays alive across the store. Dropping it first lets a
    /// slower publisher write the snapshot it read before this one.
    fn publish_fee_floor_in(&self, g: &ActiveMempool) -> u64 {
        let floor = g.mempool_min_fee_sat_kvb();
        self.fee_floor_sat_kvb.store(floor, Ordering::Release);
        floor
    }

    pub fn publish_fee_floor(&self) -> u64 {
        let g = self.lock_read();
        self.publish_fee_floor_in(&g)
    }

    /// Live txid + fee + weight **without** cloning bodies (RPC/Esplora stats).
    pub fn list_live_meta(&self) -> Vec<(Txid, u64, u64)> {
        self.meter_list_live_meta.fetch_add(1, Ordering::Relaxed);
        let g = self.lock_read();
        g.graph
            .iter()
            .map(|(txid, e)| (*txid, e.fee_sat, e.weight))
            .collect()
    }

    /// The committed removals the pool still holds, oldest first.
    pub fn removed_rows(&self) -> rbitcoin_mempool::RemovedRows {
        self.lock_read().removed_rows()
    }

    /// The live txids and Core's `mempool_sequence`, from one read of the
    /// pool, so the sequence names exactly this membership.
    pub fn live_txids_and_sequence(&self) -> (Vec<Txid>, u64) {
        let g = self.lock_read();
        #[cfg(debug_assertions)]
        self.meter_live_txids_collect
            .fetch_add(1, Ordering::Relaxed);
        let txids = g.graph.iter().map(|(txid, _)| *txid).collect();
        (txids, g.mempool_sequence())
    }

    /// Live tx count and Core's `mempool_sequence`, from one read of the pool.
    pub fn mempool_len_and_sequence(&self) -> (usize, u64) {
        let g = self.lock_read();
        (g.graph.len(), g.mempool_sequence())
    }

    /// Live txids and Core's `mempool_sequence` when the live count fits
    /// `max_txs`, else `Err((actual_count, sequence))` without collecting the
    /// txid vector.
    pub fn try_live_txids_and_sequence(
        &self,
        max_txs: usize,
    ) -> Result<(Vec<Txid>, u64), (usize, u64)> {
        let g = self.lock_read();
        let len = g.graph.len();
        let seq = g.mempool_sequence();
        if len > max_txs {
            return Err((len, seq));
        }
        #[cfg(debug_assertions)]
        self.meter_live_txids_collect
            .fetch_add(1, Ordering::Relaxed);
        let txids = g.graph.iter().map(|(txid, _)| *txid).collect();
        Ok((txids, seq))
    }

    /// Core `GetTotalTxSize` / `totalFee`: (count, sigop-adjusted vbytes, fee) for `getmempoolinfo`.
    pub fn live_adjusted_totals(&self) -> (usize, u64, u64) {
        let g = self.lock_read();
        let bps = g.graph.bytes_per_sigop();
        g.graph.iter().fold((0, 0, 0), |(n, vb, fee), (_, e)| {
            (
                n + 1,
                vb + rbitcoin_consensus::policy::vbytes_ceil(e.adjusted_weight(bps)),
                fee + e.fee_sat,
            )
        })
    }

    /// Fee/weight for one live mempool txid (no live-set scan).
    pub fn get_live_meta(&self, txid: &Txid) -> Option<(u64, u64)> {
        self.lock_read()
            .graph
            .get(txid)
            .map(|e| (e.fee_sat, e.weight))
    }

    /// Core `GetAdjustedWeight`: `max(weight, sigop_cost * bytes_per_sigop)`.
    pub fn get_live_adjusted_weight(&self, txid: &Txid) -> Option<u64> {
        let g = self.lock_read();
        let bps = g.graph.bytes_per_sigop();
        g.graph.get(txid).map(|e| e.adjusted_weight(bps))
    }

    /// Fee + sigop-adjusted weight for the feefilter announce gate (Core
    /// `txinfo.vsize` is `GetTxSize`). `None` if a writer holds `inner`.
    pub fn try_get_live_meta(&self, txid: &Txid) -> Option<(u64, u64)> {
        let g = self.inner.try_read().ok()?;
        let bps = g.graph.bytes_per_sigop();
        g.graph
            .get(txid)
            .map(|e| (e.fee_sat, e.adjusted_weight(bps)))
    }

    /// Compact fill: siphash live txid/wtxid, clone **matching** bodies only.
    ///
    /// Keys are the siphashes already computed here — callers must not
    /// `compute_txid` / `compute_wtxid` the clones again.
    ///
    /// `None` if a writer holds `inner` (reconstruct without mempool this round).
    pub fn try_clone_matching_shortids(
        &self,
        header: &bitcoin::block::Header,
        nonce: u64,
        version: u32,
        short_ids: &[bitcoin::bip152::ShortId],
    ) -> Option<HashMap<bitcoin::bip152::ShortId, Vec<Transaction>>> {
        if short_ids.is_empty() {
            return Some(HashMap::new());
        }
        Some(
            self.try_cmpct_avail(header, nonce, version, short_ids, &[])?
                .0,
        )
    }

    /// Same `try_read` as compact clone: matching bodies plus fill-source sets.
    ///
    /// `prefill_wtxids` are classified even when they have no short-id (redundant
    /// inbound prefill). `None` if a writer holds `inner`.
    pub fn try_cmpct_avail(
        &self,
        header: &bitcoin::block::Header,
        nonce: u64,
        version: u32,
        short_ids: &[bitcoin::bip152::ShortId],
        prefill_wtxids: &[bitcoin::Wtxid],
    ) -> Option<(
        HashMap<bitcoin::bip152::ShortId, Vec<Transaction>>,
        crate::compact::CmpctFillSets,
    )> {
        use bitcoin::bip152::ShortId;
        use bitcoin::Wtxid;
        let needed: std::collections::HashSet<ShortId> = short_ids.iter().copied().collect();
        if needed.is_empty() && prefill_wtxids.is_empty() {
            return Some((HashMap::new(), crate::compact::CmpctFillSets::default()));
        }
        let g = self.inner.try_read().ok()?;
        let keys = ShortId::calculate_siphash_keys(header, nonce);
        let sid_of = |tx: &Transaction| -> ShortId {
            if version == 1 {
                ShortId::with_siphash_keys(&tx.compute_txid().to_raw_hash(), keys)
            } else {
                ShortId::with_siphash_keys(&tx.compute_wtxid().to_raw_hash(), keys)
            }
        };
        let mut out: HashMap<ShortId, Vec<Transaction>> = HashMap::new();
        let mut fill = crate::compact::CmpctFillSets::default();
        for (txid, e) in g.graph.iter() {
            let sid = if version == 1 {
                ShortId::with_siphash_keys(&txid.to_raw_hash(), keys)
            } else {
                ShortId::with_siphash_keys(&e.wtxid.to_raw_hash(), keys)
            };
            if needed.contains(&sid) {
                if let Some(tx) = g.get_tx(txid) {
                    fill.mempool.insert(e.wtxid);
                    out.entry(sid).or_default().push(tx.clone());
                }
            }
        }
        for tx in g.orphanage.txs() {
            let sid = sid_of(tx);
            if needed.contains(&sid) {
                let w = tx.compute_wtxid();
                if !fill.mempool.contains(&w) {
                    fill.orphan.insert(w);
                }
                out.entry(sid).or_default().push(tx.clone());
            }
        }
        let mut extra: std::collections::HashSet<Wtxid> = std::collections::HashSet::new();
        for tx in g.extra_compact_txs() {
            let w = tx.compute_wtxid();
            extra.insert(w);
            let sid = sid_of(tx);
            if needed.contains(&sid) {
                if !fill.mempool.contains(&w) && !fill.orphan.contains(&w) {
                    fill.extra.insert(w);
                }
                out.entry(sid).or_default().push(tx.clone());
            }
        }
        for w in prefill_wtxids {
            if g.graph.contains_wtxid(w) {
                fill.mempool.insert(*w);
            } else if extra.contains(w) {
                fill.extra.insert(*w);
            } else if g.orphanage.contains_wtxid(w) {
                fill.orphan.insert(*w);
            }
        }
        Some((out, fill))
    }

    /// Best-effort extra-compact insert (ok to miss if a writer holds `inner`).
    pub fn try_note_extra_compact(&self, tx: &Transaction) -> bool {
        self.try_note_extra_compact_txs(std::iter::once(tx))
    }

    /// Best-effort extra-compact insert of compact-seen / `blocktxn` bodies.
    pub fn try_note_extra_compact_txs<'a>(
        &self,
        txs: impl IntoIterator<Item = &'a Transaction>,
    ) -> bool {
        let Ok(mut g) = self.inner.try_write() else {
            return false;
        };
        for tx in txs {
            g.remember_extra_compact(tx);
        }
        true
    }

    /// Wtxid membership of `txs` in live graph / extra-compact / orphanage.
    ///
    /// `None` if a writer holds `inner`.
    pub fn try_cmpct_fill_sets(
        &self,
        txs: &[Transaction],
    ) -> Option<crate::compact::CmpctFillSets> {
        use bitcoin::Wtxid;
        let g = self.inner.try_read().ok()?;
        let extra: std::collections::HashSet<Wtxid> =
            g.extra_compact_txs().map(|tx| tx.compute_wtxid()).collect();
        let mut sets = crate::compact::CmpctFillSets::default();
        for tx in txs {
            let w = tx.compute_wtxid();
            if g.graph.contains_wtxid(&w) {
                sets.mempool.insert(w);
            } else if extra.contains(&w) {
                sets.extra.insert(w);
            } else if g.orphanage.contains_wtxid(&w) {
                sets.orphan.insert(w);
            }
        }
        Some(sets)
    }

    /// Ancestor/descendant counts and vsize/fee sums (no live-set scan).
    pub fn graph_stats(&self, txid: &Txid) -> Option<crate::MempoolGraphStats> {
        self.lock_read().graph.graph_stats(txid)
    }

    /// Conservative pre-build byte estimate for `/rest/mempool/contents.json`
    /// under a single read lock: `67` B/tx non-verbose, or `768` B/tx plus the
    /// off-lock `VerboseRawNode` snapshot copy (and `67 + size_of::<Txid>()` B
    /// per parent/child edge) when verbose.
    pub fn mempool_contents_size_bound(&self, verbose: bool) -> usize {
        let g = self.lock_read();
        Self::mempool_contents_size_bound_in(&g, verbose)
    }

    fn mempool_contents_size_bound_in(g: &ActiveMempool, verbose: bool) -> usize {
        if !verbose {
            return g.graph.len().saturating_mul(67).saturating_add(256);
        }
        let per_node = 768usize.saturating_add(std::mem::size_of::<VerboseRawNode>());
        let per_edge = 67usize.saturating_add(std::mem::size_of::<Txid>());
        g.graph.iter().fold(256usize, |acc, (_, e)| {
            acc.saturating_add(per_node).saturating_add(
                e.parents
                    .len()
                    .saturating_add(e.children.len())
                    .saturating_mul(per_edge),
            )
        })
    }

    /// Live txids and Core's `mempool_sequence` checked against `check_bytes`
    /// under the same read lock before allocating the txid vector.
    pub fn live_txids_and_sequence_budgeted<E>(
        &self,
        mut check_bytes: impl FnMut(usize) -> Result<(), E>,
    ) -> Result<(Vec<Txid>, u64), E> {
        let g = self.lock_read();
        let need = Self::mempool_contents_size_bound_in(&g, false);
        check_bytes(need)?;
        #[cfg(debug_assertions)]
        self.meter_live_txids_collect
            .fetch_add(1, Ordering::Relaxed);
        let txids = g.graph.iter().map(|(txid, _)| *txid).collect();
        Ok((txids, g.mempool_sequence()))
    }

    /// Atomic snapshot of verbose mempool rows checked against `check_bytes`
    /// under the read lock before allocating the raw snapshot copy; releases
    /// `inner` before linearizing clusters or computing row totals.
    pub fn verbose_mempool_snapshot_budgeted<E>(
        &self,
        mut check_bytes: impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Vec<MempoolVerboseRow>, E> {
        let copy = {
            let g = self.lock_read();
            let need = Self::mempool_contents_size_bound_in(&g, true);
            check_bytes(need)?;
            self.copy_all_verbose_nodes(&g)
        };
        Ok(self.compute_verbose_rows(copy))
    }

    /// Atomic snapshot of verbose mempool rows for `getrawmempool(true)`,
    /// `/rest/mempool/contents.json`, and `getmempoolentry`.
    ///
    /// Copies raw node facts under one `inner` read lock (keeping lock order
    /// `inner` -> `unbroadcast` / `relay_index`), then releases `inner` before
    /// linearizing each cluster at most once and computing ancestor/descendant
    /// totals. Omits any txid not present under the read lock.
    pub fn verbose_mempool_snapshot(&self, filter: Option<&[Txid]>) -> Vec<MempoolVerboseRow> {
        let copy = {
            let g = self.lock_read();
            match filter {
                Some(ids) => self.copy_filtered_verbose_nodes(&g, ids),
                None => self.copy_all_verbose_nodes(&g),
            }
        };
        self.compute_verbose_rows(copy)
    }

    /// Atomic snapshot of verbose ancestor or descendant rows (excluding
    /// `txid`) copied under one pool read lock and computed off-lock.
    pub fn verbose_relatives_snapshot(
        &self,
        txid: &Txid,
        ancestors: bool,
    ) -> Option<Vec<MempoolVerboseRow>> {
        let mut copy = {
            let g = self.lock_read();
            let e = g.graph.get(txid)?;
            if e.parents.is_empty() && e.children.is_empty() {
                return Some(Vec::new());
            }
            self.copy_filtered_verbose_nodes(&g, &[*txid])
        };
        let root_idx = copy.targets.as_ref()?.first().copied()?;
        let rel_targets = verbose_relative_targets(&copy.nodes, root_idx, ancestors);
        if rel_targets.is_empty() {
            return Some(Vec::new());
        }
        copy.targets = Some(rel_targets);
        Some(self.compute_verbose_rows(copy))
    }

    fn copy_raw_verbose_node(
        g: &ActiveMempool,
        txid: Txid,
        e: &rbitcoin_mempool::TxEntry,
    ) -> VerboseRawNode {
        let parents = if e.parents.is_empty() {
            Vec::new()
        } else {
            e.parents.iter().copied().collect()
        };
        let children = if e.children.is_empty() {
            Vec::new()
        } else {
            e.children.iter().copied().collect()
        };
        VerboseRawNode {
            txid,
            wtxid: e.wtxid,
            fee_sat: e.fee_sat,
            weight: e.weight,
            sigop_cost: e.sigop_cost,
            fee_delta: g.graph.fee_delta(txid),
            accept_time: 0,
            accept_height: e.height,
            unbroadcast: false,
            own_rbf: g.get_tx(&txid).is_some_and(Transaction::is_explicitly_rbf),
            parents,
            children,
        }
    }

    /// Canonical lock order: caller holds `inner.read()`, then we lock
    /// `unbroadcast` and `relay_index` sequentially (never nested).
    fn fill_verbose_copy_side_tables(&self, nodes: &mut [VerboseRawNode]) {
        if nodes.is_empty() {
            return;
        }
        {
            let u = self.unbroadcast.lock().unwrap();
            if !u.live.is_empty() {
                for n in nodes.iter_mut() {
                    n.unbroadcast = u.live.contains(&n.txid);
                }
            }
        }
        let ix = self.relay_index.lock().unwrap();
        for n in nodes.iter_mut() {
            n.accept_time = ix.accept_at.get(&n.wtxid).copied().unwrap_or(0);
        }
    }

    fn copy_all_verbose_nodes(&self, g: &ActiveMempool) -> VerboseCopy {
        let mut nodes = Vec::with_capacity(g.graph.len());
        for (&txid, e) in g.graph.iter() {
            nodes.push(Self::copy_raw_verbose_node(g, txid, e));
        }
        self.fill_verbose_copy_side_tables(&mut nodes);
        VerboseCopy {
            bytes_per_sigop: g.graph.bytes_per_sigop(),
            nodes,
            targets: None,
        }
    }

    fn copy_filtered_verbose_nodes(&self, g: &ActiveMempool, filter: &[Txid]) -> VerboseCopy {
        let bps = g.graph.bytes_per_sigop();
        if filter.len() == 1 {
            let id = filter[0];
            let Some(e) = g.graph.get(&id) else {
                return VerboseCopy {
                    bytes_per_sigop: bps,
                    nodes: Vec::new(),
                    targets: Some(Vec::new()),
                };
            };
            if e.parents.is_empty() && e.children.is_empty() {
                let mut nodes = vec![Self::copy_raw_verbose_node(g, id, e)];
                self.fill_verbose_copy_side_tables(&mut nodes);
                return VerboseCopy {
                    bytes_per_sigop: bps,
                    nodes,
                    targets: Some(vec![0]),
                };
            }
        }
        let mut seen: HashMap<Txid, usize> = HashMap::new();
        let mut nodes: Vec<VerboseRawNode> = Vec::new();
        let mut targets = Vec::with_capacity(filter.len());
        let mut q = VecDeque::new();
        for &id in filter {
            if let Some(&idx) = seen.get(&id) {
                targets.push(idx);
                continue;
            }
            if !g.graph.contains(&id) {
                continue;
            }
            let root_idx = nodes.len();
            seen.insert(id, root_idx);
            let e = g.graph.get(&id).expect("checked contains");
            nodes.push(Self::copy_raw_verbose_node(g, id, e));
            q.push_back(root_idx);
            while let Some(cur_idx) = q.pop_front() {
                let neighbors: Vec<Txid> = nodes[cur_idx]
                    .parents
                    .iter()
                    .chain(nodes[cur_idx].children.iter())
                    .copied()
                    .collect();
                for n_id in neighbors {
                    if seen.contains_key(&n_id) {
                        continue;
                    }
                    let Some(ne) = g.graph.get(&n_id) else {
                        continue;
                    };
                    let ni = nodes.len();
                    seen.insert(n_id, ni);
                    nodes.push(Self::copy_raw_verbose_node(g, n_id, ne));
                    q.push_back(ni);
                }
            }
            targets.push(root_idx);
        }
        self.fill_verbose_copy_side_tables(&mut nodes);
        VerboseCopy {
            bytes_per_sigop: bps,
            nodes,
            targets: Some(targets),
        }
    }

    fn compute_verbose_rows(&self, copy: VerboseCopy) -> Vec<MempoolVerboseRow> {
        #[cfg(debug_assertions)]
        self.fire_after_verbose_copy();
        let bps = copy.bytes_per_sigop;
        let nodes = &copy.nodes;
        let target_count = copy.targets.as_ref().map_or(nodes.len(), Vec::len);
        let mut rows = Vec::with_capacity(target_count);
        if target_count == 0 {
            return rows;
        }
        let mut txid_to_idx: HashMap<Txid, usize> = HashMap::new();
        for (i, n) in nodes.iter().enumerate() {
            if !n.parents.is_empty() || !n.children.is_empty() {
                txid_to_idx.insert(n.txid, i);
            }
        }
        let mut computed: Vec<Option<ClusterNodeStats>> = if txid_to_idx.is_empty() {
            Vec::new()
        } else {
            vec![None; nodes.len()]
        };
        let iter_len = target_count;
        for pos in 0..iter_len {
            let ti = copy.targets.as_ref().map_or(pos, |ts| ts[pos]);
            let n = &nodes[ti];
            if n.parents.is_empty() && n.children.is_empty() {
                #[cfg(debug_assertions)]
                self.verbose_cluster_linearizations
                    .fetch_add(1, Ordering::Relaxed);
                rows.push(singleton_verbose_row(n, bps));
                continue;
            }
            if computed[ti].is_none() {
                self.compute_cluster_stats(nodes, bps, ti, &txid_to_idx, &mut computed);
            }
            if let Some(stats) = computed[ti] {
                rows.push(cluster_verbose_row(n, stats, bps));
            }
        }
        rows
    }

    fn compute_cluster_stats(
        &self,
        nodes: &[VerboseRawNode],
        bps: u64,
        start: usize,
        txid_to_idx: &HashMap<Txid, usize>,
        computed: &mut [Option<ClusterNodeStats>],
    ) {
        let mut member_idxs = vec![start];
        let mut in_cluster: HashSet<usize> = HashSet::new();
        in_cluster.insert(start);
        let mut head = 0usize;
        while head < member_idxs.len() {
            let cur = member_idxs[head];
            head += 1;
            for neighbor in nodes[cur].parents.iter().chain(nodes[cur].children.iter()) {
                if let Some(&ni) = txid_to_idx.get(neighbor) {
                    if in_cluster.insert(ni) {
                        member_idxs.push(ni);
                    }
                }
            }
        }
        // Match `TxGraph::cluster_of_delta` (`BTreeSet<Txid>`) tie-breaking order.
        member_idxs.sort_by_key(|&i| nodes[i].txid);
        let m = member_idxs.len();
        let mut adj_w = Vec::with_capacity(m);
        let mut vsize = Vec::with_capacity(m);
        let mut mod_fee_i128 = Vec::with_capacity(m);
        let mut feerates = Vec::with_capacity(m);
        let mut local_parents = Vec::with_capacity(m);
        for &ni in &member_idxs {
            let n = &nodes[ni];
            let aw = rbitcoin_mempool::graph::sigops_adjusted_weight(n.weight, n.sigop_cost, bps);
            let vs = rbitcoin_consensus::policy::vbytes_ceil(aw);
            let mf_wide = i128::from(n.fee_sat).saturating_add(i128::from(n.fee_delta));
            let mf = (n.fee_sat as i64).saturating_add(n.fee_delta);
            adj_w.push(aw);
            vsize.push(vs);
            mod_fee_i128.push(mf_wide);
            feerates.push(rbitcoin_mempool::linearize::FeeFrac::new(mf, aw));
            let ps: Vec<usize> = n
                .parents
                .iter()
                .filter_map(|p| {
                    member_idxs
                        .binary_search_by_key(p, |&idx| nodes[idx].txid)
                        .ok()
                })
                .collect();
            local_parents.push(ps);
        }
        let dep = rbitcoin_mempool::linearize::DepGraph::new(feerates.clone(), &local_parents);
        let lin = dep.linearize();
        #[cfg(debug_assertions)]
        self.verbose_cluster_linearizations
            .fetch_add(1, Ordering::Relaxed);
        let lin_feerates: Vec<rbitcoin_mempool::linearize::FeeFrac> =
            lin.iter().map(|&k| feerates[k]).collect();
        let mut chunk_of = vec![(0i64, 0u64); m];
        let mut offset = 0usize;
        for len in rbitcoin_mempool::linearize::chunk_lengths(&lin_feerates) {
            let slice = &lin[offset..offset + len];
            offset += len;
            let (mut cf_wide, mut cw) = (0i128, 0u64);
            for &k in slice {
                cf_wide = cf_wide.saturating_add(mod_fee_i128[k]);
                cw = cw.saturating_add(adj_w[k]);
            }
            let cf = cf_wide.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
            for &k in slice {
                chunk_of[k] = (cf, cw);
            }
        }
        for k in 0..m {
            let (ancestorcount, ancestorsize, ancestorfees, ancestor_mod_fee, signals_bip125) =
                sum_relatives(
                    dep.ancestor_positions(k),
                    &member_idxs,
                    nodes,
                    &vsize,
                    &mod_fee_i128,
                );
            let (descendantcount, descendantsize, descendantfees, descendant_mod_fee, _) =
                sum_relatives(
                    dep.descendant_positions(k),
                    &member_idxs,
                    nodes,
                    &vsize,
                    &mod_fee_i128,
                );
            let (chunk_fee, chunk_weight) = chunk_of[k];
            computed[member_idxs[k]] = Some(ClusterNodeStats {
                ancestorcount,
                ancestorsize,
                ancestorfees,
                ancestor_mod_fee,
                descendantcount,
                descendantsize,
                descendantfees,
                descendant_mod_fee,
                chunk_fee,
                chunk_weight,
                signals_bip125,
            });
        }
    }

    /// Core `-limitclustercount` and `-limitclustersize` (count, vbytes).
    pub fn cluster_limits(&self) -> (u32, u64) {
        let g = self.lock_read();
        (
            g.graph.cluster_count_limit() as u32,
            g.graph.cluster_vsize_limit(),
        )
    }

    /// Defaults when no hub is attached (`MAX_CLUSTER_COUNT`, `MAX_CLUSTER_VSIZE`).
    pub fn default_cluster_limits() -> (u32, u64) {
        (
            rbitcoin_mempool::MAX_CLUSTER_COUNT as u32,
            rbitcoin_mempool::MAX_CLUSTER_VSIZE,
        )
    }

    /// Cluster count/size overlay (`None` = keep default).
    pub fn set_cluster_limits(&self, count: Option<u32>, size_kvb: Option<u32>) {
        let (n, unsaved) = {
            let mut g = self.lock_write();
            let gone = g.set_cluster_limits(count, size_kvb);
            let unsaved = if gone.is_empty() {
                false
            } else {
                let u = self.unindex_txids(&gone).1;
                self.note_template_update();
                self.publish_fee_floor_in(&g);
                u
            };
            (gone.len(), unsaved)
        };
        if n > 0 {
            rbitcoin_log::info!("mempool: dropped {n} tx(s) over the cluster limits");
        }
        if unsaved {
            self.persist_unbroadcast_drop();
        }
    }

    /// True once no live non-trust entry lacks evidence for the current rules.
    /// `getmempoolinfo.loaded` publishes this completion signal.
    pub fn mempool_loaded(&self) -> bool {
        !self.lock_read().has_unchecked_entries()
    }

    /// Schedule a background recheck of loaded or rule-stale entries. Does
    /// nothing when no work is pending or a sweep is already scheduled.
    pub fn start_recheck_loaded(self: &Arc<Self>) {
        if let Ok(g) = self.inner.try_read() {
            if !g.has_unchecked_entries() {
                return;
            }
        }
        if self.recheck_scheduled.swap(true, Ordering::AcqRel) {
            return;
        }
        let hub = Arc::clone(self);
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            hub.recheck_scheduled.store(false, Ordering::Release);
            return;
        };
        handle.spawn_blocking(move || {
            let _g = crate::reactor::BlockingRegion::enter();
            let mut deferred_retries = 0u8;
            let mut extra_retries = 0u8;
            loop {
                let (_, deferred) = hub.recheck_loaded_status();
                hub.recheck_scheduled.store(false, Ordering::Release);
                if !hub.lock_read().has_unchecked_entries() {
                    break;
                }
                // A rule change can land after the pass saw no work. Reclaim
                // the scheduled bit to run again unless another starter won.
                if hub.recheck_scheduled.swap(true, Ordering::AcqRel) {
                    break;
                }
                if deferred {
                    deferred_retries = deferred_retries.saturating_add(1);
                    if deferred_retries > 5 {
                        hub.recheck_scheduled.store(false, Ordering::Release);
                        break;
                    }
                    // A store read can fail transiently, or a chain view can
                    // be mid-connect/reorg. Retry the deferred rows.
                    std::thread::sleep(Duration::from_millis(100));
                } else {
                    extra_retries = extra_retries.saturating_add(1);
                    if extra_retries > 3 {
                        hub.recheck_scheduled.store(false, Ordering::Release);
                        break;
                    }
                }
            }
        });
    }

    /// Recheck every live non-trust entry lacking evidence for the current
    /// rules, one at a time off the graph lock. Valid entries get their
    /// evidence stamped; failed entries leave with their descendants through
    /// the graph tree removal and relay unindex paths. Returns the count of
    /// transactions removed. Safe to call directly from a blocking thread;
    /// a background sweep already running is waited for and then this pass
    /// sees whatever remains.
    pub fn recheck_loaded(&self) -> usize {
        self.recheck_loaded_status().0
    }

    fn recheck_loaded_status(&self) -> (usize, bool) {
        let _guard = self.recheck_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut removed = 0usize;
        let mut deferred = false;
        loop {
            let candidates: Vec<(Txid, Wtxid, Arc<Transaction>, u64)> = {
                let g = self.lock_read();
                let rules = g.rules();
                let bps = g.graph.bytes_per_sigop();
                g.graph
                    .iter()
                    .filter_map(|(id, e)| {
                        if g.trust_kept.contains(id) || e.checked.is_some_and(|c| c.covers(&rules))
                        {
                            return None;
                        }
                        let tx = g.bodies.get(id).cloned()?;
                        let rate = rbitcoin_consensus::policy::fee_rate_sat_per_kvb(
                            e.fee_sat,
                            e.adjusted_weight(bps),
                        );
                        Some((*id, e.wtxid, tx, rate))
                    })
                    .collect()
            };
            if candidates.is_empty() {
                break;
            }
            let mut candidates = candidates;
            candidates.sort_by_key(|(_, _, _, rate)| std::cmp::Reverse(*rate));
            let mut progressed = 0usize;
            for (txid, wtxid, tx, _) in candidates {
                let rules = {
                    let g = self.lock_read();
                    let Some(e) = g.graph.get(&txid) else {
                        continue;
                    };
                    if e.wtxid != wtxid
                        || g.trust_kept.contains(&txid)
                        || e.checked.is_some_and(|c| c.covers(&g.rules()))
                    {
                        continue;
                    }
                    g.rules()
                };
                match self.recheck_entry(&txid, &wtxid, &tx, rules) {
                    RecheckOutcome::Checked { sigop_changed } => {
                        if sigop_changed {
                            self.mark_fee_dirty();
                        }
                        self.note_template_update();
                        progressed = progressed.saturating_add(1);
                    }
                    RecheckOutcome::Dropped(gone) => {
                        removed = removed.saturating_add(gone.len());
                        progressed = progressed.saturating_add(1);
                    }
                    RecheckOutcome::Deferred => {
                        deferred = true;
                    }
                    RecheckOutcome::Gone => {
                        progressed = progressed.saturating_add(1);
                    }
                }
            }
            if progressed == 0 {
                break;
            }
        }
        (removed, deferred)
    }

    fn recheck_entry(
        &self,
        txid: &Txid,
        wtxid: &Wtxid,
        tx: &Transaction,
        rules: TxRules,
    ) -> RecheckOutcome {
        let inputs = self.recheck_prevouts(txid, wtxid, tx);
        if let Err(RecheckSourceError::Gone) = inputs {
            return RecheckOutcome::Gone;
        }
        // After the inputs: a block that mines this tx spends them, and one
        // that connects during the read must not look like a double spend.
        // The spend shows before `tx.head` lists the block, so a miss says
        // the tx is not mined only when this, read first, is true.
        let head_complete = self.query.head_covers_fence();
        if let Some(outcome) = self.recheck_confirmed_entry(txid, wtxid) {
            return outcome;
        }
        let RecheckedPrevouts {
            prevouts,
            chain_coins,
            tip,
        } = match inputs {
            Ok(prevouts) => prevouts,
            Err(RecheckSourceError::Gone) => return RecheckOutcome::Gone,
            Err(RecheckSourceError::Unread) => return RecheckOutcome::Deferred,
            Err(RecheckSourceError::Bad(_)) if !head_complete => return RecheckOutcome::Deferred,
            Err(RecheckSourceError::Bad(reason)) => {
                return self.drop_rechecked(txid, wtxid, reason);
            }
        };
        let reserved_sigops = self.lock_read().graph.block_reserved_sigops();
        let sigop_cost =
            match recheck_tx_rules(tx, &prevouts, &chain_coins, tip, rules, reserved_sigops) {
                Ok(cost) => cost,
                Err(reason) => return self.drop_rechecked(txid, wtxid, &reason),
            };
        if let Err(e) = rbitcoin_consensus::verify_tx_scripts_rules(prevouts, tx.clone(), rules) {
            return self.drop_rechecked(txid, wtxid, &e.to_string());
        }
        self.recheck_mark_checked(txid, wtxid, rules, sigop_cost)
    }

    fn recheck_confirmed_entry(&self, txid: &Txid, wtxid: &Wtxid) -> Option<RecheckOutcome> {
        // A mined tx is already confirmed; remove just it and let its children
        // resolve its outputs from the chain instead of dropping the tree.
        match self.live_confirmed_strong(std::slice::from_ref(txid)) {
            Ok(hits) if hits.iter().any(|id| id == txid) => {
                Some(self.recheck_remove_confirmed(txid, wtxid))
            }
            Ok(_) => None,
            Err(()) => Some(RecheckOutcome::Deferred),
        }
    }

    fn recheck_remove_confirmed(&self, txid: &Txid, wtxid: &Wtxid) -> RecheckOutcome {
        let (outcome, unsaved) = {
            let mut g = self.lock_write();
            if !recheck_entry_matches(&g, txid, wtxid) {
                return RecheckOutcome::Gone;
            }
            let _ = g.remove_txid(txid, Removal::Committed(RemovalReason::Block));
            if g.graph.contains(txid) {
                (RecheckOutcome::Gone, false)
            } else {
                let unsaved = self.unindex_txid(txid).1;
                self.note_template_update();
                self.publish_fee_floor_in(&g);
                (RecheckOutcome::Dropped(vec![*txid]), unsaved)
            }
        };
        if unsaved {
            self.persist_unbroadcast_drop();
        }
        outcome
    }

    fn recheck_prevouts(
        &self,
        txid: &Txid,
        wtxid: &Wtxid,
        tx: &Transaction,
    ) -> Result<RecheckedPrevouts, RecheckSourceError> {
        #[cfg(debug_assertions)]
        self.run_between_relay_reads();
        let sources = self.recheck_sources(txid, wtxid, tx)?;
        let utxo = self.utxo_provider();
        utxo.note_spender(tx);
        let tip = self.chain_tip_ctx();
        let mut prevouts = Vec::with_capacity(sources.len());
        let mut chain_coins = Vec::with_capacity(sources.len());
        for source in sources {
            match source {
                RecheckSource::Mempool(out) => {
                    prevouts.push(out);
                    chain_coins.push(None);
                }
                RecheckSource::Chain(op) => {
                    let coin = recheck_chain_prevout(&utxo, &op)?;
                    prevouts.push(coin.txout.clone());
                    chain_coins.push(Some(coin));
                }
            }
        }
        Ok(RecheckedPrevouts {
            prevouts,
            chain_coins,
            tip,
        })
    }

    fn recheck_sources(
        &self,
        txid: &Txid,
        wtxid: &Wtxid,
        tx: &Transaction,
    ) -> Result<Vec<RecheckSource>, RecheckSourceError> {
        let g = self.lock_read();
        if !recheck_entry_matches(&g, txid, wtxid) {
            return Err(RecheckSourceError::Gone);
        }
        let mut sources = Vec::with_capacity(tx.input.len());
        for inp in &tx.input {
            let op = inp.previous_output;
            let Some(creator) = g.graph.creator(&op) else {
                sources.push(RecheckSource::Chain(op));
                continue;
            };
            let Some(out) = recheck_parent_output(&g, &creator, op.vout) else {
                return Err(RecheckSourceError::Bad("parent output missing"));
            };
            sources.push(RecheckSource::Mempool(out));
        }
        Ok(sources)
    }

    fn recheck_mark_checked(
        &self,
        txid: &Txid,
        wtxid: &Wtxid,
        rules: TxRules,
        sigop_cost: u64,
    ) -> RecheckOutcome {
        let mut g = self.lock_write();
        let old_cost = g.graph.get(txid).map(|e| e.sigop_cost);
        if !g.mark_checked(txid, wtxid, rules, sigop_cost) {
            return RecheckOutcome::Gone;
        }
        let sigop_changed = old_cost.is_some_and(|old| old != sigop_cost);
        RecheckOutcome::Checked { sigop_changed }
    }

    fn drop_rechecked(&self, txid: &Txid, wtxid: &Wtxid, reason: &str) -> RecheckOutcome {
        let (gone, unsaved) = {
            let mut g = self.lock_write();
            let gone = g.drop_recheck_failure(txid, wtxid);
            let unsaved = if gone.is_empty() {
                false
            } else {
                let u = self.unindex_txids(&gone).1;
                self.note_template_update();
                self.publish_fee_floor_in(&g);
                u
            };
            (gone, unsaved)
        };
        if gone.is_empty() {
            return RecheckOutcome::Gone;
        }
        if unsaved {
            self.persist_unbroadcast_drop();
        }
        rbitcoin_log::warn!(
            "mempool: recheck dropped {} tx(s) from {txid}: {reason}",
            gone.len()
        );
        RecheckOutcome::Dropped(gone)
    }

    /// Core `-bytespersigop` overlay: `0` disables sigop-adjusted sizing.
    pub fn set_bytes_per_sigop(&self, bytes_per_sigop: u64) {
        self.lock_write().set_bytes_per_sigop(bytes_per_sigop);
    }

    /// Weight budget in WU.
    pub fn set_max_weight(&self, wu: u64) {
        self.lock_write().max_weight = wu;
    }

    /// Min-relay overlay (sat/kvB). `0` admits any non-negative fee.
    pub fn set_min_relay_sat_kvb(&self, sat_kvb: u64) {
        self.min_relay_sat_kvb.store(sat_kvb, Ordering::Release);
        self.lock_write().set_min_relay_sat_kvb(sat_kvb);
        self.publish_fee_floor();
    }

    pub fn min_relay_sat_kvb(&self) -> u64 {
        self.min_relay_sat_kvb.load(Ordering::Acquire)
    }

    /// In-mempool ancestors of `txid`, **excluding** itself (Core RPC).
    pub fn ancestor_txids(&self, txid: &Txid) -> Option<Vec<Txid>> {
        let g = self.lock_read();
        let mut set = g.graph.ancestor_set(txid)?;
        set.remove(txid);
        Some(set.into_iter().collect())
    }

    /// In-mempool descendants of `txid`, **excluding** itself (Core RPC).
    pub fn descendant_txids(&self, txid: &Txid) -> Option<Vec<Txid>> {
        let g = self.lock_read();
        let mut set = g.graph.descendant_set(txid)?;
        set.remove(txid);
        Some(set.into_iter().collect())
    }

    pub fn wtxid_of(&self, txid: &Txid) -> Option<bitcoin::Wtxid> {
        self.lock_read().graph.get(txid).map(|e| e.wtxid)
    }

    /// Positions in `txs` of the members of each cluster they would make with
    /// the pool that exceeds the count or size cap. Members share a cluster
    /// through a spend inside `txs` or a pool cluster both spend from. A
    /// member that touches neither is a cluster of its own. `txs` are the
    /// package members that passed their checks before scripts. One a real admit has
    /// pooled since is asked under the same read lock and counts once,
    /// through its pool cluster, so it is never reported.
    pub fn package_clusters_over_cap(&self, txs: &[bitcoin::Transaction]) -> BTreeSet<usize> {
        fn root(group: &mut [usize], mut i: usize) -> usize {
            while group[i] != i {
                group[i] = group[group[i]];
                i = group[i];
            }
            i
        }
        let g = self.lock_read();
        let ids: Vec<Txid> = txs.iter().map(|t| t.compute_txid()).collect();
        let pooled: Vec<bool> = ids.iter().map(|id| g.graph.contains(id)).collect();
        let index: HashMap<Txid, usize> = ids
            .iter()
            .enumerate()
            .filter(|(i, _)| !pooled[*i])
            .map(|(i, id)| (*id, i))
            .collect();
        let mut group: Vec<usize> = (0..txs.len()).collect();
        let mut pool_parents = vec![BTreeSet::new(); txs.len()];
        let mut first_spender: HashMap<Txid, usize> = HashMap::new();
        // One component walk per distinct pool parent, not per input.
        let mut rep_of: HashMap<Txid, Option<Txid>> = HashMap::new();
        for (i, tx) in txs.iter().enumerate() {
            if pooled[i] {
                continue;
            }
            for inp in &tx.input {
                let pid = inp.previous_output.txid;
                let joined = if let Some(&j) = index.get(&pid) {
                    j
                } else if let Some(rep) = *rep_of
                    .entry(pid)
                    .or_insert_with(|| g.graph.cluster_rep(&pid))
                {
                    pool_parents[i].insert(pid);
                    *first_spender.entry(rep).or_insert(i)
                } else {
                    continue;
                };
                let (a, b) = (root(&mut group, i), root(&mut group, joined));
                group[a] = b;
            }
        }
        let mut clusters: BTreeMap<usize, (BTreeSet<Txid>, Vec<usize>, u64)> = BTreeMap::new();
        for (i, tx) in txs.iter().enumerate() {
            if pooled[i] {
                continue;
            }
            let c = clusters.entry(root(&mut group, i)).or_default();
            c.0.append(&mut pool_parents[i]);
            c.1.push(i);
            c.2 = c.2.saturating_add(tx.weight().to_wu());
        }
        clusters
            .into_values()
            .filter(|(parents, members, weight)| {
                g.graph
                    .cluster_would_exceed(parents, members.len(), *weight)
            })
            .flat_map(|(_, members, _)| members)
            .collect()
    }

    /// Core `getmempoolfeeratediagram`: `(0, 0)`, then the running sum of
    /// `(sigop-adjusted weight, modified fee)` over every mining chunk, in
    /// Core's chunk order: higher exact feerate, then smaller equal-feerate
    /// prefix weight, then smaller maximum txid.
    pub fn feerate_diagram(&self) -> Vec<(u64, i64)> {
        use rbitcoin_mempool::linearize::FeeFrac;
        use std::cmp::Ordering;
        let deltas = self.snapshot_fee_deltas();
        let d = |id: Txid| deltas.get(&id).copied().unwrap_or(0);
        let g = self.lock_read();
        let mut chunks: Vec<((u64, i64), u64, Option<Txid>)> = g
            .graph
            .mining_chunks_for_delta(&d)
            .into_iter()
            .map(|ch| {
                let ids: BTreeSet<_> = ch.txids.iter().copied().collect();
                let fee = g.graph.set_modified_fee(&ids, &d);
                let max_txid = ch.txids.iter().max().copied();
                ((ch.weight, fee), ch.equal_feerate_prefix_weight, max_txid)
            })
            .collect();
        drop(g);
        chunks.sort_by(|((aw, af), a_prefix, a_max), ((bw, bf), b_prefix, b_max)| {
            let (a, b) = (FeeFrac::new(*af, *aw), FeeFrac::new(*bf, *bw));
            if a.higher_rate(&b) {
                return Ordering::Less;
            }
            if b.higher_rate(&a) {
                return Ordering::Greater;
            }
            a_prefix.cmp(b_prefix).then(a_max.cmp(b_max))
        });
        let sums = chunks
            .into_iter()
            .scan((0u64, 0i64), |sum, ((weight, fee), _, _)| {
                *sum = (sum.0.saturating_add(weight), sum.1.saturating_add(fee));
                Some(*sum)
            });
        std::iter::once((0, 0)).chain(sums).collect()
    }

    /// Live mempool spender of `op`, if any.
    pub(crate) fn spending_txid(&self, op: &OutPoint) -> Option<Txid> {
        self.lock_read().graph.conflict_txid(op)
    }

    /// The live tx that creates `op` and the live tx that spends it, with
    /// their Electrum heights, under one read lock.
    pub(crate) fn outpoint_pool_status(&self, op: &OutPoint) -> PoolOutpoint {
        let g = self.lock_read();
        let funder_height = g
            .get_tx(&op.txid)
            .filter(|tx| tx.output.len() > op.vout as usize)
            .map(|tx| electrum_pool_height(&g, tx));
        let spender = g.graph.conflict_txid(op).and_then(|txid| {
            g.get_tx(&txid)
                .map(|tx| (txid, electrum_pool_height(&g, tx)))
        });
        PoolOutpoint {
            funder_height,
            spender,
        }
    }

    /// Async sequential `submitpackage`: keeps individual accepts, then
    /// package-evaluates min-relay and missing-input remainders (Core `AcceptPackage`).
    /// `package_eval` false keeps each individual result: an RPC `maxfeerate`
    /// miss must not be waived by the child-with-parents feerate
    /// (`rpc_packages.py`).
    ///
    /// Does not detach. HTTP `submitpackage` runs this on the admit task so
    /// trim still happens after the request drops.
    pub async fn submit_package_rpc_eval_async(
        self: &Arc<Self>,
        txs: Vec<Transaction>,
        package_eval: bool,
    ) -> SubmitPackage {
        let _lane = self.api_lane().await;
        self.submit_package_rpc_eval_work(txs, package_eval).await
    }

    async fn submit_package_rpc_eval_work(
        self: &Arc<Self>,
        txs: Vec<Transaction>,
        package_eval: bool,
    ) -> SubmitPackage {
        let mut stages = rbitcoin_mempool::AcceptStageUs::default();
        let mut lock_us = 0u64;
        let t0 = Instant::now();
        let mut pass1_tested = rbitcoin_mempool::TestedMembers::for_independent_commits();
        let mut pass1: Vec<Result<rbitcoin_mempool::PreparedAdmit, AcceptError>> =
            Vec::with_capacity(txs.len());
        let mut pass1_indices: Vec<(usize, Transaction, rbitcoin_mempool::PreparedAdmit)> =
            Vec::new();
        for (i, tx) in txs.iter().enumerate() {
            let spec = AdmitSpec {
                report_orphans: true,
                fee_delta: rbitcoin_mempool::IncomingDelta::FromSnapshot,
                time_prepare_lock: false,
                min_relay: None,
                waive: false,
                sibling_eviction: rbitcoin_mempool::SiblingEviction::On,
                replacement: rbitcoin_mempool::Replacement::Priced,
            };
            match self
                .stage_scripts_scoped(
                    tx,
                    spec,
                    Some(Arc::new(pass1_tested.clone())),
                    None,
                    &mut stages,
                    &mut lock_us,
                )
                .await
            {
                Ok(prep) => {
                    pass1_tested.push(Arc::new(tx.clone()));
                    pass1_tested.note_replaced(prep.staged_replaced.iter().copied());
                    pass1_indices.push((i, tx.clone(), prep.clone()));
                    pass1.push(Ok(prep));
                }
                Err(e) => {
                    pass1.push(Err(e));
                }
            }
        }
        let rest: Vec<(usize, Transaction)> = txs
            .iter()
            .enumerate()
            .zip(pass1.iter())
            .filter(|((_, _), r)| r.as_ref().err().is_some_and(package_rpc_retry))
            .map(|((i, tx), _)| (i, tx.clone()))
            .collect();
        let rest_txs: Vec<Transaction> = rest.iter().map(|(_, tx)| tx.clone()).collect();
        let mut pass2_staged: Option<Vec<(usize, Transaction, rbitcoin_mempool::PreparedAdmit)>> =
            None;
        let mut pass2_err: Option<AcceptError> = None;
        if package_eval && rest_txs.len() >= 2 {
            let hub = Arc::clone(self);
            let rest_shape = rest_txs.clone();
            let tested_snap = Arc::new(pass1_tested.clone());
            let checked = crate::reactor::off_pool_budgeted(move || {
                Self::check_package_shape(&rest_shape)?;
                let package = PackageMembers::new(&rest_shape)?;
                let utxo = hub.utxo_provider();
                let g = hub.lock_read();
                let sat_kvb = g.mempool_min_fee_sat_kvb();
                let bps = g.graph.bytes_per_sigop();
                let member_min = if g.package_meets_min_relay_with_tested(
                    &rest_shape,
                    &utxo,
                    sat_kvb,
                    bps,
                    Some(&tested_snap),
                ) {
                    Some(0)
                } else {
                    None
                };
                Ok::<_, AcceptError>((member_min, package))
            })
            .await;
            match checked {
                Ok((member_min, package)) => {
                    let mut rest_tested = pass1_tested;
                    let mut staged = Vec::with_capacity(rest.len());
                    let mut failed = None;
                    for (i, tx) in &rest {
                        let spec = AdmitSpec {
                            report_orphans: true,
                            fee_delta: rbitcoin_mempool::IncomingDelta::FromSnapshot,
                            time_prepare_lock: true,
                            min_relay: member_min,
                            waive: false,
                            sibling_eviction: rbitcoin_mempool::SiblingEviction::for_package(
                                rest.len(),
                            ),
                            replacement: rbitcoin_mempool::Replacement::ByPackage,
                        };
                        match self
                            .stage_scripts_scoped(
                                tx,
                                spec,
                                Some(Arc::new(rest_tested.clone())),
                                Some(Arc::clone(&package)),
                                &mut stages,
                                &mut lock_us,
                            )
                            .await
                        {
                            Ok(prep) => {
                                rest_tested.push(Arc::new(tx.clone()));
                                rest_tested.note_replaced(prep.staged_replaced.iter().copied());
                                staged.push((*i, tx.clone(), prep));
                            }
                            Err(e) => {
                                failed = Some(e);
                                break;
                            }
                        }
                    }
                    if let Some(e) = failed {
                        pass2_err = Some(e);
                    } else {
                        pass2_staged = Some(staged);
                    }
                }
                Err(e) => {
                    pass2_err = Some(e);
                }
            }
        }
        let hub = Arc::clone(self);
        let txs_c = txs;
        let (rows, dirty, chunk_fees, promoted) = crate::reactor::off_pool_budgeted(move || {
            let utxo = hub.utxo_provider();
            let mut seen_txids: Vec<Txid> = Vec::new();
            let mut sample_all = |v: Vec<(usize, Transaction, rbitcoin_mempool::PreparedAdmit)>| {
                v.into_iter()
                    .map(|(i, tx, prep)| {
                        let body = Arc::new(tx);
                        let sample = hub.sample_chain_coins_after(&body, &utxo, &seen_txids);
                        seen_txids.push(body.compute_txid());
                        (i, body, prep, sample)
                    })
                    .collect::<Vec<_>>()
            };
            let p1_items = sample_all(pass1_indices);
            let mut p2_items = pass2_staged.map(sample_all);
            let accept_secs = hub.relay_now_secs();
            let (rows, dirty, chunk_fees, promoted, anns) = {
                let mut g = hub.lock_write();
                g.last_accept_stages = stages;
                let mut out: Vec<Result<AcceptResult, AcceptError>> = pass1
                    .into_iter()
                    .map(|r| match r {
                        Ok(_) => Err(AcceptError::Policy("mempool full")),
                        Err(e) => Err(e),
                    })
                    .collect();
                let mut all_evicted: Vec<Txid> = Vec::new();
                let mut p1_committed: Vec<(usize, Arc<Transaction>, AcceptResult, Vec<TxOut>)> =
                    Vec::new();
                for (i, body, prep, sample) in p1_items {
                    let (committed, _victims) = hub.commit_rechecked_batch(
                        &mut g,
                        Arc::clone(&body),
                        prep,
                        &utxo,
                        accept_secs,
                        &sample,
                    );
                    match committed.result {
                        Ok(r) => {
                            all_evicted.extend(r.replaced.iter().copied());
                            all_evicted.extend(r.evicted.iter().copied());
                            out[i] = Ok(r.clone());
                            p1_committed.push((i, body, r, committed.prevouts));
                        }
                        Err(e) => {
                            all_evicted.extend(committed.failed_evict);
                            out[i] = Err(e);
                        }
                    }
                }
                let mut p2_committed: Vec<(usize, Arc<Transaction>, AcceptResult, Vec<TxOut>)> =
                    Vec::new();
                let mut rest_err: Option<AcceptError> = pass2_err;
                let package_rbf = p2_items.as_ref().and_then(|items| {
                    let members: Vec<_> = items
                        .iter()
                        .map(|(_, body, prep, _)| (body.as_ref(), prep))
                        .collect();
                    let deltas = &items.first()?.3.fee_deltas;
                    g.check_package_replacement(&members, deltas).err()
                });
                if let Some(e) = package_rbf {
                    rest_err = Some(e);
                    p2_items = None;
                }
                if let Some(items) = p2_items {
                    let mut rest_accepted: Vec<AcceptResult> = Vec::with_capacity(items.len());
                    let mut rest_victims: Vec<rbitcoin_mempool::UnlinkedVictim> = Vec::new();
                    for (i, body, prep, sample) in items {
                        let (committed, victims) = hub.commit_rechecked_batch(
                            &mut g,
                            Arc::clone(&body),
                            prep,
                            &utxo,
                            accept_secs,
                            &sample,
                        );
                        match committed.result {
                            Ok(r) => {
                                rest_accepted.push(r.clone());
                                rest_victims.extend(victims);
                                p2_committed.push((i, body, r, committed.prevouts));
                            }
                            Err(e) => {
                                all_evicted.extend(committed.failed_evict);
                                for r in &rest_accepted {
                                    all_evicted.extend(r.evicted.iter().copied());
                                }
                                all_evicted.extend(g.rollback_batch(
                                    &rest_accepted,
                                    std::mem::take(&mut rest_victims),
                                ));
                                p2_committed.clear();
                                rest_err = Some(e);
                                break;
                            }
                        }
                    }
                    if rest_err.is_none() {
                        let trim_gone = g.evict_to_budget();
                        all_evicted.extend(trim_gone);
                        if rest_accepted.iter().any(|r| !g.graph.contains(&r.txid)) {
                            for r in &rest_accepted {
                                all_evicted.extend(r.evicted.iter().copied());
                            }
                            all_evicted.extend(g.rollback_batch(&rest_accepted, rest_victims));
                            all_evicted.extend(g.evict_to_budget());
                            p2_committed.clear();
                            rest_err = Some(AcceptError::Policy("mempool full"));
                        }
                    } else {
                        all_evicted.extend(g.evict_to_budget());
                    }
                } else {
                    all_evicted.extend(g.evict_to_budget());
                }
                g.sync_deaths();
                let absent_evicted: Vec<Txid> = all_evicted
                    .into_iter()
                    .filter(|t| !g.graph.contains(t))
                    .collect();
                let (evicted_shs, mut unsaved) = hub.unindex_txids(&absent_evicted);
                if !absent_evicted.is_empty() {
                    hub.note_template_update();
                }
                let mut dirty = UnbroadcastDirty::default();
                let mut live_ids = Vec::new();
                let mut anns = Vec::new();
                let mut published_first = false;
                for (i, body, r, prev) in p1_committed.into_iter().chain(p2_committed) {
                    if !g.graph.contains(&r.txid) {
                        out[i] = Err(AcceptError::Policy("mempool full"));
                        continue;
                    }
                    out[i] = Ok(r.clone());
                    let d = hub.note_committed(
                        &mut g,
                        &body,
                        TxOrigin::Local,
                        AdmitUnbroadcast::Record,
                        &Ok(r.clone()),
                    );
                    dirty.added |= d.added;
                    dirty.dropped |= d.dropped;
                    let extra = if !published_first {
                        published_first = true;
                        evicted_shs.as_slice()
                    } else {
                        &[]
                    };
                    let (u, ann) = hub.publish_in_lock(&g, &body, &r, &prev, extra);
                    unsaved |= u;
                    anns.push(ann);
                    live_ids.push(r.txid);
                }
                dirty.dropped |= unsaved;
                let chunk_fees = Self::chunk_fees_in(&g, &live_ids);
                hub.publish_fee_floor_in(&g);
                let admitted = rest_err.map_or_else(|| Ok(Vec::new()), Err);
                let mut reason = if package_eval && rest_txs.len() >= 2 {
                    Self::note_package_eval(&txs_c, &rest_txs, &mut out, admitted)
                } else {
                    None
                };
                let live_wtxid = |txid: &Txid| g.graph.get(txid).map(|e| e.wtxid);
                let package_kept = rest_txs.len() >= 2
                    && rest_txs
                        .iter()
                        .all(|tx| live_wtxid(&tx.compute_txid()) == Some(tx.compute_wtxid()));
                let fee_with =
                    package_kept.then(|| rest_txs.iter().map(|tx| tx.compute_txid()).collect());
                let mut rows = Vec::with_capacity(txs_c.len());
                for (tx, mut slot) in txs_c.iter().zip(out) {
                    let id = tx.compute_txid();
                    let in_package = fee_with
                        .as_ref()
                        .is_some_and(|ids: &Vec<Txid>| ids.contains(&id));
                    let live = live_wtxid(&id);
                    if live.is_some() {
                        if slot.is_err() {
                            if let Some(ok) = hub.live_accept_result_in(&g, &id) {
                                slot = Ok(ok);
                            }
                        }
                    } else if slot.is_ok() {
                        reason = None;
                        slot = Err(AcceptError::Policy("mempool full"));
                    }
                    rows.push(SubmitPackageRow {
                        result: slot,
                        fee_with: in_package.then(|| fee_with.clone().unwrap_or_default()),
                        other_wtxid: live.filter(|w| *w != tx.compute_wtxid()),
                    });
                }
                (
                    SubmitPackage { rows, reason },
                    dirty,
                    chunk_fees,
                    live_ids,
                    anns,
                )
            };
            for ann in anns {
                hub.emit_announce(ann);
            }
            (rows, dirty, chunk_fees, promoted)
        })
        .await;
        let us = t0.elapsed().as_micros() as u64;
        let hub = Arc::clone(self);
        let promoted_c = promoted.clone();
        crate::reactor::off_pool(move || {
            dirty.persist_in(&hub);
            hub.meter_accept_stages(lock_us, stages);
            hub.note_fee_flow_rates(&chunk_fees);
            if !promoted_c.is_empty() {
                let per = us / (promoted_c.len() as u64);
                for _ in &promoted_c {
                    hub.meter_accept_wall(per, true);
                }
            }
            hub.kick_isolated_if_live(&promoted_c);
            let _ = hub.expire_stale();
        })
        .await;
        for id in promoted {
            self.promote_orphans_async(id).await;
        }
        rows
    }

    /// Stamps a mempool-full package failure on the remainder and returns
    /// the package-level reason, if Core would report one.
    fn note_package_eval(
        txs: &[Transaction],
        rest: &[Transaction],
        out: &mut [Result<AcceptResult, AcceptError>],
        admitted: Result<Vec<AcceptResult>, AcceptError>,
    ) -> Option<&'static str> {
        let Err(e) = admitted else {
            return None;
        };
        let rest_ids: std::collections::BTreeSet<Txid> =
            rest.iter().map(|t| t.compute_txid()).collect();
        // Core `AcceptPackage` quits early, with no package evaluation, when
        // a member fails alone for a reason a package cannot fix.
        let quit_early = txs
            .iter()
            .zip(out.iter())
            .any(|(tx, slot)| slot.is_err() && !rest_ids.contains(&tx.compute_txid()));
        if let AcceptError::Policy("mempool full") = e {
            for (tx, slot) in txs.iter().zip(out.iter_mut()) {
                if package_full_slot(rest_ids.contains(&tx.compute_txid()), slot.is_err()) {
                    *slot = Err(AcceptError::Policy("mempool full"));
                }
            }
        }
        if quit_early {
            return None;
        }
        package_eval_reason(&e)
    }

    #[doc(hidden)]
    pub fn live_accept_result(&self, txid: &Txid) -> Option<AcceptResult> {
        let g = self.lock_read();
        self.live_accept_result_in(&g, txid)
    }

    fn live_accept_result_in(&self, g: &ActiveMempool, txid: &Txid) -> Option<AcceptResult> {
        let e = g.graph.get(txid)?;
        let (txid, fee_sat, weight, slot, seq) = (
            e.txid,
            e.fee_sat,
            e.adjusted_weight(g.graph.bytes_per_sigop()),
            e.slot,
            // Already live: no row before now belongs to this result.
            g.mempool_sequence(),
        );
        let began = seq;
        Some(AcceptResult {
            txid,
            fee_sat,
            modified_fee_sat: rbitcoin_consensus::policy::modified_fee_sat(
                fee_sat,
                // The pool's copy: `fee_deltas` is taken before `inner`.
                g.graph.fee_delta(txid),
            ),
            weight,
            slot,
            began,
            seq,
            accept_secs: self
                .accept_time_txid(&txid)
                .unwrap_or_else(|| self.relay_now_secs()),
            replaced: Vec::new(),
            replaced_txs: Vec::new(),
            replaced_accept_secs: Default::default(),
            replaced_heights: Default::default(),
            replaced_trust: Vec::new(),
            evicted: Vec::new(),
        })
    }

    #[allow(clippy::type_complexity)] // cluster RPC parts: adjusted weight, member count, chunks
    /// `getmempoolcluster` payload from the live graph (weights sigop-adjusted).
    pub fn cluster_rpc(&self, txid: &Txid) -> Option<(u64, usize, Vec<(i64, u64, Vec<Txid>)>)> {
        let deltas = self.snapshot_fee_deltas();
        let d = |id: Txid| deltas.get(&id).copied().unwrap_or(0);
        let g = self.lock_read();
        let c = g.graph.cluster_of_delta(txid, &d)?;
        let chunks: Vec<_> = c
            .chunks
            .iter()
            .map(|ch| {
                let ids: std::collections::BTreeSet<_> = ch.txids.iter().copied().collect();
                let fee = g.graph.set_modified_fee(&ids, &d);
                (fee, ch.weight, ch.txids.clone())
            })
            .collect();
        // Core `clusterweight` is sigop-adjusted; `total_weight` is the raw
        // cluster-limit basis, chunk weights are adjusted.
        let adjusted = chunks.iter().fold(0u64, |w, ch| w.saturating_add(ch.1));
        Some((adjusted, c.members.len(), chunks))
    }

    /// Core `MempoolPath`: `{datadir}/mempool.dat`, beside this pool's
    /// `{datadir}/mempool/`.
    pub fn core_mempool_dat_path(&self) -> PathBuf {
        self.dir.with_file_name("mempool.dat")
    }

    /// Core `DumpMempool`: write [`Self::core_mempool_dat_path`] as a
    /// version 2 file obfuscated with `key`, through `mempool.dat.new`, a
    /// sync and a rename.
    pub fn save_core_mempool_dat(&self, key: [u8; 8]) -> std::io::Result<PathBuf> {
        let bytes = self.core_mempool_dat().encode(Some(key));
        let path = self.core_mempool_dat_path();
        let tmp = path.with_file_name("mempool.dat.new");
        // A power cut may bring the previous dump back, as in Core.
        rbitcoin_store::replace::Staged::write(&tmp, &bytes)?
            .sync()?
            .rename(&path)?
            .dir_unsynced();
        rbitcoin_log::info!(
            "Dumped mempool: {} transactions, {} bytes dumped to file",
            self.live_count(),
            bytes.len()
        );
        Ok(path)
    }

    /// Core `LoadMempool` over a decoded `mempool.dat`. Each entry goes
    /// through [`Self::import_tx`]; one older than `-mempoolexpiry` is skipped.
    pub fn load_core_mempool_dat(
        self: &Arc<Self>,
        dat: rbitcoin_mempool::CoreMempoolDat,
        opts: CoreDatImport,
    ) {
        let now = self.relay_now_secs() as i64;
        let oldest = now.saturating_sub(self.expiry_secs.load(Ordering::Relaxed) as i64);
        let mut done = CoreDatImported::default();
        let mut newly_marked = HashSet::new();
        for e in dat.txs {
            let txid = e.tx.compute_txid();
            let time = if opts.use_current_time { now } else { e.time };
            if e.fee_delta != 0 && opts.apply_fee_delta_priority {
                self.add_fee_delta(txid, e.fee_delta);
            }
            if time <= oldest {
                done.expired += 1;
                continue;
            }
            let mark = if opts.apply_unbroadcast_set && dat.unbroadcast.contains(&txid) {
                AdmitUnbroadcast::Record
            } else {
                AdmitUnbroadcast::Skip
            };
            match self.import_tx_inner(&e.tx, time.max(0) as u64, mark) {
                Ok(_) => {
                    if matches!(mark, AdmitUnbroadcast::Record) {
                        newly_marked.insert(txid);
                    }
                    done.succeeded += 1;
                }
                Err(_) if self.contains(&txid) => done.already_there += 1,
                Err(_) => done.failed += 1,
            }
        }
        if opts.apply_fee_delta_priority {
            for (txid, delta) in dat.deltas {
                self.add_fee_delta(txid, delta);
            }
            self.persist_fee_deltas();
        }
        if opts.apply_unbroadcast_set {
            done.unbroadcast = dat.unbroadcast.len() as u64;
            for txid in dat.unbroadcast {
                if !newly_marked.contains(&txid) && self.contains(&txid) {
                    self.note_unbroadcast(txid);
                }
            }
        }
        rbitcoin_log::info!(
            "Imported mempool transactions from file: {} succeeded, {} failed, {} expired, {} already there, {} waiting for initial broadcast",
            done.succeeded,
            done.failed,
            done.expired,
            done.already_there,
            done.unbroadcast
        );
    }

    /// Core `DumpMempool` contents: live txs in mining order with their
    /// accept time and fee delta, the deltas of txids not in the pool, and
    /// the unbroadcast set.
    fn core_mempool_dat(&self) -> rbitcoin_mempool::CoreMempoolDat {
        let mut deltas: BTreeMap<Txid, i64> = self.prioritised_txs().into_iter().collect();
        let live: Vec<(Txid, Transaction)> = {
            let g = self.lock_read();
            let delta = |id: Txid| deltas.get(&id).copied().unwrap_or(0);
            g.graph
                .mining_order(&delta)
                .into_iter()
                .filter_map(|t| g.get_tx(&t).map(|tx| (t, tx.clone())))
                .collect()
        };
        let txs = live
            .into_iter()
            .map(|(txid, tx)| rbitcoin_mempool::CoreDatTx {
                tx,
                time: self.accept_time_txid(&txid).unwrap_or(0) as i64,
                fee_delta: deltas.remove(&txid).unwrap_or(0),
            })
            .collect();
        let unbroadcast = self
            .unbroadcast
            .lock()
            .unwrap()
            .live
            .iter()
            .copied()
            .collect();
        rbitcoin_mempool::CoreMempoolDat {
            txs,
            deltas,
            unbroadcast,
        }
    }

    /// Mark `txid` unbroadcast after it is already live (e.g., `mempool.dat`
    /// import). Admits use [`AdmitUnbroadcast::Record`] so the mark is written
    /// under the commit lock.
    pub fn note_unbroadcast(&self, txid: Txid) {
        {
            // A removal keeps an unbroadcast tx, and decides that under the
            // write lock.
            let pool = self.inner.read().unwrap();
            if !pool.graph.contains(&txid) {
                return;
            }
            self.unbroadcast.lock().unwrap().live.insert(txid);
        }
        self.persist_unbroadcast();
        // A peer whose own relay flag is off may have read the accept-time
        // release before this note and skipped it. The note itself queues the
        // tx again; the backlog dedupe drops a duplicate still pending.
        let _ = self.enqueue_inv_txid(&txid);
    }

    fn kick_isolated(&self, txid: &Txid) {
        if self.isolated_broadcast() && self.local_origin.lock().unwrap().queue(txid) {
            self.isolated_wake.notify_one();
        }
    }

    /// Mark `txid` local origin and queue it for the isolated loop without an
    /// admit. Tests only: a txid the loop must skip.
    #[doc(hidden)]
    pub fn queue_isolated(&self, txid: Txid) {
        self.local_origin.lock().unwrap().mark(txid);
        self.kick_isolated(&txid);
    }

    /// How many txids were ever queued for the isolated loop.
    #[doc(hidden)]
    pub fn isolated_queued(&self) -> u64 {
        self.local_origin.lock().unwrap().next
    }

    /// The oldest local tx waiting for isolated broadcast, and how many wait
    /// behind it. Each queued tx is returned once, and only while it is in
    /// the mempool.
    pub async fn next_isolated(&self) -> (Txid, usize) {
        loop {
            if let Some(next) = self.local_origin.lock().unwrap().take() {
                return next;
            }
            // A `notify_one` with no waiter leaves a permit, so a queue
            // between `take` and here still wakes this await.
            self.isolated_wake.notified().await;
        }
    }

    pub fn note_returned(&self, txid: &Txid) {
        if !self.isolated_broadcast() {
            return;
        }
        let ended = {
            let mut origin = self.local_origin.lock().unwrap();
            match origin.txs.get_mut(txid) {
                Some(IsolatedTurn::Taken { returned, .. }) => {
                    *returned = true;
                    false
                }
                // `Ending` keeps the row visible to `skip_standing_inv` and
                // stops the one-shot loop from taking it. The drop is after
                // the age stamp. `peer.rs` only calls `note_returned` once
                // `try_contains_wtxid` proves a standing peer holds this live
                // witness, so a `Waiting` or `Held` turn also ends here.
                Some(IsolatedTurn::Ending) | None => false,
                Some(_) => {
                    origin.txs.insert(*txid, IsolatedTurn::Ending);
                    true
                }
            }
        };
        if ended {
            self.end_local_origin(txid);
        }
    }

    pub fn requeue_unreturned(&self) -> usize {
        let now = self.relay_now_secs();
        let mut origin = self.local_origin.lock().unwrap();
        let mut order = origin.next;
        let mut requeued = 0;
        for turn in origin.txs.values_mut() {
            let IsolatedTurn::Sent { due, sends } = *turn else {
                continue;
            };
            if due.saturating_sub(now) > 0 || sends >= ISOLATED_SEND_CAP {
                continue;
            }
            order += 1;
            *turn = IsolatedTurn::Waiting { order, sends };
            requeued += 1;
        }
        origin.next = order;
        drop(origin);
        if requeued > 0 {
            self.isolated_wake.notify_one();
        }
        requeued
    }

    /// The send of `turn` ended. Nothing happens when the txid has a later turn.
    pub fn isolated_sent(&self, txid: &Txid, turn: u64) {
        self.finish_isolated(txid, turn, 1);
    }

    fn finish_isolated(&self, txid: &Txid, ending: u64, counted: u32) {
        let ended = {
            let mut origin = self.local_origin.lock().unwrap();
            match origin.txs.get(txid) {
                Some(IsolatedTurn::Taken {
                    turn,
                    returned,
                    sends,
                }) if *turn == ending => {
                    let ended = *returned;
                    // `Ending` keeps the row through the age stamp when `ended`.
                    // The echo has not arrived yet when it is not.
                    let next = if ended {
                        IsolatedTurn::Ending
                    } else {
                        IsolatedTurn::Sent {
                            due: self.relay_now_secs() + isolated_resend_delay_secs(),
                            sends: sends.saturating_add(counted),
                        }
                    };
                    origin.txs.insert(*txid, next);
                    ended
                }
                _ => false,
            }
        };
        if ended {
            self.end_local_origin(txid);
        }
    }

    /// Move relay age to now, then drop the row. An inv tick that sees the
    /// row already gone still reads the submit time and can INV an inbound peer.
    fn end_local_origin(&self, txid: &Txid) {
        self.restamp_relay_age(txid);
        let removed = {
            let mut origin = self.local_origin.lock().unwrap();
            if matches!(origin.txs.get(txid), Some(IsolatedTurn::Ending)) {
                origin.txs.remove(txid);
                true
            } else {
                false
            }
        };
        // The bucket may have released this tx while `skip_standing_inv` was
        // set, and the session then advanced past it. Queue it once more now
        // that a standing peer may hear it.
        if removed {
            let _ = self.requeue_inv(txid);
        }
    }

    /// The private broadcast is over. Inbound inv age counts from now, not
    /// from submit, and the expiry order follows that same stamp.
    fn restamp_relay_age(&self, txid: &Txid) {
        let now = self.relay_now_secs();
        let mut ix = self.relay_index.lock().unwrap();
        let ix = &mut *ix;
        let Some(wtxid) = ix.wtxid_by_txid.get(txid).copied() else {
            return;
        };
        let Some(old) = ix.accept_at.get(&wtxid).copied() else {
            return;
        };
        if old == now {
            return;
        }
        ix.accept_at.insert(wtxid, now);
        ix.expiry_order.remove(&(old, wtxid));
        ix.expiry_order.insert((now, wtxid), *txid);
        if old == self.min_live_accept_at.load(Ordering::Relaxed) {
            self.min_live_accept_at.store(
                ix.expiry_order
                    .first_key_value()
                    .map_or(u64::MAX, |(&(at, _), _)| at),
                Ordering::Relaxed,
            );
        }
    }

    /// The turn the isolated loop took for `txid`, while it is that of the live
    /// tx. A later admit of the txid starts over ([`Self::note_committed`]).
    #[doc(hidden)]
    pub fn isolated_turn(&self, txid: &Txid) -> Option<u64> {
        match self.local_origin.lock().unwrap().txs.get(txid) {
            Some(IsolatedTurn::Taken { turn, .. }) => Some(*turn),
            _ => None,
        }
    }

    pub fn is_local_origin(&self, txid: &Txid) -> bool {
        self.local_origin.lock().unwrap().txs.contains_key(txid)
    }

    #[cfg(feature = "testutil")]
    #[doc(hidden)]
    pub fn with_local_origin_locked(&self, f: impl FnOnce()) {
        let _g = self.local_origin.lock().unwrap();
        f();
    }

    /// Turning it on also queues every held local tx: the ones reloaded at
    /// open have not finished their private broadcast.
    pub fn set_isolated_broadcast(&self, on: bool) {
        self.isolated_broadcast.store(on, Ordering::Relaxed);
        if !on {
            return;
        }
        let mut origin = self.local_origin.lock().unwrap();
        let held: Vec<Txid> = origin.txs.keys().copied().collect();
        for txid in &held {
            origin.queue(txid);
        }
        drop(origin);
        self.isolated_wake.notify_one();
    }

    /// One finished isolated-broadcast lap. The counter is the wait.
    #[doc(hidden)]
    pub fn note_isolated_lap(&self, kind: IsolatedLap) {
        #[cfg(debug_assertions)]
        {
            let slot = match kind {
                IsolatedLap::SkippedUnknown => &self.isolated_skipped_unknown,
                IsolatedLap::Lagged => &self.isolated_lagged,
                IsolatedLap::NoTargets => &self.isolated_no_targets,
            };
            slot.fetch_add(1, Ordering::Release);
        }
        #[cfg(not(debug_assertions))]
        let _ = kind;
        self.isolated_lap.notify_one();
    }

    /// How many isolated-broadcast laps of each kind have finished.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn isolated_laps(&self) -> IsolatedLapCounts {
        IsolatedLapCounts {
            skipped_unknown: self.isolated_skipped_unknown.load(Ordering::Acquire),
            lagged: self.isolated_lagged.load(Ordering::Acquire),
            no_targets: self.isolated_no_targets.load(Ordering::Acquire),
        }
    }

    /// Wakes after [`Self::note_isolated_lap`]. A permit sticks if the waiter
    /// has not armed yet.
    #[doc(hidden)]
    pub fn isolated_lap_notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.isolated_lap.notified()
    }

    pub fn isolated_broadcast(&self) -> bool {
        self.isolated_broadcast.load(Ordering::Relaxed)
    }

    pub fn skip_standing_inv(&self, txid: &Txid) -> bool {
        self.isolated_broadcast() && self.is_local_origin(txid)
    }

    /// Re-INV still-unbroadcast local txs (15m due-now).
    pub fn rebroadcast_unbroadcast(&self) {
        let ids: Vec<Txid> = self
            .unbroadcast
            .lock()
            .unwrap()
            .live
            .iter()
            .copied()
            .collect();
        for txid in ids {
            if !self.requeue_inv(&txid) {
                continue;
            }
            let _ = self.announce.send(MempoolAnnounce {
                txid,
                replaced: Vec::new(),
                removed_scripthashes: Vec::new(),
                scripthashes: Vec::new(),
                outpoints: Arc::default(),
            });
            self.meter_announce.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Core `ReattemptInitialBroadcast`: 10 to 15 minutes after the last
    /// pass, queue every still-unbroadcast tx again so a peer that connected
    /// after its accept hears it. The first call only schedules the first
    /// pass.
    pub fn reattempt_unbroadcast_due(&self) {
        const BASE_SECS: u64 = 600;
        const JITTER_SECS: u64 = 300;
        let now = self.relay_now_secs();
        let due = self.unbroadcast_reattempt_at.load(Ordering::Relaxed);
        if due != 0 && now < due {
            return;
        }
        let jitter = crate::peer::rand_nonce() % JITTER_SECS;
        self.unbroadcast_reattempt_at
            .store(now.saturating_add(BASE_SECS + jitter), Ordering::Relaxed);
        if due != 0 {
            self.rebroadcast_unbroadcast();
        }
    }

    /// How many locally submitted txs have not been requested by a peer.
    pub fn unbroadcast_count(&self) -> u64 {
        self.unbroadcast.lock().unwrap().live.len() as u64
    }

    /// Whether this live tx was submitted locally and is still unbroadcast.
    pub fn is_unbroadcast(&self, txid: &Txid) -> bool {
        self.unbroadcast.lock().unwrap().live.contains(txid)
    }

    /// The output `op` of a live tx, spent or not. For the prevouts of a tx
    /// already found: a miss does not say the output is gone. That answer is
    /// [`crate::JoinedRead`]'s.
    pub fn pooled_output(&self, op: &OutPoint) -> Option<TxOut> {
        let g = self.lock_read();
        g.get_tx(&op.txid)?.output.get(op.vout as usize).cloned()
    }

    /// Mempool spentness and unspent output for each outpoint under one read lock.
    pub(crate) fn outpoint_overlays(&self, ops: &[OutPoint]) -> Vec<MempoolOutpoint> {
        let g = self.lock_read();
        ops.iter()
            .map(|op| {
                if g.graph.conflict_txid(op).is_some() {
                    return MempoolOutpoint::Spent;
                }
                let out = g
                    .get_tx(&op.txid)
                    .and_then(|tx| tx.output.get(op.vout as usize))
                    // Core never adds these to the coins a pool tx makes.
                    .filter(|o| {
                        !rbitcoin_consensus::policy::is_unspendable(o.script_pubkey.as_bytes())
                    })
                    .cloned();
                MempoolOutpoint::Unspent(out)
            })
            .collect()
    }

    /// Outpoints spent by any live mempool transaction (confirmed or mempool parents).
    ///
    /// Uses the RBF conflict map — no live-body walk.
    pub fn spent_outpoints(&self) -> std::collections::HashSet<OutPoint> {
        let g = self.lock_read();
        g.graph.conflict_outpoints().collect()
    }

    /// Electrum `blockchain.scripthash.get_mempool` rows for `scripthash`, in
    /// the protocol's `(-height, tx_hash)` order with the txid as displayed.
    pub(crate) fn scripthash_mempool(&self, scripthash: &[u8; 32]) -> Vec<ElectrumMempoolItem> {
        let want: Vec<Txid> = self.sh_index.lock().unwrap().txs_for(scripthash).collect();
        if want.is_empty() {
            return Vec::new();
        }
        let g = self.lock_read();
        let mut out = Vec::new();
        for txid in want {
            let Some(e) = g.graph.get(&txid) else {
                continue;
            };
            let Some(tx) = g.get_tx(&txid) else { continue };
            out.push(ElectrumMempoolItem {
                txid: txid.to_byte_array(),
                height: electrum_pool_height(&g, tx),
                fee: e.fee_sat as i64,
            });
        }
        out.sort_by(|a, b| {
            let displayed = |i: &ElectrumMempoolItem| i.txid.into_iter().rev();
            b.height
                .cmp(&a.height)
                .then_with(|| displayed(a).cmp(displayed(b)))
        });
        out
    }

    /// `true` when `txid` is in the live scripthash index for `scripthash`.
    /// The index only: no graph walk and no tx body.
    pub(crate) fn scripthash_indexes_tx(&self, scripthash: &[u8; 32], txid: &Txid) -> bool {
        self.sh_index
            .lock()
            .unwrap()
            .by_sh
            .get(scripthash)
            .is_some_and(|set| set.contains(txid))
    }

    /// Live `(txid, fee_sat)` for `scripthash`, same membership as
    /// [`Self::scripthash_mempool`], sorted by internal txid bytes. A graph
    /// entry with no body is skipped.
    /// Bodies are not cloned.
    pub(crate) fn scripthash_mempool_fees(&self, scripthash: &[u8; 32]) -> Vec<([u8; 32], i64)> {
        let want: Vec<Txid> = self.sh_index.lock().unwrap().txs_for(scripthash).collect();
        if want.is_empty() {
            return Vec::new();
        }
        let g = self.lock_read();
        let mut out = Vec::new();
        for txid in want {
            let Some(e) = g.graph.get(&txid) else {
                continue;
            };
            if g.get_tx(&txid).is_none() {
                continue;
            }
            out.push((txid.to_byte_array(), e.fee_sat as i64));
        }
        out.sort_by_key(|row| row.0);
        out
    }

    /// Unconfirmed delta for Electrum balance (sats): +mempool outputs − spent confirmed.
    ///
    /// Hides a live entry only when it is confirmed-strong on the tip at a
    /// height [`Query::sh_visible_through_height`](rbitcoin_query::Query::sh_visible_through_height)
    /// already covers. A leftover after IBD or `-blocksonly` (`remove_for_block`
    /// is a no-op while relay is off) then cannot double-count once confirmed
    /// history includes that block. A tx the chain already has, but that view
    /// does not, stays here. Its inputs are already spent in the chain UTXO
    /// set, so those values come from the parent output instead. A parent
    /// that is still in the pool is the same case once the view covers the
    /// parent and not this spend.
    ///
    /// Uses [`MempoolShIndex`] (same as `scripthash_mempool`). A full-graph walk
    /// plus chain `get_txout` per input is ~1.5 s per empty Cake key on a live
    /// mainnet mempool.
    pub(crate) fn scripthash_unconfirmed_delta(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<i64, rbitcoin_query::QueryError> {
        use rbitcoin_store::script_hash;
        let want: Vec<Txid> = self.sh_index.lock().unwrap().txs_for(scripthash).collect();
        if want.is_empty() {
            return Ok(0);
        }
        let visible = self.query.sh_visible_through_height();
        let mut kept = Vec::with_capacity(want.len());
        for txid in want {
            let view = self
                .query
                .sh_visible_confirm(&txid.to_byte_array(), visible)?;
            if view == rbitcoin_query::ShVisibleConfirm::Covered {
                continue;
            }
            kept.push((txid, view == rbitcoin_query::ShVisibleConfirm::Awaiting));
        }
        if kept.is_empty() {
            return Ok(0);
        }
        /// A pool tx as this delta needs it.
        struct Row {
            awaiting: bool,
            unspent_here: i64,
            /// Each spent output, and whether its creator is in the pool.
            spends: Vec<(OutPoint, bool)>,
        }
        // Taken from the pool first. The chain reads below run without its lock.
        let rows: Vec<Row> = {
            let g = self.lock_read();
            let unspent_here = |tx: &Transaction, txid: Txid| -> i64 {
                (0u32..)
                    .zip(&tx.output)
                    .filter(|(vout, o)| {
                        script_hash(o.script_pubkey.as_bytes()) == *scripthash
                            && g.graph.mempool_utxo(&OutPoint { txid, vout: *vout })
                            && !rbitcoin_consensus::policy::is_unspendable(
                                o.script_pubkey.as_bytes(),
                            )
                    })
                    .fold(0, |sum, (_, o)| sum.saturating_add(o.value.to_sat() as i64))
            };
            kept.into_iter()
                .filter_map(|(txid, awaiting)| {
                    let tx = g.get_tx(&txid)?;
                    let spends = tx.input.iter().map(|inp| {
                        let op = inp.previous_output;
                        (op, g.graph.creator(&op).is_some())
                    });
                    Some(Row {
                        awaiting,
                        unspent_here: unspent_here(tx, txid),
                        spends: spends.collect(),
                    })
                })
                .collect()
        };
        let mut delta = 0i64;
        let provider = self.utxo_provider();
        for row in rows {
            delta = delta.saturating_add(row.unspent_here);
            for (op, parent_in_pool) in row.spends {
                // A parent still in the graph is this delta's own mempool
                // entry, so its output is not confirmed value. The exception
                // is a parent the view already covers: confirmed balance has
                // that output, so its spend must subtract it. A same-block
                // package is awaiting together and stays skipped.
                if parent_in_pool
                    && self
                        .query
                        .sh_visible_confirm(&op.txid.to_byte_array(), visible)?
                        != rbitcoin_query::ShVisibleConfirm::Covered
                {
                    continue;
                }
                self.meter_delta_prevouts.fetch_add(1, Ordering::Relaxed);
                if let Some(txout) = provider.get_txout(&op) {
                    if script_hash(txout.script_pubkey.as_bytes()) == *scripthash {
                        delta = delta.saturating_sub(txout.value.to_sat() as i64);
                    }
                    continue;
                }
                if !row.awaiting {
                    continue;
                }
                let parent = op.txid.to_byte_array();
                let Some(fk) = self.query.tx_fk_by_txid_tip(&parent)? else {
                    continue;
                };
                let out = match self.query.tx_output_at_fk(fk, op.vout) {
                    Ok(out) => out,
                    Err(rbitcoin_store::StoreError::NotFound) => continue,
                    Err(e) => return Err(e),
                };
                if script_hash(&out.script) == *scripthash {
                    delta = delta.saturating_sub(out.value as i64);
                }
            }
        }
        Ok(delta)
    }

    /// Block weight (WU) used for inclusion-frontier depth.
    pub const BLOCK_WEIGHT_WU: u64 = 4_000_000;

    /// Product default: **10-minute inclusion** ≈ next 1 block of weight
    /// (see `docs/mempool-fee-estimation.md`).
    pub const DEFAULT_HORIZON_BLOCKS: u32 = 1;

    /// Fee histogram buckets for Electrum: `[[feerate_sat_per_kvb, vsize], ...]`
    /// descending rate, using **published** mining-chunk rates (same refresh as fees).
    pub fn fee_histogram(&self) -> Vec<(u64, u64)> {
        self.maybe_refresh_fee_snapshot();
        self.fee_snapshot.load().histogram()
    }

    /// Standard / target-depth fee in BTC/kB (Engine v2 when flow meter warm).
    ///
    /// **Default product answer is 10-minute inclusion** (`target_blocks` 0 →
    /// depth of [`Self::DEFAULT_HORIZON_BLOCKS`] blocks).
    ///
    /// **Non-blocking vs accept:** returns from a **published snapshot** (Arc).
    /// Graph linearize runs only on dirty/stale singleflight **refresh** (≤~1 s
    /// stale; one `mining_chunks` per refresh for all depths). Request path does
    /// not hold the hub lock across multi-pass walks. The answer is at least
    /// the live `mempoolminfee`, read under a short read lock.
    pub fn estimate_fee_btc_per_kb(&self, target_blocks: u32) -> f64 {
        self.estimate_fee_sat_kvb(target_blocks)
            .map_or(-1.0, |sat| sat as f64 / 100_000_000.0)
    }

    /// [`Self::estimate_fee_btc_per_kb`] in exact sat/kvB; `None` without an estimate.
    pub fn estimate_fee_sat_kvb(&self, target_blocks: u32) -> Option<u64> {
        self.maybe_refresh_fee_snapshot();
        let depth = Self::fee_depth(target_blocks);
        self.fee_snapshot
            .load()
            .rate_sat_kvb(depth, self.mempool_min_fee_sat_kvb())
    }

    /// `estimatesmartfee` / Electrum `blockchain.estimatefee`: the target
    /// answered ([`smart_fee_target`]) and its rate, from one snapshot.
    pub fn estimate_smart_fee_sat_kvb(&self, conf_target: u32) -> (u32, Option<u64>) {
        self.maybe_refresh_fee_snapshot();
        let snap = self.fee_snapshot.load();
        let blocks = smart_fee_target(conf_target, snap.flow_fullness);
        let rate = snap.rate_sat_kvb(Self::fee_depth(blocks), self.mempool_min_fee_sat_kvb());
        (blocks, rate)
    }

    /// Esplora `/fee-estimates` targets in one Arc load (+ optional refresh):
    /// blocks 1 through 25, then 144, 504, and 1008. Targets with no rate are
    /// left out.
    pub fn fee_estimates_btc_per_kb(&self) -> Vec<(u32, f64)> {
        self.maybe_refresh_fee_snapshot();
        let snap = self.fee_snapshot.load_full();
        let floor = self.mempool_min_fee_sat_kvb();
        (1..=25)
            .chain([144, 504, 1008])
            .filter_map(|d| {
                let sat = snap.rate_sat_kvb(d, floor)?;
                Some((d, sat as f64 / 100_000_000.0))
            })
            .collect()
    }

    /// Weight (WU) ranking strictly above `rate_sat_per_kvb` (published chunks).
    pub fn weight_above_feerate(&self, rate_sat_per_kvb: u64) -> u64 {
        self.maybe_refresh_fee_snapshot();
        weight_above_from_chunks(&self.fee_snapshot.load().chunks, rate_sat_per_kvb)
    }

    /// Relay fee in BTC/kB (Libre 0.1 sat/vB = 100 sat/kvB).
    pub fn relay_fee_btc_per_kb() -> f64 {
        rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB as f64 / 100_000_000.0
    }

    /// p90 of the 64 newest confirmed entries' own feerates (sat/kvB), at
    /// least min relay. Filled in block order from `remove_for_block` when
    /// live entries leave the pool.
    #[doc(hidden)]
    pub fn confirm_memory_floor_sat_per_kvb(&self) -> Option<u64> {
        let mem = self.confirm_feerate_memory.lock().unwrap();
        if mem.is_empty() {
            return None;
        }
        let v: Vec<u64> = mem.iter().copied().collect();
        percentile_sat(v, 90)
            .map(|r| r.max(rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB))
    }

    #[doc(hidden)]
    pub fn push_confirm_memory(&self, rate_sat_per_kvb: u64) {
        const CAP: usize = 64;
        let mut mem = self.confirm_feerate_memory.lock().unwrap();
        mem.push_back(rate_sat_per_kvb.max(1));
        while mem.len() > CAP {
            mem.pop_front();
        }
    }

    /// A height's hurdle and block hash, from `txstat` alone.
    #[doc(hidden)]
    pub fn txstat_fee_block_from_chain(
        &self,
        height: Height,
    ) -> Result<Option<(HistoricalFeeBlock, [u8; 32])>, String> {
        let block = self
            .query
            .block_txstat_rows(height)
            .map_err(|e| e.to_string())?;
        Ok(block.map(|block| {
            let p10_sat_kvb = block.rows.as_deref().and_then(|rows| {
                rbitcoin_mempool::block_individual_p10_sat_kvb(
                    rows,
                    rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB,
                )
            });
            let fee_block = HistoricalFeeBlock {
                p10_sat_kvb,
                txstat_bytes: block.txstat_bytes,
            };
            (fee_block, block.hash)
        }))
    }

    /// Record a newly connected block in fee history, read from the chain so it
    /// counts even when this pool never saw its txs, and journal it.
    pub fn note_block_fee_history(&self, height: Height) {
        let (block, hash) = match self.txstat_fee_block_from_chain(height) {
            Ok(Some((block, hash))) => (block, Some(hash)),
            Ok(None) => (HistoricalFeeBlock::default(), None),
            Err(e) => {
                rbitcoin_log::warn!("mempool: fee history @ {}: {e}", height.0);
                (HistoricalFeeBlock::default(), None)
            }
        };
        let mut journal = self.fee_journal.lock().unwrap();
        self.block_p10_history
            .lock()
            .unwrap()
            .insert(height.0, block, hash);
        if let (Some(j), Some(hash)) = (journal.as_mut(), hash) {
            match fee_history_file::append(&mut j.file, height.0, &block, &hash) {
                Ok(()) => j.since_snapshot += 1,
                Err(e) => {
                    rbitcoin_log::warn!("mempool: fee history journal: {e}");
                    *journal = None;
                }
            }
        }
        if journal
            .as_ref()
            .is_some_and(|j| j.since_snapshot >= fee_history_file::COMPACT_EVERY)
        {
            self.write_fee_history_snapshot(&mut journal);
        }
        drop(journal);
        self.mark_fee_dirty();
    }

    /// Rewrite the snapshot from the held history and start an empty journal.
    #[doc(hidden)]
    pub fn write_fee_history_snapshot(&self, journal: &mut Option<FeeJournal>) {
        let (rows, hashes) = {
            let history = self.block_p10_history.lock().unwrap();
            (history.entries(), history.recent_hashes())
        };
        *journal = match fee_history_file::write_snapshot(&self.dir, &rows, &hashes)
            .and_then(|generation| fee_history_file::start_journal(&self.dir, generation))
        {
            Ok(file) => Some(FeeJournal {
                file,
                since_snapshot: 0,
            }),
            Err(e) => {
                rbitcoin_log::warn!("mempool: fee history snapshot: {e}");
                None
            }
        };
    }

    /// Restore heights from the fee history file up to the newest stored
    /// block hash still on the best chain. Heights a connect already recorded
    /// are kept. Returns how many heights the file supplied.
    #[doc(hidden)]
    pub fn load_fee_history_file(&self) -> u64 {
        let loaded = match fee_history_file::load(&self.dir) {
            Ok(Some(loaded)) => loaded,
            Ok(None) => return 0,
            Err(e) => {
                rbitcoin_log::info!("mempool: fee history file dropped: {e}");
                return 0;
            }
        };
        if let Some(note) = &loaded.journal_note {
            rbitcoin_log::info!("mempool: fee history journal: {note}");
        }
        let mut restored = FeeHistory::new(FEE_HISTORY_TXSTAT_BYTE_BUDGET, FEE_SNAPSHOT_DEPTHS);
        let hashes: HashMap<u32, [u8; 32]> = loaded.hashes.iter().copied().collect();
        for (height, block) in loaded.rows {
            restored.insert(height, block, hashes.get(&height).copied());
        }
        for (height, block, hash) in loaded.journal {
            restored.insert(height, block, Some(hash));
        }
        let on_chain = restored
            .recent_hashes()
            .into_iter()
            .rev()
            .find(|(height, hash)| {
                matches!(
                    self.query.header_at_height(Height(*height)),
                    Ok(Some((_, rec))) if &rec.hash == hash
                )
            });
        let Some((fork, _)) = on_chain else {
            rbitcoin_log::info!(
                "mempool: fee history file dropped: no stored block hash is on the best chain"
            );
            return 0;
        };
        restored.truncate_above(fork);
        let rows = restored.entries();
        let hashes: HashMap<u32, [u8; 32]> = restored.recent_hashes().into_iter().collect();
        self.insert_preloaded_fee_blocks(
            rows.iter()
                .rev()
                .map(|&(height, block)| (height, block, hashes.get(&height).copied())),
        );
        rows.len() as u64
    }

    #[doc(hidden)]
    pub fn backfill_fee_history_height(&self, height: u32, stats: &mut FeeHistoryBackfillStats) {
        let held = self.block_p10_history.lock().unwrap().get(height);
        if let Some(block) = held {
            stats.retained_heights = stats.retained_heights.saturating_add(1);
            Self::count_backfill_fee_block(&block, stats);
            return;
        }
        match self.txstat_fee_block_from_chain(Height(height)) {
            Ok(Some((block, hash))) => {
                Self::count_backfill_fee_block(&block, stats);
                self.insert_preloaded_fee_blocks([(height, block, Some(hash))]);
            }
            Ok(None) => {
                stats.skipped_heights = stats.skipped_heights.saturating_add(1);
                self.insert_preloaded_fee_blocks([(height, HistoricalFeeBlock::default(), None)]);
            }
            Err(error) => {
                stats.failed_heights = stats.failed_heights.saturating_add(1);
                stats.first_error.get_or_insert(error);
                self.insert_preloaded_fee_blocks([(height, HistoricalFeeBlock::default(), None)]);
            }
        }
    }

    #[doc(hidden)]
    pub fn count_backfill_fee_block(
        block: &HistoricalFeeBlock,
        stats: &mut FeeHistoryBackfillStats,
    ) {
        stats.txstat_bytes = stats.txstat_bytes.saturating_add(block.txstat_bytes);
        if block.p10_sat_kvb.is_some() {
            stats.valid_samples = stats.valid_samples.saturating_add(1);
        } else {
            stats.skipped_heights = stats.skipped_heights.saturating_add(1);
        }
    }

    /// Store blocks the preload read from the file or the chain.
    #[doc(hidden)]
    pub fn insert_preloaded_fee_blocks(
        &self,
        blocks: impl IntoIterator<Item = (u32, HistoricalFeeBlock, Option<[u8; 32]>)>,
    ) {
        let mut history = self.block_p10_history.lock().unwrap();
        // The preload reads a block before it takes this lock. A disconnect
        // lowers the tip before it truncates, so a height that went away
        // meanwhile is refused here or dropped there.
        let Some(tip) = self.query.tip_height() else {
            return;
        };
        for (height, block, hash) in blocks {
            if height <= tip.0 {
                history.insert_if_absent(height, block, hash);
            }
        }
    }

    /// Forget the fee history above `tip`, the height a disconnect left.
    pub(crate) fn truncate_fee_history(&self, tip: u32) {
        self.block_p10_history.lock().unwrap().truncate_above(tip);
        self.mark_fee_dirty();
    }

    /// Log when the flow-fullness decile changes or a target's history becomes ready.
    #[doc(hidden)]
    pub fn log_fee_readiness(&self, fullness_decile: u32, history: &HashMap<u32, Option<u64>>) {
        let ready = history.values().filter(|r| r.is_some()).count() as u32;
        // High and low halves never overlap, so `|` and `^` store the same code.
        let code = fullness_decile.wrapping_mul(1u32 << 16).wrapping_add(ready);
        if self.fee_readiness.swap(code, Ordering::Relaxed) != code {
            rbitcoin_log::info!(
                "mempool: fee estimates: flow fullness {fullness_decile}/10, history ready for {ready}/{} targets",
                history.len()
            );
        }
    }

    #[doc(hidden)]
    pub fn log_fee_history_progress(stats: &FeeHistoryBackfillStats, last_progress: &mut Instant) {
        let now = Instant::now();
        if !fee_progress_due(now.duration_since(*last_progress)) {
            return;
        }
        rbitcoin_log::info!(
            "mempool: fee history preload progress: {:.1} MiB / 1024 MiB, {} heights, {} valid samples",
            stats.txstat_bytes as f64 / (1024.0 * 1024.0),
            stats.heights_scanned,
            stats.valid_samples
        );
        *last_progress = now;
    }

    /// Fill historical fee hurdles from the fee history file, then from up to
    /// 1 GiB of recent `txstat.body` rows, and write a fresh snapshot. Reads
    /// no spent data or transaction bodies, and no height already held.
    pub fn backfill_block_fee_history(&self) -> FeeHistoryBackfillStats {
        let Some(tip) = self.query.tip_height() else {
            return FeeHistoryBackfillStats {
                history_exhausted: true,
                ..FeeHistoryBackfillStats::default()
            };
        };
        let mut stats = FeeHistoryBackfillStats {
            tip_height: Some(tip.0),
            ..FeeHistoryBackfillStats::default()
        };
        if self.fee_journal.lock().unwrap().is_none() {
            stats.file_heights = self.load_fee_history_file();
        }
        let mut last_progress = Instant::now();
        for height in (0..=tip.0).rev() {
            if stats.txstat_bytes >= FEE_HISTORY_TXSTAT_BYTE_BUDGET {
                break;
            }
            stats.heights_scanned = stats.heights_scanned.saturating_add(1);
            stats.oldest_height = Some(height);
            self.backfill_fee_history_height(height, &mut stats);
            Self::log_fee_history_progress(&stats, &mut last_progress);
        }
        stats.history_exhausted = fee_history_scan_exhausted(
            stats.txstat_bytes,
            FEE_HISTORY_TXSTAT_BYTE_BUDGET,
            stats.oldest_height,
        );
        let mut journal = self.fee_journal.lock().unwrap();
        self.write_fee_history_snapshot(&mut journal);
        drop(journal);
        let rates = self.block_p10_history.lock().unwrap().rates();
        stats.total_targets = rates.len() as u64;
        stats.ready_targets = rates.values().filter(|r| r.is_some()).count() as u64;
        self.mark_fee_dirty();
        stats
    }
}

/// Electrum height of a live tx: -1 when it spends another live tx, else 0.
fn electrum_pool_height(g: &ActiveMempool, tx: &Transaction) -> i64 {
    if tx
        .input
        .iter()
        .any(|i| g.graph.contains(&i.previous_output.txid))
    {
        return -1;
    }
    0
}

/// The pool side of an Electrum 1.7 outpoint status. A height is 0, or -1
/// when the tx spends another live tx.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolOutpoint {
    /// Height of the live tx that creates the outpoint.
    pub funder_height: Option<i64>,
    /// The live tx that spends the outpoint, and its height.
    pub spender: Option<(Txid, i64)>,
}

/// One Electrum mempool history row.
#[derive(Debug, Clone)]
pub struct ElectrumMempoolItem {
    pub txid: [u8; 32],
    pub height: i64,
    pub fee: i64,
}
