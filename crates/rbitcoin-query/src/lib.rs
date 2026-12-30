//! Domain query layer over [`rbitcoin_store::Store`].

pub mod api_read_budget;
#[doc(hidden)]
pub mod archive;
#[doc(hidden)]
pub mod batch_parents;
#[doc(hidden)]
pub mod block_filter;

#[doc(hidden)]
pub mod catchup;
#[doc(hidden)]
pub mod chain_view;
#[doc(hidden)]
pub mod combined_stage;
#[doc(hidden)]
pub mod confirm_load;
#[doc(hidden)]
pub mod confirm_parent_cache;
#[doc(hidden)]
pub mod confirm_stats;
#[doc(hidden)]
pub mod connect;
pub mod header_merkle;
#[doc(hidden)]
pub mod in_flight;
#[doc(hidden)]
pub mod reconstruct;
#[doc(hidden)]
pub mod resolved_wire;
#[doc(hidden)]
pub mod run_builder_core;
#[doc(hidden)]
pub mod scripthash;
#[doc(hidden)]
pub mod sh_builder;
#[doc(hidden)]
pub mod sh_degraded;
#[doc(hidden)]
pub mod sh_promote;
#[doc(hidden)]
pub mod soft_densify;
#[doc(hidden)]
pub mod sp_tweaks;
#[doc(hidden)]
pub mod spend_sync;
#[doc(hidden)]
pub mod stamp;
#[cfg(feature = "testutil")]
#[doc(hidden)]
pub mod testutil;
#[doc(hidden)]
pub mod utxo_ckpt;
#[doc(hidden)]
pub mod wave_prevout;
#[doc(hidden)]
pub mod write_create_loc;

#[doc(hidden)]
pub mod block_pipeline;
#[doc(hidden)]
pub mod confirm_error;
#[doc(hidden)]
pub mod confirm_run;
#[doc(hidden)]
pub mod connect_facade;
#[doc(hidden)]
pub mod convert;
mod disconnect_log;
#[doc(hidden)]
pub mod header_read;

#[doc(hidden)]
pub mod index_rows;
#[doc(hidden)]
pub mod index_writebehind;
#[doc(hidden)]
pub mod milestone_gate;

#[doc(hidden)]
pub mod regtest_pad;
mod seqsigwit_keep;
#[doc(hidden)]
pub mod sp_read;
pub mod versionbits;

pub use combined_stage::{load_creates_once, CombinedCreate};
pub use confirm_error::ConfirmError;
pub use connect_facade::*;
pub use convert::header_to_record;
pub use header_read::{
    expected_next_bits, median_time_past, median_time_past_store, next_block_mintime, period_first,
    validate_header, validate_header_hashed,
};
pub use index_writebehind::{
    build_indexes_released, index_tip_entry, prepare_live_indexes, spawn_index_writebehind,
    IndexTipEntry, INDEX_STARTUP_GAP_HEIGHTS,
};

/// Count `{height}.bin` reads on this thread. Debug tests use this to pin
/// one read per height. A release build does not record.
#[cfg(all(debug_assertions, feature = "testutil"))]
#[doc(hidden)]
pub fn arm_spill_read_trace() {
    SPILL_READ_TRACE.with(|on| on.set(true));
    SPILL_READS.with(|n| n.set(0));
}

/// Stop recording and return the file reads since `arm_spill_read_trace`.
#[cfg(all(debug_assertions, feature = "testutil"))]
#[doc(hidden)]
pub fn take_spill_reads() -> u32 {
    SPILL_READ_TRACE.with(|on| on.set(false));
    SPILL_READS.with(|n| n.replace(0))
}

#[cfg(all(debug_assertions, feature = "testutil"))]
thread_local! {
    static SPILL_READ_TRACE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SPILL_READS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

fn note_spill_file_read() {
    #[cfg(all(debug_assertions, feature = "testutil"))]
    SPILL_READ_TRACE.with(|on| {
        if on.get() {
            SPILL_READS.with(|n| n.set(n.get().saturating_add(1)));
        }
    });
}

/// One-shot hook after a spill read has decided the height is retained and
/// before it opens the keep file, on this thread. Tests unpin in that window.
#[cfg(all(debug_assertions, feature = "testutil"))]
#[doc(hidden)]
pub fn set_seqsigwit_spill_read_hook_for_test(hook: Option<fn(&Query)>) {
    SEQSIGWIT_SPILL_READ_HOOK.with(|slot| slot.set(hook));
}

#[cfg(all(debug_assertions, feature = "testutil"))]
thread_local! {
    static SEQSIGWIT_SPILL_READ_HOOK: std::cell::Cell<Option<fn(&Query)>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(all(debug_assertions, feature = "testutil"))]
fn note_seqsigwit_spill_read_hook(q: &Query) {
    if let Some(hook) = SEQSIGWIT_SPILL_READ_HOOK.with(std::cell::Cell::take) {
        hook(q);
    }
}

#[cfg(not(all(debug_assertions, feature = "testutil")))]
fn note_seqsigwit_spill_read_hook(_q: &Query) {}

pub use rbitcoin_consensus::{
    block_wire_len_from_pres, decode_block_precomputes, pres_for_tip, IdMap, OutPointHasher,
    OutPointSet, TxConnectPrecompute, TxPrecompute, TxScriptPrecompute, TxidHasher, TxidMap,
    TxidSet,
};
pub use reconstruct::{BlockTxStatRows, StampedTxstatBlock};
pub use regtest_pad::pad_empty_from;
pub use resolved_wire::{BlockQueueWaveIntake, ResolvedWire};
pub use soft_densify::{
    soft_ahead_quarter_full, soft_assign_restricted, soft_confirm_window_covered,
    soft_confirm_window_n, soft_densify_band_hi, BQ_ASSIGN_STOP_BYTES, BQ_SOFT_FREE_BYTES,
    TIP_HOLE_MIN_AHEAD_BLOCKS,
};
pub use sp_read::{
    tweaks_at_height, tweaks_for_height, tweaks_from_pruned_keep, tweaks_from_thin_and_body,
};
pub use sp_tweaks::{BlockSpOutpoints, ThinTweakRangeLimits, ThinTweakRow};
pub use versionbits::{
    compute_block_version, ChainHeader, DeploymentInfo, DeploymentState, SignalStats,
};

use bitcoin::absolute::LockTime;
use bitcoin::block::{Header as BlockHeader, Version as BlockVersion};
use bitcoin::hashes::Hash;
use bitcoin::transaction::Version as TxVersion;
use bitcoin::{
    Amount, Block, BlockHash, CompactTarget, OutPoint, ScriptBuf, Sequence, Transaction, TxIn,
    TxMerkleNode, TxOut, Witness,
};
use rbitcoin_primitives::{DisjointBits, Fk, Height};

use rbitcoin_store::durability::Durable as _;
#[cfg(all(debug_assertions, feature = "testutil"))]
#[doc(hidden)]
pub use seqsigwit_keep::{
    arm_retained_read_trace, take_retained_body_preads, take_retained_loc_alloc_bytes,
};
#[doc(hidden)]
pub use seqsigwit_keep::{build_image, read_slots};

use rbitcoin_store::{
    script_hash, HeaderRecord, InputRecord, OutputRecord, PointRecord, ScriptHashRecord,
    SpTweaksTable, Store, StoreError, StoreLayout, TxRecord,
};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{
    AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering as AtomicOrdering,
};

use std::sync::{Arc, Condvar, Mutex};

pub use confirm_stats::{
    add as note_confirm, add_dur as note_confirm_dur, ConfirmStats, ConfirmWindow, LastPlanBatch,
    LastUnionMiss, TipShSnap,
};

pub type QueryError = StoreError;

/// A parent on the connected chain for a prevout reader: its create fk,
/// its create height, and the requested outputs in ascending vout order.
pub type ConnectedOutputs = (Fk, u32, Vec<(u32, OutputRecord)>);

/// A mempool tx against the visible scripthash height.
///
/// Wallet unconfirmed reads hide [`Covered`](Self::Covered) and keep the
/// other two. [`Awaiting`](Self::Awaiting) is on the tip, but confirmed
/// history does not include that height yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShVisibleConfirm {
    /// Not confirmed-strong on the tip, or there is no address view.
    NotCovered,
    /// Confirmed-strong at a height the visible view already includes.
    Covered,
    /// Confirmed-strong above the visible view.
    Awaiting,
}

/// Best-chain tip published with the `confirmed[]` update that made it the tip.
///
/// One `Arc` swap, so a reader sees a height and hash from the same commit.
#[derive(Clone, Copy, Debug)]
pub struct PublishedTip {
    pub height: u32,
    pub hash: [u8; 32],
}

/// Electrum JSON-RPC error / Esplora 503 body when `--sh-index` is off.
pub const SCRIPTHASH_INDEX_DISABLED: &str = "scripthash index disabled";
pub use sh_degraded::{
    spawn_sh_rebuild_supervisor, ShBuildGuard, ShReadGuard, ShRebuild, SCRIPTHASH_INDEX_REBUILDING,
    SCRIPTHASH_INDEX_UPDATING,
};

/// Default unpaged scripthash join cap. `0` stays unlimited.
pub const DEFAULT_MAX_SH_CREATES: u32 = 10_000;

/// Default unpaged Esplora `/utxo` limit. `0` returns the whole set.
pub const DEFAULT_UTXOS_LIMIT: u32 = 500;

/// Esplora HTTP 400 body when an unpaged `/utxo` reply exceeds `--utxos-limit`.
pub fn utxos_limit_message(limit: u32) -> String {
    format!("Too many unspent transaction outputs (>{limit}). Contact support to raise limits.")
}

/// Returns [`utxos_limit_message`] when `limit > 0 && count > limit`.
pub fn utxos_over_limit_message(limit: u32, count: usize) -> Option<String> {
    (limit > 0 && count > limit as usize).then(|| utxos_limit_message(limit))
}

/// Default create count above which an unpaged scripthash join waits for
/// every other such join. It matters once `--max-sh-creates` is raised past
/// it. `0` turns the wait off.
pub const DEFAULT_HEAVY_SH_CREATES: u32 = 10_000;

/// Result of [`Query::uring_recover`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UringRecover {
    Recovered,
    Exhausted,
}

pub fn uring_recover_credit(last_tip: Option<u32>, tip: u32) -> bool {
    match last_tip {
        None => true,
        Some(last) => tip.saturating_sub(last) >= Query::URING_RECOVER_MIN_TIP_GAP,
    }
}

/// Cheap process-owned cache occupancy for IBD `ibd: sizes` (O(1) lens + brief locks).
///
/// `conf_plans` is header plan occupancy in ConfirmParentCache. Prep-ahead
/// CreatePins stay on the load thread's live snapshot. Write-loc packs are
/// metered via [`process_mem_stats`].
#[derive(Clone, Copy, Debug, Default)]
pub struct ProcessOwnedSizes {
    pub conf_plans: usize,
    pub sh_runs: usize,
    /// Segmented `tx.head.*` occupancy (logical sizes; no shadow resize).
    pub head: rbitcoin_store::HeadResizeSizeSnapshot,
    /// Confirmed hash→height map entries.
    pub h2h_keys: usize,
    /// Height-fence run count (no Vec clone).
    pub fence_runs: usize,
    /// Body-queue heights whose raw payload was dropped after lookup decode.
    pub bq_promoted: usize,
    /// Write-thread just-written `create.loc` packs (`wloc=`).
    pub wloc_packs: usize,
    pub wloc_pairs: usize,
    pub wloc_bytes: u64,
    pub heap: HeapMeters,
}

/// Heap of IBD structures outside `accounted`, or charged there at less
/// than they hold. Bytes, from capacity where a structure keeps it.
#[derive(Clone, Copy, Debug, Default)]
pub struct HeapMeters {
    /// The in-flight pin estimate the retain governor charges.
    pub pin_est: u64,
    /// The in-flight maps at capacity (txid map, out window, pack keys),
    /// less the 40 B per txid entry and per pin `pin_est` already charges.
    pub pin_maps: u64,
    /// Decoded bodies alive in the confirm pipeline, and their heap.
    pub decoded_blocks: u64,
    pub decoded: u64,
    /// Spend-delta open, frozen and sealed notes.
    pub spend_notes: u64,
    /// Spend-delta page directory.
    pub spend_dir: u64,
    /// Confirm header plans and their maps.
    pub conf_plans: u64,
}

/// Plan-thread published heap meters for structures not owned by [`Query`].
///
/// Write publishes loc packs from TLS after note/prune; load publishes the
/// in-flight pins after each prune, disconnect drop and clear. Decoded
/// bodies charge [`process_mem_stats::DECODED`] while they live. Sampled by the ~5s IBD perf
/// line.
pub mod process_mem_stats {
    use std::sync::atomic::{AtomicU64, Ordering};

    static WLOC_PACKS: AtomicU64 = AtomicU64::new(0);
    static WLOC_PAIRS: AtomicU64 = AtomicU64::new(0);
    static WLOC_BYTES: AtomicU64 = AtomicU64::new(0);

    /// The in-flight pins load publishes.
    pub static PINS: PinMeter = PinMeter::new();

    /// Decoded bodies (block + precompute rows) the confirm pipeline holds.
    pub static DECODED: HeapGauge = HeapGauge::new();

    /// Write-thread loc window occupancy (TLS; no lock on Query).
    pub fn note_wloc(packs: usize, pairs: usize, bytes: u64) {
        WLOC_PACKS.store(packs as u64, Ordering::Relaxed);
        WLOC_PAIRS.store(pairs as u64, Ordering::Relaxed);
        WLOC_BYTES.store(bytes, Ordering::Relaxed);
    }

    /// Load-thread in-flight pins: the governor's estimate and the maps'
    /// heap past it.
    #[derive(Debug)]
    pub struct PinMeter {
        est: AtomicU64,
        maps: AtomicU64,
    }

    impl PinMeter {
        pub const fn new() -> Self {
            Self {
                est: AtomicU64::new(0),
                maps: AtomicU64::new(0),
            }
        }

        pub fn note(&self, est: u64, maps: u64) {
            self.est.store(est, Ordering::Relaxed);
            self.maps.store(maps, Ordering::Relaxed);
        }

        /// `(est, maps)` as last noted.
        pub fn load(&self) -> (u64, u64) {
            (
                self.est.load(Ordering::Relaxed),
                self.maps.load(Ordering::Relaxed),
            )
        }
    }

    impl Default for PinMeter {
        fn default() -> Self {
            Self::new()
        }
    }

    /// Values that charge their bytes while they live, and how many.
    #[derive(Debug)]
    pub struct HeapGauge {
        count: AtomicU64,
        bytes: AtomicU64,
    }

    impl HeapGauge {
        pub const fn new() -> Self {
            Self {
                count: AtomicU64::new(0),
                bytes: AtomicU64::new(0),
            }
        }

        /// `(count, bytes)` of the charges alive now.
        pub fn load(&self) -> (u64, u64) {
            (
                self.count.load(Ordering::Relaxed),
                self.bytes.load(Ordering::Relaxed),
            )
        }

        fn add(&self, bytes: u64) {
            self.count.fetch_add(1, Ordering::Relaxed);
            self.bytes.fetch_add(bytes, Ordering::Relaxed);
        }

        fn sub(&self, bytes: u64) {
            self.count.fetch_sub(1, Ordering::Relaxed);
            self.bytes.fetch_sub(bytes, Ordering::Relaxed);
        }
    }

    impl Default for HeapGauge {
        fn default() -> Self {
            Self::new()
        }
    }

    /// One value's charge on a [`HeapGauge`]: added on creation, given back
    /// on drop. Values that share a body share one charge through an `Arc`.
    #[derive(Debug)]
    pub struct HeapCharge {
        gauge: &'static HeapGauge,
        bytes: u64,
    }

    impl HeapCharge {
        pub fn new(gauge: &'static HeapGauge, bytes: u64) -> Self {
            gauge.add(bytes);
            Self { gauge, bytes }
        }
    }

    impl Drop for HeapCharge {
        fn drop(&mut self) {
            self.gauge.sub(self.bytes);
        }
    }

    #[derive(Clone, Copy, Debug, Default)]
    pub struct Snap {
        pub wloc_packs: usize,
        pub wloc_pairs: usize,
        pub wloc_bytes: u64,
        pub pin_est: u64,
        pub pin_maps: u64,
        pub decoded_blocks: u64,
        pub decoded: u64,
    }

    pub fn load() -> Snap {
        let (decoded_blocks, decoded) = DECODED.load();
        let (pin_est, pin_maps) = PINS.load();
        Snap {
            wloc_packs: WLOC_PACKS.load(Ordering::Relaxed) as usize,
            wloc_pairs: WLOC_PAIRS.load(Ordering::Relaxed) as usize,
            wloc_bytes: WLOC_BYTES.load(Ordering::Relaxed),
            pin_est,
            pin_maps,
            decoded_blocks,
            decoded,
        }
    }
}

pub use archive::{
    input_records_from_wire, ArchiveWritePlan, CreatePin, CreatePinArc, CreatePinInner,
    WirePlanNeed,
};
pub use batch_parents::FkSet;
pub use batch_parents::{
    layout_covers_need, sparse_spender_rels, BatchParents, FkMap, ParentPinView,
    SharedPrevoutScript, U32Map, U64Map, U64Set,
};
pub use block_filter::{basic_filter_from_scripts, basic_filter_of};
pub use catchup::IndexMode;
#[cfg(debug_assertions)]
pub use chain_view::header_lookup_count;
pub use chain_view::{ChainView, ChainViewKind, SlotsAround, UtxoViewSample};
pub use confirm_load::SpendEdges;
pub use connect::{spawn_sh_writebehind, ConfirmPrepared};
pub use in_flight::InFlight;
pub use scripthash::{
    BlockTouch, FilteredHistory, HistoryFilter, HistoryOrder, ScriptHashBalance,
    ScriptHashChainStats, ScriptHashHistoryItem, ScriptHashTxSummary, ScriptHashUtxo, ShJoinSlot,
    UtxoPageCursor, UtxoPageError,
};
pub use spend_sync::SpendSync;
pub use stamp::{
    fill_missing_parent_ranges, stamp_external_parents, BatchParentIds, ExternalParentStamp,
    ParentIdent,
};
pub use wave_prevout::SpendEdge;

pub use api_read_budget::{ApiReadBudget, ApiSurface, StorePermit, ALL_API_SURFACES};

/// One transaction to apply when connecting a block.
#[derive(Clone, Debug)]
pub struct TxApply {
    pub tx: TxRecord,
    pub inputs: Vec<InputRecord>,
    pub outputs: Vec<OutputRecord>,
}

/// One header on the best store path after the confirmed tip (IBD resume).
#[derive(Clone, Debug)]
pub struct ResumeWorkEntry {
    pub height: u32,
    pub hash: [u8; 32],
    /// Parent header hash. Genesis uses the zero hash.
    pub prev_hash: [u8; 32],
    pub header_fk: Fk,
    /// True if `header_txs` has a body for this header (Class A ready).
    pub has_body: bool,
}

#[doc(hidden)]
pub type ResumeSibPick = (Fk, [u8; 32], bool, u32, [u8; 32]);

/// One sequential pass over `header.body`: `nBits`, `prev_fk`, and hash per
/// header fk, plus each parent's children as one flat run.
///
/// Children are a counting sort over `prevs`: `child_fks[child_start[p] ..
/// child_start[p + 1]]` are the children of fk `p` (`0` = no parent), in fk
/// order. That is 52 bytes per header (~48 MiB at ~962k headers), against a
/// hash-map entry and a heap `Vec` per parent.
#[doc(hidden)]
pub struct ResumeHeaderIndex {
    pub bits: Vec<u32>,
    pub prevs: Vec<u64>,
    hashes: Vec<[u8; 32]>,
    child_start: Vec<u32>,
    child_fks: Vec<u32>,
}

impl ResumeHeaderIndex {
    /// Index fk `i + 1` from slot `i` of each vec. A header in `excluded`
    /// (fks, ascending) keeps its bits and parent but is no parent's child, and a
    /// parent past the last fk links nothing.
    pub fn new(
        bits: Vec<u32>,
        prevs: Vec<u64>,
        hashes: Vec<[u8; 32]>,
        excluded: &[u64],
    ) -> Result<Self, QueryError> {
        let n = prevs.len();
        if bits.len() != n || hashes.len() != n || u32::try_from(n).is_err() {
            return Err(StoreError::Corrupt("resume header index length"));
        }
        let parent_of = |i: usize| -> Option<usize> {
            let p = usize::try_from(prevs[i]).ok().filter(|&p| p <= n)?;
            excluded
                .binary_search(&(i as u64 + 1))
                .is_err()
                .then_some(p)
        };
        let mut child_start = vec![0u32; n + 2];
        for i in 0..n {
            if let Some(p) = parent_of(i) {
                child_start[p + 1] += 1;
            }
        }
        for p in 0..=n {
            child_start[p + 1] += child_start[p];
        }
        let mut next = child_start.clone();
        let mut child_fks = vec![0u32; child_start[n + 1] as usize];
        for i in 0..n {
            if let Some(p) = parent_of(i) {
                child_fks[next[p] as usize] = i as u32 + 1;
                next[p] += 1;
            }
        }
        Ok(Self {
            bits,
            prevs,
            hashes,
            child_start,
            child_fks,
        })
    }

    /// Children of `parent` (`0` = no parent) with their hashes, in fk order.
    pub fn children(&self, parent: u64) -> impl Iterator<Item = (Fk, [u8; 32])> + '_ {
        let run = usize::try_from(parent)
            .ok()
            .and_then(|p| Some((*self.child_start.get(p)?, *self.child_start.get(p + 1)?)))
            .map_or(0..0, |(a, b)| a as usize..b as usize);
        self.child_fks[run]
            .iter()
            .map(|&c| (Fk(u64::from(c)), self.hashes[c as usize - 1]))
    }
}

#[derive(Default)]
#[doc(hidden)]
pub struct SeqSigWitRamWindow {
    pub by_height: BTreeMap<u32, Vec<Fk>>,
    pub by_fk: U64Map<Vec<InputRecord>>,
    pub bytes: u64,
    pub evictions: u64,
}

/// SH write-behind: confirm enqueues; one Class B appender drains.
///
/// Separate mutexes on purpose: confirm enqueues on the write thread while
/// Electrum joins read `ram_head`. Do not merge pending / applying / ram_head.
#[doc(hidden)]
pub struct ShWriteBehind {
    /// Last height whose SH creates were applied after tip commit.
    /// `u64::MAX` = none.
    pub indexed_through: AtomicU64,
    pub pending: Mutex<VecDeque<Arc<connect::ShPendingJob>>>,
    pub pending_cv: Condvar,
    /// Job popped for apply but not yet watermarked. The drainer that popped
    /// it clears it by pointer: a reorg can have put another job for the same
    /// height, even the same block, in its place.
    pub applying: Mutex<Option<Arc<connect::ShPendingJob>>>,
    /// Pending + in-flight SH creates keyed by scripthash.
    pub ram_head: Mutex<HashMap<[u8; 32], Vec<Fk>>>,
    /// Serializes Class B `put_create_batch_append`: write-behind, the
    /// generate drain, and the Class A tail backfill.
    pub appender: Mutex<()>,
    /// Even while no apply is moving creates from `ram_head` into the
    /// durable list. Odd from that append through the RAM drop in
    /// `apply_sh_job_inner`. Write-behind lag leaves creates only in
    /// `ram_head` while this stays even.
    pub publish_seq: AtomicU64,
    /// Max create fk applied to the SH tables (may lead `include_hwm`).
    pub applied_max_fk: AtomicU64,
    /// Last durable `include_hwm` advance (throttles table syncs in a burst).
    pub last_durable: Mutex<std::time::Instant>,
}

impl ShWriteBehind {
    #[doc(hidden)]
    pub fn new() -> Self {
        Self {
            indexed_through: AtomicU64::new(u64::MAX),
            pending: Mutex::new(VecDeque::new()),
            pending_cv: Condvar::new(),
            applying: Mutex::new(None),
            ram_head: Mutex::new(HashMap::new()),
            appender: Mutex::new(()),
            publish_seq: AtomicU64::new(0),
            applied_max_fk: AtomicU64::new(0),
            last_durable: Mutex::new(std::time::Instant::now()),
        }
    }
}

/// Domain query facade used by higher layers (consensus, net, RPC).
pub struct Query {
    pub store: Arc<Store>,
    /// When false, confirm skips durable spend-annotation writes.
    pub spend_index: std::sync::atomic::AtomicBool,
    /// When false, archive skips durable `tx.head` inserts.
    pub tx_index: std::sync::atomic::AtomicBool,
    /// Height-ordered SH write-behind (one Class B appender). Confirm enqueues;
    /// [`Self::apply_sh_pending`] / the tip-follow worker drain.
    pub sh: ShWriteBehind,
    /// Index write-behind release gate shared by every appender. `0` = none
    /// released; `h+1` = appenders may apply through height `h`.
    pub index_released_through: AtomicU32,
    /// Block-structured confirm parent cache.
    pub confirm_parents: confirm_parent_cache::ConfirmParentCache,
    /// Confirmed header hash at BIP34 height. The header row is the durable
    /// record. Dropped only when that block is disconnected.
    pub bip34_ancestor: std::sync::Mutex<Option<crate::chain_view::Bip34AncestorNote>>,
    /// Regtest `testdummy` state per period-end hash.
    pub versionbits: versionbits::VersionBitsCache,
    /// Blocks this process connected and then disconnected (Core keeps
    /// `BLOCK_VALID_SCRIPTS` on them). A reconnect drops the hash.
    pub disconnected: std::sync::Mutex<std::collections::HashSet<[u8; 32]>>,
    /// In-RAM body rows. `has_hash` is a map lookup on this mutex, not a scan.
    ///
    /// RAM-only by design: avoids double-writing every block (queue + Class A).
    /// Accepts redownload on restart and peak RAM of soft densify depth.
    pub block_queue: Mutex<rbitcoin_store::BlockQueue>,
    /// Lookup's decoded wires. Getdata enqueue and `has_hash` never lock this.
    pub bq_resolved: Mutex<HashMap<u32, ResolvedWire>>,
    /// Last soft-assign restricted flag (over free-byte floor). Debug builds only.
    #[cfg(debug_assertions)]
    pub block_queue_pressure: AtomicBool,
    /// Last 1-min confirm window (`bq soft=n/win` `win`). 0 = rate unknown.
    pub soft_confirm_window: AtomicU32,
    /// Re-arm generation (high 32 bits) and the last contiguous height lookup
    /// dequeued into loadq (low 32 bits, `u32::MAX` = none). One word, so a
    /// take selected before a re-arm cannot overwrite it.
    pub lookup_taken: AtomicU64,
    /// Re-arm generation of the last rewind (high 32 bits) and the highest
    /// height whose TipOnly **started** (low 32 bits, `u32::MAX` = none).
    /// One word, so a wave selected before a rewind cannot raise it again.
    pub lookup_started: AtomicU64,
    /// Max height whose Class A append committed (`u32::MAX` = none).
    /// Debug builds only.
    #[cfg(debug_assertions)]
    pub class_a_hi: AtomicU32,
    /// Post-IBD SH SEAL + leftover-run discard (unsorted collect is tip finalize).
    pub sh_run: sh_builder::ShRunBuilder,
    /// Operator scripthash index intent (`--shindex`). When false, Class C skips
    /// SH collect/enqueue/durable write-through entirely (tip follow independent).
    pub sh_index_enabled: std::sync::atomic::AtomicBool,
    /// See [`Self::set_sh_force_rebuild`].
    pub sh_force_rebuild: std::sync::atomic::AtomicBool,
    /// SH index fault state. See [`sh_degraded`].
    pub sh_degraded: sh_degraded::ShDegraded,
    pub block_filter_enabled: std::sync::atomic::AtomicBool,
    /// Confirm appends filter and tweak rows. Set by `prepare_live_indexes`
    /// when every enabled index is contiguous with the tip. Load reads it;
    /// the write thread is the only writer.
    pub index_live: std::sync::atomic::AtomicBool,
    /// Pruned confirm appends tweak rows when that watermark already follows
    /// the tip, even if a lagging filter index keeps [`Self::index_live`] off.
    /// Unpruned tweaks stay on `index_live`.
    pub tweak_follow: std::sync::atomic::AtomicBool,
    /// BIP158 basic filter table, opened when the index is first turned on.
    pub block_filters: std::sync::OnceLock<rbitcoin_store::BlockFilterTable>,
    pub bf_wb: block_filter::BlockFilterWriteBehind,
    /// Optional BIP-352 thin tweak index (`--sptweaks`). Files may exist when off.
    pub sp_tweaks: Mutex<Option<SpTweaksTable>>,
    pub sptweaks_enabled: AtomicBool,
    /// `taproot_height` used when creating the table. 0 until enabled / opened.
    pub sptweaks_origin: AtomicU32,
    /// Explicit [`IndexMode`] (Direct / Tip).
    pub index_mode_cell: std::sync::atomic::AtomicU8,
    /// Cooperative cancel for in-flight confirm load. Set on IBD SIGINT
    /// teardown so the confirm load thread aborts before process exit.
    pub confirm_cancel: std::sync::atomic::AtomicBool,
    /// `--trust-peer`: consensus faults warn and the plan's apply-class still connects.
    pub trust_peer: std::sync::atomic::AtomicBool,
    /// One header read returns [`StoreError::Cancelled`]. Tests only.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    pub header_read_cancel: std::sync::atomic::AtomicBool,
    /// Test hook: the next confirm write fails after its tip commit.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    pub post_tip_fail: std::sync::atomic::AtomicBool,
    /// Opt-in: the next [`Self::lookup_tx_fk`] fails. Debug builds only.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    txid_lookup_fail: std::sync::Mutex<Option<[u8; 32]>>,
    /// Confirmed best-chain `hash → height` (kept for process life; ~74 MiB at a ~962k tip).
    ///
    /// Avoids O(tip) header walks on Esplora/P2P `height_of_hash`.
    pub height_by_hash: std::sync::RwLock<HeightByHashIndex>,
    /// Kept roots for Electrum checkpoint proofs ([`Self::header_merkle_proof`]).
    pub header_merkle: header_merkle::HeaderMerkleCache,
    /// `reconstruct_archived_block` calls (`/raw` and Esplora size/weight).
    /// Debug builds only.
    #[cfg(debug_assertions)]
    pub reconstruct_archived: AtomicU64,
    /// [`Self::block_touch`] sets of the last few blocks, keyed by height and
    /// hash, shared by every subscriber. Each is built under this lock, once.
    pub block_touch_cache: Mutex<VecDeque<scripthash::CachedTouch>>,
    /// Durable scripthash posting-list loads. Debug builds only.
    #[cfg(debug_assertions)]
    pub sh_posting_loads: AtomicU64,
    /// Creates read to tell whether electrs indexes a script. Debug builds only.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub sh_script_probes: AtomicU64,
    /// Most outputs one scripthash create decode held at once
    /// ([`Self::expand_create_fks_wave`]). Debug builds only.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub sh_decode_wave_peak: AtomicU64,
    /// [`Self::block_touch`] sets built from the store. Debug builds only.
    #[cfg(debug_assertions)]
    pub block_touch_builds: AtomicU64,
    /// Network genesis coinbase txid ([`Self::set_genesis_coinbase_txid`]).
    pub genesis_coinbase_txid: std::sync::OnceLock<[u8; 32]>,
    /// That tx's fk once the genesis block is stored. Genesis never reorgs.
    pub genesis_coinbase_fk: std::sync::OnceLock<Fk>,
    /// 0 = unlimited. Electrum + Esplora SH joins refuse above this create count.
    pub max_sh_creates: AtomicU32,
    /// 0 = return the set. Unpaged Esplora `/utxo` refuses above this live count.
    pub utxos_limit: AtomicU32,
    /// Absolute live-output cap for keeping a pack. `0` omits that cap.
    pub utxo_track_max: AtomicU32,
    /// Linked tail page count at which a `ver=3` history extent is queued for
    /// background repack (`0` disables repack).
    pub history_repack_tail_pages: AtomicU32,
    /// Re-seed, compaction, checkpoint-page repair, and extent-repack jobs.
    /// Connect and queries only enqueue.
    pub utxo_ckpt: utxo_ckpt::UtxoCkptQueue,
    /// Number of `ver=2` megakeys promoted to `ver=3` since open.
    pub sh_promote_keys_promoted: AtomicU64,
    /// Wakeup latch for [`sh_promote::spawn_sh_promote_supervisor`].
    pub sh_promote_trigger: sh_promote::ShPromoteTrigger,
    /// 0 = off. SH joins, paged history reads, and streaming history walks
    /// whose creates or accumulated decoded outputs pass this hold
    /// [`Self::heavy_sh_join`] for the rest of the read.
    pub heavy_sh_creates: AtomicU32,
    /// Shared API store-read slots ([`ApiReadBudget`]). Tests leave this at
    /// `tokio::sync::Semaphore::MAX_PERMITS`. The node replaces it once
    /// before listen from `--store-read-budget` and the surfaces it serves.
    api_read_budget: std::sync::Mutex<Arc<ApiReadBudget>>,
    /// The surfaces the node serves; the budget is split among them.
    api_surfaces: std::sync::Mutex<Vec<ApiSurface>>,
    /// One heavy unpaged SH join at a time across every Electrum and Esplora
    /// client: one near the cap can peak above 2 GiB. One permit. A join
    /// takes it without waiting; a caller waits for it on its task
    /// ([`scripthash::heavy_turn_job`]).
    pub heavy_sh_join: Arc<tokio::sync::Semaphore>,
    /// Heavy joins that found the turn taken and refused. Debug builds only:
    /// tests wait on it.
    #[cfg(debug_assertions)]
    pub heavy_turn_refusals: AtomicU64,
    /// Packed `tx.body` bytes read by [`Self::load_thin_tweaks`]. Debug builds only.
    #[cfg(debug_assertions)]
    pub thin_tweak_body_bytes: AtomicU64,
    /// Max fk `head_insert_many` has published (0 = never). Load polls this
    /// with the fence to prune in-flight **after** bind.
    pub head_drain_fk: AtomicU64,
    /// Bumped on each [`Self::disconnect_tip`], with `disconnect_log` held.
    /// Load drops in-flight layers.
    pub disconnect_gen: AtomicU64,
    /// Heights [`Self::take_disconnect`] reports for each generation range.
    disconnect_log: Mutex<disconnect_log::DisconnectLog>,
    /// Confirmed tip hash published by the write that advanced `confirmed[]`.
    /// The IBD orchestration loop loads this instead of reading the header store.
    pub published_tip: arc_swap::ArcSwapOption<PublishedTip>,
    /// Scripthash run count last published by the confirm thread.
    pub sh_runs_published: AtomicUsize,
    /// Process-owned sizes last published by the confirm thread.
    pub owned_sizes_published: arc_swap::ArcSwap<ProcessOwnedSizes>,
    /// Held from the tip-height check through `flush_class_c_tip` (IBD: through
    /// starting it) / disconnect flush. Rewind tries it and retries; it does not
    /// disconnect mid-flush.
    pub tip_commit: Mutex<()>,
    /// Confirm-write channel, installed while `ibd-confirm-write` is alive.
    /// Archived-body clear sends here instead of storing Class C itself.
    pub confirm_write: Mutex<Option<std::sync::mpsc::SyncSender<crate::ConfirmWriteMsg>>>,
    /// IBD tip barrier on `rbtc-tip-flush`, or the failure of one. The next
    /// `tip_commit` taker joins it.
    pub tip_flush: Mutex<connect::TipFlush>,
    /// Long-lived IBD Class C barrier thread. Absent in tip mode.
    pub tip_flush_worker: connect::TipFlushWorker,
    /// Test hook: IBD tip flush threads wait before writing while this is set.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    pub tip_flush_hold: Arc<rbitcoin_store::TipFlushHold>,
    /// Test hook: the next IBD tip flush thread fails to start.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    pub tip_flush_spawn_fail: std::sync::atomic::AtomicBool,
    /// Debug check behind `Query::assert_tip_move_reads_held`, registered by
    /// the mempool: true when no block connect hold is out or API reads are
    /// held.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub tip_move_reads_held: Mutex<Option<connect::TipMoveReadsHeld>>,
    /// Confirm / archive / load window meters (`ibd: perf`). One instance per Query.
    pub confirm_stats: Arc<ConfirmStats>,
    /// Tip height of last in-process io_uring recover (`u32::MAX` = none).
    pub uring_recover_tip: AtomicU32,
    /// Highest height whose seqsigwit was dropped (`u32::MAX` = none dropped).
    pub pruneheight: AtomicU32,
    /// Last tip a Class A seal made durable. A shrink cannot raise it.
    pub sealed_tip: connect::SealedTip,
    /// Highest spill height already unlinked (`u32::MAX` = none yet).
    pub spill_unlinked_through: AtomicU32,
    /// Operator `--prune-seqsigwit` (advertise NETWORK_LIMITED even before a drop).
    pub prune_seqsigwit: AtomicBool,
    /// Disk keep depth for that mode. Floor is [`Self::SEQSIGWIT_KEEP_HEIGHTS`].
    /// The decoded RAM window does not grow with this.
    pub seqsigwit_keep_heights: AtomicU32,
    /// Cached keep-file floor. `u32::MAX` is unread. `u32::MAX - 1` is no floor.
    /// A lost sidecar reads the directory once per process, not on each serve.
    seqsigwit_window_floor_cache: AtomicU32,
    /// This process created `seqsigwit.keep` and has not synced `store/` since.
    seqsigwit_window_dir_fresh: AtomicBool,
    /// In prune+IBD mode, cap for recent witness kept in RAM.
    pub seqsigwit_ram_threshold_bytes: AtomicU64,
    /// Recent witness cache keyed by confirmed heights/create fks.
    pub seqsigwit_ram_window: Mutex<SeqSigWitRamWindow>,
    /// Inputs from the most recent Class A append wave (fk-keyed).
    pub seqsigwit_append_cache: Mutex<U64Map<Vec<InputRecord>>>,
    /// Durable pin sidecar, loaded at open. Height → block hash.
    seqsigwit_pins: Mutex<seqsigwit_keep::PinSet>,
    /// `seqsigwit.pins` and the live map disagree, in either direction.
    /// `write_seqsigwit_pins` sets the flag before the write and clears it
    /// only after that write returns. Callers are open reconcile, publish,
    /// unpin (including a rollback that lands), and persist. Persist runs
    /// at the end of a disconnect whose shrink returned Ok, before a prune
    /// unlink, at a sweep, and on shutdown flush. A failed write leaves
    /// the flag set.
    seqsigwit_pins_dirty: AtomicBool,
    /// Per height, the clock value of its last unpin
    /// ([`Self::seqsigwit_unpin_epoch`]).
    seqsigwit_unpin_epochs: Mutex<HashMap<u32, u64>>,
    seqsigwit_unpin_clock: AtomicU64,
    /// Heights whose keep file this process wrote and has not yet stat'd.
    keep_pending: Mutex<Vec<u32>>,
    /// Header hashes on the best header path.
    ///
    /// Confirm threads look up two heights without the IBD state lock. While
    /// any height is occupied, this vec is the only source: a missing height
    /// in that range is not an ancestor of the milestone. When it is empty,
    /// the confirmed chain is the source. Each load pack drops heights at or
    /// below the confirmed tip.
    pub milestone_path: Mutex<MilestonePath>,
}

/// Best header path published by IBD header intake.
///
/// `slots[start + i]` is the hash at `base + i`. A `None` slot is a hole in
/// that range. `start` is a dropped prefix left in place until it is at least
/// as long as the live tail, so a load pack does not copy the span. Heights
/// outside the live range are not on the path.
#[derive(Default)]
#[doc(hidden)]
pub struct MilestonePath {
    base: u32,
    /// First live index in `slots`.
    start: usize,
    slots: Vec<Option<[u8; 32]>>,
    /// Count of `Some` hashes in the live range.
    live: usize,
}

impl MilestonePath {
    fn is_empty(&self) -> bool {
        self.live == 0
    }

    fn logical_len(&self) -> usize {
        self.slots.len().saturating_sub(self.start)
    }

    #[doc(hidden)]
    pub fn live_start(&self) -> usize {
        self.start
    }

    fn slot(&self, height: u32) -> Option<&Option<[u8; 32]>> {
        let phys = self.phys(height)?;
        self.slots.get(phys)
    }

    fn phys(&self, height: u32) -> Option<usize> {
        if self.logical_len() == 0 || height < self.base {
            return None;
        }
        let idx = (height - self.base) as usize;
        if idx >= self.logical_len() {
            return None;
        }
        Some(self.start + idx)
    }

    #[doc(hidden)]
    pub fn hash_at(&self, height: u32) -> Option<[u8; 32]> {
        self.slot(height).copied().flatten()
    }

    #[doc(hidden)]
    pub fn note(&mut self, height: u32, hash: [u8; 32]) {
        if self.live == 0 {
            self.wipe();
            self.base = height;
            self.slots.push(Some(hash));
            self.live = 1;
            return;
        }
        if height < self.base {
            self.note_below(height, hash);
            return;
        }
        let idx = (height - self.base) as usize;
        let phys = self.start + idx;
        if phys >= self.slots.len() {
            self.slots.resize(phys + 1, None);
        }
        self.store(phys, hash);
    }

    /// Put `hash` at `height` and leave a hole up to the old base.
    /// Reuse a cleared prefix when it covers that gap, so the live tail stays put.
    fn note_below(&mut self, height: u32, hash: [u8; 32]) {
        let gap = (self.base - height) as usize;
        if self.start >= gap {
            self.start -= gap;
            self.base = height;
            self.store(self.start, hash);
            return;
        }
        let mut prefix = Vec::with_capacity(gap + self.logical_len());
        prefix.push(Some(hash));
        prefix.resize(gap, None);
        prefix.extend_from_slice(&self.slots[self.start..]);
        self.slots = prefix;
        self.start = 0;
        self.base = height;
        self.live += 1;
    }

    fn store(&mut self, phys: usize, hash: [u8; 32]) {
        if self.slots[phys].is_none() {
            self.live += 1;
        }
        self.slots[phys] = Some(hash);
    }

    fn clear_above(&mut self, height: u32) {
        if self.live == 0 {
            return;
        }
        if height < self.base {
            self.wipe();
            return;
        }
        let keep = (height - self.base) as usize + 1;
        let end = self.start + keep;
        if end < self.slots.len() {
            self.forget_range(end, self.slots.len());
            self.slots.truncate(end);
        }
        if self.live == 0 {
            self.wipe();
            return;
        }
        self.compact();
    }

    /// Drop every hash at or below `height`.
    ///
    /// The dropped prefix stays in place until it is at least as long as the
    /// live tail.
    #[doc(hidden)]
    pub fn drop_through(&mut self, height: u32) {
        if self.live == 0 || height < self.base {
            return;
        }
        let drop_n = ((height - self.base) as usize).saturating_add(1);
        if drop_n >= self.logical_len() {
            self.wipe();
            return;
        }
        let end = self.start + drop_n;
        self.forget_range(self.start, end);
        self.start = end;
        self.base = height.saturating_add(1);
        if self.live == 0 {
            self.wipe();
            return;
        }
        self.compact();
    }

    fn forget_range(&mut self, from: usize, to: usize) {
        for slot in &mut self.slots[from..to] {
            if slot.take().is_some() {
                self.live -= 1;
            }
        }
    }

    /// Copy the live tail once the dropped prefix is the larger part.
    fn compact(&mut self) {
        let live_len = self.logical_len();
        if self.start == 0 || self.start < live_len {
            return;
        }
        let tail = self.slots.split_off(self.start);
        self.slots = tail;
        self.start = 0;
        if self.slots.capacity() > self.slots.len().saturating_mul(2).max(64) {
            self.slots.shrink_to_fit();
        }
    }

    fn wipe(&mut self) {
        self.slots = Vec::new();
        self.start = 0;
        self.base = 0;
        self.live = 0;
    }
}

/// In-process hash→height map for the confirmed tip chain (~74 MiB at a
/// ~962k tip). Block hashes are uniform, so the key hashes as its own first
/// eight bytes. `tip == None` means empty (open / invalidate); any other tip
/// is incremental.
#[derive(Default)]
#[doc(hidden)]
pub struct HeightByHashIndex {
    /// Tip height the map matches (`None` = empty / needs rebuild).
    pub tip: Option<u32>,
    pub map: TxidMap<u32>,
}

// Debug tests fail `header_at_height` of this height on this thread only.
#[cfg(all(debug_assertions, feature = "testutil"))]
thread_local! {
    static HEADER_READ_FAIL_HEIGHT: std::cell::Cell<u32> = const { std::cell::Cell::new(u32::MAX) };
}

#[cfg(all(debug_assertions, feature = "testutil"))]
pub(crate) fn header_read_failed_height(height: u32) -> bool {
    HEADER_READ_FAIL_HEIGHT.with(|slot| slot.get() == height)
}

/// A fetched body that does not match Class A in a `getblockfrompeer`
/// restore.
const RESTORE_MISMATCH: StoreError = StoreError::Rejected("seqsigwit restore: body mismatch");

/// The height was unpinned after the restore's request was admitted.
const RESTORE_UNPINNED: StoreError =
    StoreError::Rejected("seqsigwit restore: height unpinned since the request");

/// BIP141 for a restored body at `height`, as a connect checks it: no
/// witness before segwit, and once segwit is active a body with witness
/// data or a commitment output must commit to its witnesses. Txids, the
/// merkle root and stored outputs say nothing about witness bytes, so a
/// commitment-free body with witness added fails here.
fn restore_witness_committed(
    params: &rbitcoin_consensus::ChainParams,
    height: u32,
    block: &Block,
) -> bool {
    let has_witness = block
        .txdata
        .iter()
        .any(|tx| tx.input.iter().any(|i| !i.witness.is_empty()));
    let segwit = params.segwit_active_at(height);
    if rbitcoin_consensus::block::reject_witness_before_segwit(has_witness, segwit).is_err() {
        return false;
    }
    if !segwit
        || !(has_witness || rbitcoin_consensus::block::coinbase_has_witness_commitment(block))
    {
        return true;
    }
    let wtxids: Vec<[u8; 32]> = block.txdata[1..]
        .iter()
        .map(|tx| tx.compute_wtxid().to_byte_array())
        .collect();
    rbitcoin_consensus::block::check_witness_commitment_with_wtxids(block, &wtxids).is_ok()
}

/// One fetched input for a seqsigwit restore, checked against its stamped
/// edge: a coinbase input has no parent, any other spends the edge's parent
/// and vout.
fn restore_input(inp: &TxIn, e: &rbitcoin_store::InputEdge) -> Result<InputRecord, QueryError> {
    let sequence = inp.sequence.to_consensus_u32();
    let script_sig = inp.script_sig.to_bytes();
    let witness = inp.witness.to_vec();
    if inp.previous_output.is_null() {
        if !e.parent.is_null() {
            return Err(RESTORE_MISMATCH);
        }
        return Ok(InputRecord::coinbase(sequence, script_sig, witness));
    }
    if e.parent.is_null() || e.vout != inp.previous_output.vout {
        return Err(RESTORE_MISMATCH);
    }
    Ok(InputRecord {
        prev_txid: inp.previous_output.txid.to_byte_array(),
        parent: rbitcoin_store::InputParent::Prevout {
            create_fk: e.parent,
            vout: e.vout,
        },
        sequence,
        script_sig,
        witness,
    })
}

fn seqsigwit_material_eq(left: &[InputRecord], right: &[InputRecord]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|(a, b)| {
            a.sequence == b.sequence && a.script_sig == b.script_sig && a.witness == b.witness
        })
}

impl Query {
    pub const DEFAULT_SEQSIGWIT_RAM_THRESHOLD_BYTES: u64 = 256 * 1024 * 1024;
    pub fn open_or_create(store_path: impl AsRef<Path>) -> Result<Self, QueryError> {
        Self::open_or_create_layout(StoreLayout::single(store_path.as_ref().to_path_buf()))
    }

    /// Tiny heads for tests (does not allocate Mainnet multi‑GiB files).
    pub fn open_or_create_tiny(store_path: impl AsRef<Path>) -> Result<Self, QueryError> {
        Self::open_or_create_layout(StoreLayout::tiny(store_path.as_ref().to_path_buf()))
    }

    pub fn open_or_create_layout(layout: StoreLayout) -> Result<Self, QueryError> {
        Self::open_or_create_layout_checkblocks(layout, rbitcoin_store::VERIFY_TIP_BLOCKS)
    }

    /// Same as [`Self::open_or_create_layout`] with Core `-checkblocks` window (`0` = all).
    pub fn open_or_create_layout_checkblocks(
        layout: StoreLayout,
        n: u32,
    ) -> Result<Self, QueryError> {
        write_create_loc::clear();
        let store = Store::open_or_create_layout(layout)?;
        // Set fence strong bits before revalidation: a torn in-window bit must
        // not shrink a good tip. The post-revalidation repair below handles a
        // fence the window shrank.
        let cleared = store.repair_class_c_above_tip()?;
        let restored = store.restore_strong_from_fence()?;
        if cleared > 0 || restored > 0 {
            let _ = store.strong_tx.flush();
        }
        let reval = store.revalidate_tip_window_n(n)?;
        if !reval.is_clean() {
            rbitcoin_log::warn!(
                "store: tip revalidate tip_before={:?} tip_after={:?} first_bad={:?} reason={:?} \
                 bodies_cleared={} shrunk={}",
                reval.tip_before,
                reval.tip_after,
                reval.first_bad_height,
                reval.first_bad_reason,
                reval.bodies_cleared,
                reval.tip_shrunk
            );
        }
        // Revalidation may have shrunk the tip: clear bits off the final
        // fence, then restore any surviving fence bit.
        let cleared = store.repair_class_c_above_tip()?;
        let restored = store.restore_strong_from_fence()?;
        if cleared > 0 || restored > 0 {
            let _ = store.strong_tx.flush();
        }
        let store_path = store.path().to_path_buf();
        let index_dir = store.cold_files_dir().to_path_buf();
        let opened = SpTweaksTable::files_present(&index_dir)
            .and_then(|on| on.then(|| SpTweaksTable::open(&index_dir)).transpose());
        let (sp_tweaks, sptweaks_origin) = match opened {
            Ok(Some(t)) => {
                let origin = t.origin_height().0;
                (Some(t), origin)
            }
            Ok(None) => (None, 0),
            Err(e) => {
                rbitcoin_log::warn!("sp_tweaks: open failed ({e}); treating as empty");
                (None, 0)
            }
        };
        let (ph, prune_on) = Self::load_pruneheight(&store_path)?;
        let sealed_tip = connect::SealedTip::at_open(store.confirmed.tip_height());
        // Open rebuilt or backfilled `tx.head` through every Class A create,
        // and nothing is queued: the drain starts there.
        let head_drained = store.txs.head_last_inserted_fk();
        let q = Self {
            store: Arc::new(store),
            spend_index: std::sync::atomic::AtomicBool::new(true),
            tx_index: std::sync::atomic::AtomicBool::new(true),
            sh: ShWriteBehind::new(),
            index_released_through: AtomicU32::new(0),
            confirm_parents: confirm_parent_cache::ConfirmParentCache::new(),
            bip34_ancestor: std::sync::Mutex::new(None),
            versionbits: versionbits::VersionBitsCache::default(),
            disconnected: std::sync::Mutex::new(std::collections::HashSet::new()),
            block_queue: Mutex::new(rbitcoin_store::BlockQueue::open_or_create(&store_path)?),
            bq_resolved: Mutex::new(HashMap::new()),
            #[cfg(debug_assertions)]
            block_queue_pressure: AtomicBool::new(false),
            soft_confirm_window: AtomicU32::new(0),
            lookup_taken: AtomicU64::new(u32::MAX as u64),
            lookup_started: AtomicU64::new(u32::MAX as u64),
            #[cfg(debug_assertions)]
            class_a_hi: AtomicU32::new(u32::MAX),
            sh_run: sh_builder::ShRunBuilder::new(&store_path),
            // Library default: SH on (tests / enter_direct). Node sets false for
            // `--shindex` off before entering Direct.
            sh_index_enabled: std::sync::atomic::AtomicBool::new(true),
            sh_force_rebuild: std::sync::atomic::AtomicBool::new(false),
            sh_degraded: sh_degraded::ShDegraded::default(),
            block_filter_enabled: std::sync::atomic::AtomicBool::new(false),
            index_live: std::sync::atomic::AtomicBool::new(false),
            tweak_follow: std::sync::atomic::AtomicBool::new(false),
            block_filters: std::sync::OnceLock::new(),
            bf_wb: block_filter::BlockFilterWriteBehind::new(),
            sp_tweaks: Mutex::new(sp_tweaks),
            sptweaks_enabled: AtomicBool::new(false),
            sptweaks_origin: AtomicU32::new(sptweaks_origin),
            index_mode_cell: std::sync::atomic::AtomicU8::new(IndexMode::Tip as u8),
            confirm_cancel: std::sync::atomic::AtomicBool::new(false),
            trust_peer: std::sync::atomic::AtomicBool::new(false),
            #[cfg(all(debug_assertions, feature = "testutil"))]
            header_read_cancel: std::sync::atomic::AtomicBool::new(false),
            #[cfg(all(debug_assertions, feature = "testutil"))]
            post_tip_fail: std::sync::atomic::AtomicBool::new(false),
            #[cfg(all(debug_assertions, feature = "testutil"))]
            txid_lookup_fail: std::sync::Mutex::new(None),
            height_by_hash: std::sync::RwLock::new(HeightByHashIndex::default()),
            header_merkle: header_merkle::HeaderMerkleCache::default(),
            #[cfg(debug_assertions)]
            reconstruct_archived: AtomicU64::new(0),
            block_touch_cache: Mutex::new(VecDeque::new()),
            #[cfg(debug_assertions)]
            sh_posting_loads: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            sh_script_probes: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            sh_decode_wave_peak: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            block_touch_builds: AtomicU64::new(0),
            genesis_coinbase_txid: std::sync::OnceLock::new(),
            genesis_coinbase_fk: std::sync::OnceLock::new(),
            max_sh_creates: AtomicU32::new(DEFAULT_MAX_SH_CREATES),
            utxos_limit: AtomicU32::new(DEFAULT_UTXOS_LIMIT),
            utxo_track_max: AtomicU32::new(rbitcoin_store::scripthash::SH_UTXO_TRACK_MAX_DEFAULT),
            history_repack_tail_pages: AtomicU32::new(utxo_ckpt::SH_HISTORY_REPACK_TAIL_PAGES),
            utxo_ckpt: utxo_ckpt::UtxoCkptQueue::default(),
            sh_promote_keys_promoted: AtomicU64::new(0),
            sh_promote_trigger: sh_promote::ShPromoteTrigger::new_pending(),
            heavy_sh_creates: AtomicU32::new(DEFAULT_HEAVY_SH_CREATES),
            api_read_budget: std::sync::Mutex::new(ApiReadBudget::new(
                tokio::sync::Semaphore::MAX_PERMITS,
                &ALL_API_SURFACES,
            )),
            api_surfaces: std::sync::Mutex::new(ALL_API_SURFACES.to_vec()),
            heavy_sh_join: Arc::new(tokio::sync::Semaphore::new(1)),
            #[cfg(debug_assertions)]
            heavy_turn_refusals: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            thin_tweak_body_bytes: AtomicU64::new(0),
            head_drain_fk: AtomicU64::new(head_drained),
            disconnect_gen: AtomicU64::new(0),
            disconnect_log: Mutex::default(),
            published_tip: arc_swap::ArcSwapOption::empty(),
            sh_runs_published: AtomicUsize::new(0),
            owned_sizes_published: arc_swap::ArcSwap::from_pointee(ProcessOwnedSizes::default()),
            tip_commit: Mutex::new(()),
            confirm_write: Mutex::new(None),
            tip_flush: Mutex::new(connect::TipFlush::Idle),
            tip_flush_worker: connect::TipFlushWorker::default(),
            #[cfg(all(debug_assertions, feature = "testutil"))]
            tip_flush_hold: Arc::new(rbitcoin_store::TipFlushHold::new(false)),
            #[cfg(all(debug_assertions, feature = "testutil"))]
            tip_flush_spawn_fail: std::sync::atomic::AtomicBool::new(false),
            #[cfg(debug_assertions)]
            tip_move_reads_held: Mutex::new(None),
            confirm_stats: Arc::new(ConfirmStats::default()),
            uring_recover_tip: AtomicU32::new(u32::MAX),
            pruneheight: AtomicU32::new(ph),
            sealed_tip,
            spill_unlinked_through: AtomicU32::new(u32::MAX),
            prune_seqsigwit: AtomicBool::new(prune_on),
            seqsigwit_keep_heights: AtomicU32::new(Self::SEQSIGWIT_KEEP_HEIGHTS),
            seqsigwit_window_floor_cache: AtomicU32::new(u32::MAX),
            seqsigwit_window_dir_fresh: AtomicBool::new(false),
            seqsigwit_ram_threshold_bytes: AtomicU64::new(
                Self::DEFAULT_SEQSIGWIT_RAM_THRESHOLD_BYTES,
            ),
            seqsigwit_ram_window: Mutex::new(SeqSigWitRamWindow::default()),
            seqsigwit_append_cache: Mutex::new(U64Map::default()),
            seqsigwit_pins: Mutex::new(seqsigwit_keep::PinSet::default()),
            seqsigwit_pins_dirty: AtomicBool::new(false),
            seqsigwit_unpin_epochs: Mutex::new(HashMap::new()),
            seqsigwit_unpin_clock: AtomicU64::new(0),
            keep_pending: Mutex::new(Vec::new()),
            milestone_path: Mutex::new(MilestonePath::default()),
        };
        if let Some(tip) = q.tip_height() {
            let _ = q.ensure_height_by_hash_index(tip);
        }
        q.seed_published_tip()?;
        q.recover_sh_writebehind()?;
        if let Some(t) = q
            .sp_tweaks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            q.repair_sp_tweaks(t)?;
        }
        q.open_seqsigwit_files()?;
        Ok(q)
    }

    /// Keep files, the pin sidecar, and a stem that is already only a header.
    ///
    /// No watermark means nothing is declared dropped, and the keep depth is
    /// not on disk. Cutting here would use the 288 default. A watermark while
    /// the locator still names rows is an interrupted copy. That height can
    /// be wider than this start's keep, which is not on disk yet. Startup
    /// sets the depth, then `set_prune_seqsigwit` finishes the copy. An empty
    /// locator with a real prune height has no stem left to read, so open
    /// finishes that leftover body cut. A sidecar that still says nothing was
    /// dropped is finished by `set_prune_seqsigwit`, which also applies a
    /// tweak hold.
    fn open_seqsigwit_files(&self) -> Result<(), QueryError> {
        self.migrate_legacy_seqsigwit_window()?;
        self.load_seqsigwit_pins()?;
        self.reconcile_seqsigwit_pins()?;
        self.sweep_spill_at_or_below_pruneheight()?;
        self.require_open_seqsigwit_keep()?;
        if self.pruneheight().is_some() && self.store.txs.seqsigwit_loc.count() == 0 {
            self.release_pruned_seqsigwit_stem()?;
        }
        Ok(())
    }

    /// Rewrite the keep window from the witness stem, then cut that stem
    /// down to its header. A file already in the window is replaced when
    /// the locator still names the rows. Master wrote `seqsigwit.window`
    /// in the clear, and a copy of that file would keep the wrong bytes
    /// after the stem is gone. A locator that is already empty cannot be
    /// read. The window files from the earlier sync stay, and the leftover
    /// body is cut. A
    /// stem that is already only a header is left alone, including the
    /// create slack.
    pub fn release_pruned_seqsigwit_stem(&self) -> Result<(), QueryError> {
        if !self.prune_seqsigwit() || !self.store.txs.seqsigwit_stem_needs_release() {
            return Ok(());
        }
        let stem_names_rows = self.store.txs.seqsigwit_loc.count() > 0;
        if stem_names_rows {
            self.rewrite_keep_window_from_stem()?;
        }
        // A crash that keeps a truncated locator cannot read the stem.
        // The spill files have to be durable before that truncate.
        self.sync_keep_window_files()?;
        // The copy is durable. Record the drop before the stem cut. Writing
        // that height first forced a restart to recopy the whole range.
        if stem_names_rows {
            self.record_keep_pruneheight()?;
        }
        // Current schema is on disk before the locator goes to zero. A crash
        // that leaves schema 26 and an empty locator is what a 26 binary wipes.
        rbitcoin_store::store::write_meta(self.store.path())?;
        self.store.txs.flush_input()?;
        self.store.set_prune_seqsigwit_mode(true);
        let before = std::fs::metadata(self.store.txs.seqsigwit.body_file_path())
            .map(|m| m.len())
            .unwrap_or_else(|_| self.store.txs.seqsigwit.body_logical_len());
        let keep = self
            .tip_height()
            .map(|t| {
                let lo = self.seqsigwit_keep_lo(t.0);
                t.0.saturating_add(1).saturating_sub(lo)
            })
            .unwrap_or(0);
        rbitcoin_log::info!(
            "seqsigwit: cut the witness stem from {} to its header after keeping the last {keep} blocks",
            fmt_byte_size(before)
        );
        self.store.txs.cut_seqsigwit_stem_to_header()
    }

    /// First height whose scriptSig and witness must still be on disk.
    fn seqsigwit_keep_lo(&self, tip: u32) -> u32 {
        let configured = tip.saturating_sub(self.seqsigwit_keep_heights().saturating_sub(1));
        let Some(ph) = self.pruneheight() else {
            return configured;
        };
        let dropped_through = ph.0.saturating_add(1);
        // The stem still names the rows. Copy the configured window, and
        // do not start below a height the sidecar already records as gone.
        if self.store.txs.seqsigwit_loc.count() > 0 {
            return configured.max(dropped_through);
        }
        dropped_through
    }

    /// Persist the height this keep drops, once the window files exist.
    ///
    /// A wider keep does not lower a watermark that is already on disk.
    /// Tip below the keep depth drops nothing.
    fn record_keep_pruneheight(&self) -> Result<(), QueryError> {
        let Some(h) = self.predicted_pruneheight() else {
            if self.pruneheight().is_none() {
                self.persist_pruneheight(u32::MAX)?;
            }
            return Ok(());
        };
        match self.pruneheight() {
            Some(ph) if ph.0 >= h => Ok(()),
            _ => self.set_pruneheight(Some(Height(h))),
        }
    }

    /// Prune mode has no `seqsigwit.body` row for a new block. The tip flush
    /// is the commit, so each height in the pending keep list has to exist
    /// before that flush runs. A missing file puts the unchecked tail back.
    ///
    /// This takes the list on the confirm thread before that thread accepts
    /// another unpin. Unpin deletes a file only at or below the prune height.
    /// A confirm seals the new tip, which is above that height, so the drop
    /// does not remove a file this list still names. Prune unlinks after
    /// this flush returns.
    pub(crate) fn require_pruned_keep_spills(&self) -> Result<(), QueryError> {
        if !self.prune_seqsigwit() {
            return Ok(());
        }
        let pending = {
            let mut g = self.keep_pending.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *g)
        };
        for (i, h) in pending.iter().copied().enumerate() {
            let path = match self.seqsigwit_spill_file(h) {
                Ok(path) => path,
                Err(e) => {
                    self.keep_pending
                        .lock()
                        .unwrap_or_else(|err| err.into_inner())
                        .extend_from_slice(&pending[i..]);
                    return Err(e);
                }
            };
            if !path.is_file() {
                self.keep_pending
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .extend_from_slice(&pending[i..]);
                return Err(StoreError::Corrupt("seqsigwit window miss"));
            }
        }
        Ok(())
    }

    /// Every keep height is written from the stem, including one that already
    /// has a file. This runs only while the locator still names those rows.
    fn rewrite_keep_window_from_stem(&self) -> Result<(), QueryError> {
        let Some(tip) = self.tip_height() else {
            return Ok(());
        };
        let from = self.seqsigwit_keep_lo(tip.0);
        if from > tip.0 {
            return Ok(());
        }
        for h in from..=tip.0 {
            let fks = self.block_tx_fks(Height(h))?;
            if fks.is_empty() {
                return Err(StoreError::Corrupt("seqsigwit window miss"));
            }
            let mut owned = Vec::with_capacity(fks.len());
            for fk in fks {
                owned.push((fk, self.store.txs.seqsigwit_inputs_from_stem(fk)?));
            }
            let rows: Vec<(Fk, &[InputRecord])> = owned
                .iter()
                .map(|(fk, ins)| (*fk, ins.as_slice()))
                .collect();
            let hash = self.block_hash_at(h)?;
            self.write_retained_height(Height(h), hash, &rows)?;
        }
        Ok(())
    }

    /// `sync_all` every keep-window file and its directory.
    ///
    /// [`Self::write_retained_height`] already syncs a file it just
    /// wrote. Files copied by an earlier process are still only a rename until
    /// this runs, and the stem cut throws away the other copy.
    fn sync_keep_window_files(&self) -> Result<(), QueryError> {
        let Some(tip) = self.tip_height() else {
            return Ok(());
        };
        let from = self.seqsigwit_keep_lo(tip.0);
        if from > tip.0 {
            return Ok(());
        }
        for h in from..=tip.0 {
            let path = self.seqsigwit_spill_file(h)?;
            // Windows `FlushFileBuffers` needs a write handle. A read-only
            // open returns access denied, and this path runs on enable.
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .map_err(|e| StoreError::io(&path, e))?;
            file.durable_sync_all()
                .map_err(|e| StoreError::io(&path, e))?;
        }
        self.sync_spill_dir()
    }

    fn sync_spill_dir(&self) -> Result<(), QueryError> {
        let dir = self.seqsigwit_spill_dir();
        if !dir.is_dir() {
            return Ok(());
        }
        rbitcoin_store::file::fsync_parent_dir(&dir).map_err(|e| StoreError::io(&dir, e))?;
        // The window directory's dirent lives in `store/`. The sidecar rename
        // syncs that parent before `create_dir_all`, so the parent has to be
        // synced once, when this process created the directory. Later calls
        // only sync the window directory itself.
        if self
            .seqsigwit_window_dir_fresh
            .swap(false, AtomicOrdering::AcqRel)
        {
            if let Some(parent) = dir.parent() {
                if !parent.as_os_str().is_empty() {
                    rbitcoin_store::file::fsync_parent_dir(parent)
                        .map_err(|e| StoreError::io(parent, e))?;
                }
            }
        }
        Ok(())
    }

    #[inline]
    pub fn confirm_stats(&self) -> &ConfirmStats {
        &self.confirm_stats
    }

    #[inline]
    pub fn confirm_stats_arc(&self) -> Arc<ConfirmStats> {
        Arc::clone(&self.confirm_stats)
    }

    fn milestone_path_lock(&self) -> std::sync::MutexGuard<'_, MilestonePath> {
        self.milestone_path
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Header hash at `height` on one chain.
    ///
    /// While the published header path has any hash, that vec is the only
    /// source. A missing height in its range is not an ancestor of the
    /// milestone: the confirmed chain and the body queue are different
    /// chains. When the path is empty, the confirmed chain is the source.
    pub fn milestone_header_at(&self, height: u32) -> Option<[u8; 32]> {
        let g = self.milestone_path_lock();
        if !g.is_empty() {
            return g.hash_at(height);
        }
        drop(g);
        match self.header_at_height(rbitcoin_primitives::Height(height)) {
            Ok(Some((_, rec))) => Some(rec.hash),
            _ => None,
        }
    }

    /// True when header intake has published any height on the milestone path.
    pub fn has_milestone_path(&self) -> bool {
        !self.milestone_path_lock().is_empty()
    }

    /// Record one header hash on the milestone path.
    pub fn note_milestone_header(&self, height: u32, hash: [u8; 32]) {
        self.milestone_path_lock().note(height, hash);
    }

    /// Drop path slots above `height`.
    pub fn clear_milestone_path_above(&self, height: u32) {
        self.milestone_path_lock().clear_above(height);
    }

    /// Drop path slots at or below a confirmed tip.
    pub fn drop_milestone_path_through(&self, height: u32) {
        self.milestone_path_lock().drop_through(height);
    }

    #[doc(hidden)]
    pub fn load_pruneheight(store_path: &Path) -> Result<(u32, bool), QueryError> {
        let path = store_path.join("seqsigwit.prune");
        match std::fs::read(&path) {
            Ok(bytes) => {
                let arr: [u8; 4] = bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| StoreError::Corrupt("invariant: seqsigwit.prune size"))?;
                Ok((u32::from_le_bytes(arr), true))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok((u32::MAX, false)),
            Err(e) => Err(StoreError::io(path, e)),
        }
    }

    pub fn prune_seqsigwit(&self) -> bool {
        self.prune_seqsigwit.load(AtomicOrdering::Acquire)
    }

    pub fn seqsigwit_ram_threshold_bytes(&self) -> u64 {
        self.seqsigwit_ram_threshold_bytes
            .load(AtomicOrdering::Acquire)
    }

    pub fn set_seqsigwit_ram_threshold_bytes(&self, bytes: u64) -> Result<(), QueryError> {
        self.seqsigwit_ram_threshold_bytes
            .store(bytes, AtomicOrdering::Release);
        Ok(())
    }

    pub fn set_prune_seqsigwit(&self, on: bool) -> Result<(), QueryError> {
        let was_on = self.prune_seqsigwit();
        // First cut only, while prune is still off. A later start whose
        // locator is already empty does not take this gate. An interrupted
        // cut, locator still naming rows, is refused below when tweaks are
        // already on. Enabling tweaks still checks the persisted prune height.
        if on
            && !was_on
            && (self.sptweaks_enabled()
                || rbitcoin_store::SpTweaksTable::files_present(self.store.cold_files_dir())?)
        {
            self.refuse_adding_prune_with_tweaks(self.sptweaks_origin())?;
        }
        if !on && self.prune_seqsigwit() {
            return Err(StoreError::Layout(
                "refusing to disable prune-seqsigwit on a pruned datadir".into(),
            ));
        }
        self.prune_seqsigwit.store(on, AtomicOrdering::Release);
        if on {
            let stem_names_rows = self.store.txs.seqsigwit_loc.count() > 0;
            // Rows still in the locator are an interrupted cut, not a hold.
            // The watermark is recorded after the copy, inside the release.
            // A caller that already enabled tweaks is refused before that copy.
            if stem_names_rows && was_on && self.sptweaks_enabled() {
                self.refuse_adding_prune_with_tweaks(self.sptweaks_origin())?;
            }
            if !stem_names_rows && self.pruneheight().is_none() {
                // The stem is already a header. Record the drop before the
                // leftover body is cut. A crash in between would otherwise
                // reopen as "nothing dropped" with the witnesses already gone. Tip
                // below the keep depth still drops nothing. A tweak hold
                // leaves the sidecar unset and keeps the window file. A
                // window that already starts above height 0 keeps that floor
                // when this start's keep is wider.
                self.record_finished_stem_pruneheight()?;
            }
            // Seed while the stem is still readable. Later confirms must not
            // append it.
            // The stem still names rows, so release rewrites every keep file
            // before the cut. Seeding would write those same files once and
            // then throw that copy away. An empty locator cannot be rewritten.
            if !was_on && self.store.txs.seqsigwit_loc.count() == 0 {
                self.seed_recent_seqsigwit_from_store()?;
            }
            self.store.set_prune_seqsigwit_mode(true);
            self.release_pruned_seqsigwit_stem()?;
        } else {
            self.clear_seqsigwit_ram_window();
            self.set_pruneheight(None)?;
        }
        Ok(())
    }

    /// The stem is already a header and the sidecar says nothing was dropped.
    ///
    /// A tweak hold leaves that sidecar unset. Otherwise the recorded height
    /// is the drop the window files already show. A shorter keep's prediction
    /// is higher than that floor. Recording it here would unlink the repair
    /// window before tweaks reseal. The later prune advance drops those
    /// extra heights, after that repair and its refusal.
    fn record_finished_stem_pruneheight(&self) -> Result<(), QueryError> {
        let predicted = self.predicted_pruneheight();
        if self.finished_stem_is_held(predicted)? {
            return self.persist_pruneheight(u32::MAX);
        }
        match self.window_floor_or_predicted(predicted)? {
            Some(h) => self.set_pruneheight(Some(Height(h))),
            None => self.persist_pruneheight(u32::MAX),
        }
    }

    /// A keep file at height 0 does not show a drop. The floor is one below
    /// the highest unbroken run at or below the tip, so a stray file under
    /// a gap does not lower it. A missing directory is no floor. Any other
    /// read error fails the caller: skipping it would record a lower drop.
    fn seqsigwit_window_floor(&self) -> Result<Option<u32>, QueryError> {
        const UNREAD: u32 = u32::MAX;
        const NONE: u32 = u32::MAX - 1;
        let cached = self
            .seqsigwit_window_floor_cache
            .load(AtomicOrdering::Acquire);
        if cached != UNREAD {
            return Ok(if cached == NONE { None } else { Some(cached) });
        }
        let floor = self.read_seqsigwit_window_floor()?;
        self.seqsigwit_window_floor_cache
            .store(floor.unwrap_or(NONE), AtomicOrdering::Release);
        Ok(floor)
    }

    fn read_seqsigwit_window_floor(&self) -> Result<Option<u32>, QueryError> {
        let names = seqsigwit_keep::heights_named(&self.seqsigwit_spill_dir(), ".ssw")?;
        Ok(seqsigwit_keep::floor_from_names(
            &names,
            self.tip_height().map(|h| h.0),
        ))
    }

    /// `{predicted}.bin` on an empty locator is a hold only when height 0 is
    /// still a keep file. A shorter keep's predicted height sits inside an
    /// older wider window.
    fn finished_stem_is_held(&self, predicted: Option<u32>) -> Result<bool, QueryError> {
        let Some(h) = predicted else {
            return Ok(false);
        };
        if !self.unset_prune_is_held(h) {
            return Ok(false);
        }
        Ok(self.seqsigwit_window_floor()?.is_none())
    }

    /// The file floor when the window still shows one. The configured
    /// prediction only when it does not. A wider keep's lower prediction
    /// does not restore files. A shorter keep's higher prediction is an
    /// advance, not this record.
    fn window_floor_or_predicted(&self, predicted: Option<u32>) -> Result<Option<u32>, QueryError> {
        let floor = self.seqsigwit_window_floor()?;
        Ok(floor.or(predicted))
    }

    /// The sidecar still says nothing was dropped, the witness stem is already
    /// a header, and `{predicted}.bin` is still on disk. Tweaks held the prune.
    /// A crash that unlinked that file before the sidecar write leaves it gone.
    pub(crate) fn unset_prune_is_held(&self, predicted: u32) -> bool {
        if self.store.txs.seqsigwit_loc.count() > 0 {
            return false;
        }
        self.seqsigwit_spill_file(predicted)
            .is_ok_and(|path| path.is_file())
    }

    /// Durable-later watermark: creates at this height and below have no seqsigwit.
    pub fn pruneheight(&self) -> Option<Height> {
        match self.pruneheight.load(AtomicOrdering::Acquire) {
            u32::MAX => None,
            h => Some(Height(h)),
        }
    }

    pub fn set_pruneheight(&self, height: Option<Height>) -> Result<(), QueryError> {
        let v = height.map(|h| h.0).unwrap_or(u32::MAX);
        self.pruneheight.store(v, AtomicOrdering::Release);
        if height.is_some() {
            self.prune_seqsigwit.store(true, AtomicOrdering::Release);
            self.persist_pruneheight(v)?;
            self.unlink_spill_through(v)?;
            Ok(())
        } else {
            self.prune_seqsigwit.store(false, AtomicOrdering::Release);
            self.spill_unlinked_through
                .store(u32::MAX, AtomicOrdering::Release);
            self.persist_pruneheight_clear()
        }
    }

    #[doc(hidden)]
    pub fn unlink_spill_height(&self, height: u32) -> Result<(), QueryError> {
        let path = self.seqsigwit_spill_file(height)?;
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(StoreError::io(path, e)),
        }
    }

    /// Unlink `{start}..=new_h` spill files. Heights at or below `new_h` are pruned.
    #[doc(hidden)]
    pub fn unlink_spill_through(&self, new_h: u32) -> Result<(), QueryError> {
        if new_h == u32::MAX {
            return Ok(());
        }
        // A disconnect may have dropped a live pin the sidecar still names.
        // Rewrite that file before deleting keep files, or the next open
        // revives the pin and finds no witness.
        self.persist_dirty_seqsigwit_pins()?;
        let last = self.spill_unlinked_through.load(AtomicOrdering::Acquire);
        let start = if last == u32::MAX {
            0
        } else {
            last.saturating_add(1)
        };
        if start > new_h {
            return Ok(());
        }
        let mut h = start;
        loop {
            if !self.seqsigwit_pin_contains(h) {
                self.unlink_spill_height(h)?;
            }
            if h == new_h {
                break;
            }
            h += 1;
        }
        self.spill_unlinked_through
            .store(new_h, AtomicOrdering::Release);
        self.sync_spill_dir()
    }

    #[doc(hidden)]
    pub fn sweep_spill_at_or_below_pruneheight(&self) -> Result<(), QueryError> {
        self.persist_dirty_seqsigwit_pins()?;
        let ph = self.pruneheight().map(|h| h.0);
        let dir = self.seqsigwit_spill_dir();
        let rd = match std::fs::read_dir(&dir) {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if let Some(ph) = ph {
                    self.spill_unlinked_through
                        .store(ph, AtomicOrdering::Release);
                }
                return Ok(());
            }
            Err(e) => return Err(StoreError::io(&dir, e)),
        };
        for ent in rd {
            let ent = ent.map_err(|e| StoreError::io(&dir, e))?;
            let path = ent.path();
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            if name.ends_with(".tmp") {
                // A failed rename can leave a directory at the staging name.
                // `remove_file` on that directory is `IsADirectory` and would
                // fail open. The staging name is not a height.
                let ft = ent.file_type().map_err(|e| StoreError::io(&path, e))?;
                if ft.is_dir() {
                    std::fs::remove_dir_all(&path).map_err(|e| StoreError::io(&path, e))?;
                } else {
                    std::fs::remove_file(&path).map_err(|e| StoreError::io(&path, e))?;
                }
                continue;
            }
            let Some(stem) = name.strip_suffix(".ssw") else {
                continue;
            };
            let Ok(h) = stem.parse::<u32>() else {
                continue;
            };
            if self.seqsigwit_pin_contains(h) {
                continue;
            }
            // Disconnect leaves this height's file so the next seal can
            // read it after a restart. Delete only what the prune height
            // already dropped.
            if ph.is_some_and(|p| h <= p) {
                std::fs::remove_file(&path).map_err(|e| StoreError::io(&path, e))?;
            }
        }
        if let Some(ph) = ph {
            self.spill_unlinked_through
                .store(ph, AtomicOrdering::Release);
        }
        self.sync_spill_dir()
    }

    /// One-time copy of `seqsigwit.window/{height}.bin` into `seqsigwit.keep`.
    /// The old directory is the unfinished marker: it is removed only after
    /// the new files and `store/` are synced.
    fn migrate_legacy_seqsigwit_window(&self) -> Result<(), QueryError> {
        let legacy = seqsigwit_keep::legacy_dir(self.store.path());
        if !legacy.is_dir() {
            return Ok(());
        }
        let ph = self.pruneheight().map(|h| h.0);
        let tip = self.tip_height().map(|h| h.0);
        let mut bins = Vec::new();
        for ent in std::fs::read_dir(&legacy).map_err(|e| StoreError::io(&legacy, e))? {
            let ent = ent.map_err(|e| StoreError::io(&legacy, e))?;
            bins.push(ent.path());
        }
        let mut wrote = false;
        for path in &bins {
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let Some(stem) = name.strip_suffix(".bin") else {
                continue;
            };
            let Ok(h) = stem.parse::<u32>() else {
                continue;
            };
            let on_chain = match (ph, tip) {
                (_, None) => false,
                (Some(ph), Some(tip)) => h > ph && h <= tip,
                (None, Some(tip)) => h <= tip,
            };
            // Disconnect leaves the old tip's file above the new tip. The
            // fence no longer names it. The Class A range still does.
            let disconnected = tip.is_some_and(|t| h > t) && ph.is_none_or(|p| h > p);
            if on_chain {
                self.migrate_one_legacy_bin(path, h)?;
                wrote = true;
            } else if disconnected && self.migrate_disconnected_legacy_bin(path, h)? {
                wrote = true;
            }
        }
        if wrote {
            self.sync_spill_dir()?;
            self.sync_store_dir()?;
        }
        for path in &bins {
            let meta = match std::fs::symlink_metadata(path) {
                Ok(meta) => meta,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(StoreError::io(path, e)),
            };
            // A failed rename can leave a directory. `remove_file` on it is
            // `IsADirectory`, and the old directory would fail every later open.
            if meta.is_dir() {
                std::fs::remove_dir_all(path).map_err(|e| StoreError::io(path, e))?;
            } else {
                seqsigwit_keep::remove_file_ok(path)?;
            }
        }
        seqsigwit_keep::remove_dir_ok(&legacy)?;
        self.sync_store_dir()
    }

    fn migrate_one_legacy_bin(
        &self,
        path: &std::path::Path,
        height: u32,
    ) -> Result<(), QueryError> {
        let (first, n_tx, hash) = self.block_span_at(height)?;
        let raw = std::fs::read(path).map_err(|e| StoreError::io(path, e))?;
        let rows = seqsigwit_keep::parse_legacy_bin(&raw)?;
        self.write_migrated_rows(height, first, n_tx, hash, rows)
    }

    /// `Ok(false)` when no stored block owns these rows. The directory
    /// sweep then deletes the file. A matched block whose bytes do not
    /// verify still fails open.
    fn migrate_disconnected_legacy_bin(
        &self,
        path: &std::path::Path,
        height: u32,
    ) -> Result<bool, QueryError> {
        let raw = std::fs::read(path).map_err(|e| StoreError::io(path, e))?;
        let rows = seqsigwit_keep::parse_legacy_bin(&raw)?;
        let Some((first, n_tx)) = seqsigwit_keep::legacy_row_span(&rows) else {
            return Ok(false);
        };
        let Some(hash) = self.archived_hash_for_span(first, n_tx)? else {
            return Ok(false);
        };
        self.write_migrated_rows(height, first, n_tx, hash, rows)?;
        Ok(true)
    }

    /// The fence does not name a disconnected height. The header table
    /// still has that block's tx span. Two headers with one span is corrupt.
    fn archived_hash_for_span(&self, first: Fk, n_tx: u32) -> Result<Option<[u8; 32]>, QueryError> {
        let mut found = None;
        let n_headers = self.store.header_count();
        for id in 1..=n_headers {
            let header_fk = Fk(id);
            let Some((span_first, span_n)) = self.store.header_txs.get_range(header_fk)? else {
                continue;
            };
            if span_first != first || span_n != n_tx {
                continue;
            }
            if found.is_some() {
                return Err(StoreError::Corrupt("seqsigwit window miss"));
            }
            found = Some(self.store.get_header(header_fk)?.hash);
        }
        Ok(found)
    }

    fn write_migrated_rows(
        &self,
        height: u32,
        first: Fk,
        n_tx: u32,
        hash: [u8; 32],
        rows: Vec<(u64, Vec<u8>)>,
    ) -> Result<(), QueryError> {
        let first_id = first.get().ok_or(StoreError::InvalidFk)?;
        let payloads = seqsigwit_keep::payloads_in_block_order(first_id, n_tx, rows)?;
        // Clear rows and secret rows parse the same way. Copying either
        // straight into the image leaves the reader to XOR the wrong bytes.
        // The stem is the check while it still names the rows. After the
        // cut, the coinbase txid picks the reading. Two different readings,
        // or no match, refuses the file. The image is secret-encoded.
        let was_secret = self.legacy_payloads_were_secret(first, &payloads)?;
        let encoded = self.reencode_legacy_payloads(first, &payloads, was_secret)?;
        let image = seqsigwit_keep::build_image(&hash, &encoded)?;
        let dest = self.seqsigwit_spill_file(height)?;
        seqsigwit_keep::write_synced(&dest, &image)?;
        Ok(())
    }

    fn legacy_payloads_were_secret(
        &self,
        first: Fk,
        payloads: &[Vec<u8>],
    ) -> Result<bool, QueryError> {
        if payloads.is_empty() {
            return Ok(false);
        }
        if self.store.txs.seqsigwit_loc.count() > 0 {
            return self.legacy_secret_matches_stem(first, payloads);
        }
        self.legacy_secret_matches_txid(first, payloads)
    }

    fn legacy_secret_matches_stem(
        &self,
        first: Fk,
        payloads: &[Vec<u8>],
    ) -> Result<bool, QueryError> {
        let secret = self.store.txs.store_secret();
        let first_id = first.get().ok_or(StoreError::InvalidFk)?;
        let mut was_secret = None;
        for (slot, raw) in payloads.iter().enumerate() {
            let fk = Fk(first_id + slot as u64);
            let stem = self.store.txs.seqsigwit_inputs_from_stem(fk)?;
            let clear = self.try_decode_legacy_row(fk, raw, None)?;
            let hidden = self.try_decode_legacy_row(fk, raw, Some(secret))?;
            // Empty script and witness match both readings. That row does
            // not choose the encoding.
            let row_secret = match (
                clear
                    .as_ref()
                    .is_some_and(|rows| seqsigwit_material_eq(rows, &stem)),
                hidden
                    .as_ref()
                    .is_some_and(|rows| seqsigwit_material_eq(rows, &stem)),
            ) {
                (false, true) => Some(true),
                (true, false) => Some(false),
                (true, true) => None,
                (false, false) => return Err(StoreError::Corrupt("seqsigwit window miss")),
            };
            let Some(row_secret) = row_secret else {
                continue;
            };
            if was_secret.is_some_and(|prev| prev != row_secret) {
                return Err(StoreError::Corrupt("seqsigwit window miss"));
            }
            was_secret = Some(row_secret);
        }
        Ok(was_secret.unwrap_or(false))
    }

    /// The coinbase script is part of the txid. Witness bytes are not, so a
    /// witness-only input matches both readings and does not decide.
    fn legacy_secret_matches_txid(
        &self,
        first: Fk,
        payloads: &[Vec<u8>],
    ) -> Result<bool, QueryError> {
        let secret = self.store.txs.store_secret();
        let clear = self.try_decode_legacy_row(first, &payloads[0], None)?;
        let hidden = self.try_decode_legacy_row(first, &payloads[0], Some(secret))?;
        let clear_ok = match &clear {
            Some(rows) => self.legacy_rows_match_txid(first, rows)?,
            None => false,
        };
        let hidden_ok = match &hidden {
            Some(rows) => self.legacy_rows_match_txid(first, rows)?,
            None => false,
        };
        match (clear_ok, hidden_ok) {
            (true, false) => Ok(false),
            (false, true) => Ok(true),
            (true, true) => match (&clear, &hidden) {
                (Some(left), Some(right)) if seqsigwit_material_eq(left, right) => Ok(false),
                _ => Err(StoreError::Corrupt("seqsigwit window miss")),
            },
            (false, false) => Err(StoreError::Corrupt("seqsigwit window miss")),
        }
    }

    fn legacy_rows_match_txid(&self, fk: Fk, rows: &[InputRecord]) -> Result<bool, QueryError> {
        let (rec, outputs) = self.store.get_tx_meta_and_outputs(fk)?;
        let stored = rec.txid;
        let mut inputs = rows.to_vec();
        self.store.txs.stamp_seqsigwit_prevouts(fk, &mut inputs)?;
        let mut cache = U64Map::default();
        self.fill_input_prev_txids_cached(&mut inputs, &mut cache)?;
        let wire = Self::transaction_from_class_a(rec, outputs, inputs);
        Ok(wire.compute_txid().to_byte_array() == stored)
    }

    fn try_decode_legacy_row(
        &self,
        fk: Fk,
        raw: &[u8],
        secret: Option<&rbitcoin_store::StoreSecret>,
    ) -> Result<Option<Vec<InputRecord>>, QueryError> {
        let tx = self.store.txs.get(fk)?;
        match rbitcoin_store::decode_seqsigwit_secret(raw, tx.input_count, secret) {
            Ok(rows) => Ok(Some(rows)),
            Err(StoreError::Corrupt(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn decode_legacy_row(
        &self,
        fk: Fk,
        raw: &[u8],
        secret: Option<&rbitcoin_store::StoreSecret>,
    ) -> Result<Vec<InputRecord>, QueryError> {
        self.try_decode_legacy_row(fk, raw, secret)?
            .ok_or(StoreError::Corrupt("seqsigwit window miss"))
    }

    fn reencode_legacy_payloads(
        &self,
        first: Fk,
        payloads: &[Vec<u8>],
        was_secret: bool,
    ) -> Result<Vec<Vec<u8>>, QueryError> {
        let secret = self.store.txs.store_secret();
        let decode_secret = was_secret.then_some(secret);
        let first_id = first.get().ok_or(StoreError::InvalidFk)?;
        let mut encoded = Vec::with_capacity(payloads.len());
        for (slot, raw) in payloads.iter().enumerate() {
            let fk = Fk(first_id + slot as u64);
            let clear = self.decode_legacy_row(fk, raw, decode_secret)?;
            let mut enc = Vec::new();
            rbitcoin_store::encode_seqsigwit_with_secret(&clear, &mut enc, Some(secret));
            encoded.push(enc);
        }
        Ok(encoded)
    }

    fn sync_store_dir(&self) -> Result<(), QueryError> {
        let path = self.store.path();
        rbitcoin_store::file::fsync_parent_dir(path).map_err(|e| StoreError::io(path, e))
    }

    fn load_seqsigwit_pins(&self) -> Result<(), QueryError> {
        let path = seqsigwit_keep::pins_path(self.store.path());
        let pins = seqsigwit_keep::load_pins(&path)?;
        *self
            .seqsigwit_pins
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = pins;
        Ok(())
    }

    /// Drop a pin whose height is off the tip or whose hash is not that block.
    /// A header read error fails open.
    fn reconcile_seqsigwit_pins(&self) -> Result<(), QueryError> {
        let mut pins = self
            .seqsigwit_pins
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let tip = self.tip_height().map(|h| h.0);
        let mut stale = Vec::new();
        for (h, hash) in pins.iter() {
            let Some(tip) = tip else {
                stale.push(h);
                continue;
            };
            if h > tip {
                stale.push(h);
                continue;
            }
            // A different block at this height is stale. Any read error fails
            // open: dropping the pin lets the sweep delete the witness file.
            match self.block_hash_at(h) {
                Ok(got) if got == hash => {}
                Ok(_) => stale.push(h),
                Err(e) => return Err(e),
            }
        }
        if stale.is_empty() {
            return Ok(());
        }
        for h in stale {
            pins.remove(h);
        }
        self.write_seqsigwit_pins(&pins)
    }

    /// Pins always. The keep window when the stem is already gone.
    /// No prune height still has that window: the chain is inside the
    /// keep, or tweaks are holding the watermark. A hole fails open.
    fn require_open_seqsigwit_keep(&self) -> Result<(), QueryError> {
        let pins = self
            .seqsigwit_pins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        for (h, hash) in pins.iter() {
            self.require_keep_header(h, hash)?;
        }
        // An empty locator on a datadir that never pruned is not a cut
        // stem. Keep files are the witness only after prune is recorded.
        if !self.prune_seqsigwit() || self.store.txs.seqsigwit_loc.count() > 0 {
            return Ok(());
        }
        let Some(tip) = self.tip_height() else {
            return Ok(());
        };
        let start = self.seqsigwit_keep_lo(tip.0);
        if start > tip.0 {
            return Ok(());
        }
        for h in start..=tip.0 {
            if pins.contains(h) {
                continue;
            }
            let hash = self.block_hash_at(h)?;
            self.require_keep_header(h, hash)?;
        }
        Ok(())
    }

    fn require_keep_header(&self, height: u32, hash: [u8; 32]) -> Result<(), QueryError> {
        let path = self.seqsigwit_spill_file(height)?;
        let Some(header) = seqsigwit_keep::pread_header(&path)? else {
            return Err(StoreError::Corrupt("seqsigwit window miss"));
        };
        if header.hash != hash {
            return Err(StoreError::Corrupt("seqsigwit window miss"));
        }
        let len = std::fs::metadata(&path)
            .map_err(|e| StoreError::io(&path, e))?
            .len();
        if seqsigwit_keep::image_len_of(header.n_tx, header.n_ovf, header.body_len) != Some(len) {
            return Err(StoreError::Corrupt("seqsigwit window miss"));
        }
        Ok(())
    }

    fn write_seqsigwit_pins(&self, pins: &seqsigwit_keep::PinSet) -> Result<(), QueryError> {
        let path = seqsigwit_keep::pins_path(self.store.path());
        let bytes = seqsigwit_keep::encode_pins(pins);
        // The rename can land and the directory sync can still fail. The
        // flag stays set on that error so the next flush writes the live map.
        self.seqsigwit_pins_dirty
            .store(true, AtomicOrdering::Release);
        rbitcoin_store::file::write_synced_tmp_rename(&path, &bytes)?;
        self.seqsigwit_pins_dirty
            .store(false, AtomicOrdering::Release);
        Ok(())
    }

    /// The live map no longer lists `height`. A disconnect whose shrink
    /// returned Ok writes the sidecar after the rest of that disconnect.
    /// A shrink that moves the tip and then fails returns before that write
    /// and leaves the dirty flag set. Any later successful
    /// `write_seqsigwit_pins` clears the flag from a map built off the live
    /// set: shutdown, the open sweep, open reconcile, a prune unlink, or a
    /// later publish or unpin.
    fn forget_disconnected_seqsigwit_pin(&self, height: u32) {
        let mut pins = self.pins_lock();
        if !pins.contains(height) {
            return;
        }
        pins.remove(height);
        self.seqsigwit_pins_dirty
            .store(true, AtomicOrdering::Release);
    }

    fn persist_dirty_seqsigwit_pins(&self) -> Result<(), QueryError> {
        if !self.seqsigwit_pins_dirty.load(AtomicOrdering::Acquire) {
            return Ok(());
        }
        let pins = self.pins_lock();
        self.write_seqsigwit_pins(&pins)
    }

    fn pins_lock(&self) -> std::sync::MutexGuard<'_, seqsigwit_keep::PinSet> {
        self.seqsigwit_pins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    #[doc(hidden)]
    pub fn seqsigwit_pin_contains(&self, height: u32) -> bool {
        self.pins_lock().contains(height)
    }

    pub(crate) fn seqsigwit_pins_cover(&self, lo: u32, hi: u32) -> bool {
        self.pins_lock().covers_inclusive(lo, hi)
    }

    #[doc(hidden)]
    pub fn seqsigwit_pin_count(&self) -> u64 {
        self.pins_lock().len()
    }

    /// Block hashes in height order.
    #[doc(hidden)]
    pub fn seqsigwit_pin_hashes(&self) -> Vec<[u8; 32]> {
        self.pins_lock().hashes_by_height()
    }

    #[doc(hidden)]
    pub fn seqsigwit_pin_height_of(&self, hash: &[u8; 32]) -> Option<u32> {
        self.pins_lock().height_of(hash)
    }

    /// The keep file is already durable and its header names `hash`. The
    /// sidecar is rewritten, then the RAM map. The same hash is a no-op.
    #[doc(hidden)]
    pub fn publish_seqsigwit_pin(&self, height: u32, hash: [u8; 32]) -> Result<(), QueryError> {
        self.publish_seqsigwit_pin_at(height, hash, None)
    }

    /// `height` was not unpinned since its unpin epoch was `epoch`.
    fn require_unpin_epoch(&self, height: u32, epoch: u64) -> Result<(), QueryError> {
        if self.seqsigwit_unpin_epoch(height) == epoch {
            Ok(())
        } else {
            Err(RESTORE_UNPINNED)
        }
    }

    /// [`Self::publish_seqsigwit_pin`]. With `epoch`, the height's unpin
    /// epoch must still be that value, checked under the pin map that an
    /// unpin advances it under: a restore asked before an unpin of the
    /// height does not pin it again.
    fn publish_seqsigwit_pin_at(
        &self,
        height: u32,
        hash: [u8; 32],
        epoch: Option<u64>,
    ) -> Result<(), QueryError> {
        let confirmed = self.block_hash_at(height)?;
        if confirmed != hash {
            return Err(StoreError::Corrupt("seqsigwit window miss"));
        }
        self.require_keep_header(height, hash)?;
        let mut pins = self.pins_lock();
        if pins.hash_of(height) == Some(hash) {
            return Ok(());
        }
        if let Some(e) = epoch {
            self.require_unpin_epoch(height, e)?;
        }
        let mut next = pins.clone();
        next.insert(height, hash);
        self.write_seqsigwit_pins(&next)?;
        *pins = next;
        Ok(())
    }

    /// The prune advance was allowed because this height is pinned and the
    /// tweak index has not sealed it. Unpinning would delete that witness.
    fn unpin_strands_tweak_index(&self, height: u32) -> Result<bool, QueryError> {
        if !self.sptweaks_enabled() {
            return Ok(false);
        }
        let Some(ph) = self.pruneheight() else {
            return Ok(false);
        };
        if height > ph.0 {
            return Ok(false);
        }
        let next = self.tweak_watermark(self.sptweaks_origin())?;
        Ok(height >= next)
    }

    /// `height`'s unpin epoch: 0 until its first unpin, then a value from
    /// one clock shared by all heights, set by each unpin that removes the
    /// height's pin. A `getblockfrompeer` restore records it at admission
    /// and is refused once it has moved.
    #[doc(hidden)]
    pub fn seqsigwit_unpin_epoch(&self, height: u32) -> u64 {
        self.seqsigwit_unpin_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&height)
            .copied()
            .unwrap_or(0)
    }

    /// Start a new unpin epoch for `height`. [`Self::unpin_seqsigwit_pin`]
    /// calls it under the pin map, just before the pin leaves RAM, and only
    /// when the pin is removed.
    #[doc(hidden)]
    pub fn note_seqsigwit_unpinned(&self, height: u32) {
        let mut g = self
            .seqsigwit_unpin_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let next = self
            .seqsigwit_unpin_clock
            .fetch_add(1, AtomicOrdering::AcqRel)
            + 1;
        g.insert(height, next);
    }

    /// [`Self::unpin_seqsigwit_pin`] for whatever block `height` is pinned to.
    #[doc(hidden)]
    pub fn unpin_seqsigwit_height(&self, height: u32) -> Result<bool, QueryError> {
        self.unpin_seqsigwit_pin(height, None)
    }

    /// Sidecar first. A below-window file is deleted after that write. A
    /// failed delete puts the pin back. This holds the pin map until both
    /// finish, so another thread cannot observe the pin after the file is
    /// gone.
    ///
    /// `expect` is the block the caller named. When `height` is pinned to
    /// another block by the time this runs (a reorg replaced the pin, and
    /// `getblockfrompeer` pinned the new block), nothing is removed and the
    /// answer is `false`.
    ///
    /// A removal starts a new unpin epoch for `height`
    /// ([`Self::note_seqsigwit_unpinned`]) before the pin leaves RAM, so any
    /// thread that sees the height unpinned also sees the new epoch. A call
    /// that removes nothing, or fails, leaves the epoch alone.
    #[doc(hidden)]
    pub fn unpin_seqsigwit_pin(
        &self,
        height: u32,
        expect: Option<[u8; 32]>,
    ) -> Result<bool, QueryError> {
        let pinned = self.pins_lock().hash_of(height);
        if pinned.is_none() || expect.is_some_and(|e| pinned != Some(e)) {
            return Ok(false);
        }
        if self.unpin_strands_tweak_index(height)? {
            return Err(StoreError::Layout(
                "unpin would drop witness the silent payment tweak index has not sealed".into(),
            ));
        }
        let mut pins = self.pins_lock();
        let Some(hash) = pins.hash_of(height) else {
            return Ok(false);
        };
        if expect.is_some_and(|e| e != hash) {
            return Ok(false);
        }
        let mut next = pins.clone();
        next.remove(height);
        self.write_seqsigwit_pins(&next)?;
        if self.pruneheight().is_some_and(|ph| height <= ph.0) {
            if let Err(e) = self.unlink_spill_height(height) {
                let mut rolled = next.clone();
                rolled.insert(height, hash);
                // The first write already dropped the pin. RAM still has it.
                // A failed rollback has to be repaired from that map.
                if let Err(write_err) = self.write_seqsigwit_pins(&rolled) {
                    self.seqsigwit_pins_dirty
                        .store(true, AtomicOrdering::Release);
                    rbitcoin_log::warn!(
                        "seqsigwit: unpin rollback at height {height} failed ({write_err}); the sidecar is rewritten on the next flush"
                    );
                }
                return Err(e);
            }
        }
        self.note_seqsigwit_unpinned(height);
        *pins = next;
        Ok(true)
    }

    #[doc(hidden)]
    pub fn confirm_write_attached(&self) -> bool {
        self.confirm_write_sender().is_some()
    }

    fn confirm_write_sender(&self) -> Option<std::sync::mpsc::SyncSender<crate::ConfirmWriteMsg>> {
        self.confirm_write
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// IBD applies this on the confirm-write thread. With no channel the
    /// caller is not on that thread, so this does not publish. Tip mode
    /// runs [`Self::publish_seqsigwit_pin`] on the tip-accept thread.
    #[doc(hidden)]
    pub fn request_seqsigwit_pin(&self, height: u32, hash: [u8; 32]) -> Result<(), QueryError> {
        let Some(tx) = self.confirm_write_sender() else {
            return Err(StoreError::Cancelled("confirm write stopped"));
        };
        let (reply_tx, reply_rx) = std::sync::mpsc::channel();
        tx.send(crate::ConfirmWriteMsg::Pin {
            height,
            hash,
            reply: reply_tx,
        })
        .map_err(|_| StoreError::Cancelled("confirm write stopped"))?;
        reply_rx
            .recv()
            .map_err(|_| StoreError::Cancelled("confirm write stopped"))?
    }

    /// IBD sends this on the confirm-write channel. With no channel the
    /// caller is not on that thread, so this does not unpin. Tip mode runs
    /// [`Self::unpin_seqsigwit_pin`] on the tip-accept thread. `expect` is as
    /// there: the hash travels with the height, so the writer checks it.
    #[doc(hidden)]
    pub fn request_seqsigwit_unpin(
        &self,
        height: u32,
        expect: Option<[u8; 32]>,
    ) -> Result<bool, QueryError> {
        let Some(tx) = self.confirm_write_sender() else {
            return Err(StoreError::Cancelled("confirm write stopped"));
        };
        let (reply_tx, reply_rx) = std::sync::mpsc::channel();
        tx.send(crate::ConfirmWriteMsg::Unpin {
            height,
            expect,
            reply: reply_tx,
        })
        .map_err(|_| StoreError::Cancelled("confirm write stopped"))?;
        reply_rx
            .recv()
            .map_err(|_| StoreError::Cancelled("confirm write stopped"))?
    }

    /// `getblockfrompeer` restore of one pruned best-chain height: `block` is
    /// the fetched body. It is checked against Class A (block hash, merkle
    /// root, and each transaction's txid, input and output counts, and
    /// outputs) and against BIP141 at `height` under `params` (no witness
    /// before segwit; any witness, or a commitment, needs a valid commitment
    /// with a 32-byte nonce), then its scriptSig and witness are
    /// written as `{height}.ssw`, `seqsigwit.keep/` is synced, and the pin is
    /// published. Nothing else moves: no confirm, no reconnect, no tip,
    /// spentness, or `pruneheight` change. A mismatch is
    /// [`StoreError::Rejected`] and writes nothing. So is a restore whose
    /// `epoch`, the height's unpin epoch when its request was admitted, is
    /// no longer current: an unpin of the height since then means the
    /// operator removed what this request asked for. An existing pin for
    /// this hash is a no-op. Runs where pins are published: the tip-accept
    /// thread, or the confirm-write thread through
    /// [`Self::request_seqsigwit_restore`].
    #[doc(hidden)]
    pub fn restore_seqsigwit_height(
        &self,
        params: &rbitcoin_consensus::ChainParams,
        height: u32,
        epoch: u64,
        block: &Block,
    ) -> Result<(), QueryError> {
        // Checked before the file is written, and again under the pin map
        // at the publish below.
        self.require_restorable(height, epoch)?;
        let (first, n_tx, hash) = self.block_span_at(height)?;
        if block.block_hash().to_byte_array() != hash {
            return Err(RESTORE_MISMATCH);
        }
        if self.pins_lock().hash_of(height) == Some(hash) {
            return Ok(());
        }
        if !block.check_merkle_root()
            || !restore_witness_committed(params, height, block)
            || block.txdata.len() != n_tx as usize
        {
            return Err(RESTORE_MISMATCH);
        }
        let first = first.get().ok_or(StoreError::InvalidFk)?;
        let mut rows: Vec<(Fk, Vec<InputRecord>)> = Vec::with_capacity(block.txdata.len());
        for (i, tx) in block.txdata.iter().enumerate() {
            let fk = Fk::new(first + i as u64).ok_or(StoreError::InvalidFk)?;
            rows.push((fk, self.restore_tx_inputs(fk, tx)?));
        }
        let refs: Vec<(Fk, &[InputRecord])> =
            rows.iter().map(|(fk, ins)| (*fk, ins.as_slice())).collect();
        // Not in the tip-seal pending list: the sync below makes the file
        // durable, and an unpin may delete it before the next seal.
        self.write_retained_file(Height(height), hash, &refs)?;
        self.sync_spill_dir()?;
        self.publish_seqsigwit_pin_at(height, hash, Some(epoch))
    }

    /// [`Self::restore_seqsigwit_height`] at `height` with the request's
    /// unpin `epoch`: the height is below the keep window, and was not
    /// unpinned since the request was admitted.
    fn require_restorable(&self, height: u32, epoch: u64) -> Result<(), QueryError> {
        if !self.prune_seqsigwit() || self.pruneheight().is_none_or(|ph| height > ph.0) {
            return Err(StoreError::Rejected(
                "seqsigwit restore: height is not below the keep window",
            ));
        }
        self.require_unpin_epoch(height, epoch)
    }

    /// One fetched transaction for [`Self::restore_seqsigwit_height`]: its
    /// txid, input and output counts, and outputs must match row `fk`. Its
    /// inputs, with their scriptSig and witness, are returned for the keep
    /// file.
    fn restore_tx_inputs(&self, fk: Fk, tx: &Transaction) -> Result<Vec<InputRecord>, QueryError> {
        let rec = self.get_tx(fk)?;
        if rec.txid != tx.compute_txid().to_byte_array()
            || rec.input_count as usize != tx.input.len()
            || rec.output_count as usize != tx.output.len()
        {
            return Err(RESTORE_MISMATCH);
        }
        let vouts: Vec<u32> = (0..rec.output_count).collect();
        let outs = self.store.get_tx_outputs_at(fk, &vouts)?;
        let same_out = |((_, o), w): (&(u32, rbitcoin_store::OutputRecord), &TxOut)| {
            o.value == w.value.to_sat() && o.script == w.script_pubkey.as_bytes()
        };
        if outs.len() != tx.output.len() || !outs.iter().zip(&tx.output).all(same_out) {
            return Err(RESTORE_MISMATCH);
        }
        let edges = self
            .store
            .input_edges(fk)?
            .ok_or(StoreError::Corrupt("seqsigwit restore: unstamped inputs"))?;
        if edges.len() != tx.input.len() {
            return Err(RESTORE_MISMATCH);
        }
        tx.input
            .iter()
            .zip(&edges)
            .map(|(inp, e)| restore_input(inp, e))
            .collect()
    }

    /// The header `hash` has a Class A body: on the active chain or archived.
    #[doc(hidden)]
    pub fn has_class_a_body(&self, hash: &[u8; 32]) -> Result<bool, QueryError> {
        let Some((header_fk, rec)) = self.get_header_by_hash(hash)? else {
            return Ok(false);
        };
        if rec.hash != *hash {
            return Ok(false);
        }
        Ok(self.store.header_txs.get_range(header_fk)?.is_some())
    }

    /// True when `hash` has an archived Class A body whose `seqsigwit` rows
    /// have not been pruned (matches `reconstruct_archived_block` availability
    /// without decoding transactions).
    #[doc(hidden)]
    pub fn has_reconstructable_archived_body(&self, hash: &[u8; 32]) -> Result<bool, QueryError> {
        let Some((header_fk, rec)) = self.get_header_by_hash(hash)? else {
            return Ok(false);
        };
        if rec.hash != *hash {
            return Ok(false);
        }
        if let Some(h) = self.height_of_hash(hash)? {
            if self.store.confirmed.get(h)? == Some(header_fk)
                && self.require_seqsigwit_at(h).is_err()
            {
                return Ok(false);
            }
        }
        let Some((first_fk, count)) = self.store.header_txs.get_range(header_fk)? else {
            return Ok(false);
        };
        if count == 0 {
            return Ok(false);
        }
        if !self.seqsigwit_available(first_fk)? {
            return Ok(false);
        }
        if self.prune_seqsigwit() && self.store.prune_seqsigwit_mode() {
            return self.pruned_seqsigwit_kept_for(first_fk, hash);
        }
        Ok(true)
    }

    fn pruned_seqsigwit_kept_for(&self, first_fk: Fk, hash: &[u8; 32]) -> Result<bool, QueryError> {
        if self.seqsigwit_ram_inputs(first_fk).is_some() {
            return Ok(true);
        }
        let Some(height) = self.store.tx_height_get(first_fk)? else {
            return Ok(false);
        };
        if !self.retained_for_height(height)? {
            return Ok(false);
        }
        let (_first, _n_tx, keep_hash) = self.block_span_at(height)?;
        Ok(keep_hash == *hash)
    }

    /// IBD sends a restore on the confirm-write channel. With no channel the
    /// caller is not on that thread, so this does not restore. Tip mode runs
    /// [`Self::restore_seqsigwit_height`] on the tip-accept thread.
    #[doc(hidden)]
    pub fn request_seqsigwit_restore(
        &self,
        params: Arc<rbitcoin_consensus::ChainParams>,
        height: u32,
        epoch: u64,
        block: Arc<Block>,
    ) -> Result<(), QueryError> {
        let Some(tx) = self.confirm_write_sender() else {
            return Err(StoreError::Cancelled("confirm write stopped"));
        };
        let (reply_tx, reply_rx) = std::sync::mpsc::channel();
        tx.send(crate::ConfirmWriteMsg::Restore {
            params,
            height,
            epoch,
            block,
            reply: reply_tx,
        })
        .map_err(|_| StoreError::Cancelled("confirm write stopped"))?;
        reply_rx
            .recv()
            .map_err(|_| StoreError::Cancelled("confirm write stopped"))?
    }

    #[doc(hidden)]
    pub fn persist_pruneheight(&self, v: u32) -> Result<(), QueryError> {
        let path = self.store.path().join("seqsigwit.prune");
        // The stem cut and the spill unlink both throw away witness. The
        // sidecar has to be durable before either one, or a crash reopens
        // the chain with no prune mode and a locator that no longer covers.
        rbitcoin_store::file::write_synced_tmp_rename(&path, &v.to_le_bytes())?;
        Ok(())
    }

    #[doc(hidden)]
    pub fn persist_pruneheight_clear(&self) -> Result<(), QueryError> {
        let path = self.store.path().join("seqsigwit.prune");
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(StoreError::io(&path, e)),
        }
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                rbitcoin_store::file::fsync_parent_dir(parent)
                    .map_err(|e| StoreError::io(parent, e))?;
            }
        }
        Ok(())
    }

    /// Floor and default disk keep, and the decoded RAM-window height cap.
    pub const SEQSIGWIT_KEEP_HEIGHTS: u32 = 288;
    /// CLI warns above this many heights and still accepts the value.
    pub const SEQSIGWIT_KEEP_HEIGHTS_WARN: u32 = 20160;

    pub fn seqsigwit_keep_heights(&self) -> u32 {
        self.seqsigwit_keep_heights
            .load(AtomicOrdering::Acquire)
            .max(Self::SEQSIGWIT_KEEP_HEIGHTS)
    }

    pub fn set_seqsigwit_keep_heights(&self, n: u32) -> Result<(), QueryError> {
        if n < Self::SEQSIGWIT_KEEP_HEIGHTS {
            return Err(StoreError::Layout(format!(
                "prune-seqsigwit keep heights {n} is below {}",
                Self::SEQSIGWIT_KEEP_HEIGHTS
            )));
        }
        self.seqsigwit_keep_heights
            .store(n, AtomicOrdering::Release);
        Ok(())
    }

    pub fn apply_prune_seqsigwit_tip(&self) -> Result<(), QueryError> {
        self.prune_seqsigwit_below(self.tip_height())
    }

    /// Keep the last [`Self::seqsigwit_keep_heights`] heights at or below `tip`.
    /// A larger depth does not lower a watermark that already dropped witness.
    pub fn prune_seqsigwit_below(&self, tip: Option<Height>) -> Result<(), QueryError> {
        if !self.prune_seqsigwit() {
            return Ok(());
        }
        let Some(tip) = tip else {
            return Ok(());
        };
        let keep = self.seqsigwit_keep_heights();
        // Tip `keep - 1` is heights 0..=keep-1: the whole window, nothing dropped.
        // Tip `keep` drops height 0 and the watermark is 0.
        if tip.0 < keep {
            return Ok(());
        }
        let next = tip.0 - keep;
        // A shorter fork must not ask for a spill that was already deleted.
        // Once a height is dropped it stays dropped.
        if self.pruneheight().is_some_and(|ph| next < ph.0) {
            return Ok(());
        }
        self.set_pruneheight(Some(Height(next)))
    }

    /// `false` when this create's connected height is at/below [`Self::pruneheight`]
    /// and that height is not pinned. An unpruned chain does not read the fence.
    pub fn seqsigwit_available(&self, fk: Fk) -> Result<bool, QueryError> {
        let Some(ph) = self.pruneheight() else {
            return Ok(true);
        };
        let Some(h) = self.store.tx_height_get(fk)? else {
            return Ok(true);
        };
        if h > ph.0 {
            return Ok(true);
        }
        Ok(self.seqsigwit_pin_contains(h))
    }

    #[doc(hidden)]
    pub fn require_seqsigwit_at(&self, height: Height) -> Result<(), QueryError> {
        if self.pruneheight().is_some_and(|ph| height.0 <= ph.0)
            && !self.seqsigwit_pin_contains(height.0)
        {
            return Err(StoreError::Pruned { height: height.0 });
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn require_seqsigwit_fk(&self, fk: Fk) -> Result<(), QueryError> {
        if self.seqsigwit_available(fk)? {
            return Ok(());
        }
        let height = self.store.tx_height_get(fk)?.unwrap_or(0);
        Err(StoreError::Pruned { height })
    }

    #[doc(hidden)]
    pub fn drop_seqsigwit_ram_height(&self, height: u32) {
        let mut g = self.seqsigwit_ram_window.lock().unwrap();
        let Some(old_fks) = g.by_height.remove(&height) else {
            return;
        };
        for fk in old_fks {
            let Some(id) = fk.get() else {
                continue;
            };
            let Some(old) = g.by_fk.remove(&id) else {
                continue;
            };
            let n = old.iter().map(|i| i.encoded_len() as u64).sum();
            g.bytes = g.bytes.saturating_sub(n);
        }
    }

    pub fn clear_seqsigwit_ram_window(&self) {
        *self.seqsigwit_ram_window.lock().unwrap() = SeqSigWitRamWindow::default();
        self.seqsigwit_append_cache.lock().unwrap().clear();
    }

    #[cfg(debug_assertions)]
    pub fn seqsigwit_ram_window_stats(&self) -> (usize, usize, u64, u64) {
        let g = self.seqsigwit_ram_window.lock().unwrap();
        (g.by_height.len(), g.by_fk.len(), g.bytes, g.evictions)
    }

    pub fn seqsigwit_ram_inputs(&self, fk: Fk) -> Option<Vec<InputRecord>> {
        let id = fk.get()?;
        self.seqsigwit_ram_window
            .lock()
            .unwrap()
            .by_fk
            .get(&id)
            .cloned()
    }

    #[doc(hidden)]
    pub fn seqsigwit_spill_dir(&self) -> std::path::PathBuf {
        seqsigwit_keep::keep_dir(self.store.path())
    }

    #[doc(hidden)]
    pub fn seqsigwit_spill_file(&self, height: u32) -> Result<std::path::PathBuf, QueryError> {
        seqsigwit_keep::keep_file(self.store.path(), height)
    }

    #[doc(hidden)]
    pub fn persist_seqsigwit_spill_height(
        &self,
        height: Height,
        rows: &[(Fk, &[InputRecord])],
    ) -> Result<(), QueryError> {
        let hash = self.block_hash_at(height.0)?;
        self.write_retained_height(height, hash, rows)?;
        self.sync_spill_dir()
    }

    /// One `{height}.ssw`, synced, and listed for the next tip seal's check.
    /// The caller fsyncs `seqsigwit.keep` after the batch.
    fn write_retained_height(
        &self,
        height: Height,
        block_hash: [u8; 32],
        rows: &[(Fk, &[InputRecord])],
    ) -> Result<(), QueryError> {
        self.write_retained_file(height, block_hash, rows)?;
        self.keep_pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(height.0);
        Ok(())
    }

    /// [`Self::write_retained_height`] without the pending-list entry.
    fn write_retained_file(
        &self,
        height: Height,
        block_hash: [u8; 32],
        rows: &[(Fk, &[InputRecord])],
    ) -> Result<(), QueryError> {
        let dir = self.seqsigwit_spill_dir();
        let created = !dir.is_dir();
        std::fs::create_dir_all(&dir).map_err(|e| StoreError::io(&dir, e))?;
        if created {
            self.seqsigwit_window_dir_fresh
                .store(true, AtomicOrdering::Release);
        }
        let mut payloads = Vec::with_capacity(rows.len());
        let mut prev: Option<u64> = None;
        for (fk, ins) in rows {
            let id = fk.get().ok_or(StoreError::InvalidFk)?;
            if let Some(prev) = prev {
                if id != prev + 1 {
                    return Err(StoreError::Corrupt("seqsigwit window miss"));
                }
            }
            prev = Some(id);
            let mut enc = Vec::new();
            rbitcoin_store::encode_seqsigwit_with_secret(
                ins,
                &mut enc,
                Some(self.store.txs.store_secret()),
            );
            payloads.push(enc);
        }
        let image = seqsigwit_keep::build_image(&block_hash, &payloads)?;
        let path = self.seqsigwit_spill_file(height.0)?;
        seqsigwit_keep::write_synced(&path, &image)?;
        note_keep_write();
        Ok(())
    }

    fn retained_for_height(&self, height: u32) -> Result<bool, QueryError> {
        if self.pruneheight().is_none_or(|ph| height > ph.0) {
            return Ok(true);
        }
        Ok(self.seqsigwit_pin_contains(height))
    }

    #[doc(hidden)]
    pub fn seqsigwit_spill_inputs_with_count(
        &self,
        fk: Fk,
        input_count: u32,
    ) -> Result<Option<Vec<InputRecord>>, QueryError> {
        if !self.prune_seqsigwit() {
            return Ok(None);
        }
        // `set_pruneheight` records the watermark and leaves `seqsigwit.body`.
        // The keep file is this reader only after that stem is cut.
        if !self.store.prune_seqsigwit_mode() {
            return Ok(None);
        }
        let Some(height) = self.store.tx_height_get(fk)? else {
            return Ok(None);
        };
        if !self.retained_for_height(height)? {
            return Ok(None);
        }
        note_seqsigwit_spill_read_hook(self);
        let (first, n_tx, hash) = self.block_span_at(height)?;
        if let Some(ins) = self.read_keep_slot(height, &hash, first, n_tx, fk, input_count)? {
            return Ok(Some(ins));
        }
        // Unpin can unlink between the retention check and this open.
        // A height this process still retains, with no file, is damage.
        if self.retained_for_height(height)? {
            return Err(StoreError::Corrupt("seqsigwit window miss"));
        }
        Ok(None)
    }

    fn block_hash_at(&self, height: u32) -> Result<[u8; 32], QueryError> {
        self.header_at_height(Height(height))?
            .map(|(_, rec)| rec.hash)
            .ok_or(StoreError::Corrupt("seqsigwit window miss"))
    }

    fn block_span_at(&self, height: u32) -> Result<(Fk, u32, [u8; 32]), QueryError> {
        let (header_fk, rec) = self
            .header_at_height(Height(height))?
            .ok_or(StoreError::Corrupt("seqsigwit window miss"))?;
        let (first, n) = self
            .store
            .header_txs
            .get_range(header_fk)?
            .ok_or(StoreError::Corrupt("seqsigwit window miss"))?;
        Ok((first, n, rec.hash))
    }

    /// Wanted txs in one retained file. One open, coalesced body spans.
    #[doc(hidden)]
    pub fn read_spill_rows(
        &self,
        height: u32,
        wants: &[(Fk, u32)],
    ) -> Result<std::collections::HashMap<Fk, Vec<InputRecord>>, QueryError> {
        let mut out = std::collections::HashMap::new();
        if wants.is_empty() || !self.retained_for_height(height)? {
            return Ok(out);
        }
        note_seqsigwit_spill_read_hook(self);
        let (first, n_tx, hash) = self.block_span_at(height)?;
        let mut slots = Vec::with_capacity(wants.len());
        for (fk, n_in) in wants {
            slots.push((seqsigwit_keep::fk_slot(first, *fk)?, *n_in));
        }
        let path = self.seqsigwit_spill_file(height)?;
        note_spill_file_read();
        note_keep_read();
        let Some(decoded) = seqsigwit_keep::read_slots(
            &path,
            &hash,
            n_tx,
            &slots,
            Some(self.store.txs.store_secret()),
        )?
        else {
            if self.retained_for_height(height)? {
                return Err(StoreError::Corrupt("seqsigwit window miss"));
            }
            return Ok(out);
        };
        for ((fk, _), ins) in wants.iter().zip(decoded) {
            let mut ins = ins;
            self.store.stamp_input_prevouts(*fk, &mut ins)?;
            out.insert(*fk, ins);
        }
        Ok(out)
    }

    /// One tx in the keep file. `first` and `n_tx` are the header this read
    /// is sealing or serving. The file header has to name `block_hash`.
    fn read_keep_slot(
        &self,
        height: u32,
        block_hash: &[u8; 32],
        first: Fk,
        n_tx: u32,
        fk: Fk,
        input_count: u32,
    ) -> Result<Option<Vec<InputRecord>>, QueryError> {
        let slot = seqsigwit_keep::fk_slot(first, fk)?;
        let path = self.seqsigwit_spill_file(height)?;
        note_spill_file_read();
        note_keep_read();
        let Some(mut decoded) = seqsigwit_keep::read_slots(
            &path,
            block_hash,
            n_tx,
            &[(slot, input_count)],
            Some(self.store.txs.store_secret()),
        )?
        else {
            return Ok(None);
        };
        let mut ins = decoded.pop().unwrap_or_default();
        self.store.stamp_input_prevouts(fk, &mut ins)?;
        Ok(Some(ins))
    }

    pub fn seqsigwit_cached_inputs(
        &self,
        fk: Fk,
        input_count: u32,
    ) -> Result<Option<Vec<InputRecord>>, QueryError> {
        if let Some(ins) = self.seqsigwit_ram_inputs(fk) {
            return Ok(Some(ins));
        }
        self.seqsigwit_spill_inputs_with_count(fk, input_count)
    }

    pub fn note_appended_seqsigwit_inputs(&self, fks: &[Fk], ins: Vec<Vec<InputRecord>>) {
        let mut cache = self.seqsigwit_append_cache.lock().unwrap();
        for (fk, inputs) in fks.iter().zip(ins) {
            if let Some(id) = fk.get() {
                cache.insert(id, inputs);
            }
        }
    }

    /// The height file holds every tx in this header. RAM does not count:
    /// shutdown can drop it, and the tip must not outlive the file.
    /// A height at or below the prune height is covered: its witness was
    /// dropped on purpose, and confirming it again must stay a no-op.
    pub(crate) fn pruned_spill_covers(&self, header_fk: Fk) -> Result<bool, QueryError> {
        if !self.prune_seqsigwit() {
            return Ok(true);
        }
        let Some(tx_fks) = self.store.header_txs.get_list(header_fk)? else {
            return Ok(false);
        };
        if tx_fks.is_empty() {
            return Ok(false);
        }
        if let Some(ph) = self.pruneheight() {
            if self
                .store
                .tx_height_get(tx_fks[0])?
                .is_some_and(|h| h <= ph.0)
            {
                return Ok(true);
            }
        }
        let Some(height) = self.store.tx_height_get(tx_fks[0])? else {
            return Ok(false);
        };
        let path = self.seqsigwit_spill_file(height)?;
        note_keep_read();
        let Some(header) = seqsigwit_keep::pread_header(&path)? else {
            return Ok(false);
        };
        let hash = self.store.get_header(header_fk)?.hash;
        if header.hash != hash {
            return Ok(false);
        }
        if header.n_tx != tx_fks.len() as u32 {
            return Err(StoreError::Corrupt("seqsigwit window miss"));
        }
        let len = std::fs::metadata(&path)
            .map_err(|e| StoreError::io(&path, e))?
            .len();
        // A torn image is not a cover. Rewriting it would hide the tear.
        if seqsigwit_keep::image_len_of(header.n_tx, header.n_ovf, header.body_len) != Some(len) {
            return Err(StoreError::Corrupt("seqsigwit window miss"));
        }
        Ok(true)
    }

    pub fn note_seqsigwit_ram_for_confirmed(
        &self,
        height: Height,
        tx_fks: &[Fk],
    ) -> Result<(), QueryError> {
        let hash = self.block_hash_at(height.0)?;
        self.note_seqsigwit_ram_at(height, hash, tx_fks)
    }

    fn note_seqsigwit_ram_at(
        &self,
        height: Height,
        block_hash: [u8; 32],
        tx_fks: &[Fk],
    ) -> Result<(), QueryError> {
        if !self.prune_seqsigwit() || tx_fks.is_empty() {
            return Ok(());
        }
        let threshold = self.seqsigwit_ram_threshold_bytes();
        let mut staged: Vec<(Fk, Vec<InputRecord>, u64)> = Vec::with_capacity(tx_fks.len());
        // Ids taken from the append cache. A failed spill puts these rows back
        // so the retry still has the witness. Rows loaded from the store stay out.
        let mut from_cache: Vec<u64> = Vec::new();
        let built = (|| -> Result<(), QueryError> {
            let mut appended = self.seqsigwit_append_cache.lock().unwrap();
            for &fk in tx_fks {
                let ins = if let Some(id) = fk.get() {
                    if let Some(v) = appended.remove(&id) {
                        from_cache.push(id);
                        v
                    } else {
                        self.inputs_for_seal(height, block_hash, fk)?
                    }
                } else {
                    self.inputs_for_seal(height, block_hash, fk)?
                };
                let bytes = ins.iter().map(|i| i.encoded_len() as u64).sum();
                staged.push((fk, ins, bytes));
            }
            drop(appended);
            self.drop_seqsigwit_ram_height(height.0);
            let spill_rows: Vec<(Fk, &[InputRecord])> = staged
                .iter()
                .map(|(fk, ins, _)| (*fk, ins.as_slice()))
                .collect();
            self.write_retained_height(height, block_hash, &spill_rows)?;
            Ok(())
        })();
        if let Err(e) = built {
            if !from_cache.is_empty() {
                let mut cache = self.seqsigwit_append_cache.lock().unwrap();
                for (fk, ins, _) in staged {
                    let Some(id) = fk.get() else {
                        continue;
                    };
                    if from_cache.contains(&id) {
                        cache.entry(id).or_insert(ins);
                    }
                }
            }
            return Err(e);
        }
        // A below-window pin is disk only. The decoded cache stays the last
        // 288 heights, and it does not grow to hold an older pin.
        if threshold == 0 || self.pruneheight().is_some_and(|ph| height.0 <= ph.0) {
            return Ok(());
        }
        let mut g = self.seqsigwit_ram_window.lock().unwrap();
        let mut at_height: Vec<Fk> = Vec::with_capacity(staged.len());
        for (fk, ins, bytes) in staged {
            if let Some(id) = fk.get() {
                if let Some(old) = g.by_fk.insert(id, ins) {
                    g.bytes = g
                        .bytes
                        .saturating_sub(old.iter().map(|i| i.encoded_len() as u64).sum::<u64>());
                }
                g.bytes = g.bytes.saturating_add(bytes);
                at_height.push(fk);
            }
        }
        g.by_height.insert(height.0, at_height);
        while g.by_height.len() > Self::SEQSIGWIT_KEEP_HEIGHTS as usize || g.bytes > threshold {
            let Some((&old_h, old_fks)) = g.by_height.first_key_value() else {
                break;
            };
            let old_fks = old_fks.clone();
            g.by_height.remove(&old_h);
            for fk in old_fks {
                if let Some(id) = fk.get() {
                    if let Some(old) = g.by_fk.remove(&id) {
                        g.bytes = g.bytes.saturating_sub(
                            old.iter().map(|i| i.encoded_len() as u64).sum::<u64>(),
                        );
                        g.evictions = g.evictions.saturating_add(1);
                    }
                }
            }
        }
        Ok(())
    }

    /// Witness for a height being sealed. `block_hash` is the block being
    /// sealed. The first confirm reads the append cache. A kept height with
    /// no retained row is corrupt. The stem is read only when this height is
    /// not kept and prune mode is off. The fence is extended after this
    /// seal, so a retry reads the keep file through the header named by
    /// `block_hash`, not through the fence.
    fn inputs_for_seal(
        &self,
        height: Height,
        block_hash: [u8; 32],
        fk: Fk,
    ) -> Result<Vec<InputRecord>, QueryError> {
        let tx = self.get_tx(fk)?;
        let kept = self.pruneheight().is_none_or(|ph| height.0 > ph.0)
            || self.seqsigwit_pin_contains(height.0);
        if kept {
            let (header_fk, _) = self
                .get_header_by_hash(&block_hash)?
                .ok_or(StoreError::Corrupt("seqsigwit window miss"))?;
            let (first, n_tx) = self
                .store
                .header_txs
                .get_range(header_fk)?
                .ok_or(StoreError::Corrupt("seqsigwit window miss"))?;
            return self
                .read_keep_slot(height.0, &block_hash, first, n_tx, fk, tx.input_count)?
                .ok_or(StoreError::Corrupt("seqsigwit window miss"));
        }
        if self.store.prune_seqsigwit_mode() {
            return Err(StoreError::Corrupt("seqsigwit window miss"));
        }
        let (_tx, ins, _outs) = self.store.get_tx_full(fk)?;
        Ok(ins)
    }

    #[doc(hidden)]
    pub fn seed_recent_seqsigwit_from_store(&self) -> Result<(), QueryError> {
        let Some(tip) = self.tip_height() else {
            return Ok(());
        };
        let from = self.seqsigwit_keep_lo(tip.0);
        for h in from..=tip.0 {
            let tx_fks = self.block_tx_fks(Height(h))?;
            if tx_fks.is_empty() {
                return Err(StoreError::Corrupt("seqsigwit window miss"));
            }
            self.note_seqsigwit_ram_for_confirmed(Height(h), &tx_fks)?;
        }
        // An empty locator cannot be rewritten from the stem. These writes
        // are the keep window. A locator that still names rows skips this
        // and `release_pruned_seqsigwit_stem` writes each file once.
        self.sync_spill_dir()
    }

    /// After `head_insert_many` returned these fks (inclusive max).
    pub fn note_head_drain_fk(&self, max_fk: u64) {
        if max_fk == 0 {
            return;
        }
        self.head_drain_fk
            .fetch_max(max_fk, AtomicOrdering::Release);
    }

    pub fn head_drain_fk(&self) -> u64 {
        self.head_drain_fk.load(AtomicOrdering::Acquire)
    }

    /// Height both `tx.head` drain and the RAM fence have passed.
    ///
    /// Lookup snapshots this before TipOnly; load drops in-flight below it
    /// after the last batch of that wave. `None` when drain is 0 or the drain
    /// fk is not on the fence (Class C/fence can lead unpublished head).
    pub fn drain_and_fence_hi(&self) -> Option<u32> {
        self.store
            .height_fence_snapshot()
            .drain_and_fence_hi(self.head_drain_fk())
    }

    /// `tx.head` holds every connected create: the drain has passed the
    /// highest create fk on the fence. Every fk at or below the drain was
    /// queued before it and inserted, since a failed drain re-queues its
    /// batch and does not move the drain.
    pub fn head_covers_fence(&self) -> bool {
        self.head_drain_fk() >= self.store.fence_max_connected_fk()
    }

    /// Record a tip shrink so load can drop in-flight layers for that height.
    pub fn note_disconnect_height(&self, height: u32) {
        {
            let mut log = self
                .disconnect_log
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let gen = self.disconnect_gen.load(AtomicOrdering::Relaxed) + 1;
            log.note(gen, height);
            self.disconnect_gen.store(gen, AtomicOrdering::Release);
        }
        let rewind = if height == 0 {
            None
        } else {
            Some(height.saturating_sub(1))
        };
        let gen = self.set_lookup_taken_hi(rewind);
        self.set_lookup_started_hi(gen, rewind);
        #[cfg(debug_assertions)]
        self.set_class_a_hi(rewind);
        self.block_queue_drop_resolved_from(height);
    }

    /// If `seen_gen` is stale, update it and return the lowest height
    /// disconnected since, or 0 when that is no longer known.
    pub fn take_disconnect(&self, seen_gen: &mut u64) -> Option<u32> {
        if self.disconnect_gen.load(AtomicOrdering::Acquire) <= *seen_gen {
            return None;
        }
        let log = self
            .disconnect_log
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (gen, low) = log.take(*seen_gen)?;
        *seen_gen = gen;
        Some(low)
    }

    /// Every load pack: GC header plans and milestone hashes to the store tip.
    pub fn on_load_pack(&self) -> Result<(), QueryError> {
        if let Some(tip) = self.tip_height() {
            self.advance_parent_cache_tip(tip.0);
            self.drop_milestone_path_through(tip.0);
        }
        Ok(())
    }

    /// Request in-flight confirm to abort cooperative load (IBD SIGINT).
    pub fn request_confirm_cancel(&self) {
        self.confirm_cancel
            .store(true, std::sync::atomic::Ordering::SeqCst);
        // An idle writer is parked on its queue. A full queue means it is not.
        if let Some(tx) = &*self.confirm_write.lock().unwrap_or_else(|e| e.into_inner()) {
            let _ = tx.try_send(crate::ConfirmWriteMsg::Wake);
        }
    }

    /// Clear cancel before a new confirm/IBD session.
    pub fn clear_confirm_cancel(&self) {
        self.confirm_cancel
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// True after [`Self::request_confirm_cancel`] until cleared.
    pub fn confirm_cancelled(&self) -> bool {
        self.confirm_cancel
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The next [`Self::header_at_height`] or [`Self::slots_around`] returns
    /// [`StoreError::Cancelled`].
    #[cfg(all(debug_assertions, feature = "testutil"))]
    #[doc(hidden)]
    pub fn fail_next_header_read_cancelled(&self) {
        self.header_read_cancel
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// The next confirm write fails between its tip commit and its spend
    /// annotations, as a local fault there does.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    #[doc(hidden)]
    pub fn fail_next_write_after_tip(&self) {
        self.post_tip_fail
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Every [`Self::header_at_height`] of `height` on this thread returns
    /// an I/O error until cleared with `None`. Other threads are not
    /// affected. Open reconcile must fail instead of dropping that pin.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    #[doc(hidden)]
    pub fn fail_header_reads_at_height(height: Option<u32>) {
        HEADER_READ_FAIL_HEIGHT.with(|slot| slot.set(height.unwrap_or(u32::MAX)));
    }

    /// The next [`Self::lookup_tx_fk`] of `txid` returns
    /// [`StoreError::Corrupt`]; lookups of other txids are untouched.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    #[doc(hidden)]
    pub fn fail_next_txid_lookup(&self, txid: [u8; 32]) {
        *self
            .txid_lookup_fail
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(txid);
    }

    /// Last height with SH creates applied (after tip). `None` if empty chain.
    pub fn sh_indexed_through_height(&self) -> Option<u32> {
        let v = self.sh.indexed_through.load(AtomicOrdering::Acquire);
        if v == u64::MAX {
            None
        } else {
            Some(v as u32)
        }
    }

    /// Electrum/Esplora scripthash reads follow `--sh-index`.
    /// A leftover watermark from a previous run does not turn them on.
    pub fn sh_history_available(&self) -> bool {
        self.sh_index_enabled() && !self.sh_degraded() && !self.sh_frozen()
    }

    /// The height a history read admitted by `guard` sees (the height Electrum
    /// and Esplora pin), and whether that height is the tip. `None` when
    /// nothing is indexed or the index changed since `guard` was taken.
    pub fn sh_served_through(&self, guard: &ShReadGuard) -> Option<(u32, bool)> {
        let through = self.sh_visible_through_height()?;
        let at_tip = self.tip_height() == Some(Height(through));
        // A disconnect bumps the generation before the tip shrinks, and so does
        // a degrade, so a valid guard means the tip only grew since `through`.
        guard.still_valid().then_some((through, at_tip))
    }

    /// Advance SH watermark only after Class C tip commit.
    pub fn set_sh_indexed_through_height(&self, height: Option<u32>) {
        let v = height.map(|h| h as u64).unwrap_or(u64::MAX);
        self.sh.indexed_through.store(v, AtomicOrdering::Release);
    }

    /// Resolve txid → fk via durable `tx.head` (when the index is enabled).
    /// Head probe plus `txid.body` verify; no packed body decode.
    ///
    /// `TipThenAny`: RPC / reconstruct may want a never-connected archive
    /// row. A consensus-style check (confirm, spentness, proposal) wants
    /// [`Self::tx_fk_by_txid_tip`].
    ///
    /// ConfirmParentCache is keyed by create fk only (no process-local txid map).
    /// IBD thin edges carry stamped create_fk; cold/soft paths use durable head.
    #[doc(hidden)]
    pub fn lookup_tx_fk(&self, txid: &[u8; 32]) -> Result<Option<Fk>, QueryError> {
        #[cfg(all(debug_assertions, feature = "testutil"))]
        {
            let mut armed = self
                .txid_lookup_fail
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if armed.as_ref() == Some(txid) {
                *armed = None;
                return Err(StoreError::Corrupt("injected txid lookup failure"));
            }
        }
        if !self.tx_index_enabled() {
            return Ok(None);
        }
        self.store.get_fk_by_txid(txid)
    }

    /// Public resolve by txid (durable head when index enabled).
    pub fn tx_fk_by_txid(&self, txid: &[u8; 32]) -> Result<Option<Fk>, QueryError> {
        self.lookup_tx_fk(txid)
    }

    /// Connected instance and its fence height at or below `max_height`.
    pub fn tx_fk_height_by_txid_at(
        &self,
        txid: &[u8; 32],
        max_height: u32,
    ) -> Result<Option<(Fk, u32)>, QueryError> {
        if self.tx_index_enabled() {
            return self
                .store
                .get_fk_by_txid_tip_height_at(txid, Some(max_height));
        }
        Ok(None)
    }

    /// Confirm / spentness / block proposal: connected instance only (height
    /// fence Some).
    pub fn tx_fk_by_txid_tip(&self, txid: &[u8; 32]) -> Result<Option<Fk>, QueryError> {
        if self.tx_index_enabled() {
            return self.store.get_fk_by_txid_tip(txid);
        }
        Ok(None)
    }

    /// Where a live mempool tx sits against the visible scripthash height.
    ///
    /// `visible` is [`Self::sh_visible_through_height`], read once per wallet
    /// request. `None` (no address view) is [`ShVisibleConfirm::NotCovered`]:
    /// there is no confirmed side to hide against. The chain lookup runs only
    /// after that, and the block height is read only when the lookup hits.
    pub fn sh_visible_confirm(
        &self,
        txid: &[u8; 32],
        visible: Option<u32>,
    ) -> Result<ShVisibleConfirm, QueryError> {
        let Some(visible) = visible else {
            return Ok(ShVisibleConfirm::NotCovered);
        };
        let Some(fk) = self.tx_fk_by_txid_tip(txid)? else {
            return Ok(ShVisibleConfirm::NotCovered);
        };
        let tip = self.tip_height().map(|h| h.0);
        if !self.store().is_confirmed_strong_at(fk, tip)? {
            return Ok(ShVisibleConfirm::NotCovered);
        }
        match self.store().fence().height_of(fk) {
            Some(h) if h <= visible => Ok(ShVisibleConfirm::Covered),
            Some(_) => Ok(ShVisibleConfirm::Awaiting),
            None => Ok(ShVisibleConfirm::NotCovered),
        }
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Stamped confirm-time econ for one create, or `None` if the row is unstamped.
    pub fn txstat_row(&self, fk: Fk) -> Result<Option<rbitcoin_store::TxStatRow>, QueryError> {
        self.store.txstat_row(fk)
    }

    /// Sample-and-reset archived wire-block reconstructs (Esplora `/raw` vs summary).
    #[cfg(debug_assertions)]
    pub fn sample_reset_reconstruct_archived(&self) -> u64 {
        self.reconstruct_archived.swap(0, AtomicOrdering::Relaxed)
    }

    /// Sample-and-reset scripthash posting-list loads.
    #[cfg(debug_assertions)]
    pub fn sample_reset_sh_posting_loads(&self) -> u64 {
        self.sh_posting_loads.swap(0, AtomicOrdering::Relaxed)
    }

    /// Sample-and-reset the creates read to classify a script.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn sample_reset_sh_script_probes(&self) -> u64 {
        self.sh_script_probes.swap(0, AtomicOrdering::Relaxed)
    }

    /// Sample-and-reset the most outputs one scripthash create decode held.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn sample_reset_sh_decode_wave_peak(&self) -> u64 {
        self.sh_decode_wave_peak.swap(0, AtomicOrdering::Relaxed)
    }

    /// Sample-and-reset [`Self::block_touch`] sets built from the store.
    #[cfg(debug_assertions)]
    pub fn sample_reset_block_touch_builds(&self) -> u64 {
        self.block_touch_builds.swap(0, AtomicOrdering::Relaxed)
    }

    /// [`StoreError::Rejected`] payload from [`Self::block_queue_offer`] for
    /// wire that does not decode. Only this refusal is the sender's fault.
    pub const UNDECODABLE_WIRE_MSG: &'static str = "block wire does not decode";

    /// Name the network's genesis coinbase. Scripthash views leave it out:
    /// it is not a coin. Unset, a height-0 coinbase is an ordinary tx
    /// (synthetic test chains). The first call wins.
    pub fn set_genesis_coinbase_txid(&self, txid: [u8; 32]) {
        let _ = self.genesis_coinbase_txid.set(txid);
    }

    pub fn set_max_sh_creates(&self, n: u32) {
        self.max_sh_creates.store(n, AtomicOrdering::Relaxed);
    }

    pub fn set_utxos_limit(&self, n: u32) {
        self.utxos_limit.store(n, AtomicOrdering::Relaxed);
    }

    pub fn utxos_limit(&self) -> u32 {
        self.utxos_limit.load(AtomicOrdering::Relaxed)
    }

    pub fn max_sh_creates(&self) -> u32 {
        self.max_sh_creates.load(AtomicOrdering::Relaxed)
    }

    pub fn set_utxo_track_max(&self, n: u32) {
        self.utxo_track_max.store(n, AtomicOrdering::Relaxed);
    }

    pub fn utxo_track_max(&self) -> u32 {
        self.utxo_track_max.load(AtomicOrdering::Relaxed)
    }

    pub fn set_history_repack_tail_pages(&self, n: u32) {
        self.history_repack_tail_pages
            .store(n, AtomicOrdering::Relaxed);
    }

    pub fn history_repack_tail_pages(&self) -> u32 {
        self.history_repack_tail_pages.load(AtomicOrdering::Relaxed)
    }

    #[doc(hidden)]
    pub fn sh_promote_keys_promoted(&self) -> u64 {
        self.sh_promote_keys_promoted.load(AtomicOrdering::Relaxed)
    }

    /// Arm the background `ver=2 -> ver=3` promotion supervisor.
    pub fn request_sh_promote(&self) {
        self.sh_promote_trigger.request();
    }

    pub(crate) fn wake_sh_promote(&self) {
        self.sh_promote_trigger.wake();
    }

    pub fn set_heavy_sh_creates(&self, n: u32) {
        self.heavy_sh_creates.store(n, AtomicOrdering::Relaxed);
    }

    pub fn heavy_sh_creates(&self) -> u32 {
        self.heavy_sh_creates.load(AtomicOrdering::Relaxed)
    }

    /// The process API store-read budget. Callers take a permit on the
    /// async task and move it into the blocking read.
    pub fn api_read_budget(&self) -> Arc<ApiReadBudget> {
        Arc::clone(
            &self
                .api_read_budget
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
        )
    }

    /// Replace the API store-read budget with `n` permits split across the
    /// surfaces from [`Self::set_api_surfaces`]. `0` waits forever. The node
    /// passes a count of at least 1.
    pub fn set_api_read_budget(&self, n: usize) {
        let enabled = self
            .api_surfaces
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        *self
            .api_read_budget
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = ApiReadBudget::new(n, &enabled);
    }

    /// The API surfaces the node serves, before any of them binds. The
    /// budget is split among these ([`ApiReadBudget::new`]). All four until
    /// set.
    pub fn set_api_surfaces(&self, enabled: &[ApiSurface]) {
        *self.api_surfaces.lock().unwrap_or_else(|e| e.into_inner()) = enabled.to_vec();
        self.set_api_read_budget(self.api_read_budget_size());
    }

    /// A store-read permit for `surface`, waited for on this task.
    pub async fn acquire_api_read(&self, surface: ApiSurface) -> StorePermit {
        self.api_read_budget().acquire(surface).await
    }

    /// The configured store-read permit count, held or not.
    pub fn api_read_budget_size(&self) -> usize {
        self.api_read_budget().size()
    }

    #[cfg(debug_assertions)]
    pub fn note_reconstruct_archived(&self) {
        self.reconstruct_archived
            .fetch_add(1, AtomicOrdering::Relaxed);
    }

    /// Sample-and-reset packed body bytes read by thin BIP-352 serve.
    #[cfg(debug_assertions)]
    pub fn sample_reset_thin_tweak_body_bytes(&self) -> u64 {
        self.thin_tweak_body_bytes.swap(0, AtomicOrdering::Relaxed)
    }

    #[cfg(debug_assertions)]
    pub fn note_thin_tweak_body_bytes(&self, n: u64) {
        self.thin_tweak_body_bytes
            .fetch_add(n, AtomicOrdering::Relaxed);
    }

    pub fn confirm_parent_cache(&self) -> &confirm_parent_cache::ConfirmParentCache {
        &self.confirm_parents
    }

    /// `--trust-peer`: warn-and-apply consensus faults still connect.
    pub fn set_trust_peer(&self, on: bool) {
        self.trust_peer
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn trust_peer(&self) -> bool {
        self.trust_peer.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Enable/disable durable spend-annotation writes on confirm
    /// (schema v5 create-out annotations; default on).
    ///
    /// Direct IBD and Tip both annotate after Class C (`post_commit` on the wire
    /// path; [`Query::confirm_block`] on the Query Class C-only path).
    pub fn set_spend_index(&self, enabled: bool) {
        self.spend_index
            .store(enabled, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn spend_index_enabled(&self) -> bool {
        self.spend_index.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Host-friendly process-exit flush (durability for open tables).
    ///
    /// See [`rbitcoin_store::Store::flush_for_shutdown`]. A failed IBD tip
    /// flush, or a height sealed since the last check whose keep file is
    /// missing, must not become the disk tip. Either one skips only the seal:
    /// the other steps still run, and the first error is returned.
    pub fn flush_for_shutdown(&self) -> Result<(), QueryError> {
        let _commit = self.tip_commit.lock().unwrap_or_else(|e| e.into_inner());
        let sealable = self
            .join_tip_flush()
            .and_then(|()| self.require_pruned_keep_spills());
        if let Err(e) = &sealable {
            rbitcoin_log::warn!("store: shutdown flush — the tip is not sealable: {e}");
        }
        let pins = self.persist_dirty_seqsigwit_pins();
        let retired = self.finish_utxo_slab_retirement();
        let flushed = self.store.flush_for_shutdown(sealable.is_ok());
        sealable?;
        pins?;
        retired?;
        flushed?;
        match self.trim_side_indexes_prealloc(false) {
            Ok(0) => {}
            Ok(bytes) => rbitcoin_log::info!(
                "store: shutdown flush — side-index prealloc trim released={bytes} B"
            ),
            Err(e) => {
                rbitcoin_log::warn!(
                    "store: shutdown flush — side-index prealloc trim skipped: {e}"
                );
            }
        }
        Ok(())
    }

    pub(crate) fn trim_side_indexes_prealloc(&self, tighten_slab: bool) -> Result<u64, QueryError> {
        let mut released = 0u64;
        let mut first_err: Option<QueryError> = None;
        {
            let guard = self.sp_tweaks.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(t) = guard.as_ref() {
                match t.trim_prealloc(tighten_slab) {
                    Ok(n) => released = released.saturating_add(n),
                    Err(e) => first_err = Some(e),
                }
            }
        }
        if let Some(bf) = self.block_filters.get() {
            match bf.trim_prealloc(tighten_slab) {
                Ok(n) => released = released.saturating_add(n),
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        if first_err.is_some() || released > 0 {
            self.store.invalidate_datadir_bytes_cache();
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(released),
        }
    }

    /// Release excess preallocated tail on quiescent store tables at tip entry
    /// and switch Slab tables to tight growth.
    pub fn trim_prealloc_for_tip(&self, trim_side_indexes: bool) -> Result<u64, QueryError> {
        let _commit = self.lock_tip_commit()?;
        let mut released = 0u64;
        let mut first_err: Option<QueryError> = None;
        match self.store.trim_prealloc(true) {
            Ok(n) => released = released.saturating_add(n),
            Err(e) => first_err = Some(e),
        }
        if trim_side_indexes {
            match self.trim_side_indexes_prealloc(true) {
                Ok(n) => released = released.saturating_add(n),
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(released),
        }
    }
}

impl Drop for Query {
    fn drop(&mut self) {
        if let Err(e) = self.join_tip_flush() {
            rbitcoin_log::warn!("store: IBD tip flush failed before close: {e}");
        }
        self.stop_tip_flush_worker();
    }
}

/// Outcome of [`Query::block_queue_offer`].
#[derive(Debug, Clone)]
pub struct BlockQueueOffer {
    /// In-RAM queue record id for this body.
    pub queue_id: u64,
}

/// Generation in the high 32 bits, height in the low 32.
#[doc(hidden)]
pub fn lookup_taken_word(gen: u32, hi: u32) -> u64 {
    DisjointBits::place_above(u64::from(hi), u64::from(gen), 32)
}

/// `cur` at the next generation, its mark no higher than `hi`.
fn lookup_taken_lowered(cur: u64, hi: u32) -> u64 {
    let lo = match cur as u32 {
        u32::MAX => u32::MAX,
        cur_lo => cur_lo.min(hi),
    };
    lookup_taken_word(((cur >> 32) as u32).wrapping_add(1), lo)
}

/// `gen` was read before re-arm `other`. The generation wraps, so this
/// compares the wrapping distance.
fn rearm_gen_before(gen: u32, other: u32) -> bool {
    (gen.wrapping_sub(other) as i32).is_negative()
}

impl Query {
    /// True if this outpoint is spent on the **best chain** (durable confirmed-strong).
    ///
    /// Does **not** treat archive-only point rows as spent: Class A may write
    /// edges before Class C; those spenders are not strong yet.
    pub fn is_outpoint_spent(&self, txid: &[u8; 32], vout: u32) -> Result<bool, QueryError> {
        let tip = self.tip_height().map(|h| h.0);
        self.is_outpoint_spent_at(txid, vout, tip)
    }

    /// Spentness as of a confirmed height (`None` = empty chain).
    pub fn is_outpoint_spent_at(
        &self,
        txid: &[u8; 32],
        vout: u32,
        tip: Option<u32>,
    ) -> Result<bool, QueryError> {
        self.store.has_confirmed_strong_spender_at(txid, vout, tip)
    }

    /// Spentness of a resolved create `fk` as of a confirmed height (`None` = empty chain).
    pub fn is_outpoint_spent_at_fk(
        &self,
        create_fk: Fk,
        vout: u32,
        tip: Option<u32>,
    ) -> Result<bool, QueryError> {
        self.store
            .has_confirmed_strong_spender_create_at(create_fk, vout, None, tip)
    }

    /// Unspent subset of vouts on a create (batch; store uses tx.idx when needed).
    pub fn unspent_create_vouts(
        &self,
        create_fk: Fk,
        vouts: &[u32],
    ) -> Result<Vec<u32>, QueryError> {
        self.store.unspent_create_vouts(create_fk, vouts, None)
    }

    /// Core `BroadcastTransaction`'s `-27` test: a spendable output of `tx` is
    /// an unspent coin of a best-chain block. The genesis coinbase never is
    /// one, as ConnectBlock never adds it.
    pub fn outputs_already_in_utxo_set(&self, tx: &Transaction) -> Result<bool, QueryError> {
        let Some(fk) = self.tx_fk_by_txid_tip(&tx.compute_txid().to_byte_array())? else {
            return Ok(false);
        };
        if !self.store.is_confirmed_strong(fk)? {
            return Ok(false);
        }
        if self.store.tx_height_get(fk)? == Some(0) && self.is_coinbase_create(fk, 0)? {
            return Ok(false);
        }
        let vouts: Vec<u32> = tx
            .output
            .iter()
            .enumerate()
            .filter(|(_, out)| {
                !rbitcoin_consensus::policy::is_unspendable(out.script_pubkey.as_bytes())
            })
            .map(|(i, _)| i as u32)
            .collect();
        if vouts.is_empty() {
            return Ok(false);
        }
        Ok(!self.unspent_create_vouts(fk, &vouts)?.is_empty())
    }

    /// Batch [`Self::unspent_create_vouts`]: one spent-range walk across creates.
    pub fn unspent_create_vouts_batch(
        &self,
        items: &[(Fk, Vec<u32>)],
    ) -> Result<Vec<Vec<u32>>, QueryError> {
        self.store.unspent_create_vouts_batch(items)
    }

    /// Enable/disable txid hash-head inserts on archive (default on). Off under
    /// milestone IBD; Class A bodies remain complete via header_txs fk lists.
    pub fn set_tx_index(&self, enabled: bool) {
        self.tx_index
            .store(enabled, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn tx_index_enabled(&self) -> bool {
        self.tx_index.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// In-RAM block queue stats: `(bytes, count)`.
    ///
    /// Bytes are process heap (wire payloads). The densify cap is the IBD
    /// config's `assign_stop_bytes`.
    pub fn block_queue_stats(&self) -> (u64, usize) {
        let g = self.block_queue.lock().unwrap();
        (g.bytes(), g.count())
    }

    /// In-RAM entry count (soft time-depth meter).
    pub fn block_queue_count(&self) -> usize {
        self.block_queue.lock().unwrap().count()
    }

    /// Highest height on the in-RAM body queue (`None` if empty).
    pub fn block_queue_max_height(&self) -> Option<u32> {
        self.block_queue.lock().unwrap().max_height()
    }

    /// Publish the confirm window and check current BQ bytes (no latch).
    /// Debug builds also store the result for `block_queue_soft_pressure`.
    ///
    /// Returns true when payload is over [`BQ_SOFT_FREE_BYTES`] (densify limited
    /// to the confirm-time window). Does **not** affect peer reads or
    /// [`Self::block_queue_offer`]. `rate_blocks_per_s` is accepted for call-site
    /// compatibility; restriction is byte-only (window size is separate).
    pub fn block_queue_update_soft_pressure(&self, rate_blocks_per_s: Option<f64>) -> bool {
        self.soft_confirm_window.store(
            soft_confirm_window_n(rate_blocks_per_s),
            AtomicOrdering::Relaxed,
        );
        let depth_bytes = self.block_queue.lock().unwrap().bytes();
        let restricted = soft_assign_restricted(depth_bytes);
        #[cfg(debug_assertions)]
        self.block_queue_pressure
            .store(restricted, AtomicOrdering::Relaxed);
        restricted
    }

    /// Last published 1-min confirm window (`bq soft=n/win`). 0 if rate unknown.
    pub fn soft_confirm_window(&self) -> u32 {
        self.soft_confirm_window.load(AtomicOrdering::Relaxed)
    }

    /// Last contiguous height lookup took off the BQ (`None` if none yet).
    pub fn lookup_taken_hi(&self) -> Option<u32> {
        let h = self.lookup_taken.load(AtomicOrdering::Acquire) as u32;
        if h == u32::MAX {
            None
        } else {
            Some(h)
        }
    }

    /// Re-arm generation lookup reads before it selects a wave.
    pub fn lookup_taken_gen(&self) -> u32 {
        (self.lookup_taken.load(AtomicOrdering::Acquire) >> 32) as u32
    }

    /// Re-arm the lookup consume high-water (disconnect, reject, rewind).
    /// `None` resets. Bumps the generation so a take selected earlier does
    /// not advance past it, and returns the generation it stored.
    pub fn set_lookup_taken_hi(&self, hi: Option<u32>) -> u32 {
        let lo = hi.unwrap_or(u32::MAX);
        let prev = self
            .lookup_taken
            .try_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire, |cur| {
                Some(lookup_taken_word(((cur >> 32) as u32).wrapping_add(1), lo))
            })
            .unwrap_or_else(|cur| cur);
        ((prev >> 32) as u32).wrapping_add(1)
    }

    /// Lower the mark to `hi` if it is above, in one step, so a rewind another
    /// thread makes in between is kept. An unset mark stays unset. Bumps the
    /// generation like [`Self::set_lookup_taken_hi`].
    pub fn lower_lookup_taken_hi(&self, hi: u32) {
        let _ =
            self.lookup_taken
                .try_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire, |cur| {
                    Some(lookup_taken_lowered(cur, hi))
                });
    }

    /// [`Self::lower_lookup_taken_hi`], unless a re-arm came since generation
    /// `gen`: that one read a later tip. Returns the generation it stored.
    pub fn lower_lookup_taken_since(&self, gen: u32, hi: u32) -> Option<u32> {
        self.lookup_taken
            .try_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire, |cur| {
                ((cur >> 32) as u32 == gen).then(|| lookup_taken_lowered(cur, hi))
            })
            .ok()
            .map(|_| gen.wrapping_add(1))
    }

    /// Lookup took `hi` off the BQ in a wave selected at generation `gen`.
    /// Returns false, leaving the mark, when a re-arm came in between.
    pub fn advance_lookup_taken_hi(&self, gen: u32, hi: u32) -> bool {
        let next = lookup_taken_word(gen, hi);
        self.lookup_taken
            .try_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire, |cur| {
                ((cur >> 32) as u32 == gen).then_some(next)
            })
            .is_ok()
    }

    pub fn lookup_started_hi(&self) -> Option<u32> {
        let h = self.lookup_started.load(AtomicOrdering::Acquire) as u32;
        if h == u32::MAX {
            None
        } else {
            Some(h)
        }
    }

    /// Rewind (or set) [`Self::lookup_started_hi`] under re-arm generation
    /// `gen`, the value [`Self::set_lookup_taken_hi`] returned for this
    /// re-arm, so a wave selected before the re-arm cannot raise it. A
    /// re-arm older than the one the mark holds leaves it.
    pub fn set_lookup_started_hi(&self, gen: u32, hi: Option<u32>) {
        let word = lookup_taken_word(gen, hi.unwrap_or(u32::MAX));
        let _ = self.lookup_started.try_update(
            AtomicOrdering::AcqRel,
            AtomicOrdering::Acquire,
            |cur| (!rearm_gen_before(gen, (cur >> 32) as u32)).then_some(word),
        );
    }

    /// Advance [`Self::lookup_started_hi`] to `hi` if higher, in one step, for
    /// a wave selected at re-arm generation `gen`. A wave selected before the
    /// last rewind leaves the mark: its take fails, so it writes nothing.
    pub fn note_lookup_tiponly_start(&self, gen: u32, hi: u32) {
        let _ = self.lookup_started.try_update(
            AtomicOrdering::AcqRel,
            AtomicOrdering::Acquire,
            |cur| {
                let rewound_at = (cur >> 32) as u32;
                if rearm_gen_before(gen, rewound_at) {
                    return None;
                }
                let next = match cur as u32 {
                    u32::MAX => hi,
                    started => started.max(hi),
                };
                Some(lookup_taken_word(rewound_at, next))
            },
        );
    }

    #[cfg(debug_assertions)]
    pub fn class_a_hi(&self) -> Option<u32> {
        let h = self.class_a_hi.load(AtomicOrdering::Acquire);
        if h == u32::MAX {
            None
        } else {
            Some(h)
        }
    }

    #[cfg(debug_assertions)]
    pub fn set_class_a_hi(&self, hi: Option<u32>) {
        self.class_a_hi
            .store(hi.unwrap_or(u32::MAX), AtomicOrdering::Release);
    }

    /// Keep Class A append loc until write of the last height whose TipOnly
    /// had started at note (`lookup_started_hi`). Write-thread TLS.
    /// No loc pread. `keep_until` is not bumped after note.
    pub fn note_write_create_loc(
        &self,
        fks: &[rbitcoin_primitives::Fk],
        loc: &[rbitcoin_store::CreateLocPair],
        pack_height: u32,
    ) {
        let keep_until =
            write_create_loc::keep_until_at_note(pack_height, self.lookup_started_hi());
        write_create_loc::with_ram(self, |ram| {
            ram.note(pack_height, keep_until, fks, loc);
        });
    }

    /// Drop loc packs whose last-started-at-note height has finished write.
    pub fn prune_write_create_loc(&self, written_hi: u32) {
        write_create_loc::with_ram(self, |ram| {
            ram.prune_written_through(written_hi);
        });
    }

    pub fn write_create_loc(
        &self,
        fk: rbitcoin_primitives::Fk,
    ) -> Option<rbitcoin_store::CreateLocPair> {
        write_create_loc::with_ram(self, |ram| ram.get(fk))
    }

    /// Densify / offer: height is already in the confirm pipeline.
    pub fn lookup_already_taken(&self, height: u32) -> bool {
        Self::lookup_taken_covers(height, self.lookup_taken_hi())
    }

    /// `taken_hi == None` means lookup has not consumed any height yet.
    pub fn lookup_taken_covers(height: u32, taken_hi: Option<u32>) -> bool {
        taken_hi.is_some_and(|hi| height <= hi)
    }

    /// Current soft-assign restricted flag (over free-byte floor).
    #[cfg(debug_assertions)]
    pub fn block_queue_soft_pressure(&self) -> bool {
        self.block_queue_pressure.load(AtomicOrdering::Relaxed)
    }

    /// Enqueue a raw block payload in the process-local RAM queue.
    ///
    /// **Always accepts** decodable peer wire. Soft densify / assign-stop only
    /// limit **new getdata assign**; never refuse in-flight bodies here.
    /// Restart drops the queue (redownload); sole durable write is Class A on
    /// confirm.
    ///
    /// A payload lookup would not decode is refused with
    /// [`StoreError::Rejected`] carrying [`Self::UNDECODABLE_WIRE_MSG`], and
    /// nothing is queued: a queued hash counts as in hand, so an undecodable
    /// row would block the honest copy.
    pub fn block_queue_offer(
        &self,
        height: u32,
        hash: [u8; 32],
        header_fk: u64,
        payload: &[u8],
    ) -> Result<BlockQueueOffer, QueryError> {
        self.block_queue_offer_from(height, hash, header_fk, payload, None)
    }

    /// [`Self::block_queue_offer`] that records the caller's id for the peer
    /// the wire came from. Lookup carries it on [`ResolvedWire::sender`].
    pub fn block_queue_offer_from(
        &self,
        height: u32,
        hash: [u8; 32],
        header_fk: u64,
        payload: &[u8],
        sender: Option<u64>,
    ) -> Result<BlockQueueOffer, QueryError> {
        if let Some(id) = self.block_queue.lock().unwrap().id_for_height(height) {
            return Ok(BlockQueueOffer { queue_id: id });
        }
        let Some(n_inputs) = rbitcoin_store::block_wire_input_count(payload) else {
            return Err(StoreError::Rejected(Self::UNDECODABLE_WIRE_MSG));
        };
        self.block_queue_offer_counted(height, hash, header_fk, payload.to_vec(), n_inputs, sender)
    }

    /// [`Self::block_queue_offer_from`] for a payload the caller already
    /// owns (moved in, not copied). An undecodable payload is refused and
    /// not queued.
    pub fn block_queue_offer_vec(
        &self,
        height: u32,
        hash: [u8; 32],
        header_fk: u64,
        owned: Vec<u8>,
        sender: Option<u64>,
    ) -> Result<BlockQueueOffer, QueryError> {
        if let Some(id) = self.block_queue.lock().unwrap().id_for_height(height) {
            return Ok(BlockQueueOffer { queue_id: id });
        }
        let Some(n_inputs) = rbitcoin_store::block_wire_input_count(&owned) else {
            return Err(StoreError::Rejected(Self::UNDECODABLE_WIRE_MSG));
        };
        self.block_queue_offer_counted(height, hash, header_fk, owned, n_inputs, sender)
    }

    #[doc(hidden)]
    pub fn block_queue_offer_counted(
        &self,
        height: u32,
        hash: [u8; 32],
        header_fk: u64,
        owned: Vec<u8>,
        n_inputs: u32,
        sender: Option<u64>,
    ) -> Result<BlockQueueOffer, QueryError> {
        let id = self
            .block_queue
            .lock()
            .unwrap()
            .enqueue_vec(height, hash, header_fk, owned, n_inputs, sender)?;
        Ok(BlockQueueOffer { queue_id: id })
    }

    /// Direct RAM enqueue (tests / tools). Prefer [`Self::block_queue_offer`] on IBD.
    pub fn block_queue_enqueue(
        &self,
        height: u32,
        hash: [u8; 32],
        header_fk: u64,
        payload: &[u8],
    ) -> Result<u64, QueryError> {
        let n_inputs = rbitcoin_store::block_wire_input_count(payload).unwrap_or(0);
        self.block_queue.lock().unwrap().enqueue_vec(
            height,
            hash,
            header_fk,
            payload.to_vec(),
            n_inputs,
            None,
        )
    }

    /// Remove RAM queue entry after combined confirm-write (or permanent drop).
    pub fn block_queue_dequeue_height(&self, height: u32) -> Result<usize, QueryError> {
        let n = self.block_queue.lock().unwrap().dequeue_height(height)?;
        self.bq_resolved.lock().unwrap().remove(&height);
        Ok(n)
    }

    /// Drop every queued body above `keep`, and the decoded stash at those heights.
    pub fn block_queue_dequeue_above(&self, keep: u32) -> Result<usize, QueryError> {
        let n = self.block_queue.lock().unwrap().dequeue_above(keep)?;
        self.bq_resolved.lock().unwrap().retain(|&h, _| h <= keep);
        Ok(n)
    }

    /// Index-only queue entries (ascending id, no payload clone). Empty after restart.
    pub fn block_queue_list_meta(&self) -> Vec<rbitcoin_store::QueuedBlockMeta> {
        self.block_queue.lock().unwrap().list_meta()
    }

    /// Count queued rows without copying a metadata record per row.
    /// `keep` must not call back into the block queue.
    pub fn block_queue_count_rows(&self, keep: impl FnMut(u32, bool) -> bool) -> usize {
        self.block_queue.lock().unwrap().count_rows(keep)
    }

    /// Distinct queued heights. Lookup keep must not use `list_meta`.
    pub fn block_queue_queued_heights(&self) -> std::collections::BTreeSet<u32> {
        self.block_queue
            .lock()
            .unwrap()
            .heights()
            .into_iter()
            .collect()
    }

    /// Lowest unresolved BQ heights `≥ path_lo` not in `skip`, capped at `cap`.
    ///
    /// One row-lock. Lookup wave select must use this instead of
    /// `list_meta` + per-height `is_resolve_complete`.
    ///
    /// Heights `≤ lookup_taken_hi` are already on loadq (`take_raw` removed
    /// the BQ row). They are not a fetch hole — start after that high-water.
    /// A missing height *above* the high-water still stops the walk.
    ///
    /// When `lens` is set, it receives each returned height's wire charge
    /// under this same lock.
    pub fn block_queue_unresolved_heights(
        &self,
        path_lo: u32,
        skip: &HashSet<u32>,
        cap: usize,
        lens: Option<&mut Vec<u64>>,
    ) -> Vec<u32> {
        let start = match self.lookup_taken_hi() {
            Some(hi) => path_lo.max(hi.saturating_add(1)),
            None => path_lo,
        };
        self.block_queue
            .lock()
            .unwrap()
            .unresolved_heights(start, skip, cap, lens)
    }

    /// Body-queue intake: raw payload for `height` without dequeue.
    ///
    /// Empty after lookup promote (decoded lives in [`Self::block_queue_resolved`]).
    /// Peer enqueues raw; lookup promotes to decoded-only — never both.
    pub fn block_queue_payload(&self, height: u32) -> Result<Option<Vec<u8>>, QueryError> {
        Ok(self
            .block_queue
            .lock()
            .unwrap()
            .get_by_height(height)?
            .map(|q| q.payload))
    }

    /// Raw frame only. `None` when missing or already promoted.
    pub fn block_queue_raw_payload(
        &self,
        height: u32,
    ) -> Result<Option<std::sync::Arc<Vec<u8>>>, QueryError> {
        Ok(self.block_queue.lock().unwrap().raw_payload(height))
    }

    /// Payload for a block **hash** if present on the RAM queue (any height).
    ///
    /// Used by most-work reorg gather for same-height competitors that cannot
    /// share the tip's height slot under first-wins enqueue.
    pub fn block_queue_payload_by_hash(
        &self,
        hash: &[u8; 32],
    ) -> Result<Option<Vec<u8>>, QueryError> {
        use bitcoin::consensus::encode::serialize;
        let promoted = {
            let g = self.block_queue.lock().unwrap();
            let mut raw = None;
            let mut promoted = None;
            for height in g.heights_for_hash(hash) {
                if g.hash_at_height(height) != Some(*hash) {
                    continue;
                }
                if let Some(payload) = g.raw_payload(height) {
                    raw = Some((*payload).clone());
                    break;
                }
                if g.contains_height(height) {
                    promoted = Some(height);
                    break;
                }
            }
            if let Some(bytes) = raw {
                return Ok(Some(bytes));
            }
            promoted
        };
        let Some(height) = promoted else {
            return Ok(None);
        };
        Ok(self
            .bq_resolved
            .lock()
            .unwrap()
            .get(&height)
            .map(|w| serialize(w.block.as_ref())))
    }

    /// True if any RAM queue entry has `hash` (meta only — no payload clone).
    ///
    /// Prefer this over [`Self::block_queue_payload_by_hash`] on hot readiness
    /// checks (reorg densify / exploration gate). One map lookup on the row
    /// lock, not a scan, and never the decoded stash.
    pub fn block_queue_has_hash(&self, hash: &[u8; 32]) -> bool {
        self.block_queue.lock().unwrap().has_hash(hash)
    }

    /// True if the in-RAM body queue holds `height`.
    pub fn block_queue_has_height(&self, height: u32) -> bool {
        self.block_queue.lock().unwrap().contains_height(height)
    }

    /// Take raw payload and remove the BQ row (lookup consume).
    pub fn block_queue_take_raw(&self, height: u32) -> Option<rbitcoin_store::TakenRaw> {
        let taken = self.block_queue.lock().unwrap().take_raw(height);
        if taken.is_some() {
            self.bq_resolved.lock().unwrap().remove(&height);
        }
        taken
    }

    /// Hash of the first body-queue entry at `height`, if any.
    ///
    /// Used by claim-ready so a **wrong** first-wins body at tip+1 is not treated
    /// as ready (hole forever / BadPrev thrash).
    pub fn block_queue_hash_at_height(&self, height: u32) -> Option<[u8; 32]> {
        self.block_queue.lock().unwrap().hash_at_height(height)
    }

    /// Queued hashes in `lo..=hi`, under one lock. Empty heights are omitted.
    pub fn block_queue_hashes_in_span(&self, lo: u32, hi: u32) -> Vec<(u32, [u8; 32])> {
        self.block_queue.lock().unwrap().hashes_in_span(lo, hi)
    }

    /// Lookup finished TipOnly for this height (even if some keys missed).
    pub fn block_queue_mark_resolve_complete(&self, height: u32) -> Result<(), QueryError> {
        self.block_queue
            .lock()
            .unwrap()
            .mark_resolve_complete(height)
    }

    pub fn block_queue_is_resolve_complete(&self, height: u32) -> bool {
        self.block_queue.lock().unwrap().is_resolve_complete(height)
    }

    /// Classify `heights` as still-raw vs already promoted.
    ///
    /// Row lock, then the decoded stash (not held together). Skips
    /// resolve-complete rows. **Does not clone raw payloads.** Decode pulls
    /// [`Self::block_queue_raw_payload`] per height outside these locks.
    pub fn block_queue_wave_intake(&self, heights: &[u32]) -> BlockQueueWaveIntake {
        let mut out = BlockQueueWaveIntake::default();
        let mut promoted = Vec::new();
        {
            let g = self.block_queue.lock().unwrap();
            for &h in heights {
                if g.is_resolve_complete(h) {
                    continue;
                }
                if g.has_raw(h) {
                    out.raw.push((
                        h,
                        g.input_count_at(h).unwrap_or(0),
                        g.header_fk_at(h).unwrap_or(0),
                        g.sender_at(h),
                    ));
                } else if g.contains_height(h) {
                    promoted.push(h);
                }
            }
        }
        if !promoted.is_empty() {
            let stash = self.bq_resolved.lock().unwrap();
            for h in promoted {
                if let Some(wire) = stash.get(&h) {
                    out.resolved.push((h, wire.clone()));
                }
            }
        }
        out
    }

    /// Drop raw and insert decoded, charging `max(payload, decoded)`.
    ///
    /// Decoded stash first, then the row lock, so a promoted row always has
    /// a stash entry. The two locks are not held together.
    pub fn block_queue_promote_wave(
        &self,
        items: Vec<(u32, ResolvedWire, u64)>,
    ) -> Result<usize, QueryError> {
        {
            let mut stash = self.bq_resolved.lock().unwrap();
            for (height, wire, _) in &items {
                stash.insert(*height, wire.clone());
            }
        }
        let charges: Vec<(u32, u64)> = items.iter().map(|(h, _, c)| (*h, *c)).collect();
        self.block_queue.lock().unwrap().promote_wave(&charges)
    }

    pub fn block_queue_resolved(&self, height: u32) -> Option<ResolvedWire> {
        self.bq_resolved.lock().unwrap().get(&height).cloned()
    }

    /// Disconnect: drop decoded stash at `height` and above.
    pub fn block_queue_drop_resolved_from(&self, height: u32) {
        self.bq_resolved.lock().unwrap().retain(|&h, _| h < height);
    }

    pub fn block_queue_promoted_count(&self) -> usize {
        self.block_queue.lock().unwrap().promoted_count()
    }

    /// Cheap process-owned cache sizes for the IBD `ibd: sizes` line.
    ///
    /// Brief mutex locks only (header plans, height map). The load thread
    /// reads this once per pruning wave for the retain governor, so it
    /// leaves [`ProcessOwnedSizes::heap`] empty: [`Self::heap_meters`] takes
    /// the spend-delta lock that confirm holds while it notes spends, and only
    /// the perf line ([`Self::publish_progress_snapshots`]) reads it.
    pub fn process_owned_size_snapshot(&self) -> ProcessOwnedSizes {
        // Wire path always calls `put_header_plan`, so this is the full plan count.
        let conf_plans = self.confirm_parents.header_plan_count();
        let mem = process_mem_stats::load();
        let h2h_keys = self
            .height_by_hash
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .map
            .len();
        let mut head = self.store.txs.head_resize_size_snapshot();
        head.class_c_l2_bytes = self.store.class_c_l2_resident_bytes();
        head.mphf_g_bytes = head
            .mphf_g_bytes
            .saturating_add(self.store.scripthash.mphf_g_resident_bytes());
        head.mphf_occ_bytes = self.store.scripthash.mphf_occ_resident_bytes();
        ProcessOwnedSizes {
            conf_plans,
            sh_runs: self.sh_run.on_disk_run_count(),
            head,
            h2h_keys,
            fence_runs: self.store.height_fence_run_count(),
            bq_promoted: self.block_queue_promoted_count(),
            wloc_packs: mem.wloc_packs,
            wloc_pairs: mem.wloc_pairs,
            wloc_bytes: mem.wloc_bytes,
            heap: HeapMeters::default(),
        }
    }

    /// The IBD heap meters for the perf line. Takes the spend-delta and
    /// header-plan locks; call from the ~5s publish, not per wave.
    pub fn heap_meters(&self) -> HeapMeters {
        let mem = process_mem_stats::load();
        let spend = self.store.txs.spend_delta_stats();
        HeapMeters {
            pin_est: mem.pin_est,
            pin_maps: mem.pin_maps,
            decoded_blocks: mem.decoded_blocks,
            decoded: mem.decoded,
            spend_notes: spend.notes_bytes,
            spend_dir: spend.directory_bytes,
            conf_plans: self.confirm_parents.header_plan_bytes(),
        }
    }

    /// Rebuild durable `tx.head` from every Class A body (idempotent).
    ///
    /// Prefer **deleting `tx.head`** and reopening the store:
    /// [`Store::open`] / [`Query::open_or_create`] recreates an empty head and
    /// runs a full rebuild automatically. This method is for in-process recovery
    /// without a reopen (inserts only missing probe entries).
    ///
    /// `on_progress(done_bodies, total_bodies, inserted)` for operator logs.
    pub fn backfill_tx_index(
        &self,
        on_progress: impl FnMut(u64, u64, u64),
    ) -> Result<u64, QueryError> {
        self.store.txs.backfill_head(on_progress)
    }

    /// Class A tx body count (for backfill heuristics / logs).
    pub fn tx_body_count(&self) -> u64 {
        self.store.txs.count()
    }

    /// Confirm thread: refresh the scripthash-run and owned-size counters.
    pub fn publish_progress_snapshots(&self) {
        let runs = self.scripthash_run_count();
        self.sh_runs_published.store(runs, AtomicOrdering::Relaxed);
        let owned = ProcessOwnedSizes {
            heap: self.heap_meters(),
            ..self.process_owned_size_snapshot()
        };
        self.owned_sizes_published.store(Arc::new(owned));
    }

    pub fn published_scripthash_run_count(&self) -> usize {
        self.sh_runs_published.load(AtomicOrdering::Relaxed)
    }

    pub fn published_owned_sizes(&self) -> ProcessOwnedSizes {
        **self.owned_sizes_published.load()
    }

    /// Durable `tx.head` occupied slots (for backfill heuristics / logs).
    pub fn tx_head_occupied(&self) -> u64 {
        self.store.txs.head_occupied()
    }

    /// Thin scripthash create row count (diagnostic / tip-mode logs).
    pub fn scripthash_entry_count(&self) -> u64 {
        self.store.scripthash.entry_count()
    }

    pub fn tip_height(&self) -> Option<Height> {
        self.store.tip_height()
    }

    /// Minimum tip advance between in-process io_uring recovers.
    pub const URING_RECOVER_MIN_TIP_GAP: u32 = 1000;

    pub fn uring_recover(&self, reason: &'static str) -> UringRecover {
        let tip = self.tip_height().map(|h| h.0).unwrap_or(0);
        loop {
            let last = self.uring_recover_tip.load(AtomicOrdering::Acquire);
            let last_opt = if last == u32::MAX { None } else { Some(last) };
            if !uring_recover_credit(last_opt, tip) {
                return UringRecover::Exhausted;
            }
            if self
                .uring_recover_tip
                .compare_exchange(last, tip, AtomicOrdering::AcqRel, AtomicOrdering::Acquire)
                .is_ok()
            {
                rbitcoin_log::warn!("ibd: uring recover tip={tip} reason={reason}");
                return UringRecover::Recovered;
            }
        }
    }

    /// Take recover credit, or abort. Returns only after a credited recover.
    pub fn uring_recover_or_abort(&self, reason: &'static str) {
        match self.uring_recover(reason) {
            UringRecover::Recovered => {}
            UringRecover::Exhausted => {
                let msg = format!("recover credit exhausted on {reason}");
                rbitcoin_store::abort_uring_unusable(&msg);
            }
        }
    }

    /// Highest height on the RAM fence. Not the in-flight prune HWM
    /// ([`Self::drain_and_fence_hi`] — drain can lag this).
    pub fn fence_tip_height(&self) -> Option<u32> {
        self.store.fence_tip_height()
    }

    pub fn tip_header_fk(&self) -> Result<Option<Fk>, QueryError> {
        match self.tip_height() {
            None => Ok(None),
            Some(h) => Ok(self.store.confirmed.get(h)?),
        }
    }

    pub fn put_header(&self, rec: &HeaderRecord) -> Result<Fk, QueryError> {
        self.store.put_header(rec)
    }

    pub fn get_header(&self, fk: Fk) -> Result<HeaderRecord, QueryError> {
        self.store.get_header(fk)
    }

    pub fn get_header_by_hash(
        &self,
        hash: &[u8; 32],
    ) -> Result<Option<(Fk, HeaderRecord)>, QueryError> {
        crate::chain_view::note_header_lookup();
        if let Some(v) = self.confirm_parents.get_header_by_hash(hash) {
            return Ok(Some(v));
        }
        self.store.get_header_by_hash(hash)
    }

    /// Header tx list: parent cache (load) then store.
    pub fn header_tx_fks(
        &self,
        header_fk: Fk,
        hash: Option<&[u8; 32]>,
    ) -> Result<Option<Vec<Fk>>, QueryError> {
        if let Some(h) = hash {
            if let Some(fks) = self.confirm_parents.get_tx_fks_for_hash(h) {
                return Ok(Some(fks));
            }
        }
        self.store.header_txs.get_list(header_fk)
    }

    /// Load tx row from Class A store.
    pub fn get_tx(&self, fk: Fk) -> Result<TxRecord, QueryError> {
        self.store.get_tx(fk)
    }

    pub fn get_txstat(&self, fk: Fk) -> Result<Option<rbitcoin_store::TxStatRow>, QueryError> {
        self.store.get_txstat(fk)
    }

    pub fn get_tx_by_txid(&self, txid: &[u8; 32]) -> Result<Option<(Fk, TxRecord)>, QueryError> {
        if let Some(fk) = self.lookup_tx_fk(txid)? {
            return Ok(Some((fk, self.get_tx(fk)?)));
        }
        Ok(None)
    }

    /// Input `i` of a tx row (packed full body via txid→fk).
    ///
    /// Prefer [`Self::tx_input_at_fk`] when the create fk is known (packed Class A
    /// with `tx.head` off).
    pub fn tx_input(&self, tx: &TxRecord, i: u32) -> Result<InputRecord, QueryError> {
        if i >= tx.input_count {
            return Err(StoreError::NotFound);
        }
        let fk = self.lookup_tx_fk(&tx.txid)?.ok_or(StoreError::NotFound)?;
        self.tx_input_at_fk(fk, tx, i)
    }

    /// Input `i` keyed by known create fk (packed body, no head required).
    pub fn tx_input_at_fk(
        &self,
        create_fk: Fk,
        tx: &TxRecord,
        i: u32,
    ) -> Result<InputRecord, QueryError> {
        if i >= tx.input_count {
            return Err(StoreError::NotFound);
        }
        if let Some(inputs) = self.seqsigwit_cached_inputs(create_fk, tx.input_count)? {
            return inputs.get(i as usize).cloned().ok_or(StoreError::NotFound);
        }
        self.require_seqsigwit_fk(create_fk)?;
        let (_, inputs, _) = match self.store.get_tx_full(create_fk) {
            Ok(v) => v,
            Err(StoreError::NotFound) if self.prune_seqsigwit() => {
                let height = self.store.tx_height_get(create_fk)?.unwrap_or(0);
                return Err(StoreError::Pruned { height });
            }
            Err(e) => return Err(e),
        };
        inputs.get(i as usize).cloned().ok_or(StoreError::NotFound)
    }

    pub fn tx_prevouts_for_fk(&self, fk: Fk) -> Result<Vec<(Fk, u32)>, QueryError> {
        match self.store.get_tx_meta_and_prevouts(fk) {
            Ok((_, prevs)) => Ok(prevs),
            Err(StoreError::NotFound) if self.prune_seqsigwit() => {
                let tx = self.get_tx(fk)?;
                let Some(inputs) = self.seqsigwit_cached_inputs(fk, tx.input_count)? else {
                    let height = self.store.tx_height_get(fk)?.unwrap_or(0);
                    return Err(StoreError::Pruned { height });
                };
                Ok(inputs
                    .iter()
                    .map(|i| (i.create_fk(), i.prev_index()))
                    .collect())
            }
            Err(e) => Err(e),
        }
    }

    /// Output `vout` of a tx row (run-addressed).
    pub fn tx_output(&self, tx: &TxRecord, vout: u32) -> Result<OutputRecord, QueryError> {
        if vout >= tx.output_count {
            return Err(StoreError::NotFound);
        }
        if let Some(fk) = self.lookup_tx_fk(&tx.txid)? {
            return self.tx_output_at_fk(fk, vout);
        }
        Err(StoreError::NotFound)
    }

    /// Output at `vout` for a known create fk (packed Class A works without
    /// head): one body read, that output decoded alone.
    pub fn tx_output_at_fk(&self, create_fk: Fk, vout: u32) -> Result<OutputRecord, QueryError> {
        self.tx_outputs_at_fk(create_fk, &[vout])?
            .pop()
            .map(|(_, out)| out)
            .ok_or(StoreError::NotFound)
    }

    /// Outputs at `vouts` for a known create fk, in ascending vout order:
    /// one body read, only those outputs decoded. A vout past the output
    /// count is left out.
    pub fn tx_outputs_at_fk(
        &self,
        create_fk: Fk,
        vouts: &[u32],
    ) -> Result<Vec<(u32, OutputRecord)>, QueryError> {
        self.store.get_tx_outputs_at(create_fk, vouts)
    }

    /// The outputs at `vouts` of a parent on the connected chain, for a
    /// prevout reader: tip-only fk resolve (`txid.body` verify, no decode)
    /// that also yields the create height, then one body read decoding
    /// only those outputs. A vout past the output count is left out.
    /// `None` when `txid` has no row on the best chain or the tx index is
    /// off. Mempool accept and the block proposal check share this.
    pub fn connected_tx_outputs_at(
        &self,
        txid: &[u8; 32],
        vouts: &[u32],
    ) -> Result<Option<ConnectedOutputs>, QueryError> {
        if !self.tx_index_enabled() {
            return Ok(None);
        }
        let Some((fk, height)) = self.store.get_fk_by_txid_tip_height(txid)? else {
            return Ok(None);
        };
        let outs = self.store.get_tx_outputs_at(fk, vouts)?;
        Ok(Some((fk, height, outs)))
    }

    /// Core's coinbase test for a create on the best chain: `fk` is the first
    /// tx of the block at `height`. Class C dense tables only; no body read.
    pub fn is_coinbase_create(&self, fk: Fk, height: u32) -> Result<bool, QueryError> {
        Ok(self.store.coinbase_fk_at_heights(&[height])?.get(&height) == Some(&fk))
    }

    /// Strong (best-chain confirmed) spenders only.
    pub fn spenders(
        &self,
        out_txid: &[u8; 32],
        out_index: u32,
    ) -> Result<Vec<PointRecord>, QueryError> {
        self.store.spenders(out_txid, out_index)
    }

    pub fn spenders_at(
        &self,
        out_txid: &[u8; 32],
        out_index: u32,
        tip: Option<u32>,
    ) -> Result<Vec<PointRecord>, QueryError> {
        self.store.spenders_at(out_txid, out_index, tip)
    }

    /// [`Self::spenders_at`] for a create the caller already resolved.
    pub fn spenders_at_fk(
        &self,
        out_txid: &[u8; 32],
        create_fk: Fk,
        out_index: u32,
        tip: Option<u32>,
    ) -> Result<Vec<PointRecord>, QueryError> {
        self.store
            .spenders_at_fk(out_txid, create_fk, out_index, tip)
    }

    /// See [`rbitcoin_store::Store::first_strong_spenders_at_range`].
    pub fn first_strong_spenders_at_range(
        &self,
        out_txid: &[u8; 32],
        start: u32,
        end: u32,
        tip: Option<u32>,
    ) -> Result<Vec<Option<(PointRecord, u32)>>, QueryError> {
        self.store
            .first_strong_spenders_at_range(out_txid, start, end, tip)
    }

    pub fn spenders_raw(
        &self,
        out_txid: &[u8; 32],
        out_index: u32,
    ) -> Result<Vec<PointRecord>, QueryError> {
        self.store.spenders_raw(out_txid, out_index)
    }

    /// True if the full block body is in Class A (`header_txs` present).
    ///
    /// Does **not** walk the confirmed chain: that is O(tip) per call, and it
    /// froze IBD when thousands of header-only rows existed. Callers that need
    /// "confirmed or archived" should check the height index / tip first.
    pub fn is_block_archived(&self, hash: &[u8; 32]) -> Result<bool, QueryError> {
        let Some((fk, _)) = self.get_header_by_hash(hash)? else {
            return Ok(false);
        };
        self.header_has_class_a_body(fk.0)
    }

    /// Class A body present for this header fk (no hash-head probe).
    ///
    /// Load-split uses BQ-stamped `header_fk`. `0` is never archived.
    pub fn header_has_class_a_body(&self, header_fk: u64) -> Result<bool, QueryError> {
        let Some(fk) = Fk::new(header_fk) else {
            return Ok(false);
        };
        self.store.header_txs.has_body(fk)
    }

    /// Install the confirm-write sender while `ibd-confirm-write` is alive.
    /// Archive body clears then run on that thread.
    pub fn attach_confirm_write(&self, tx: std::sync::mpsc::SyncSender<crate::ConfirmWriteMsg>) {
        *self.confirm_write.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
    }

    /// Drop the sender when `ibd-confirm-write` exits so a later clear does
    /// not wait on a thread that is gone. The writer paced its barriers, so
    /// the one it left owed runs here.
    pub fn detach_confirm_write(&self) {
        *self.confirm_write.lock().unwrap_or_else(|e| e.into_inner()) = None;
        if let Err(e) = self.seal_owed_tip() {
            rbitcoin_log::warn!("store: IBD tip flush failed as the confirm writer left: {e}");
        }
    }

    /// A stored body whose first create fk is not above its parent's last fk
    /// (or whose parent has no stored body) is cleared, with every later body
    /// on that prefix, before confirm plans it.
    ///
    /// Headers with no stored body are skipped without reading `header.body`.
    /// Returns whether any body was cleared.
    #[doc(hidden)]
    pub fn clear_stale_archived_bodies(&self, header_fks: &[Fk]) -> Result<bool, QueryError> {
        let mut cleared = false;
        for &hfk in header_fks {
            let Some((first, _n)) = self.store.header_txs.get_range(hfk)? else {
                continue;
            };
            let rec = self.store.headers.get(hfk)?;
            if rec.prev_fk.is_null() {
                continue;
            }
            let stale = match self.store.header_txs.get_range(rec.prev_fk)? {
                None => true,
                Some((pfirst, pn)) => first.0 <= pfirst.0.saturating_add(u64::from(pn - 1)),
            };
            if stale && self.clear_archived_body(&rec.hash)? {
                cleared = true;
            }
        }
        Ok(cleared)
    }

    /// Drop Class A body association for `hash` (header row kept; txs not freed).
    ///
    /// Use when reconstruct fails header checks (merkle mismatch): peer re-getdata
    /// can supply a good body for the same block hash.
    pub fn clear_archived_body(&self, hash: &[u8; 32]) -> Result<bool, QueryError> {
        debug_assert!(
            !rbitcoin_store::coord_shared_lock_held(),
            "archived clear waits while the coordinator holds shared"
        );
        let tx = self
            .confirm_write
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(tx) = tx {
            let (reply_tx, reply_rx) = std::sync::mpsc::channel();
            tx.send(crate::ConfirmWriteMsg::ClearArchived {
                hash: *hash,
                reply: reply_tx,
            })
            .map_err(|_| StoreError::Cancelled("confirm write stopped"))?;
            return reply_rx
                .recv()
                .map_err(|_| StoreError::Cancelled("confirm write stopped"))?;
        }
        self.clear_archived_body_here(hash)
    }

    /// Descendant header suffix of `hash` (including `hash` itself), without
    /// taking `tip_commit`. `None` when `hash` is not in `header.body`.
    #[doc(hidden)]
    pub fn archived_body_suffix_of(&self, hash: &[u8; 32]) -> Result<Option<Vec<Fk>>, QueryError> {
        let Some((fk, _)) = self.get_header_by_hash(hash)? else {
            return Ok(None);
        };
        Ok(Some(self.store.header_body_suffix(fk)?))
    }

    /// Clear every stored body in `suffix` and flush if any changed.
    /// Caller holds `tip_commit` when running on the confirm-write thread.
    #[doc(hidden)]
    pub fn clear_archived_bodies_locked(&self, suffix: &[Fk]) -> Result<bool, QueryError> {
        let write = rbitcoin_store::ClassCWrite::new();
        let mut cleared = false;
        for &header_fk in suffix {
            if self.store.header_txs.clear_body(&write, header_fk)? {
                cleared = true;
            }
        }
        if cleared {
            // The flush writes every dirty range, not just this one: sync
            // the creates they name first.
            self.store.flush_header_archive()?;
        }
        Ok(cleared)
    }

    /// Clear on the calling thread. The confirm-write thread calls
    /// [`Self::archived_body_suffix_of`] outside `tip_commit` and then
    /// [`Self::clear_archived_bodies_locked`] inside it. With no sender
    /// installed (unit tests, before the engine) [`Self::clear_archived_body`]
    /// calls this inline.
    ///
    /// The named header and every later header on that prefix lose their
    /// body in this call, including when the named header's own range is
    /// already gone.
    #[doc(hidden)]
    pub fn clear_archived_body_here(&self, hash: &[u8; 32]) -> Result<bool, QueryError> {
        let Some(suffix) = self.archived_body_suffix_of(hash)? else {
            return Ok(false);
        };
        self.clear_archived_bodies_locked(&suffix)
    }

    /// Total headers with a Class A body on disk (durable, any prior run).
    pub fn archived_block_count(&self) -> Result<u64, QueryError> {
        self.store.archived_block_count()
    }

    /// IBD seeding climbs this many ancestors looking for a heavier sibling.
    /// Startup's heavier-chain check climbs to genesis instead.
    #[doc(hidden)]
    pub const RESUME_ANCESTOR_HOPS: u32 = 32;

    /// Rebuild the post-tip work path from durable headers + Class A bodies.
    ///
    /// Builds a prev→children map over all header rows and walks the
    /// most-work path for IBD ordered seeding.
    ///
    /// Prefer a **sibling of the confirmed tip** under tip’s parent when that
    /// sibling’s header subtree has **strictly more work** than tip’s own
    /// subtree (depth breaks remaining ties; Class A body only after that).
    /// Otherwise walk tip→children as before. Caps at `max` entries.
    pub fn resume_work_path_after_tip(
        &self,
        tip_hash: [u8; 32],
        tip_height: u32,
        max: usize,
    ) -> Result<Vec<ResumeWorkEntry>, QueryError> {
        self.resume_work_path_after_tip_excluding(tip_hash, tip_height, max, &[])
    }

    /// Like [`Self::resume_work_path_after_tip`] but omit `exclude` hashes from
    /// the child graph (invalid subtrees do not win most-work ranking).
    ///
    /// The sibling search climbs at most 32 ancestors.
    pub fn resume_work_path_after_tip_excluding(
        &self,
        tip_hash: [u8; 32],
        tip_height: u32,
        max: usize,
        exclude: &[[u8; 32]],
    ) -> Result<Vec<ResumeWorkEntry>, QueryError> {
        self.resume_work_path_limited(
            tip_hash,
            tip_height,
            max,
            exclude,
            Self::RESUME_ANCESTOR_HOPS,
        )
    }

    /// True when any stored header path has more work than the confirmed tip.
    ///
    /// The sibling search climbs to genesis. IBD seeding keeps the 32-hop cap;
    /// startup uses this so a deep stored fork still stays in catch-up.
    /// A tip hash with no header row is an empty path (`Ok(false)`). A path
    /// through an `exclude` hash (a known-invalid block) does not count.
    pub fn has_heavier_header_chain_than_tip(
        &self,
        tip_hash: [u8; 32],
        tip_height: u32,
        exclude: &[[u8; 32]],
    ) -> Result<bool, QueryError> {
        let path = self.resume_work_path_limited(tip_hash, tip_height, 1, exclude, u32::MAX)?;
        Ok(!path.is_empty())
    }

    #[doc(hidden)]
    pub fn resume_work_path_limited(
        &self,
        tip_hash: [u8; 32],
        tip_height: u32,
        max: usize,
        exclude: &[[u8; 32]],
        ancestor_hops: u32,
    ) -> Result<Vec<ResumeWorkEntry>, QueryError> {
        if max == 0 {
            return Ok(Vec::new());
        }
        let Some((tip_fk, _)) = self.get_header_by_hash(&tip_hash)? else {
            return Ok(Vec::new());
        };
        let n = self.store.header_count();
        if n == 0 {
            return Ok(Vec::new());
        }

        let index = Self::resume_index_children(&self.store, n, exclude)?;
        let mut score_memo: U64Map<(bitcoin::Work, u32)> = U64Map::default();
        let best_sib = self.resume_nearest_better_sib(
            tip_fk,
            tip_height,
            &index,
            &mut score_memo,
            ancestor_hops,
        )?;
        self.resume_walk_best_kids(tip_fk, tip_height, max, best_sib, &index, &mut score_memo)
    }

    #[doc(hidden)]
    pub fn resume_index_children(
        store: &rbitcoin_store::Store,
        n: u64,
        exclude: &[[u8; 32]],
    ) -> Result<ResumeHeaderIndex, QueryError> {
        let mut bits = vec![0u32; n as usize];
        let mut prevs = vec![0u64; n as usize];
        let mut hashes = vec![[0u8; 32]; n as usize];
        let mut excluded = Vec::new();
        store.headers.for_each_record_through(n, |fk, rec| {
            let i = (fk.0 - 1) as usize;
            let Some(slot) = bits.get_mut(i) else {
                return Err(StoreError::Corrupt("resume header fk"));
            };
            *slot = rec.bits;
            let Some(slot) = prevs.get_mut(i) else {
                return Err(StoreError::Corrupt("resume header fk"));
            };
            *slot = rec.prev_fk.0;
            hashes[i] = rec.hash;
            if exclude.contains(&rec.hash) {
                excluded.push(fk.0);
            }
            Ok(())
        })?;
        ResumeHeaderIndex::new(bits, prevs, hashes, &excluded)
    }

    #[doc(hidden)]
    pub fn resume_parent(index: &ResumeHeaderIndex, fk: Fk) -> Option<u64> {
        let i = fk.0.checked_sub(1)? as usize;
        Fk::new(*index.prevs.get(i)?).map(|p| p.0)
    }

    #[doc(hidden)]
    pub fn resume_nearest_better_sib(
        &self,
        tip_fk: Fk,
        tip_height: u32,
        index: &ResumeHeaderIndex,
        score_memo: &mut U64Map<(bitcoin::Work, u32)>,
        ancestor_hops: u32,
    ) -> Result<Option<ResumeSibPick>, QueryError> {
        let mut best_sib: Option<ResumeSibPick> = None;
        let mut path_fk = tip_fk;
        let mut path_h = tip_height;
        for _ in 0..ancestor_hops {
            let Some(parent_fk) = Self::resume_parent(index, path_fk) else {
                break;
            };
            let (path_sub_w, _path_sub_d) = Self::resume_subtree_score(index, path_fk, score_memo)?;
            for (fk, hash) in index.children(parent_fk) {
                if fk == path_fk {
                    continue;
                }
                let has_body = self.store.header_txs.has_body(fk)?;
                let (sub_w, sub_d) = Self::resume_subtree_score(index, fk, score_memo)?;
                if sub_w <= path_sub_w {
                    continue;
                }
                let take = match best_sib {
                    None => true,
                    Some((best_fk, _, best_body, _, _)) => {
                        let (best_w, best_d) =
                            Self::resume_subtree_score(index, best_fk, score_memo)?;
                        if sub_w != best_w {
                            sub_w > best_w
                        } else if sub_d != best_d {
                            sub_d > best_d
                        } else if has_body != best_body {
                            has_body && !best_body
                        } else {
                            fk.0 > best_fk.0
                        }
                    }
                };
                if take {
                    let parent_hash = self.get_header(Fk(parent_fk))?.hash;
                    best_sib = Some((fk, hash, has_body, path_h, parent_hash));
                }
            }
            if best_sib.is_some() {
                break;
            }
            if path_h == 0 {
                break;
            }
            path_h = path_h.saturating_sub(1);
            path_fk = Fk(parent_fk);
        }
        Ok(best_sib)
    }

    #[doc(hidden)]
    pub fn resume_walk_best_kids(
        &self,
        tip_fk: Fk,
        tip_height: u32,
        max: usize,
        best_sib: Option<ResumeSibPick>,
        index: &ResumeHeaderIndex,
        score_memo: &mut U64Map<(bitcoin::Work, u32)>,
    ) -> Result<Vec<ResumeWorkEntry>, QueryError> {
        let mut out = Vec::with_capacity(max.min(4096));
        let (mut cur_fk, mut height, mut prev_hash) =
            if let Some((fk, hash, has_body, sib_h, parent)) = best_sib {
                out.push(ResumeWorkEntry {
                    height: sib_h,
                    hash,
                    prev_hash: parent,
                    header_fk: fk,
                    has_body,
                });
                (fk, sib_h, hash)
            } else {
                (tip_fk, tip_height, self.get_header(tip_fk)?.hash)
            };

        while out.len() < max {
            let mut best: Option<(Fk, [u8; 32], bool, bitcoin::Work, u32)> = None;
            for (fk, hash) in index.children(cur_fk.0) {
                let has_body = self.store.header_txs.has_body(fk)?;
                let (sub_work, depth) = Self::resume_subtree_score(index, fk, score_memo)?;
                let take = match best {
                    None => true,
                    Some((best_fk, _, best_body, best_w, best_d)) => {
                        if sub_work != best_w {
                            sub_work > best_w
                        } else if depth != best_d {
                            depth > best_d
                        } else if has_body != best_body {
                            has_body && !best_body
                        } else {
                            fk.0 > best_fk.0
                        }
                    }
                };
                if take {
                    best = Some((fk, hash, has_body, sub_work, depth));
                }
            }
            let Some((fk, hash, has_body, _, _)) = best else {
                break;
            };
            height = height.saturating_add(1);
            out.push(ResumeWorkEntry {
                height,
                hash,
                prev_hash,
                header_fk: fk,
                has_body,
            });
            prev_hash = hash;
            cur_fk = fk;
        }
        Ok(out)
    }

    /// Max path work and depth under `root` (including root header work).
    ///
    /// Used by [`Self::resume_work_path_after_tip`] to prefer most-work children
    /// over body-only archived losers. Work comes from `nBits` captured while
    /// the child index was built.
    ///
    /// **Iterative** post-order walk into a **shared** `memo` (one map per resume):
    /// recursive DFS overflows the stack on a long header band, and a fresh memo
    /// per call is O(depth²).
    ///
    /// Gray (`on_stack`) nodes are not re-pushed, so a `prev_fk` cycle cannot
    /// spin the walk.
    pub fn resume_subtree_score(
        index: &ResumeHeaderIndex,
        root: Fk,
        memo: &mut U64Map<(bitcoin::Work, u32)>,
    ) -> Result<(bitcoin::Work, u32), QueryError> {
        use bitcoin::{CompactTarget, Target};
        if let Some(&v) = memo.get(&root.0) {
            return Ok(v);
        }
        // false = first visit (push children), true = children done (fold).
        let mut on_stack: U64Set = U64Set::default();
        let mut stack: Vec<(Fk, bool)> = Vec::with_capacity(256);
        stack.push((root, false));
        while let Some((fk, children_done)) = stack.pop() {
            if memo.contains_key(&fk.0) {
                on_stack.remove(&fk.0);
                continue;
            }
            if !children_done {
                if !on_stack.insert(fk.0) {
                    continue;
                }
                stack.push((fk, true));
                for (ck, _) in index.children(fk.0) {
                    if !memo.contains_key(&ck.0) && !on_stack.contains(&ck.0) {
                        stack.push((ck, false));
                    }
                }
                continue;
            }
            on_stack.remove(&fk.0);
            let bits_i = (fk.0 - 1) as usize;
            let bits = index
                .bits
                .get(bits_i)
                .copied()
                .ok_or(StoreError::Corrupt("resume header bits"))?;
            let own = Target::from_compact(CompactTarget::from_consensus(bits)).to_work();
            let mut best_child_w = bitcoin::Work::from_be_bytes([0u8; 32]);
            let mut best_depth = 0u32;
            for (ck, _) in index.children(fk.0) {
                let Some(&(w, d)) = memo.get(&ck.0) else {
                    // Cycle / incomplete child — treat as zero (corrupt graph).
                    continue;
                };
                if w > best_child_w || (w == best_child_w && d > best_depth) {
                    best_child_w = w;
                    best_depth = d;
                }
            }
            memo.insert(fk.0, (own + best_child_w, best_depth.saturating_add(1)));
        }
        memo.get(&root.0).copied().ok_or(StoreError::Corrupt(
            "resume_subtree_score: root missing after walk",
        ))
    }

    /// Flush header rows + Class A body associations (IBD writer durability).
    pub fn flush_header_archive(&self) -> Result<(), QueryError> {
        let _commit = self.lock_tip_commit()?;
        self.store.flush_header_archive()
    }

    /// Ensure a header row exists (no txs). Idempotent by full block hash.
    ///
    /// Write gate: at most one body row per hash; non-null `prev_fk` must match
    /// the parent committed in the block hash (see store `HeaderTable::ensure`).
    /// Used to pipeline header sync so out-of-order bodies resolve parent fk.
    pub fn ensure_header(&self, header: &HeaderRecord) -> Result<Fk, QueryError> {
        // Store gate is authoritative (lock + uniqueness + prev integrity).
        // Skip confirm-parent-cache short-circuit so we never bypass ensure.
        self.store.put_header(header)
    }

    /// Batch [`Self::ensure_header`] (header-sync write path).
    /// `prevs` names each record's parent by hash.
    pub fn ensure_headers(
        &self,
        recs: &[HeaderRecord],
        prevs: &[[u8; 32]],
    ) -> Result<Vec<Fk>, QueryError> {
        self.store.put_headers(recs, prevs)
    }

    pub fn flush(&self) -> Result<(), QueryError> {
        if !self.store.path().exists() {
            return Err(StoreError::NotDirectory(self.store.path().to_path_buf()));
        }
        let _commit = self.lock_tip_commit()?;
        self.store.flush()
    }
}

#[doc(hidden)]
pub fn wire_header(rec: &HeaderRecord, prev_blockhash: BlockHash) -> BlockHeader {
    BlockHeader {
        version: BlockVersion::from_consensus(rec.version),
        prev_blockhash,
        merkle_root: TxMerkleNode::from_byte_array(rec.merkle_root),
        time: rec.timestamp,
        bits: CompactTarget::from_consensus(rec.bits),
        nonce: rec.nonce,
    }
}

#[cfg(all(debug_assertions, feature = "testutil"))]
std::thread_local! {
    static KEEP_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static KEEP_WRITES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static KEEP_TRACE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(all(debug_assertions, feature = "testutil"))]
#[doc(hidden)]
pub fn arm_keep_io_trace() {
    KEEP_TRACE.with(|on| on.set(true));
    KEEP_READS.with(|n| n.set(0));
    KEEP_WRITES.with(|n| n.set(0));
}

#[cfg(all(debug_assertions, feature = "testutil"))]
#[doc(hidden)]
pub fn take_keep_reads() -> u64 {
    KEEP_TRACE.with(|on| on.set(false));
    KEEP_READS.with(|n| n.replace(0))
}

#[cfg(all(debug_assertions, feature = "testutil"))]
#[doc(hidden)]
pub fn take_keep_writes() -> u64 {
    KEEP_TRACE.with(|on| on.set(false));
    KEEP_WRITES.with(|n| n.replace(0))
}

/// On-disk size for the stem-cut log. GiB and MiB use one decimal.
fn fmt_byte_size(n: u64) -> String {
    const GIB: u64 = 1024 * 1024 * 1024;
    const MIB: u64 = 1024 * 1024;
    if n >= GIB {
        let whole = n / GIB;
        let frac = (n % GIB) * 10 / GIB;
        format!("{whole}.{frac} GiB")
    } else if n >= MIB {
        let whole = n / MIB;
        let frac = (n % MIB) * 10 / MIB;
        format!("{whole}.{frac} MiB")
    } else {
        format!("{n} B")
    }
}

fn note_keep_read() {
    #[cfg(all(debug_assertions, feature = "testutil"))]
    KEEP_TRACE.with(|on| {
        if on.get() {
            KEEP_READS.with(|n| n.set(n.get().saturating_add(1)));
        }
    });
}

fn note_keep_write() {
    #[cfg(all(debug_assertions, feature = "testutil"))]
    KEEP_TRACE.with(|on| {
        if on.get() {
            KEEP_WRITES.with(|n| n.set(n.get().saturating_add(1)));
        }
    });
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MerkleProof {
    pub block_height: u32,
    pub pos: usize,
    pub merkle: Vec<[u8; 32]>,
}
