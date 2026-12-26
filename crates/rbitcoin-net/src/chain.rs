//! Shared chain accept path for P2P: tip extension and most-work reorg.
//!
//! Lock order: `connect_lock` then inner maps (`held_bodies`, `confirmed`,
//! `invalidated`, `header_tips`, …). Never acquire `connect_lock` while holding
//! an inner guard.

use crate::cache::BlockCache;
use crate::error::NetError;
use arc_swap::ArcSwap;
use bitcoin::block::Header;
use bitcoin::hashes::Hash;
use bitcoin::{
    Amount, Block, BlockHash, CompactTarget, OutPoint, ScriptBuf, Target, Transaction, TxOut, Txid,
    Work,
};
use rbitcoin_consensus::{
    genesis_block, mine_op_true_signet_paying, try_mine_regtest_paying_bits,
    validate_header_on_parent, ChainParams, Milestone,
};
use rbitcoin_log::{debug, info, warn};
use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::Query;
use rbitcoin_query::{
    accept_and_connect_block_pair_preverified, accept_and_connect_block_preverified,
    confirm_wire_load_from_plan as consensus_load_from_plan, confirm_wire_load_phase_pipelined,
    confirm_write_phase, header_to_record, validate_header, PlanStampOutcome, ScriptOkBatch,
    ScriptPreverified, WireLoadPipeline,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicU64, Ordering};

const DEFAULT_UNRECORDED_WALK_CAP: u32 = 10_000;

#[cfg(debug_assertions)]
thread_local! {
    static UNRECORDED_WALK_CAP: std::cell::Cell<u32> =
        const { std::cell::Cell::new(DEFAULT_UNRECORDED_WALK_CAP) };
}

/// Test cap for [`ChainHub::assemble_side_branch`]. Returns the previous cap.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn set_unrecorded_walk_cap(n: u32) -> u32 {
    UNRECORDED_WALK_CAP.with(|c| c.replace(n))
}

#[inline]
fn unrecorded_walk_cap() -> u32 {
    #[cfg(debug_assertions)]
    {
        UNRECORDED_WALK_CAP.with(std::cell::Cell::get)
    }
    #[cfg(not(debug_assertions))]
    {
        DEFAULT_UNRECORDED_WALK_CAP
    }
}
use std::sync::Arc;
use std::sync::RwLock;
use tokio::sync::{broadcast, Notify};

/// Emitted when the best-chain tip advances (extension or reorg).
#[derive(Debug, Clone)]
pub struct TipEvent {
    pub height: u32,
    pub hash: BlockHash,
    pub header: Header,
    /// New-branch length from `accept_branch` (0 = tip-extend). A disconnect
    /// stores how many blocks came off, which is what makes Electrum rescan.
    /// Announcement skips this hash when the peer already walked past it.
    /// `p2p_sendheaders`: more than 8 → inv, and pause headers.
    pub reorg_branch_len: u32,
}

/// A branch reorg in progress (Core `ActivateBestChainStep`). It holds the
/// template mark, collects the disconnected txs, and keeps the tip events
/// until those txs are back in the pool.
#[doc(hidden)]
pub struct BranchReorg<'a> {
    hold: Option<crate::tx_relay::TemplateHold<'a>>,
    /// The settle window of the connect in progress. A connect that fails
    /// after its tip move leaves it open here, so reads stay held until the
    /// branch has restored the old tip and its pool.
    window: Option<std::rc::Rc<crate::tx_relay::SettleWindow>>,
    gone: Vec<Transaction>,
    tips: Vec<TipEvent>,
}

impl<'a> BranchReorg<'a> {
    /// Keep `window` as the branch's window of the connect in progress, or
    /// let it go with `None` once the connect has stripped the pool. Outside
    /// a branch there is nothing to keep.
    fn keep_window(
        reorg: Option<&mut Self>,
        window: Option<std::rc::Rc<crate::tx_relay::SettleWindow>>,
    ) {
        if let Some(r) = reorg {
            r.window = window;
        }
    }

    /// No template hold, so pool maintenance is not deferred.
    #[doc(hidden)]
    pub fn without_hold() -> Self {
        Self {
            hold: None,
            window: None,
            gone: Vec::new(),
            tips: Vec::new(),
        }
    }
}

#[doc(hidden)]
pub struct HeaderSyncNode {
    pub fk: Fk,
    pub header: Header,
    /// Resolved height. `None` means the ancestor walk hit the cap; children
    /// of that node must not walk again.
    pub height: Option<u32>,
    /// Bits a non-gap child inherits from this header. `None` on a row that
    /// was only remembered, so the child walks once.
    pub min_diff_walk: Option<CompactTarget>,
}

/// One parked body. `waive` is the session bit from the accept that first
/// held it. A later hold of the same hash does not change it.
#[doc(hidden)]
pub struct HeldRow {
    pub block: Arc<Block>,
    pub seq: u64,
    pub waive: bool,
}

/// Never-confirmed side-branch bodies plus first-seen seq (equal-work FIFO).
#[doc(hidden)]
pub struct HeldBodies {
    pub by_hash: HashMap<BlockHash, HeldRow>,
    pub next_seq: u64,
}

impl HeldBodies {
    #[doc(hidden)]
    pub const CAP: usize = 320;
    #[doc(hidden)]
    pub const STALE_BELOW: u32 = 288;
    /// One honest max block. A larger body is not held.
    #[doc(hidden)]
    pub const MAX_BLOCK_SERIALIZED: usize = 4_000_000;

    #[doc(hidden)]
    pub fn new() -> Self {
        Self {
            by_hash: HashMap::new(),
            next_seq: 1,
        }
    }

    #[doc(hidden)]
    pub fn wire_len(block: &Block) -> usize {
        block.total_size()
    }

    #[doc(hidden)]
    pub fn get(&self, hash: &BlockHash) -> Option<&Arc<Block>> {
        self.by_hash.get(hash).map(|row| &row.block)
    }

    /// Session waive bit recorded with the first hold. Absent is strict.
    #[doc(hidden)]
    pub fn waive(&self, hash: &BlockHash) -> bool {
        self.hold_waive(hash).unwrap_or(false)
    }

    /// `Some` when this hash is held. The bool is that hold's waive bit.
    #[doc(hidden)]
    pub fn hold_waive(&self, hash: &BlockHash) -> Option<bool> {
        self.by_hash.get(hash).map(|row| row.waive)
    }

    #[allow(clippy::len_without_is_empty)]
    #[doc(hidden)]
    pub fn len(&self) -> usize {
        self.by_hash.len()
    }

    #[doc(hidden)]
    pub fn contains(&self, hash: &BlockHash) -> bool {
        self.by_hash.contains_key(hash)
    }

    #[doc(hidden)]
    pub fn keys(&self) -> impl Iterator<Item = BlockHash> + '_ {
        self.by_hash.keys().copied()
    }

    #[doc(hidden)]
    pub fn blocks(&self) -> impl Iterator<Item = &Block> + '_ {
        self.by_hash.values().map(|row| row.block.as_ref())
    }

    #[doc(hidden)]
    pub fn entries(&self) -> impl Iterator<Item = (BlockHash, &Block)> + '_ {
        self.by_hash.iter().map(|(h, row)| (*h, row.block.as_ref()))
    }

    #[doc(hidden)]
    pub fn seq(&self, hash: BlockHash) -> u64 {
        self.by_hash
            .get(&hash)
            .map(|row| row.seq)
            .unwrap_or(u64::MAX)
    }

    #[doc(hidden)]
    pub fn insert(&mut self, block: Arc<Block>, keep: &HashSet<BlockHash>, waive: bool) {
        let hash = block.block_hash();
        if let Some(row) = self.by_hash.get_mut(&hash) {
            // A later trusted-session hold may waive. A local hold does not clear it.
            if waive {
                row.waive = true;
            }
            return;
        }
        let nbytes = Self::wire_len(&block);
        if nbytes > Self::MAX_BLOCK_SERIALIZED {
            return;
        }
        while self.by_hash.len() >= Self::CAP {
            let victim = self
                .by_hash
                .iter()
                .filter(|(h, _)| !keep.contains(*h))
                .min_by_key(|(_, row)| row.seq)
                .map(|(h, _)| *h)
                .or_else(|| {
                    self.by_hash
                        .iter()
                        .min_by_key(|(_, row)| row.seq)
                        .map(|(h, _)| *h)
                });
            if let Some(k) = victim {
                self.by_hash.remove(&k);
            } else {
                break;
            }
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        self.by_hash.insert(hash, HeldRow { block, seq, waive });
    }

    #[doc(hidden)]
    pub fn remove(&mut self, hash: &BlockHash) {
        self.by_hash.remove(hash);
    }
}

/// Dial and reconsider hints. Not a validity set: the oldest drops at the cap.
#[doc(hidden)]
pub const FORK_TIP_CAP: usize = 64;

#[doc(hidden)]
pub struct ForkTips {
    pub tips: VecDeque<BlockHash>,
}

impl ForkTips {
    #[doc(hidden)]
    pub fn new() -> Self {
        Self {
            tips: VecDeque::new(),
        }
    }

    #[doc(hidden)]
    pub fn insert(&mut self, hash: BlockHash) {
        if self.tips.contains(&hash) {
            return;
        }
        if self.tips.len() == FORK_TIP_CAP {
            self.tips.pop_front();
        }
        self.tips.push_back(hash);
    }

    #[doc(hidden)]
    pub fn remove(&mut self, hash: &BlockHash) {
        self.tips.retain(|h| h != hash);
    }

    #[doc(hidden)]
    pub fn iter(&self) -> impl Iterator<Item = BlockHash> + '_ {
        self.tips.iter().copied()
    }
}

/// Block bodies some session asked a peer for, hub-wide. Header-path fetch
/// and `getdata` skip a hash in here. Every entry is put in by a
/// [`BlockAsk`]; the set clears at [`Self::CAP`] because a rejected body's
/// kept ask ([`ChainHub::settle_rejected_ask`]) has no other release.
#[doc(hidden)]
#[derive(Default)]
pub struct AskedBlocks {
    asks: RwLock<Asks>,
    /// Bodies whose last ask ended so far.
    released: AtomicU64,
}

#[derive(Default)]
struct Asks {
    /// Live asks per hash, as Core keeps one in-flight entry per peer.
    live: HashMap<BlockHash, u32>,
    /// Clears at the cap so far. An ask from an earlier one holds nothing.
    clears: u64,
}

impl AskedBlocks {
    const CAP: usize = 4096;

    fn hold(self: &Arc<Self>, asks: &mut Asks, hash: BlockHash) -> BlockAsk {
        if asks.live.len() >= Self::CAP && !asks.live.contains_key(&hash) {
            asks.live.clear();
            asks.clears += 1;
        }
        *asks.live.entry(hash).or_default() += 1;
        BlockAsk {
            hash,
            clear: asks.clears,
            asked: Some(Arc::clone(self)),
        }
    }

    /// A new ask, or `None` when one is already out for `hash`.
    fn claim(self: &Arc<Self>, hash: BlockHash) -> Option<BlockAsk> {
        let mut g = self.asks.write().unwrap();
        if g.live.contains_key(&hash) {
            return None;
        }
        Some(self.hold(&mut g, hash))
    }

    /// An ask for `hash` whether or not another is already out.
    fn ask(self: &Arc<Self>, hash: BlockHash) -> BlockAsk {
        self.hold(&mut self.asks.write().unwrap(), hash)
    }

    fn contains(&self, hash: &BlockHash) -> bool {
        self.asks.read().unwrap().live.contains_key(hash)
    }

    fn snapshot(&self) -> HashSet<BlockHash> {
        self.asks.read().unwrap().live.keys().copied().collect()
    }
}

/// One body ask on [`AskedBlocks`]. Dropping it releases the ask, so a
/// request that ends any way (the body arrived, a mutated copy, a store
/// fault, expiry, the session ended or its task was aborted) lets another
/// peer be asked for the body once no other ask for it is out.
#[doc(hidden)]
pub struct BlockAsk {
    hash: BlockHash,
    clear: u64,
    asked: Option<Arc<AskedBlocks>>,
}

impl BlockAsk {
    pub fn hash(&self) -> BlockHash {
        self.hash
    }

    fn keep_until_wipe(mut self) {
        self.asked = None;
    }
}

impl Drop for BlockAsk {
    fn drop(&mut self) {
        let Some(asked) = self.asked.take() else {
            return;
        };
        let mut g = asked
            .asks
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if g.clears != self.clear {
            return;
        }
        if let std::collections::hash_map::Entry::Occupied(mut live) = g.live.entry(self.hash) {
            *live.get_mut() -= 1;
            if *live.get() == 0 {
                live.remove();
                asked.released.fetch_add(1, Ordering::Release);
            }
        }
    }
}

/// Operator-invalidated hashes and best-chain paths (hashes only, height order).
///
/// Uncapped. Forgetting an invalid hash would make that block acceptable again.
#[doc(hidden)]
pub struct Invalidated {
    pub set: RwLock<HashSet<BlockHash>>,
    pub paths: RwLock<Vec<InvalidPath>>,
    /// Connect failures kept across restart in [`INVALID_FILE`], oldest first.
    /// Operator invalidations are not: their paths are in-process only.
    pub failed: RwLock<Vec<BlockHash>>,
    pub file: std::path::PathBuf,
    /// `failed` holds a mark the last write did not put on disk.
    pub pending: std::sync::atomic::AtomicBool,
}

/// Refusal of a hash already marked invalid. Not a fresh validation result.
const BLOCK_IS_INVALIDATED: &str = "block is invalidated";
/// Core `AcceptBlockHeader` `BLOCK_INVALID_PREV`: the parent is marked
/// invalid. The child is not kept, held, or marked, so `reconsiderblock` of
/// the parent does not bring it back.
const BAD_PREVBLK: &str = "bad-prevblk";

/// Sidecar of connect failures next to `header.adopt`. Not a schema bump.
const INVALID_FILE: &str = "block.invalid";
const INVALID_MAGIC: &[u8; 8] = b"rbtcinv1";
/// Past the cap the oldest kept failure gives way, so the newest survives restart.
const INVALID_FILE_CAP: usize = 4_096;

fn parse_invalid_file(bytes: &[u8]) -> Option<Vec<BlockHash>> {
    let rest = bytes.strip_prefix(INVALID_MAGIC)?;
    let (count, rest) = rest.split_first_chunk::<4>()?;
    let n = u32::from_le_bytes(*count) as usize;
    if n > INVALID_FILE_CAP || rest.len() != n.checked_mul(32)? {
        return None;
    }
    Some(
        rest.as_chunks::<32>()
            .0
            .iter()
            .map(|c| {
                let mut raw = [0u8; 32];
                raw.copy_from_slice(c);
                BlockHash::from_byte_array(raw)
            })
            .collect(),
    )
}

fn write_invalid_file(path: &std::path::Path, hashes: &[BlockHash]) -> bool {
    let mut buf = Vec::with_capacity(12 + 32 * hashes.len());
    buf.extend_from_slice(INVALID_MAGIC);
    buf.extend_from_slice(&(hashes.len() as u32).to_le_bytes());
    for h in hashes {
        buf.extend_from_slice(h.as_byte_array());
    }
    let wrote = rbitcoin_store::file::write_synced_tmp_file(path, |f| {
        std::io::Write::write_all(f, &buf).map_err(|e| rbitcoin_store::StoreError::io(path, e))
    });
    if let Err(e) = &wrote {
        warn!("chain: write {}: {e}", path.display());
    }
    wrote.is_ok()
}

/// The hashes one `invalidateblock` marked, in height order. `connected` when
/// they came off the active chain, so every one passed full validation.
#[derive(Clone)]
#[doc(hidden)]
pub struct InvalidPath {
    pub hashes: Vec<BlockHash>,
    pub connected: bool,
}

impl Invalidated {
    /// Load the connect failures in `store/block.invalid`. A missing file is
    /// none; one that does not parse is none and is replaced on the next write.
    #[doc(hidden)]
    pub fn open(store: &std::path::Path) -> Self {
        let file = store.join(INVALID_FILE);
        let failed = match std::fs::read(&file) {
            Ok(bytes) => parse_invalid_file(&bytes).unwrap_or_else(|| {
                warn!(
                    "chain: {} does not parse; no stored invalid blocks",
                    file.display()
                );
                Vec::new()
            }),
            Err(_) => Vec::new(),
        };
        Self {
            set: RwLock::new(failed.iter().copied().collect()),
            paths: RwLock::new(Vec::new()),
            failed: RwLock::new(failed),
            file,
            pending: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// True once `hash`, and every mark before it, is in the file on disk. A
    /// write that failed before is tried again.
    fn keep_failed(&self, hash: BlockHash) -> bool {
        use std::sync::atomic::Ordering;
        let mut failed = self.failed.write().unwrap();
        if !failed.contains(&hash) {
            if failed.len() >= INVALID_FILE_CAP {
                failed.remove(0);
            }
            failed.push(hash);
        } else if !self.pending.load(Ordering::Acquire) {
            return true;
        }
        let wrote = write_invalid_file(&self.file, &failed);
        self.pending.store(!wrote, Ordering::Release);
        wrote
    }

    /// Drop kept failures that are no longer marked invalid.
    fn prune_failed(&self) {
        let set = self.set.read().unwrap();
        let mut failed = self.failed.write().unwrap();
        let before = failed.len();
        failed.retain(|h| set.contains(h));
        let pending = self.pending.load(std::sync::atomic::Ordering::Acquire);
        if failed.len() != before || pending {
            let wrote = write_invalid_file(&self.file, &failed);
            self.pending
                .store(!wrote, std::sync::atomic::Ordering::Release);
        }
    }
}

/// Header-only tips (`submitheader` / P2P headers): hash → (prev, height).
#[doc(hidden)]
pub struct HeaderTips {
    pub by_hash: HashMap<BlockHash, (BlockHash, u32)>,
}

impl HeaderTips {
    #[doc(hidden)]
    pub fn new() -> Self {
        Self {
            by_hash: HashMap::new(),
        }
    }

    #[doc(hidden)]
    pub fn get(&self, hash: &BlockHash) -> Option<(BlockHash, u32)> {
        self.by_hash.get(hash).copied()
    }

    #[doc(hidden)]
    pub fn height_of(&self, hash: &BlockHash) -> Option<u32> {
        self.get(hash).map(|(_, h)| h)
    }

    #[doc(hidden)]
    pub fn contains(&self, hash: &BlockHash) -> bool {
        self.by_hash.contains_key(hash)
    }

    #[allow(clippy::len_without_is_empty)]
    #[doc(hidden)]
    pub fn len(&self) -> usize {
        self.by_hash.len()
    }

    #[doc(hidden)]
    pub fn insert(&mut self, hash: BlockHash, prev: BlockHash, height: u32) {
        self.by_hash.insert(hash, (prev, height));
    }

    #[doc(hidden)]
    pub fn remove(&mut self, hash: &BlockHash) {
        self.by_hash.remove(hash);
    }

    #[doc(hidden)]
    pub fn evict_one(&mut self) {
        if let Some(k) = self.by_hash.keys().next().copied() {
            self.by_hash.remove(&k);
        }
    }

    #[doc(hidden)]
    pub fn hashes(&self) -> impl Iterator<Item = BlockHash> + '_ {
        self.by_hash.keys().copied()
    }

    #[doc(hidden)]
    pub fn prevs(&self) -> impl Iterator<Item = BlockHash> + '_ {
        self.by_hash.values().map(|(prev, _)| *prev)
    }

    #[doc(hidden)]
    pub fn entries(&self) -> impl Iterator<Item = (BlockHash, u32)> + '_ {
        self.by_hash.iter().map(|(hash, (_, h))| (*hash, *h))
    }
}

/// Mining / GBT knobs. Atomics so façade getters stay lock-free.
#[doc(hidden)]
pub struct MiningKnobs {
    pub block_version: AtomicI32,
    /// Last assembled block: `weight << 32 | txs`. Zero until one is built.
    pub last_block: AtomicU64,
    pub block_min_tx_fee_sat_kvb: AtomicU64,
}

impl MiningKnobs {
    #[doc(hidden)]
    pub fn new() -> Self {
        Self {
            block_version: AtomicI32::new(0),
            last_block: AtomicU64::new(0),
            block_min_tx_fee_sat_kvb: AtomicU64::new(1),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcceptOutcome {
    /// New best tip.
    Accepted { height: u32 },
    /// Already in store / cache.
    AlreadyHave,
    /// Same height competing tip with less or equal work — ignored.
    IgnoredWeaker,
}

/// Core `IsBlockMutated` / `BLOCK_MUTATED` reasons. The header can still be
/// served by an honest body, so the hash is not cached as failed.
///
/// The reason matches exactly, or as the tail of a `consensus:` / `bad block:`
/// / `reconstruct:` line. A substring would treat `signet: no witness
/// commitment` as malleation. That output is in the block hash: Core's
/// `CheckSignetBlockSolution` is `BLOCK_CONSENSUS` and the hash is invalid.
/// Witness bytes with no commitment stay here (`missing witness commitment`);
/// Core reports `unexpected-witness` before the signet check.
const MUTATED_REASONS: &[&str] = &[
    "merkle root mismatch",
    "bad-txnmrklroot",
    "bad-txns-duplicate",
    "merkle mutated by a 64-byte tx",
    "missing witness commitment",
    "witness commitment mismatch",
    "bad-witness-nonce-size",
    "unexpected witness before segwit",
];

fn has_reject_reason(reason: &str, exact: &str) -> bool {
    match reason.strip_suffix(exact) {
        Some("") => true,
        Some(tail) => tail.ends_with(": ") || tail.ends_with(' '),
        None => false,
    }
}

pub fn reject_is_mutated(reason: &str) -> bool {
    let reason = reason.trim().to_ascii_lowercase();
    MUTATED_REASONS
        .iter()
        .any(|exact| has_reject_reason(&reason, exact))
}

/// Core reject token for a mutated copy that reached accept. The early
/// `on_block` drops already log their own tokens.
pub(crate) fn mutated_copy_log_reason(reason: &str) -> &'static str {
    let reason = reason.trim().to_ascii_lowercase();
    if has_reject_reason(&reason, "witness commitment mismatch") {
        "bad-witness-merkle-match"
    } else if has_reject_reason(&reason, "missing witness commitment")
        || has_reject_reason(&reason, "unexpected witness before segwit")
    {
        "unexpected-witness"
    } else if has_reject_reason(&reason, "bad-witness-nonce-size") {
        "bad-witness-nonce-size"
    } else if has_reject_reason(&reason, "bad-txnmrklroot")
        || has_reject_reason(&reason, "merkle root mismatch")
    {
        "bad-txnmrklroot, hashMerkleRoot mismatch"
    } else if has_reject_reason(&reason, "bad-txns-duplicate") {
        "bad-txns-duplicate"
    } else if has_reject_reason(&reason, "merkle mutated by a 64-byte tx") {
        "64-byte transaction without a coinbase"
    } else {
        "unexpected-witness"
    }
}

fn rules_connect_failed(hash: [u8; 32], err: &rbitcoin_consensus::ConsensusError) -> NetError {
    NetError::ConnectFailed {
        hash,
        msg: rbitcoin_consensus::block_reject_reason(err),
        rules: Some(err.clone()),
    }
}

/// Core logs a contextual header reject (`bad-version`, `time-too-new`) with
/// its BIP22 reason. The error keeps the [`rbitcoin_consensus::ConsensusError`].
/// A consensus header failure names the block so it can be marked invalid.
/// A store fault stays a store fault: it must not be cached as `BLOCK_FAILED`.
#[doc(hidden)]
pub fn connect_failed_for_header(hash: [u8; 32], e: NetError) -> NetError {
    match e {
        NetError::Rules(err) => rules_connect_failed(hash, &err),
        NetError::Consensus(msg) => NetError::ConnectFailed {
            hash,
            msg,
            rules: None,
        },
        other => other,
    }
}

#[doc(hidden)]
pub fn header_reject(header: &Header, e: &rbitcoin_query::ConfirmError) -> NetError {
    if e.is_cancelled() {
        return NetError::Cancelled;
    }
    let rules = match e {
        rbitcoin_query::ConfirmError::Store(se) => return NetError::store(se),
        rbitcoin_query::ConfirmError::Rules(rbitcoin_consensus::ConsensusError::Internal(m)) => {
            return NetError::store(m);
        }
        rbitcoin_query::ConfirmError::Rules(r) => r,
    };
    let reason = rbitcoin_consensus::block_reject_reason(rules);
    rbitcoin_log::info_repeated(
        rbitcoin_log::RepeatedInfo::HeaderReject,
        format_args!(
            "{}",
            rbitcoin_consensus::block_reject_log_line(header.block_hash(), &reason)
        ),
    );
    NetError::from_consensus(rules.clone())
}

/// Inputs a connected block spends, excluding the coinbase null prevout.
#[doc(hidden)]
pub fn spent_outpoints(txdata: &[Transaction]) -> Vec<OutPoint> {
    txdata
        .iter()
        .filter(|t| !t.is_coinbase())
        .flat_map(|t| t.input.iter().map(|i| i.previous_output))
        .collect()
}

/// Run a header check that does not open its own collector. The waive bit is
/// the thread cell. The caller set it for this batch, or left it off.
fn soften_parent_header(
    query: &rbitcoin_query::Query,
    header: &Header,
    height: u32,
    check: impl FnOnce() -> Result<(), rbitcoin_consensus::ConsensusError>,
) -> Result<(), rbitcoin_consensus::ConsensusError> {
    let own =
        rbitcoin_query::confirm_run::confirm_waive(query) && !rbitcoin_consensus::collecting();
    let guard = own.then(rbitcoin_consensus::TrustCollect::enter);
    let result = check();
    if own {
        let hash = header.block_hash().to_byte_array();
        let applied = result.is_ok();
        let stopped = result.as_ref().err();
        rbitcoin_query::confirm_run::log_collected_header(hash, height, applied, stopped);
        drop(guard);
    }
    result
}

/// Only a stamp past the two-hour window can become valid, once the clock
/// catches up. A stamp at or below the parent's median never does.
fn rules_are_temporary_time(e: &rbitcoin_consensus::ConsensusError) -> bool {
    matches!(
        rbitcoin_consensus::block_reject_reason(e).as_str(),
        "time-too-new"
    )
}

pub fn accept_err_is_temporary_time(e: &NetError) -> bool {
    if let Some(rules) = e.consensus_rules() {
        return rules_are_temporary_time(rules);
    }
    match e {
        NetError::Consensus(s) | NetError::ConnectFailed { msg: s, .. } => {
            let s = s.to_ascii_lowercase();
            s.contains("time-too-new") || s.contains("timestamp too far in future")
        }
        _ => false,
    }
}

/// Warn-and-apply faults stay retryable so the trusted session can deliver
/// the same block. Hard rejects still stick.
pub fn accept_err_is_warn_and_apply(e: &NetError) -> bool {
    if let Some(rules) = e.consensus_rules() {
        return rbitcoin_consensus::is_warn_and_apply(rules);
    }
    let Some(reason) = (match e {
        NetError::Consensus(s) | NetError::Mutated(s) | NetError::ConnectFailed { msg: s, .. } => {
            Some(s.as_str())
        }
        _ => None,
    }) else {
        return false;
    };
    rbitcoin_consensus::reason_is_warn_and_apply(reason)
}

/// Default tip recency window (24h).
pub const DEFAULT_MAX_TIP_AGE_SECS: u64 = 24 * 60 * 60;

/// IBD fee filter (`p2p_ibd_txrelay.py` `MAX_FEE_FILTER`).
pub const IBD_FEEFILTER_SAT_KVB: u64 = 9_936_506;

/// Stale blocks older than this vs the tip header are not served (`p2p_fingerprint`).
pub const STALE_RELAY_AGE_LIMIT_SECS: u64 = 30 * 24 * 60 * 60;

#[path = "header_report.rs"]
mod header_report;
use header_report::HeaderReport;
pub use header_report::IbdHeaderEpoch;

/// Clears [`ChainHub::script_phase`] even on a panic or early return.
struct ScriptPhaseGuard<'a>(&'a AtomicBool);

impl Drop for ScriptPhaseGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Confirm error → peer-visible error. Shared by the pair's result and a
/// failed candidate's verdict, so both log the same way.
fn connect_error_to_net(
    hub: &ChainHub,
    e: rbitcoin_query::ConfirmError,
    hash: BlockHash,
    height: u32,
) -> NetError {
    match e {
        e if e.is_cancelled() => NetError::Cancelled,
        rbitcoin_query::ConfirmError::Rules(rbitcoin_consensus::ConsensusError::Internal(m)) => {
            rbitcoin_log::warn!("tip connect {hash} @ {height}: pipeline fault: {m}");
            NetError::store(m)
        }
        rbitcoin_query::ConfirmError::Rules(e) => {
            let reason = rbitcoin_consensus::block_reject_reason(&e);
            rbitcoin_log::info!(
                "{}",
                rbitcoin_consensus::block_reject_log_line(hash, &reason)
            );
            if reject_is_mutated(&reason) {
                NetError::Mutated(reason)
            } else {
                NetError::Rules(e)
            }
        }
        rbitcoin_query::ConfirmError::Store(se) => {
            rbitcoin_log::warn!("tip connect {hash} @ {height}: store fault: {se}");
            hub.chain_store_error(se)
        }
    }
}

#[derive(Default)]
enum IbdTipPhase {
    #[default]
    Idle,
    Active(Vec<std::sync::Weak<TipRead>>),
    Aborted,
}

#[derive(Default)]
struct IbdTipGate {
    phase: ArcSwap<IbdTipPhase>,
    requested: Notify,
}

#[derive(Default)]
struct TipRead {
    drained: std::sync::OnceLock<bool>,
    ready: Notify,
    blocking: Option<std::sync::mpsc::Sender<()>>,
}

impl TipRead {
    fn complete(&self, drained: bool) {
        if self.drained.set(drained).is_ok() {
            self.ready.notify_one();
            if let Some(tx) = &self.blocking {
                let _ = tx.send(());
            }
        }
    }

    fn result(&self) -> Result<(), NetError> {
        match self.drained.get() {
            Some(true) => Ok(()),
            Some(false) => Err(NetError::Cancelled),
            None => Err(NetError::Timeout),
        }
    }
}

/// The coordinator holds only a weak reference. Disconnect and timeout
/// retire a read without taking a lock or waiting for an ongoing scan.
pub struct IbdTipWait {
    gate: Arc<IbdTipGate>,
    read: Arc<TipRead>,
}

impl IbdTipWait {
    pub async fn wait(self, timeout: std::time::Duration) -> Result<(), NetError> {
        self.gate.requested.notify_one();
        // Each read has its own notification. A completion before this
        // future starts leaves a permit for its first poll.
        let _ = tokio::time::timeout(timeout, self.read.ready.notified()).await;
        self.read.result()
    }
}

/// The IBD coordinator owns this guard through confirm writer shutdown.
pub struct IbdTipReaders {
    gate: Arc<IbdTipGate>,
    drained: bool,
}

impl IbdTipReaders {
    /// Only successful teardown after the writer has joined can satisfy
    /// reads that arrived during shutdown. All other exits cancel them.
    pub fn finish(mut self) {
        self.drained = true;
    }

    /// Wake the coordinator without waiting for its next housekeeping tick.
    pub async fn requested(&self) {
        self.gate.requested.notified().await;
    }

    /// Only readers registered before this particular scan can use it.
    /// Registration publishes a new list without waiting for the scan.
    pub fn release_if_idle(&self, idle: impl FnOnce() -> bool) {
        let snapshot = self.gate.phase.load_full();
        let IbdTipPhase::Active(readers) = &*snapshot else {
            return;
        };
        let pending = || {
            readers
                .iter()
                .filter_map(std::sync::Weak::upgrade)
                .filter(|read| read.drained.get().is_none())
        };
        if pending().next().is_some() && idle() {
            for read in pending() {
                read.complete(true);
            }
        }
    }
}

impl Drop for IbdTipReaders {
    fn drop(&mut self) {
        let terminal = if self.drained {
            IbdTipPhase::Idle
        } else {
            IbdTipPhase::Aborted
        };
        // The swap closes registration and includes every read that won
        // the race with teardown, even if it has not started waiting yet.
        let last = self.gate.phase.swap(Arc::new(terminal));
        if let IbdTipPhase::Active(readers) = &*last {
            for read in readers.iter().filter_map(std::sync::Weak::upgrade) {
                read.complete(self.drained);
            }
        }
    }
}

/// A one-shot test callback ([`ChainHub::set_after_inv_gate`],
/// [`crate::tx_relay::MempoolHub::set_after_tip_txid_read`]).
#[cfg(debug_assertions)]
pub(crate) type TestHook = Box<dyn FnOnce() + Send>;

/// A step a block connect or disconnect can park at ([`ParkLatch`]).
#[cfg(debug_assertions)]
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParkAt {
    /// `connect_at` after its hold is taken, before script checks and the
    /// store write.
    ConnectBeforeWrite,
    /// `connect_at` right after the confirm commit that moved the tip,
    /// before the connect itself opens its settle window for the strip. A
    /// connect whose commit did not move the tip (a rejected block, or a
    /// retry of an already confirmed one) does not stop here.
    ConnectAfterTipMove,
    /// `connect_at` after the store write moved the tip, before the pool
    /// strip.
    ConnectBeforeStrip,
    /// `connect_at` after the pool strip, before it records the block's fee
    /// history.
    ConnectBeforeFeeHistory,
    /// A batch confirm's tip note (`note_confirmed_tip_while`) after the
    /// pool strip, before it records the batch's fee history.
    ConfirmBeforeFeeHistory,
    /// `disconnect_to` after the store dropped the blocks, before their
    /// transactions are offered back to the pool.
    DisconnectBeforeReaccept,
    /// `accept_branch_restore` before it disconnects what a failed branch
    /// connected.
    BranchBeforeRestore,
}

/// Test latch on [`ChainHub::test_park`]. Armed for one [`ParkAt`], the
/// next connect or disconnect that reaches that step parks there until
/// [`Self::release`]. Production never arms it.
#[cfg(debug_assertions)]
#[doc(hidden)]
#[derive(Default)]
pub struct ParkLatch {
    state: std::sync::Mutex<ParkState>,
    moved: std::sync::Condvar,
    /// The next connect whose commit moved the tip fails right after it,
    /// as a store fault there would.
    fault_after_tip_move: std::sync::atomic::AtomicBool,
    /// The next batch strip cannot read back its first block, as a store
    /// fault there would.
    fault_strip_read: std::sync::atomic::AtomicBool,
    strip_read_faults: std::sync::atomic::AtomicU64,
}

/// Each arm has its own number. A parked thread waits only while its own
/// arm is out, so arming the same step again right after a release parks
/// the next thread, never the one just released.
#[cfg(debug_assertions)]
#[derive(Default)]
struct ParkState {
    armed: Option<(ParkAt, u64)>,
    /// The arm a thread is parked on.
    parked: Option<u64>,
    arms: u64,
}

#[cfg(debug_assertions)]
impl ParkState {
    fn parked_on_armed(&self) -> bool {
        self.parked.is_some() && self.parked == self.armed.map(|(_, arm)| arm)
    }
}

#[cfg(debug_assertions)]
impl ParkLatch {
    /// Park the next thread that reaches `at`. A thread parked on an
    /// earlier arm goes on in the same step, and finds the new arm already
    /// out when it wakes.
    pub fn arm(&self, at: ParkAt) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.arms += 1;
        state.armed = Some((at, state.arms));
        state.parked = None;
        drop(state);
        self.moved.notify_all();
    }

    /// Wait until a thread is parked on the current arm, up to `max`.
    /// False on timeout.
    pub fn wait_parked(&self, max: std::time::Duration) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let (state, _) = self
            .moved
            .wait_timeout_while(state, max, |s| !s.parked_on_armed())
            .unwrap_or_else(|e| e.into_inner());
        state.parked_on_armed()
    }

    /// Fail the next connect right after its commit moves the tip.
    pub fn fail_next_after_tip_move(&self) {
        self.fault_after_tip_move.store(true, Ordering::SeqCst);
    }

    fn take_fault_after_tip_move(&self) -> bool {
        self.fault_after_tip_move.swap(false, Ordering::SeqCst)
    }

    /// Fail the next batch strip's read of a confirmed block.
    pub fn fail_next_strip_read(&self) {
        self.fault_strip_read.store(true, Ordering::SeqCst);
    }

    fn take_fault_strip_read(&self) -> bool {
        let fail = self.fault_strip_read.swap(false, Ordering::SeqCst);
        if fail {
            self.strip_read_faults.fetch_add(1, Ordering::SeqCst);
        }
        fail
    }

    /// How many strip reads [`Self::fail_next_strip_read`] has failed.
    pub fn strip_read_faults(&self) -> u64 {
        self.strip_read_faults.load(Ordering::SeqCst)
    }

    /// Let the parked thread go on and disarm.
    pub fn release(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.armed = None;
        state.parked = None;
        drop(state);
        self.moved.notify_all();
    }

    /// Park here if `at` is armed and no thread holds that arm yet, until
    /// the arm is released. A second thread at the same step goes on.
    #[doc(hidden)]
    pub fn at(&self, at: ParkAt) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let arm = match state.armed {
            Some((armed, arm)) if armed == at && state.parked != Some(arm) => arm,
            _ => return,
        };
        state.parked = Some(arm);
        self.moved.notify_all();
        let _state = self
            .moved
            .wait_while(state, |s| s.armed.map(|(_, a)| a) == Some(arm))
            .unwrap_or_else(|e| e.into_inner());
    }
}

/// Where catch-up stands ([`CatchUpLease`]).
#[derive(Clone, Copy, PartialEq, Eq)]
enum CatchUpPhase {
    Idle,
    /// Dialing for a first peer. Tip connects still run.
    Dialing,
    /// Only the IBD engine connects blocks.
    OwnsChain,
}

/// Catch-up runs while this lives. It dials first
/// ([`ChainHub::begin_catch_up_dial`]) and then owns the chain
/// ([`ChainHub::catch_up_takes_chain`]). Dropping it gives the chain back;
/// dropping the last one hands over to tip-follow. Start-up holds one around
/// the engine's own.
#[must_use = "catch-up runs only while the lease lives"]
pub struct CatchUpLease(Arc<RwLock<CatchUp>>);

struct CatchUp {
    phase: CatchUpPhase,
    leases: u32,
}

impl Drop for CatchUpLease {
    fn drop(&mut self) {
        let mut g = self.0.write().unwrap();
        g.leases -= 1;
        g.phase = if g.leases == 0 {
            CatchUpPhase::Idle
        } else {
            CatchUpPhase::Dialing
        };
    }
}

/// What [`ChainHub::admit_seqsigwit_restore`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeqsigwitRestoreAdmit {
    /// The same peer already has this restore queued or in flight.
    Pending,
    /// The ask was queued and the restore reserved for that peer.
    Queued,
    /// Too many restores are pending; nothing changed.
    Full,
}

/// See [`ChainHub::set_on_disk_failure`].
struct DiskFailureHook(Box<dyn Fn(rbitcoin_store::StoreError) + Send + Sync>);

/// Thread-safe chain façade used by peer sessions.
pub struct ChainHub {
    pub query: Arc<Query>,
    pub cache: Arc<BlockCache>,
    pub params: ChainParams,
    pub milestone: Milestone,
    pub notify: Arc<Notify>,
    pub tip_tx: broadcast::Sender<TipEvent>,
    /// Serializes tip connect / reorg so multi-peer accept cannot double Class A+C.
    pub connect_lock: std::sync::Mutex<()>,
    /// Set once shutdown begins draining tip accepts or flushes the store so no
    /// queued or late connect mutates the chain after the final checkpoint.
    shutdown_closed: AtomicBool,
    /// Told of a disk failure under a tip move or a header append. The node
    /// stops on it.
    on_disk_failure: std::sync::OnceLock<DiskFailureHook>,
    /// Debug-only counter of `lock_connect_with_contention_note` calls that
    /// found `connect_lock` held (used by contention tests).
    #[cfg(all(debug_assertions, feature = "testutil"))]
    connect_lock_waiters: std::sync::atomic::AtomicU64,
    /// A tip-pair script race (and its single-block commit) is running.
    /// Readers see the old tip and do not join the lane job.
    pub script_phase: AtomicBool,
    /// Serializes one `generate` call, from pool selection through the last
    /// block. Async generate holds it across `.await`. Sync generate uses
    /// `blocking_lock` only when the thread has no runtime handle; otherwise
    /// it spins on `try_lock`.
    pub generate_lock: tokio::sync::Mutex<()>,
    /// Tests stop one `generate` before this 0-based block index. `0` mines
    /// the whole call. Production never sets it.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub generate_fail_before: AtomicU32,
    /// Test latch. Async generate parks after accept and before
    /// `commit_generated_txids` while this is set. Production leaves it clear.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub pause_before_generate_commit: AtomicBool,
    /// Set while async generate is parked on [`Self::pause_before_generate_commit`].
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub generate_commit_parked: AtomicBool,
    /// Test hook. Runs once right after an `inv` message's tx gate is read
    /// ([`Self::set_after_inv_gate`]). Production leaves it empty.
    #[cfg(debug_assertions)]
    after_inv_gate: std::sync::Mutex<Option<TestHook>>,
    /// Test latch for a connect or disconnect step. Production leaves it
    /// disarmed.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub test_park: ParkLatch,
    /// Optional cluster mempool (tip-mode tx relay + confirm remove).
    ///
    /// Attached once via [`Self::attach_mempool`] after the hub is in an `Arc`.
    pub mempool: std::sync::OnceLock<Arc<crate::tx_relay::MempoolHub>>,
    /// Filled by [`Self::into_arc`]. Async tip jobs clone it.
    pub self_weak: std::sync::OnceLock<std::sync::Weak<ChainHub>>,
    /// Regtest `setmocktime` / generate timestamps. Default is wall clock.
    pub clock: Arc<rbitcoin_consensus::NodeClock>,
    pub invalidated: Invalidated,
    /// Never-confirmed side-branch bodies, keyed by hash. Small cap.
    /// Not a block index: once-confirmed losers stay in Class A.
    pub held_bodies: RwLock<HeldBodies>,
    pub precious: RwLock<Option<BlockHash>>,
    /// Losing tips after a most-work reorg (hashes only). Bodies via archive.
    pub fork_tips: RwLock<ForkTips>,
    /// Header-only tips (`submitheader` / P2P headers): hash → (prev, height).
    pub header_tips: RwLock<HeaderTips>,
    header_report: RwLock<HeaderReport>,
    /// Set around `accept_branch` connect so each `TipEvent` carries branch length.
    pub announce_reorg_len: AtomicU32,
    /// Min-chain-work floor (32-byte BE). `None` = no extra floor.
    pub minimum_chain_work: RwLock<Option<[u8; 32]>>,
    pub mining: MiningKnobs,
    /// Tip recency seconds. Default 24h.
    pub max_tip_age_secs: AtomicU64,
    pub prefill_compact: AtomicBool,
    /// See [`Self::set_peer_mempool_sync`].
    peer_mempool_sync: AtomicBool,
    /// See [`Self::set_peer_mempool_max_mb`].
    peer_mempool_max_mb: AtomicU64,
    /// See [`Self::set_rpc_wait_tip_idle`].
    pub rpc_wait_tip_idle: AtomicBool,
    ibd_tip_readers: std::sync::OnceLock<ArcSwap<IbdTipGate>>,
    pub prefill_plan: std::sync::Mutex<Option<crate::compact::PrefillPlan>>,
    /// Block hashes we already issued getdata for (any peer).
    pub asked_blocks: Arc<AskedBlocks>,
    /// `getblockfrompeer` restores of pruned heights: hash to (height, peer
    /// id, the height's unpin epoch when admitted). The body, when it
    /// arrives, goes to the seqsigwit restore instead of the duplicate path.
    seqsigwit_restores: std::sync::Mutex<HashMap<BlockHash, (u32, u64, u64)>>,
    /// `prefix[h] = work through height h` on the best chain. Process cache;
    /// rebuilt from wire headers when short, truncated on disconnect.
    pub chain_work_prefix: RwLock<Vec<Work>>,
    /// Immutable cumulative chain work cache for stored non-active headers.
    /// Leaf lock only: never held across store reads or other `ChainHub` locks.
    side_work_cache: RwLock<HashMap<BlockHash, Work>>,
    /// Once the relay-inhibited latch clears, stay out.
    pub finished_ibd: AtomicBool,
    /// `-blocksonly`. A fresh tip must not enable tx relay.
    pub blocks_only: AtomicBool,
    catch_up: Arc<RwLock<CatchUp>>,
    /// A follow-session block inv during IBD. The walk asks its header peer.
    pub header_inv_challenge: AtomicBool,
    /// Txids and wtxids of one tip body. Announced `getdata` builds this
    /// once per tip.
    tip_wtx: std::sync::Mutex<Option<std::sync::Arc<TipWtxIndex>>>,
    /// Held by an off-lock header rewind of this chain from its select
    /// through its commit. Take it before the IBD work state. A reject or
    /// explore rewind already holds that state and does not take this.
    pub header_rewind: std::sync::Mutex<()>,
    #[cfg(debug_assertions)]
    pub block_at_height_calls: AtomicU64,
    /// Side branches assembled from the hold or the archive.
    #[cfg(debug_assertions)]
    pub side_branch_walks: AtomicU64,
    #[cfg(debug_assertions)]
    pub header_contextual_checks: AtomicU64,
    #[cfg(debug_assertions)]
    pub stored_height_walk_steps: AtomicU64,
    /// Parent steps inside `min_diff_off_tip`. A long easy chain must not
    /// rewalk to the retarget boundary on every header.
    #[cfg(debug_assertions)]
    pub min_diff_walk_steps: AtomicU64,
    /// Hashes visited by walks over a peer's pending headers. A message
    /// must not rewalk a parked chain once per item.
    #[cfg(debug_assertions)]
    pub path_work_steps: AtomicU64,
    /// Store reads asking whether a header is stored.
    #[cfg(debug_assertions)]
    pub stored_header_lookups: AtomicU64,
    /// Tip-block walks while answering announced tx getdata. One tip
    /// builds one index; later items in the message must not walk again.
    #[cfg(debug_assertions)]
    pub tip_wtx_scans: AtomicU64,
}

/// Txids and wtxids in one tip body, so a getdata by either is one lookup.
/// Absent when that tip has no stored body.
#[doc(hidden)]
pub struct TipWtxIndex {
    hash: BlockHash,
    block: Option<std::sync::Arc<Block>>,
    by_wtxid: HashMap<bitcoin::Wtxid, u32>,
    by_txid: HashMap<bitcoin::Txid, u32>,
}

impl TipWtxIndex {
    pub(crate) fn from_block(hash: BlockHash, block: Option<Block>) -> Self {
        let Some(block) = block else {
            return Self {
                hash,
                block: None,
                by_wtxid: HashMap::new(),
                by_txid: HashMap::new(),
            };
        };
        let block = std::sync::Arc::new(block);
        let mut by_wtxid = HashMap::with_capacity(block.txdata.len());
        let mut by_txid = HashMap::with_capacity(block.txdata.len());
        for (i, tx) in block.txdata.iter().enumerate() {
            by_wtxid.entry(tx.compute_wtxid()).or_insert(i as u32);
            by_txid.entry(tx.compute_txid()).or_insert(i as u32);
        }
        Self {
            hash,
            block: Some(block),
            by_wtxid,
            by_txid,
        }
    }

    /// The tx a tx getdata `item` names, with its witness.
    pub(crate) fn tx(
        &self,
        item: &bitcoin::p2p::message_blockdata::Inventory,
    ) -> Option<Transaction> {
        use bitcoin::p2p::message_blockdata::Inventory;
        let i = match item {
            Inventory::WTx(wtxid) => self.by_wtxid.get(wtxid),
            Inventory::Transaction(txid) | Inventory::WitnessTransaction(txid) => {
                self.by_txid.get(txid)
            }
            _ => None,
        }?;
        Some(self.block.as_ref()?.txdata[*i as usize].clone())
    }
}

/// One `getchaintips` row. Status is a Core-shaped string (`active`,
/// `valid-fork`, `valid-headers`, `headers-only`, `invalid`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainTipInfo {
    pub height: u32,
    pub hash: BlockHash,
    pub branchlen: u32,
    pub status: &'static str,
}

/// Equal total work prefers the precious tip, then the earlier held tip.
/// A precious hash missing from the hold map has sequence `u64::MAX`; the
/// precious bit wins before that comparison.
#[doc(hidden)]
pub fn held_branch_beats(
    candidate: Work,
    candidate_precious: bool,
    candidate_seq: u64,
    incumbent: Work,
    incumbent_precious: bool,
    incumbent_seq: u64,
) -> bool {
    let tie = !work_better(incumbent, candidate);
    work_better(candidate, incumbent)
        || (tie && !incumbent_precious && (candidate_precious || candidate_seq < incumbent_seq))
}

/// Walk `start`'s parents until a known height, a zero previous hash, or
/// `cap` steps. `cap` steps with no known parent returns `None`.
#[doc(hidden)]
pub fn ancestor_walk(
    start: &BlockHash,
    cap: u32,
    mut header_of: impl FnMut(&BlockHash) -> Option<Header>,
    mut known_height: impl FnMut(&BlockHash) -> Option<u32>,
) -> Option<u32> {
    let mut cur = *start;
    let mut delta = 0u32;
    for _ in 0..cap {
        let hdr = header_of(&cur)?;
        let prev = hdr.prev_blockhash;
        if prev.to_byte_array() == [0u8; 32] {
            return Some(delta);
        }
        if let Some(ph) = known_height(&prev) {
            return Some(ph.saturating_add(1).saturating_add(delta));
        }
        cur = prev;
        delta = delta.saturating_add(1);
    }
    None
}

/// Record an already-stored header, including a walk that returned `None`.
///
/// The row is recorded even on `None`; without it every later header in the
/// run walks to the cap again.
#[doc(hidden)]
pub fn remember_stored_header(
    in_batch: &mut HashMap<[u8; 32], HeaderSyncNode>,
    hash: [u8; 32],
    prev: [u8; 32],
    fk: Fk,
    header: Header,
    walk: impl FnOnce() -> Option<u32>,
) {
    let parent_height = in_batch.get(&prev).map(|parent| parent.height);
    let height = match parent_height {
        Some(parent) => parent.map(|h| h.saturating_add(1)),
        None => walk(),
    };
    in_batch.insert(
        hash,
        HeaderSyncNode {
            fk,
            header,
            height,
            min_diff_walk: None,
        },
    );
}

/// Transactions for the first block of one `generate` call.
///
/// `Pool` is resolved only while `generate_lock` is held, so the next call
/// sees removals from the call that just confirmed.
enum GenerateFirst {
    Chosen(Vec<Transaction>),
    Pool,
}

impl ChainHub {
    pub fn new(query: Query, params: ChainParams, milestone: Milestone) -> Self {
        let (tip_tx, _) = broadcast::channel(64);
        let query = Arc::new(query);
        let invalidated = Invalidated::open(query.store().path());
        let header_report = HeaderReport::new(invalidated.set.read().unwrap().clone());
        Self {
            query,
            cache: Arc::new(BlockCache::new()),
            params,
            milestone,
            notify: Arc::new(Notify::new()),
            tip_tx,
            connect_lock: std::sync::Mutex::new(()),
            shutdown_closed: AtomicBool::new(false),
            on_disk_failure: std::sync::OnceLock::new(),
            #[cfg(all(debug_assertions, feature = "testutil"))]
            connect_lock_waiters: std::sync::atomic::AtomicU64::new(0),
            generate_lock: tokio::sync::Mutex::new(()),
            #[cfg(debug_assertions)]
            generate_fail_before: AtomicU32::new(0),
            #[cfg(debug_assertions)]
            pause_before_generate_commit: AtomicBool::new(false),
            #[cfg(debug_assertions)]
            generate_commit_parked: AtomicBool::new(false),
            #[cfg(debug_assertions)]
            after_inv_gate: std::sync::Mutex::new(None),
            #[cfg(debug_assertions)]
            test_park: ParkLatch::default(),
            mempool: std::sync::OnceLock::new(),
            self_weak: std::sync::OnceLock::new(),
            clock: rbitcoin_consensus::NodeClock::new(),
            invalidated,
            held_bodies: RwLock::new(HeldBodies::new()),
            precious: RwLock::new(None),
            fork_tips: RwLock::new(ForkTips::new()),
            header_tips: RwLock::new(HeaderTips::new()),
            header_report: RwLock::new(header_report),
            announce_reorg_len: AtomicU32::new(0),
            minimum_chain_work: RwLock::new(None),
            mining: MiningKnobs::new(),
            max_tip_age_secs: AtomicU64::new(DEFAULT_MAX_TIP_AGE_SECS),
            prefill_compact: AtomicBool::new(false),
            peer_mempool_sync: AtomicBool::new(false),
            peer_mempool_max_mb: AtomicU64::new(crate::mempool_sync::CORE_DEFAULT_MAX_MEMPOOL_MB),
            rpc_wait_tip_idle: AtomicBool::new(false),
            ibd_tip_readers: Default::default(),
            script_phase: AtomicBool::new(false),
            prefill_plan: std::sync::Mutex::new(None),
            asked_blocks: Arc::default(),
            seqsigwit_restores: std::sync::Mutex::new(HashMap::new()),
            chain_work_prefix: RwLock::new(Vec::new()),
            side_work_cache: RwLock::new(HashMap::new()),
            finished_ibd: AtomicBool::new(false),
            blocks_only: AtomicBool::new(false),
            catch_up: Arc::new(RwLock::new(CatchUp {
                phase: CatchUpPhase::Idle,
                leases: 0,
            })),
            header_inv_challenge: AtomicBool::new(false),
            tip_wtx: std::sync::Mutex::new(None),
            header_rewind: std::sync::Mutex::new(()),
            #[cfg(debug_assertions)]
            block_at_height_calls: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            side_branch_walks: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            header_contextual_checks: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            stored_height_walk_steps: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            min_diff_walk_steps: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            path_work_steps: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            stored_header_lookups: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            tip_wtx_scans: AtomicU64::new(0),
        }
    }

    /// One in-flight body ask. Connected and held bodies are not claims.
    /// A hash already asked is not claimed again.
    #[doc(hidden)]
    pub fn claim_block_ask(&self, hash: &BlockHash) -> Option<BlockAsk> {
        if self.is_connected(hash) || self.held_body(hash).is_some() {
            return None;
        }
        self.asked_blocks.claim(*hash)
    }

    /// Bodies whose last ask ended so far, served or not.
    pub(crate) fn block_asks_released(&self) -> u64 {
        self.asked_blocks.released.load(Ordering::Acquire)
    }

    /// An ask for `hash` even when another session already has one out.
    #[doc(hidden)]
    pub fn ask_block(&self, hash: BlockHash) -> BlockAsk {
        self.asked_blocks.ask(hash)
    }

    /// Restores held at once. Each is one operator ask, so this only bounds
    /// entries whose body never came or whose restore failed.
    pub const MAX_SEQSIGWIT_RESTORES: usize = 1024;

    fn seqsigwit_restores(&self) -> std::sync::MutexGuard<'_, HashMap<BlockHash, (u32, u64, u64)>> {
        self.seqsigwit_restores
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// `getblockfrompeer` asks `peer` for the pruned body at `height`.
    ///
    /// Check, admission and reservation happen under one lock, so concurrent
    /// calls see each other. `pending(hash, owner)` says whether `owner`
    /// still has the ask queued or in flight. A reservation `peer` already
    /// holds with its ask pending keeps that ask, and takes the height's
    /// current unpin epoch: a repeat after an unpin is a new request.
    /// Otherwise `queue` admits
    /// the ask on `peer`, and only then does the reservation move to `peer`:
    /// when `queue` fails the previous reservation is unchanged. A new hash
    /// at the cap first drops reservations whose ask has ended; if none
    /// has, it is refused and the others stay.
    pub fn admit_seqsigwit_restore<E>(
        &self,
        hash: BlockHash,
        height: u32,
        peer: u64,
        pending: impl Fn(&BlockHash, u64) -> bool,
        queue: impl FnOnce() -> Result<(), E>,
    ) -> Result<SeqsigwitRestoreAdmit, E> {
        let mut g = self.seqsigwit_restores();
        if let Some((_, owner, admitted)) = g.get_mut(&hash) {
            if *owner == peer && pending(&hash, peer) {
                *admitted = self.seqsigwit_unpin_epoch(height);
                return Ok(SeqsigwitRestoreAdmit::Pending);
            }
        } else if g.len() >= Self::MAX_SEQSIGWIT_RESTORES {
            g.retain(|h, (_, owner, _)| pending(h, *owner));
            if g.len() >= Self::MAX_SEQSIGWIT_RESTORES {
                return Ok(SeqsigwitRestoreAdmit::Full);
            }
        }
        queue()?;
        g.insert(hash, (height, peer, self.seqsigwit_unpin_epoch(height)));
        Ok(SeqsigwitRestoreAdmit::Queued)
    }

    /// The restore reserved for `hash`: (height, peer id).
    pub fn seqsigwit_restore_reserved(&self, hash: &BlockHash) -> Option<(u32, u64)> {
        self.seqsigwit_restores()
            .get(hash)
            .map(|&(height, peer, _)| (height, peer))
    }

    /// The height to restore, and the height's unpin epoch when the request
    /// was admitted, when `hash` is reserved for `peer`. The reservation
    /// stays until [`Self::finish_seqsigwit_restore`], so a restore that
    /// fails can be asked again.
    pub fn seqsigwit_restore_for(&self, hash: &BlockHash, peer: u64) -> Option<(u32, u64)> {
        self.seqsigwit_restores()
            .get(hash)
            .filter(|(_, owner, _)| *owner == peer)
            .map(|&(h, _, admitted)| (h, admitted))
    }

    /// `height`'s unpin epoch now ([`Query::seqsigwit_unpin_epoch`]). A
    /// restore reads it before it starts and hands it to
    /// [`Self::finish_seqsigwit_restore`]. The epoch moves only when an
    /// unpin removes the height's pin, before the pin leaves RAM: a restore
    /// for the height admitted after that is newer than any restore already
    /// being written.
    pub fn seqsigwit_unpin_epoch(&self, height: u32) -> u64 {
        self.query.seqsigwit_unpin_epoch(height)
    }

    /// Unless `hash` is reserved for a restore on `peer`, run `finish` (the
    /// caller drops its queued ask) and return `true`. Checked and run under
    /// the reservation lock, as [`Self::admit_seqsigwit_restore`] queues its
    /// ask, so a restore moved to `peer` meanwhile keeps that ask.
    pub fn finish_unless_seqsigwit_restore_for(
        &self,
        hash: &BlockHash,
        peer: u64,
        finish: impl FnOnce(),
    ) -> bool {
        let g = self.seqsigwit_restores();
        if g.get(hash).is_some_and(|(_, owner, _)| *owner == peer) {
            return false;
        }
        finish();
        true
    }

    /// The restore of `hash` that started at its height's unpin epoch
    /// `started` is pinned: drop the hash's reservation, whichever peer
    /// holds it now, if it was admitted no later than that epoch. A restore
    /// moved to another peer while this one was being written has nothing
    /// left to do; left reserved, its body could pin the height again after
    /// an `unpinseqsigwit`. One admitted after an unpin of that height is a
    /// new request and stays.
    pub fn finish_seqsigwit_restore(&self, hash: &BlockHash, started: u64) {
        let mut g = self.seqsigwit_restores();
        if g.get(hash)
            .is_some_and(|&(_, _, admitted)| admitted <= started)
        {
            g.remove(hash);
        }
    }

    pub fn already_have_or_asked_block(&self, hash: &BlockHash) -> bool {
        self.is_connected(hash)
            || self.held_body(hash).is_some()
            || self.asked_blocks.contains(hash)
    }

    /// Core `BlockAssembler::m_last_block_weight` and `m_last_block_num_txs`:
    /// the reserved weight plus `tx_weight` of `txs` non-coinbase txs.
    pub fn note_block_assembled(&self, tx_weight: u64, txs: usize) {
        let weight = rbitcoin_mempool::TxGraph::DEFAULT_BLOCK_RESERVED_WEIGHT
            .saturating_add(tx_weight)
            .min(u64::from(u32::MAX));
        let txs = (txs as u64).min(u64::from(u32::MAX));
        self.mining
            .last_block
            .store((weight << 32).wrapping_add(txs), Ordering::Relaxed);
    }

    /// `(weight, txs)` of the last assembled block, if one was built.
    pub fn last_block_assembled(&self) -> Option<(u64, u64)> {
        let packed = self.mining.last_block.load(Ordering::Relaxed);
        (packed != 0).then_some((packed >> 32, packed & u64::from(u32::MAX)))
    }

    /// Non-zero overrides GBT `version`.
    pub fn set_block_version(&self, v: i32) {
        self.mining.block_version.store(v, Ordering::Relaxed);
    }

    /// Core `BlockAssembler` version: `--block-version`, else `ComputeBlockVersion`.
    pub fn gbt_block_version(&self, deployments: &[rbitcoin_query::DeploymentState]) -> i32 {
        let v = self.mining.block_version.load(Ordering::Relaxed);
        if v != 0 {
            v
        } else {
            rbitcoin_query::compute_block_version(deployments)
        }
    }

    /// Block min tx fee (sat/kvB). Default 1.
    pub fn set_block_min_tx_fee_sat_kvb(&self, sat_kvb: u64) {
        self.mining
            .block_min_tx_fee_sat_kvb
            .store(sat_kvb, Ordering::Relaxed);
    }

    pub fn block_min_tx_fee_sat_kvb(&self) -> u64 {
        self.mining.block_min_tx_fee_sat_kvb.load(Ordering::Relaxed)
    }

    /// Tip recency (seconds). Default [`DEFAULT_MAX_TIP_AGE_SECS`].
    pub fn set_max_tip_age_secs(&self, secs: u64) {
        self.max_tip_age_secs.store(secs, Ordering::Relaxed);
    }

    pub fn max_tip_age_secs(&self) -> u64 {
        self.max_tip_age_secs.load(Ordering::Relaxed)
    }

    pub fn set_prefill_compact(&self, on: bool) {
        self.prefill_compact.store(on, Ordering::Relaxed);
    }

    pub fn prefill_compact(&self) -> bool {
        self.prefill_compact.load(Ordering::Relaxed)
    }

    /// Send BIP35 `mempool` once to each `--connect` or `--trust-peer` peer
    /// that relays transactions, after tx relay turns on and again after a
    /// relay pause (`--peer-mempool-sync`). Off by default: Core
    /// disconnects a requester that has neither the `mempool` permission
    /// nor our `NODE_BLOOM`.
    pub fn set_peer_mempool_sync(&self, on: bool) {
        self.peer_mempool_sync.store(on, Ordering::Relaxed);
    }

    /// With `--peer-mempool-sync`, the pool loaded from disk is not yet
    /// checked against the peer it follows. False during IBD: no check can run
    /// before tx relay is on, and the bound on the wait starts after it.
    pub fn mempool_peer_check_pending(&self) -> bool {
        self.peer_mempool_sync()
            && !self.in_ibd()
            && self.mempool().is_some_and(|m| m.peer_check_pending())
    }

    pub(crate) fn peer_mempool_sync(&self) -> bool {
        self.peer_mempool_sync.load(Ordering::Relaxed)
    }

    /// The peers' `-maxmempool` in MB (`--peer-mempool-max-mb`). It sets how
    /// many entries of a `mempool` reply one session keeps waiting
    /// (`mempool_sync::backlog_cap`).
    pub fn set_peer_mempool_max_mb(&self, mb: u64) {
        self.peer_mempool_max_mb.store(mb, Ordering::Relaxed);
    }

    #[doc(hidden)]
    pub fn peer_mempool_backlog_cap(&self) -> usize {
        crate::mempool_sync::backlog_cap(self.peer_mempool_max_mb.load(Ordering::Relaxed))
    }

    /// Wait for the entire tip-accept lane on tip reads. Off by default.
    pub fn set_rpc_wait_tip_idle(&self, on: bool) {
        self.rpc_wait_tip_idle.store(on, Ordering::Relaxed);
    }

    pub fn rpc_wait_tip_idle(&self) -> bool {
        self.rpc_wait_tip_idle.load(Ordering::Relaxed)
    }

    /// Peer-sync needs both writers. Enable before starting the coordinator.
    pub fn enable_rpc_wait_received_blocks(&self) {
        self.set_rpc_wait_tip_idle(true);
        self.ibd_tip_readers.get_or_init(Default::default);
    }

    /// Received-mode tip calls can wait on the independent IBD writer.
    pub fn rpc_wait_received_blocks(&self) -> bool {
        self.ibd_tip_readers.get().is_some()
    }

    /// Tip-follow may resume after a clean, recoverable abort. Old readers
    /// keep their original result even when a new session starts immediately.
    pub fn resume_rpc_tip_reads_for_follow(&self) {
        let Some(current) = self.ibd_tip_readers.get() else {
            return;
        };
        let gate = current.load_full();
        if matches!(**gate.phase.load(), IbdTipPhase::Aborted) {
            current.compare_and_swap(&gate, Arc::default());
        }
    }

    pub fn register_ibd_tip_readers(&self) -> Option<IbdTipReaders> {
        let current = self.ibd_tip_readers.get()?;
        let gate = Arc::new(IbdTipGate {
            phase: ArcSwap::from_pointee(IbdTipPhase::Active(Vec::new())),
            requested: Notify::new(),
        });
        current.store(Arc::clone(&gate));
        Some(IbdTipReaders {
            gate,
            drained: false,
        })
    }

    /// Snapshot the current session before HTTP admission.
    pub fn pending_ibd_tip_read(&self) -> Result<Option<IbdTipWait>, NetError> {
        self.register_tip_read(None)
    }

    fn register_tip_read(
        &self,
        blocking: Option<std::sync::mpsc::Sender<()>>,
    ) -> Result<Option<IbdTipWait>, NetError> {
        let Some(current) = self.ibd_tip_readers.get() else {
            return Ok(None);
        };
        let gate = current.load_full();
        let read = Arc::new(TipRead {
            blocking,
            ..TipRead::default()
        });
        loop {
            let snapshot = gate.phase.load_full();
            let readers = match &*snapshot {
                IbdTipPhase::Aborted => return Err(NetError::Cancelled),
                IbdTipPhase::Idle => return Ok(None),
                IbdTipPhase::Active(readers) => readers,
            };
            // Keep only live, unacknowledged requests. A new list cannot
            // join an idle decision already in progress on the previous one.
            let mut next: Vec<_> = readers
                .iter()
                .filter(|r| r.upgrade().is_some_and(|r| r.drained.get().is_none()))
                .cloned()
                .collect();
            next.push(Arc::downgrade(&read));
            let previous = gate
                .phase
                .compare_and_swap(&snapshot, Arc::new(IbdTipPhase::Active(next)));
            if Arc::ptr_eq(&previous, &snapshot) {
                return Ok(Some(IbdTipWait { gate, read }));
            }
        }
    }

    /// Synchronous dispatch outside the HTTP request task.
    pub fn wait_received_tip_for_rpc(&self, timeout: std::time::Duration) -> Result<(), NetError> {
        if self.rpc_wait_received_blocks() {
            let (tx, rx) = std::sync::mpsc::channel();
            if let Some(wait) = self.register_tip_read(Some(tx))? {
                wait.gate.requested.notify_one();
                let _ = rx.recv_timeout(timeout);
                wait.read.result()?;
            }
        }
        self.wait_tip_stable_for_rpc();
        Ok(())
    }

    pub fn remember_cmpct_prefill(&self, hash: BlockHash, prev: BlockHash, indexes: Vec<usize>) {
        if !self.prefill_compact() {
            return;
        }
        if self.tip_hash() != Some(prev) {
            return;
        }
        *self.prefill_plan.lock().expect("prefill plan") =
            Some(crate::compact::PrefillPlan { hash, indexes });
    }

    pub fn remember_cmpct_prefill_from_block(&self, block: &Block) {
        if !self.prefill_compact() {
            return;
        }
        if self.tip_hash() != Some(block.header.prev_blockhash) {
            return;
        }
        // Wtxid membership walks every transaction. Callers on a Tokio worker
        // enter a blocking region first.
        crate::reactor::assert_not_reactor("cmpct prefill");
        let hash = block.block_hash();
        {
            let g = self.prefill_plan.lock().expect("prefill plan");
            if g.as_ref().is_some_and(|p| p.hash == hash) {
                return;
            }
        }
        let Some(fill) = self
            .mempool()
            .and_then(|mp| mp.try_cmpct_fill_sets(&block.txdata))
        else {
            return;
        };
        self.remember_cmpct_prefill(
            hash,
            block.header.prev_blockhash,
            crate::compact::prefill_indexes(block, &fill),
        );
    }

    pub fn cmpct_prefill_indexes(&self, hash: &BlockHash) -> Option<Vec<usize>> {
        if !self.prefill_compact() {
            return None;
        }
        let g = self.prefill_plan.lock().expect("prefill plan");
        g.as_ref()
            .filter(|p| p.hash == *hash)
            .map(|p| p.indexes.clone())
    }

    /// Min-chain-work floor. Below the floor: no getheaders serve, no tip relay.
    pub fn set_minimum_chain_work(&self, w: Option<[u8; 32]>) {
        *self.minimum_chain_work.write().unwrap() = w;
    }

    /// `-blocksonly`: the accept path must not maintain the pool or relay.
    pub fn set_blocks_only(&self, on: bool) {
        self.blocks_only.store(on, Ordering::Release);
    }

    /// Start pool maintenance when this connect is what leaves IBD.
    ///
    /// Does not change peer relay. A regtest `generate` during the scripthash
    /// pack still needs a maintained pool for `getblocktemplate`. `was_ibd`
    /// is `in_ibd()` from before the block landed, so a tip that was already
    /// fresh does not start maintenance again. Call this after the template
    /// hold is dropped so the purge can take the same mutex.
    pub fn maintain_pool_after_ibd(&self, was_ibd: bool) {
        if !was_ibd || self.blocks_only.load(Ordering::Acquire) {
            return;
        }
        let Some(mp) = self.mempool() else {
            return;
        };
        if mp.pool_maintained() || self.in_ibd() {
            return;
        }
        if mp.begin_pool_maintenance() {
            info!("ibd: leaving IBD — maintaining the mempool");
            mp.start_recheck_loaded();
        }
    }

    /// Claimed nBits meet `pow_limit` and the hash meets that target.
    pub fn header_claimed_pow_ok(&self, header: &Header) -> bool {
        let target = Target::from_compact(header.bits);
        target <= self.params.pow_limit && header.validate_pow(target).is_ok()
    }

    fn exact_work_at_active(&self, hash: &BlockHash, h: u32) -> Option<Work> {
        self.ensure_chain_work_prefix().ok()?;
        let base = {
            let p = self.chain_work_prefix.read().unwrap();
            *p.get(h as usize)?
        };
        if self
            .query
            .height_of_hash(&hash.to_byte_array())
            .ok()
            .flatten()
            != Some(Height(h))
        {
            return None;
        }
        Some(base)
    }

    /// Exact cumulative work from genesis through a stored header (active,
    /// cached, held, or stored side branch). Walks all stored ancestors up to
    /// the total stored-header count (plus a small safety margin for
    /// cache/held entries) and caches strided checkpoints plus the leaf in
    /// `side_work_cache`. On concurrent disconnects or same-height replacements
    /// at the active chain, falls through to the stored-header walk to resolve
    /// the new ancestor's work. Returns `None` on missing parents, invalid
    /// claimed PoW, store faults, or corrupt cycles.
    #[doc(hidden)]
    pub fn exact_stored_header_work(&self, hash: &BlockHash) -> Option<Work> {
        const SIDE_WORK_CACHE_CAP: usize = 65_536;
        const SIDE_WORK_CACHE_STRIDE: usize = 64;
        let max_steps = (self.query.store().header_count() as usize)
            .saturating_add(HeldBodies::CAP)
            .saturating_add(4_096);
        let mut path: Vec<(BlockHash, Work)> = Vec::new();
        let mut cur = *hash;
        let mut walked = false;
        let mut base = Work::from_be_bytes([0u8; 32]);
        for _ in 0..max_steps {
            if let Some(h) = self
                .query
                .height_of_hash(&cur.to_byte_array())
                .ok()
                .flatten()
            {
                if let Some(w) = self.exact_work_at_active(&cur, h.0) {
                    base = w;
                    walked = true;
                    break;
                }
            }
            if let Some(w) = self.side_work_cache.read().unwrap().get(&cur).copied() {
                base = w;
                walked = true;
                break;
            }
            let hdr = self.header_of(&cur)?;
            if !self.header_claimed_pow_ok(&hdr) {
                return None;
            }
            let w = crate::most_work::header_work_checked(&hdr).ok()?;
            path.push((cur, w));
            if hdr.prev_blockhash.to_byte_array() == [0u8; 32] {
                walked = true;
                break;
            }
            cur = hdr.prev_blockhash;
        }
        if !walked {
            return None;
        }
        let mut acc = base;
        let mut to_cache: Vec<(BlockHash, Work)> = Vec::new();
        let last_idx = path.len().saturating_sub(1);
        for (idx, (node, w)) in path.into_iter().rev().enumerate() {
            acc = crate::most_work::checked_add_work(acc, w).ok()?;
            if idx % SIDE_WORK_CACHE_STRIDE == 0 || idx == last_idx {
                to_cache.push((node, acc));
            }
        }
        if !to_cache.is_empty() {
            let mut cache = self.side_work_cache.write().unwrap();
            if cache.len().saturating_add(to_cache.len()) > SIDE_WORK_CACHE_CAP {
                cache.clear();
            }
            cache.extend(to_cache);
        }
        Some(acc)
    }

    fn work_with_header_exact(&self, header: &Header) -> Option<Work> {
        let base = if header.prev_blockhash.to_byte_array() == [0u8; 32] {
            Work::from_be_bytes([0u8; 32])
        } else {
            self.exact_stored_header_work(&header.prev_blockhash)?
        };
        if self.header_claimed_pow_ok(header) {
            let w = crate::most_work::header_work_checked(header).ok()?;
            crate::most_work::checked_add_work(base, w).ok()
        } else {
            Some(base)
        }
    }

    /// Work of `header` hanging off a known parent (tip-extend, header-only
    /// chain, or side), else just the header's own work.
    pub fn work_with_header(&self, header: &Header) -> Work {
        if let Some(w) = self.work_with_header_exact(header) {
            return w;
        }
        if self.header_claimed_pow_ok(header) {
            crate::most_work::header_work_checked(header).unwrap_or(Work::from_be_bytes([0xff; 32]))
        } else {
            Work::from_be_bytes([0u8; 32])
        }
    }

    /// Unrequested body more than 288 heights above the validated tip.
    pub fn unrequested_too_far_ahead(&self, header: &Header) -> bool {
        let tip = self.tip_height().unwrap_or(0);
        let prev = header.prev_blockhash;
        let parent_h = self
            .query
            .height_of_hash(&prev.to_byte_array())
            .ok()
            .flatten()
            .map(|h| h.0)
            .or_else(|| self.header_tips.read().unwrap().height_of(&prev));
        let Some(parent_h) = parent_h else {
            return false;
        };
        parent_h.saturating_add(1) > tip.saturating_add(HeldBodies::STALE_BELOW)
    }

    /// True when connecting `header` would still be below `-minimumchainwork`.
    pub fn header_below_minwork(&self, header: &Header) -> bool {
        let Some(min) = self.min_chain_work_floor() else {
            return false;
        };
        self.work_with_header_exact(header)
            .is_some_and(|w| w.to_be_bytes() < min)
    }

    /// Core `GetAntiDoSWorkThreshold`: `max(tip_work - 144*tip_proof, minchainwork)`.
    pub fn anti_dos_work_threshold(&self) -> Work {
        let zero = Work::from_be_bytes([0u8; 32]);
        let tip_work = self.chain_work().unwrap_or(zero);
        let one = self.tip_header().map(|h| h.work()).unwrap_or(zero);
        let mut window = zero;
        for _ in 0..144 {
            window = std::cmp::min(crate::most_work::saturating_add_work(window, one), tip_work);
        }
        let near = tip_work - window;
        match self.min_chain_work_floor() {
            Some(min) => std::cmp::max(near, Work::from_be_bytes(min)),
            None => near,
        }
    }

    /// True when exact chain work through `header` (walking all stored
    /// side-branch headers back to a confirmed ancestor or genesis) is below
    /// the anti-DoS threshold. Returns `false` when the parent is unknown or
    /// work cannot be determined.
    pub fn header_below_anti_dos(&self, header: &Header) -> bool {
        self.work_with_header_exact(header)
            .is_some_and(|w| w < self.anti_dos_work_threshold())
    }

    /// True when the full work of `headers` extending stored header `prev`
    /// is below the anti-DoS threshold (one exact lookup for `prev`, then
    /// summing the batch in memory). Returns `false` on empty batches,
    /// unknown `prev`, or invalid claimed PoW.
    #[doc(hidden)]
    pub fn header_batch_below_anti_dos(&self, prev: &BlockHash, headers: &[Header]) -> bool {
        if headers.is_empty() {
            return false;
        }
        let Some(mut acc) = (if prev.to_byte_array() == [0u8; 32] {
            Some(Work::from_be_bytes([0u8; 32]))
        } else {
            self.exact_stored_header_work(prev)
        }) else {
            return false;
        };
        for hdr in headers {
            if !self.header_claimed_pow_ok(hdr) {
                return false;
            }
            let Ok(w) = crate::most_work::header_work_checked(hdr) else {
                return false;
            };
            let Ok(next) = crate::most_work::checked_add_work(acc, w) else {
                return false;
            };
            acc = next;
        }
        acc < self.anti_dos_work_threshold()
    }

    /// True when tip work meets `-minimumchainwork` (or the flag is unset).
    pub fn meets_minimum_chain_work(&self) -> bool {
        let min = *self.minimum_chain_work.read().unwrap();
        match min {
            None => true,
            Some(min) => {
                let work = match self.cached_chain_work() {
                    Some(w) => Ok(w),
                    None => self.chain_work(),
                };
                match work {
                    Ok(w) => w.to_be_bytes() >= min,
                    Err(_) => false,
                }
            }
        }
    }

    /// Min-chain-work floor (32-byte BE), if set.
    pub fn min_chain_work_floor(&self) -> Option<[u8; 32]> {
        *self.minimum_chain_work.read().unwrap()
    }

    /// Sum wire-header work from genesis through `height` (inclusive) on the tip chain.
    pub fn work_through_height(&self, height: u32) -> Result<Work, NetError> {
        let Some(tip) = self.tip_height() else {
            return Ok(Work::from_be_bytes([0u8; 32]));
        };
        self.ensure_chain_work_prefix()?;
        let p = self.chain_work_prefix.read().unwrap();
        let i = height.min(tip) as usize;
        Ok(p.get(i)
            .copied()
            .unwrap_or_else(|| Work::from_be_bytes([0u8; 32])))
    }

    /// Tip recency vs [`Self::clock`] (default 24h).
    pub fn tip_is_stale_for_ibd(&self) -> bool {
        let Some(h) = self.tip_header() else {
            return true;
        };
        self.clock.now_secs().saturating_sub(u64::from(h.time)) > self.max_tip_age_secs()
    }

    /// A follow session saw a block it does not have, while still in IBD.
    pub fn note_header_inv_challenge(&self) {
        self.header_inv_challenge.store(true, Ordering::Release);
    }

    /// Whether a follow-session block inv is waiting for the header walk.
    pub fn header_inv_challenge_pending(&self) -> bool {
        self.header_inv_challenge.load(Ordering::Acquire)
    }

    /// Clear a follow-session block inv once the walk has taken it.
    pub fn clear_header_inv_challenge(&self) {
        self.header_inv_challenge.store(false, Ordering::Release);
    }

    /// Catch-up starts dialing for a first peer. Tip connects still run until
    /// [`Self::catch_up_takes_chain`]: with no peer the IBD engine has no
    /// block to connect.
    pub fn begin_catch_up_dial(&self) -> CatchUpLease {
        let mut g = self.catch_up.write().unwrap();
        g.leases += 1;
        g.phase = CatchUpPhase::Dialing;
        CatchUpLease(Arc::clone(&self.catch_up))
    }

    /// Hand the chain to catch-up until `lease` drops. Taken under
    /// `connect_lock`, so a tip connect already running finishes first and
    /// none starts after. The IBD engine's own `ensure_genesis` and
    /// `try_rewind_to_height_at` still run; every other connect returns
    /// [`NetError::CatchUpOwnsChain`].
    pub fn catch_up_takes_chain(&self, lease: &CatchUpLease) {
        let _guard = self.connect_lock.lock().unwrap_or_else(|e| e.into_inner());
        lease.0.write().unwrap().phase = CatchUpPhase::OwnsChain;
    }

    /// Only the IBD engine connects blocks. Not [`Self::in_ibd`], which is
    /// Core's relay latch and stays true into tip-follow.
    pub fn catch_up_owns_chain(&self) -> bool {
        self.catch_up.read().unwrap().phase == CatchUpPhase::OwnsChain
    }

    /// A [`CatchUpLease`] is live, dialing or owning the chain.
    pub fn catch_up_running(&self) -> bool {
        self.catch_up.read().unwrap().phase != CatchUpPhase::Idle
    }

    /// Nothing is known to download: the tip is above genesis, recent, meets
    /// the `--min-chain-work` floor, and no stored header path has more work.
    /// The header scan reads every stored header, so it runs last. False when
    /// the tip moved or a header was stored meanwhile: the checks then did not
    /// all see one chain.
    pub fn tip_is_current(&self) -> bool {
        crate::reactor::assert_not_reactor("ChainHub::tip_is_current");
        let seen = || (self.tip_hash(), self.query.store().header_count());
        let before = seen();
        self.tip_height().is_some_and(|h| h > 0)
            && !self.tip_is_stale_for_ibd()
            && self.meets_minimum_chain_work()
            && !self.stored_header_chain_heavier_than_tip()
            && seen() == before
    }

    /// Hash and height come from one confirmed row. A missing row or a read
    /// error counts as heavier. The scan climbs to genesis, not the 32-hop
    /// IBD seed window.
    fn stored_header_chain_heavier_than_tip(&self) -> bool {
        let Some(tip_h) = self.tip_height() else {
            return true;
        };
        let rec = match self.query.header_at_height(Height(tip_h)) {
            Ok(Some((_, rec))) => rec,
            Ok(None) => {
                warn!("chain: tip header missing — catch-up");
                return true;
            }
            Err(e) => {
                warn!("chain: tip header read failed: {e} — catch-up");
                return true;
            }
        };
        let invalid: Vec<[u8; 32]> = self
            .invalid_blocks()
            .into_iter()
            .map(Hash::to_byte_array)
            .collect();
        self.query
            .has_heavier_header_chain_than_tip(rec.hash, tip_h, &invalid)
            .unwrap_or_else(|e| {
                warn!("chain: header scan failed: {e} — catch-up");
                true
            })
    }

    /// `connect_lock` for a tip connect, refused while catch-up owns the chain
    /// or once shutdown has closed the chain.
    fn tip_connect_lock(&self) -> Result<std::sync::MutexGuard<'_, ()>, NetError> {
        let guard = self.lock_connect_with_contention_note();
        if self.catch_up_owns_chain() {
            return Err(NetError::CatchUpOwnsChain);
        }
        if self.shutdown_closed.load(Ordering::Acquire) {
            return Err(NetError::Cancelled);
        }
        Ok(guard)
    }

    /// Call `hook` with the error when a tip move or a header append meets a disk failure
    /// ([`rbitcoin_store::StoreError::is_disk_failure`]). Set once.
    pub fn set_on_disk_failure(
        &self,
        hook: impl Fn(rbitcoin_store::StoreError) + Send + Sync + 'static,
    ) {
        let _ = self.on_disk_failure.set(DiskFailureHook(Box::new(hook)));
    }

    /// The error of a failed header append, connect or disconnect, with the
    /// commit lock and the body reads before it. A disk failure goes to
    /// [`Self::set_on_disk_failure`]'s hook first: the file may refuse every
    /// later write, so the tip would stay where it is.
    fn chain_store_error(&self, e: rbitcoin_store::StoreError) -> NetError {
        let net = NetError::store(&e);
        if e.is_disk_failure() {
            if let Some(hook) = self.on_disk_failure.get() {
                (hook.0)(e);
            }
        }
        net
    }

    fn lock_connect_with_contention_note(&self) -> std::sync::MutexGuard<'_, ()> {
        #[cfg(all(debug_assertions, feature = "testutil"))]
        {
            match self.connect_lock.try_lock() {
                Ok(guard) => return guard,
                Err(std::sync::TryLockError::Poisoned(e)) => return e.into_inner(),
                Err(std::sync::TryLockError::WouldBlock) => {
                    self.connect_lock_waiters.fetch_add(1, Ordering::Release);
                }
            }
        }
        self.connect_lock.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[cfg(all(debug_assertions, feature = "testutil"))]
    #[doc(hidden)]
    pub fn connect_lock_waiters_for_tests(&self) -> u64 {
        self.connect_lock_waiters.load(Ordering::Acquire)
    }

    /// Relay-inhibited: tip too old **or** work below the min-chain-work floor.
    /// Latches false after the first leave.
    pub fn in_ibd(&self) -> bool {
        if self.finished_ibd.load(Ordering::Acquire) {
            return false;
        }
        let ibd = !self.meets_minimum_chain_work() || self.tip_is_stale_for_ibd();
        if !ibd {
            self.finished_ibd.store(true, Ordering::Release);
        }
        ibd
    }

    /// Active-chain always; stale only if tip-header time minus block time
    /// is under one month.
    pub fn stale_relay_allowed(&self, hash: &BlockHash) -> bool {
        if self.is_connected(hash) {
            return true;
        }
        let Some(hdr) = self.header_of(hash) else {
            return false;
        };
        let Some(best) = self.tip_header() else {
            return false;
        };
        u64::from(best.time).saturating_sub(u64::from(hdr.time)) < STALE_RELAY_AGE_LIMIT_SECS
    }

    /// BIP133 feefilter we advertise: rounded MAX_MONEY while IBD, else the
    /// published admission floor (configured min, near-full bump, or rolling
    /// eviction). The floor is an atomic so this stays off `inner`.
    pub fn feefilter_sat_kvb(&self) -> u64 {
        if self.in_ibd() {
            return IBD_FEEFILTER_SAT_KVB;
        }
        self.mempool()
            .map(|m| m.fee_floor_sat_kvb())
            .unwrap_or(rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB)
    }

    /// Attach mempool once (same Query Arc as this hub), setting the
    /// transaction rules from this chain's parameters and scheduling the
    /// recheck of entries loaded from the sidecar.
    pub fn attach_mempool(
        &self,
        mp: Arc<crate::tx_relay::MempoolHub>,
    ) -> Result<(), Arc<crate::tx_relay::MempoolHub>> {
        mp.lock_write()
            .set_rules(rbitcoin_consensus::TxRules::from_chain(&self.params));
        let attached = self.mempool.set(Arc::clone(&mp));
        if attached.is_ok() {
            mp.start_recheck_loaded();
        }
        attached
    }

    pub fn mempool(&self) -> Option<&Arc<crate::tx_relay::MempoolHub>> {
        self.mempool.get()
    }

    pub fn subscribe_tips(&self) -> broadcast::Receiver<TipEvent> {
        self.tip_tx.subscribe()
    }

    /// Ensure the genesis block is in the store (required before IBD getheaders).
    ///
    /// Peers never re-serve genesis via `getheaders` after the common ancestor;
    /// an empty store must start with height 0 locally.
    pub fn ensure_genesis(&self) -> Result<(), NetError> {
        if self.tip_height().is_some() {
            return Ok(());
        }
        crate::tip_accept::run_on_tip_accept(|| self.ensure_genesis_inner())
    }

    #[doc(hidden)]
    pub fn ensure_genesis_inner(&self) -> Result<(), NetError> {
        let _guard = self.connect_lock.lock().unwrap_or_else(|e| e.into_inner());
        if self.shutdown_closed.load(Ordering::Acquire) {
            return Err(NetError::Cancelled);
        }
        if self.tip_height().is_some() {
            return Ok(());
        }
        let genesis = genesis_block(&self.params);
        if genesis.block_hash() != self.params.genesis_hash {
            return Err(NetError::Protocol("genesis hash mismatch with params"));
        }
        self.connect_at(0, Arc::new(genesis), false, None)?;
        Ok(())
    }

    pub fn tip_height(&self) -> Option<u32> {
        self.query
            .tip_height()
            .map(|h| h.0)
            .or_else(|| self.cache.tip_height())
    }

    pub fn tip_hash(&self) -> Option<BlockHash> {
        self.try_tip_hash().ok().flatten()
    }

    /// [`Self::tip_hash`] that keeps a store read fault as [`NetError::Store`].
    #[doc(hidden)]
    pub fn try_tip_hash(&self) -> Result<Option<BlockHash>, NetError> {
        // Store tip is authoritative after IBD/archive-confirm (cache may only
        // hold genesis or a short tip window while Class C is far ahead). Prefer
        // query when its height is at least the cache tip; otherwise fall back
        // to the in-memory cache chain (pre-store / regtest cache-only paths).
        let q_h = self.query.tip_height().map(|h| h.0);
        let c_h = self.cache.tip_height();
        Ok(match (q_h, c_h) {
            (Some(qh), Some(ch)) if ch > qh => self.cache.tip_hash(),
            (Some(qh), _) => self
                .query
                .published_tip()
                .and_then(|p| (p.height == qh).then_some(BlockHash::from_byte_array(p.hash))),
            (None, Some(_)) => self.cache.tip_hash(),
            (None, None) => None,
        })
    }

    pub fn tip_header(&self) -> Option<Header> {
        let h = self.tip_height()?;
        self.query.wire_header_at_height(Height(h)).ok()
    }

    /// Tip, best chain, or the recent body cache already has `hash`.
    #[doc(hidden)]
    pub fn already_have(&self, hash: BlockHash) -> bool {
        self.tip_hash() == Some(hash) || self.has_block(&hash)
    }

    /// True if `hash` is on the confirmed best chain (or in the RAM tip cache).
    ///
    /// Reads the published height index, as [`Self::is_connected`] does. Must
    /// **not** fall back to `height_of_hash` here — header-only archive rows
    /// would force multi-thousand-height scans per call.
    pub fn has_block(&self, hash: &BlockHash) -> bool {
        self.cache.has_body(hash) || self.is_connected(hash)
    }

    /// True if `hash` is connected on the best chain (has a height).
    ///
    /// Download / fork-start decisions must use this, not [`Self::has_block`]:
    /// `has_block` also counts a body in the RAM tip cache, which can be a
    /// side-branch block and can be evicted.
    /// The check is the published height index only. A lagging index is a
    /// miss, not a header-store walk.
    pub fn is_connected(&self, hash: &BlockHash) -> bool {
        self.query
            .published_height_of_hash(&hash.to_byte_array())
            .is_some()
    }

    /// Active tip plus known side tips (held / archive losers / invalidate).
    ///
    /// Losing tips are hashes only; bodies come from hold or
    /// [`Query::reconstruct_archived_block`]. Not a Core block index.
    pub fn chaintips(&self) -> Vec<ChainTipInfo> {
        let mut out: HashMap<BlockHash, ChainTipInfo> = HashMap::new();
        if let (Some(height), Some(hash)) = (self.tip_height(), self.tip_hash()) {
            out.insert(
                hash,
                ChainTipInfo {
                    height,
                    hash,
                    branchlen: 0,
                    status: "active",
                },
            );
        }

        let record =
            |map: &mut HashMap<BlockHash, ChainTipInfo>, hash: BlockHash, status: &'static str| {
                if map.get(&hash).map(|t| t.status) == Some("active") {
                    return;
                }
                if self.is_connected(&hash) {
                    return;
                }
                let Some((height, branchlen)) = self.side_height_and_branchlen(hash) else {
                    return;
                };
                let rank = |s: &str| match s {
                    "valid-fork" => 2,
                    "valid-headers" => 1,
                    _ => 0,
                };
                match map.get(&hash) {
                    Some(prev) if rank(prev.status) >= rank(status) => {}
                    _ => {
                        map.insert(
                            hash,
                            ChainTipInfo {
                                height,
                                hash,
                                branchlen,
                                status,
                            },
                        );
                    }
                }
            };

        let forks: Vec<BlockHash> = self.fork_tips.read().unwrap().iter().collect();
        for h in forks {
            // Core's `SetBlockFailureFlags` fails every descendant.
            let status = if self.header_ancestry_invalid(h) {
                "invalid"
            } else {
                "valid-fork"
            };
            record(&mut out, h, status);
        }
        // The header and held walks below re-read `header_tips` and
        // `held_bodies` (`prev_of`, `held_body`), so each set is copied out
        // and its guard dropped first; see `best_header_height`.
        {
            let (covered, hashes): (HashSet<BlockHash>, Vec<BlockHash>) = {
                let headers = self.header_tips.read().unwrap();
                (headers.prevs().collect(), headers.hashes().collect())
            };
            // Only header *tips* (a later submitblock of an ancestor must not
            // re-list that ancestor alongside its descendant).
            for hash in hashes {
                if covered.contains(&hash) {
                    continue;
                }
                let status = if self.header_ancestry_invalid(hash) {
                    "invalid"
                } else {
                    "headers-only"
                };
                record(&mut out, hash, status);
            }
        }
        {
            let (parents, hashes): (HashSet<BlockHash>, Vec<BlockHash>) = {
                let held = self.held_bodies.read().unwrap();
                (
                    held.blocks().map(|b| b.header.prev_blockhash).collect(),
                    held.keys().collect(),
                )
            };
            for hash in hashes {
                if parents.contains(&hash) {
                    continue;
                }
                // Core's `SetBlockFailureFlags` fails every descendant.
                let status = if self.header_ancestry_invalid(hash) {
                    "invalid"
                } else if self.held_path_has_body_gap(hash) {
                    "headers-only"
                } else {
                    "valid-headers"
                };
                record(&mut out, hash, status);
            }
        }
        // An invalidated block or a connect failure is an `invalid` tip, as in
        // Core. `reconsiderblock` clears the set before it prunes `failed`, so
        // read `failed` first and keep only hashes still marked.
        let mut marked = self.invalidated.failed.read().unwrap().clone();
        if !marked.is_empty() {
            let set = self.invalidated.set.read().unwrap();
            marked.retain(|h| set.contains(h));
        }
        marked.extend(
            self.invalidated
                .paths
                .read()
                .unwrap()
                .iter()
                .filter_map(|path| path.hashes.last().copied()),
        );
        // As in Core, a mark that another tip or mark builds on is not a tip.
        // A connected parent is already on the active chain. `record` drops
        // those hashes, so this stop does not change the tip list. It keeps
        // the walk off the active chain.
        let mut below = HashSet::new();
        for start in out.keys().chain(&marked) {
            let mut h = *start;
            for _ in 0..10_000 {
                let Some(prev) = self.prev_of(&h) else {
                    break;
                };
                if prev.to_byte_array() == [0u8; 32] {
                    break;
                }
                if self.is_connected(&prev) {
                    break;
                }
                if !below.insert(prev) {
                    break;
                }
                h = prev;
            }
        }
        for h in marked {
            if !below.contains(&h) {
                record(&mut out, h, "invalid");
            }
        }

        let mut tips: Vec<ChainTipInfo> = out.into_values().collect();
        tips.sort_by(|a, b| {
            b.height
                .cmp(&a.height)
                .then_with(|| a.hash.to_byte_array().cmp(&b.hash.to_byte_array()))
        });
        tips
    }

    #[doc(hidden)]
    pub fn held_path_has_body_gap(&self, tip: BlockHash) -> bool {
        let mut h = tip;
        for _ in 0..10_000 {
            if self.is_connected(&h) {
                return false;
            }
            if self.held_body(&h).is_none()
                && !self
                    .query
                    .has_reconstructable_archived_body(&h.to_byte_array())
                    .unwrap_or(false)
            {
                return true;
            }
            let Some(prev) = self.prev_of(&h) else {
                return true;
            };
            if prev.to_byte_array() == [0u8; 32] {
                return false;
            }
            h = prev;
        }
        true
    }

    /// Prev hash from a held body, header-only tip, or the header row.
    /// An archived block is not rebuilt: its header row already names the parent.
    pub fn prev_of(&self, hash: &BlockHash) -> Option<BlockHash> {
        if let Some(b) = self.held_body(hash) {
            return Some(b.header.prev_blockhash);
        }
        if let Some((prev, _)) = self.header_tips.read().unwrap().get(hash) {
            return Some(prev);
        }
        #[cfg(debug_assertions)]
        self.note_stored_header_lookup();
        let (_, rec) = self
            .query
            .get_header_by_hash(&hash.to_byte_array())
            .ok()
            .flatten()?;
        if rec.prev_fk.is_null() {
            return Some(BlockHash::from_byte_array([0u8; 32]));
        }
        self.query
            .get_header(rec.prev_fk)
            .ok()
            .map(|p| BlockHash::from_byte_array(p.hash))
    }

    #[doc(hidden)]
    pub fn header_ancestry_invalid(&self, tip: BlockHash) -> bool {
        let inv = self.invalidated.set.read().unwrap();
        if inv.is_empty() {
            return false;
        }
        if inv.contains(&tip) {
            return true;
        }
        let mut h = tip;
        for _ in 0..10_000 {
            let Some(prev) = self.prev_of(&h) else {
                return false;
            };
            if prev.to_byte_array() == [0u8; 32] || self.is_connected(&prev) {
                return false;
            }
            if inv.contains(&prev) {
                return true;
            }
            h = prev;
        }
        false
    }

    /// Height of a non-active tip and the length of the branch to the best chain.
    #[doc(hidden)]
    pub fn side_height_and_branchlen(&self, tip: BlockHash) -> Option<(u32, u32)> {
        let mut h = tip;
        let mut branchlen = 0u32;
        for _ in 0..10_000 {
            let prev = self.prev_of(&h)?;
            branchlen = branchlen.saturating_add(1);
            if prev.to_byte_array() == [0u8; 32] {
                return Some((branchlen.saturating_sub(1), branchlen));
            }
            if self.is_connected(&prev) {
                let parent_h = self
                    .query
                    .height_of_hash(&prev.to_byte_array())
                    .ok()
                    .flatten()?
                    .0;
                return Some((parent_h.saturating_add(branchlen), branchlen));
            }
            h = prev;
        }
        None
    }

    /// Best known header height, including IBD's accepted look-ahead walk.
    /// Cached O(1) read. Invalidation checks the bounded stored frontier once,
    /// streaming its ancestry rather than retaining a chain-scale reporting index.
    pub fn best_header_height(&self) -> u32 {
        self.tip_height()
            .unwrap_or(0)
            .max(self.header_report.read().unwrap().height)
    }

    /// Persist a header row only (for header-sync → out-of-order body archive).
    pub fn ensure_header(&self, header: &Header) -> Result<(), NetError> {
        let _ = self.ensure_header_fk(header)?;
        Ok(())
    }

    /// Best-chain or header-only height of `hash`.
    pub fn header_height(&self, hash: &BlockHash) -> Option<u32> {
        if let Some(h) = self.query.published_height_of_hash(&hash.to_byte_array()) {
            return Some(h.0);
        }
        self.header_tips.read().unwrap().height_of(hash)
    }

    /// Whether `hash` is marked invalid (`invalidateblock` or rejected `submitblock`).
    pub fn is_block_invalid(&self, hash: &BlockHash) -> bool {
        self.header_ancestry_invalid(*hash)
    }

    /// Remember a consensus-invalid block (not a mutated merkle).
    pub fn note_invalid_block(&self, hash: BlockHash) {
        self.mark_invalid_block(hash);
        self.refresh_header_report();
    }

    fn mark_invalid_block(&self, hash: BlockHash) {
        let inserted = self.invalidated.set.write().unwrap().insert(hash);
        if inserted {
            self.invalidate_header_report();
        }
        self.drop_held(hash);
        self.cache.drop_servable(&hash);
    }

    /// A block failed connect on a consensus rule. Unlike
    /// [`Self::note_invalid_block`], the mark survives restart; mutated bodies,
    /// a future timestamp, and store faults are not this.
    /// True when the mark is on disk.
    /// The accepting role calls [`Self::refresh_header_report`] after dropping
    /// IBD's coordination lock.
    pub fn note_failed_connect(&self, hash: BlockHash) -> bool {
        self.mark_invalid_block(hash);
        self.invalidated.keep_failed(hash)
    }

    /// Every kept connect failure is in `block.invalid` on disk.
    pub fn invalid_marks_on_disk(&self) -> bool {
        !self
            .invalidated
            .pending
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Every hash marked invalid, for a header scan that must not count them.
    pub fn invalid_blocks(&self) -> Vec<BlockHash> {
        self.invalidated
            .set
            .read()
            .unwrap()
            .iter()
            .copied()
            .collect()
    }

    /// A reconstructed compact with the right header hash and wrong txs must
    /// not poison later getdata of that hash.
    #[doc(hidden)]
    pub fn remember_failed_accept(&self, offered: BlockHash, e: &NetError) {
        if matches!(e, NetError::Consensus(m) if m == BLOCK_IS_INVALIDATED || m == BAD_PREVBLK) {
            return;
        }
        let hash = e
            .failing_block_hash()
            .map(BlockHash::from_byte_array)
            .unwrap_or(offered);
        if e.is_mutated()
            || accept_err_is_temporary_time(e)
            || (self.query.trust_peer() && accept_err_is_warn_and_apply(e))
        {
            self.drop_held(hash);
            return;
        }
        if e.failing_block_hash().is_some() || matches!(e, NetError::Rules(_)) {
            let _ = self.note_failed_connect(hash);
            self.refresh_header_report();
            return;
        }
        if let NetError::Consensus(s) = e {
            if !s.to_ascii_lowercase().contains("not found") {
                let _ = self.note_failed_connect(hash);
                self.refresh_header_report();
            }
        }
    }

    /// A failed accept keeps `offered`'s ask only when this hub holds the
    /// block, or the ancestor that failed, invalid, or when its store rows
    /// were missing. The header path walks pending headers without reading
    /// invalid marks, so that ask is what stops it fetching the same body
    /// again. Any other reject (a bad parent, a mutated or too-new copy, a
    /// trusted waive) releases the ask so another copy can be fetched.
    /// True on that verdict, so the caller does not fetch the body again.
    #[doc(hidden)]
    pub fn settle_rejected_ask(
        &self,
        ask: Option<BlockAsk>,
        offered: BlockHash,
        e: &NetError,
    ) -> bool {
        let verdict = self.rejection_keeps_ask(offered, e);
        if let Some(ask) = ask.filter(|_| verdict) {
            ask.keep_until_wipe();
        }
        verdict
    }

    /// Whether a refused block keeps its ask until the wipe, rather than
    /// releasing it for a retry. Callers that retry use this before taking
    /// the ask out of their requested set.
    pub fn rejection_keeps_ask(&self, offered: BlockHash, e: &NetError) -> bool {
        let failed = e
            .failing_block_hash()
            .map(BlockHash::from_byte_array)
            .unwrap_or(offered);
        matches!(e, NetError::Consensus(m) if m == BLOCK_IS_INVALIDATED)
            || self.invalidated.set.read().unwrap().contains(&failed)
            || crate::peer::net_error_is_store_not_found(e)
    }

    /// True if we have a header row (best chain or header-only tip).
    /// Used so we never `getdata` a block inv whose header we have not seen.
    ///
    /// A held body counts only through its row: [`Self::hold_body`] writes
    /// the row when the parent has one. A held orphan has none, so a header
    /// built on it is unconnecting (a `getheaders`), not a child of a known
    /// header that the store then refuses and scores (#2090).
    pub fn knows_header(&self, hash: &BlockHash) -> bool {
        // A header tip is written only after its header row, so the row covers it.
        if self.is_connected(hash) {
            return true;
        }
        #[cfg(debug_assertions)]
        self.note_stored_header_lookup();
        self.query
            .get_header_by_hash(&hash.to_byte_array())
            .ok()
            .flatten()
            .is_some()
    }

    /// `ancestor` is `descendant` or lies on its prev walk (disconnected ok).
    pub fn is_header_ancestor(&self, ancestor: BlockHash, descendant: BlockHash) -> bool {
        if ancestor == descendant {
            return true;
        }
        if ancestor.to_byte_array() == [0u8; 32] {
            return true;
        }
        let mut h = descendant;
        for _ in 0..64 {
            let Some(prev) = self.prev_of(&h) else {
                return false;
            };
            if prev == ancestor {
                return true;
            }
            if prev.to_byte_array() == [0u8; 32] {
                return false;
            }
            h = prev;
        }
        false
    }

    /// Header for a cached, held, archived, or header-only hash.
    ///
    /// A cache hit is the stored body header. It does not rebuild the block.
    /// A miss builds the wire header from the header row, and only that row.
    pub fn header_of(&self, hash: &BlockHash) -> Option<bitcoin::block::Header> {
        if let Some(header) = self.cache.get_header(hash) {
            return Some(header);
        }
        if let Some(b) = self.held_body(hash) {
            return Some(b.header);
        }
        let (_, rec) = self
            .query
            .get_header_by_hash(&hash.to_byte_array())
            .ok()
            .flatten()?;
        let prev = if rec.prev_fk.is_null() {
            BlockHash::from_byte_array([0u8; 32])
        } else {
            BlockHash::from_byte_array(self.query.get_header(rec.prev_fk).ok()?.hash)
        };
        Some(bitcoin::block::Header {
            version: bitcoin::block::Version::from_consensus(rec.version),
            prev_blockhash: prev,
            merkle_root: bitcoin::TxMerkleNode::from_byte_array(rec.merkle_root),
            time: rec.timestamp,
            bits: bitcoin::CompactTarget::from_consensus(rec.bits),
            nonce: rec.nonce,
        })
    }

    /// `submitheader`: decode already succeeded. Missing parent, invalid
    /// parent, and MTP are reject strings (`RPC_VERIFY_ERROR` / `-25`).
    pub fn process_submitted_header(&self, header: &Header) -> Result<(), String> {
        let hash = header.block_hash();
        // A header tip and a connected block both have a header row. The row
        // is the duplicate check.
        if self
            .query
            .get_header_by_hash(&hash.to_byte_array())
            .ok()
            .flatten()
            .is_some()
        {
            return Ok(());
        }
        let prev = header.prev_blockhash;
        let prev_bytes = prev.to_byte_array();
        // Same for the parent, plus a body parked with no header row yet.
        // An all-zero parent is known only to genesis.
        let prev_known = (prev_bytes == [0u8; 32] && hash == self.params.genesis_hash)
            || self
                .query
                .get_header_by_hash(&prev_bytes)
                .ok()
                .flatten()
                .is_some()
            || self.held_body(&prev).is_some();
        if !prev_known {
            return Err("Must submit previous header".into());
        }
        if self.is_block_invalid(&prev) {
            return Err("bad-prevblk".into());
        }
        if let Some(ph) = self.query.height_of_hash(&prev_bytes).ok().flatten() {
            if let Ok(mtp) = rbitcoin_query::median_time_past(self.query.as_ref(), ph) {
                if header.time <= mtp {
                    return Err("time-too-old".into());
                }
            }
        }
        // A submitted header is local. The cell stays off, so the mode does not soften it.
        self.ensure_header(header).map_err(|e| e.to_string())
    }

    /// Validate a header (parent exists, PoW, timestamp/MTP, difficulty)
    /// without writing it to the header store or `header_tips`.
    pub(crate) fn check_header_without_storing(&self, header: &Header) -> Result<(), NetError> {
        let _ = self.header_sync_prev_fk(header, &HashMap::new())?;
        Ok(())
    }

    /// Like `ensure_header`, but returns the header fk for the archive writer
    /// (avoids a second hash-head probe on the hot write path).
    ///
    /// **Fail closed:** non-genesis headers require the parent row to already
    /// exist. Writing `prev_fk = NULL` for a missing parent creates orphan
    /// rows and false resume edges at mainnet scale.
    pub fn ensure_header_fk(&self, header: &Header) -> Result<Fk, NetError> {
        let prev_fk = self.header_sync_prev_fk(header, &HashMap::new())?;
        let rec = header_to_record(prev_fk, header, header.block_hash().to_byte_array());
        let fk = self
            .query
            .ensure_header(&rec)
            .map_err(|e| self.chain_store_error(e))?;
        self.note_header_tip(header);
        Ok(fk)
    }

    /// Persist a headers-message batch (one store `ensure_chain`).
    ///
    /// Fail closed: missing parent is the same error as [`Self::ensure_header_fk`].
    /// Output fks align with `headers`.
    pub fn ensure_headers_batch(&self, headers: &[Header]) -> Result<Vec<Fk>, NetError> {
        crate::reactor::assert_not_reactor("header persist");
        self.persist_headers_batch(headers)
    }

    fn persist_headers_batch(&self, headers: &[Header]) -> Result<Vec<Fk>, NetError> {
        // Flag-off does not write the cell. A caller that already opted in
        // falls through.
        if self.query.trust_peer()
            && !rbitcoin_query::confirm_run::confirm_waive(self.query.as_ref())
        {
            return rbitcoin_query::confirm_run::waive_batch(true, || {
                self.persist_headers_batch(headers)
            });
        }
        if headers.is_empty() {
            return Ok(Vec::new());
        }
        if headers.len() == 1 {
            return Ok(vec![self.ensure_header_fk(&headers[0])?]);
        }
        let mut out = vec![Fk::NULL; headers.len()];
        let mut fresh: Vec<usize> = Vec::new();
        let mut recs: Vec<rbitcoin_store::HeaderRecord> = Vec::new();
        let mut prevs: Vec<[u8; 32]> = Vec::new();
        let mut in_batch: HashMap<[u8; 32], HeaderSyncNode> = HashMap::new();
        for (i, header) in headers.iter().enumerate() {
            let hash = header.block_hash().to_byte_array();
            if let Some((fk, _)) = self
                .query
                .get_header_by_hash(&hash)
                .map_err(NetError::store)?
            {
                out[i] = fk;
                let prev = header.prev_blockhash.to_byte_array();
                remember_stored_header(&mut in_batch, hash, prev, fk, *header, || {
                    self.stored_header_height(&header.block_hash())
                });
                continue;
            }
            self.header_sync_prev_fk(header, &in_batch)?;
            let height = self
                .sync_parent_height(&header.prev_blockhash, &in_batch)
                .map(|p| p.saturating_add(1))
                .unwrap_or(0);
            let min_diff_walk = self.min_diff_walk_bits(header, height, &in_batch);
            in_batch.insert(
                hash,
                HeaderSyncNode {
                    // The store picks the row, and links children to it.
                    fk: Fk::NULL,
                    header: *header,
                    height: Some(height),
                    min_diff_walk: Some(min_diff_walk),
                },
            );
            fresh.push(i);
            recs.push(header_to_record(Fk::NULL, header, hash));
            prevs.push(header.prev_blockhash.to_byte_array());
        }
        if !recs.is_empty() {
            let got = self
                .query
                .ensure_headers(&recs, &prevs)
                .map_err(|e| self.chain_store_error(e))?;
            for (i, fk) in fresh.into_iter().zip(got) {
                out[i] = fk;
            }
        }
        for header in headers {
            self.note_header_tip(header);
        }
        Ok(out)
    }

    #[doc(hidden)]
    pub fn header_sync_prev_fk(
        &self,
        header: &Header,
        in_batch: &HashMap<[u8; 32], HeaderSyncNode>,
    ) -> Result<Fk, NetError> {
        let prev_bytes = header.prev_blockhash.to_byte_array();
        let prev_fk = if prev_bytes == [0u8; 32] {
            // Only genesis has no parent. Any other all-zero parent is
            // missing, as in Core, and gets no row.
            if header.block_hash() != self.params.genesis_hash {
                return Err(NetError::Consensus(
                    "header parent unknown — ensure parent before child".into(),
                ));
            }
            Fk::NULL
        } else if let Some(n) = in_batch.get(&prev_bytes) {
            n.fk
        } else {
            match self
                .query
                .get_header_by_hash(&prev_bytes)
                .map_err(NetError::store)?
            {
                Some((fk, _)) => fk,
                None => {
                    return Err(NetError::Consensus(
                        "header parent unknown — ensure parent before child".into(),
                    ));
                }
            }
        };
        if prev_bytes != [0u8; 32] {
            self.header_sync_contextual(header, in_batch)?;
        }
        Ok(prev_fk)
    }

    /// Off-tip header checks. `validate_header` is only for a confirmed parent,
    /// and that is the call which opens [`rbitcoin_consensus::TrustCollect`].
    #[allow(clippy::too_many_arguments)] // each argument is one caller fact
    fn apply_off_tip_header(
        query: &rbitcoin_query::Query,
        params: &ChainParams,
        header: &Header,
        height: u32,
        mtp: u32,
        parent_time: u32,
        first: Option<rbitcoin_consensus::PeriodFirst>,
        expected: CompactTarget,
    ) -> Result<(), NetError> {
        soften_parent_header(query, header, height, || {
            validate_header_on_parent(
                params,
                Height(height),
                header,
                mtp,
                parent_time,
                first,
                expected,
                header.block_hash().to_byte_array(),
            )
        })
        .map_err(|e| header_reject(header, &rbitcoin_query::ConfirmError::from(e)))
    }

    #[doc(hidden)]
    pub fn header_sync_contextual(
        &self,
        header: &Header,
        in_batch: &HashMap<[u8; 32], HeaderSyncNode>,
    ) -> Result<(), NetError> {
        #[cfg(debug_assertions)]
        self.header_contextual_checks
            .fetch_add(1, Ordering::Relaxed);
        // Same node clock as `connect_at`. `current_now` is the wall clock
        // unless this scope freezes it, so `setmocktime` would not apply.
        self.clock.with_frozen(|| {
            let parent_hash = header.prev_blockhash;
            let parent_bytes = parent_hash.to_byte_array();
            if let Some(ph) = self.query.height_of_hash(&parent_bytes).ok().flatten() {
                return validate_header(
                    self.query.as_ref(),
                    &self.params,
                    Height(ph.0.saturating_add(1)),
                    header,
                )
                .map_err(|e| header_reject(header, &e));
            }
            let parent = self
                .sync_parent_header(&parent_hash, in_batch)
                .ok_or_else(|| {
                    NetError::Consensus("header parent unknown — ensure parent before child".into())
                })?;
            let parent_height = self
                .sync_parent_height(&parent_hash, in_batch)
                .ok_or_else(|| NetError::Consensus("header parent height unknown".into()))?;
            let mtp = self.mtp_off_tip(&parent, in_batch)?;
            let first = self.period_first_off_tip(&parent, parent_height, in_batch);
            let expected =
                self.expected_bits_off_tip(header, &parent, parent_height, first, in_batch)?;
            // `validate_header` opens the collector, and it only runs for a confirmed parent.
            Self::apply_off_tip_header(
                self.query.as_ref(),
                &self.params,
                header,
                parent_height.saturating_add(1),
                mtp,
                parent.time,
                first,
                expected,
            )
        })
    }

    /// Core `AcceptBlock` before a body is kept: `ContextualCheckBlockHeader`,
    /// `CheckBlock`, and `ContextualCheckBlock` against the block's parent,
    /// whether that parent is on the active chain, held, or a stored side
    /// header. Inputs and scripts wait for the branch to connect. A parent
    /// with no header, or past the stored height walk, is left to connect:
    /// `Ok(false)` means no rule ran, not even the merkle root.
    pub fn check_block_on_parent(&self, block: &Block) -> Result<bool, NetError> {
        let prev = block.header.prev_blockhash;
        let (Some(parent), Some(parent_h)) =
            (self.header_of(&prev), self.stored_header_height(&prev))
        else {
            return Ok(false);
        };
        let none = HashMap::new();
        self.header_sync_contextual(&block.header, &none)?;
        let mtp = self.mtp_off_tip(&parent, &none)?;
        let ctx = rbitcoin_consensus::ValidationContext::at(
            &self.params,
            Height(parent_h.saturating_add(1)),
            self.milestone,
        );
        rbitcoin_consensus::block::check_block_on_parent(block, &ctx, mtp)
            .map_err(NetError::Rules)?;
        Ok(true)
    }

    #[doc(hidden)]
    pub fn sync_parent_header(
        &self,
        hash: &BlockHash,
        in_batch: &HashMap<[u8; 32], HeaderSyncNode>,
    ) -> Option<Header> {
        if let Some(n) = in_batch.get(&hash.to_byte_array()) {
            return Some(n.header);
        }
        self.header_of(hash)
    }

    #[doc(hidden)]
    pub fn sync_parent_height(
        &self,
        hash: &BlockHash,
        in_batch: &HashMap<[u8; 32], HeaderSyncNode>,
    ) -> Option<u32> {
        if let Some(n) = in_batch.get(&hash.to_byte_array()) {
            return n.height;
        }
        self.stored_header_height(hash)
    }

    /// Height of a stored header, connected or not. Walks back to a known
    /// height (at most 10_000 headers).
    pub fn stored_header_height(&self, hash: &BlockHash) -> Option<u32> {
        if let Some(h) = self.header_height(hash) {
            return Some(h);
        }
        ancestor_walk(
            hash,
            10_000,
            |cur| {
                #[cfg(debug_assertions)]
                self.stored_height_walk_steps
                    .fetch_add(1, Ordering::Relaxed);
                self.header_of(cur)
            },
            |prev| self.header_height(prev),
        )
    }

    /// Median time past of the 11 headers ending at `parent`.
    ///
    /// Errs instead of taking the median of a partial window: a short prefix
    /// can sit above the real median, so a header between the two would be
    /// rejected as `time-too-old` though it is valid.
    #[doc(hidden)]
    pub fn mtp_off_tip(
        &self,
        parent: &Header,
        in_batch: &HashMap<[u8; 32], HeaderSyncNode>,
    ) -> Result<u32, NetError> {
        let mut times = Vec::with_capacity(11);
        let mut hdr = *parent;
        loop {
            times.push(hdr.time);
            if times.len() == 11 {
                break;
            }
            if hdr.prev_blockhash.to_byte_array() == [0u8; 32] {
                break;
            }
            match self.sync_parent_header(&hdr.prev_blockhash, in_batch) {
                Some(p) => hdr = p,
                None => {
                    return Err(NetError::store(format!(
                        "median time past window incomplete: ancestor {} not loaded",
                        hdr.prev_blockhash
                    )));
                }
            }
        }
        Ok(rbitcoin_primitives::MedianWindow::new(&times)
            .map(rbitcoin_primitives::median_time_past_times)
            .unwrap_or(parent.time))
    }

    /// The header at [`ChainParams::period_first_height`] for the child of
    /// `parent`, on the branch that ends at `parent`.
    #[doc(hidden)]
    pub fn period_first_off_tip(
        &self,
        parent: &Header,
        parent_height: u32,
        in_batch: &HashMap<[u8; 32], HeaderSyncNode>,
    ) -> Option<rbitcoin_consensus::PeriodFirst> {
        let first_h = self
            .params
            .period_first_height(parent_height.saturating_add(1))?;
        self.header_along_off_tip(parent, parent_height, first_h, in_batch)
            .map(|first| rbitcoin_consensus::PeriodFirst::of(&first))
    }

    /// `first` is [`Self::period_first_off_tip`] for the same parent.
    #[doc(hidden)]
    pub fn expected_bits_off_tip(
        &self,
        header: &Header,
        parent: &Header,
        parent_height: u32,
        first: Option<rbitcoin_consensus::PeriodFirst>,
        in_batch: &HashMap<[u8; 32], HeaderSyncNode>,
    ) -> Result<CompactTarget, NetError> {
        let bits =
            self.expected_bits_off_tip_base(header, parent, parent_height, first, in_batch)?;
        Ok(rbitcoin_consensus::header::apply_regtest_pow_overlay(
            &self.params,
            parent_height.saturating_add(1),
            bits,
            parent.time,
            header.time,
        ))
    }

    fn expected_bits_off_tip_base(
        &self,
        header: &Header,
        parent: &Header,
        parent_height: u32,
        first: Option<rbitcoin_consensus::PeriodFirst>,
        in_batch: &HashMap<[u8; 32], HeaderSyncNode>,
    ) -> Result<CompactTarget, NetError> {
        let height = parent_height.saturating_add(1);
        let interval = self.params.difficulty_adjustment_interval();
        if height == 0 {
            return Ok(genesis_block(&self.params).header.bits);
        }
        if !height.is_multiple_of(interval) {
            return Ok(self.min_diff_off_tip(header, parent, parent_height, in_batch));
        }
        if self.params.no_pow_retargeting() {
            return Ok(parent.bits);
        }
        let first =
            first.ok_or_else(|| NetError::Consensus("missing retarget first header".into()))?;
        Ok(rbitcoin_consensus::header::retarget_bits(
            &self.params,
            parent.bits,
            parent.time,
            first,
        ))
    }

    #[doc(hidden)]
    pub fn min_diff_off_tip(
        &self,
        header: &Header,
        parent: &Header,
        parent_height: u32,
        in_batch: &HashMap<[u8; 32], HeaderSyncNode>,
    ) -> CompactTarget {
        if !self.params.allow_min_difficulty_blocks() {
            return parent.bits;
        }
        let limit = self.params.pow_limit.to_compact_lossy();
        if rbitcoin_consensus::header::min_diff_gap(&self.params, parent.time, header.time) {
            return limit;
        }
        let interval = self.params.difficulty_adjustment_interval();
        // `is_multiple_of(0)` panics. Keep that, and do not answer from a cache.
        if interval != 0 {
            if let Some(bits) = in_batch
                .get(&parent.block_hash().to_byte_array())
                .and_then(|node| node.min_diff_walk)
            {
                return bits;
            }
        }
        self.min_diff_walk_slow(parent, parent_height, in_batch)
    }

    /// `min_diff_off_tip` with no time gap. A child reuses its parent's
    /// answer: the walk only moves while bits stay at the pow limit and the
    /// height is not a retarget boundary.
    #[doc(hidden)]
    pub fn min_diff_walk_bits(
        &self,
        header: &Header,
        height: u32,
        in_batch: &HashMap<[u8; 32], HeaderSyncNode>,
    ) -> CompactTarget {
        if !self.params.allow_min_difficulty_blocks() {
            return header.bits;
        }
        let interval = self.params.difficulty_adjustment_interval();
        let limit = self.params.pow_limit.to_compact_lossy();
        if interval != 0 && (height.is_multiple_of(interval) || header.bits != limit) {
            return header.bits;
        }
        if interval != 0 {
            if let Some(bits) = in_batch
                .get(&header.prev_blockhash.to_byte_array())
                .and_then(|node| node.min_diff_walk)
            {
                return bits;
            }
        }
        self.min_diff_walk_slow(header, height, in_batch)
    }

    fn min_diff_walk_slow(
        &self,
        header: &Header,
        height: u32,
        in_batch: &HashMap<[u8; 32], HeaderSyncNode>,
    ) -> CompactTarget {
        let limit = self.params.pow_limit.to_compact_lossy();
        let interval = self.params.difficulty_adjustment_interval();
        let mut h = height;
        let mut bits = header.bits;
        let mut hdr = *header;
        while !h.is_multiple_of(interval) && bits == limit {
            #[cfg(debug_assertions)]
            self.min_diff_walk_steps.fetch_add(1, Ordering::Relaxed);
            // Height 0 has no parent. Missing parent ends the walk below.
            let Some(p) = self.sync_parent_header(&hdr.prev_blockhash, in_batch) else {
                break;
            };
            hdr = p;
            h = h.saturating_sub(1);
            bits = hdr.bits;
        }
        bits
    }

    #[doc(hidden)]
    pub fn header_along_off_tip(
        &self,
        parent: &Header,
        parent_height: u32,
        want: u32,
        in_batch: &HashMap<[u8; 32], HeaderSyncNode>,
    ) -> Option<Header> {
        if want > parent_height {
            return None;
        }
        let mut hdr = *parent;
        let mut h = parent_height;
        while h > want {
            hdr = self.sync_parent_header(&hdr.prev_blockhash, in_batch)?;
            h = h.saturating_sub(1);
        }
        Some(hdr)
    }

    /// Contiguous tip-extension slice for one-shot load (owned Block).
    #[doc(hidden)]
    pub fn confirm_wire_contig(
        &self,
        blocks: &[(Height, Block)],
        pipeline: Option<&WireLoadPipeline>,
    ) -> Option<Vec<(Height, Block)>> {
        if blocks.is_empty() {
            return None;
        }
        let store_path_lo = match self.tip_height() {
            None => 0u32,
            Some(t) => t.saturating_add(1),
        };
        let path_lo = pipeline.map(|p| p.path_lo).unwrap_or(store_path_lo);
        let need: Vec<(Height, Block)> = blocks
            .iter()
            .filter(|(h, b)| {
                let hash = b.block_hash();
                !self.has_block(&hash) && h.0 >= path_lo
            })
            .cloned()
            .collect();
        let mut contig = Vec::new();
        for (h, b) in need {
            if h.0 != path_lo.saturating_add(contig.len() as u32) {
                break;
            }
            contig.push((h, b));
        }
        if contig.is_empty() {
            None
        } else {
            Some(contig)
        }
    }

    /// IBD **load** after lookup stamp: pin + assemble (does not re-lookup).
    ///
    /// Single path: denserels by body range from lookup stamp (`ParentPinStamp` /
    /// plan ranges). No cold denserels dual path.
    pub fn confirm_wire_load_from_plan(
        &self,
        stamped: PlanStampOutcome,
        pipeline: Option<&WireLoadPipeline>,
    ) -> Result<rbitcoin_query::ConfirmLoadOutcome, NetError> {
        consensus_load_from_plan(
            &self.query,
            &self.params,
            self.milestone,
            stamped,
            pipeline,
            &ScriptPreverified::new(),
        )
        .map_err(NetError::from_confirm)
    }

    /// Unified lookup+load from raw wire blocks (no Class-A wire rebuild).
    /// Skips heights already confirmed. Does **not** require prior archive.
    ///
    /// When `pipeline` is `None`, first height must be store tip+1 (legacy).
    /// When `Some`, first height is `pipeline.path_lo` so lookup(N+1) can run
    /// while write(N) has not advanced tip.
    ///
    /// One-shot path (tests / tip-follow): stamp + pin denserels by range + assemble.
    /// IBD load uses [`Self::confirm_wire_load_from_plan`] after BQ TipOnly stamp.
    pub fn confirm_wire_load_phase(
        &self,
        blocks: &[(Height, Block)],
    ) -> Result<Option<rbitcoin_query::ConfirmLoadOutcome>, NetError> {
        self.confirm_wire_load_phase_pipelined(blocks, None)
    }

    /// Load with optional pipeline caches (reserved create fks + in-flight creates).
    ///
    /// One-shot or pipelined load: lookup stamps then pin denserels by range.
    pub fn confirm_wire_load_phase_pipelined(
        &self,
        blocks: &[(Height, Block)],
        pipeline: Option<&WireLoadPipeline>,
    ) -> Result<Option<rbitcoin_query::ConfirmLoadOutcome>, NetError> {
        let Some(contig) = self.confirm_wire_contig(blocks, pipeline) else {
            return Ok(None);
        };
        let ok = confirm_wire_load_phase_pipelined(
            &self.query,
            &self.params,
            self.milestone,
            &contig,
            &ScriptPreverified::new(),
            pipeline,
        )
        .map_err(NetError::from_confirm)?;
        Ok(Some(ok))
    }

    /// WRITE stage: structural + Class C + spend annotate (ordered).
    pub fn confirm_write(&self, batch: ScriptOkBatch) -> Result<Vec<AcceptOutcome>, NetError> {
        let headers = batch.wire_headers().map_err(NetError::from_confirm)?;
        let meta: Vec<(u32, BlockHash)> = batch
            .heights_hashes()
            .into_iter()
            .map(|(h, raw)| (h, BlockHash::from_byte_array(raw)))
            .collect();
        // Held across the write so the chain tip cannot move while the
        // relay-on purge is deciding which tip it stripped. API reads are
        // held only from the tip move to the end of the strip.
        let mp_hold = self.mempool().cloned();
        let mut template_hold = mp_hold.as_ref().map(|mp| mp.connect_hold());
        let settle_window = mp_hold.as_ref().map(|mp| mp.settle_window());
        crate::tx_relay::open_at_tip_move(settle_window.as_ref(), || {
            confirm_write_phase(&self.query, &self.params, self.milestone, batch)
        })
        .map_err(NetError::from_confirm)?;
        if let Some(window) = &settle_window {
            window.open();
        }
        self.note_confirmed_tip_while(&meta, &headers, template_hold.as_mut(), settle_window)?;
        Ok(meta
            .iter()
            .map(|&(height, _)| AcceptOutcome::Accepted { height })
            .collect())
    }

    #[doc(hidden)]
    pub fn note_confirmed_tip(
        &self,
        need_meta: &[(u32, BlockHash)],
        headers: &[Header],
    ) -> Result<(), NetError> {
        self.note_confirmed_tip_while(need_meta, headers, None, None)
    }

    /// Strip the confirmed blocks from the pool, record their fee history
    /// and send their tip events. `window`, the caller's open settle window,
    /// closes once the strip is done, before the fee history.
    #[doc(hidden)]
    pub fn note_confirmed_tip_while(
        &self,
        need_meta: &[(u32, BlockHash)],
        headers: &[Header],
        mut hold: Option<&mut crate::tx_relay::TemplateHold<'_>>,
        window: Option<std::rc::Rc<crate::tx_relay::SettleWindow>>,
    ) -> Result<(), NetError> {
        if headers.len() != need_meta.len() {
            return Err(NetError::store(rbitcoin_store::StoreError::Corrupt(
                "invariant: wire headers length",
            )));
        }
        if let Some(mp) = self.mempool() {
            mp.clear_recent_rejects();
            let mut stripped: Option<[u8; 32]> = None;
            let mut fee_heights = Vec::new();
            let mut stopped_short = false;
            // Catch-up can still write blocks after maintenance starts.
            // Strip those too. Reconstructing before the latch would pace
            // IBD on the pool. Recently-confirmed filtering stays with relay.
            if mp.pool_maintained() {
                for &(height, hash) in need_meta {
                    fee_heights.push(height);
                    let read = self.query.reconstruct_block_by_hash(&hash.to_byte_array());
                    #[cfg(debug_assertions)]
                    let read = if self.test_park.take_fault_strip_read() {
                        Ok(None)
                    } else {
                        read
                    };
                    let Ok(Some(block)) = read else {
                        stopped_short = true;
                        break;
                    };
                    if mp.relay_enabled() {
                        mp.note_recent_confirmed(&block.txdata);
                    }
                    let ids: Vec<_> = block.txdata.iter().map(|t| t.compute_txid()).collect();
                    let spent = spent_outpoints(&block.txdata);
                    let n = mp.remove_for_block_spent(&ids, &spent);
                    rbitcoin_log::debug!(Mempool, "removed {n} confirmed tx(s) @ {hash}");
                    stripped = Some(hash.to_byte_array());
                }
            }
            // A block that cannot be read back cannot be stripped by its
            // txids. Check the whole pool against the chain instead, so no
            // read after the window joins the new tip with a confirmed or
            // conflicting pool transaction.
            // Once that check is done the pool matches the batch's tip, so
            // templates move there as after a full strip.
            if stopped_short {
                // The check finds confirmed transactions by txid. Every
                // caller strips after its write returned, and a write
                // returns only after its `tx.head` drain joined, so the
                // lookup sees every create the batch connected.
                debug_assert!(
                    self.query.head_covers_fence(),
                    "the pool check ran before the batch's tx.head drain"
                );
                match mp.purge_confirmed() {
                    Ok(_) => stripped = need_meta.last().map(|&(_, hash)| hash.to_byte_array()),
                    Err(()) => rbitcoin_log::warn!(
                        "mempool: a confirmed block could not be read back for the pool strip, \
                         and the pool could not be checked against the chain"
                    ),
                }
            }
            if let Some(hash) = stripped {
                if let Some(hold) = hold.as_mut() {
                    hold.commit(hash);
                } else {
                    mp.note_template_prev(hash);
                }
            }
            // The strip is done: API reads go on. The fee history below can
            // sync a file, and no read needs to wait for that.
            drop(window);
            #[cfg(debug_assertions)]
            self.test_park.at(ParkAt::ConfirmBeforeFeeHistory);
            for height in fee_heights {
                mp.note_block_fee_history(Height(height));
            }
        }
        for (&(height, hash), header) in need_meta.iter().zip(headers.iter()) {
            let _ = self.tip_tx.send(TipEvent {
                height,
                hash,
                header: *header,
                reorg_branch_len: 0,
            });
        }
        self.notify.notify_waiters();
        if let Some(&(height, _)) = need_meta.last() {
            self.query.release_index_writebehind(Height(height));
        }
        Ok(())
    }

    /// Core `UpdateTime`: the clock, raised to
    /// [`rbitcoin_query::next_block_mintime`]. Past the future limit no block
    /// on the tip is valid yet, and Core's `CreateNewBlock` refuses
    /// (bitcoin/bitcoin#36192).
    #[doc(hidden)]
    pub fn generate_block_time(&self, tip_h: u32) -> Result<u32, NetError> {
        let mintime =
            rbitcoin_query::next_block_mintime(self.query.as_ref(), &self.params, Height(tip_h))
                .map_err(NetError::from_confirm)?;
        let now = self.clock.now_secs();
        let time = mintime.max(now as u32);
        if rbitcoin_consensus::time_too_new(time, now) {
            return Err(NetError::Rules(
                rbitcoin_consensus::ConsensusError::BadHeader("timestamp too far in future"),
            ));
        }
        Ok(time)
    }

    /// Mine one block paying `script_pubkey` without connecting it.
    ///
    /// `generateblock` with `submit=false` returns the hex for `submitheader`.
    pub fn assemble_block_to_script(
        &self,
        script_pubkey: ScriptBuf,
        extra_txs: Vec<Transaction>,
    ) -> Result<bitcoin::Block, NetError> {
        self.ensure_genesis()?;
        let tip_h = self
            .tip_height()
            .ok_or(NetError::Protocol("generate: no tip"))?;
        let prev = self
            .tip_hash()
            .ok_or(NetError::Protocol("generate: no tip hash"))?;
        let time = self.generate_block_time(tip_h)?;
        self.mine_paying_block(
            prev,
            time,
            tip_h.saturating_add(1),
            script_pubkey,
            extra_txs,
        )
    }

    /// Core `TestBlockValidity` for a `getblocktemplate` proposal: no PoW, no
    /// UTXO write. `Ok` is the block fees in sat; `Err` is Core's reject
    /// string.
    pub fn check_block_proposal(&self, block: &Block) -> Result<u64, String> {
        check_block_proposal_with(
            &self.query,
            &self.params,
            self.milestone,
            self.clock.now_secs() as u32,
            block,
        )
    }

    /// Regtest mines at the next-work bits. An `OP_TRUE` signet uses signet
    /// bits and an empty BIP325 solution so `generatetoaddress` can extend
    /// that challenge the way Bitcoin Core's miner does. The header version is
    /// Core `BlockAssembler`'s: `--block-version`, else `ComputeBlockVersion`
    /// at `prev`.
    #[doc(hidden)]
    pub fn mine_paying_block(
        &self,
        prev: BlockHash,
        time: u32,
        height: u32,
        script_pubkey: ScriptBuf,
        extra_txs: Vec<Transaction>,
    ) -> Result<bitcoin::Block, NetError> {
        let op_true = self
            .params
            .signet_challenge
            .as_ref()
            .is_some_and(|s| s.as_bytes() == [rbitcoin_primitives::OP_TRUE]);
        let deployments = self
            .query
            .deployment_states(
                &self.params,
                Height(height.saturating_sub(1)),
                &prev.to_byte_array(),
            )
            .map_err(NetError::store)?;
        let version = self.gbt_block_version(&deployments);
        if !op_true {
            let bits = rbitcoin_query::expected_next_bits(
                self.query.as_ref(),
                &self.params,
                Height(height),
                time,
            )
            .map_err(NetError::from_confirm)?;
            return try_mine_regtest_paying_bits(
                prev,
                time,
                height,
                script_pubkey,
                extra_txs,
                bits,
                version,
            )
            .map_err(|e| NetError::Consensus(e.into()));
        }
        let bits = self
            .tip_header()
            .map(|h| h.bits)
            .ok_or(NetError::Protocol("generate: no tip header"))?;
        Ok(mine_op_true_signet_paying(
            &self.params,
            prev,
            time,
            height,
            bits,
            script_pubkey,
            extra_txs,
            version,
        ))
    }

    /// One `generate` call refuses more than this many blocks.
    #[doc(hidden)]
    pub const GENERATE_MAX_BLOCKS: u32 = 10_000;

    #[doc(hidden)]
    pub fn refuse_over_cap(nblocks: u32, cap: u32) -> Result<(), NetError> {
        if nblocks > cap {
            return Err(NetError::Consensus(format!(
                "nblocks too large (max {cap})"
            )));
        }
        Ok(())
    }

    #[cfg(debug_assertions)]
    fn generate_stopped(stop: u32, index: u32) -> bool {
        stop != 0 && index == stop
    }

    /// Confirm `nblocks` empty regtest blocks through [`rbitcoin_query::confirm_wire_run`].
    ///
    /// IBD packs at most 144 blocks into one confirm wave. A long fixture uses
    /// that wave. [`Self::generate_to_script_for_rpc_async`] still accepts one block at a time
    /// on `tip-accept` when the test needs chosen txs or the lane.
    #[doc(hidden)]
    pub fn confirm_empty_regtest(&self, nblocks: u32) -> Result<Vec<BlockHash>, NetError> {
        if nblocks == 0 {
            return Ok(Vec::new());
        }
        Self::refuse_over_cap(nblocks, Self::GENERATE_MAX_BLOCKS)?;
        self.ensure_genesis()?;
        // Same hard cap as `CONFIRM_RUN_MAX_BLOCKS` in the IBD packer.
        const WAVE: u32 = 144;
        let mut hashes = Vec::with_capacity(nblocks as usize);
        let mut left = nblocks;
        while left > 0 {
            let n = left.min(WAVE);
            let tip_h = self
                .tip_height()
                .ok_or(NetError::Protocol("confirm: no tip"))?;
            let mut prev = self
                .tip_hash()
                .ok_or(NetError::Protocol("confirm: no tip hash"))?;
            let base = self.generate_block_time(tip_h)?;
            let mut blocks = Vec::with_capacity(n as usize);
            for i in 0..n {
                let height = tip_h.saturating_add(1).saturating_add(i);
                let block =
                    rbitcoin_consensus::mine_empty_regtest(prev, base.saturating_add(i), height);
                prev = block.block_hash();
                hashes.push(prev);
                blocks.push((Height(height), block));
            }
            rbitcoin_query::confirm_wire_run(&self.query, &self.params, self.milestone, &blocks)
                .map_err(NetError::from_confirm)?;
            left = left.saturating_sub(n);
        }
        self.ensure_chain_work_prefix()?;
        // `generate_to_script_for_rpc_async` seals write-behind indexes before it returns.
        // A fixture that turned the filter index on needs that same watermark.
        self.drain_generate_indexes();
        Ok(hashes)
    }

    /// HTTP `generate*`. Mines off the blocking pool and awaits each connect
    /// on `tip-accept`, so a pool thread is not held across the block.
    pub async fn generate_to_script_for_rpc_async(
        self: &std::sync::Arc<Self>,
        nblocks: u32,
        script_pubkey: ScriptBuf,
        extra_txs: Vec<Transaction>,
        record_assembly: bool,
    ) -> Result<Vec<BlockHash>, NetError> {
        self.generate_paying_async(
            nblocks,
            script_pubkey,
            GenerateFirst::Chosen(extra_txs),
            record_assembly,
        )
        .await
    }

    /// RPC `generate` / `generatetoaddress` / `generatetodescriptor`.
    ///
    /// The pool is read after [`Self::generate_lock`] is held. A second call
    /// waits, then selects what the first call left.
    #[doc(hidden)]
    pub async fn generate_pool_for_rpc_async(
        self: &std::sync::Arc<Self>,
        nblocks: u32,
        script_pubkey: ScriptBuf,
    ) -> Result<Vec<BlockHash>, NetError> {
        self.generate_paying_async(nblocks, script_pubkey, GenerateFirst::Pool, true)
            .await
    }

    async fn generate_paying_async(
        self: &std::sync::Arc<Self>,
        nblocks: u32,
        script_pubkey: ScriptBuf,
        first: GenerateFirst,
        record_assembly: bool,
    ) -> Result<Vec<BlockHash>, NetError> {
        if nblocks == 0 {
            return Ok(Vec::new());
        }
        Self::refuse_over_cap(nblocks, Self::GENERATE_MAX_BLOCKS)?;
        // Accept and the blocksonly pool removal share this task. Dropping
        // the request must not leave a connected block's txs in the pool.
        let hub = std::sync::Arc::clone(self);
        crate::reactor::spawn_with_store_budget(async move {
            if hub.tip_height().is_none() {
                let hub_g = std::sync::Arc::clone(&hub);
                crate::tip_accept::run_on_tip_accept_async(move || hub_g.ensure_genesis_inner())
                    .await?;
            }
            let _guard = hub.generate_lock.lock().await;
            let mut hashes = Vec::with_capacity(nblocks as usize);
            let mut extras = match first {
                GenerateFirst::Chosen(txs) => txs,
                GenerateFirst::Pool => {
                    let hub = std::sync::Arc::clone(&hub);
                    crate::reactor::off_pool(move || hub.pool_txs_for_generate()).await
                }
            };
            for i in 0..nblocks {
                #[cfg(debug_assertions)]
                if Self::generate_stopped(hub.generate_fail_before.load(Ordering::Relaxed), i) {
                    return Err(NetError::Consensus(
                        "generate lost the tip during proof-of-work".into(),
                    ));
                }
                let txs = if i == 0 {
                    std::mem::take(&mut extras)
                } else {
                    Vec::new()
                };
                let ids: Vec<Txid> = txs.iter().map(|tx| tx.compute_txid()).collect();
                if record_assembly {
                    let weight = txs.iter().map(|tx| tx.weight().to_wu()).sum();
                    hub.note_block_assembled(weight, txs.len());
                }
                hashes.push(
                    hub.mine_and_accept_paying_async(&script_pubkey, txs)
                        .await?,
                );
                if !ids.is_empty() {
                    Self::park_before_generate_commit(&hub).await;
                    if let Some(mp) = hub.mempool().cloned() {
                        crate::reactor::off_pool(move || mp.commit_generated_txids(&ids))
                            .await
                            .map_err(|e| NetError::Consensus(e.to_string()))?;
                    }
                }
            }
            let hub_d = std::sync::Arc::clone(&hub);
            crate::reactor::off_pool(move || hub_d.drain_generate_indexes()).await;
            Ok(hashes)
        })
        .await
        .expect("generate")
    }

    /// Test latch between accept and `commit_generated_txids`. Release builds
    /// return at once. The wait is on the generate task: aborting the request
    /// does not cancel it.
    async fn park_before_generate_commit(hub: &ChainHub) {
        #[cfg(not(debug_assertions))]
        let _ = hub;
        #[cfg(debug_assertions)]
        if hub.pause_before_generate_commit.load(Ordering::Acquire) {
            hub.generate_commit_parked.store(true, Ordering::Release);
            while hub.pause_before_generate_commit.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
            hub.generate_commit_parked.store(false, Ordering::Release);
        }
    }

    fn drain_generate_indexes(&self) {
        if let Err(e) = self.query.apply_sh_pending() {
            rbitcoin_log::warn!("generate: SH write-behind drain: {e}");
        }
        if let Err(e) = rbitcoin_query::build_indexes_released(&self.query) {
            rbitcoin_log::warn!("generate: index write-behind drain: {e}");
        }
    }

    /// Live pool transactions for the first block of `generate`.
    ///
    /// Caller holds `generate_lock`. The copy does not remove them;
    /// `commit_generated_txids` does that after the block is accepted.
    fn pool_txs_for_generate(&self) -> Vec<Transaction> {
        self.mempool()
            .map(|mp| mp.select_generate_txs(self.block_min_tx_fee_sat_kvb()))
            .unwrap_or_default()
    }

    fn prepare_mined_block(
        &self,
        script_pubkey: &ScriptBuf,
        txs: Vec<Transaction>,
    ) -> Result<(Block, BlockHash), NetError> {
        let tip_h = self
            .tip_height()
            .ok_or(NetError::Protocol("generate: no tip"))?;
        let prev = self
            .tip_hash()
            .ok_or(NetError::Protocol("generate: no tip hash"))?;
        let time = self.generate_block_time(tip_h)?;
        let block = self.mine_paying_block(
            prev,
            time,
            tip_h.saturating_add(1),
            script_pubkey.clone(),
            txs,
        )?;
        Ok((block, prev))
    }

    fn accept_mined_block(&self, block: Block, prev: BlockHash) -> Result<bool, NetError> {
        if self.tip_hash() != Some(prev) {
            return Ok(false);
        }
        match self.accept_block_inner(std::sync::Arc::new(block))? {
            AcceptOutcome::Accepted { .. } => Ok(true),
            other => Err(NetError::Consensus(format!(
                "generate did not extend tip: {other:?}"
            ))),
        }
    }

    async fn mine_and_accept_paying_async(
        self: &std::sync::Arc<Self>,
        script_pubkey: &ScriptBuf,
        txs: Vec<Transaction>,
    ) -> Result<BlockHash, NetError> {
        for _attempt in 0..4 {
            let hub = std::sync::Arc::clone(self);
            let script_pubkey = script_pubkey.clone();
            let txs = txs.clone();
            let (block, prev) =
                crate::reactor::off_pool(move || hub.prepare_mined_block(&script_pubkey, txs))
                    .await?;
            let hash = block.block_hash();
            let hub = std::sync::Arc::clone(self);
            let accepted = crate::tip_accept::run_on_tip_accept_async(move || {
                hub.accept_mined_block(block, prev)
            })
            .await?;
            if accepted {
                return Ok(hash);
            }
        }
        Err(NetError::Consensus(
            "generate lost the tip during proof-of-work".into(),
        ))
    }

    /// HTTP `invalidateblock`: disconnect `hash` and descendants from the
    /// tip. Remember hashes only; [`Self::reconsider_block_async`]
    /// reconstructs from Class A. Then apply the next most-work non-invalid
    /// fork (production: invalidate is not "stay on the stump"). The connect
    /// waits on the request task.
    pub async fn invalidate_block_async(
        self: &std::sync::Arc<Self>,
        hash: BlockHash,
    ) -> Result<(), NetError> {
        let hub = std::sync::Arc::clone(self);
        crate::tip_accept::run_on_tip_accept_async(move || hub.invalidate_block_inner(hash)).await
    }

    #[doc(hidden)]
    pub fn invalidate_block_inner(&self, hash: BlockHash) -> Result<(), NetError> {
        let held_mp = self.mempool().cloned();
        // Before the tip is read, so every block above `hash` is in the walk
        // below, and before the template hold, the order a connect takes the
        // two in. Kept until the replacement fork is active, which reorgs
        // under that hold.
        let guard = self.tip_connect_lock()?;
        let tip = self.tip_height().unwrap_or(0);
        let on_tip = self
            .query
            .height_of_hash(&hash.to_byte_array())
            .map_err(NetError::store)?
            .filter(|h| h.0 <= tip);
        // Core `InvalidateBlock` returns before it marks genesis, and
        // `invalidateblock` then answers null.
        if on_tip == Some(Height(0)) {
            return Ok(());
        }
        let mut disconnected_to: Option<(u32, BlockHash)> = None;
        // One mark for the disconnect and the replacement fork. Nested holds
        // commit into it and do not publish, so the drop below is the only
        // template send. `template_prev` stays locked, so the Arc has to
        // outlive the hold.
        let mut template_hold = held_mp
            .as_ref()
            .filter(|_| on_tip.is_some())
            .map(|mp| mp.template_hold());
        let was_ibd = on_tip.is_some() && self.in_ibd();
        if let Some(h) = on_tip {
            let mut path = Vec::new();
            for ht in h.0..=tip {
                if let Some(b) = self.block_at_height(ht)? {
                    let bh = b.block_hash();
                    self.invalidated.set.write().unwrap().insert(bh);
                    self.drop_held(bh);
                    self.cache.drop_servable(&bh);
                    path.push(bh);
                }
            }
            if !path.is_empty() {
                self.invalidated.paths.write().unwrap().push(InvalidPath {
                    hashes: path,
                    connected: true,
                });
            }
            let keep = h.0.saturating_sub(1);
            let removed = tip.saturating_sub(keep);
            let disconnected = self.disconnect_to(keep);
            self.revalidate_header_report();
            disconnected?;
            let stump = self.tip_hash();
            if let Some(stump) = stump {
                disconnected_to = Some((removed, stump));
            }
        } else if self.knows_header(&hash) || self.held_body(&hash).is_some() {
            // Side branch: mark it and keep the body. The mark keeps it off
            // the chain. The body is what reconsider and a child still need.
            self.invalidated.set.write().unwrap().insert(hash);
            // Reconsider still uses the hold. Peers must not get this body.
            self.cache.drop_servable(&hash);
            self.revalidate_header_report();
            self.invalidated.paths.write().unwrap().push(InvalidPath {
                hashes: vec![hash],
                connected: false,
            });
        } else {
            return Err(NetError::Consensus("Block not found".into()));
        }
        let activated = self.activate_best_side_branch(&guard, &[], &HashSet::new());
        // The fork's own hold is nested, so it did not publish. Commit the
        // tip this call leaves, then drop: one send, after that tip is final.
        // Activation may already have moved the tip, including before a fault.
        if let Some((removed, _)) = disconnected_to {
            if removed > 0 {
                if let Some(tip) = self.tip_hash() {
                    if let Some(hold) = template_hold.as_mut() {
                        hold.commit(tip.to_byte_array());
                    }
                }
            }
        }
        drop(template_hold);
        drop(guard);
        if on_tip.is_some() {
            self.maintain_pool_after_ibd(was_ibd);
        }
        if let Some((removed, stump)) = disconnected_to {
            if removed > 0 && self.tip_hash() == Some(stump) {
                if let (Some(height), Some(tip_hash), Some(header)) =
                    (self.tip_height(), self.tip_hash(), self.tip_header())
                {
                    let _ = self.tip_tx.send(TipEvent {
                        height,
                        hash: tip_hash,
                        header,
                        reorg_branch_len: removed,
                    });
                    self.notify.notify_waiters();
                }
            }
        }
        // Activation may move the tip before a fault, so evict before it is
        // returned.
        if let Some(mp) = self.mempool() {
            mp.evict_after_reorg();
        }
        activated
    }

    /// HTTP `reconsiderblock`: clear the invalid mark on `hash`, its
    /// descendants and its ancestors, then activate the most-work chain.
    /// Header-only descendants stay header tips. The connect waits on the
    /// request task.
    pub async fn reconsider_block_async(
        self: &std::sync::Arc<Self>,
        hash: BlockHash,
    ) -> Result<(), NetError> {
        let hub = std::sync::Arc::clone(self);
        crate::tip_accept::run_on_tip_accept_async(move || hub.reconsider_block_inner(hash)).await
    }

    #[doc(hidden)]
    pub fn reconsider_block_inner(&self, hash: BlockHash) -> Result<(), NetError> {
        // A header row, a parked body, or a mark this process set. The body
        // may already be gone; the mark still has to clear.
        let known = self
            .query
            .get_header_by_hash(&hash.to_byte_array())
            .ok()
            .flatten()
            .is_some()
            || self.load_side_body(&hash).is_some()
            || self.invalidated.set.read().unwrap().contains(&hash);
        if !known {
            return Err(NetError::Consensus("Block not found".into()));
        }

        let mut related: HashSet<BlockHash> = HashSet::new();
        related.insert(hash);
        let mut walk = hash;
        // To the active chain however far it is: an ancestor left marked would
        // keep `hash` off the chain. The zero parent has no header row, which
        // ends the walk.
        while let Some(prev) = self.prev_of(&walk) {
            related.insert(prev);
            if self.is_connected(&prev) {
                break;
            }
            walk = prev;
        }

        self.mark_branches_beside(hash, &related);
        self.invalidated.set.write().unwrap().remove(&hash);
        let paths = self.take_reconsidered_paths(hash, &related);
        {
            let mut inv = self.invalidated.set.write().unwrap();
            for path in &paths {
                for h in &path.hashes {
                    inv.remove(h);
                }
            }
            for h in &related {
                inv.remove(h);
            }
        }
        // A block that failed validation is marked but on no path. A block
        // still on a path is not under `hash`, or the path was taken whole.
        let mut marked = self.invalidated.set.read().unwrap().clone();
        for path in self.invalidated.paths.read().unwrap().iter() {
            for h in &path.hashes {
                marked.remove(h);
            }
        }
        let under: HashSet<BlockHash> = marked
            .into_iter()
            .filter(|h| self.descends_from(*h, hash))
            .collect();
        self.invalidated
            .set
            .write()
            .unwrap()
            .retain(|h| !under.contains(h));
        self.invalidated.prune_failed();

        let restored: HashSet<BlockHash> = paths
            .iter()
            .flat_map(|p| p.hashes.iter().copied())
            .collect();
        let validated: HashSet<BlockHash> = paths
            .iter()
            .filter(|p| p.connected)
            .flat_map(|p| p.hashes.iter().copied())
            .collect();
        let mut leaves: Vec<BlockHash> = paths
            .iter()
            .filter_map(|p| p.hashes.last().copied())
            .collect();
        leaves.push(hash);
        let applied = self.apply_after_reconsider(&leaves, &restored, &validated);
        self.revalidate_header_report();
        applied
    }

    /// Core `ActivateBestChain` after `reconsiderblock`: activate the most-work
    /// side branch. Then keep the restored leaves that lost as fork tips.
    fn apply_after_reconsider(
        &self,
        leaves: &[BlockHash],
        restored: &HashSet<BlockHash>,
        validated: &HashSet<BlockHash>,
    ) -> Result<(), NetError> {
        let activated = self
            .tip_connect_lock()
            .and_then(|guard| self.activate_best_side_branch(&guard, leaves, restored));
        // The paths that named these leaves are gone, so park before a fault
        // is returned.
        self.park_restored_leaves(leaves, restored, validated);
        activated
    }

    /// Core `ActivateBestChain` after `invalidateblock` or `reconsiderblock`:
    /// connect the most-work side branch, and try the next one when a block
    /// fails. The failed block is marked invalid, as Core's `InvalidBlockFound`
    /// does; it is not the caller's error. A store fault is.
    fn activate_best_side_branch(
        &self,
        _connect: &std::sync::MutexGuard<'_, ()>,
        leaves: &[BlockHash],
        restored: &HashSet<BlockHash>,
    ) -> Result<(), NetError> {
        // A failed tip may stay a candidate (a time reject is not a mark), so
        // each tip is tried once.
        let mut tried = HashSet::new();
        let mut fault = None;
        loop {
            let untried = self.side_branches(leaves, restored, &tried);
            let Some(branch) = self.most_work_branch(untried, &mut fault) else {
                break;
            };
            let branch_tip = branch[branch.len() - 1].block_hash();
            tried.insert(branch_tip);
            match self.accept_branch_prefix(&branch) {
                Ok((AcceptOutcome::Accepted { .. }, Some(_))) => {}
                Ok(_) => break,
                Err(NetError::Protocol(s)) if s.contains("branch parent not on chain") => {}
                Err(e) if e.is_local_fault() => {
                    fault.get_or_insert(e);
                    break;
                }
                Err(e) => self.remember_failed_accept(branch_tip, &e),
            }
        }
        fault.map_or(Ok(()), Err)
    }

    /// Keep each restored leaf that is still a side tip as a fork tip, so a
    /// later `invalidateblock` can return to it. Every block to it must have
    /// been connected before: it came off the active chain, or it is at or
    /// under a fork tip. A leaf under a fork tip or another kept leaf is not a
    /// tip. A held child that never connected does not hide it.
    fn park_restored_leaves(
        &self,
        leaves: &[BlockHash],
        restored: &HashSet<BlockHash>,
        validated: &HashSet<BlockHash>,
    ) {
        let forks: HashSet<BlockHash> = self.fork_tips.read().unwrap().iter().collect();
        let mut under_valid = HashSet::new();
        let mut kept = Vec::new();
        for branch in self.side_branches(leaves, restored, &HashSet::new()) {
            let hashes: Vec<BlockHash> = branch.iter().map(|b| b.block_hash()).collect();
            let (tip, below) = hashes.split_last().expect("a side branch is not empty");
            let was_connected = hashes
                .iter()
                .rev()
                .take_while(|h| !forks.contains(*h))
                .all(|h| validated.contains(h));
            let keep = leaves.contains(tip) && was_connected;
            if keep {
                kept.push(*tip);
            }
            // An existing fork tip covers its ancestors even when this call
            // does not keep that tip.
            if keep || forks.contains(tip) {
                under_valid.extend(below.iter().copied());
            }
        }
        let mut forks = self.fork_tips.write().unwrap();
        for tip in kept {
            if !under_valid.contains(&tip) {
                forks.insert(tip);
            }
        }
    }

    /// Side branches to fork tips, held bodies, precious, and `leaves`, built
    /// one at a time. A branch through an invalid block is left out, and so
    /// is a tip in `skip`.
    fn side_branches<'a>(
        &'a self,
        leaves: &[BlockHash],
        restored: &'a HashSet<BlockHash>,
        skip: &HashSet<BlockHash>,
    ) -> impl Iterator<Item = Vec<Arc<Block>>> + 'a {
        let inv = self.invalidated.set.read().unwrap().clone();
        let mut starts: Vec<BlockHash> = self.fork_tips.read().unwrap().iter().collect();
        starts.extend(self.held_bodies.read().unwrap().keys());
        starts.extend(*self.precious.read().unwrap());
        starts.extend(leaves.iter().copied());
        let mut seen = HashSet::new();
        starts.retain(|s| seen.insert(*s));
        starts.retain(|s| !skip.contains(s));
        starts
            .into_iter()
            .filter_map(move |s| self.assemble_side_branch(s, restored))
            .filter(move |br| !br.iter().any(|b| inv.contains(&b.block_hash())))
    }

    /// The branch with the most total chain work, as in Core's
    /// `CBlockIndexWorkComparator`. Equal work prefers the precious tip, then
    /// the first-seen held tip. A branch whose work cannot be summed is
    /// skipped. The first store fault among those is kept in `fault`.
    fn most_work_branch(
        &self,
        branches: impl Iterator<Item = Vec<Arc<Block>>>,
        fault: &mut Option<NetError>,
    ) -> Option<Vec<Arc<Block>>> {
        let precious = *self.precious.read().unwrap();
        let mut best: Option<(Work, bool, u64, Vec<Arc<Block>>)> = None;
        for branch in branches {
            let w = match self.branch_chain_work(&branch) {
                Ok(w) => w,
                Err(e) => {
                    if e.is_local_fault() && fault.is_none() {
                        *fault = Some(e);
                    }
                    continue;
                }
            };
            let tip = branch[branch.len() - 1].block_hash();
            let is_p = Some(tip) == precious;
            let seq = self.held_bodies.read().unwrap().seq(tip);
            let take = match &best {
                None => true,
                Some((bw, was_p, bseq, _)) => held_branch_beats(w, is_p, seq, *bw, *was_p, *bseq),
            };
            if take {
                best = Some((w, is_p, seq, branch));
            }
        }
        best.map(|(_, _, _, branch)| branch)
    }

    /// Core marks each block under a rejected one. Here a side block is only
    /// invalid through the marked ancestor, so before `reconsiderblock hash`
    /// clears `ancestors`, mark the side branches that leave them elsewhere.
    /// A mark that stands in for a failure kept across restart is kept too.
    /// Only tracked branches: one that is in none of the fork tips, header
    /// tips and held bodies, and is not the `preciousblock` one, is not
    /// found. Only a new block on it could bring it back.
    fn mark_branches_beside(&self, hash: BlockHash, ancestors: &HashSet<BlockHash>) {
        // The ancestors from `hash` down to the deepest marked one. A branch
        // that leaves the others is not invalid.
        let mut invalid = Vec::new();
        let mut marked = 0;
        let mut walk = hash;
        while let Some(prev) = self.prev_of(&walk).filter(|prev| ancestors.contains(prev)) {
            invalid.push(prev);
            if self.invalidated.set.read().unwrap().contains(&prev) {
                marked = invalid.len();
            }
            walk = prev;
        }
        invalid.truncate(marked);
        if invalid.is_empty() {
            return;
        }
        // From here on up the block is under a failure kept across restart.
        let kept = {
            let failed = self.invalidated.failed.read().unwrap();
            invalid.iter().rposition(|h| failed.contains(h))
        };
        let invalid: HashMap<BlockHash, bool> = invalid
            .into_iter()
            .enumerate()
            .map(|(i, h)| (h, kept.is_some_and(|k| i <= k)))
            .collect();
        let mut tips: Vec<BlockHash> = self.fork_tips.read().unwrap().iter().collect();
        tips.extend(self.header_tips.read().unwrap().hashes());
        tips.extend(self.held_bodies.read().unwrap().keys());
        tips.extend(*self.precious.read().unwrap());
        let mut seen = HashSet::new();
        let mut beside = Vec::new();
        for tip in tips {
            let mut child = tip;
            while !ancestors.contains(&child) && seen.insert(child) {
                let Some(parent) = self.prev_of(&child) else {
                    break;
                };
                if let Some(&kept) = invalid.get(&parent) {
                    beside.push(child);
                    self.cache.drop_servable(&child);
                    if kept {
                        self.invalidated.keep_failed(child);
                    }
                    break;
                }
                if self.is_connected(&parent) {
                    break;
                }
                child = parent;
            }
        }
        self.invalidated.set.write().unwrap().extend(beside);
    }

    /// Take what `reconsiderblock hash` clears out of the invalidated paths:
    /// the descendants of `hash` and its `ancestors`, as Core
    /// `ResetBlockFailureFlags` does. A path that forks off below `hash` keeps
    /// its blocks past the fork.
    fn take_reconsidered_paths(
        &self,
        hash: BlockHash,
        ancestors: &HashSet<BlockHash>,
    ) -> Vec<InvalidPath> {
        let mut taken = Vec::new();
        self.invalidated.paths.write().unwrap().retain_mut(|p| {
            let whole = p.hashes.contains(&hash)
                || p.hashes
                    .first()
                    .is_some_and(|h| self.descends_from(*h, hash));
            let n = if whole {
                p.hashes.len()
            } else {
                p.hashes
                    .iter()
                    .take_while(|h| ancestors.contains(*h))
                    .count()
            };
            if n > 0 {
                taken.push(InvalidPath {
                    hashes: p.hashes.drain(..n).collect(),
                    connected: p.connected,
                });
            }
            !p.hashes.is_empty()
        });
        taken
    }

    /// Whether `ancestor` is an ancestor of `hash`. Off the active chain this walks
    /// the parents; from the first connected one on, heights decide.
    fn descends_from(&self, hash: BlockHash, ancestor: BlockHash) -> bool {
        let connected_at = |h: &BlockHash| self.query.published_height_of_hash(&h.to_byte_array());
        let mut walk = hash;
        while let Some(prev) = self.prev_of(&walk) {
            if prev == ancestor {
                return true;
            }
            if let Some(fork) = connected_at(&prev) {
                return connected_at(&ancestor).is_some_and(|a| a < fork);
            }
            walk = prev;
        }
        false
    }

    /// HTTP `preciousblock`: prefer this hash among equal-work competing
    /// tips. The connect waits on the request task.
    pub async fn precious_block_async(
        self: &std::sync::Arc<Self>,
        hash: BlockHash,
    ) -> Result<(), NetError> {
        let hub = std::sync::Arc::clone(self);
        crate::tip_accept::run_on_tip_accept_async(move || hub.precious_block_inner(hash)).await
    }

    #[doc(hidden)]
    pub fn precious_block_inner(&self, hash: BlockHash) -> Result<(), NetError> {
        if self.is_block_invalid(&hash) {
            return Ok(());
        }
        let branch = self.assemble_side_branch(hash, &HashSet::new());
        if branch.is_none() && !self.is_connected(&hash) {
            return Err(NetError::Consensus("Block not found".into()));
        }
        let prev = *self.precious.read().unwrap();
        *self.precious.write().unwrap() = Some(hash);
        let result = if let Some(branch) = branch {
            match self.accept_branch_inner(&branch) {
                Err(NetError::Protocol(s)) if s.contains("branch parent not on chain") => Ok(()),
                other => other.map(|_| ()),
            }
        } else {
            self.try_apply_held(None).map(|_| ())
        };
        if let Err(e) = result {
            *self.precious.write().unwrap() = prev;
            return Err(e);
        }
        Ok(())
    }

    /// Accept a block that extends the tip, or reorg to a stronger competing tip / branch.
    pub fn accept_block(&self, block: Block) -> Result<AcceptOutcome, NetError> {
        crate::tip_accept::run_on_tip_accept(|| self.accept_incoming(Arc::new(block), false, false))
    }

    /// SV2 solution submit. Connect runs on `tip-accept`; the caller awaits.
    pub async fn accept_block_async(
        self: &std::sync::Arc<Self>,
        block: Block,
    ) -> Result<AcceptOutcome, NetError> {
        let hub = std::sync::Arc::clone(self);
        crate::tip_accept::run_on_tip_accept_async(move || {
            hub.accept_incoming(std::sync::Arc::new(block), false, false)
        })
        .await
    }

    #[doc(hidden)]
    pub fn accept_block_inner(&self, block: Arc<Block>) -> Result<AcceptOutcome, NetError> {
        self.accept_incoming(block, false, false)
    }

    #[doc(hidden)]
    pub fn accept_incoming(
        &self,
        block: Arc<Block>,
        hold_unconnected: bool,
        waive: bool,
    ) -> Result<AcceptOutcome, NetError> {
        let hash = block.block_hash();
        if self.already_have(hash) {
            return Ok(AcceptOutcome::AlreadyHave);
        }
        if self.invalidated.set.read().unwrap().contains(&hash) {
            return Err(NetError::Consensus(BLOCK_IS_INVALIDATED.into()));
        }
        if rbitcoin_consensus::block_mutated_without_coinbase(&block) {
            return Err(NetError::Mutated(
                "bad-cb-missing, 64-byte transaction".into(),
            ));
        }

        let _guard = self.tip_connect_lock()?;
        // Same hash already tip/confirmed (or won a concurrent accept): drop —
        // do not plan Class A or assign create fks a second time (I4).
        if self.already_have(hash) {
            return Ok(AcceptOutcome::AlreadyHave);
        }

        let prev = block.header.prev_blockhash;
        match self.tip_height() {
            None => {
                if prev.to_byte_array() != [0u8; 32] {
                    return Err(NetError::Protocol("non-genesis without tip"));
                }
                self.connect_at(0, block, waive, None)?;
                Ok(AcceptOutcome::Accepted { height: 0 })
            }
            Some(tip_h) => {
                if prev.to_byte_array() == [0u8; 32] {
                    return Err(NetError::Protocol("non-genesis prev is zero"));
                }
                let tip_hash = self
                    .try_tip_hash()?
                    .ok_or(NetError::Protocol("missing tip hash"))?;
                if prev == tip_hash {
                    let height = tip_h.saturating_add(1);
                    self.remember_cmpct_prefill_from_block(block.as_ref());
                    // T3: a fully-held strictly heavier branch outranks this
                    // child. Switch now instead of spending a wave on the
                    // lighter block first. A coinbase-only child has no tx
                    // scripts to save, so do not preempt for it.
                    if block.txdata.len() > 1 {
                        if let Some(branch) = self.held_heavier_branch(block.as_ref()) {
                            let branch_tip = branch.last().map(|b| b.block_hash());
                            match self.accept_branch_locked(&branch) {
                                Ok(AcceptOutcome::IgnoredWeaker) => {}
                                Ok(_) => {
                                    // The branch connected, not this child.
                                    if hold_unconnected {
                                        self.hold_body(Arc::clone(&block), waive);
                                    }
                                    if self.is_connected(&hash) {
                                        return Ok(AcceptOutcome::Accepted { height });
                                    }
                                    return Ok(AcceptOutcome::IgnoredWeaker);
                                }
                                Err(e) => {
                                    // A local fault is ours, not a peer verdict.
                                    if e.is_local_fault() {
                                        return Err(e);
                                    }
                                    if let Some(h) = branch_tip {
                                        self.remember_failed_accept(h, &e);
                                    }
                                    if self.is_connected(&hash) {
                                        return Ok(AcceptOutcome::Accepted { height });
                                    }
                                    if self.try_tip_hash()? != Some(tip_hash) {
                                        if hold_unconnected {
                                            self.hold_body(Arc::clone(&block), waive);
                                        }
                                        return Ok(AcceptOutcome::IgnoredWeaker);
                                    }
                                }
                            }
                        }
                    }
                    if hold_unconnected {
                        if let Some(sib) = self.equal_work_sibling(hash, &block, waive) {
                            let preferred = Arc::clone(&block);
                            let won =
                                self.connect_at_impl(height, block, waive, None, Some(sib))?;
                            if won {
                                return Ok(AcceptOutcome::Accepted { height });
                            }
                            // The sibling connected. Park this equal-work
                            // loser and tell its caller it did not win. A
                            // loser that failed its own verdict is already
                            // invalid; do not re-park it.
                            if !self.is_block_invalid(&hash) {
                                self.hold_body(preferred, waive);
                            }
                            return Ok(AcceptOutcome::IgnoredWeaker);
                        }
                    }
                    self.connect_at(height, block, waive, None)?;
                    return Ok(AcceptOutcome::Accepted { height });
                }
                if self.is_block_invalid(&prev) {
                    return Err(NetError::Consensus(BAD_PREVBLK.into()));
                }

                let parent_h = self
                    .query
                    .height_of_hash(&prev.to_byte_array())
                    .map_err(NetError::store)?;
                // The tip path waives inside `connect_at`. This side block
                // uses that same session bit. Proof-of-work and bad nBits stay
                // errors because they are not on the warn list.
                if parent_h.is_some() || self.knows_header(&prev) {
                    rbitcoin_query::confirm_run::waive_batch(waive, || {
                        self.check_block_on_parent(&block)
                    })?;
                }
                let Some(parent_h) = parent_h else {
                    if hold_unconnected {
                        self.hold_body(block, waive);
                    }
                    return Err(NetError::UnknownParent);
                };

                let new_height = parent_h.0.saturating_add(1);

                if new_height == tip_h {
                    // Park before the branch attempt so connect reads this
                    // session bit. Only an equal-work loser stays parked.
                    // A hold that was already here stays across a fault.
                    let already =
                        hold_unconnected && self.held_bodies.read().unwrap().contains(&hash);
                    if hold_unconnected {
                        // Re-hold so a trusted session can set the waive bit.
                        self.hold_body(Arc::clone(&block), waive);
                    }
                    let out = self.accept_branch_locked(std::slice::from_ref(&block));
                    if hold_unconnected
                        && !already
                        && !matches!(out, Ok(AcceptOutcome::IgnoredWeaker))
                    {
                        self.drop_held(hash);
                    }
                    return out;
                }

                if hold_unconnected {
                    self.hold_body(block, waive);
                }
                Err(NetError::SideBlock)
            }
        }
    }

    /// Connect a contiguous branch `[blocks[0]…blocks[n]]` where `blocks[0].prev` is on our chain.
    /// Reorgs if the new path has strictly more work than our path from the fork.
    pub fn accept_branch(&self, blocks: &[Arc<Block>]) -> Result<AcceptOutcome, NetError> {
        crate::tip_accept::run_on_tip_accept(|| self.accept_branch_inner(blocks))
    }

    fn accept_branch_inner(&self, blocks: &[Arc<Block>]) -> Result<AcceptOutcome, NetError> {
        let _guard = self.tip_connect_lock()?;
        self.accept_branch_locked(blocks)
    }

    /// Err when any block of `blocks` fails connect, even when a heavier
    /// valid prefix stays the tip.
    fn accept_branch_locked(&self, blocks: &[Arc<Block>]) -> Result<AcceptOutcome, NetError> {
        let (out, failed) = self.accept_branch_prefix(blocks)?;
        failed.map_or(Ok(out), Err)
    }

    /// [`Self::accept_branch_locked`] that also reports a kept prefix: when a
    /// block fails after a heavier valid prefix connected, that prefix stays
    /// the tip and the failure is returned beside `Accepted`.
    fn accept_branch_prefix(
        &self,
        blocks: &[Arc<Block>],
    ) -> Result<(AcceptOutcome, Option<NetError>), NetError> {
        self.accept_branch_precheck(blocks)?;
        let fork_height = self.accept_branch_fork_height(blocks)?;
        let old_work = self.work_from_fork_to_tip(fork_height)?;
        if self.accept_branch_weaker(blocks, old_work)? {
            return Ok((AcceptOutcome::IgnoredWeaker, None));
        }
        self.accept_branch_check_headers(blocks, fork_height)?;
        let old_path = self.accept_branch_collect_old(fork_height)?;
        let mp_hold = self.mempool().cloned();
        // A branch that disconnects nothing only extends the tip: each
        // `connect_at` holds reads in its own settle window, as a single
        // connect does. A disconnect holds them for the whole branch, and so
        // does a restore (`accept_branch_restore`) from its first disconnect.
        let mut reorg = BranchReorg {
            hold: mp_hold.as_ref().map(|mp| {
                if old_path.is_empty() {
                    mp.connect_hold()
                } else {
                    mp.template_hold()
                }
            }),
            window: None,
            gone: Vec::new(),
            tips: Vec::new(),
        };
        let was_ibd = self.in_ibd();
        self.accept_branch_disconnect(fork_height, &mut reorg)?;
        let base = fork_height.map(|h| h + 1).unwrap_or(0);
        let res = self.accept_branch_connect(blocks, fork_height, old_work, &old_path, &mut reorg);
        self.finish_branch_reorg(reorg, was_ibd);
        let (connected, failed) = res?;
        self.announce_reorg_len.store(0, Ordering::Relaxed);
        let height = base + (connected.len() as u32) - 1;
        {
            let mut held = self.held_bodies.write().unwrap();
            for b in connected {
                held.remove(&b.block_hash());
            }
        }
        {
            let mut forks = self.fork_tips.write().unwrap();
            if let Some(old) = old_path.last() {
                forks.insert(old.block_hash());
            }
            for b in connected {
                forks.remove(&b.block_hash());
            }
        }
        Ok((AcceptOutcome::Accepted { height }, failed))
    }

    fn accept_branch_precheck(&self, blocks: &[Arc<Block>]) -> Result<(), NetError> {
        if blocks.is_empty() {
            return Err(NetError::Protocol("empty branch"));
        }
        if blocks
            .iter()
            .any(|b| self.is_block_invalid(&b.block_hash()))
        {
            return Err(NetError::Consensus(BLOCK_IS_INVALIDATED.into()));
        }
        for w in blocks.windows(2) {
            if w[1].header.prev_blockhash != w[0].block_hash() {
                return Err(NetError::Protocol("branch not linked"));
            }
        }
        Ok(())
    }

    fn accept_branch_fork_height(&self, blocks: &[Arc<Block>]) -> Result<Option<u32>, NetError> {
        let fork_prev = blocks[0].header.prev_blockhash;
        if fork_prev.to_byte_array() == [0u8; 32] {
            if self.tip_height().is_some() {
                return Err(NetError::Protocol("non-genesis prev is zero"));
            }
            return Ok(None);
        }
        Ok(Some(
            self.query
                .height_of_hash(&fork_prev.to_byte_array())
                .map_err(NetError::store)?
                .ok_or(NetError::Protocol("branch parent not on chain"))?
                .0,
        ))
    }

    #[doc(hidden)]
    pub fn branch_header_work(&self, blocks: &[Arc<Block>]) -> Result<Work, NetError> {
        if self.tip_height().is_some()
            && blocks
                .iter()
                .any(|b| b.header.prev_blockhash.to_byte_array() == [0u8; 32])
        {
            return Err(NetError::Protocol("non-genesis prev is zero"));
        }
        let mut works = Vec::with_capacity(blocks.len());
        for b in blocks {
            works.push(
                crate::most_work::header_work_checked(&b.header)
                    .map_err(|_| NetError::Consensus("zero target".into()))?,
            );
        }
        crate::most_work::sum_work(works.into_iter())
            .map_err(|_| NetError::Consensus("work overflow".into()))
    }

    /// Total chain work of `blocks` connected on their fork point.
    #[doc(hidden)]
    pub fn branch_chain_work(&self, blocks: &[Arc<Block>]) -> Result<Work, NetError> {
        let branch = self.branch_header_work(blocks)?;
        let Some(fork_height) = self.accept_branch_fork_height(blocks)? else {
            return Ok(branch);
        };
        self.ensure_chain_work_prefix()?;
        let base = self
            .chain_work_prefix
            .read()
            .unwrap()
            .get(fork_height as usize)
            .copied()
            .ok_or_else(|| {
                NetError::Store(format!(
                    "invariant: no chain work at fork height {fork_height}"
                ))
            })?;
        Ok(crate::most_work::saturating_add_work(base, branch))
    }

    fn accept_branch_weaker(
        &self,
        blocks: &[Arc<Block>],
        old_work: Work,
    ) -> Result<bool, NetError> {
        let new_work = self.branch_header_work(blocks)?;
        let branch_tip = blocks.last().map(|b| b.block_hash());
        let precious = *self.precious.read().unwrap() == branch_tip;
        let equal_work = !work_better(new_work, old_work) && !work_better(old_work, new_work);
        Ok(self.tip_height().is_some()
            && !work_better(new_work, old_work)
            && !(precious && equal_work))
    }

    fn accept_branch_collect_old(
        &self,
        fork_height: Option<u32>,
    ) -> Result<Vec<Arc<Block>>, NetError> {
        let tip_h = self.tip_height().unwrap_or(0);
        let fh = fork_height.unwrap_or(tip_h);
        let mut old_path = Vec::with_capacity(tip_h.saturating_sub(fh) as usize);
        for h in (fh + 1)..=tip_h {
            let b = self.block_at_height(h)?.ok_or_else(|| {
                NetError::Store(format!("invariant: no body at connected height {h}"))
            })?;
            old_path.push(Arc::new(b));
        }
        Ok(old_path)
    }

    /// Hash and bits for every header before any `disconnect_to`. The first
    /// block's parent is on the best chain. Later parents are this branch.
    #[doc(hidden)]
    pub fn accept_branch_check_headers(
        &self,
        blocks: &[Arc<Block>],
        fork_height: Option<u32>,
    ) -> Result<(), NetError> {
        let Some(fork_h) = fork_height else {
            return Ok(());
        };
        // One sample of the node clock for the whole branch, as `connect_at`
        // does for a tip block. Otherwise a heavier fork is judged on the
        // wall clock after `setmocktime`.
        self.clock.with_frozen(|| {
            let mut batch = HashMap::with_capacity(blocks.len());
            for (i, b) in blocks.iter().enumerate() {
                let height = fork_h.saturating_add(1).saturating_add(i as u32);
                let hash = b.block_hash();
                let checked =
                    rbitcoin_query::confirm_run::waive_batch(self.waive_for_connect(&hash), || {
                        if i == 0 {
                            validate_header(
                                self.query.as_ref(),
                                &self.params,
                                Height(height),
                                &b.header,
                            )
                            .map_err(|e| header_reject(&b.header, &e))
                        } else {
                            let parent = &blocks[i - 1].header;
                            let parent_height = height.saturating_sub(1);
                            let mtp = self.mtp_off_tip(parent, &batch)?;
                            let first = self.period_first_off_tip(parent, parent_height, &batch);
                            let expected = self.expected_bits_off_tip(
                                &b.header,
                                parent,
                                parent_height,
                                first,
                                &batch,
                            )?;
                            soften_parent_header(self.query.as_ref(), &b.header, height, || {
                                validate_header_on_parent(
                                    &self.params,
                                    Height(height),
                                    &b.header,
                                    mtp,
                                    parent.time,
                                    first,
                                    expected,
                                    hash.to_byte_array(),
                                )
                            })
                            .map_err(|e| {
                                header_reject(&b.header, &rbitcoin_query::ConfirmError::from(e))
                            })
                        }
                    });
                if let Err(e) = checked {
                    return Err(connect_failed_for_header(b.block_hash().to_byte_array(), e));
                }
                let min_diff_walk = self.min_diff_walk_bits(&b.header, height, &batch);
                batch.insert(
                    b.block_hash().to_byte_array(),
                    HeaderSyncNode {
                        fk: Fk(0),
                        header: b.header,
                        height: Some(height),
                        min_diff_walk: Some(min_diff_walk),
                    },
                );
            }
            Ok(())
        })
    }

    /// Disconnect to the fork point into `reorg`. The reorg puts the
    /// disconnected txs back after its connect.
    fn accept_branch_disconnect(
        &self,
        fork_height: Option<u32>,
        reorg: &mut BranchReorg<'_>,
    ) -> Result<(), NetError> {
        let _commit = self
            .query
            .lock_tip_commit()
            .map_err(|e| self.chain_store_error(e))?;
        let Some(fh) = fork_height else {
            self.refuse_disconnect_through_prune(None)?;
            while self.query.tip_height().is_some() {
                self.query
                    .disconnect_tip_in_commit()
                    .map_err(NetError::store)?;
            }
            self.cache.clear();
            return Ok(());
        };
        let gone = self.disconnect_harvest_in_commit(fh)?;
        // The new branch connects at these heights before `gone` is back.
        self.drop_above(fh);
        reorg.gone.extend(gone);
        if let Some(hold) = reorg.hold.as_mut() {
            if let Ok(Some((_, rec))) = self.query.header_at_height(Height(fh)) {
                hold.commit(rec.hash);
            }
        }
        Ok(())
    }

    /// Put the disconnected txs back on the tip the reorg left, then send
    /// its tip events, as Core signals after `MaybeUpdateMempoolForReorg`.
    #[doc(hidden)]
    pub fn finish_branch_reorg(&self, reorg: BranchReorg<'_>, was_ibd: bool) {
        let BranchReorg {
            hold,
            window,
            gone,
            tips,
        } = reorg;
        self.reaccept_disconnected(&gone);
        drop(window);
        // An outer invalidate hold still has `template_prev`. Maintenance
        // takes that lock, so it runs after the outer drop instead.
        let defer_maint = hold.as_ref().is_some_and(|h| h.nested);
        drop(hold);
        if !defer_maint {
            self.maintain_pool_after_ibd(was_ibd);
        }
        if let Some(mp) = self.mempool() {
            mp.start_recheck_loaded();
        }
        if tips.is_empty() {
            return;
        }
        for tip in tips {
            let _ = self.tip_tx.send(tip);
        }
        self.notify.notify_waiters();
    }

    /// Connect `blocks` on the fork point and return the connected prefix,
    /// with the connect failure that stopped it short.
    ///
    /// On a consensus failure the failing block is remembered as invalid and
    /// the most-work valid chain wins, as in Core's `InvalidChainFound`: the
    /// connected prefix stays if it has strictly more work than the old
    /// branch, else the old branch is restored. A local fault always restores.
    /// Each tip event carries the branch length connected so far, because a
    /// later failure can leave that block the tip.
    fn accept_branch_connect<'b>(
        &self,
        blocks: &'b [Arc<Block>],
        fork_height: Option<u32>,
        old_work: Work,
        old_path: &[Arc<Block>],
        reorg: &mut BranchReorg<'_>,
    ) -> Result<(&'b [Arc<Block>], Option<NetError>), NetError> {
        let base = fork_height.map(|h| h + 1).unwrap_or(0);
        for (i, b) in blocks.iter().enumerate() {
            self.announce_reorg_len
                .store(i as u32 + 1, Ordering::Relaxed);
            let Err(e) = self.connect_at(
                base + i as u32,
                Arc::clone(b),
                self.waive_for_connect(&b.block_hash()),
                Some(&mut *reorg),
            ) else {
                continue;
            };
            self.announce_reorg_len.store(0, Ordering::Relaxed);
            if e.is_local_fault() {
                self.accept_branch_restore(fork_height, old_path, &e, reorg)?;
                return Err(e);
            }
            // `ConnectFailed` displays its own "consensus: " prefix.
            let hash = b.block_hash().to_byte_array();
            let failed = match &e {
                NetError::Rules(err) => rules_connect_failed(hash, err),
                NetError::Consensus(m) | NetError::Mutated(m) => NetError::ConnectFailed {
                    hash,
                    msg: m.clone(),
                    rules: None,
                },
                other => NetError::ConnectFailed {
                    hash,
                    msg: other.to_string(),
                    rules: None,
                },
            };
            let prefix = &blocks[..i];
            if !prefix.is_empty() && work_better(self.branch_header_work(prefix)?, old_work) {
                self.remember_failed_accept(b.block_hash(), &failed);
                return Ok((prefix, Some(failed)));
            }
            self.accept_branch_restore(fork_height, old_path, &e, reorg)?;
            return Err(failed);
        }
        Ok((blocks, None))
    }

    /// Put the old branch back after a failed connect. A restore that does
    /// not finish leaves a torn tip: that is a local fault whatever `e` was,
    /// so no caller marks a block invalid or tries another branch on it.
    fn accept_branch_restore(
        &self,
        fork_height: Option<u32>,
        old_path: &[Arc<Block>],
        e: &NetError,
        reorg: &mut BranchReorg<'_>,
    ) -> Result<(), NetError> {
        let Some(fh) = fork_height else {
            return Ok(());
        };
        #[cfg(debug_assertions)]
        self.test_park.at(ParkAt::BranchBeforeRestore);
        if let Some(hold) = reorg.hold.as_mut() {
            hold.hold_reads();
        }
        if let Err(disc) = self.accept_branch_disconnect(fork_height, reorg) {
            return Err(NetError::Store(format!(
                "reorg connect failed ({e}); disconnect for restore failed: {disc}"
            )));
        }
        // The prefix is gone, so its queued tip events are not announced.
        let undone = reorg.tips.len();
        reorg.tips.clear();
        for (j, ob) in old_path.iter().enumerate() {
            // These blocks were our chain. Disconnect already dropped them
            // from `confirmed`, so the mode bit is the restore waive.
            // Flag-off stays strict. No second set.
            if let Err(re) = self.connect_at(
                fh + 1 + j as u32,
                Arc::clone(ob),
                self.query.trust_peer(),
                Some(&mut *reorg),
            ) {
                return Err(NetError::Store(format!(
                    "reorg connect failed ({e}); tip restore failed: {re}"
                )));
            }
        }
        // Subscribers last saw this tip, so the restored blocks are not news.
        // A prefix that came off may have left txs in the pool. One event for
        // the tip, a reorg even when no old block came back, has Electrum
        // read every status again.
        reorg.tips.clear();
        if undone > 0 {
            if let (Some(height), Some(hash), Some(header)) =
                (self.tip_height(), self.tip_hash(), self.tip_header())
            {
                reorg.tips.push(TipEvent {
                    height,
                    hash,
                    header,
                    reorg_branch_len: old_path.len().max(1) as u32,
                });
            }
        }
        Ok(())
    }

    /// Disconnect the best chain down to `keep_height` (inclusive). Losing
    /// bodies stay in Class A. Does not connect a replacement — IBD then
    /// confirms the heavier header path as a linear extension.
    pub fn rewind_to_height(&self, keep_height: u32) -> Result<(), NetError> {
        crate::tip_accept::run_on_tip_accept(|| self.rewind_to_height_inner(keep_height, true))
            .map(|_| ())
    }

    /// Disconnect down to `keep_height`, or return `Ok(false)` when a tip
    /// flush already holds the commit. The caller retries; this does not wait
    /// on that disk.
    pub fn try_rewind_to_height(&self, keep_height: u32) -> Result<bool, NetError> {
        crate::tip_accept::run_on_tip_accept(|| self.rewind_to_height_inner(keep_height, false))
    }

    /// [`Self::try_rewind_to_height`] only while the confirmed tip is still
    /// `expect`. The tip commit is taken and the tip compared under it, so a
    /// confirm that moved the tip returns `Ok(false)` without disconnecting.
    /// A concurrent rewind that lowered the tip below `keep_height` is the
    /// same moved tip, not a protocol error. The heavier-fork rewind passes
    /// the tip its selection measured.
    pub fn try_rewind_to_height_at(
        &self,
        keep_height: u32,
        expect: (u32, BlockHash),
    ) -> Result<bool, NetError> {
        crate::tip_accept::run_on_tip_accept(|| self.rewind_to_height_at_inner(keep_height, expect))
    }

    #[doc(hidden)]
    pub fn rewind_to_height_inner(&self, keep_height: u32, wait: bool) -> Result<bool, NetError> {
        let _guard = self.connect_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.rewind_to_height_checked(keep_height, wait, None)
    }

    fn rewind_to_height_at_inner(
        &self,
        keep_height: u32,
        expect: (u32, BlockHash),
    ) -> Result<bool, NetError> {
        let _guard = self.connect_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.rewind_to_height_checked(keep_height, false, Some(expect))
    }

    fn rewind_to_height_checked(
        &self,
        keep_height: u32,
        wait: bool,
        expect: Option<(u32, BlockHash)>,
    ) -> Result<bool, NetError> {
        if self.shutdown_closed.load(Ordering::Acquire) {
            return Err(NetError::Cancelled);
        }
        let tip = self.tip_height().unwrap_or(0);
        if keep_height > tip {
            // A caller that named the tip it selected treats a tip now below
            // the LCA as the race it is, not as a bad request. Another rewind
            // can lower the tip between the selection and this call.
            if expect.is_some() {
                return Ok(false);
            }
            return Err(NetError::Protocol("rewind above tip"));
        }
        // Before the commit lock, same order as `disconnect_to`. This rewind
        // already holds that lock, so it cannot call `disconnect_to`, and the
        // mark would stay on the block that was just disconnected.
        let mp_hold = self.mempool().cloned();
        let mut template_hold = mp_hold.as_ref().map(|mp| mp.template_hold());
        let _commit = if wait {
            self.query
                .lock_tip_commit()
                .map_err(|e| self.chain_store_error(e))?
        } else if let Some(g) = self.query.try_lock_tip_commit() {
            g
        } else {
            return Ok(false);
        };
        if expect.is_some_and(|(height, hash)| {
            self.tip_height() != Some(height) || self.tip_hash() != Some(hash)
        }) {
            return Ok(false);
        }
        self.disconnect_to_in_commit(keep_height)?;
        if let Some(hold) = template_hold.as_mut() {
            if let Ok(Some((_, rec))) = self.query.header_at_height(Height(keep_height)) {
                hold.commit(rec.hash);
            }
        }
        drop(template_hold);
        Ok(true)
    }

    /// Production "we received a full block" (P2P `block` / compact, RPC
    /// `submitblock`). Runs on the process-wide `tip-accept` thread (lookup →
    /// load → `rbtc-scripts-*` steal → write). Peer sessions and HTTP
    /// `submitblock` use [`Self::accept_received_block_async`]. This sync
    /// wrapper is for stack hubs and tests.
    ///
    /// Tip-extend via [`Self::accept_block`]; otherwise hold the body by hash
    /// and [`Self::accept_branch`] when a held (or archived) path has more
    /// work — or is precious at equal work. Not the IBD body-queue pipeline.
    pub fn accept_received_block(&self, block: Block) -> Result<AcceptOutcome, NetError> {
        self.accept_received_block_arc(Arc::new(block))
    }

    /// [`Self::accept_received_block`] without the final `Arc` allocation.
    pub fn accept_received_block_arc(&self, block: Arc<Block>) -> Result<AcceptOutcome, NetError> {
        crate::tip_accept::run_on_tip_accept(|| self.accept_received_block_inner(block, false))
    }

    #[doc(hidden)]
    pub fn accept_received_block_inner(
        &self,
        block: Arc<Block>,
        waive: bool,
    ) -> Result<AcceptOutcome, NetError> {
        let hash = block.block_hash();
        let was_held = self.held_bodies.read().unwrap().contains(&hash);
        match self.accept_incoming(block, true, waive) {
            Ok(AcceptOutcome::Accepted { height }) => {
                self.held_bodies.write().unwrap().remove(&hash);
                match self.apply_held_for(hash)? {
                    Some(o @ AcceptOutcome::Accepted { .. }) => Ok(o),
                    _ => Ok(AcceptOutcome::Accepted { height }),
                }
            }
            Ok(AcceptOutcome::AlreadyHave) => {
                self.held_bodies.write().unwrap().remove(&hash);
                Ok(AcceptOutcome::AlreadyHave)
            }
            Ok(AcceptOutcome::IgnoredWeaker)
            | Err(NetError::SideBlock)
            | Err(NetError::UnknownParent) => Ok(self
                .apply_held_for(hash)?
                .unwrap_or(AcceptOutcome::IgnoredWeaker)),
            Err(e) => {
                // A store fault is not a block verdict. Drop a hold this
                // call created so the hash stays re-requestable; a hold
                // that was already here stays.
                if matches!(e, NetError::Store(_)) && !was_held {
                    self.drop_held(hash);
                }
                self.remember_failed_accept(hash, &e);
                Err(e)
            }
        }
    }

    /// [`Self::try_apply_held`] on behalf of `offered`. A held block that
    /// fails connect is that block's verdict, already remembered. It is not
    /// an error for the offered block.
    #[doc(hidden)]
    pub fn apply_held_for(&self, offered: BlockHash) -> Result<Option<AcceptOutcome>, NetError> {
        match self.try_apply_held(Some(offered)) {
            Err(e)
                if e.failing_block_hash()
                    .is_some_and(|h| h != offered.to_byte_array()) =>
            {
                Ok(None)
            }
            other => other,
        }
    }

    /// Put this hub in an `Arc` and remember a weak handle for async tip jobs.
    pub fn into_arc(self) -> Arc<Self> {
        let arc = Arc::new(self);
        let _ = arc.self_weak.set(Arc::downgrade(&arc));
        arc
    }

    /// Run `hook` once, right after the next `inv` message's tx gate (relay
    /// and IBD) is read and before any of its items is classified.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn set_after_inv_gate(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .after_inv_gate
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Box::new(hook));
    }

    pub(crate) fn run_after_inv_gate(&self) {
        #[cfg(debug_assertions)]
        {
            let hook = self
                .after_inv_gate
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(hook) = hook {
                hook();
            }
        }
    }

    /// `Some` after [`Self::into_arc`]. The clone keeps the hub alive for a
    /// tip job whose session future was dropped.
    pub fn shared_arc(&self) -> Option<Arc<Self>> {
        self.self_weak.get().and_then(|w| w.upgrade())
    }

    /// Reject subsequent tip connects and wait until every running or queued
    /// `tip-accept` job has drained before the final shutdown checkpoint/flush.
    pub fn drain_tip_accept_for_shutdown(&self) {
        self.shutdown_closed.store(true, Ordering::Release);
        crate::tip_accept::wait_idle();
        crate::tip_accept::drain_queued();
    }

    /// Release excess preallocated tail on quiescent append tables at tip entry
    /// and switch Slab tables to tight growth. Holds `connect_lock` so no
    /// tip-accept connect or disconnect overlaps the trim.
    pub fn trim_prealloc_for_tip(
        &self,
        trim_side_indexes: bool,
    ) -> Result<u64, rbitcoin_query::QueryError> {
        let _guard = self.lock_connect_with_contention_note();
        self.query.trim_prealloc_for_tip(trim_side_indexes)
    }

    /// Flush and seal the store for clean shutdown while holding `connect_lock`
    /// so no queued or late tip-accept connect overlaps the flush or prealloc
    /// trim.
    pub fn flush_for_shutdown(&self) -> Result<(), rbitcoin_query::QueryError> {
        let _guard = self.lock_connect_with_contention_note();
        self.shutdown_closed.store(true, Ordering::Release);
        self.query.flush_for_shutdown()
    }

    /// Peer-session accept: same work as [`Self::accept_received_block`], awaited
    /// so the tokio worker is not parked across confirm. The job holds this
    /// `Arc`.
    pub async fn accept_received_block_async(
        self: &Arc<Self>,
        block: Block,
    ) -> Result<AcceptOutcome, NetError> {
        let hub = Arc::clone(self);
        crate::tip_accept::run_on_tip_accept_async(move || {
            hub.accept_received_block_inner(Arc::new(block), false)
        })
        .await
    }

    pub fn accept_received_on_lane(
        &self,
        block: Block,
        waive: bool,
    ) -> Result<AcceptOutcome, NetError> {
        self.accept_received_block_inner(Arc::new(block), waive)
    }

    /// [`Self::accept_received_on_lane`] for a body already in an `Arc`.
    pub fn accept_received_arc_on_lane(
        &self,
        block: Arc<Block>,
        waive: bool,
    ) -> Result<AcceptOutcome, NetError> {
        self.accept_received_block_inner(block, waive)
    }

    /// Wait until the current tip-accept job finishes (including BIP152 HB select).
    ///
    /// Default is bounded to that job: a queued follow-on accept may still be
    /// in flight so wallet `getblockcount` cannot stall across a catch-up burst.
    /// [`Self::set_rpc_wait_tip_idle`] waits until the lane is empty instead.
    pub fn wait_tip_stable_for_rpc(&self) {
        // `RBITCOIN_RPC_WAIT_TIP_IDLE` is an explicit operator choice to wait
        // for the lane to empty, pair or not.
        if self.rpc_wait_tip_idle() {
            crate::tip_accept::wait_idle();
            return;
        }
        // A pair commits one block and never disconnects, so there is no
        // torn tip to wait for. Do not stall `getblockcount` on its scripts.
        if self.script_phase.load(Ordering::Acquire) {
            return;
        }
        crate::tip_accept::wait_current_job();
    }

    #[doc(hidden)]
    pub fn held_body_height(&self, block: &Block) -> Option<u32> {
        let prev = block.header.prev_blockhash;
        if prev.to_byte_array() == [0u8; 32] {
            return Some(0);
        }
        self.query
            .height_of_hash(&prev.to_byte_array())
            .ok()
            .flatten()
            .map(|h| h.0.saturating_add(1))
            .or_else(|| {
                self.header_tips
                    .read()
                    .unwrap()
                    .get(&prev)
                    .map(|(_, h)| h.saturating_add(1))
            })
    }

    fn resolve_held_parent_height(
        &self,
        hash: BlockHash,
        memo: &mut HashMap<BlockHash, Option<u32>>,
        budget: &mut usize,
    ) -> Option<u32> {
        let mut cur = hash;
        let mut path: Vec<BlockHash> = Vec::new();
        loop {
            if let Some(&cached) = memo.get(&cur) {
                let mut h = cached;
                for node in path.into_iter().rev() {
                    h = h.map(|v| v.saturating_add(1));
                    memo.insert(node, h);
                }
                return h;
            }
            let base = self
                .query
                .height_of_hash(&cur.to_byte_array())
                .ok()
                .flatten()
                .map(|h| h.0)
                .or_else(|| self.header_tips.read().unwrap().height_of(&cur));
            if let Some(base) = base {
                let mut h = Some(base);
                memo.insert(cur, h);
                for node in path.into_iter().rev() {
                    h = h.map(|v| v.saturating_add(1));
                    memo.insert(node, h);
                }
                return h;
            }
            if *budget == 0 {
                return None;
            }
            *budget -= 1;
            let Some(hdr) = self.header_of(&cur) else {
                memo.insert(cur, None);
                for node in path {
                    memo.insert(node, None);
                }
                return None;
            };
            if hdr.prev_blockhash.to_byte_array() == [0u8; 32] {
                let mut h = Some(0u32);
                memo.insert(cur, h);
                for node in path.into_iter().rev() {
                    h = h.map(|v| v.saturating_add(1));
                    memo.insert(node, h);
                }
                return h;
            }
            path.push(cur);
            cur = hdr.prev_blockhash;
        }
    }

    #[doc(hidden)]
    pub fn trim_held_bodies(&self, tip: u32) {
        const TRIM_HELD_WALK_BUDGET: usize = 1024;
        const TRIM_HELD_PER_ENTRY_MAX: usize = 256;
        let entries: Vec<(BlockHash, BlockHash)> = {
            let held = self.held_bodies.read().unwrap();
            held.entries()
                .map(|(h, b)| (h, b.header.prev_blockhash))
                .collect()
        };
        if entries.is_empty() {
            return;
        }
        let mut memo: HashMap<BlockHash, Option<u32>> = HashMap::new();
        let mut budget = TRIM_HELD_WALK_BUDGET;
        let drop: Vec<BlockHash> = entries
            .into_iter()
            .filter_map(|(hash, prev)| {
                let h = if prev.to_byte_array() == [0u8; 32] {
                    0
                } else {
                    let cap = budget.min(TRIM_HELD_PER_ENTRY_MAX);
                    let mut entry_budget = cap;
                    let resolved =
                        self.resolve_held_parent_height(prev, &mut memo, &mut entry_budget);
                    let used = cap.saturating_sub(entry_budget);
                    budget = budget.saturating_sub(used);
                    resolved?.saturating_add(1)
                };
                (tip.saturating_sub(h) > HeldBodies::STALE_BELOW).then_some(hash)
            })
            .collect();
        if drop.is_empty() {
            return;
        }
        let mut held = self.held_bodies.write().unwrap();
        for h in drop {
            held.remove(&h);
        }
    }

    #[doc(hidden)]
    pub fn drop_held(&self, hash: BlockHash) {
        self.held_bodies.write().unwrap().remove(&hash);
    }

    /// A fully assembled branch in `held_bodies` that is strictly heavier
    /// than `child` would be on top of the current tip. Bodies must run from
    /// a connected ancestor through the branch tip, or this returns `None`.
    fn held_heavier_branch(&self, child: &Block) -> Option<Vec<Arc<Block>>> {
        use crate::most_work::{checked_add_work, work_better};
        let child_work = crate::most_work::header_work_checked(&child.header).ok()?;
        let held: Vec<BlockHash> = self.held_bodies.read().unwrap().keys().collect();
        if held.is_empty() {
            return None;
        }
        let tip_h = self.tip_height().unwrap_or(0);
        let child_hash = child.block_hash();
        // The map can hold CAP (320) hashes, most at or below the tip. Cap
        // only the expensive walks: leaves above the tip, 64 of them.
        let candidates: Vec<BlockHash> = held
            .into_iter()
            .filter(|h| *h != child_hash)
            .filter(|h| self.stored_header_height(h).is_some_and(|hh| hh > tip_h))
            .take(64)
            .collect();
        let restored = HashSet::new();
        let mut best: Option<(bitcoin::Work, Vec<Arc<Block>>)> = None;
        for h in candidates {
            let Some(branch) = self.assemble_side_branch(h, &restored) else {
                continue;
            };
            // `assemble_side_branch` can include a disconnected parent that
            // is already marked invalid. Do not rank or connect that path.
            if self.accept_branch_precheck(&branch).is_err() {
                continue;
            }
            let Ok(branch_work) = self.branch_header_work(&branch) else {
                continue;
            };
            let fork_prev = branch[0].header.prev_blockhash;
            let Some(fork_h) = self.stored_header_height(&fork_prev) else {
                continue;
            };
            let Ok(old) = self.work_from_fork_to_tip(Some(fork_h)) else {
                continue;
            };
            let Ok(with_child) = checked_add_work(old, child_work) else {
                continue;
            };
            if !work_better(branch_work, with_child) {
                continue;
            }
            // Two branches may leave the chain at different heights, so they
            // are ranked by their whole chains.
            let Ok(total) = self.branch_chain_work(&branch) else {
                continue;
            };
            if best.as_ref().is_none_or(|(w, _)| work_better(total, *w)) {
                best = Some((total, branch));
            }
        }
        best.map(|(_, b)| b)
    }

    /// An equal-work sibling body already held for the same parent, with the
    /// same waive bit. Used to race two tip candidates (T1).
    fn equal_work_sibling(
        &self,
        hash: BlockHash,
        block: &Block,
        waive: bool,
    ) -> Option<Arc<Block>> {
        // Precious is an operator choice to script one block alone and win
        // an equal-work tie without a race.
        if self.precious.read().unwrap().is_some() {
            return None;
        }
        use crate::most_work::{header_work_checked, work_better};
        let prev = block.header.prev_blockhash;
        let mine = header_work_checked(&block.header).ok()?;
        let candidates: Vec<(BlockHash, Arc<Block>)> = {
            let held = self.held_bodies.read().unwrap();
            held.keys()
                .filter(|h| *h != hash)
                .filter_map(|h| {
                    let b = held.get(&h)?;
                    (b.header.prev_blockhash == prev && held.waive(&h) == waive)
                        .then(|| (h, Arc::clone(b)))
                })
                .collect()
        };
        for (h, b) in candidates {
            if self.is_block_invalid(&h) {
                continue;
            }
            let Ok(theirs) = header_work_checked(&b.header) else {
                continue;
            };
            if work_better(mine, theirs) || work_better(theirs, mine) {
                continue;
            }
            return Some(b);
        }
        None
    }

    /// Park a disconnected body without running [`Self::try_apply_held`].
    /// Reorg and reconsider callers revalidate strictly.
    pub fn hold_unconnected_body(&self, block: Block) {
        self.hold_body(Arc::new(block), false);
    }

    /// Hold a body that is not on the active chain. Its header is written
    /// first when its parent has a row, as Core stores a side block's header:
    /// a `submitblock` that loses a race otherwise leaves a body that peers
    /// build on with no header for their children to connect to. Store IO:
    /// call it on the tip-accept lane or a blocking thread, never a Tokio
    /// worker; [`Self::park_body`] is the in-RAM part.
    #[doc(hidden)]
    pub fn hold_body(&self, block: Arc<Block>, waive: bool) {
        let hash = block.block_hash();
        if !self.is_connected(&hash)
            && !self.knows_header(&hash)
            && self.knows_header(&block.header.prev_blockhash)
        {
            if let Err(e) = self.ensure_header(&block.header) {
                rbitcoin_log::debug!(Tip, "hold {hash}: header not written ({e})");
            }
        }
        self.park_body(block, waive);
    }

    /// Park a body in RAM without writing its header, so an equal-work
    /// sibling can race it before the lane job runs. The lane job holds it
    /// with [`Self::hold_body`] if it loses.
    #[doc(hidden)]
    pub fn park_body(&self, block: Arc<Block>, waive: bool) {
        let hash = block.block_hash();
        if self.is_connected(&hash) {
            return;
        }
        if let Some(h) = self.held_body_height(block.as_ref()) {
            if let Some(tip) = self.tip_height() {
                if tip.saturating_sub(h) > HeldBodies::STALE_BELOW {
                    return;
                }
            }
        }
        let keep = self.asked_blocks.snapshot();
        self.held_bodies
            .write()
            .unwrap()
            .insert(block, &keep, waive);
    }

    /// Waive only a body this session held. Flag-off returns before any lock.
    /// Restoring our own chain uses the mode bit at the restore call.
    #[doc(hidden)]
    pub fn waive_for_connect(&self, hash: &BlockHash) -> bool {
        if !self.query.trust_peer() {
            return false;
        }
        self.held_bodies.read().unwrap().waive(hash)
    }

    /// Never-confirmed side-branch body in RAM, shared with the hold. Once-
    /// confirmed disconnected blocks are reconstructed from Class A — they
    /// are not held here.
    pub fn held_body(&self, hash: &BlockHash) -> Option<Arc<Block>> {
        self.held_bodies.read().unwrap().get(hash).cloned()
    }

    pub fn cache_body_count(&self) -> usize {
        self.cache.stored_bodies()
    }

    pub fn held_body_count(&self) -> usize {
        self.held_bodies.read().unwrap().len()
    }

    /// Parents of held bodies that are neither on the best chain nor held
    /// (nor reconstructable from archive). Peer download window uses this.
    pub fn held_missing_parents(&self) -> Vec<BlockHash> {
        let mut prevs = Vec::new();
        {
            let held = self.held_bodies.read().unwrap();
            for b in held.blocks() {
                let prev = b.header.prev_blockhash;
                if prev.to_byte_array() == [0u8; 32] || held.contains(&prev) {
                    continue;
                }
                if !prevs.contains(&prev) {
                    prevs.push(prev);
                }
            }
        }
        prevs
            .into_iter()
            .filter(|prev| {
                !self.is_connected(prev)
                    && !self
                        .query
                        .has_reconstructable_archived_body(&prev.to_byte_array())
                        .unwrap_or(false)
            })
            .collect()
    }

    #[doc(hidden)]
    pub fn load_side_body(&self, hash: &BlockHash) -> Option<Arc<Block>> {
        if let Some(b) = self.held_body(hash) {
            return Some(b);
        }
        match self.query.reconstruct_archived_block(&hash.to_byte_array()) {
            Ok(b) => b.map(Arc::new),
            Err(e) => {
                // The branch counts as incomplete. A disk failure stops the node.
                self.chain_store_error(e);
                None
            }
        }
    }

    /// Walk hold + archive from `tip` back to a best-chain parent. The walk
    /// gives up after 10,000 blocks outside `restored`. `invalidateblock`
    /// recorded the restored ones, so any number of those is walked.
    #[doc(hidden)]
    pub fn assemble_side_branch(
        &self,
        tip: BlockHash,
        restored: &HashSet<BlockHash>,
    ) -> Option<Vec<Arc<Block>>> {
        #[cfg(debug_assertions)]
        self.side_branch_walks.fetch_add(1, Ordering::Relaxed);
        if self.is_connected(&tip) {
            return None;
        }
        let mut rev = Vec::new();
        let mut h = tip;
        let mut unrecorded = 0u32;
        loop {
            if !restored.contains(&h) {
                unrecorded = unrecorded.saturating_add(1);
                let cap = unrecorded_walk_cap();
                if unrecorded > cap {
                    return None;
                }
            }
            let b = self.load_side_body(&h)?;
            let prev = b.header.prev_blockhash;
            rev.push(b);
            if prev.to_byte_array() == [0u8; 32] {
                rev.reverse();
                return Some(rev);
            }
            if self.is_connected(&prev) {
                rev.reverse();
                return Some(rev);
            }
            h = prev;
        }
    }

    /// The held (or archived) branch with the most total chain work, as in
    /// Core's `CBlockIndexWorkComparator`. Equal work prefers the precious
    /// tip, then the first-seen held tip.
    #[doc(hidden)]
    pub fn best_held_branch(&self) -> Option<Vec<Arc<Block>>> {
        // A ranked branch holds its held ancestors and beats each of them
        // on work, so a held block is walked only while no ranked branch
        // has covered it. Leaves go first: one walk per held tip.
        let rows: Vec<(BlockHash, BlockHash)> = self
            .held_bodies
            .read()
            .unwrap()
            .entries()
            .map(|(h, b)| (h, b.header.prev_blockhash))
            .collect();
        let parents: HashSet<BlockHash> = rows.iter().map(|(_, prev)| *prev).collect();
        let (mut starts, inner): (Vec<BlockHash>, Vec<BlockHash>) = rows
            .iter()
            .map(|(h, _)| *h)
            .partition(|h| !parents.contains(h));
        starts.extend(inner);
        let precious = *self.precious.read().unwrap();
        if let Some(p) = precious {
            if !starts.contains(&p) {
                starts.push(p);
            }
        }
        let mut covered: HashSet<BlockHash> = HashSet::new();
        let mut best: Option<(Work, bool, u64, Vec<Arc<Block>>)> = None;
        for start in starts {
            if covered.contains(&start) || self.is_block_invalid(&start) {
                continue;
            }
            let Some(branch) = self.assemble_side_branch(start, &HashSet::new()) else {
                continue;
            };
            if branch
                .iter()
                .any(|b| self.is_block_invalid(&b.block_hash()))
            {
                continue;
            }
            let Ok(w) = self.branch_chain_work(&branch) else {
                continue;
            };
            covered.extend(branch.iter().map(|b| b.block_hash()));
            let tip = branch[branch.len() - 1].block_hash();
            let is_p = Some(tip) == precious;
            let seq = self.held_bodies.read().unwrap().seq(tip);
            let take = match &best {
                None => true,
                Some((bw, was_p, bseq, _)) => held_branch_beats(w, is_p, seq, *bw, *was_p, *bseq),
            };
            if take {
                best = Some((w, is_p, seq, branch));
            }
        }
        best.map(|(_, _, _, branch)| branch)
    }

    /// Activate the most-work held branch. A branch that fails connect is
    /// remembered as invalid and the next best is tried, so a failed heavier
    /// branch does not hide a valid one. When `offered` is the block that
    /// failed, its error is the result even if a kept prefix or another
    /// branch became the tip. A local fault stops at once.
    #[doc(hidden)]
    pub fn try_apply_held(
        &self,
        offered: Option<BlockHash>,
    ) -> Result<Option<AcceptOutcome>, NetError> {
        let mut applied = None;
        let mut failed = None;
        let mut offered_failed = None;
        for _ in 0..=self.held_body_count() {
            let Some(branch) = self.best_held_branch() else {
                break;
            };
            let branch_tip = branch[branch.len() - 1].block_hash();
            let attempt = {
                let _guard = self.tip_connect_lock()?;
                self.accept_branch_prefix(&branch)
            };
            let e = match attempt {
                Ok((o @ AcceptOutcome::Accepted { .. }, None)) => {
                    applied = Some(o);
                    break;
                }
                Ok((o @ AcceptOutcome::Accepted { .. }, Some(e))) => {
                    applied = Some(o);
                    e
                }
                Ok((AcceptOutcome::IgnoredWeaker, _)) => break,
                Ok((other, _)) => return Ok(Some(other)),
                Err(NetError::Protocol(s)) if s.contains("branch parent not on chain") => break,
                Err(e) if e.is_local_fault() => return Err(e),
                Err(e) => {
                    self.remember_failed_accept(branch_tip, &e);
                    e
                }
            };
            if offered.is_some_and(|h| e.failing_block_hash() == Some(h.to_byte_array())) {
                offered_failed.get_or_insert(e);
            } else {
                failed.get_or_insert(e);
            }
        }
        match (offered_failed, applied, failed) {
            (Some(e), _, _) => Err(e),
            (None, Some(o), _) => Ok(Some(o)),
            (None, None, Some(e)) => Err(e),
            (None, None, None) => Ok(None),
        }
    }

    #[doc(hidden)]
    pub fn strip_txids_from_pres(pres: &[rbitcoin_query::TxPrecompute]) -> Vec<Txid> {
        pres.iter().map(|p| Txid::from_byte_array(p.txid)).collect()
    }

    /// Inside a branch `reorg`, the reorg owns the template mark and sends
    /// the tip event once its disconnected txs are back. Without one, this
    /// connect takes its own hold and sends the event itself.
    #[doc(hidden)]
    pub fn connect_at(
        &self,
        height: u32,
        block: Arc<Block>,
        waive: bool,
        reorg: Option<&mut BranchReorg<'_>>,
    ) -> Result<(), NetError> {
        self.connect_at_impl(height, block, waive, reorg, None)
            .map(|_| ())
    }

    /// The `ConnectAfterTipMove` step and the fault a test can arm there. Up
    /// to that point only the tip-move hook opens the window, so a connect
    /// whose commit did not move the tip neither stops nor fails there.
    #[cfg(debug_assertions)]
    fn after_tip_move_test_steps(
        &self,
        window: Option<&std::rc::Rc<crate::tx_relay::SettleWindow>>,
    ) -> Result<(), NetError> {
        if !window.is_some_and(|w| w.is_open()) {
            return Ok(());
        }
        self.test_park.at(ParkAt::ConnectAfterTipMove);
        if self.test_park.take_fault_after_tip_move() {
            return Err(NetError::store("injected fault after the tip move"));
        }
        Ok(())
    }

    /// [`Self::connect_at`] with an optional equal-work sibling to race.
    /// Returns whether the preferred `block` is the one that connected.
    #[doc(hidden)]
    pub fn connect_at_impl(
        &self,
        height: u32,
        mut block: Arc<Block>,
        waive: bool,
        mut reorg: Option<&mut BranchReorg<'_>>,
        pair: Option<Arc<Block>>,
    ) -> Result<bool, NetError> {
        debug_assert!(
            crate::tip_accept::on_tip_accept_thread(),
            "connect_at must run on tip-accept"
        );
        // Held until this connect returns, so a template cannot observe the
        // new query tip before the pool strip is recorded.
        let mp_hold = self.mempool().cloned();
        let mut own_hold = match reorg {
            Some(_) => None,
            None => mp_hold.as_ref().map(|mp| mp.connect_hold()),
        };
        // API reads are held only from the tip move to the end of the strip.
        // A branch that disconnects blocks holds them itself; one that only
        // extends the tip relies on this window. A branch keeps the window
        // too, for a connect that fails after its tip move.
        let settle_window = mp_hold.as_ref().map(|mp| mp.settle_window());
        BranchReorg::keep_window(reorg.as_deref_mut(), settle_window.clone());
        #[cfg(debug_assertions)]
        self.test_park.at(ParkAt::ConnectBeforeWrite);
        // Sampled before the new tip. A later connect uses this only to
        // skip starting maintenance.
        let was_ibd = self.in_ibd();
        let mut hash = block.block_hash();
        let mut header = block.header;
        tip_accept_stats_reset(&self.query);
        let t_wall = std::time::Instant::now();
        let t_pres = std::time::Instant::now();
        let block_rules =
            rbitcoin_consensus::TxRules::for_block(&self.params, height, &hash.to_byte_array());
        let (mut pres, preverified) = match self.mempool() {
            Some(mp) => mp.tip_script_pres_for_rules(&block.txdata, block_rules),
            None => rbitcoin_query::pres_for_tip(&block.txdata, true, |_| false),
        };
        let (pair_pres, pair_pre) = match &pair {
            Some(p) => {
                let pair_rules = rbitcoin_consensus::TxRules::for_block(
                    &self.params,
                    height,
                    &p.block_hash().to_byte_array(),
                );
                let (pres, pre) = match self.mempool() {
                    Some(mp) => mp.tip_script_pres_for_rules(&p.txdata, pair_rules),
                    None => rbitcoin_query::pres_for_tip(&p.txdata, true, |_| false),
                };
                (Some(pres), Some(pre))
            }
            None => (None, None),
        };
        let pres_ns = t_pres.elapsed().as_nanos() as u64;
        debug_assert_eq!(pres.len(), block.txdata.len());
        let had_pair = pair.is_some();
        let _script_phase = had_pair.then(|| {
            self.script_phase.store(true, Ordering::Release);
            ScriptPhaseGuard(&self.script_phase)
        });
        let run = crate::tx_relay::open_at_tip_move(settle_window.as_ref(), || {
            self.clock.with_frozen(|| loop {
                match rbitcoin_query::confirm_run::waive_batch(waive, || {
                    match (&pair, &pair_pres, &pair_pre) {
                        (Some(p), Some(pp), Some(pre)) => {
                            accept_and_connect_block_pair_preverified(
                                &self.query,
                                &self.params,
                                self.milestone,
                                Height(height),
                                Arc::clone(&block),
                                &preverified,
                                std::sync::Arc::clone(&pres),
                                Arc::clone(p),
                                pre,
                                std::sync::Arc::clone(pp),
                                Some(&self.script_phase),
                            )
                        }
                        _ => accept_and_connect_block_preverified(
                            &self.query,
                            &self.params,
                            Height(height),
                            Arc::clone(&block),
                            self.milestone,
                            &preverified,
                            Some(std::sync::Arc::clone(&pres)),
                        )
                        .map(|fk| rbitcoin_query::confirm_run::PairRun {
                            winner: 0,
                            fks: vec![fk],
                            loser: [0; 32],
                            loser_error: None,
                        })
                        .map_err(|e| {
                            Box::new(rbitcoin_query::confirm_run::PairFailure {
                                error: e,
                                hash: block.block_hash().to_byte_array(),
                                other: None,
                            })
                        }),
                    }
                }) {
                    Ok(v) => return Ok(v),
                    Err(f) if f.error.is_uring_session_fault() => {
                        self.query.uring_recover_or_abort("tip-connect");
                        continue;
                    }
                    Err(f) => return Err(f),
                }
            })
        });
        #[cfg(debug_assertions)]
        self.after_tip_move_test_steps(settle_window.as_ref())?;
        let run = match run {
            Ok(run) => run,
            Err(f) => {
                // Each candidate's own error, so a valid preferred block is
                // not marked with its sibling's verdict.
                if let Some((other_error, other_hash)) = f.other {
                    let h = bitcoin::BlockHash::from_byte_array(other_hash);
                    let net = connect_error_to_net(self, other_error, h, height);
                    self.remember_failed_accept(h, &net);
                }
                let h = bitcoin::BlockHash::from_byte_array(f.hash);
                let net = connect_error_to_net(self, f.error, h, height);
                self.remember_failed_accept(h, &net);
                return Err(net);
            }
        };
        let winner = run.winner;
        let fk = run.fks.first().copied();
        // A candidate that failed rather than losing the race is a block
        // verdict for that hash, not for the preferred one.
        if let Some(loser_error) = run.loser_error {
            let loser = bitcoin::BlockHash::from_byte_array(run.loser);
            let net = connect_error_to_net(self, loser_error, loser, height);
            self.remember_failed_accept(loser, &net);
        }
        if winner == 1 {
            if let Some(p) = pair {
                let winner_hash = p.block_hash();
                block = p;
                hash = winner_hash;
                header = block.header;
                self.held_bodies.write().unwrap().remove(&winner_hash);
                if let Some(pr) = pair_pres {
                    pres = pr;
                }
                let _ = pair_pre;
            }
        }
        debug_assert_eq!(pres.len(), block.txdata.len());
        if had_pair && fk.is_none() {
            return Err(NetError::store("pair write returned no fk"));
        }
        self.forget_reported_header_tip(&hash);
        // The strip is always inside the window, also for a retry whose
        // tip move ran in an earlier attempt.
        if let Some(window) = &settle_window {
            window.open();
        }
        #[cfg(debug_assertions)]
        self.test_park.at(ParkAt::ConnectBeforeStrip);
        let t_mp = std::time::Instant::now();
        if let Some(mp) = self.mempool() {
            mp.clear_recent_rejects();
            if mp.relay_enabled() {
                mp.note_recent_confirmed(&block.txdata);
            }
            let ids = Self::strip_txids_from_pres(&pres);
            let spent = spent_outpoints(&block.txdata);
            let n = mp.remove_for_block_spent(&ids, &spent);
            rbitcoin_log::debug!(Mempool, "removed {n} confirmed tx(s) @ height {height}");
            mp.start_recheck_loaded();
            // Disconnect committed the fork point. Keep committing the
            // connected block, or the drop publishes that ancestor and a
            // template builds on it while the pool is still catching up.
            if let Some(hold) = reorg.as_deref_mut().and_then(|r| r.hold.as_mut()) {
                hold.commit(hash.to_byte_array());
            } else if mp.pool_maintained() {
                if let Some(hold) = own_hold.as_mut() {
                    hold.commit(hash.to_byte_array());
                }
            }
        }
        // The pool matches the new tip: API reads go on. The fee history
        // below can sync a file, and no read needs to wait for that.
        BranchReorg::keep_window(reorg.as_deref_mut(), None);
        drop(settle_window);
        #[cfg(debug_assertions)]
        self.test_park.at(ParkAt::ConnectBeforeFeeHistory);
        if let Some(mp) = self.mempool() {
            if mp.pool_maintained() {
                mp.note_block_fee_history(Height(height));
            }
        }
        let mp_strip_ns = t_mp.elapsed().as_nanos() as u64;
        let wall_ns = t_wall.elapsed().as_nanos() as u64;
        let tx_count = block.txdata.len();
        let owned = Arc::try_unwrap(block).unwrap_or_else(|a| (*a).clone());
        self.cache.push_best(height, owned);
        // The store can serve this hash now. A staged copy would outlive
        // prune and answer getdata the archive is not allowed to serve.
        self.cache.drop_servable(&hash);
        // Tip-follow / wire accept: one info line per height. IBD bulk confirm
        // uses note_confirmed_tip without this line; IBD retains periodic status.
        info!("{}", log_update_tip_line(height, &hash, &header, tx_count));
        log_tip_accept_sh(&self.query, height, tx_count, wall_ns, mp_strip_ns, pres_ns);
        // Record the stripped tip before the announcement, so a builder that
        // wakes on this event already sees the new mark. Maintenance starts
        // here, after that hold, so a template built on the event is not
        // refused for a catch-up pool. This call does not change peer relay.
        drop(own_hold);
        let event = TipEvent {
            height,
            hash,
            header,
            reorg_branch_len: self.announce_reorg_len.load(Ordering::Relaxed),
        };
        if let Some(reorg) = reorg {
            reorg.tips.push(event);
        } else {
            self.maintain_pool_after_ibd(was_ibd);
            let _ = self.tip_tx.send(event);
            self.notify.notify_waiters();
        }
        self.query.release_index_writebehind(Height(height));
        self.trim_held_bodies(height);
        Ok(winner == 0)
    }

    #[doc(hidden)]
    pub fn disconnect_to(&self, keep_height: u32) -> Result<(), NetError> {
        // Before the commit lock: the relay-on purge takes this same mutex
        // and then reads the query. The pool matches `keep_height` once the
        // disconnected transactions are back in it.
        let mp_hold = self.mempool().cloned();
        // Hold the mark so a template cannot observe the pool mid-disconnect.
        // Do not commit this height. The drop would publish it on
        // template_watch before invalidate applies a heavier fork, and a
        // one-shot wait would return the stump.
        let template_hold = mp_hold.as_ref().map(|mp| mp.template_hold());
        let _commit = self
            .query
            .lock_tip_commit()
            .map_err(|e| self.chain_store_error(e))?;
        self.disconnect_to_in_commit(keep_height)?;
        drop(template_hold);
        Ok(())
    }

    #[doc(hidden)]
    pub fn disconnect_to_in_commit(&self, keep_height: u32) -> Result<(), NetError> {
        let gone = self.disconnect_harvest_in_commit(keep_height)?;
        #[cfg(debug_assertions)]
        self.test_park.at(ParkAt::DisconnectBeforeReaccept);
        // Back in the pool before the RAM SH head drops them.
        self.reaccept_disconnected(&gone);
        self.drop_above(keep_height);
        Ok(())
    }

    /// A pin can make a body at or below the prune height readable. That
    /// must not let a reorg disconnect down through the watermark. Refuse
    /// before the first disconnect. `None` is a rewind to an empty chain.
    fn refuse_disconnect_through_prune(&self, keep_height: Option<u32>) -> Result<(), NetError> {
        let Some(ph) = self.query.pruneheight() else {
            return Ok(());
        };
        if keep_height.is_some_and(|keep| keep >= ph.0) {
            return Ok(());
        }
        Err(NetError::store(rbitcoin_store::StoreError::Pruned {
            height: ph.0,
        }))
    }

    /// Disconnect down to `keep_height` and return the disconnected txs,
    /// oldest block first, so a parent is ahead of its child (Core
    /// `DisconnectedBlockTransactions`). The caller puts them back and
    /// then calls [`Self::drop_above`].
    #[doc(hidden)]
    pub fn disconnect_harvest_in_commit(
        &self,
        keep_height: u32,
    ) -> Result<Vec<Transaction>, NetError> {
        self.refuse_disconnect_through_prune(Some(keep_height))?;
        let mp = self.mempool().cloned();
        // Every body is read before the first disconnect, so a read fault or
        // a missing block leaves the chain where it was and no tx is lost
        // from the pool.
        let mut gone: Vec<Transaction> = Vec::new();
        if mp.is_some() {
            let tip = self.query.tip_height().map_or(0, |h| h.0);
            for height in keep_height.saturating_add(1)..=tip {
                let b = self.block_at_height(height)?.ok_or_else(|| {
                    NetError::Store(format!("disconnect: no block at connected height {height}"))
                })?;
                gone.extend(b.txdata.into_iter().skip(1));
            }
        }
        while let Some(h) = self.query.tip_height() {
            if h.0 <= keep_height {
                break;
            }
            let res = self.query.disconnect_tip_keep_pending_in_commit();
            // A failed disconnect can still have lowered the store tip.
            let now = self.query.tip_height().map_or(0, |t| t.0);
            self.cache.truncate_to_height(now);
            if let Some(mp) = &mp {
                mp.truncate_fee_history(now);
            }
            res.map_err(|e| self.chain_store_error(e))?;
        }
        if let Some(mp) = mp {
            mp.clear_recent_confirmed();
        }
        Ok(gone)
    }

    /// Drop the RAM SH head and chain work above `keep_height`.
    #[doc(hidden)]
    pub fn drop_above(&self, keep_height: u32) {
        self.query
            .drop_sh_pending_from(Height(keep_height.saturating_add(1)));
        self.chain_work_prefix
            .write()
            .unwrap()
            .truncate(keep_height as usize + 1);
    }

    /// Put disconnected txs back on the current tip, then drop what is no
    /// longer valid there (Core `MaybeUpdateMempoolForReorg`).
    #[doc(hidden)]
    pub fn reaccept_disconnected(&self, txs: &[Transaction]) {
        let Some(mp) = self.mempool() else {
            return;
        };
        if !txs.is_empty() {
            let n = mp.reorg_reaccept(txs);
            let tip = self.tip_height().unwrap_or(0);
            rbitcoin_log::debug!(
                Mempool,
                "re-accepted {n}/{} tx(s) after reorg to {tip}",
                txs.len()
            );
        }
        mp.evict_after_reorg();
    }

    #[cfg(all(debug_assertions, feature = "testutil"))]
    pub fn test_chain_work_prefix_len(&self) -> usize {
        self.chain_work_prefix.read().unwrap().len()
    }

    #[cfg(debug_assertions)]
    pub fn block_at_height_calls(&self) -> u64 {
        self.block_at_height_calls.load(Ordering::Relaxed)
    }

    /// Walk counter for tests. The node does not branch on it.
    #[cfg(debug_assertions)]
    pub fn reset_side_branch_walks(&self) {
        self.side_branch_walks.store(0, Ordering::Relaxed);
    }

    /// Walk counter for tests. The node does not branch on it.
    #[cfg(debug_assertions)]
    pub fn side_branch_walks(&self) -> u64 {
        self.side_branch_walks.load(Ordering::Relaxed)
    }

    #[cfg(debug_assertions)]
    pub fn take_header_contextual_checks(&self) -> u64 {
        self.header_contextual_checks.swap(0, Ordering::Relaxed)
    }

    #[cfg(debug_assertions)]
    pub fn take_stored_height_walk_steps(&self) -> u64 {
        self.stored_height_walk_steps.swap(0, Ordering::Relaxed)
    }

    /// Walk counter for tests. The node does not branch on it.
    #[cfg(debug_assertions)]
    pub fn take_min_diff_walk_steps(&self) -> u64 {
        self.min_diff_walk_steps.swap(0, Ordering::Relaxed)
    }

    /// Walk counter for tests. The node does not branch on it.
    #[cfg(debug_assertions)]
    pub fn note_path_work_step(&self) {
        self.path_work_steps.fetch_add(1, Ordering::Relaxed);
    }

    /// Walk counter for tests. The node does not branch on it.
    #[cfg(debug_assertions)]
    pub fn take_path_work_steps(&self) -> u64 {
        self.path_work_steps.swap(0, Ordering::Relaxed)
    }

    /// Walk counter for tests. The node does not branch on it.
    #[cfg(debug_assertions)]
    pub fn note_stored_header_lookup(&self) {
        self.stored_header_lookups.fetch_add(1, Ordering::Relaxed);
    }

    /// Walk counter for tests. The node does not branch on it.
    #[cfg(debug_assertions)]
    pub fn take_stored_header_lookups(&self) -> u64 {
        self.stored_header_lookups.swap(0, Ordering::Relaxed)
    }

    #[cfg(debug_assertions)]
    pub fn note_tip_wtx_scan(&self) {
        self.tip_wtx_scans.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(debug_assertions)]
    pub fn take_tip_wtx_scans(&self) -> u64 {
        self.tip_wtx_scans.swap(0, Ordering::Relaxed)
    }

    /// `Some` when `hash` is the indexed tip: `Some(tx)` or `Some(None)` if
    /// the tx `item` names is not in the body. `None` means this tip is not
    /// indexed.
    pub(crate) fn cached_tip_wtx(
        &self,
        hash: &BlockHash,
        item: &bitcoin::p2p::message_blockdata::Inventory,
    ) -> Option<Option<Transaction>> {
        let guard = self.tip_wtx.lock().unwrap_or_else(|e| e.into_inner());
        let index = guard.as_ref()?;
        if index.hash != *hash {
            return None;
        }
        Some(index.tx(item))
    }

    pub(crate) fn install_tip_wtx(&self, index: std::sync::Arc<TipWtxIndex>) {
        *self.tip_wtx.lock().unwrap_or_else(|e| e.into_inner()) = Some(index);
    }

    #[cfg(all(debug_assertions, feature = "testutil"))]
    pub fn test_clear_chain_work_prefix(&self) {
        self.chain_work_prefix.write().unwrap().clear();
    }

    #[doc(hidden)]
    pub fn block_at_height(&self, height: u32) -> Result<Option<Block>, NetError> {
        #[cfg(debug_assertions)]
        self.block_at_height_calls.fetch_add(1, Ordering::Relaxed);
        if let Some(h) = self.cache.hash_at_height(height) {
            if let Some(b) = self.cache.get_block(&h) {
                return Ok(Some(b));
            }
        }
        match self.query.reconstruct_block_at_height(Height(height)) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.to_string().contains("not found") || e.to_string().contains("NotFound") => {
                Ok(None)
            }
            Err(e) => Err(self.chain_store_error(e)),
        }
    }

    /// Total chain work from genesis through tip (best effort from headers).
    pub fn chain_work(&self) -> Result<Work, NetError> {
        self.work_from_fork_to_tip(None)
    }

    /// Tip work when the in-memory prefix already covers the tip.
    ///
    /// `None` means the prefix is cold. Callers that must not touch the header
    /// store use this instead of [`Self::chain_work`].
    pub fn cached_chain_work(&self) -> Option<Work> {
        let Some(tip) = self.tip_height() else {
            return Some(Work::from_be_bytes([0u8; 32]));
        };
        let prefix = self.chain_work_prefix.read().unwrap();
        if prefix.len() == tip as usize + 1 {
            prefix.last().copied()
        } else {
            None
        }
    }

    /// Sum wire-header work on the best chain from `fork_height+1` through tip.
    ///
    /// `fork_height = None` means from genesis (height 0) through tip.
    /// Empty tip → zero work.
    #[doc(hidden)]
    pub fn work_from_fork_to_tip(&self, fork_height: Option<u32>) -> Result<Work, NetError> {
        let Some(tip) = self.tip_height() else {
            return Ok(Work::from_be_bytes([0u8; 32]));
        };
        let start = fork_height.map(|h| h + 1).unwrap_or(0);
        if start > tip {
            return Ok(Work::from_be_bytes([0u8; 32]));
        }
        self.ensure_chain_work_prefix()?;
        let p = self.chain_work_prefix.read().unwrap();
        let end = p
            .get(tip as usize)
            .copied()
            .unwrap_or_else(|| Work::from_be_bytes([0u8; 32]));
        if start == 0 {
            return Ok(end);
        }
        // A saturated prefix lost the sum, so a difference of two is not range work.
        if end == Work::from_be_bytes([0xff; 32]) {
            return Err(NetError::store(rbitcoin_store::StoreError::Corrupt(
                "saturated chain work",
            )));
        }
        let base = p
            .get((start - 1) as usize)
            .copied()
            .unwrap_or_else(|| Work::from_be_bytes([0u8; 32]));
        Ok(end - base)
    }

    #[doc(hidden)]
    pub fn ensure_chain_work_prefix(&self) -> Result<(), NetError> {
        let Some(tip) = self.tip_height() else {
            self.chain_work_prefix.write().unwrap().clear();
            return Ok(());
        };
        let want = tip as usize + 1;
        let mut p = self.chain_work_prefix.write().unwrap();
        p.truncate(want);
        if p.is_empty() {
            self.fill_chain_work_from_header_body(&mut p, want)?;
            return Ok(());
        }
        while p.len() < want {
            let h = p.len() as u32;
            let w = self.header_work_at_height(h)?;
            let acc = match p.last() {
                None => w,
                Some(&prev) => crate::most_work::saturating_add_work(prev, w),
            };
            p.push(acc);
        }
        Ok(())
    }

    /// First fill after process start. `nBits` is the whole work input, so
    /// this is one sequential read of `header.body` plus the in-memory
    /// confirmed fk array. Later heights append one record at a time.
    #[doc(hidden)]
    pub fn fill_chain_work_from_header_body(
        &self,
        p: &mut Vec<Work>,
        want: usize,
    ) -> Result<(), NetError> {
        let bits = self
            .query
            .store()
            .headers
            .bits_in_fk_order()
            .map_err(NetError::store)?;
        let mut built = Vec::with_capacity(want);
        for h in 0..want as u32 {
            let fk = self
                .query
                .store()
                .confirmed
                .get(Height(h))
                .map_err(NetError::store)?
                .ok_or_else(|| NetError::store(rbitcoin_store::StoreError::NotFound))?;
            let id = fk
                .get()
                .ok_or_else(|| NetError::store(rbitcoin_store::StoreError::InvalidFk))?;
            let nbits = bits.get((id - 1) as usize).copied().ok_or_else(|| {
                NetError::store(rbitcoin_store::StoreError::Corrupt("chain work header fk"))
            })?;
            let w = header_work_bits(nbits);
            let acc = match built.last() {
                None => w,
                Some(&prev) => crate::most_work::saturating_add_work(prev, w),
            };
            built.push(acc);
        }
        *p = built;
        Ok(())
    }

    #[doc(hidden)]
    pub fn header_work_at_height(&self, h: u32) -> Result<Work, NetError> {
        let (_, rec) = self
            .query
            .header_at_height(Height(h))
            .map_err(NetError::store)?
            .ok_or_else(|| NetError::store(rbitcoin_store::StoreError::NotFound))?;
        Ok(header_work_bits(rec.bits))
    }
}

#[doc(hidden)]
pub fn header_work_bits(bits: u32) -> Work {
    Target::from_compact(CompactTarget::from_consensus(bits)).to_work()
}

/// [`ChainHub::check_block_proposal`] on explicit inputs, for a caller that
/// holds a [`Query`] but no live hub.
fn check_block_proposal_with(
    query: &Query,
    params: &ChainParams,
    milestone: Milestone,
    now: u32,
    block: &Block,
) -> Result<u64, String> {
    let tip_h = query.tip_height().ok_or("no tip")?;
    let (_, tip_rec) = query
        .header_at_height(tip_h)
        .map_err(|e| e.to_string())?
        .ok_or("tip header missing")?;
    if block.header.prev_blockhash.to_byte_array() != tip_rec.hash {
        return Err("inconclusive-not-best-prevblk".into());
    }
    let height = tip_h.0.saturating_add(1);
    let expected =
        rbitcoin_query::expected_next_bits(query, params, Height(height), block.header.time)
            .map(|c| c.to_consensus())
            .unwrap_or(tip_rec.bits);
    let mtp = rbitcoin_query::median_time_past_store(query, tip_h).map_err(|e| e.to_string())?;
    let period_first =
        rbitcoin_query::period_first(query, params, height).map_err(|e| e.to_string())?;
    let header = ProposalHeader {
        block,
        height,
        expected_bits: expected,
        mtp,
        parent_time: tip_rec.timestamp,
        period_first,
        now,
    };
    proposal_header_checks(params, header)?;
    let vctx = rbitcoin_consensus::ValidationContext::at(params, Height(height), milestone);
    if let Err(e) = rbitcoin_consensus::validate_block_structure(block, &vctx) {
        return Err(rbitcoin_consensus::block_reject_reason(&e));
    }
    let lock_time_cutoff = rbitcoin_consensus::block::lock_time_cutoff(&vctx, block, mtp);
    let (fees, prevouts) = proposal_connect(query, params, block, height, mtp, lock_time_cutoff)?;
    let subsidy = rbitcoin_consensus::block_subsidy(height, params) as u64;
    let mut coinbase_out = 0u64;
    for o in &block.txdata[0].output {
        coinbase_out = coinbase_out
            .checked_add(o.value.to_sat())
            .ok_or("bad-txns-txouttotal-toolarge")?;
    }
    let allowed = subsidy.checked_add(fees).ok_or("bad-txns-fee-outofrange")?;
    if coinbase_out > allowed {
        return Err("bad-cb-amount".into());
    }
    let flags = rbitcoin_consensus::ScriptVerifyFlags::for_block(
        params,
        height,
        &block.block_hash().to_byte_array(),
        mtp,
    );
    // Structure counts legacy sigops only. Prevouts are already in hand, so
    // P2SH and witness sigops count here (BIP141 limit, 80_000).
    let mut sigops = rbitcoin_consensus::tx_sigop_cost(
        &block.txdata[0],
        &[],
        flags.bip16_active,
        flags.witness_active,
    );
    for (tx, ins) in block.txdata.iter().skip(1).zip(prevouts) {
        let prev_spks: Vec<&[u8]> = ins.iter().map(|o| o.script_pubkey.as_bytes()).collect();
        if params.enforce_bip54 {
            rbitcoin_consensus::block::reject_bip54_sigops(tx, &prev_spks)
                .map_err(|e| rbitcoin_consensus::block_reject_reason(&e))?;
        }
        sigops = sigops.saturating_add(rbitcoin_consensus::tx_sigop_cost(
            tx,
            &prev_spks,
            flags.bip16_active,
            flags.witness_active,
        ));
        if sigops > rbitcoin_consensus::block::MAX_BLOCK_SIGOPS_COST {
            return Err("bad-blk-sigops".into());
        }
        if let Err(e) = rbitcoin_consensus::verify_tx_scripts_with_flags(ins, tx.clone(), flags) {
            return Err(rbitcoin_consensus::block_reject_reason(&e));
        }
    }
    Ok(fees)
}

struct ProposalHeader<'a> {
    block: &'a Block,
    height: u32,
    expected_bits: u32,
    mtp: u32,
    parent_time: u32,
    period_first: Option<rbitcoin_consensus::PeriodFirst>,
    now: u32,
}

fn proposal_header_checks(params: &ChainParams, header: ProposalHeader<'_>) -> Result<(), String> {
    let ProposalHeader {
        block,
        height,
        expected_bits,
        mtp,
        parent_time,
        period_first,
        now,
    } = header;
    if block.header.bits.to_consensus() != expected_bits {
        return Err("bad-diffbits".into());
    }
    // Core is `<=` MTP. Proposal uses `<` so a template stamped at the
    // parent's mediantime+1 still validates after that parent is submitted
    // (new MTP often equals that stamp on an incrementing cache).
    if block.header.time < mtp {
        return Err("time-too-old".into());
    }
    if let Err(e) = rbitcoin_consensus::header::check_period_times(
        params,
        Height(height),
        parent_time,
        period_first,
        &block.header,
    ) {
        return Err(rbitcoin_consensus::block_reject_reason(&e));
    }
    if let Err(e) = rbitcoin_consensus::with_now(u64::from(now), || {
        rbitcoin_consensus::header::check_header_version_and_future_time(
            params,
            Height(height),
            &block.header,
        )
    }) {
        return Err(rbitcoin_consensus::block_reject_reason(&e));
    }
    Ok(())
}

/// Resolves every spend against the block and the confirmed chain. `Ok` is
/// the fee total and the prevouts already resolved for each non-coinbase tx.
/// Caller has already passed [`rbitcoin_consensus::validate_block_structure`].
///
/// RAM: `created` holds this block's outputs and [`confirmed_parent_outputs`]
/// only the parent outputs this block spends with their parent's fk and
/// height, O(block outputs + block inputs), dropped at return; the returned
/// prevouts are those spent outputs in block order. CPU: each distinct
/// parent's packed body is decoded once. The pre-pass reads the fence once
/// to cache the create height; each confirmed spend reads that fence again,
/// and a missing or moved height is `bad-txns-inputs-missingorspent`.
/// Spentness is still probed per input, never served from that map.
///
/// `mtp` is the parent's median time; `lock_time_cutoff` is the connect
/// path's BIP113 cutoff for this block.
#[doc(hidden)]
pub fn proposal_connect(
    query: &Query,
    params: &ChainParams,
    block: &Block,
    height: u32,
    mtp: u32,
    lock_time_cutoff: u32,
) -> Result<(u64, Vec<Vec<TxOut>>), String> {
    if block.txdata.is_empty() {
        return Err("bad-blk-length".into());
    }
    if !block.txdata[0].is_coinbase() {
        return Err("bad-cb-missing".into());
    }
    let txids: Vec<Txid> = block.txdata.iter().map(|tx| tx.compute_txid()).collect();
    let parents = confirmed_parent_outputs(query, block, &txids);
    let cb_txid = txids[0];
    let mut created: HashMap<OutPoint, TxOut> = HashMap::new();
    let mut spent: HashSet<OutPoint> = HashSet::new();
    let mut fees = 0u64;
    let mut prevouts = Vec::with_capacity(block.txdata.len().saturating_sub(1));
    for (i, (tx, &txid)) in block.txdata.iter().zip(&txids).enumerate() {
        if !rbitcoin_consensus::is_final_tx(tx, height, lock_time_cutoff) {
            return Err("bad-txns-nonfinal".into());
        }
        if i == 0 {
            for (vout, o) in tx.output.iter().enumerate() {
                created.insert(
                    OutPoint {
                        txid,
                        vout: vout as u32,
                    },
                    o.clone(),
                );
            }
            continue;
        }
        let mut in_val = 0u64;
        let mut tx_prevouts = Vec::with_capacity(tx.input.len());
        let mut coin_heights = Vec::with_capacity(tx.input.len());
        let coins = ProposalCoins {
            cb_txid,
            created: &created,
            parents: &parents,
        };
        for inp in &tx.input {
            let mut acc = ProposalInAccum {
                spent: &mut spent,
                in_val: &mut in_val,
            };
            let (txout, coin_h) = proposal_one_input(
                query,
                params,
                height,
                &coins,
                &mut acc,
                &inp.previous_output,
            )?;
            tx_prevouts.push(txout);
            coin_heights.push(coin_h);
        }
        let mut out_val = 0u64;
        for o in &tx.output {
            out_val = out_val
                .checked_add(o.value.to_sat())
                .ok_or("bad-txns-txouttotal-toolarge")?;
        }
        let fee = proposal_tx_fee(in_val, out_val)?;
        fees = fees.checked_add(fee).ok_or("bad-txns-fee-outofrange")?;
        if params.csv_active_at(height) {
            proposal_sequence_locks(query, tx, &coin_heights, height, mtp)?;
        }
        prevouts.push(tx_prevouts);
        for (vout, o) in tx.output.iter().enumerate() {
            created.insert(
                OutPoint {
                    txid,
                    vout: vout as u32,
                },
                o.clone(),
            );
        }
    }
    Ok((fees, prevouts))
}

struct ProposalCoins<'a> {
    cb_txid: Txid,
    created: &'a HashMap<OutPoint, TxOut>,
    parents: &'a HashMap<OutPoint, (Fk, u32, TxOut)>,
}

struct ProposalInAccum<'a> {
    spent: &'a mut HashSet<OutPoint>,
    in_val: &'a mut u64,
}

/// One proposal input. Duplicate, missing, unspendable, same-block
/// coinbase, and immature coinbase spends are errors.
fn proposal_one_input(
    query: &Query,
    params: &ChainParams,
    height: u32,
    coins: &ProposalCoins<'_>,
    acc: &mut ProposalInAccum<'_>,
    op: &OutPoint,
) -> Result<(TxOut, u32), String> {
    if !acc.spent.insert(*op) {
        return Err("bad-txns-inputs-missingorspent".into());
    }
    // Same-block coinbase outputs are not spendable yet.
    if op.txid == coins.cb_txid && coins.created.contains_key(op) {
        return Err("bad-txns-premature-spend-of-coinbase".into());
    }
    let (txout, coin_h) = if let Some(o) = coins.created.get(op) {
        (o.clone(), height)
    } else if let Some((fk, created_h, o)) = chain_txout(query, coins.parents, op) {
        if coinbase_spend_is_immature(query, *fk, *created_h, height, params.coinbase_maturity())? {
            return Err("bad-txns-premature-spend-of-coinbase".into());
        }
        (o.clone(), *created_h)
    } else {
        return Err("bad-txns-inputs-missingorspent".into());
    };
    // Core never stores this script as a coin. Reject before fee math,
    // ahead of the script check.
    if rbitcoin_consensus::policy::is_unspendable(txout.script_pubkey.as_bytes()) {
        return Err("bad-txns-inputs-missingorspent".into());
    }
    *acc.in_val = acc
        .in_val
        .checked_add(txout.value.to_sat())
        .ok_or("bad-txns-inputvalues-outofrange")?;
    Ok((txout, coin_h))
}

fn proposal_tx_fee(paid: u64, out_val: u64) -> Result<u64, String> {
    let paid_i = i64::try_from(paid).map_err(|_| "bad-txns-inputvalues-outofrange".to_string())?;
    let out_i = i64::try_from(out_val).map_err(|_| "bad-txns-txouttotal-toolarge".to_string())?;
    let fee = rbitcoin_consensus::block::fee_from_values(paid_i, out_i).map_err(|e| match e {
        rbitcoin_consensus::ConsensusError::BadTx("in < out") => "bad-txns-in-belowout".to_string(),
        _ => "bad-txns-fee-outofrange".to_string(),
    })?;
    u64::try_from(fee).map_err(|_| "bad-txns-fee-outofrange".to_string())
}

/// BIP68 on a proposal, as at connect: a coin's time is the median time of
/// the block before the one that created it, from confirmed headers only.
/// A store fault reading it is the store error, not a reject.
fn proposal_sequence_locks(
    query: &Query,
    tx: &Transaction,
    coin_heights: &[u32],
    height: u32,
    mtp: u32,
) -> Result<(), String> {
    if !rbitcoin_consensus::block::bip68_active_for_tx(tx) {
        return Ok(());
    }
    let mut coin_mtps = Vec::with_capacity(coin_heights.len());
    for (inp, &h) in tx.input.iter().zip(coin_heights) {
        let coin_mtp = if inp.sequence.is_time_locked() {
            rbitcoin_query::median_time_past_store(query, Height(h.saturating_sub(1)))
                .map_err(|e| e.to_string())?
        } else {
            0
        };
        coin_mtps.push(coin_mtp);
    }
    rbitcoin_consensus::block::reject_sequence_locks(tx, coin_heights, &coin_mtps, height, mtp)
        .map_err(|e| rbitcoin_consensus::block_reject_reason(&e))
}

/// `op`'s unspent confirmed output: a per-input spentness probe, then the
/// pre-decoded entry in `parents`.
#[doc(hidden)]
pub fn chain_txout<'a>(
    query: &Query,
    parents: &'a HashMap<OutPoint, (Fk, u32, TxOut)>,
    op: &OutPoint,
) -> Option<&'a (Fk, u32, TxOut)> {
    if query
        .is_outpoint_spent(&op.txid.to_byte_array(), op.vout)
        .ok()?
    {
        return None;
    }
    parents.get(op)
}

/// The confirmed-parent outputs `block` spends: one tip-only fk resolve and
/// one body read per distinct parent, decoding only the spent vouts
/// ([`Query::connected_tx_outputs_at`]), with the parent's fk and create
/// height. A row that exists only in a reorged-out
/// block resolves to nothing, as in Core. Spends of `txids` (created in the
/// block) are left to the connect loop; a parent that does not resolve
/// contributes nothing, so its spends reject in block order.
#[doc(hidden)]
pub fn confirmed_parent_outputs(
    query: &Query,
    block: &Block,
    txids: &[Txid],
) -> HashMap<OutPoint, (Fk, u32, TxOut)> {
    let in_block: HashSet<&Txid> = txids.iter().collect();
    let mut vouts_by_parent: HashMap<Txid, Vec<u32>> = HashMap::new();
    for inp in block.txdata.iter().skip(1).flat_map(|tx| &tx.input) {
        let op = inp.previous_output;
        if !in_block.contains(&op.txid) {
            vouts_by_parent.entry(op.txid).or_default().push(op.vout);
        }
    }
    let mut outs = HashMap::new();
    for (txid, mut vouts) in vouts_by_parent {
        vouts.sort_unstable();
        vouts.dedup();
        let Some((fk, created_h, found)) = query
            .connected_tx_outputs_at(&txid.to_byte_array(), &vouts)
            .ok()
            .flatten()
        else {
            continue;
        };
        for (vout, out) in found {
            let txout = TxOut {
                value: Amount::from_sat(out.value),
                script_pubkey: ScriptBuf::from_bytes(out.script),
            };
            outs.insert(OutPoint { txid, vout }, (fk, created_h, txout));
        }
    }
    outs
}

/// Core `CheckTxInputs`: the creating tx is the coinbase at its height and
/// `spend_height` is still inside the maturity window.
///
/// `created_h` is the height the parent memo cached. The fence is read again
/// here: a disconnect after that cache leaves no height, and that spend is
/// `bad-txns-inputs-missingorspent` even when the cached height is already
/// past maturity.
#[doc(hidden)]
pub fn coinbase_spend_is_immature(
    query: &Query,
    create_fk: Fk,
    created_h: u32,
    spend_height: u32,
    maturity: u32,
) -> Result<bool, String> {
    match query.store().tx_height_get(create_fk) {
        Ok(Some(h)) if h == created_h => {}
        Ok(_) => return Err("bad-txns-inputs-missingorspent".into()),
        Err(e) => return Err(e.to_string()),
    }
    if spend_height >= created_h.saturating_add(maturity) {
        return Ok(false);
    }
    query
        .is_coinbase_create(create_fk, created_h)
        .map_err(|e| e.to_string())
}

pub fn accept_block_header_nodos_log(hash: impl std::fmt::Display) -> String {
    format!("p2p: header {hash} missing pow proof — not stored")
}

pub fn accept_prev_not_found_log(hash: impl std::fmt::Display) -> String {
    format!("p2p: accept dropped {hash} (prev not found)")
}

pub fn ignoring_low_work_chain_log(height: u32) -> String {
    format!("p2p: ignore low-work headers height={height}")
}

pub fn synchronizing_blockheaders_log(height: u32) -> String {
    format!("p2p: headers sync height={height}")
}

pub fn initial_getheaders_log(locator_height: u32, peer: u64) -> String {
    format!("p2p: initial getheaders height={locator_height} peer={peer}")
}

/// Headers-sync timeout: 15 min + 1 ms per header-interval.
pub fn headers_download_timeout_secs(now: u64, best_header_time: u64) -> u64 {
    let since = now.saturating_sub(best_header_time);
    // ceil(1ms * since / 600s) in seconds == ceil(since / 600_000).
    let variable = since.div_ceil(600_000);
    now.saturating_add(15 * 60).saturating_add(variable)
}

pub fn headers_timeout_disconnect_log(peer: u64) -> String {
    format!("p2p: headers sync timeout, disconnect peer={peer}")
}

pub fn headers_timeout_noban_log(peer: u64) -> String {
    format!("p2p: headers sync timeout, keep peer={peer}")
}

pub fn received_getdata_wtx_log(wtxid: impl std::fmt::Display, peer: u64) -> String {
    format!("getdata wtx {wtxid} peer={peer}")
}

pub fn received_tx_log() -> &'static str {
    "received tx"
}

/// Tip-follow / wire accept (`connect_at`). IBD bulk confirm does not emit this.
pub fn log_update_tip_line(
    height: u32,
    hash: &BlockHash,
    header: &Header,
    tx_count: usize,
) -> String {
    let time = header.time;
    let ver = header.version.to_consensus();
    format!("tip: best={hash} height={height} version={ver} tx={tx_count} date={time}")
}

/// Clear confirm + Class C SH meters before a tip-follow accept sample window.
#[doc(hidden)]
pub fn tip_accept_stats_reset(query: &Query) {
    let _ = query.confirm_stats().take_window();
}

/// Inputs for pure tip-accept SH line (unit-tested).
#[derive(Clone, Debug)]
pub struct TipAcceptShInput {
    pub height: u32,
    pub tx_count: usize,
    pub wall_ns: u64,
    /// Load assemble wall (confirm CONNECT_NS).
    pub load_ns: u64,
    pub script_ns: u64,
    pub class_a_ns: u64,
    pub class_c_ns: u64,
    pub spend_ns: u64,
    pub strong_ns: u64,
    pub tip_ns: u64,
    /// Lookup stamp (`ConfirmWindow::lookup_total_ns`).
    pub lookup_ns: u64,
    /// Write structural (spentness / maturity / BIP68).
    pub structural_ns: u64,
    /// Residual wait on `tx.head` drain after structural/Class C overlap.
    pub drain_ns: u64,
    /// `remove_for_block_spent` after confirm (not inside confirm_write).
    pub mp_strip_ns: u64,
    /// Tip `TxPrecompute` / mempool intersect before confirm.
    pub pres_ns: u64,
    /// Block filter appender (`rbtc-bf-wb`) since the last take. Off the
    /// accept wall, so not in `other`.
    pub bf_ns: u64,
    /// Heights between the tip and the committed filter watermark.
    pub bf_lag: u32,
    pub sh_lag: u32,
    pub sh: rbitcoin_query::TipShSnap,
}

/// JSON body for DEBUG `tip: accept` (no log prefix). `ts` is unix milliseconds.
/// Fields are the raw counters; a reader derives milliseconds.
pub fn format_tip_accept_sh_line(i: &TipAcceptShInput) -> String {
    let sh = &i.sh;
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    serde_json::json!({
        "ts": ts,
        "height": i.height,
        "tx_count": i.tx_count,
        "wall_ns": i.wall_ns,
        "load_ns": i.load_ns,
        "script_ns": i.script_ns,
        "class_a_ns": i.class_a_ns,
        "class_c_ns": i.class_c_ns,
        "spend_ns": i.spend_ns,
        "strong_ns": i.strong_ns,
        "tip_ns": i.tip_ns,
        "lookup_ns": i.lookup_ns,
        "structural_ns": i.structural_ns,
        "drain_ns": i.drain_ns,
        "mp_strip_ns": i.mp_strip_ns,
        "pres_ns": i.pres_ns,
        "bf_ns": i.bf_ns,
        "bf_lag": i.bf_lag,
        "sh_lag": i.sh_lag,
        "sh": {
            "collect_ns": sh.collect_ns,
            "sort_ns": sh.sort_ns,
            "seed_ns": sh.seed_ns,
            "body_ns": sh.body_ns,
            "head_ns": sh.head_ns,
            "sync_ns": sh.sync_ns,
            "pin": sh.pin,
            "cold": sh.cold,
            "creates": sh.creates,
            "unique": sh.unique,
            "written": sh.written
        }
    })
    .to_string()
}

/// Sample meters after tip accept and emit DEBUG `tip: accept {json}`.
#[doc(hidden)]
pub fn log_tip_accept_sh(
    query: &Query,
    height: u32,
    tx_count: usize,
    wall_ns: u64,
    mp_strip_ns: u64,
    pres_ns: u64,
) -> String {
    let w = query.confirm_stats().take_window();
    let connect_ns = w.connect_ns;
    let script_ns = w.script_ns;
    let strong_ns = w.strong_ns;
    let tip_ns = w.tip_ns;
    let spend_ns = w.utxo_apply_ns;
    let load_ns = w.load_ns;
    let structural_ns = w.structural_ns;
    let lookup_ns = w.lookup_total_ns;
    let drain_ns = w.write_drain_join_ns;
    let sh = rbitcoin_query::TipShSnap {
        collect_ns: w.sh_collect_ns,
        sort_ns: w.sh_sort_ns,
        seed_ns: w.sh_seed_ns,
        body_ns: w.sh_body_ns,
        head_ns: w.sh_head_ns,
        sync_ns: w.sh_sync_ns,
        pin: w.sh_collect_pin,
        cold: w.sh_collect_cold,
        creates: w.sh_create_n,
        unique: w.sh_unique_n,
        written: w.sh_written_n,
    };
    // class_c = strong + tip only (parallel SH is not Class C table time).
    let class_c_tables_ns = strong_ns.saturating_add(tip_ns);
    let line = format_tip_accept_sh_line(&TipAcceptShInput {
        height,
        tx_count,
        wall_ns,
        load_ns: load_ns.saturating_add(connect_ns),
        script_ns,
        class_a_ns: w.arch_write_total_ns,
        class_c_ns: class_c_tables_ns,
        spend_ns,
        strong_ns,
        tip_ns,
        lookup_ns,
        structural_ns,
        drain_ns,
        mp_strip_ns,
        pres_ns,
        bf_ns: w.blockfilter_ns,
        bf_lag: query.block_filter_lag_heights(),
        sh_lag: query.sh_lag_heights(),
        sh,
    });
    debug!(Tip, "accept {line}");
    line
}

use crate::most_work::work_better;

#[cfg(all(debug_assertions, feature = "testutil"))]
pub use crate::testutil::tiny_regtest_hub_labeled;

/// The body a merkle-ambiguity attacker sends: one 64-byte non-coinbase tx
/// whose txid is the header's merkle root. With a ground block `[cb, t1]`
/// those 64 bytes are `txid(cb) || txid(t1)` and the header is the real one.
#[cfg(all(debug_assertions, feature = "testutil"))]
pub fn sixty_four_byte_body(prev: BlockHash, time: u32) -> Block {
    use bitcoin::absolute::LockTime;
    use bitcoin::block::{Header, Version};
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{Amount, OutPoint, Sequence, TxIn, TxOut};
    let inner_node = Transaction {
        version: TxVersion::ONE,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([0x64; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: bitcoin::Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::ZERO,
            script_pubkey: ScriptBuf::from_bytes(vec![rbitcoin_primitives::OP_TRUE; 4]),
        }],
    };
    assert_eq!(bitcoin::consensus::serialize(&inner_node).len(), 64);
    let mut block = Block {
        header: Header {
            version: Version::from_consensus(4),
            prev_blockhash: prev,
            merkle_root: bitcoin::TxMerkleNode::from_byte_array([0u8; 32]),
            time,
            bits: CompactTarget::from_consensus(rbitcoin_consensus::REGTEST_POW_BITS),
            nonce: 0,
        },
        txdata: vec![inner_node],
    };
    block.header.merkle_root = block.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut block.header);
    assert!(block.check_merkle_root());
    block
}
