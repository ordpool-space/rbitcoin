//! Single-tx accept: Libre policy + cluster limits + durable slot write.

use crate::error::MempoolError;
use crate::graph::{
    sigops_adjusted_weight, Chunk, RemovalBatch, SelectBudget, Selected, TxEntry, TxGraph,
    MAX_BLOCK_SIGOPS_COST,
};
use crate::orphanage::{OrphanSnapshot, Orphanage, PromoteOutcome};
use crate::packed::VinAux;
use crate::sequence::{PoolSequence, Removal, RemovalReason, RemovedRows};
use crate::store::Mempool;
use bitcoin::{OutPoint, Transaction, TxOut, Txid, Wtxid};
use rbitcoin_consensus::policy::{self, PolicyResult};
use rbitcoin_primitives::{bytes, Fk};
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

#[doc(hidden)]
pub const EXTRA_COMPACT_CAP: usize = 100;
/// Serialized-byte cap for the extra-compact pool. A body larger than this
/// is not inserted, and it does not evict the bodies already held.
#[doc(hidden)]
pub const EXTRA_COMPACT_BYTES: usize = 4_000_000;
#[doc(hidden)]
pub const RECENT_INVALID_CAP: usize = 4_096;

/// Stage wall times (µs) for one accept attempt (or sum across package/orphan promote).
///
/// Used by tip:perf / microbench harness — not a consensus surface.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AcceptStageUs {
    /// Prevout resolve (mempool graph peek + chain `UtxoProvider`).
    pub utxo_us: u64,
    /// Consensus script verify.
    pub script_us: u64,
    /// Durable slot/body append (coalesced persist when it runs).
    pub durable_us: u64,
}

/// Confirmed-chain unspent coin for mempool accept (content + maturity metadata).
///
/// Presence implies **unspent on the confirmed chain**. Missing/`None` means
/// unknown create or confirmed-strong spent (finding 010).
#[derive(Debug, Clone)]
pub struct Coin {
    pub txout: TxOut,
    /// Class C create height. `0` is the genesis coinbase only.
    pub create_height: u32,
    /// MTP of the block *before* the create block (BIP68 time locks). `0` if unknown.
    pub create_mtp: u32,
    pub is_coinbase: bool,
    /// Class A create fk when the UTXO provider resolved a confirmed coin.
    pub create_fk: Option<Fk>,
}

/// Tip snapshot for structural checks (finality / maturity / BIP68).
///
/// `height` is the **confirmed tip** height; absolute finality uses `height + 1`
/// as the next block height (Core mempool convention).
#[derive(Debug, Clone, Copy, Default)]
pub struct ChainTipCtx {
    pub height: u32,
    /// BIP113 median time past of the tip (locktime cutoff for time-form nLockTime).
    pub mtp: u32,
}

/// Resolve prevouts for mempool acceptance (chain UTXO + in-mempool outputs).
pub trait UtxoProvider {
    /// Unspent confirmed coin, or `None` if missing/spent on the confirmed chain.
    /// Spent vs never-seen is [`Self::chain_prevout`].
    fn get_coin(&self, op: &OutPoint) -> Option<Coin>;

    fn get_txout(&self, op: &OutPoint) -> Option<TxOut> {
        self.get_coin(op).map(|c| c.txout)
    }

    /// Spent/missing vout on a *confirmed* create vs a parent we have never seen.
    fn chain_prevout(&self, op: &OutPoint) -> ChainPrevout {
        match self.get_coin(op) {
            Some(coin) => ChainPrevout::Unspent(coin),
            None => ChainPrevout::Unknown,
        }
    }

    /// Spender about to resolve coins (BIP68 time-lock MTP only when needed).
    fn note_spender(&self, _tx: &Transaction) {}

    /// Even stamp of the confirmed UTXO view. `None` while a confirm or
    /// disconnect is publishing spentness. Map and test providers stay at 0.
    fn utxo_view_stamp(&self) -> Option<u64> {
        Some(0)
    }
}

/// Confirmed-chain lookup for one prevout.
#[derive(Debug, Clone)]
pub enum ChainPrevout {
    Unspent(Coin),
    /// Create is confirmed; output spent, missing vout, or otherwise unusable.
    KnownUnavailable,
    Unknown,
}

/// Map-backed provider for tests and simple callers.
pub struct MapUtxoProvider {
    pub map: std::collections::HashMap<OutPoint, Coin>,
}

impl UtxoProvider for MapUtxoProvider {
    fn get_coin(&self, op: &OutPoint) -> Option<Coin> {
        self.map.get(op).cloned()
    }
}

/// Max txs in one ancestor package.
pub const MAX_PACKAGE_COUNT: usize = 25;
/// Max total weight (WU) of one package.
pub const MAX_PACKAGE_WEIGHT: u64 = 404_000;
/// Default mempool weight budget (WU) — ~75 MvB class; eviction by worst chunk.
pub const DEFAULT_MAX_MEMPOOL_WEIGHT: u64 = 300_000_000;
/// Incremental relay feerate for RBF (same as Libre min).
pub const INCREMENTAL_RELAY_FEE_RATE_SAT_PER_KVB: u64 =
    rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB;
/// Pure replace-by-fee-rate ratio (Libre Relay v27.1+): **1.25×** = 5/4.
pub const RBFR_RATIO_NUM: u64 = 5;
pub const RBFR_RATIO_DEN: u64 = 4;
/// Half-life of the eviction feerate bump once the mempool is no longer full.
pub const ROLLING_FEE_HALFLIFE_MS: u64 = 12 * 60 * 60 * 1000;

#[doc(hidden)]
pub use rbitcoin_consensus::clock::unix_ms;

/// Eviction bump decays by half toward `min_relay` once per halflife.
pub fn decayed_relay_floor(rolling: u64, min_relay: u64, elapsed_ms: u64) -> u64 {
    let rolling = rolling.max(min_relay);
    if elapsed_ms < ROLLING_FEE_HALFLIFE_MS {
        return rolling;
    }
    let steps = elapsed_ms / ROLLING_FEE_HALFLIFE_MS;
    let excess = rolling.saturating_sub(min_relay);
    let excess = if steps >= 63 { 0 } else { excess >> steps };
    min_relay.saturating_add(excess)
}

/// Min fee while full keeps the static bump and any evicted-rate floor.
/// Below the cap the evicted-rate floor decays.
pub fn relay_floor(
    min_relay: u64,
    rolling: u64,
    updated_ms: u64,
    now_ms: u64,
    near_full: bool,
) -> u64 {
    let bumped = if near_full {
        min_relay.saturating_add(INCREMENTAL_RELAY_FEE_RATE_SAT_PER_KVB)
    } else {
        min_relay
    };
    let rolling_now = if near_full {
        rolling.max(min_relay)
    } else {
        decayed_relay_floor(rolling, min_relay, now_ms.saturating_sub(updated_ms))
    };
    bumped.max(rolling_now)
}

/// Outcome of a successful accept.
#[derive(Debug, Clone)]
pub struct AcceptResult {
    pub txid: Txid,
    pub fee_sat: u64,
    pub modified_fee_sat: u64,
    /// Sigop-adjusted weight; `vsize = ceil(weight / 4)` is Core's `m_vsize`.
    pub weight: u64,
    pub slot: u32,
    /// The `mempool_sequence` when this admit began. Its victims left from
    /// here up to `seq`.
    pub began: u64,
    /// The `mempool_sequence` this admit took. A row its txid takes from
    /// here on belongs to this admit.
    pub seq: u64,
    /// Node-time seconds stamped on the durable record (Core `nTime`).
    pub accept_secs: u64,
    /// Mempool txids removed by full-RBF / RBFR when admitting this tx (empty if no conflict).
    pub replaced: Vec<Txid>,
    /// Replaced bodies, for package rollback to restore victims.
    pub replaced_txs: Vec<Transaction>,
    /// Accept times of [`Self::replaced_txs`], so a rollback restores each
    /// with its own time.
    pub replaced_accept_secs: std::collections::HashMap<Txid, u64>,
    /// Entry heights of [`Self::replaced_txs`]. A rollback puts them in
    /// [`ActiveMempool::kept_heights`], so each victim keeps its height.
    pub replaced_heights: std::collections::HashMap<Txid, u32>,
    /// Replaced txids that were trust-marked. Rollback puts the mark back
    /// before those bodies are re-admitted.
    pub replaced_trust: Vec<Txid>,
    /// Txids dropped to free a slot or the weight budget while admitting this tx.
    /// Distinct from [`Self::replaced`]. The admitted tx is not in this list
    /// when the commit succeeds.
    pub evicted: Vec<Txid>,
}

/// A failed script check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScriptFault {
    pub reason: String,
    /// Core `TX_WITNESS_STRIPPED`: the tx has no witness and spends a witness
    /// program, so the failure may be the missing witness. A signed tx with
    /// this txid may still be valid, and no reject cache may hold the id.
    pub witness_stripped: bool,
}

impl From<&str> for ScriptFault {
    fn from(reason: &str) -> Self {
        Self {
            reason: reason.to_owned(),
            witness_stripped: false,
        }
    }
}

/// Why accept failed (policy / graph / durable / consensus script).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcceptError {
    Policy(&'static str),
    /// Core `CheckTransaction` reject, carried as its BIP22 reason.
    CheckTransaction(String),
    MissingPrevout(OutPoint),
    /// Tx parked in the orphanage waiting on missing parent(s). Not a hard reject.
    /// `fresh` is true on first insert; re-delivery of the same parked tx is false.
    Orphaned {
        txid: Txid,
        missing: BTreeSet<Txid>,
        fresh: bool,
    },
    Duplicate(Txid),
    ClusterTooLarge {
        count: usize,
        weight: u64,
    },
    PackageTooLarge {
        count: usize,
        weight: u64,
    },
    PackageEmpty,
    PackageNotTopo,
    /// Two package members spend one outpoint, or a member would replace or
    /// evict another member.
    PackageConflict,
    /// Conflicting mempool txs exist and replacement does not pay enough.
    RbfInsufficient,
    /// As [`Self::RbfInsufficient`], where the replaced set includes a TRUC
    /// sibling (Core `insufficient fee (including sibling eviction)`).
    RbfInsufficientSibling,
    Coinbase,
    /// Duplicate previous_output within the same transaction (011).
    InputsDuplicate,
    /// Coinbase maturity not met at tip+1 (011).
    ImmatureCoinbase,
    /// Absolute nLockTime / sequence finality not met for next block (011).
    NotFinal,
    /// BIP68 relative lock not satisfied at tip (011).
    NonBip68Final,
    NotFound(Txid),
    Durable(String),
    /// Consensus script verification failed for one or more inputs.
    Script(ScriptFault),
    /// Sigop cost cannot fit the configured block-template budget, including
    /// its reserved coinbase allowance.
    TooManySigops {
        cost: u64,
    },
}

impl std::fmt::Display for AcceptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AcceptError::Policy(s) => write!(f, "policy: {s}"),
            AcceptError::CheckTransaction(s) => f.write_str(s),
            AcceptError::MissingPrevout(op) => write!(f, "missing prevout {op}"),
            AcceptError::Orphaned { txid, .. } => write!(f, "orphaned {txid}"),
            AcceptError::Duplicate(t) => write!(f, "duplicate {t}"),
            AcceptError::ClusterTooLarge { .. } => f.write_str("too-large-cluster"),
            AcceptError::PackageTooLarge { count, weight } => {
                write!(f, "package too large count={count} weight={weight}")
            }
            AcceptError::PackageEmpty => f.write_str("package empty"),
            AcceptError::PackageNotTopo => f.write_str("package not topologically ordered"),
            AcceptError::PackageConflict => f.write_str("conflict-in-package"),
            AcceptError::RbfInsufficient => f.write_str("rbf insufficient fee"),
            AcceptError::RbfInsufficientSibling => {
                f.write_str("rbf insufficient fee (including sibling eviction)")
            }
            AcceptError::Coinbase => f.write_str("coinbase"),
            AcceptError::InputsDuplicate => f.write_str("inputs-duplicate"),
            AcceptError::ImmatureCoinbase => f.write_str("coinbase immature"),
            AcceptError::NotFinal => f.write_str("not final"),
            AcceptError::NonBip68Final => f.write_str("non-BIP68-final"),
            AcceptError::NotFound(t) => write!(f, "not found {t}"),
            AcceptError::Durable(s) => write!(f, "durable: {s}"),
            AcceptError::Script(s) => write!(f, "script: {}", s.reason),
            AcceptError::TooManySigops { .. } => f.write_str("bad-txns-too-many-sigops"),
        }
    }
}

impl AcceptError {
    /// The script check of `tx` failed with `e`. `prevouts` are its spent
    /// outputs in input order.
    pub fn script(
        tx: &Transaction,
        prevouts: &[TxOut],
        e: &rbitcoin_consensus::ConsensusError,
    ) -> Self {
        AcceptError::Script(ScriptFault {
            reason: e.to_string(),
            witness_stripped: !tx_has_witness(tx)
                && rbitcoin_consensus::script::classify::spends_non_anchor_witness_program(
                    tx, prevouts,
                ),
        })
    }

    pub fn is_witness_stripped(&self) -> bool {
        matches!(self, AcceptError::Script(s) if s.witness_stripped)
    }

    /// Core debug.log / `was not accepted:` needle (`Policy` is the bare reason).
    pub fn mempool_reject_reason(&self) -> String {
        match self {
            AcceptError::Policy(s) => (*s).to_string(),
            other => other.to_string(),
        }
    }
}

impl std::error::Error for AcceptError {}

/// Members of one package admission. Constructing this rejects two members
/// that spend one outpoint (or a member with no inputs), so every package
/// admit carries one set and no member can replace or evict another.
#[doc(hidden)]
#[derive(Debug)]
pub struct PackageMembers {
    ids: BTreeSet<Txid>,
}

impl PackageMembers {
    pub fn new(txs: &[Transaction]) -> Result<Arc<Self>, AcceptError> {
        if ActiveMempool::package_has_conflicts(txs) {
            return Err(AcceptError::PackageConflict);
        }
        Ok(Arc::new(Self {
            ids: txs.iter().map(Transaction::compute_txid).collect(),
        }))
    }

    pub(crate) fn contains(&self, id: &Txid) -> bool {
        self.ids.contains(id)
    }

    pub(crate) fn intersects<'a>(&self, ids: impl IntoIterator<Item = &'a Txid>) -> bool {
        ids.into_iter().any(|id| self.contains(id))
    }

    /// What `accepted` and then `extra` evicted, without the members.
    pub(crate) fn evictions(&self, accepted: &[AcceptResult], extra: Vec<Txid>) -> Vec<Txid> {
        let mut out: Vec<Txid> = accepted.iter().flat_map(|r| r.evicted.clone()).collect();
        out.extend(extra);
        out.retain(|id| !self.contains(id));
        out
    }
}

/// Side effects of a recordable accept failure (recent-invalid / compact-block extra).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcceptFailureRecord {
    Invalid(Txid),
    Extra,
}

/// Outcome of [`ActiveMempool::package_clears_floor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PackageFloorCheck {
    Clears,
    BelowFloor,
    /// Outputs exceed inputs on the parent or child.
    NegativeFee,
    /// At least one prevout of the parent or child did not resolve.
    MissingPrevout(OutPoint),
}

impl From<MempoolError> for AcceptError {
    fn from(e: MempoolError) -> Self {
        match e {
            MempoolError::Full => AcceptError::Policy("mempool full"),
            other => AcceptError::Durable(other.to_string()),
        }
    }
}

fn is_trust_tx_fault(err: &AcceptError) -> bool {
    matches!(
        err,
        AcceptError::ImmatureCoinbase | AcceptError::NotFinal | AcceptError::NonBip68Final
    ) && rbitcoin_consensus::reason_is_warn_and_apply(&err.mempool_reject_reason())
}

/// True when reorg eviction keeps a trust-marked tx whose fault is `err`:
/// non-final, immature, or BIP68, and only in the warn class.
pub fn trust_keeps_structural(trust: bool, err: &AcceptError) -> bool {
    trust && is_trust_tx_fault(err)
}

fn trust_script_reason(trust: bool, err: &AcceptError) -> Option<String> {
    let AcceptError::Script(_) = err else {
        return None;
    };
    let reason = err.mempool_reject_reason();
    if !trust || !rbitcoin_consensus::reason_is_warn_and_apply(&reason) {
        return None;
    }
    Some(reason)
}

fn push_trust_warn(slot: &mut Option<Vec<String>>, reason: String) {
    slot.get_or_insert_with(Vec::new).push(reason);
}

fn warn_trust_tx(applied: bool, txid: Txid, reason: &str) {
    let verb = if applied { "applied" } else { "not applied" };
    rbitcoin_log::warn!("trust-peer: {verb} tx {txid}: {reason}");
}

fn duplicate_inputs(trust: bool, txid: Txid) -> AcceptError {
    if trust {
        warn_trust_tx(false, txid, "inputs-duplicate");
    }
    AcceptError::InputsDuplicate
}

fn kept_trust_structural(
    trust: bool,
    err: AcceptError,
) -> Result<Option<AcceptError>, AcceptError> {
    if trust && is_trust_tx_fault(&err) {
        Ok(Some(err))
    } else {
        Err(err)
    }
}

/// Core `CheckTransaction`: the shape and output values, then repeated
/// inputs before any value sum (Finding 011: phantom fee), then a
/// coinbase's scriptSig length (2 to 100 bytes) or, for any other tx, null
/// prevouts.
pub fn check_transaction(tx: &Transaction, waive: bool) -> Result<(), AcceptError> {
    let check_tx = |r: Result<(), rbitcoin_consensus::ConsensusError>| {
        r.map_err(|e| AcceptError::CheckTransaction(rbitcoin_consensus::block_reject_reason(&e)))
    };
    check_tx(rbitcoin_consensus::block::check_tx_shape(
        tx,
        tx.base_size(),
    ))?;
    if tx.input.len() >= 2 {
        let mut seen = BTreeSet::new();
        if !tx.input.iter().all(|inp| seen.insert(inp.previous_output)) {
            return Err(duplicate_inputs(waive, tx.compute_txid()));
        }
    }
    if tx.is_coinbase() {
        let len = tx.input[0].script_sig.len();
        if !(2..=100).contains(&len) {
            return Err(AcceptError::CheckTransaction("bad-cb-length".into()));
        }
    }
    check_tx(rbitcoin_consensus::block::reject_null_prevouts(tx))
}

/// Absolute finality (`is_final_tx`), BIP68, then coinbase maturity at the
/// next block, in Core's order.
pub fn check_mempool_structural(
    tx: &Transaction,
    chain_coins: &[Option<Coin>],
    tip: ChainTipCtx,
) -> Result<(), AcceptError> {
    check_final_at_tip(tx, tip)?;
    check_coin_locks(tx, chain_coins, tip)
}

/// Absolute finality at the next block. It needs only the tip, so admission
/// asks it before the pool and the coins (Core `PreChecks`).
fn check_final_at_tip(tx: &Transaction, tip: ChainTipCtx) -> Result<(), AcceptError> {
    if rbitcoin_consensus::is_final_tx(tx, tip.height.saturating_add(1), tip.mtp) {
        Ok(())
    } else {
        Err(AcceptError::NotFinal)
    }
}

/// BIP68, then coinbase maturity, at the next block. Both need the coins.
fn check_coin_locks(
    tx: &Transaction,
    chain_coins: &[Option<Coin>],
    tip: ChainTipCtx,
) -> Result<(), AcceptError> {
    let next_height = tip.height.saturating_add(1);
    if rbitcoin_consensus::tx_has_relative_lock(tx) {
        let mut prev_heights = Vec::with_capacity(tx.input.len());
        let mut prev_mtps = Vec::with_capacity(tx.input.len());
        for i in 0..tx.input.len() {
            match chain_coins.get(i).and_then(|c| c.as_ref()) {
                Some(c) => {
                    prev_heights.push(c.create_height);
                    prev_mtps.push(c.create_mtp);
                }
                None => {
                    // Mempool parent: treat as created at next_height (unconfirmed).
                    prev_heights.push(next_height);
                    prev_mtps.push(tip.mtp);
                }
            }
        }
        if !rbitcoin_consensus::sequence_locks_satisfied(
            tx,
            &prev_heights,
            &prev_mtps,
            next_height,
            tip.mtp,
        ) {
            return Err(AcceptError::NonBip68Final);
        }
    }
    for c in chain_coins.iter().flatten() {
        if c.is_coinbase && next_height < c.create_height.saturating_add(100) {
            return Err(AcceptError::ImmatureCoinbase);
        }
    }
    Ok(())
}

#[doc(hidden)]
pub fn tx_has_witness(tx: &Transaction) -> bool {
    tx.input.iter().any(|i| !i.witness.is_empty())
}

/// Full BIP16 + BIP141 sigop cost (Core ATMP `GetTransactionSigOpCost`; P2SH
/// and witness flags match `STANDARD_SCRIPT_VERIFY_FLAGS`). Rejects a cost
/// that does not fit the configured template reserve.
#[doc(hidden)]
pub fn block_fit_sigop_cost(
    tx: &Transaction,
    prevouts: &[TxOut],
    reserved_sigops: u64,
) -> Result<u64, AcceptError> {
    let spks: Vec<&[u8]> = prevouts
        .iter()
        .map(|o| o.script_pubkey.as_bytes())
        .collect();
    let cost = rbitcoin_consensus::tx_sigop_cost(tx, &spks, true, true);
    if reserved_sigops.saturating_add(cost) > MAX_BLOCK_SIGOPS_COST {
        return Err(AcceptError::TooManySigops { cost });
    }
    Ok(cost)
}

/// Fee of a tx whose outputs already passed Core `CheckTransaction`, so their
/// sum is at most `MAX_MONEY`.
#[doc(hidden)]
pub fn checked_fee_sat(tx: &Transaction, input_value: u64) -> Result<u64, AcceptError> {
    let output_value = tx
        .output
        .iter()
        .fold(0u64, |sum, o| sum.saturating_add(o.value.to_sat()));
    input_value
        .checked_sub(output_value)
        .ok_or(AcceptError::Policy("negative fee"))
}

/// Fee and sigop-adjusted weight of `tx` over resolved `prevouts`; `None`
/// if outputs exceed inputs.
#[doc(hidden)]
pub fn fee_and_adjusted_weight(
    tx: &Transaction,
    prevouts: &[TxOut],
    bytes_per_sigop: u64,
) -> Option<(u64, u64)> {
    let inn = prevouts
        .iter()
        .fold(0u64, |a, o| a.saturating_add(o.value.to_sat()));
    let out = tx
        .output
        .iter()
        .fold(0u64, |a, o| a.saturating_add(o.value.to_sat()));
    let fee = inn.checked_sub(out)?;
    let spks: Vec<&[u8]> = prevouts
        .iter()
        .map(|o| o.script_pubkey.as_bytes())
        .collect();
    let sigops = rbitcoin_consensus::tx_sigop_cost(tx, &spks, true, true);
    Some((
        fee,
        sigops_adjusted_weight(tx.weight().to_wu(), sigops, bytes_per_sigop),
    ))
}

/// `txn-already-known`: the active chain holds this txid, its outputs spent
/// or not. Only a tx the chain does not hold reads
/// [`ChainPrevout::Unknown`], so output 0 answers for all of them. Asked
/// only once an input is spent on chain, so an orphan costs no read.
fn chain_holds_tx(txid: Txid, utxos: &impl UtxoProvider) -> bool {
    !matches!(
        utxos.chain_prevout(&OutPoint::new(txid, 0)),
        ChainPrevout::Unknown
    )
}

#[doc(hidden)]
pub fn first_missing_outpoint(
    tx: &Transaction,
    missing: &BTreeSet<Txid>,
    extra: impl Fn(&OutPoint) -> bool,
) -> Option<OutPoint> {
    tx.input
        .iter()
        .map(|inp| inp.previous_output)
        .find(|op| missing.contains(&op.txid) && extra(op))
}

/// Run consensus script verification for every input (mempool / tip height assumed
/// post-all-softforks: BIP16/65/66/112 active).
///
/// Always uses the shared `rbtc-scripts` detached path (same family as IBD
/// confirm) so the caller stack — peer session or tokio — never runs the
/// interpreter.
#[doc(hidden)]
pub fn verify_tx_scripts(
    tx: &Transaction,
    prevouts: &[TxOut],
    rules: rbitcoin_consensus::TxRules,
) -> Result<(), AcceptError> {
    if prevouts.len() != tx.input.len() {
        return Err(AcceptError::Script("prevout count mismatch".into()));
    }
    rbitcoin_consensus::verify_tx_scripts_rules(prevouts.to_vec(), tx.clone(), rules)
        .map_err(|e| AcceptError::script(tx, prevouts, &e))
}

/// Core `MAX_REPLACEMENT_CANDIDATES`: the most distinct clusters one
/// replacement may conflict with.
pub const MAX_REPLACEMENT_CANDIDATES: usize = 100;

/// Source for an incoming transaction's `prioritisetransaction` delta.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncomingDelta {
    /// Read from the caller's priority-map snapshot at prepare and again at final check.
    FromSnapshot,
    /// Caller-supplied fixed delta (e.g. `0` on reorg re-admit).
    Fixed(i64),
}

impl IncomingDelta {
    fn resolve(self, txid: Txid, deltas: &std::collections::HashMap<Txid, i64>) -> i64 {
        match self {
            Self::FromSnapshot => deltas.get(&txid).copied().unwrap_or(0),
            Self::Fixed(d) => d,
        }
    }
}

/// Knobs for [`ActiveMempool::prepare_admit`]. One argument so the admit
/// helper stays within the argument cap.
#[doc(hidden)]
pub struct PrepareOpts {
    pub fee_delta: i64,
    pub report_orphans: bool,
    pub min_relay: Option<u64>,
    pub waive: bool,
    /// Carried into [`PreparedAdmit::sibling_eviction`]; the replacement
    /// and cluster checks in prepare use it.
    pub sibling_eviction: SiblingEviction,
    /// Earlier members of a multi-tx staging walk (dry-run or real batch).
    pub tested: Option<Arc<TestedMembers>>,
    /// Whether this admit may replace conflicting live transactions.
    /// `false` for `testmempoolaccept` dry runs; `true` for real admits.
    pub allow_replacement: bool,
}

/// Snapshot of a conflict unlinked during a batch commit so the caller can
/// restore it synchronously under the same write lock if a later member fails
/// or the batch trim drops a member.
#[doc(hidden)]
#[derive(Clone)]
pub struct UnlinkedVictim {
    pub txid: Txid,
    wtxid: Wtxid,
    body: Arc<Transaction>,
    fee_sat: u64,
    weight: u64,
    sigop_cost: u64,
    accept_secs: u64,
    aux: Vec<VinAux>,
    height: u32,
    checked: Option<rbitcoin_consensus::TxRules>,
    trust_kept: bool,
    parents: BTreeSet<Txid>,
}

/// Result of accept prepare (resolve + policy + structural), before script verify.
///
/// Script runs outside the mempool exclusive lock; [`ActiveMempool::commit_after_script`]
/// re-checks and durable-commits.
#[derive(Debug, Clone)]
pub struct PreparedAdmit {
    pub txid: Txid,
    pub wtxid: Wtxid,
    pub fee_sat: u64,
    /// `prioritisetransaction` delta applied at prepare (min-relay / RBF).
    pub fee_delta: i64,
    incoming_delta: IncomingDelta,
    pub weight: u64,
    /// Full BIP16 + BIP141 sigop cost (Core ATMP `GetTransactionSigOpCost`).
    pub sigop_cost: u64,
    pub prevouts: Vec<TxOut>,
    pub chain_coins: Vec<Option<Coin>>,
    pub utxo_us: u64,
    /// Accept time to persist instead of now. Set when a failed replacement
    /// puts an already-admitted conflict back, so it keeps its own time.
    pub keep_accept_secs: Option<u64>,
    /// Set when a failed replacement puts an already-admitted conflict back.
    /// The weight trim after its insert spares it when its chunk is the
    /// worst, so a conflict removed for a replacement that did not stay is
    /// not lost to admissions that ran while it was out (#1923). A new
    /// admit leaves this off and is trimmed unprotected, as in Core.
    pub restoring: bool,
    /// Warn-and-apply script faults. Logged only after [`ActiveMempool::finish_commit`]
    /// inserts the tx. Empty on the flag-off path.
    pub trust_warn: Option<Vec<String>>,
    /// Warn-and-apply structural fault (finality, BIP68, or maturity) from the
    /// latest tip check. Cleared or replaced by [`Self::recheck_structural`].
    trust_structural: Option<String>,
    /// This tx was already marked and is being put back. The new slot keeps
    /// the byte even when this admit itself does not warn.
    pub keep_mark: bool,
    /// Trusted-session flag captured at prepare for [`Self::recheck_structural`].
    waive: bool,
    /// Caller's relay-floor override from [`PrepareOpts::min_relay`].
    min_relay: Option<u64>,
    /// Whether a second child of a version-3 parent may evict the first
    /// (BIP 431 sibling eviction). Off unless the admit turns it on.
    pub sibling_eviction: SiblingEviction,
    /// From [`PrepareOpts::tested`]. The plan after script sees them too.
    pub tested: Option<Arc<TestedMembers>>,
    /// From [`PrepareOpts::allow_replacement`].
    allow_replacement: bool,
    /// Pool txids that this staged member would replace during staging, so
    /// later staged members in the same batch do not pay RBF for them again.
    /// Commit-time `plan_after_script` recomputes against the live graph.
    #[doc(hidden)]
    pub staged_replaced: BTreeSet<Txid>,
    /// The package this admit belongs to, when it is one member of a package.
    /// [`ActiveMempool::plan_after_script`] refuses any conflict set that
    /// would replace or evict a member in it.
    package: Option<Arc<PackageMembers>>,
    /// Tip height of the latest structural check. The commit stores it on
    /// the graph entry, so the entry reports the tip its admit checked.
    entry_height: u32,
    /// Rules this admit was prepared and script-verified under. Stored on the
    /// graph entry as its verification evidence at commit.
    pub rules: rbitcoin_consensus::TxRules,
}

impl PreparedAdmit {
    /// Re-run finality, BIP68, and coinbase maturity checks against `tip`
    /// after `chain_coins` have been refreshed.
    pub fn recheck_structural(
        &mut self,
        tx: &Transaction,
        tip: ChainTipCtx,
    ) -> Result<(), AcceptError> {
        self.entry_height = tip.height;
        match check_mempool_structural(tx, &self.chain_coins, tip) {
            Ok(()) => {
                self.trust_structural = None;
                Ok(())
            }
            Err(err) if trust_keeps_structural(self.waive, &err) => {
                self.trust_structural = Some(err.mempool_reject_reason());
                Ok(())
            }
            Err(err) => Err(err),
        }
    }
}

/// The members of a multi-tx `testmempoolaccept` dry run or an atomic
/// pair/package staging walk so far that passed every check before scripts.
/// A later member spends their outputs as unconfirmed parents and ignores
/// pool conflicts they already replace during staging; commit-time planning
/// always re-runs against the live graph with `tested = None`.
///
/// The admit leaves the cluster limit to the check after the walk, which
/// bounds each cluster these members make with the pool.
#[derive(Debug, Clone, Default)]
pub struct TestedMembers {
    members: BTreeMap<Txid, TestedMember>,
    replaced: BTreeSet<Txid>,
    independent_commits: bool,
}

#[derive(Debug, Clone)]
struct TestedMember {
    tx: Arc<Transaction>,
    parents: BTreeSet<Txid>,
}

static NO_TESTED: TestedMembers = TestedMembers {
    members: BTreeMap::new(),
    replaced: BTreeSet::new(),
    independent_commits: false,
};

impl TestedMembers {
    /// Create a staging tracker whose earlier members commit independently
    /// (such as `submitpackage` pass 1), so a later member spending an
    /// already-replaced pool parent fails with `MissingPrevout` rather than
    /// `bad-txns-spends-conflicting-tx`.
    pub fn for_independent_commits() -> Self {
        Self {
            independent_commits: true,
            ..Self::default()
        }
    }

    fn of(tested: &Option<Arc<TestedMembers>>) -> &TestedMembers {
        tested.as_deref().unwrap_or(&NO_TESTED)
    }

    /// Add a member that passed, for the members after it.
    pub fn push(&mut self, tx: Arc<Transaction>) {
        let txid = tx.compute_txid();
        let parents: BTreeSet<Txid> = tx
            .input
            .iter()
            .map(|i| i.previous_output.txid)
            .filter(|p| self.members.contains_key(p))
            .collect();
        self.members.insert(txid, TestedMember { tx, parents });
    }

    /// Record pool txids that an earlier staged member replaces, so later
    /// staged members do not pay RBF for conflicts already removed.
    pub fn note_replaced(&mut self, ids: impl IntoIterator<Item = Txid>) {
        self.replaced.extend(ids);
    }

    /// Filter `scan` against pool txids replaced by earlier staged members:
    /// fail if `scan` spends an already-replaced pool parent, otherwise drop
    /// those replaced txids from `scan.direct_conflicts`.
    ///
    /// - Inside package evaluation (`in_package`): `PackageConflict`.
    /// - Independent-commit staging (`self.independent_commits`, e.g.
    ///   `submitpackage` pass 1): `MissingPrevout(op)`, because the parent
    ///   no longer exists once the earlier member commits (Core
    ///   `bad-txns-inputs-missingorspent`).
    /// - Atomic pair staging (`!in_package && !self.independent_commits`):
    ///   `Policy("bad-txns-spends-conflicting-tx")`, so pair failure
    ///   recording drops the bad child and tries the peer's next candidate.
    fn filter_scan(
        &self,
        tx: &Transaction,
        scan: &mut ConflictScan,
        in_package: bool,
    ) -> Result<(), AcceptError> {
        if self.replaced.is_empty() {
            return Ok(());
        }
        if let Some(op) = tx
            .input
            .iter()
            .map(|i| i.previous_output)
            .find(|op| self.replaced.contains(&op.txid) && scan.parent_txids.contains(&op.txid))
        {
            return Err(if in_package {
                AcceptError::PackageConflict
            } else if self.independent_commits {
                AcceptError::MissingPrevout(op)
            } else {
                AcceptError::Policy("bad-txns-spends-conflicting-tx")
            });
        }
        scan.direct_conflicts
            .retain(|id| !self.replaced.contains(id));
        Ok(())
    }

    fn contains(&self, txid: &Txid) -> bool {
        self.members.contains_key(txid)
    }

    /// Some member spends an output of `parent`, a pool tx or a member.
    fn has_child(&self, parent: &Txid) -> bool {
        self.members
            .values()
            .any(|m| m.tx.input.iter().any(|i| i.previous_output.txid == *parent))
    }

    /// Member `txid` spends another member or a pool tx.
    fn spends_unconfirmed(&self, txid: &Txid, graph: &TxGraph) -> bool {
        self.members.get(txid).is_some_and(|m| {
            !m.parents.is_empty()
                || m.tx
                    .input
                    .iter()
                    .any(|i| graph.contains(&i.previous_output.txid))
        })
    }

    fn body(&self, txid: &Txid) -> Option<&Transaction> {
        self.members.get(txid).map(|m| m.tx.as_ref())
    }

    /// Output `op` of a tested member, or `None` when no member created it.
    fn output(&self, op: &OutPoint) -> Result<Option<TxOut>, AcceptError> {
        let Some(m) = self.members.get(&op.txid) else {
            return Ok(None);
        };
        match m.tx.output.get(op.vout as usize) {
            Some(out) => Ok(Some(out.clone())),
            None => Err(AcceptError::MissingPrevout(*op)),
        }
    }
}

/// BIP 431 sibling eviction for one admit. Core allows it only for a tx
/// judged alone (`SingleAccept`, and `SingleInPackageAccept`: each member's
/// own pass inside `AcceptPackage`), never for the package-feerate remainder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SiblingEviction {
    /// 1p1c pairs, put-backs, reorg re-adds, multi-tx `testmempoolaccept`.
    Off,
    /// A single accept, or a one-tx package: it already met its own fee floor.
    On,
    /// A member of a multi-tx package, admitted at the package feerate. It
    /// evicts only when it pays its own floor, which is when Core's per-tx
    /// pass would have admitted it. Otherwise it is the remainder, and a
    /// second child is `TRUC-violation`.
    IfPaysFloor,
}

impl SiblingEviction {
    /// For each member of a package of `len` txs.
    pub fn for_package(len: usize) -> Self {
        if len > 1 {
            SiblingEviction::IfPaysFloor
        } else {
            SiblingEviction::On
        }
    }
}

struct AdmitInputs {
    prevouts: Vec<TxOut>,
    chain_coins: Vec<Option<Coin>>,
    input_value: u64,
    utxo_us: u64,
}

/// Graph spend edges for one tx (conflicts + mempool parents).
#[doc(hidden)]
pub struct ConflictScan {
    pub direct_conflicts: BTreeSet<Txid>,
    pub parent_txids: BTreeSet<Txid>,
    /// Parents that are [`TestedMembers`].
    pub tested_parents: BTreeSet<Txid>,
}

/// What to do with orphans of a conflict that was just put back.
#[derive(Clone, Copy)]
#[doc(hidden)]
pub enum RestoreOrphans {
    /// No walk is running. Start one for each restored tx.
    Promote,
    /// A walk is already running. Hand the restored txids back to it.
    Defer,
}

#[doc(hidden)]
pub struct IngestedLive {
    pub graph: TxGraph,
    pub bodies: std::collections::HashMap<Txid, Arc<Transaction>>,
    pub vin_aux: std::collections::HashMap<Txid, Vec<VinAux>>,
    /// `(txid, wtxid, accept_secs)` per loaded record.
    pub accept_secs: Vec<(Txid, Wtxid, u64)>,
    /// Txids whose slot trust byte was set.
    pub trust_kept: HashSet<Txid>,
}

/// An accept that compacts the pool first holds the pool write lock for the
/// whole compaction, and reads wait on it. One this slow logs at info
/// ([`slow_accept_compact_line`]).
#[doc(hidden)]
pub const SLOW_ACCEPT_COMPACT_LOG: std::time::Duration = std::time::Duration::from_secs(3);

/// The info line for a compaction an accept ran, `None` under
/// [`SLOW_ACCEPT_COMPACT_LOG`]. `live` is the pool size after it, `rebuilt`
/// whether it fell back to reloading the graph from disk.
#[doc(hidden)]
pub fn slow_accept_compact_line(wall_ns: u64, live: usize, rebuilt: bool) -> Option<String> {
    if wall_ns < SLOW_ACCEPT_COMPACT_LOG.as_nanos() as u64 {
        return None;
    }
    Some(format!(
        "mempool: slow compact on accept ms={} live={live} rebuilt={rebuilt}",
        wall_ns / 1_000_000
    ))
}

/// Compactions a pool ran since open, and their summed wall time.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct CompactStats {
    /// Calls to [`ActiveMempool::compact`], including failed ones.
    pub runs: u64,
    /// Runs that reloaded the graph from disk instead of renumbering its
    /// slots: the store compaction failed, or its live rows were not the
    /// graph's entries.
    pub rebuilds: u64,
    /// Wall time of those calls, in nanoseconds.
    pub wall_ns: u64,
}

/// Mempool with RAM TxGraph layered on durable store.
pub struct ActiveMempool {
    pub store: Mempool,
    pub graph: TxGraph,
    /// Cached tx bodies for graph rebuild / remove (live set only).
    pub bodies: std::collections::HashMap<Txid, Arc<Transaction>>,
    /// Per-vin aux from the packed sidecar (SH / purge). Missing only if a
    /// leftover record omitted it.
    pub vin_aux: std::collections::HashMap<Txid, Vec<VinAux>>,
    /// Evict worst chunks when live weight exceeds this.
    pub max_weight: u64,
    /// Side pool of txs waiting on missing parents (weight budget).
    pub orphanage: Orphanage,
    /// Stage µs for the most recent top-level [`Self::accept_tx`] / package member
    /// (includes nested orphan promote for that accept). Sampled by MempoolHub.
    pub last_accept_stages: AcceptStageUs,
    /// Core `-minrelaytxfee` in sat/kvB (default Libre 100).
    pub min_relay_sat_kvb: u64,
    /// Highest evicted chunk feerate (sat/kvB). Decays toward min relay when not full.
    pub rolling_min_sat_kvb: u64,
    /// Unix ms when `rolling_min_sat_kvb` was last raised or decayed.
    pub rolling_updated_ms: u64,
    /// Txids recently rejected as invalid (not policy-reconsiderable).
    pub recent_invalid: HashSet<Txid>,
    /// Recent rejected or removed txs for BIP152 compact block fill.
    pub extra_compact: VecDeque<(Txid, Transaction)>,
    /// Sum of each body's BIP144 length (`Transaction::total_size`).
    pub extra_compact_bytes: usize,
    /// Ids removed by the latest `finish_commit` when that commit returns
    /// `Err` (the success path carries them on [`AcceptResult::evicted`]).
    pub last_evicted: Vec<Txid>,
    /// See [`Self::begin_reorg`].
    reorg_open: bool,
    /// Bodies removed for replacement when `finish_commit` later returns
    /// `Err`. Success moves them onto [`AcceptResult::replaced_txs`].
    pub undone_replacements: Vec<Transaction>,
    /// Accept times of `undone_replacements`, read before their slots died.
    pub undone_accept_secs: std::collections::HashMap<Txid, u64>,
    /// Entry heights of replaced txs a failed commit or a rollback is
    /// putting back. The restore's commit takes it instead of its checked
    /// tip. A restore that fails drops it.
    pub kept_heights: std::collections::HashMap<Txid, u32>,
    /// `setmocktime` seconds, shared with the hub's clock (0 = wall).
    pub node_clock: Arc<AtomicU64>,
    /// Accept times of the records loaded at open, until the hub takes them.
    pub loaded_accept: Vec<(Txid, Wtxid, u64)>,
    /// Txids a trusted-session admit warned on. Eviction and restore read this.
    /// A flag-off open removes those transactions and their descendants. A
    /// removal that does not finish leaves the mark.
    pub trust_kept: HashSet<Txid>,
    /// Rules admission and recheck apply, set from the chain's parameters.
    rules: rbitcoin_consensus::TxRules,
    sequence: PoolSequence,
    compact_stats: CompactStats,
}

impl ActiveMempool {
    /// Core's `mempool_sequence`: the value the next add or removal takes.
    pub fn mempool_sequence(&self) -> u64 {
        self.sequence.next()
    }

    /// The committed removals still held, oldest first.
    pub fn removed_rows(&self) -> RemovedRows {
        self.sequence.removed_rows()
    }

    /// Share the hub's mock clock so stamped accept times follow `setmocktime`.
    pub fn set_node_clock(&mut self, clock: Arc<AtomicU64>) {
        self.node_clock = clock;
    }

    #[doc(hidden)]
    pub fn node_now_secs(&self) -> u64 {
        match self.node_clock.load(Ordering::Relaxed) {
            0 => unix_ms() / 1000,
            mock => mock,
        }
    }

    /// `(txid, wtxid, accept_secs)` of every record loaded at open. Empty
    /// after the first call; the hub indexes them for expiry and RPC.
    pub fn take_loaded_accept_times(&mut self) -> Vec<(Txid, Wtxid, u64)> {
        std::mem::take(&mut self.loaded_accept)
    }

    /// Records loaded at open take the tip height at open, as Core's
    /// `mempool.dat` load does. The store does not keep a height.
    pub fn stamp_loaded_height(&mut self, height: u32) {
        for e in self.graph.entries.values_mut() {
            e.height = height;
        }
    }

    /// Evictions from a commit that returned `Err`. Empty after a success.
    pub fn take_failed_evictions(&mut self) -> Vec<Txid> {
        std::mem::take(&mut self.last_evicted)
    }

    /// Conflicts a failed `finish_commit` already removed. Empty after a success.
    pub fn take_undone_replacements(&mut self) -> Vec<Transaction> {
        self.undone_accept_secs.clear();
        std::mem::take(&mut self.undone_replacements)
    }

    /// Sync queued slot deaths once after a batch commit or rollback.
    pub fn sync_deaths(&mut self) {
        let _ = self.store.sync_deaths();
    }
}

impl ActiveMempool {
    pub fn open_or_create(dir: impl Into<std::path::PathBuf>) -> Result<Self, MempoolError> {
        Self::open_or_create_with_limit(dir, DEFAULT_MAX_MEMPOOL_WEIGHT)
    }

    pub fn open_or_create_with_limit(
        dir: impl Into<std::path::PathBuf>,
        max_weight: u64,
    ) -> Result<Self, MempoolError> {
        Self::open_with_limit_persist(dir, max_weight, true)
    }

    /// Overlay Core `-limitclustercount` / `-limitclustersize`, and drop what
    /// a loaded pool holds over them. Returns every txid dropped.
    pub fn set_cluster_limits(&mut self, count: Option<u32>, size_kvb: Option<u32>) -> Vec<Txid> {
        self.graph.set_cluster_limits(count, size_kvb);
        let over = self.graph.trim_reloaded();
        self.drop_over_limit(over)
    }

    /// Trim the clusters that the txs of a disconnected block joined past the
    /// limits. Runs once, after the whole block. Returns every txid dropped.
    pub fn trim_joined_clusters(&mut self) -> Vec<Txid> {
        let over = self.graph.trim_joined();
        self.drop_over_limit(over)
    }

    fn drop_over_limit(&mut self, mut over: Vec<Txid>) -> Vec<Txid> {
        if over.is_empty() {
            return over;
        }
        let size_limit = Removal::Committed(RemovalReason::SizeLimit);
        if let Err(e) = self.remove_live_txids(&over, size_limit) {
            rbitcoin_log::warn!("mempool: cluster trim stopped: {e}");
        }
        over.retain(|t| !self.graph.contains(t));
        over
    }

    /// On a chain that enforces BIP 54, refuse what no block there can hold:
    /// a transaction of 64 bytes without its witness (`txn-size-64`), and one
    /// whose inputs carry more than 2,500 signature operations
    /// (`bad-txns-legacy-sigops`). Off, both are ordinary admits.
    pub fn set_enforce_bip54(&mut self, enforce_bip54: bool) {
        self.rules.bip54 = enforce_bip54;
    }

    /// Rules this pool currently applies.
    pub fn rules(&self) -> rbitcoin_consensus::TxRules {
        self.rules
    }

    /// Replace the pool's rules. Existing entries keep the evidence they were
    /// verified with; stale evidence is excluded from templates and connect
    /// skip until the recheck marks or drops it.
    pub fn set_rules(&mut self, rules: rbitcoin_consensus::TxRules) {
        self.rules = rules;
    }

    /// Overlay Core `-bytespersigop` (`0` disables sigop-adjusted size).
    pub fn set_bytes_per_sigop(&mut self, bytes_per_sigop: u64) {
        self.graph.set_bytes_per_sigop(bytes_per_sigop);
    }

    /// Set the sigop reserve shared by admission and [`Self::template_budget`].
    pub fn set_block_reserved_sigops(&mut self, reserved_sigops: u64) {
        self.graph.set_block_reserved_sigops(reserved_sigops);
    }

    /// Overlay Core `-minrelaytxfee` (sat/kvB). `0` admits any non-negative fee.
    ///
    /// The rolling floor starts equal to the configured minimum. Lowering
    /// that minimum drops the seed. A floor already raised by eviction stays.
    pub fn set_min_relay_sat_kvb(&mut self, sat_kvb: u64) {
        if self.rolling_min_sat_kvb <= self.min_relay_sat_kvb {
            self.rolling_min_sat_kvb = sat_kvb;
        }
        self.min_relay_sat_kvb = sat_kvb;
    }

    pub fn min_relay_sat_kvb(&self) -> u64 {
        self.min_relay_sat_kvb
    }

    /// `persist=false` abandons any on-disk live set (Core `-persistmempool=0`).
    ///
    /// Bad magic, an unknown schema, or an in-range payload that does not
    /// decode is moved aside and the open retries empty. IO errors propagate.
    pub fn open_with_limit_persist(
        dir: impl Into<std::path::PathBuf>,
        max_weight: u64,
        persist: bool,
    ) -> Result<Self, MempoolError> {
        let dir = dir.into();
        match Self::open_loaded(&dir, max_weight, persist) {
            Ok(mp) => Ok(mp),
            Err(e) if Self::unreadable_sidecar(&e) => {
                let aside = crate::store::quarantine_sidecar(&dir)?;
                rbitcoin_log::warn!(
                    "mempool: unreadable sidecar ({e}); moved to {} and starting empty",
                    aside.display()
                );
                Self::open_loaded(&dir, max_weight, persist)
            }
            Err(e) => Err(e),
        }
    }

    #[doc(hidden)]
    pub fn unreadable_sidecar(err: &MempoolError) -> bool {
        matches!(
            err,
            MempoolError::BadMagic | MempoolError::BadSchema(_) | MempoolError::Corrupt(_)
        )
    }

    #[doc(hidden)]
    pub fn open_loaded(
        dir: &std::path::Path,
        max_weight: u64,
        persist: bool,
    ) -> Result<Self, MempoolError> {
        let mut store = Mempool::open_or_create(dir)?;
        if !persist {
            store.abandon_live()?;
        }
        let loaded = store.load_live_txs()?;
        let ingested = Self::ingest_loaded(loaded, |_, _| (0, 0, None), TxGraph::new());
        store.set_live_count(ingested.graph.len() as u32);
        Ok(Self {
            store,
            graph: ingested.graph,
            bodies: ingested.bodies,
            vin_aux: ingested.vin_aux,
            max_weight,
            orphanage: Orphanage::new(),
            last_accept_stages: AcceptStageUs::default(),
            min_relay_sat_kvb: rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB,
            rolling_min_sat_kvb: rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB,
            rolling_updated_ms: unix_ms(),
            recent_invalid: HashSet::new(),
            extra_compact: VecDeque::new(),
            extra_compact_bytes: 0,
            last_evicted: Vec::new(),
            reorg_open: false,
            undone_replacements: Vec::new(),
            undone_accept_secs: std::collections::HashMap::new(),
            kept_heights: std::collections::HashMap::new(),
            node_clock: Arc::new(AtomicU64::new(0)),
            loaded_accept: ingested.accept_secs,
            trust_kept: ingested.trust_kept,
            rules: rbitcoin_consensus::TxRules::unconfirmed(true, false),
            sequence: PoolSequence::default(),
            compact_stats: CompactStats::default(),
        })
    }

    /// Drop every LIVE trust slot and its descendants. A flag-off open uses
    /// this so a warned body is not an ordinary pool transaction.
    ///
    /// A slot or a descendant that is still in the graph stays marked, and
    /// this returns an error before any trust byte is cleared and before
    /// deaths are synced. A dead slot is not reloaded, so its trust byte can
    /// stay.
    pub fn discard_trust_marks(&mut self) -> Result<(), MempoolError> {
        let marked = self.live_trust_slots();
        let mut removed = false;
        for (slot, txid) in marked {
            let in_graph = self.graph.get(&txid).is_some_and(|e| e.slot == slot);
            if in_graph {
                self.unlink_marked_tree(&txid)?;
            } else {
                self.store.mark_slot_dead(slot)?;
            }
            removed = true;
        }
        if self.live_trust_slots().is_empty() {
            self.trust_kept.clear();
            if removed {
                self.store.sync_deaths()?;
            }
            return Ok(());
        }
        Err(MempoolError::Corrupt("marked tx still live"))
    }

    /// Unlink descendants, then `txid`. The root stays when a descendant stays.
    fn unlink_marked_tree(&mut self, txid: &Txid) -> Result<(), MempoolError> {
        let mut seen = BTreeSet::new();
        self.unlink_marked_from(txid, &mut seen)
    }

    fn unlink_marked_from(
        &mut self,
        txid: &Txid,
        seen: &mut BTreeSet<Txid>,
    ) -> Result<(), MempoolError> {
        if !seen.insert(*txid) {
            return Ok(());
        }
        let children: Vec<Txid> = self
            .graph
            .get(txid)
            .map(|e| e.children.iter().copied().collect())
            .unwrap_or_default();
        for child in children {
            self.unlink_marked_from(&child, seen)?;
        }
        if !self.graph.contains(txid) {
            return Ok(());
        }
        if self.unlink_txid(txid, Removal::Undo).is_err() {
            return Err(MempoolError::Corrupt("marked tx still live"));
        }
        Ok(())
    }

    /// LIVE slots whose trust byte is set, in slot order.
    fn live_trust_slots(&self) -> Vec<(u32, Txid)> {
        use crate::store::{SLOTS_HEADER, SLOT_LIVE, SLOT_REC};
        use bitcoin::hashes::Hash;

        let mut out = Vec::new();
        for slot in 0..self.store.slot_cap {
            let off = SLOTS_HEADER + (slot as usize) * SLOT_REC;
            if self.store.slots[off] != SLOT_LIVE || self.store.slots[off + 1] == 0 {
                continue;
            }
            let rec = crate::store::slot_rec(&self.store.slots, off);
            let txid = Txid::from_byte_array(bytes!(rec, 16, 32));
            out.push((slot, txid));
        }
        out
    }

    pub fn live_count(&self) -> usize {
        self.graph.len()
    }

    /// One more standard tx may not fit.
    fn near_full(&self) -> bool {
        self.graph
            .total_weight()
            .saturating_add(policy::MAX_STANDARD_TX_WEIGHT)
            > self.max_weight
    }

    pub fn mempool_min_fee_sat_kvb(&self) -> u64 {
        relay_floor(
            self.min_relay_sat_kvb,
            self.rolling_min_sat_kvb,
            self.rolling_updated_ms,
            unix_ms(),
            self.near_full(),
        )
    }

    /// Keep the decay the rolling floor has reached while the pool has room.
    /// A near-full pool stops the decay, so without this the insert that
    /// fills it would bring an old eviction rate back in full. A started
    /// half-life goes on counting.
    fn keep_floor_decay(&mut self) {
        let elapsed = unix_ms().saturating_sub(self.rolling_updated_ms);
        if self.near_full() || elapsed < ROLLING_FEE_HALFLIFE_MS {
            return;
        }
        self.rolling_min_sat_kvb =
            decayed_relay_floor(self.rolling_min_sat_kvb, self.min_relay_sat_kvb, elapsed);
        self.rolling_updated_ms += elapsed - elapsed % ROLLING_FEE_HALFLIFE_MS;
    }

    #[doc(hidden)]
    pub fn note_evicted_feerate(&mut self, rate_sat_kvb: u64) {
        let now = unix_ms();
        let decayed = decayed_relay_floor(
            self.rolling_min_sat_kvb,
            self.min_relay_sat_kvb,
            now.saturating_sub(self.rolling_updated_ms),
        );
        // One sat/kvB above the evicted chunk so that same-rate tx cannot re-enter.
        let raised = rate_sat_kvb.saturating_add(1);
        let next = decayed.max(raised);
        if rolling_min_bumped(next, self.rolling_min_sat_kvb) {
            rbitcoin_log::info!("mempool: rolling minimum fee bumped");
        }
        self.rolling_min_sat_kvb = next;
        self.rolling_updated_ms = now;
    }

    pub fn generation(&self) -> u64 {
        self.store.generation()
    }

    pub fn flush(&mut self) -> Result<(), MempoolError> {
        self.store.flush()
    }

    /// Best-effort sidecar persist of dirty accepts (no generation bump).
    pub fn persist_if_dirty(&mut self) -> Result<(), MempoolError> {
        self.store.persist_due()
    }

    /// Time-based sidecar persist (5 s). Body `sync_data`, then new LIVE slots, then meta.
    pub fn persist_due(&mut self) -> Result<(), MempoolError> {
        self.store.persist_due()
    }

    /// Compactions since open. A strip or an accept that compacts holds the
    /// pool write lock for that time.
    #[doc(hidden)]
    pub fn compact_stats(&self) -> CompactStats {
        self.compact_stats
    }

    /// Compact durable storage (drop DEAD holes) and point the graph at the
    /// packed slots.
    pub fn compact(&mut self) -> Result<(u32, usize), MempoolError> {
        let started = Instant::now();
        let compacted = self.compact_and_remap();
        self.compact_stats.runs += 1;
        let wall = started.elapsed();
        #[cfg(all(debug_assertions, feature = "testutil"))]
        let wall = wall + self.store.testing_compact_stretch();
        self.compact_stats.wall_ns = self
            .compact_stats
            .wall_ns
            .saturating_add(wall.as_nanos() as u64);
        compacted
    }

    fn compact_and_remap(&mut self) -> Result<(u32, usize), MempoolError> {
        let compacted = self.store.compact();
        // Packing moves rows, it does not change them: the graph keeps every
        // entry, edge and body, and only the slot numbers change.
        let remapped = match &compacted {
            Ok((packed, _)) => self.remap_slots(*packed),
            Err(e) => Err(format!("store compaction failed: {e}")),
        };
        if let Err(reason) = remapped {
            rbitcoin_log::warn!("mempool: compact rebuilds the pool graph from disk: {reason}");
            self.compact_stats.rebuilds += 1;
            let retired = self.rebuild_from_store()?;
            // The installed slot table still holds a retired row LIVE: a
            // compact that reports success has published its death.
            if retired && compacted.is_ok() {
                self.store.sync_deaths()?;
            }
        }
        #[cfg(debug_assertions)]
        self.assert_graph_names_its_slots();
        // A retired duplicate leaves fewer live rows than the store packed.
        compacted.map(|(_, body_len)| (self.store.live_count(), body_len))
    }

    /// Give each graph entry the slot its row packed into. The store packed
    /// its `packed` live rows into slots `0..packed`. `Err` names how those
    /// rows differ from the graph; nothing changed then.
    fn remap_slots(&mut self, packed: u32) -> Result<(), String> {
        let rows = self.store.live_rows(packed);
        if rows.len() != self.graph.len() {
            return Err(format!(
                "{} live rows, {} graph entries",
                rows.len(),
                self.graph.len()
            ));
        }
        let mut seen = HashSet::with_capacity(rows.len());
        for row in &rows {
            if !self.graph.contains(&row.txid) {
                return Err(format!("live row {} is not in the graph", row.txid));
            }
            if !seen.insert(row.txid) {
                return Err(format!("two live rows hold {}", row.txid));
            }
        }
        for row in &rows {
            #[cfg(all(debug_assertions, feature = "testutil"))]
            self.store.testing_remap_interrupt(row.slot, rows.len());
            self.graph.set_slot(&row.txid, row.slot);
            if row.trust_kept {
                self.trust_kept.insert(row.txid);
            }
        }
        Ok(())
    }

    /// Reload the graph from the store's live rows. A store compaction that
    /// failed after it adopted its packed images leaves those slots, an
    /// earlier failure the unchanged ones; either way the old graph names
    /// rows the store no longer has where it thinks. `true` when it retired
    /// a row; the death is queued, not yet on disk.
    fn rebuild_from_store(&mut self) -> Result<bool, MempoolError> {
        let mut loaded = self.store.load_live_txs()?;
        // Of two LIVE rows for one txid the later one loads. Put marked rows
        // last (a stable sort) so a marked row survives the retirement below
        // and the trust mark stays on disk.
        loaded.sort_by_key(|l| l.trust_kept);
        let live = loaded.len() as u32;
        let rows: Vec<(u32, Txid)> = loaded.iter().map(|l| (l.slot, l.packed.txid)).collect();
        // The same entries in new slots: each keeps the sequence its insert
        // took, its height, and the rules it was verified against. A duplicate
        // txid with another witness supplies no evidence for this row.
        let kept = |txid: &Txid, wtxid: &Wtxid| {
            self.graph
                .get(txid)
                .filter(|e| e.wtxid == *wtxid)
                .map_or((0, 0, None), |e| (e.seq, e.height, e.checked))
        };
        let mut ingested = Self::ingest_loaded(loaded, kept, self.graph.empty_like());
        // A rollback puts a dead victim's mark back, then restores victims one
        // at a time. A compact between two restores cannot see that DEAD slot,
        // so keep the pending marks beside the ones rebuilt from LIVE rows.
        ingested.trust_kept.extend(self.trust_kept.iter().copied());
        self.graph = ingested.graph;
        self.bodies = ingested.bodies;
        self.vin_aux = ingested.vin_aux;
        self.trust_kept = ingested.trust_kept;
        self.store.set_live_count(live);
        // Two LIVE rows for one txid load as one entry. A removal marks only
        // the entry's slot DEAD, so the other row would reload the tx at the
        // next open: retire it now.
        let mut retired = false;
        for (slot, txid) in rows {
            if self.graph.get(&txid).is_some_and(|e| e.slot != slot) {
                self.store.mark_slot_dead(slot)?;
                retired = true;
            }
        }
        Ok(retired)
    }

    /// Every graph entry's slot is a LIVE row naming that entry, and the
    /// store counts as many live rows as the graph holds. A removal marks
    /// `entry.slot` DEAD, so a wrong slot kills another transaction on disk.
    #[cfg(debug_assertions)]
    fn assert_graph_names_its_slots(&self) {
        for (txid, e) in self.graph.iter() {
            assert_eq!(
                self.store.live_txid_at(e.slot),
                Some(*txid),
                "graph entry names slot {}",
                e.slot
            );
        }
        assert_eq!(self.store.live_count() as usize, self.graph.len());
    }

    #[doc(hidden)]
    /// `kept` gives each entry the sequence its insert took and its height:
    /// 0 at open, the live entry's own across a compact. `graph` is empty and
    /// already carries the cluster limits and sigop knobs the index ranks on.
    pub fn ingest_loaded(
        loaded: Vec<crate::store::LiveTx>,
        kept: impl Fn(&Txid, &Wtxid) -> (u64, u32, Option<rbitcoin_consensus::TxRules>),
        mut graph: TxGraph,
    ) -> IngestedLive {
        let mut bodies = std::collections::HashMap::new();
        let mut vin_aux = std::collections::HashMap::new();
        let mut items = Vec::with_capacity(loaded.len());
        let mut accept_secs = Vec::with_capacity(loaded.len());
        let mut trust_kept = HashSet::new();
        for live in loaded {
            let p = live.packed;
            if live.trust_kept {
                trust_kept.insert(p.txid);
            }
            accept_secs.push((p.txid, p.wtxid, p.accept_secs));
            let (seq, height, checked) = kept(&p.txid, &p.wtxid);
            let tx = Arc::new(p.tx);
            let entry = TxEntry {
                txid: p.txid,
                wtxid: p.wtxid,
                fee_sat: p.fee_sat,
                weight: p.weight,
                // Migrated from schema ≤ 2: unknown until
                // [`ActiveMempool::recompute_missing_sigops`]. MAX never fits a block.
                sigop_cost: p.sigop_cost.unwrap_or(u64::MAX),
                slot: live.slot,
                seq,
                height,
                checked,
                parents: BTreeSet::new(),
                children: BTreeSet::new(),
            };
            vin_aux.insert(p.txid, p.vins);
            bodies.insert(p.txid, Arc::clone(&tx));
            items.push((entry, tx));
        }
        graph.rebuild_from(items);
        IngestedLive {
            graph,
            bodies,
            vin_aux,
            accept_secs,
            trust_kept,
        }
    }

    /// Compact when DEAD slots are a large fraction of capacity, or when dead
    /// payload bytes are a large fraction of the body (file growth bound).
    pub fn maybe_compact(&mut self) -> Result<Option<(u32, usize)>, MempoolError> {
        if self.store.body_compaction_due()? {
            return Ok(Some(self.compact()?));
        }
        let (_free, live, dead) = self.store.slot_stats();
        if dead == 0 {
            return Ok(None);
        }
        let cap = self.store.meta().slot_cap;
        if dead * 4 >= cap || (live > 0 && dead >= live) || (live == 0 && dead > 0) {
            return Ok(Some(self.compact()?));
        }
        Ok(None)
    }

    /// Accept a single transaction under Libre policy + cluster limits.
    ///
    /// RAM graph is source of truth. Packed body is appended in RAM; sidecar
    /// write waits for [`Self::persist_due`] (5 s, body synced before LIVE slots)
    /// or [`Self::flush`]. Crash may lose admits since the last persist.
    /// When prevouts are missing from both mempool and chain UTXO, the tx is
    /// parked in the [`Orphanage`] (weight budget) and
    /// [`AcceptError::Orphaned`] is returned — not a hard peer reject.
    ///
    /// `tip` is the confirmed tip for maturity / `is_final_tx` / BIP68 (next block
    /// height = `tip.height + 1`, BIP113 cutoff = `tip.mtp`).
    pub fn accept_tx(
        &mut self,
        tx: &Transaction,
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
    ) -> Result<AcceptResult, AcceptError> {
        self.last_accept_stages = AcceptStageUs::default();
        match self.accept_tx_with(tx, utxos, tip, 0, true, None, SiblingEviction::On) {
            Ok(r) => {
                self.promote_orphans_of(r.txid, utxos, tip);
                Ok(r)
            }
            Err(AcceptError::Orphaned { missing, .. }) => Err(self.park_orphan(tx, missing)),
            Err(e) => {
                self.restore_undone(utxos, tip);
                self.note_accept_failure(tx, &e);
                Err(e)
            }
        }
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)] // each admit states its own policy
    pub fn accept_tx_with(
        &mut self,
        tx: &Transaction,
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
        fee_delta: i64,
        report_orphans: bool,
        min_relay: Option<u64>,
        sibling_eviction: SiblingEviction,
    ) -> Result<AcceptResult, AcceptError> {
        self.accept_tx_with_package(
            tx,
            utxos,
            tip,
            fee_delta,
            report_orphans,
            min_relay,
            sibling_eviction,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn accept_tx_with_package(
        &mut self,
        tx: &Transaction,
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
        fee_delta: i64,
        report_orphans: bool,
        min_relay: Option<u64>,
        sibling_eviction: SiblingEviction,
        package: Option<Arc<PackageMembers>>,
    ) -> Result<AcceptResult, AcceptError> {
        // Local `accept_tx` stays strict. The session bit is on the hub admit.
        let waive = false;
        let opts = PrepareOpts {
            fee_delta,
            report_orphans,
            min_relay,
            waive,
            sibling_eviction,
            tested: None,
            allow_replacement: true,
        };
        let in_package = package.is_some();
        let mut prep = match package {
            Some(package) => self.prepare_admit_in_package(tx, utxos, tip, opts, package)?,
            None => self.prepare_admit(tx, utxos, tip, opts)?,
        };
        self.last_accept_stages.utxo_us = prep.utxo_us;
        let t_script = Instant::now();
        let script_res = verify_tx_scripts(tx, &prep.prevouts, prep.rules);
        self.last_accept_stages.script_us = self
            .last_accept_stages
            .script_us
            .saturating_add(t_script.elapsed().as_micros() as u64);
        if let Err(e) = script_res {
            match trust_script_reason(waive, &e) {
                Some(reason) => push_trust_warn(&mut prep.trust_warn, reason),
                None => {
                    self.note_accept_failure(tx, &e);
                    return Err(e);
                }
            }
        }
        let body = Arc::new(tx.clone());
        if in_package {
            // The package trims once, after its last member.
            self.commit_after_script_defer_trim(body, prep, &std::collections::HashMap::new())
        } else {
            self.commit_after_script(body, prep)
        }
    }

    #[doc(hidden)]
    pub fn note_conflict_and_parent(
        &self,
        txid: Txid,
        op: OutPoint,
        mut scan: Option<&mut ConflictScan>,
    ) -> Result<Option<Txid>, AcceptError> {
        if let Some(c) = self.graph.conflict_txid(&op) {
            if c != txid {
                if let Some(s) = scan.as_mut() {
                    s.direct_conflicts.insert(c);
                }
            }
        }
        if let Some(creator) = self.graph.creator(&op) {
            if !self.graph.mempool_utxo(&op) {
                if let Some(c) = self.graph.conflict_txid(&op) {
                    if let Some(s) = scan.as_mut() {
                        s.direct_conflicts.insert(c);
                    }
                } else {
                    let parent_tx = self
                        .bodies
                        .get(&creator)
                        .ok_or(AcceptError::Durable("parent body missing".into()))?;
                    if (op.vout as usize) >= parent_tx.output.len() {
                        return Err(AcceptError::MissingPrevout(op));
                    }
                    return Err(AcceptError::Policy("mempool double-spend"));
                }
            }
            if let Some(s) = scan.as_mut() {
                s.parent_txids.insert(creator);
            }
            return Ok(Some(creator));
        }
        Ok(None)
    }

    #[doc(hidden)]
    pub fn scan_conflicts_and_parents(
        &self,
        txid: Txid,
        tx: &Transaction,
        chain_coins: &[Option<Coin>],
        tested: &TestedMembers,
    ) -> Result<ConflictScan, AcceptError> {
        let mut scan = ConflictScan {
            direct_conflicts: BTreeSet::new(),
            parent_txids: BTreeSet::new(),
            tested_parents: BTreeSet::new(),
        };
        for (i, inp) in tx.input.iter().enumerate() {
            let op = inp.previous_output;
            if tested.contains(&op.txid) {
                scan.tested_parents.insert(op.txid);
                continue;
            }
            if let Some(creator) = self.note_conflict_and_parent(txid, op, Some(&mut scan))? {
                if !self.bodies.contains_key(&creator) {
                    return Err(AcceptError::Durable("parent body missing".into()));
                }
            } else if chain_coins.get(i).and_then(|c| c.as_ref()).is_none() {
                return Err(AcceptError::MissingPrevout(op));
            }
        }
        Ok(scan)
    }

    /// Graph peek + UTXO resolve (`&self`: callers may hold a read lock).
    ///
    /// `report_orphans`: missing parents become [`AcceptError::Orphaned`] (caller
    /// may [`Self::park_orphan`]); otherwise [`AcceptError::MissingPrevout`].
    pub fn prepare_admit(
        &self,
        tx: &Transaction,
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
        opts: PrepareOpts,
    ) -> Result<PreparedAdmit, AcceptError> {
        let incoming_delta = IncomingDelta::Fixed(opts.fee_delta);
        self.prepare_admit_with_deltas(
            tx,
            utxos,
            tip,
            opts,
            incoming_delta,
            &std::collections::HashMap::new(),
        )
    }

    fn prepare_admit_in_package(
        &self,
        tx: &Transaction,
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
        opts: PrepareOpts,
        package: Arc<PackageMembers>,
    ) -> Result<PreparedAdmit, AcceptError> {
        let incoming_delta = IncomingDelta::Fixed(opts.fee_delta);
        self.prepare_admit_with_deltas_scoped(
            tx,
            utxos,
            tip,
            opts,
            incoming_delta,
            &std::collections::HashMap::new(),
            Some(package),
        )
    }

    /// [`Self::prepare_admit`] evaluated against a caller-captured priority
    /// snapshot `deltas` so incoming and conflict fees use the same map.
    pub fn prepare_admit_with_deltas(
        &self,
        tx: &Transaction,
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
        opts: PrepareOpts,
        incoming_delta: IncomingDelta,
        deltas: &std::collections::HashMap<Txid, i64>,
    ) -> Result<PreparedAdmit, AcceptError> {
        self.prepare_admit_with_deltas_scoped(tx, utxos, tip, opts, incoming_delta, deltas, None)
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)] // package context joins prepare's existing inputs
    pub fn prepare_admit_with_deltas_scoped(
        &self,
        tx: &Transaction,
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
        opts: PrepareOpts,
        incoming_delta: IncomingDelta,
        deltas: &std::collections::HashMap<Txid, i64>,
        package: Option<Arc<PackageMembers>>,
    ) -> Result<PreparedAdmit, AcceptError> {
        let PrepareOpts {
            fee_delta: _,
            report_orphans,
            min_relay,
            waive,
            sibling_eviction,
            tested,
            allow_replacement,
        } = opts;
        let rules = self.rules;
        check_transaction(tx, waive)?;
        let check_tx = |r: Result<(), rbitcoin_consensus::ConsensusError>| {
            r.map_err(|e| {
                AcceptError::CheckTransaction(rbitcoin_consensus::block_reject_reason(&e))
            })
        };
        if tx.is_coinbase() {
            return Err(AcceptError::Coinbase);
        }
        // A 64-byte tx has one input, so `check_transaction` cannot refuse it
        // first. A coinbase is `coinbase` before its size (Core `PreChecks`).
        if rules.bip54 && rbitcoin_consensus::block::reject_bip54_tx_size(tx.base_size()).is_err() {
            return Err(AcceptError::CheckTransaction("txn-size-64".into()));
        }
        // What needs only the tx and the tip comes before the pool and the
        // coins (Core `PreChecks`).
        let weight = tx.weight().to_wu();
        if let PolicyResult::NonStandard(s) = policy::check_libre_shape(tx, weight) {
            return Err(AcceptError::Policy(s));
        }
        let trust_final = match check_final_at_tip(tx, tip) {
            Ok(()) => None,
            Err(err) => kept_trust_structural(waive, err)?,
        };
        let txid = tx.compute_txid();
        let wtxid = tx.compute_wtxid();
        if let Some(live) = self.graph.get(&txid) {
            if live.wtxid == wtxid {
                return Err(AcceptError::Duplicate(txid));
            }
            // Same txid, different witness (Core testmempoolaccept /
            // mempool_accept_wtxid.py).
            return Err(AcceptError::Policy("txn-same-nonwitness-data-in-mempool"));
        }
        // A package dry run may not replace (Core `m_allow_replacement`). Every
        // input is asked before any resolves, as Core asks before the coins.
        if !allow_replacement
            && tx
                .input
                .iter()
                .any(|i| self.graph.conflict_txid(&i.previous_output).is_some())
        {
            return Err(AcceptError::Policy("bip125-replacement-disallowed"));
        }
        let AdmitInputs {
            prevouts,
            chain_coins,
            input_value,
            utxo_us,
        } =
            self.collect_admit_inputs(tx, txid, utxos, report_orphans, TestedMembers::of(&tested))?;

        // A trusted session keeps one structural fault, and the rest go unasked.
        let trust_structural = match trust_final {
            Some(err) => Some(err),
            None => match check_coin_locks(tx, &chain_coins, tip) {
                Ok(()) => None,
                Err(err) => kept_trust_structural(waive, err)?,
            },
        };

        if rules.bip54 {
            let spks: Vec<&[u8]> = prevouts
                .iter()
                .map(|o| o.script_pubkey.as_bytes())
                .collect();
            check_tx(rbitcoin_consensus::block::reject_bip54_sigops(tx, &spks))?;
        }
        let sigop_cost = block_fit_sigop_cost(tx, &prevouts, self.graph.block_reserved_sigops())?;

        let fee_sat = checked_fee_sat(tx, input_value)?;
        let fee_delta = incoming_delta.resolve(txid, deltas);
        let admit_fee = policy::modified_fee_sat(fee_sat, fee_delta);

        let floor = self.mempool_min_fee_sat_kvb();
        let min_relay_floor = min_relay.unwrap_or(floor);
        // The fee rules on raw weight; the fee floor on sigop-adjusted vsize.
        if let PolicyResult::NonStandard(s) =
            policy::check_libre_fees_at(tx, fee_sat, fee_delta, weight, 0)
        {
            return Err(AcceptError::Policy(s));
        }
        let adj = sigops_adjusted_weight(weight, sigop_cost, self.graph.bytes_per_sigop());
        if !policy::meets_min_relay_fee_at(admit_fee, adj, min_relay_floor) {
            return Err(AcceptError::Policy(if floor > self.min_relay_sat_kvb {
                "mempool min fee"
            } else {
                "min relay fee"
            }));
        }
        let trust_structural = trust_structural
            .as_ref()
            .map(AcceptError::mempool_reject_reason);

        let mut prep = PreparedAdmit {
            txid,
            wtxid,
            fee_sat,
            fee_delta,
            incoming_delta,
            weight,
            sigop_cost,
            prevouts,
            chain_coins,
            utxo_us,
            keep_accept_secs: None,
            restoring: false,
            trust_warn: None,
            trust_structural,
            keep_mark: false,
            waive,
            min_relay,
            sibling_eviction,
            tested,
            allow_replacement,
            staged_replaced: BTreeSet::new(),
            package,
            entry_height: tip.height,
            rules,
        };
        // Core checks the cluster limits in PreChecks and runs
        // `ReplacementChecks` right after it, both before scripts. A
        // replacement that underpays, or a tx that would overfill its
        // cluster, costs no script verification. The commit runs the same
        // plan again under the write lock.
        prep.staged_replaced = self.plan_after_script(tx, &prep, deltas)?.0;
        Ok(prep)
    }

    fn collect_admit_inputs(
        &self,
        tx: &Transaction,
        txid: Txid,
        utxos: &impl UtxoProvider,
        report_orphans: bool,
        tested: &TestedMembers,
    ) -> Result<AdmitInputs, AcceptError> {
        let t_utxo = Instant::now();
        utxos.note_spender(tx);
        let mut prevouts: Vec<TxOut> = Vec::with_capacity(tx.input.len());
        let mut chain_coins: Vec<Option<Coin>> = Vec::with_capacity(tx.input.len());
        let mut missing_parents: BTreeSet<Txid> = BTreeSet::new();
        let mut input_value = 0u64;
        for inp in &tx.input {
            let op = inp.previous_output;
            if let Some(txout) = tested.output(&op)? {
                input_value = input_value.saturating_add(txout.value.to_sat());
                prevouts.push(txout);
                chain_coins.push(None);
                continue;
            }
            let mempool_parent = self.note_conflict_and_parent(txid, op, None)?;
            let (txout, chain_coin) = if let Some(creator) = mempool_parent {
                let parent_tx = self
                    .bodies
                    .get(&creator)
                    .ok_or(AcceptError::Durable("parent body missing".into()))?;
                match parent_tx.output.get(op.vout as usize).cloned() {
                    Some(o) => (o, None),
                    None => return Err(AcceptError::MissingPrevout(op)),
                }
            } else {
                match utxos.chain_prevout(&op) {
                    ChainPrevout::Unspent(coin) => (coin.txout.clone(), Some(coin)),
                    ChainPrevout::KnownUnavailable if chain_holds_tx(txid, utxos) => {
                        return Err(AcceptError::Policy("txn-already-known"));
                    }
                    ChainPrevout::KnownUnavailable => {
                        return Err(AcceptError::MissingPrevout(op));
                    }
                    ChainPrevout::Unknown => {
                        missing_parents.insert(op.txid);
                        continue;
                    }
                }
            };
            input_value = input_value.saturating_add(txout.value.to_sat());
            prevouts.push(txout);
            chain_coins.push(chain_coin);
        }
        let utxo_us = t_utxo.elapsed().as_micros() as u64;
        if !missing_parents.is_empty() {
            return Err(self.missing_parent_error(tx, txid, missing_parents, report_orphans));
        }
        Ok(AdmitInputs {
            prevouts,
            chain_coins,
            input_value,
            utxo_us,
        })
    }

    fn missing_parent_error(
        &self,
        tx: &Transaction,
        txid: Txid,
        missing_parents: BTreeSet<Txid>,
        report_orphans: bool,
    ) -> AcceptError {
        if let Some(op) = first_missing_outpoint(tx, &missing_parents, |op| {
            self.recent_invalid.contains(&op.txid)
        }) {
            return AcceptError::MissingPrevout(op);
        }
        if report_orphans {
            return AcceptError::Orphaned {
                txid,
                missing: missing_parents,
                fresh: true,
            };
        }
        AcceptError::MissingPrevout(
            first_missing_outpoint(tx, &missing_parents, |_| true)
                .expect("missing_parents is built from tx.input"),
        )
    }

    /// Park `tx` waiting on `missing` parent txids (from `prepare_admit`).
    pub fn park_orphan(&mut self, tx: &Transaction, missing: BTreeSet<Txid>) -> AcceptError {
        self.park_orphan_from(tx, missing, None)
    }

    /// Park with a P2P announcer peer id.
    pub fn park_orphan_from(
        &mut self,
        tx: &Transaction,
        missing: BTreeSet<Txid>,
        from: Option<u64>,
    ) -> AcceptError {
        let txid = tx.compute_txid();
        if self.graph.get(&txid).is_some() {
            return AcceptError::Duplicate(txid);
        }
        let wtxid = tx.compute_wtxid();
        if let Some(parked) = self.orphanage.missing_of(&wtxid).cloned() {
            if let Some(peer) = from {
                self.orphanage.add_announcer(&wtxid, peer);
            }
            return AcceptError::Orphaned {
                txid,
                missing: parked,
                fresh: false,
            };
        }
        if missing.is_empty() {
            return AcceptError::MissingPrevout(tx.input[0].previous_output);
        }
        if self
            .orphanage
            .insert_from(tx.clone(), missing.clone(), from)
        {
            AcceptError::Orphaned {
                txid,
                missing,
                fresh: true,
            }
        } else {
            AcceptError::MissingPrevout(tx.input[0].previous_output)
        }
    }

    /// Claim orphans waiting on `parent` for in-place promotion (hub promote
    /// outside the write lock).
    pub fn claim_orphan_children(&mut self, parent: Txid) -> Vec<OrphanSnapshot> {
        self.orphanage
            .claim_children_of(&parent, |t| self.graph.contains(t))
    }

    /// Settle an in-place promotion claim against the live graph.
    pub fn finish_promote_orphan(
        &mut self,
        wtxid: &Wtxid,
        claim: u64,
        outcome: PromoteOutcome,
    ) -> Option<OrphanSnapshot> {
        let graph = &self.graph;
        self.orphanage
            .finish_promote(wtxid, claim, outcome, |t| graph.contains(t))
    }

    /// Core `Find1P1CPackage`: erase `peer`'s orphans of `parent` whose txid
    /// is already in the mempool. Neither can enter.
    pub fn erase_pooled_orphans(&mut self, parent: &Txid, peer: u64) {
        self.orphanage
            .erase_pooled_children(parent, peer, |t| self.graph.contains(t))
    }

    /// Drop orphans that are themselves in `block_txids`.
    pub fn erase_orphans_for_block(&mut self, block_txids: &[Txid]) {
        self.orphanage.erase_for_block(block_txids);
    }

    /// Re-check + RBF + durable insert after scripts verified off-lock.
    ///
    /// Fail closed on race (duplicate, conflict set changed, parent gone).
    /// Chain coins come from `prep` (resolved under read); no UTXO provider.
    ///
    /// `tx` is the body the pool keeps. Build the `Arc` before taking the
    /// write lock so the copy does not run under it.
    pub fn commit_after_script(
        &mut self,
        tx: Arc<Transaction>,
        prep: PreparedAdmit,
    ) -> Result<AcceptResult, AcceptError> {
        self.commit_after_script_with_deltas(tx, prep, &std::collections::HashMap::new())
    }

    /// [`Self::commit_after_script`] evaluated against a caller-captured
    /// priority snapshot `deltas`.
    pub fn commit_after_script_with_deltas(
        &mut self,
        tx: Arc<Transaction>,
        prep: PreparedAdmit,
        deltas: &std::collections::HashMap<Txid, i64>,
    ) -> Result<AcceptResult, AcceptError> {
        self.finish_commit(tx, prep, true, deltas)
    }

    /// Insert without trimming. `reorg_reaccept` trims once after every
    /// disconnected tx is back, so a parent is not dropped before its child.
    pub fn commit_after_script_defer_trim(
        &mut self,
        tx: Arc<Transaction>,
        prep: PreparedAdmit,
        deltas: &std::collections::HashMap<Txid, i64>,
    ) -> Result<AcceptResult, AcceptError> {
        self.finish_commit(tx, prep, false, deltas)
    }

    /// Insert without trimming or syncing deaths, returning snapshots of every
    /// unlinked conflict so an atomic batch caller can either sync once after
    /// `evict_to_budget` or restore them synchronously via [`Self::rollback_batch`].
    pub fn commit_after_script_batch(
        &mut self,
        body: Arc<Transaction>,
        prep: PreparedAdmit,
        deltas: &std::collections::HashMap<Txid, i64>,
    ) -> Result<(AcceptResult, Vec<UnlinkedVictim>), AcceptError> {
        self.finish_commit_inner(body, prep, false, false, deltas)
    }

    #[doc(hidden)]
    pub fn finish_commit(
        &mut self,
        body: Arc<Transaction>,
        prep: PreparedAdmit,
        trim: bool,
        deltas: &std::collections::HashMap<Txid, i64>,
    ) -> Result<AcceptResult, AcceptError> {
        self.finish_commit_inner(body, prep, trim, true, deltas)
            .map(|(r, _)| r)
    }

    fn finish_commit_inner(
        &mut self,
        body: Arc<Transaction>,
        prep: PreparedAdmit,
        trim: bool,
        sync_deaths: bool,
        deltas: &std::collections::HashMap<Txid, i64>,
    ) -> Result<(AcceptResult, Vec<UnlinkedVictim>), AcceptError> {
        // A full pool reuses the slot its eviction freed but still appends the
        // new payload. Reclaim the dead bytes before this admit appends, while
        // no slot from this commit is live yet.
        if self.store.body_compaction_due()? {
            let before = self.compact_stats;
            // A failed compaction may have run the fallback rebuild: log
            // its time before the error returns.
            let compacted = self.maybe_compact();
            let line = slow_accept_compact_line(
                self.compact_stats.wall_ns - before.wall_ns,
                self.graph.len(),
                self.compact_stats.rebuilds > before.rebuilds,
            );
            if let Some(line) = line {
                rbitcoin_log::info!("{line}");
            }
            compacted?;
        }
        self.last_evicted.clear();
        // The insert itself then checks that no parent of `tx` left.
        let made_room = if sync_deaths {
            self.make_room()
        } else {
            self.make_room_protecting(&body, prep.package.as_deref())
        };
        let mut committed = self.insert_after_script(&body, prep, trim, sync_deaths, deltas);
        match &mut committed {
            Ok((r, _)) => {
                r.evicted.extend(made_room);
            }
            Err(_) => self.last_evicted.extend(made_room),
        }
        committed
    }

    fn insert_after_script(
        &mut self,
        body: &Arc<Transaction>,
        prep: PreparedAdmit,
        trim: bool,
        sync_deaths: bool,
        deltas: &std::collections::HashMap<Txid, i64>,
    ) -> Result<(AcceptResult, Vec<UnlinkedVictim>), AcceptError> {
        let tx: &Transaction = body;
        let began = self.sequence.next();
        // The sequence the candidate's insert took, once it is in the graph.
        let mut admitted = None;
        self.undone_replacements.clear();
        self.undone_accept_secs.clear();
        let (conflict_set, fee_sat, modified_fee_sat, adj_weight) =
            self.plan_after_script(tx, &prep, deltas)?;
        let txid = prep.txid;
        let weight = prep.weight;

        let mut replaced_txs: Vec<Transaction> = Vec::new();
        let mut replaced_heights = std::collections::HashMap::new();
        let mut unlinked_victims: Vec<UnlinkedVictim> = Vec::new();
        for c in &conflict_set {
            if let Some(e) = self.graph.get(c) {
                replaced_heights.insert(*c, e.height);
            }
            if let Some(at) = self
                .graph
                .get(c)
                .and_then(|e| self.store.live_accept_secs(e.slot))
            {
                self.undone_accept_secs.insert(*c, at);
            }
            if let Some(old) = self.bodies.get(c) {
                let old_tx = (**old).clone();
                self.note_extra(&old_tx);
                replaced_txs.push(old_tx);
            }
            if !sync_deaths {
                if let (Some(e), Some(old_body), Some(aux)) =
                    (self.graph.get(c), self.bodies.get(c), self.vin_aux.get(c))
                {
                    let accept_secs = self
                        .store
                        .live_accept_secs(e.slot)
                        .unwrap_or_else(|| self.node_now_secs());
                    unlinked_victims.push(UnlinkedVictim {
                        txid: *c,
                        wtxid: e.wtxid,
                        body: Arc::clone(old_body),
                        fee_sat: e.fee_sat,
                        weight: e.weight,
                        sigop_cost: e.sigop_cost,
                        accept_secs,
                        aux: aux.clone(),
                        height: e.height,
                        checked: e.checked,
                        trust_kept: self.trust_kept.contains(c),
                        parents: e.parents.clone(),
                    });
                }
            }
        }

        // Kept until success so a later error can put these bodies back.
        // `unlink_txid` drops the trust mark. Put it back if this commit
        // does not finish, so the restore admits the victim again.
        let kept_conflicts: Vec<Txid> = conflict_set
            .iter()
            .copied()
            .filter(|id| self.trust_kept.contains(id))
            .collect();
        self.undone_replacements = replaced_txs;
        let replaced = Removal::Committed(RemovalReason::Replaced { by: txid });
        for c in conflict_set.iter().rev() {
            let _ = self.unlink_txid(c, replaced);
        }
        if sync_deaths {
            // A failed sync leaves `deaths_unsynced` set for `persist_due`.
            let _ = self.store.sync_deaths();
        }

        self.last_evicted.clear();
        let aux = Self::vin_aux_from_prep(tx, &prep);
        let accept_secs = prep
            .keep_accept_secs
            .unwrap_or_else(|| self.node_now_secs());
        let t_dur = Instant::now();
        let slot = match self.store.append_live_tx(
            tx,
            &txid,
            &prep.wtxid,
            fee_sat,
            weight,
            prep.sigop_cost,
            accept_secs,
            &aux,
        ) {
            Ok(slot) => slot,
            Err(e) => {
                self.abandon_commit(txid, began, admitted, kept_conflicts, replaced_heights);
                if !sync_deaths {
                    let extra = self.restore_unlinked_in_lock(&unlinked_victims);
                    self.last_evicted.extend(extra);
                    self.undone_replacements.clear();
                    for v in &unlinked_victims {
                        if self.graph.contains(&v.txid) {
                            self.kept_heights.remove(&v.txid);
                        }
                    }
                }
                return Err(e.into());
            }
        };
        self.last_accept_stages.durable_us = self
            .last_accept_stages
            .durable_us
            .saturating_add(t_dur.elapsed().as_micros() as u64);

        let entry = TxEntry {
            txid,
            wtxid: prep.wtxid,
            fee_sat,
            weight,
            sigop_cost: prep.sigop_cost,
            slot,
            seq: self.sequence.next(),
            height: self.kept_heights.remove(&txid).unwrap_or(prep.entry_height),
            checked: (prep.trust_warn.is_none()).then_some(prep.rules),
            parents: BTreeSet::new(),
            children: BTreeSet::new(),
        };
        self.keep_floor_decay();
        self.graph.insert(entry, tx);
        let seq = self.sequence.advance();
        admitted = Some(seq);
        self.bodies.insert(txid, Arc::clone(body));
        self.vin_aux.insert(txid, aux);

        // Core `TrimToSize` does not spare the new tx: when it is the worst
        // chunk, it goes and the admit fails as `mempool full` (#1923).
        // Two are spared when their chunk is the worst: a restored
        // conflict (see `PreparedAdmit::restoring`), and a replacement. Its
        // conflicts are already unlinked and their deaths synced, so refusing
        // it here would leave them to a restore after the lock is released,
        // which may not get them back. The trim drops other chunks instead,
        // and drops the spared tx only if it alone is still over the cap.
        let mut evicted = Vec::new();
        if trim {
            let spare = prep.restoring || !conflict_set.is_empty();
            evicted = self.evict_to_budget_sparing(spare.then_some(txid));
        }
        if trim && !self.graph.contains(&txid) {
            // Only residents are reported: nobody indexed this tx.
            evicted.retain(|id| *id != txid);
            self.last_evicted = evicted;
            self.abandon_commit(txid, began, admitted, kept_conflicts, replaced_heights);
            return Err(AcceptError::Policy("mempool full"));
        }
        if prep.trust_structural.is_some() || prep.trust_warn.is_some() || prep.keep_mark {
            self.trust_kept.insert(txid);
            self.store.set_slot_trust_kept(slot, true);
        }
        self.last_evicted.clear();
        debug_assert!(
            !evicted.contains(&txid),
            "a successful admit is not in its own eviction set"
        );
        if let Some(reason) = &prep.trust_structural {
            rbitcoin_log::warn!("trust-peer: applied tx {txid}: {reason}");
        }
        if let Some(reasons) = &prep.trust_warn {
            for reason in reasons {
                rbitcoin_log::warn!("trust-peer: applied tx {txid}: {reason}");
            }
        }
        let replaced_txs = std::mem::take(&mut self.undone_replacements);
        let replaced_accept_secs = std::mem::take(&mut self.undone_accept_secs);
        // It is in the pool. If a replacement that did not stay had taken it
        // out, that replaced nothing.
        self.sequence.note_returned(txid);

        Ok((
            AcceptResult {
                txid,
                fee_sat,
                modified_fee_sat,
                weight: adj_weight,
                slot,
                began,
                seq,
                accept_secs,
                replaced: conflict_set.into_iter().collect(),
                replaced_txs,
                replaced_accept_secs,
                replaced_heights,
                replaced_trust: kept_conflicts,
                evicted,
            },
            unlinked_victims,
        ))
    }

    /// Synchronously roll back a batch of deferred-trim commits under the
    /// held write lock: unlink surviving batch members in reverse order,
    /// forget their admits in [`PoolSequence`], restore `victims`
    /// ancestor-first, and sync deaths once. Returns any extra txids evicted
    /// or lost while restoring.
    pub fn rollback_batch(
        &mut self,
        accepted: &[AcceptResult],
        victims: Vec<UnlinkedVictim>,
    ) -> Vec<Txid> {
        for r in accepted.iter().rev() {
            if self.graph.contains(&r.txid) {
                let _ = self.unlink_txid(&r.txid, Removal::Undo);
            }
        }
        self.forget_admits(accepted);
        let extra = self.restore_unlinked_in_lock(&victims);
        let _ = self.store.sync_deaths();
        extra
    }

    fn restore_unlinked_in_lock(&mut self, victims: &[UnlinkedVictim]) -> Vec<Txid> {
        if victims.is_empty() {
            return Vec::new();
        }
        let bodies: Vec<Transaction> = victims.iter().map(|v| (*v.body).clone()).collect();
        let order = Self::ancestor_first_order(&bodies);
        let mut extra_evicted = Vec::new();
        for i in order {
            let v = &victims[i];
            if self.graph.contains(&v.txid) {
                continue;
            }
            // Do not restore a victim whose unconfirmed in-pool parent is gone
            // (e.g. evicted by the batch trim or removed by another member):
            // `TxGraph::link` would drop the missing edge and expose a broken tx.
            // Because `order` is ancestor-first, skipping here also skips any
            // descendant victims and reports them in `extra_evicted`.
            if v.parents.iter().any(|p| !self.graph.contains(p)) {
                extra_evicted.push(v.txid);
                continue;
            }
            if self.store.is_full() {
                extra_evicted.extend(self.make_room_protecting(&v.body, None));
                if v.parents.iter().any(|p| !self.graph.contains(p)) {
                    extra_evicted.push(v.txid);
                    continue;
                }
            }
            match self.store.append_live_tx(
                &v.body,
                &v.txid,
                &v.wtxid,
                v.fee_sat,
                v.weight,
                v.sigop_cost,
                v.accept_secs,
                &v.aux,
            ) {
                Ok(slot) => {
                    let entry = TxEntry {
                        txid: v.txid,
                        wtxid: v.wtxid,
                        fee_sat: v.fee_sat,
                        weight: v.weight,
                        sigop_cost: v.sigop_cost,
                        slot,
                        seq: self.sequence.next(),
                        height: v.height,
                        checked: v.checked,
                        parents: BTreeSet::new(),
                        children: BTreeSet::new(),
                    };
                    self.graph.insert(entry, &v.body);
                    self.sequence.advance();
                    self.bodies.insert(v.txid, Arc::clone(&v.body));
                    self.vin_aux.insert(v.txid, v.aux.clone());
                    if v.trust_kept {
                        self.trust_kept.insert(v.txid);
                        self.store.set_slot_trust_kept(slot, true);
                    }
                    self.sequence.note_returned(v.txid);
                }
                Err(e) => {
                    rbitcoin_log::warn!("mempool: failed to restore victim {}: {e}", v.txid);
                    extra_evicted.push(v.txid);
                }
            }
        }
        extra_evicted
    }

    /// `by` unlinked its conflicts from `began` on and then did not commit.
    /// The trust marks go back, so the restore admits them again. Their
    /// `replaced` rows are marked and go as each one is put back. The row
    /// `by` took if it was `admitted` and then left in the trim goes now: it
    /// was never accepted.
    fn abandon_commit(
        &mut self,
        by: Txid,
        began: u64,
        admitted: Option<u64>,
        kept_trust: Vec<Txid>,
        kept_heights: std::collections::HashMap<Txid, u32>,
    ) {
        self.trust_kept.extend(kept_trust);
        self.kept_heights.extend(kept_heights);
        let until = admitted.unwrap_or(self.sequence.next());
        self.sequence.note_replacer_gone(by, began..until);
        if let Some(seq) = admitted {
            self.sequence.retract_evicted(by, seq);
        }
    }

    /// The admits a rollback takes back did not stay. The `replaced` rows of
    /// their victims are marked and go as each victim is put back. The row
    /// an admit took when a trim evicted it first goes now.
    pub fn forget_admits(&mut self, accepted: &[AcceptResult]) {
        for r in accepted {
            self.sequence.note_replacer_gone(r.txid, r.began..r.seq);
            self.sequence.retract_evicted(r.txid, r.seq);
        }
    }

    /// Prepare + RBF/cluster checks with no graph or store mutation.
    /// `weight` in the result is sigop-adjusted.
    pub fn evaluate_after_script(
        &self,
        tx: &Transaction,
        prep: PreparedAdmit,
    ) -> Result<AcceptResult, AcceptError> {
        self.evaluate_after_script_with_deltas(tx, prep, &std::collections::HashMap::new())
    }

    /// [`Self::evaluate_after_script`] evaluated against a caller-captured
    /// priority snapshot `deltas`.
    pub fn evaluate_after_script_with_deltas(
        &self,
        tx: &Transaction,
        prep: PreparedAdmit,
        deltas: &std::collections::HashMap<Txid, i64>,
    ) -> Result<AcceptResult, AcceptError> {
        let (conflict_set, fee_sat, modified_fee_sat, weight) =
            self.plan_after_script(tx, &prep, deltas)?;
        Ok(AcceptResult {
            txid: prep.txid,
            fee_sat,
            modified_fee_sat,
            weight,
            slot: 0,
            // Nothing was admitted, so no row belongs to this result.
            began: self.sequence.next(),
            seq: self.sequence.next(),
            accept_secs: self.node_now_secs(),
            replaced: conflict_set.into_iter().collect(),
            replaced_txs: Vec::new(),
            replaced_accept_secs: std::collections::HashMap::new(),
            replaced_heights: std::collections::HashMap::new(),
            replaced_trust: Vec::new(),
            evicted: Vec::new(),
        })
    }

    /// An unconfirmed input on a replacement must be a parent of the direct
    /// conflicts. Spending an output of a direct conflict is
    /// `bad-txns-spends-conflicting-tx`.
    #[doc(hidden)]
    pub fn reject_new_unconfirmed(
        &self,
        tx: &Transaction,
        direct: &BTreeSet<Txid>,
    ) -> Result<(), AcceptError> {
        let mut parents_of_conflicts = BTreeSet::new();
        for id in direct {
            let conflict = self
                .bodies
                .get(id)
                .ok_or_else(|| AcceptError::Durable("conflict body missing".into()))?;
            for inp in &conflict.input {
                parents_of_conflicts.insert(inp.previous_output.txid);
            }
        }
        for inp in &tx.input {
            let parent = inp.previous_output.txid;
            if !self.bodies.contains_key(&parent) {
                continue;
            }
            if !parents_of_conflicts.contains(&parent) {
                // Spending the output of a tx this replacement evicts. Core
                // names that case; any other new unconfirmed parent is the
                // broader Libre refusal.
                if direct.contains(&parent) {
                    return Err(AcceptError::Policy("bad-txns-spends-conflicting-tx"));
                }
                return Err(AcceptError::Policy("adds unconfirmed input"));
            }
        }
        Ok(())
    }

    fn parent_body<'a>(
        &'a self,
        id: &Txid,
        tested: &'a TestedMembers,
    ) -> Result<&'a Transaction, AcceptError> {
        self.bodies
            .get(id)
            .map(|b| b.as_ref())
            .or_else(|| tested.body(id))
            .ok_or_else(|| AcceptError::Durable("parent body missing".into()))
    }

    /// BIP 431 TRUC, as Core `SingleTRUCChecks`. `Ok(Some(sibling))` is a
    /// second child whose only violation is the one-child limit, and whose
    /// sibling can be evicted: the parent's only descendant, with no other
    /// unconfirmed ancestor.
    ///
    /// Runs under the commit lock, so two children staged together cannot
    /// both pass against a parent that has neither yet.
    fn check_truc(
        &self,
        tx: &Transaction,
        vsize: u64,
        scan: &ConflictScan,
        tested: &TestedMembers,
    ) -> Result<Option<Txid>, AcceptError> {
        const VIOLATION: AcceptError = AcceptError::Policy("TRUC-violation");
        let is_truc = tx.version.0 == policy::TRUC_VERSION;
        for id in scan.parent_txids.iter().chain(&scan.tested_parents) {
            let body = self.parent_body(id, tested)?;
            if (body.version.0 == policy::TRUC_VERSION) != is_truc {
                return Err(VIOLATION);
            }
        }
        if !is_truc {
            return Ok(None);
        }
        if vsize > policy::TRUC_MAX_VSIZE || scan.parent_txids.len() + scan.tested_parents.len() > 1
        {
            return Err(VIOLATION);
        }
        let Some(parent) = scan.parent_txids.first().or(scan.tested_parents.first()) else {
            return Ok(None);
        };
        // A dry run evicts no tested member, so a tested sibling is one too many.
        if vsize > policy::TRUC_CHILD_MAX_VSIZE || tested.has_child(parent) {
            return Err(VIOLATION);
        }
        if scan.tested_parents.contains(parent) {
            return if tested.spends_unconfirmed(parent, &self.graph) {
                Err(VIOLATION)
            } else {
                Ok(None)
            };
        }
        let entry = self
            .graph
            .get(parent)
            .ok_or_else(|| AcceptError::Durable("parent entry missing".into()))?;
        if !entry.parents.is_empty() {
            return Err(VIOLATION);
        }
        let child_replaced = entry
            .children
            .iter()
            .any(|c| scan.direct_conflicts.contains(c));
        if entry.children.is_empty() || child_replaced {
            return Ok(None);
        }
        // Core: the parent's descendant count is 2 and the sibling's
        // ancestor count is 2. More is only possible after a reorg.
        let mut children = entry.children.iter();
        let (Some(sibling), None) = (children.next(), children.next()) else {
            return Err(VIOLATION);
        };
        let alone = self
            .graph
            .get(sibling)
            .is_some_and(|e| e.children.is_empty() && e.parents.len() == 1);
        if alone {
            Ok(Some(*sibling))
        } else {
            Err(VIOLATION)
        }
    }

    /// A child of a parent with a dust output must spend that output (Core
    /// `CheckEphemeralSpends`). Otherwise the 0-fee parent would sit in the
    /// pool with nothing paying for it.
    fn check_ephemeral_spends(
        &self,
        tx: &Transaction,
        scan: &ConflictScan,
        tested: &TestedMembers,
    ) -> Result<(), AcceptError> {
        for id in scan.parent_txids.iter().chain(&scan.tested_parents) {
            let body = self.parent_body(id, tested)?;
            let unspent = policy::dust_vouts(body).any(|vout| {
                let dust = OutPoint { txid: *id, vout };
                !tx.input.iter().any(|i| i.previous_output == dust)
            });
            if unspent {
                return Err(AcceptError::Policy("missing-ephemeral-spends"));
            }
        }
        Ok(())
    }

    /// Re-run the prepare-time fee and dust floors when the final priority
    /// snapshot gives the incoming transaction a different delta.
    fn recheck_modified_fee_delta(
        &self,
        tx: &Transaction,
        prep: &PreparedAdmit,
        fee_sat: u64,
        fee_delta: i64,
        admit_fee: u64,
        weight: u64,
    ) -> Result<(), AcceptError> {
        if fee_delta == prep.fee_delta {
            return Ok(());
        }
        if let PolicyResult::NonStandard(s) =
            policy::check_libre_fees_at(tx, fee_sat, fee_delta, prep.weight, 0)
        {
            return Err(AcceptError::Policy(s));
        }
        let floor = self.mempool_min_fee_sat_kvb();
        let min_relay = prep.min_relay.unwrap_or(floor);
        if !policy::meets_min_relay_fee_at(admit_fee, weight, min_relay) {
            return Err(AcceptError::Policy(if floor > self.min_relay_sat_kvb {
                "mempool min fee"
            } else {
                "min relay fee"
            }));
        }
        Ok(())
    }

    /// Returns (conflict set, fee, modified fee, sigop-adjusted weight).
    #[doc(hidden)]
    pub fn plan_after_script(
        &self,
        tx: &Transaction,
        prep: &PreparedAdmit,
        deltas: &std::collections::HashMap<Txid, i64>,
    ) -> Result<(BTreeSet<Txid>, u64, u64, u64), AcceptError> {
        let txid = prep.txid;
        if let Some(live) = self.graph.get(&txid) {
            if live.wtxid == prep.wtxid {
                return Err(AcceptError::Duplicate(txid));
            }
            return Err(AcceptError::Policy("txn-same-nonwitness-data-in-mempool"));
        }

        let tested = TestedMembers::of(&prep.tested);
        let mut scan = self.scan_conflicts_and_parents(txid, tx, &prep.chain_coins, tested)?;
        tested.filter_scan(tx, &mut scan, prep.package.is_some())?;
        // A package dry run may not replace. Prepare asks before the coins;
        // this asks again after scripts, when a conflict may have arrived.
        if !prep.allow_replacement && !scan.direct_conflicts.is_empty() {
            return Err(AcceptError::Policy("bip125-replacement-disallowed"));
        }

        let fee_sat = prep.fee_sat;
        let weight =
            sigops_adjusted_weight(prep.weight, prep.sigop_cost, self.graph.bytes_per_sigop());
        let fee_delta = prep.incoming_delta.resolve(txid, deltas);
        let admit_fee = policy::modified_fee_sat(fee_sat, fee_delta);
        self.recheck_modified_fee_delta(tx, prep, fee_sat, fee_delta, admit_fee, weight)?;
        let sibling = match self.check_truc(tx, weight.div_ceil(4), &scan, tested)? {
            Some(s)
                if match prep.sibling_eviction {
                    SiblingEviction::Off => false,
                    SiblingEviction::On => true,
                    SiblingEviction::IfPaysFloor => policy::meets_min_relay_fee_at(
                        admit_fee,
                        weight,
                        self.mempool_min_fee_sat_kvb(),
                    ),
                } =>
            {
                Some(s)
            }
            Some(_) => return Err(AcceptError::Policy("TRUC-violation")),
            None => None,
        };
        self.check_ephemeral_spends(tx, &scan, tested)?;

        // The sibling joins the replaced set and pays for it like any
        // conflict (Core adds it to `m_conflicts`).
        let mut direct_conflicts = scan.direct_conflicts;
        direct_conflicts.extend(sibling);
        let conflict_set = self.resolve_conflict_set(
            prep,
            tested,
            &direct_conflicts,
            sibling.is_some(),
            (admit_fee, weight),
            deltas,
        )?;
        let parent_txids = scan.parent_txids;
        // Cluster limits count raw weight (Libre): at 20 B/sigop an adjusted
        // cap would reject any tx above ~20,200 sigop cost. A package dry run
        // (tested members present) leaves the cap to the check after its
        // walk, which counts every member that passed its checks before
        // scripts and asks before scripts and `maxfeerate`, as Core does.
        if prep.tested.is_none() {
            let (n_members, base_w) = self
                .graph
                .connected_weight_except(&parent_txids, &conflict_set);
            let combined_w = base_w.saturating_add(prep.weight);
            if self.graph.over_cluster_limits(n_members + 1, combined_w) {
                return Err(AcceptError::ClusterTooLarge {
                    count: n_members + 1,
                    weight: combined_w,
                });
            }
        }
        // Parents of the direct conflicts only, not their ancestor closure.
        // After the cap, so an over-size cluster is `too-large-cluster`.
        if !direct_conflicts.is_empty() {
            self.reject_new_unconfirmed(tx, &direct_conflicts)?;
        }
        // Core `bad-txns-spends-conflicting-tx`. A parent in the conflict set
        // is evicted by this accept, and its outputs with it.
        if parent_txids.iter().any(|p| conflict_set.contains(p)) {
            return Err(AcceptError::Policy("bad-txns-spends-conflicting-tx"));
        }

        Ok((conflict_set, fee_sat, admit_fee, weight))
    }

    fn resolve_conflict_set(
        &self,
        prep: &PreparedAdmit,
        tested: &TestedMembers,
        direct_conflicts: &BTreeSet<Txid>,
        is_sibling: bool,
        fee_weight: (u64, u64),
        deltas: &std::collections::HashMap<Txid, i64>,
    ) -> Result<BTreeSet<Txid>, AcceptError> {
        if direct_conflicts.is_empty() {
            return Ok(BTreeSet::new());
        }
        let (admit_fee, weight) = fee_weight;
        let direct: Vec<Txid> = direct_conflicts.iter().copied().collect();
        // Core rule 5 (`GetEntriesForConflicts`): at most 100 distinct
        // conflicting clusters, before the conflict set is walked.
        if self
            .graph
            .clusters_exceed(&direct, MAX_REPLACEMENT_CANDIDATES)
        {
            return Err(AcceptError::Policy(if is_sibling {
                "too many potential replacements (including sibling eviction)"
            } else {
                "too many potential replacements"
            }));
        }
        let mut set = self.graph.conflict_set(&direct);
        if !tested.replaced.is_empty() {
            set.retain(|id| !tested.replaced.contains(id));
        }
        // The conflict set is everything this admit would remove. A
        // package member may not remove another member, nor a pool tx
        // spent by an earlier staged member of the same package.
        if prep.package.as_ref().is_some_and(|package| {
            package.intersects(&set) || set.iter().any(|id| tested.has_child(id))
        }) {
            return Err(AcceptError::PackageConflict);
        }
        let (_, old_weight) = self.graph.set_fee_weight(&set);
        let direct_set: BTreeSet<_> = direct.iter().copied().collect();
        let (_, direct_weight) = self.graph.set_fee_weight(&direct_set);
        let delta = |id: Txid| deltas.get(&id).copied().unwrap_or(0);
        let old_fee = self.graph.set_modified_fee_sat(&set, &delta);
        let direct_fee = self.graph.set_modified_fee_sat(&direct_set, &delta);
        // Sibling eviction is Core's rule, so it pays Core's absolute fee
        // (`PaysForRBF`); Libre's replace-by-feerate could lower it.
        let pays = if is_sibling {
            rbf_pays_for_replacement(admit_fee, weight, old_fee, old_weight)
        } else {
            rbf_allows_replacement(
                admit_fee,
                weight,
                old_fee,
                old_weight,
                direct_fee,
                direct_weight,
            )
        };
        if !pays {
            return Err(if is_sibling {
                AcceptError::RbfInsufficientSibling
            } else {
                AcceptError::RbfInsufficient
            });
        }
        Ok(set)
    }

    /// Re-try orphans that listed `parent` as missing.
    ///
    /// Uses `accept_tx_with` (not top-level accept_tx) so stage timers accumulate
    /// on the parent admit that unlocked the orphan chain. Public for hub staged commit.
    ///
    /// A worklist, so a parked chain does not keep one frame per descendant.
    /// The first child is admitted, then its descendants, then the next sibling.
    ///
    /// A child that still misses another parent stays parked in place with its
    /// updated `missing` set. Conflicts put back by that failure join this same list.
    pub fn promote_orphans_of(
        &mut self,
        parent: Txid,
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
    ) {
        let mut queue = VecDeque::new();
        self.push_orphan_children(parent, &mut queue);
        while let Some(child) = queue.pop_front() {
            let wtxid = child.tx.compute_wtxid();
            match self.accept_tx_with(&child.tx, utxos, tip, 0, true, None, SiblingEviction::On) {
                Ok(r) => {
                    self.finish_promote_orphan(&wtxid, child.claim, PromoteOutcome::Admitted);
                    self.push_orphan_children(r.txid, &mut queue);
                }
                Err(e) => {
                    let outcome = if let AcceptError::Orphaned { missing, .. } = e {
                        PromoteOutcome::StillMissing(missing)
                    } else {
                        PromoteOutcome::Rejected
                    };
                    if let Some(again) = self.finish_promote_orphan(&wtxid, child.claim, outcome) {
                        queue.push_front(again);
                    }
                    for id in self.restore_conflicts(utxos, tip, RestoreOrphans::Defer) {
                        self.push_orphan_children(id, &mut queue);
                    }
                }
            }
        }
    }

    /// Orphans of `parent`, earlier children still ahead of later ones.
    #[doc(hidden)]
    pub fn push_orphan_children(&mut self, parent: Txid, queue: &mut VecDeque<OrphanSnapshot>) {
        for child in self.claim_orphan_children(parent).into_iter().rev() {
            queue.push_front(child);
        }
    }

    /// True when a trim has to drop something: the pool is over its weight, or
    /// at `slots` holds more txs than its slot table is meant for.
    fn over_limits(&self, slots: bool) -> bool {
        self.graph.total_weight() > self.max_weight
            || (slots && self.store.live_count() > self.store.live_limit)
    }

    /// A reorg has disconnected txs in the pool and more to come. A trim for
    /// a slot waits for it: the worst chunk could be a parent whose child is
    /// on its way.
    fn batch_open(&self) -> bool {
        self.reorg_open
    }

    /// Disconnected txs are about to return. The trim waits for them, unless
    /// no slot is left for even one. Returns every txid dropped for that.
    pub fn begin_reorg(&mut self) -> Vec<Txid> {
        let gone = self.make_room();
        self.reorg_open = true;
        gone
    }

    /// The one trim after the disconnected txs returned.
    pub fn end_reorg(&mut self) -> Vec<Txid> {
        self.reorg_open = false;
        self.evict_to_budget()
    }

    /// Remove lowest-feerate chunks until the pool is within its limits. Core
    /// `LimitMempoolSize` does so for the size; the limit on the number of txs
    /// is ours, and waits for an open reorg. Returns every txid dropped.
    pub fn evict_to_budget(&mut self) -> Vec<Txid> {
        let slots = !self.batch_open();
        self.evict_over(slots)
    }

    /// Trim to the limits when no slot is left at all: in a pool loaded over
    /// its limit, or with the reserve used up. An open package or pair does
    /// not hold this back, or a run of them would keep the pool shut.
    fn make_room(&mut self) -> Vec<Txid> {
        if self.reorg_open || !self.store.is_full() {
            return Vec::new();
        }
        self.evict_over(true)
    }

    /// [`Self::make_room`] for a deferred-trim batch member: skips chunks
    /// containing live direct parents of `tx`, live members of `package`, or
    /// any of their live ancestors so a child cannot evict its own uncommitted
    /// parent (directly or via `unlink_tree`) before the batch finishes. Does
    /// not sync deaths; the batch caller syncs once after trim or rollback.
    fn make_room_protecting(
        &mut self,
        tx: &Transaction,
        package: Option<&PackageMembers>,
    ) -> Vec<Txid> {
        if self.reorg_open || !self.store.is_full() {
            return Vec::new();
        }
        let mut protected: BTreeSet<Txid> = BTreeSet::new();
        let mut stack: Vec<Txid> = tx
            .input
            .iter()
            .map(|i| i.previous_output.txid)
            .filter(|id| self.graph.contains(id))
            .collect();
        if let Some(pkg) = package {
            stack.extend(pkg.ids.iter().copied().filter(|id| self.graph.contains(id)));
        }
        while let Some(id) = stack.pop() {
            if protected.insert(id) {
                if let Some(e) = self.graph.get(&id) {
                    stack.extend(e.parents.iter().copied());
                }
            }
        }
        let slots = !self.batch_open();
        let mut gone = Vec::new();
        while self.over_limits(slots) {
            let Some(chunk) = self
                .graph
                .worst_chunks
                .iter()
                .find(|(_, ch)| !ch.txids.iter().any(|id| protected.contains(id)))
                .map(|(_, ch)| ch.clone())
            else {
                break;
            };
            let n = self.evict_chunk(&chunk);
            if n.is_empty() {
                break;
            }
            gone.extend(n);
        }
        gone
    }

    fn evict_over(&mut self, slots: bool) -> Vec<Txid> {
        let mut gone = Vec::new();
        while self.over_limits(slots) {
            let n = self.evict_worst_chunk_once();
            if n.is_empty() {
                break;
            }
            gone.extend(n);
        }
        // One death sync for every chunk this pass dropped.
        let _ = self.store.sync_deaths();
        gone
    }

    /// [`Self::evict_to_budget`], sparing `spare` (see
    /// `PreparedAdmit::restoring`). When its chunk is the worst chunk, the
    /// next worst chunk goes instead, so a spared insert does not stop the
    /// trim with the pool over its cap. That includes an earlier chunk of
    /// its own cluster (see [`Self::spared_cluster_victim`]). Only when no
    /// other chunk is left does `spare` go too.
    fn evict_to_budget_sparing(&mut self, spare: Option<Txid>) -> Vec<Txid> {
        let Some(spare) = spare else {
            return self.evict_to_budget();
        };
        let slots = !self.batch_open();
        let spared = |ch: &Chunk| ch.txids.contains(&spare);
        let mut gone = Vec::new();
        while self.over_limits(slots) {
            let other = self
                .graph
                .worst_chunks
                .iter()
                .find(|(_, ch)| !spared(ch))
                .map(|(&key, ch)| (key, ch.clone()));
            let own = self.spared_cluster_victim(&spare);
            let chunk = match (other, own) {
                (Some((ok, o)), Some((sk, s))) => {
                    if sk < ok {
                        s
                    } else {
                        o
                    }
                }
                (Some((_, o)), None) => o,
                (None, Some((_, s))) => s,
                (None, None) => match self.graph.worst_chunk() {
                    Some((_, ch)) => ch,
                    None => break,
                },
            };
            let n = self.evict_chunk(&chunk);
            if n.is_empty() {
                break;
            }
            gone.extend(n);
        }
        // One death sync for every chunk this pass dropped.
        let _ = self.store.sync_deaths();
        gone
    }

    /// Drop the worst chunk. Empty means stop. `pwrite`s DEAD without a sync.
    #[doc(hidden)]
    pub fn evict_worst_chunk_once(&mut self) -> Vec<Txid> {
        let Some((_rep, chunk)) = self.graph.worst_chunk() else {
            return Vec::new();
        };
        self.evict_chunk(&chunk)
    }

    /// Drop `chunk` and every descendant of its txs. `pwrite`s DEAD without
    /// a sync.
    fn evict_chunk(&mut self, chunk: &Chunk) -> Vec<Txid> {
        let evicted_rate = chunk.fee_rate_sat_per_kvb();
        self.note_evicted_feerate(evicted_rate);
        let mut gone = Vec::new();
        for t in &chunk.txids {
            if self.graph.contains(t) {
                gone.extend(self.unlink_tree(t, Removal::Committed(RemovalReason::SizeLimit)));
            }
        }
        gone
    }

    /// Members of one package that spend an outpoint twice, or a member with
    /// no inputs. Core `IsConsistentPackage`; no member may be checked after
    /// such a member.
    pub fn package_has_conflicts(txs: &[Transaction]) -> bool {
        let mut spent = HashSet::new();
        for tx in txs {
            if tx.input.is_empty() || tx.input.iter().any(|i| spent.contains(&i.previous_output)) {
                return true;
            }
            spent.extend(tx.input.iter().map(|i| i.previous_output));
        }
        false
    }

    /// When `spared` is in its cluster's tail chunk, the index holds only
    /// that tail, so the cluster's earlier chunks (the other child of a fork)
    /// are never offered. Return the worst of them that holds no ancestor of
    /// `spared`, so evicting its tree leaves `spared` in, keyed like
    /// [`TxGraph::worst_chunks`] to compare with the other clusters' tails.
    fn spared_cluster_victim(&self, spared: &Txid) -> Option<((u64, Txid), Chunk)> {
        let c = self.graph.ranked_cluster_of(spared)?;
        if !c.chunks.last()?.txids.contains(spared) {
            return None;
        }
        let rep = *c.members.iter().next()?;
        let ancestors = self.graph.ancestor_set(spared)?;
        // Exact chunk feerates never rise, so the last eligible one is worst.
        c.chunks
            .into_iter()
            .rev()
            .find(|ch| ch.txids.iter().all(|t| !ancestors.contains(t)))
            .map(|ch| ((ch.fee_rate_sat_per_kvb(), rep), ch))
    }

    /// Count / weight / topo checks for an ancestor package (no graph lock).
    pub fn check_package_shape(txs: &[Transaction]) -> Result<(), AcceptError> {
        if txs.is_empty() {
            return Err(AcceptError::PackageEmpty);
        }
        let total_weight: u64 = txs.iter().map(|t| t.weight().to_wu()).sum();
        if txs.len() > MAX_PACKAGE_COUNT || total_weight > MAX_PACKAGE_WEIGHT {
            return Err(AcceptError::PackageTooLarge {
                count: txs.len(),
                weight: total_weight,
            });
        }
        let mut seen = BTreeSet::new();
        for tx in txs {
            if tx.is_coinbase() {
                return Err(AcceptError::Coinbase);
            }
            let id = tx.compute_txid();
            if !seen.insert(id) {
                return Err(AcceptError::Duplicate(id));
            }
        }
        if !Self::package_is_sorted(txs) {
            return Err(AcceptError::PackageNotTopo);
        }
        Ok(())
    }

    /// Core `IsTopoSortedPackage`: no member spends itself or a member
    /// listed after it.
    pub fn package_is_sorted(txs: &[Transaction]) -> bool {
        let mut later: BTreeSet<_> = txs.iter().map(|tx| tx.compute_txid()).collect();
        for tx in txs {
            if tx
                .input
                .iter()
                .any(|inp| later.contains(&inp.previous_output.txid))
            {
                return false;
            }
            later.remove(&tx.compute_txid());
        }
        true
    }

    /// Core `IsChildWithParentsTree`: the last tx spends every other package
    /// member, and no parent spends another parent.
    pub fn package_is_child_with_parents_tree(txs: &[Transaction]) -> bool {
        let Some((child, parents)) = txs.split_last() else {
            return false;
        };
        if parents.is_empty() {
            return false;
        }
        let spent: BTreeSet<Txid> = child.input.iter().map(|i| i.previous_output.txid).collect();
        let parent_ids: BTreeSet<Txid> = parents.iter().map(Transaction::compute_txid).collect();
        parent_ids.iter().all(|id| spent.contains(id))
            && parents.iter().all(|tx| {
                tx.input
                    .iter()
                    .all(|i| !parent_ids.contains(&i.previous_output.txid))
            })
    }

    /// Last tx is a child; every other member is an in-package ancestor of it.
    #[doc(hidden)]
    pub fn package_is_child_with_parents(txs: &[Transaction]) -> bool {
        if txs.len() < 2 {
            return false;
        }
        let ids: BTreeMap<Txid, usize> = txs
            .iter()
            .enumerate()
            .map(|(i, tx)| (tx.compute_txid(), i))
            .collect();
        let child = txs.len() - 1;
        let mut ancestors = BTreeSet::new();
        let mut stack = vec![child];
        while let Some(i) = stack.pop() {
            for inp in &txs[i].input {
                let Some(&pi) = ids.get(&inp.previous_output.txid) else {
                    continue;
                };
                if ancestors.insert(txs[pi].compute_txid()) {
                    stack.push(pi);
                }
            }
        }
        !ancestors.is_empty() && ancestors.len() + 1 == txs.len()
    }

    /// Combined ancestor/CPFP package fee vs total sigop-adjusted weight
    /// against `sat_kvb`.
    pub fn package_meets_min_relay(
        &self,
        txs: &[Transaction],
        utxos: &impl UtxoProvider,
        sat_kvb: u64,
        bytes_per_sigop: u64,
    ) -> bool {
        self.package_meets_min_relay_with_tested(txs, utxos, sat_kvb, bytes_per_sigop, None)
    }

    /// [`Self::package_meets_min_relay`] that also sees earlier staged
    /// members in `tested` (used by atomic `submitpackage` pass-2 staging).
    pub fn package_meets_min_relay_with_tested(
        &self,
        txs: &[Transaction],
        utxos: &impl UtxoProvider,
        sat_kvb: u64,
        bytes_per_sigop: u64,
        tested: Option<&TestedMembers>,
    ) -> bool {
        if !Self::package_is_child_with_parents(txs) {
            return false;
        }
        let mut created: BTreeMap<Txid, &[TxOut]> = BTreeMap::new();
        let mut fee = 0u64;
        let mut weight = 0u64;
        for tx in txs {
            let mut prevouts = Vec::with_capacity(tx.input.len());
            for inp in &tx.input {
                let op = inp.previous_output;
                let prev = if let Some(outs) = created.get(&op.txid) {
                    outs.get(op.vout as usize).cloned()
                } else if let Some(parent) = self
                    .bodies
                    .get(&op.txid)
                    .map(|b| b.as_ref())
                    .or_else(|| tested.and_then(|t| t.body(&op.txid)))
                {
                    // In-mempool parent outside this remainder (already admitted or staged).
                    parent.output.get(op.vout as usize).cloned()
                } else {
                    utxos.get_coin(&op).map(|c| c.txout)
                };
                let Some(prev) = prev else {
                    return false;
                };
                prevouts.push(prev);
            }
            let Some((f, w)) = fee_and_adjusted_weight(tx, &prevouts, bytes_per_sigop) else {
                return false;
            };
            fee = fee.saturating_add(f);
            weight = weight.saturating_add(w);
            created.insert(tx.compute_txid(), &tx.output);
        }
        policy::meets_min_relay_fee_at(fee, weight, sat_kvb)
    }

    /// Accept an ancestor package (CPFP): txs must be parent-before-child.
    ///
    /// On any failure, already-accepted members of this package are rolled back.
    pub fn accept_package(
        &mut self,
        txs: &[Transaction],
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
    ) -> Result<Vec<AcceptResult>, AcceptError> {
        Self::check_package_shape(txs)?;
        let package = PackageMembers::new(txs)?;

        self.last_accept_stages = AcceptStageUs::default();
        let member_eviction = SiblingEviction::for_package(txs.len());
        let member_min = if self.package_meets_min_relay(
            txs,
            utxos,
            self.mempool_min_fee_sat_kvb(),
            self.graph.bytes_per_sigop(),
        ) {
            Some(0)
        } else {
            None
        };
        let mut accepted: Vec<AcceptResult> = Vec::with_capacity(txs.len());
        // A parked member stays parked, as Core's package admit leaves the
        // orphanage alone. Promote waits until every member is committed, so
        // this walk cannot admit a later member and then roll it back as a
        // duplicate.
        for tx in txs {
            // accept_tx_with_package (not top-level accept_tx) so stages are
            // not reset per member.
            match self.accept_tx_with_package(
                tx,
                utxos,
                tip,
                0,
                true,
                member_min,
                member_eviction,
                Some(Arc::clone(&package)),
            ) {
                Ok(r) => accepted.push(r),
                Err(e) => {
                    let failed = std::mem::take(&mut self.last_evicted);
                    self.restore_undone(utxos, tip);
                    self.rollback_accepted_package(&accepted, utxos, tip);
                    self.last_evicted = package.evictions(&accepted, failed);
                    return Err(e);
                }
            }
        }
        let gone = self.evict_to_budget();
        if accepted.iter().any(|r| !self.graph.contains(&r.txid)) {
            self.rollback_accepted_package(&accepted, utxos, tip);
            self.last_evicted = package.evictions(&accepted, gone);
            return Err(AcceptError::Policy("mempool full"));
        }
        if let Some(last) = accepted.last_mut() {
            last.evicted.extend(gone);
        }
        let ids: Vec<Txid> = accepted.iter().map(|r| r.txid).collect();
        for id in ids {
            self.promote_orphans_of(id, utxos, tip);
        }
        Ok(accepted)
    }

    /// Whether `peer` has any non-in-flight parked orphan of `parent` whose
    /// txid is already in the mempool (so the caller can erase it without
    /// taking a write lock when none exist).
    #[doc(hidden)]
    pub fn has_pooled_orphan_of(&self, parent: &Txid, peer: u64) -> bool {
        self.orphanage.by_parent.get(parent).is_some_and(|kids| {
            kids.iter().any(|w| {
                self.orphanage.by_wtxid.get(w).is_some_and(|e| {
                    e.claim.is_none()
                        && e.announcers.contains_key(&peer)
                        && self.graph.contains(&e.txid)
                })
            })
        })
    }

    /// Newest parked orphan from `peer` (in `peer`'s own announcement order,
    /// without Core's separate `reconsiderable` sub-key in `ByPeer`) that
    /// waits only on `parent`, to be admitted with `parent` as 1p1c (Core
    /// `Find1P1CPackage`). Restricted to `peer` so another peer's orphan or
    /// bad witness cannot interfere. Walks newest-first and calls `skip` on
    /// `(child_wtxid, child_txid)` only until the first eligible untried child
    /// is found. When `parent` carries dust, only a child that spends it
    /// qualifies: any other child is filtered out of candidates and left
    /// parked.
    pub fn pair_child(
        &self,
        parent: &Transaction,
        peer: u64,
        mut skip: impl FnMut(&Wtxid, &Txid) -> bool,
    ) -> Option<Transaction> {
        let pid = parent.compute_txid();
        let has_dust = policy::dust_vouts(parent).next().is_some();
        let mut candidates: Vec<(u64, &Wtxid, &crate::orphanage::OrphanEntry)> = self
            .orphanage
            .by_parent
            .get(&pid)?
            .iter()
            .filter_map(|id| {
                let e = self.orphanage.by_wtxid.get(id)?;
                let &seq = e.announcers.get(&peer)?;
                if e.claim.is_some()
                    || e.missing.len() != 1
                    || self.graph.contains(&e.txid)
                    || (has_dust && !policy::spends_dust_of(parent, &e.tx))
                {
                    return None;
                }
                Some((seq, id, e))
            })
            .collect();
        candidates.sort_unstable_by_key(|a| std::cmp::Reverse(a.0));
        candidates
            .into_iter()
            .find(|(_, wtxid, e)| !skip(wtxid, &e.txid))
            .map(|(_, _, e)| e.tx.clone())
    }

    #[doc(hidden)]
    pub fn rollback_accepted_package(
        &mut self,
        accepted: &[AcceptResult],
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
    ) {
        let victims: Vec<Transaction> = accepted
            .iter()
            .flat_map(|r| r.replaced_txs.iter().cloned())
            .collect();
        let accept_secs: std::collections::HashMap<Txid, u64> = accepted
            .iter()
            .flat_map(|r| r.replaced_accept_secs.iter().map(|(t, s)| (*t, *s)))
            .collect();
        for id in accepted.iter().flat_map(|r| r.replaced_trust.iter()) {
            self.trust_kept.insert(*id);
        }
        for r in accepted {
            self.kept_heights.extend(&r.replaced_heights);
        }
        for r in accepted.iter().rev() {
            let _ = self.unlink_tree(&r.txid, Removal::Undo);
        }
        self.forget_admits(accepted);
        let _ = self.store.sync_deaths();
        let _ = self.restore_victims(&victims, &accept_secs, utxos, tip, RestoreOrphans::Promote);
    }

    /// Parents before children, so a restored descendant can see its in-set parent.
    pub fn ancestor_first_order(txs: &[Transaction]) -> Vec<usize> {
        let n = txs.len();
        let mut index = BTreeMap::new();
        for (i, tx) in txs.iter().enumerate() {
            index.insert(tx.compute_txid(), i);
        }
        let mut children = vec![Vec::new(); n];
        let mut indeg = vec![0u32; n];
        for (i, tx) in txs.iter().enumerate() {
            for inp in &tx.input {
                let Some(&parent) = index.get(&inp.previous_output.txid) else {
                    continue;
                };
                if parent == i {
                    continue;
                }
                children[parent].push(i);
                indeg[i] = indeg[i].saturating_add(1);
            }
        }
        let mut ready: Vec<usize> = (0..n).filter(|&i| indeg[i] == 0).collect();
        let mut out = Vec::with_capacity(n);
        let mut q = 0;
        while q < ready.len() {
            let i = ready[q];
            q += 1;
            out.push(i);
            for &child in &children[i] {
                indeg[child] -= 1;
                if indeg[child] == 0 {
                    ready.push(child);
                }
            }
        }
        out
    }

    /// Put an already-admitted body back. The fee floor does not apply again,
    /// and a missing parent is not parked.
    /// It keeps `accept_secs`, its original accept time, when known.
    #[doc(hidden)]
    pub fn reaccept_already_admitted(
        &mut self,
        tx: &Transaction,
        accept_secs: Option<u64>,
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
    ) -> Result<AcceptResult, AcceptError> {
        let waive = self.trust_kept.contains(&tx.compute_txid());
        let mut prep = self.prepare_admit(
            tx,
            utxos,
            tip,
            PrepareOpts {
                fee_delta: 0,
                report_orphans: false,
                min_relay: Some(0),
                waive,
                sibling_eviction: SiblingEviction::Off,
                tested: None,
                allow_replacement: true,
            },
        )?;
        prep.keep_mark = waive;
        prep.keep_accept_secs = accept_secs;
        prep.restoring = true;
        if let Err(e) = verify_tx_scripts(tx, &prep.prevouts, prep.rules) {
            match trust_script_reason(waive, &e) {
                Some(reason) => push_trust_warn(&mut prep.trust_warn, reason),
                None => return Err(e),
            }
        }
        self.commit_after_script(Arc::new(tx.clone()), prep)
    }

    #[doc(hidden)]
    pub fn restore_victims(
        &mut self,
        victims: &[Transaction],
        accept_secs: &std::collections::HashMap<Txid, u64>,
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
        orphans: RestoreOrphans,
    ) -> Vec<Txid> {
        let mut noted = Vec::new();
        for i in Self::ancestor_first_order(victims) {
            let at = accept_secs.get(&victims[i].compute_txid()).copied();
            match self.reaccept_already_admitted(&victims[i], at, utxos, tip) {
                Ok(r) => match orphans {
                    RestoreOrphans::Promote => self.promote_orphans_of(r.txid, utxos, tip),
                    RestoreOrphans::Defer => noted.push(r.txid),
                },
                Err(_) => {
                    if !self.undone_replacements.is_empty() {
                        noted.extend(self.restore_conflicts(utxos, tip, orphans));
                    }
                    let id = victims[i].compute_txid();
                    self.kept_heights.remove(&id);
                    if !self.graph.contains(&id) {
                        self.trust_kept.remove(&id);
                    }
                }
            }
        }
        noted
    }

    /// Re-accept conflicts a failed commit already removed.
    #[doc(hidden)]
    pub fn restore_undone(&mut self, utxos: &impl UtxoProvider, tip: ChainTipCtx) {
        let _ = self.restore_conflicts(utxos, tip, RestoreOrphans::Promote);
    }

    /// Like [`Self::restore_undone`]. `Defer` returns the restored txids
    /// instead of starting another orphan walk.
    #[doc(hidden)]
    pub fn restore_conflicts(
        &mut self,
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
        orphans: RestoreOrphans,
    ) -> Vec<Txid> {
        let victims = std::mem::take(&mut self.undone_replacements);
        let accept_secs = std::mem::take(&mut self.undone_accept_secs);
        self.restore_victims(&victims, &accept_secs, utxos, tip, orphans)
    }

    /// Drop one live tx from the graph and `pwrite` its slot DEAD. No `fdatasync`.
    #[doc(hidden)]
    pub fn unlink_txid(&mut self, txid: &Txid, removal: Removal) -> Result<(), AcceptError> {
        let mut batch = RemovalBatch::default();
        let unlinked = self.unlink_deferred(txid, removal, &mut batch);
        self.graph.finish_removals(batch);
        unlinked
    }

    /// [`Self::unlink_txid`] that leaves the cluster re-index to `batch`.
    fn unlink_deferred(
        &mut self,
        txid: &Txid,
        removal: Removal,
        batch: &mut RemovalBatch,
    ) -> Result<(), AcceptError> {
        let entry = self
            .graph
            .get(txid)
            .ok_or(AcceptError::NotFound(*txid))?
            .clone();
        let tx = self
            .bodies
            .get(txid)
            .cloned()
            .ok_or(AcceptError::Durable("body missing".into()))?;
        self.remember_extra_compact(&tx);
        self.store.mark_slot_dead(entry.slot)?;
        self.graph.remove_deferred(txid, &tx, batch);
        self.sequence.note_removed(*txid, entry.seq, removal);
        self.bodies.remove(txid);
        self.vin_aux.remove(txid);
        self.trust_kept.remove(txid);
        Ok(())
    }

    /// Durable remove one live tx (confirm / RBF / eviction).
    ///
    /// An `Err` from the death mark comes back after the graph entry is
    /// gone. The death stays queued, and the next persist publishes it.
    pub fn remove_txid(&mut self, txid: &Txid, removal: Removal) -> Result<(), AcceptError> {
        self.unlink_txid(txid, removal)?;
        self.store.sync_deaths()?;
        Ok(())
    }

    /// Remove `txid` and live mempool txs that spend it, without syncing.
    /// The spenders leave with the same `removal`.
    #[doc(hidden)]
    pub fn unlink_tree(&mut self, txid: &Txid, removal: Removal) -> Vec<Txid> {
        let n_out = self
            .get_tx(txid)
            .map(|tx| tx.output.len() as u32)
            .unwrap_or(0);
        let spent: Vec<OutPoint> = (0..n_out)
            .map(|vout| OutPoint { txid: *txid, vout })
            .collect();
        let mut gone = self.unlink_conflicts(&spent, removal);
        if self.unlink_txid(txid, removal).is_ok() {
            gone.push(*txid);
        }
        gone
    }

    /// Remove `txid` and live mempool txs that spend it (1p1c child-fail rollback).
    ///
    /// Returns every txid dropped (spenders first, then `txid` if it was live).
    pub fn remove_txid_tree(&mut self, txid: &Txid, removal: Removal) -> Vec<Txid> {
        let gone = self.unlink_tree(txid, removal);
        let _ = self.store.sync_deaths();
        gone
    }

    /// Remove all txs that appear in a confirmed block (coinbase ignored if present).
    ///
    /// Missing mempool entries are skipped (already not in pool). Returns how many removed.
    /// May trigger compaction when DEAD slots dominate.
    ///
    /// Also drops orphanage entries whose txid the block confirms (not ones
    /// that only conflict with it), and best-effort re-accepts orphans whose parent just confirmed (caller must
    /// pass a UTXO view that includes the new tip — use `remove_for_block_with_utxo`).
    pub fn remove_for_block(&mut self, block_txids: &[Txid]) -> Result<usize, AcceptError> {
        self.remove_for_block_with_utxo(
            block_txids,
            &MapUtxoProvider {
                map: std::collections::HashMap::new(),
            },
            ChainTipCtx::default(),
        )
    }

    /// Remove live graph entries listed in `txids` (no orphan promote).
    ///
    /// One slots `fdatasync`, then one `meta` sync, for every tx this call drops.
    pub fn remove_live_txids(
        &mut self,
        txids: &[Txid],
        removal: Removal,
    ) -> Result<usize, AcceptError> {
        let stripped = self.unlink_listed(txids, removal);
        let _ = self.store.sync_deaths();
        let n = stripped?;
        if n > 0 {
            let _ = self.maybe_compact();
            let _ = self.store.persist_if_dirty();
        }
        Ok(n)
    }

    /// `pwrite` DEAD for each live id. Does not sync.
    #[doc(hidden)]
    pub fn unlink_listed(
        &mut self,
        txids: &[Txid],
        removal: Removal,
    ) -> Result<usize, AcceptError> {
        let mut batch = RemovalBatch::default();
        let unlinked = self.unlink_listed_in(txids, removal, &mut batch);
        self.graph.finish_removals(batch);
        unlinked
    }

    /// [`Self::unlink_listed`] that leaves the cluster re-index to `batch`.
    /// Stops at the first failed unlink.
    fn unlink_listed_in(
        &mut self,
        txids: &[Txid],
        removal: Removal,
        batch: &mut RemovalBatch,
    ) -> Result<usize, AcceptError> {
        let mut n = 0usize;
        for txid in txids {
            if self.graph.contains(txid) {
                self.unlink_deferred(txid, removal, batch)?;
                n += 1;
            }
        }
        Ok(n)
    }

    /// Confirmed ids plus live txs that spend `spent`, then one death sync.
    pub fn remove_block_txids(
        &mut self,
        txids: &[Txid],
        spent: &[OutPoint],
    ) -> Result<(usize, Vec<Txid>), AcceptError> {
        // One batch for both phases: a cluster that lost a confirmed tx and
        // a conflict is indexed once. A failed confirmed phase still evicts
        // the conflicts before the error returns.
        let mut batch = RemovalBatch::default();
        let stripped =
            self.unlink_listed_in(txids, Removal::Committed(RemovalReason::Block), &mut batch);
        let gone = self.unlink_conflicts_in(
            spent,
            Removal::Committed(RemovalReason::Conflict),
            &mut batch,
        );
        self.graph.finish_removals(batch);
        let _ = self.store.sync_deaths();
        let n = stripped?;
        if n > 0 || !gone.is_empty() {
            let _ = self.maybe_compact();
            let _ = self.store.persist_if_dirty();
        }
        Ok((n, gone))
    }

    /// Remove the block's confirmed txs, then promote orphans of confirmed
    /// parents via `utxos`.
    pub fn remove_for_block_with_utxo(
        &mut self,
        block_txids: &[Txid],
        utxos: &impl UtxoProvider,
        tip: ChainTipCtx,
    ) -> Result<usize, AcceptError> {
        let n = self.remove_live_txids(block_txids, Removal::Committed(RemovalReason::Block))?;
        for txid in block_txids {
            self.promote_orphans_of(*txid, utxos, tip);
        }
        self.orphanage.erase_for_block(block_txids);
        Ok(n)
    }

    /// Drop live txs (and their descendants) that spend `spent` outpoints.
    ///
    /// A confirmed block that double-spends mempool txs does not list those
    /// txs in `txdata`; `remove_for_block` alone would leave them hanging.
    pub fn evict_conflicts_with(&mut self, spent: &[OutPoint]) -> Vec<Txid> {
        let out = self.unlink_conflicts(spent, Removal::Committed(RemovalReason::Conflict));
        let _ = self.store.sync_deaths();
        if !out.is_empty() {
            let _ = self.maybe_compact();
            let _ = self.store.persist_if_dirty();
        }
        out
    }

    /// Drop live txs (and their descendants) that spend `spent`. No sync.
    #[doc(hidden)]
    pub fn unlink_conflicts(&mut self, spent: &[OutPoint], removal: Removal) -> Vec<Txid> {
        let mut batch = RemovalBatch::default();
        let out = self.unlink_conflicts_in(spent, removal, &mut batch);
        self.graph.finish_removals(batch);
        out
    }

    /// [`Self::unlink_conflicts`] that leaves the cluster re-index to `batch`.
    fn unlink_conflicts_in(
        &mut self,
        spent: &[OutPoint],
        removal: Removal,
        batch: &mut RemovalBatch,
    ) -> Vec<Txid> {
        let mut direct = Vec::new();
        for op in spent {
            if let Some(c) = self.graph.conflict_txid(op) {
                direct.push(c);
            }
        }
        if direct.is_empty() {
            return Vec::new();
        }
        let set = self.graph.conflict_set(&direct);
        let mut out = Vec::new();
        for id in set {
            if self.unlink_deferred(&id, removal, batch).is_ok() {
                out.push(id);
            }
        }
        out
    }

    pub fn orphan_count(&self) -> usize {
        self.orphanage.len()
    }

    pub fn extra_compact_txs(&self) -> impl Iterator<Item = &Transaction> {
        self.extra_compact.iter().map(|(_, tx)| tx)
    }

    /// Recently seen body for BIP152 extra fill (compact prefill / blocktxn / strip).
    pub fn remember_extra_compact(&mut self, tx: &Transaction) {
        self.note_extra(tx);
    }

    pub fn accept_failure_record(tx: &Transaction, e: &AcceptError) -> Option<AcceptFailureRecord> {
        match e {
            AcceptError::InputsDuplicate
            | AcceptError::Coinbase
            | AcceptError::CheckTransaction(_) => {
                Some(AcceptFailureRecord::Invalid(tx.compute_txid()))
            }
            AcceptError::Script(s) if !tx_has_witness(tx) && !s.witness_stripped => {
                Some(AcceptFailureRecord::Invalid(tx.compute_txid()))
            }
            // Kept for BIP152 compact-block fill only (never 1p1c).
            AcceptError::Policy("min relay fee") | AcceptError::Policy("mempool min fee") => {
                Some(AcceptFailureRecord::Extra)
            }
            _ => None,
        }
    }

    pub fn apply_accept_failure(&mut self, tx: &Transaction, rec: AcceptFailureRecord) {
        match rec {
            AcceptFailureRecord::Invalid(txid) => self.note_invalid(txid),
            AcceptFailureRecord::Extra => self.note_extra(tx),
        }
    }

    pub fn note_accept_failure(&mut self, tx: &Transaction, e: &AcceptError) {
        if let Some(rec) = Self::accept_failure_record(tx, e) {
            self.apply_accept_failure(tx, rec);
        }
    }

    #[doc(hidden)]
    pub fn note_invalid(&mut self, txid: Txid) {
        if self.recent_invalid.len() >= RECENT_INVALID_CAP {
            return;
        }
        self.recent_invalid.insert(txid);
    }

    #[doc(hidden)]
    pub fn note_extra(&mut self, tx: &Transaction) {
        if tx.is_coinbase() {
            return;
        }
        // BIP144 encoding length. `total_size` is that length and does not
        // allocate the encoding. The cap below counts the same bytes.
        let size = tx.total_size();
        if size > EXTRA_COMPACT_BYTES {
            return;
        }
        let txid = tx.compute_txid();
        let mut dropped = 0usize;
        self.extra_compact.retain(|(id, old)| {
            if *id != txid {
                return true;
            }
            dropped = dropped.saturating_add(old.total_size());
            false
        });
        self.extra_compact_bytes = self.extra_compact_bytes.saturating_sub(dropped);
        while self.extra_compact.len() >= EXTRA_COMPACT_CAP
            || self.extra_compact_bytes.saturating_add(size) > EXTRA_COMPACT_BYTES
        {
            let Some((_, old)) = self.extra_compact.pop_front() else {
                break;
            };
            self.extra_compact_bytes = self.extra_compact_bytes.saturating_sub(old.total_size());
        }
        self.extra_compact.push_back((txid, tx.clone()));
        self.extra_compact_bytes = self.extra_compact_bytes.saturating_add(size);
    }

    /// Test-introspection lookup into `extra_compact` (no longer used for 1p1c).
    #[doc(hidden)]
    pub fn extra_by_txid(&self, txid: Txid) -> Option<&Transaction> {
        self.extra_compact
            .iter()
            .find(|(id, _)| *id == txid)
            .map(|(_, tx)| tx)
    }

    /// Whether `parent`'s own modified fee (with `fee_delta` sat) meets the
    /// current mempool fee floor. Used when a peer resends a previously
    /// reconsiderable parent after the rolling floor has decayed, so normal
    /// lone admission admits it without rolling back on a weak child.
    #[doc(hidden)]
    pub fn parent_clears_floor(
        &self,
        parent: &Transaction,
        utxos: &impl UtxoProvider,
        fee_delta: i64,
    ) -> bool {
        if policy::dust_vouts(parent).next().is_some() {
            return false;
        }
        let prev: Option<Vec<TxOut>> = parent
            .input
            .iter()
            .map(|i| {
                let op = i.previous_output;
                self.bodies
                    .get(&op.txid)
                    .and_then(|tx| tx.output.get(op.vout as usize))
                    .cloned()
                    .or_else(|| utxos.get_coin(&op).map(|c| c.txout))
            })
            .collect();
        let Some(prev) = prev else {
            return false;
        };
        let Some((fee, weight)) =
            fee_and_adjusted_weight(parent, &prev, self.graph.bytes_per_sigop())
        else {
            return false;
        };
        let floor = self.mempool_min_fee_sat_kvb();
        policy::meets_min_relay_fee_at(policy::modified_fee_sat(fee, fee_delta), weight, floor)
    }

    /// Combined parent+child modified fee must meet the mempool fee floor,
    /// the rolling minimum and the static min relay feerate included. Core
    /// sums the package's modified fees and runs `CheckFeeRate` on them once
    /// (`validation.cpp:1495-1508`); a package member skips the individual
    /// check (`validation.cpp:945`), so a parent below either floor enters
    /// when the package clears it. `fee_deltas` are the parent's and the
    /// child's `prioritisetransaction` deltas (sat); the sum is signed, as
    /// Core's `CAmount`. Prevouts resolve from live mempool parents or
    /// confirmed `utxos`, so 1p1c works on top of already-pooled ancestors.
    #[doc(hidden)]
    pub fn package_clears_floor(
        &self,
        parent: &Transaction,
        child: &Transaction,
        utxos: &impl UtxoProvider,
        fee_deltas: (i64, i64),
    ) -> PackageFloorCheck {
        let bps = self.graph.bytes_per_sigop();
        let pid = parent.compute_txid();
        let resolve = |op: OutPoint| {
            self.bodies
                .get(&op.txid)
                .and_then(|tx| tx.output.get(op.vout as usize))
                .cloned()
                .or_else(|| utxos.get_coin(&op).map(|c| c.txout))
        };
        let mut p_prev = Vec::with_capacity(parent.input.len());
        for i in &parent.input {
            let op = i.previous_output;
            let Some(out) = resolve(op) else {
                return PackageFloorCheck::MissingPrevout(op);
            };
            p_prev.push(out);
        }
        let mut c_prev = Vec::with_capacity(child.input.len());
        for i in &child.input {
            let op = i.previous_output;
            let resolved = if op.txid == pid {
                parent.output.get(op.vout as usize).cloned()
            } else {
                resolve(op)
            };
            let Some(out) = resolved else {
                return PackageFloorCheck::MissingPrevout(op);
            };
            c_prev.push(out);
        }
        let (Some((pf, pw)), Some((cf, cw))) = (
            fee_and_adjusted_weight(parent, &p_prev, bps),
            fee_and_adjusted_weight(child, &c_prev, bps),
        ) else {
            return PackageFloorCheck::NegativeFee;
        };
        let modified =
            i128::from(pf) + i128::from(cf) + i128::from(fee_deltas.0) + i128::from(fee_deltas.1);
        if modified < 0 {
            return PackageFloorCheck::BelowFloor;
        }
        let modified = u64::try_from(modified).unwrap_or(u64::MAX);
        // Core's package size is the sum of each member's vsize
        // (`m_total_vsize`, `validation.cpp:1493-1494`), not the vsize of the
        // summed weight.
        let vsize = policy::vbytes_ceil(pw).saturating_add(policy::vbytes_ceil(cw));
        if policy::meets_min_relay_fee_at(
            modified,
            vsize.saturating_mul(4),
            self.mempool_min_fee_sat_kvb(),
        ) {
            PackageFloorCheck::Clears
        } else {
            PackageFloorCheck::BelowFloor
        }
    }

    /// Fill sigop cost for entries migrated from schema ≤ 2 (open-time pass).
    ///
    /// Prevouts resolve from live parents or `utxos`. Entries whose prevouts
    /// no longer resolve, or whose cost cannot fit a block, are evicted
    /// (with spenders). Filled costs are written back to the durable record.
    pub fn recompute_missing_sigops(&mut self, utxos: &impl UtxoProvider) {
        let ids: Vec<Txid> = self
            .graph
            .iter()
            .filter(|(_, e)| e.sigop_cost == u64::MAX)
            .map(|(t, _)| *t)
            .collect();
        for id in ids {
            let Some(tx) = self.get_tx(&id).cloned() else {
                continue;
            };
            let prevouts: Option<Vec<TxOut>> = tx
                .input
                .iter()
                .map(|inp| {
                    let op = inp.previous_output;
                    match self.graph.creator(&op) {
                        Some(p) => self
                            .get_tx(&p)
                            .and_then(|t| t.output.get(op.vout as usize))
                            .cloned(),
                        None => utxos.get_coin(&op).map(|c| c.txout),
                    }
                })
                .collect();
            let slot = self.graph.get(&id).map(|e| e.slot);
            match (
                prevouts.map(|p| block_fit_sigop_cost(&tx, &p, self.graph.block_reserved_sigops())),
                slot,
            ) {
                (Some(Ok(cost)), Some(slot)) => {
                    self.graph.set_sigop_cost(&id, cost);
                    if let Err(e) = self.store.set_sigop_cost(slot, cost) {
                        rbitcoin_log::warn!("mempool: sigops write-back {id}: {e}");
                    }
                }
                _ => {
                    let gone = self.unlink_tree(&id, Removal::Undo);
                    rbitcoin_log::info!(
                        "mempool: sigops recompute evicted {id} ({} with spenders): inputs gone or cost over block budget",
                        gone.len()
                    );
                }
            }
        }
        let _ = self.store.sync_deaths();
    }

    /// True when a live non-trust entry has no evidence covering the pool's
    /// current rules. Those entries are excluded from templates and block
    /// connect script skips until the startup recheck refreshes them.
    pub fn has_unchecked_entries(&self) -> bool {
        let rules = self.rules;
        self.graph.iter().any(|(id, e)| {
            !self.trust_kept.contains(id)
                && !e.checked.is_some_and(|checked| checked.covers(&rules))
        })
    }

    /// Mark `txid` checked under `rules` if its witness identity still matches.
    /// Updates a changed sigop cost in the graph and durable record. Returns
    /// whether the entry was present and marked.
    pub fn mark_checked(
        &mut self,
        txid: &Txid,
        wtxid: &Wtxid,
        rules: rbitcoin_consensus::TxRules,
        sigop_cost: u64,
    ) -> bool {
        let Some(entry) = self.graph.get(txid) else {
            return false;
        };
        if entry.wtxid != *wtxid || self.trust_kept.contains(txid) {
            return false;
        }
        let slot = entry.slot;
        if entry.sigop_cost != sigop_cost {
            self.graph.set_sigop_cost(txid, sigop_cost);
            if let Err(e) = self.store.set_sigop_cost(slot, sigop_cost) {
                rbitcoin_log::warn!("mempool: sigops write-back {txid}: {e}");
            }
        }
        self.graph.set_checked(txid, Some(rules));
        true
    }

    /// Remove a rechecked entry and its descendants if its witness identity
    /// still matches. Returns every txid that left the graph.
    pub fn drop_recheck_failure(&mut self, txid: &Txid, wtxid: &Wtxid) -> Vec<Txid> {
        let Some(entry) = self.graph.get(txid) else {
            return Vec::new();
        };
        if entry.wtxid != *wtxid || self.trust_kept.contains(txid) {
            return Vec::new();
        }
        self.remove_txid_tree(txid, Removal::Committed(RemovalReason::Reorg))
    }

    /// Lookup a live body (for tests / Electrum unconf).
    pub fn get_tx(&self, txid: &Txid) -> Option<&Transaction> {
        self.bodies.get(txid).map(|a| a.as_ref())
    }

    /// Packed vin aux for a live tx (SH reindex / purge). Empty if unknown.
    pub fn vin_aux(&self, txid: &Txid) -> &[VinAux] {
        self.vin_aux.get(txid).map_or(&[], Vec::as_slice)
    }

    #[doc(hidden)]
    pub fn vin_aux_from_prep(tx: &Transaction, prep: &PreparedAdmit) -> Vec<VinAux> {
        tx.input
            .iter()
            .enumerate()
            .map(|(i, inp)| {
                let script_hash = prep
                    .prevouts
                    .get(i)
                    .map(|o| rbitcoin_store::script_hash(o.script_pubkey.as_bytes()));
                let create_fk = prep
                    .chain_coins
                    .get(i)
                    .and_then(|c| c.as_ref())
                    .and_then(|c| c.create_fk);
                VinAux {
                    prev_txid: inp.previous_output.txid,
                    vout: inp.previous_output.vout,
                    script_hash,
                    create_fk,
                }
            })
            .collect()
    }

    /// This node's own block budget (GBT / `generate`): template weight and
    /// the admission sigop reserve, with a `-blockmintxfee` floor.
    pub fn template_budget(&self, min_sat_kvb: u64) -> SelectBudget {
        SelectBudget {
            max_weight_wu: TxGraph::template_tx_weight(),
            reserved_sigops: self.graph.block_reserved_sigops(),
            min_sat_kvb,
        }
    }

    /// Mining-order live txs that fit `budget` (best chunks first) with
    /// `prioritisetransaction` deltas, each with its [`Selected`] meta.
    ///
    /// RAM trade: the bodies are the pool's own `Arc`s, not copies. A caller
    /// that holds one past eviction or replacement keeps that body alive.
    pub fn select_block_template(
        &self,
        budget: SelectBudget,
        delta: impl Fn(Txid) -> i64,
    ) -> Vec<(Arc<Transaction>, Selected)> {
        let rules = self.rules;
        self.graph
            .select_block_template(budget, delta, |id| {
                self.trust_kept.contains(id)
                    || !self
                        .graph
                        .get(id)
                        .and_then(|e| e.checked)
                        .is_some_and(|checked| checked.covers(&rules))
            })
            .into_iter()
            .filter_map(|s| self.bodies.get(&s.txid).map(|tx| (Arc::clone(tx), s)))
            .collect()
    }
}

/// BIP125-style full-RBF fee check (no signaling required — Libre full RBF).
///
/// Requires strictly higher absolute fee over the **conflict set** (incl.
/// descendants), a strictly higher true feerate, and the incremental relay
/// fee on replacement vsize. Feerate is `new_fee * old_vsize > old_fee *
/// new_vsize` in `u128`, so a replacement that lands in the same whole
/// sat/kvB bucket still pays when its real rate is higher, including when
/// either product exceeds `u64::MAX`.
pub fn rbf_pays_for_replacement(
    new_fee: u64,
    new_weight: u64,
    old_fee: u64,
    old_weight: u64,
) -> bool {
    if new_fee <= old_fee {
        return false;
    }
    let new_v = policy::vbytes_ceil(new_weight);
    let old_v = policy::vbytes_ceil(old_weight);
    if new_v == 0 || old_v == 0 {
        return false;
    }
    if u128::from(new_fee) * u128::from(old_v) <= u128::from(old_fee) * u128::from(new_v) {
        return false;
    }
    let inc = new_v
        .saturating_mul(INCREMENTAL_RELAY_FEE_RATE_SAT_PER_KVB)
        .saturating_add(999)
        / 1000;
    new_fee.saturating_sub(old_fee) >= inc
}

/// Pure replace-by-fee-rate (Libre Relay): `new_rate ≥ 1.25 × direct_conflict_rate`.
///
/// Uses only **direct** conflict fee/weight (not the full descendant set), so a
/// high-feerate replacement can unpin low-feerate descendant packages.
///
/// Integer form: `new_fee * DEN * direct_vsize ≥ direct_fee * NUM * new_vsize`
/// with `NUM/DEN = 5/4`.
pub fn pure_rbfr_pays(new_fee: u64, new_weight: u64, direct_fee: u64, direct_weight: u64) -> bool {
    // `(weight + 3) / 4` is 0 only at weight 0, so the vsize check is the zero guard.
    let new_v = policy::vbytes_ceil(new_weight);
    let old_v = policy::vbytes_ceil(direct_weight);
    if new_v == 0 || old_v == 0 {
        return false;
    }
    // A 0-fee parent compares as `0 >= 0` and would replace any other 0-fee
    // direct conflict, deleting that conflict's children. Non-zero rates
    // keep `>=`, including an exact 1.25× boundary.
    if new_fee == 0 {
        return false;
    }
    u128::from(new_fee) * u128::from(RBFR_RATIO_DEN) * u128::from(old_v)
        >= u128::from(direct_fee) * u128::from(RBFR_RATIO_NUM) * u128::from(new_v)
}

/// Admit replacement if BIP125-style rules **or** pure RBFR (Libre).
pub fn rbf_allows_replacement(
    new_fee: u64,
    new_weight: u64,
    conflict_fee: u64,
    conflict_weight: u64,
    direct_fee: u64,
    direct_weight: u64,
) -> bool {
    rbf_pays_for_replacement(new_fee, new_weight, conflict_fee, conflict_weight)
        || pure_rbfr_pays(new_fee, new_weight, direct_fee, direct_weight)
}

/// Whether this eviction logs a bump. The floor is assigned either way.
fn rolling_min_bumped(next: u64, prev: u64) -> bool {
    next > prev
}
