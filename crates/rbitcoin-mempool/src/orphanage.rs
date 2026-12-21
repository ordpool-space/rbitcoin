//! Transaction orphanage for txs missing in-mempool / chain parents.
//!
//! Weight budget: 404_000 WU reserved per peer × 25-peer budget → ~10.1M WU
//! unique orphans; unique-count cap 3000; global latency-score cap 3000
//! (`1` per announcement plus `vin.len() / 10` per unique orphan). Per-tx max
//! 404_000 WU.
//!
//! Eviction: Core `TxOrphanage` DoS-score eviction drops the oldest
//! announcement (`seq`) from the highest DoS-score peer across the latency,
//! count, and weight caps, so honest peers' orphans survive floods. Anonymous
//! orphans (no peer announcer) are evicted first, oldest first, at count or
//! weight caps before any DoS-score eviction.
//!
//! Promotion: orphans stay in `by_wtxid` in place (`claim: Some(token)`) while
//! being re-evaluated instead of moving to a shadow table, so disconnects,
//! evictions, co-announcers, and concurrent parent arrivals (`recheck`) all
//! operate on one source of truth.
//!
//! Keyed by wtxid, as Core since bitcoin/bitcoin#30000: two witnesses of one
//! txid are two orphans. Lookups by txid go through the txid index.

use bitcoin::{Transaction, Txid, Wtxid};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};

/// Reserved orphan weight per peer.
pub const ORPHAN_RESERVED_WEIGHT_PER_PEER: u64 = 404_000;
/// Peer multiplier for a fixed global weight budget.
pub const ORPHAN_PEER_BUDGET: u64 = 25;
/// Global unique orphan weight cap (404k × 25 ≈ 10.1M WU).
pub const DEFAULT_ORPHAN_MAX_WEIGHT: u64 = ORPHAN_RESERVED_WEIGHT_PER_PEER * ORPHAN_PEER_BUDGET;
/// Secondary unique-count cap.
pub const DEFAULT_ORPHAN_MAX_COUNT: usize = 3_000;
/// Global announcement latency-score cap (Core `DEFAULT_MAX_GLOBAL_LATENCY_SCORE`).
pub const DEFAULT_ORPHAN_MAX_LATENCY_SCORE: u64 = 3_000;
/// Refuse orphans heavier than a standard tx.
pub const MAX_ORPHAN_TX_WEIGHT: u64 = 404_000;
/// Drop an orphan this long after it was parked. Not a knob.
pub const ORPHAN_EXPIRE_MS: u64 = 20 * 60 * 1000;
/// Shortest gap between two INFO eviction summaries.
#[doc(hidden)]
pub const EVICTION_SUMMARY_MS: u64 = 60 * 1000;

/// Orphans removed to make room or by age since the last INFO summary.
#[derive(Debug, Default, Clone, Copy)]
struct EvictionTally {
    /// The announcing peer was over [`ORPHAN_RESERVED_WEIGHT_PER_PEER`].
    per_peer: u64,
    /// The orphanage was at its latency, weight, or count cap.
    global: u64,
    /// Parked for [`ORPHAN_EXPIRE_MS`].
    expired: u64,
}

impl EvictionTally {
    fn total(&self) -> u64 {
        self.per_peer + self.global + self.expired
    }
}

#[derive(Clone, Copy)]
enum EvictReason {
    PeerReserve(u64),
    GlobalCap,
    Expired,
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct OrphanEntry {
    pub tx: Transaction,
    pub txid: Txid,
    pub weight: u64,
    /// Extra DoS latency score for wide inputs (`vin.len() / 10`), charged once
    /// globally per unique peer-announced orphan and once per announcer peer.
    input_score: u64,
    /// Parent txids it waits on: absent from the mempool and chain when it
    /// was parked. One may be pooled since, when this orphan's own txid is
    /// pooled too and promote left it parked.
    pub missing: BTreeSet<Txid>,
    /// P2P peer ids that announced this orphan, mapped to monotonic announcement `seq`.
    pub announcers: BTreeMap<u64, u64>,
    pub arrived_ms: u64,
    /// Nonzero token while a promotion loop has claimed this orphan for
    /// re-evaluation, preventing a stale finish from clobbering a later claim
    /// after eviction and re-park.
    pub(crate) claim: Option<NonZeroU64>,
    /// Another missing parent arrived while `claim` was set; `finish_promote`
    /// returns the orphan to the caller for an immediate re-check.
    recheck: bool,
}

/// One parked orphan (tx + announcer peer ids).
#[derive(Debug, Clone)]
pub struct OrphanSnapshot {
    pub tx: Transaction,
    pub announcers: Vec<u64>,
    /// Nonzero promotion claim token from [`Orphanage::claim_children_of`].
    /// Zero for non-claim snapshots such as [`Orphanage::snapshot`].
    pub claim: u64,
}

/// Result reported back to [`Orphanage::finish_promote`] after re-evaluating a
/// claimed orphan. All three variants require the matching claim token so a
/// stale completion after eviction and re-park is a no-op.
#[derive(Debug, Clone)]
pub enum PromoteOutcome {
    /// Entered the mempool: remove the claimed entry.
    Admitted,
    /// Still missing parents: update `missing` in place and re-deliver if
    /// another parent arrived mid-flight (`recheck`).
    StillMissing(BTreeSet<Txid>),
    /// Rejected without entering: remove the claimed entry.
    Rejected,
}

/// Side pool of not-yet-acceptable txs waiting on parent(s).
#[derive(Debug, Default)]
pub struct Orphanage {
    pub by_wtxid: HashMap<Wtxid, OrphanEntry>,
    /// txid → every parked witness of it, oldest first.
    pub by_txid: HashMap<Txid, Vec<Wtxid>>,
    /// parent txid → orphan children waiting on it.
    pub by_parent: HashMap<Txid, HashSet<Wtxid>>,
    /// Insertion order, oldest first: each key of `by_wtxid` once. Used for
    /// `snapshot()` order and anonymous-orphan eviction fallback.
    pub fifo: VecDeque<Wtxid>,
    pub total_weight: u64,
    /// Announced weight per peer.
    peer_weight: HashMap<u64, u64>,
    /// Per-peer `(seq, wtxid)` index for O(log N) oldest-`seq` eviction.
    peer_seqs: HashMap<u64, BTreeSet<(u64, Wtxid)>>,
    /// Per-peer latency score (`sum(1 + input_score)` across announcements).
    peer_latency_score: HashMap<u64, u64>,
    /// Global latency score (`total announcements + sum(input_score)` across
    /// unique peer-announced orphans).
    total_latency_score: u64,
    /// Count of parked orphans with no peer announcer (`announcers.is_empty()`).
    anon_count: usize,
    /// Next monotonic announcement sequence number.
    next_seq: u64,
    max_weight: u64,
    max_count: usize,
    /// Wtxids an admit in progress judges itself, with a count per caller.
    /// Promotion and 1p1c pairing leave a held orphan parked. A leaf lock
    /// of its own, so an [`OrphanHold`] releases without the pool lock.
    held: Arc<Mutex<HashMap<Wtxid, u32>>>,
    evicted: EvictionTally,
    /// When the first eviction in [`Self::evicted`] was summarized for.
    evicted_since_ms: Option<u64>,
    /// When the last INFO summary went out.
    summary_at_ms: Option<u64>,
}

/// One [`Orphanage::hold`] of a wtxid. Dropping it releases the hold.
#[must_use = "the hold ends when this guard drops"]
#[derive(Debug)]
pub struct OrphanHold {
    held: Arc<Mutex<HashMap<Wtxid, u32>>>,
    wtxid: Wtxid,
}

impl Drop for OrphanHold {
    fn drop(&mut self) {
        let mut held = lock_held(&self.held);
        if let Some(n) = held.get_mut(&self.wtxid) {
            *n -= 1;
            if *n == 0 {
                held.remove(&self.wtxid);
            }
        }
    }
}

/// The held set stays usable after a holder panicked under its lock.
fn lock_held(held: &Mutex<HashMap<Wtxid, u32>>) -> std::sync::MutexGuard<'_, HashMap<Wtxid, u32>> {
    held.lock().unwrap_or_else(|e| e.into_inner())
}

fn tx_input_score(tx: &Transaction) -> u64 {
    (tx.input.len() / 10) as u64
}

impl Orphanage {
    pub fn new() -> Self {
        Self::with_limits(DEFAULT_ORPHAN_MAX_WEIGHT, DEFAULT_ORPHAN_MAX_COUNT)
    }

    pub fn with_limits(max_weight: u64, max_count: usize) -> Self {
        Self {
            by_wtxid: HashMap::new(),
            by_txid: HashMap::new(),
            by_parent: HashMap::new(),
            fifo: VecDeque::new(),
            total_weight: 0,
            peer_weight: HashMap::new(),
            peer_seqs: HashMap::new(),
            peer_latency_score: HashMap::new(),
            total_latency_score: 0,
            anon_count: 0,
            next_seq: 0,
            max_weight: max_weight.max(MAX_ORPHAN_TX_WEIGHT),
            max_count: max_count.max(1),
            held: Arc::new(Mutex::new(HashMap::new())),
            evicted: EvictionTally::default(),
            evicted_since_ms: None,
            summary_at_ms: None,
        }
    }

    pub fn len(&self) -> usize {
        self.by_wtxid.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_wtxid.is_empty()
    }

    pub fn total_weight(&self) -> u64 {
        self.total_weight
    }

    #[cfg(feature = "testutil")]
    #[doc(hidden)]
    pub fn total_latency_score(&self) -> u64 {
        self.total_latency_score
    }

    #[cfg(feature = "testutil")]
    #[doc(hidden)]
    pub fn peer_latency_score(&self, peer: u64) -> u64 {
        self.peer_latency_score.get(&peer).copied().unwrap_or(0)
    }

    #[cfg(feature = "testutil")]
    #[doc(hidden)]
    pub fn anon_count(&self) -> usize {
        self.anon_count
    }

    /// `peer`'s `(seq, wtxid)` eviction index, oldest first.
    #[cfg(feature = "testutil")]
    #[doc(hidden)]
    pub fn peer_seq_rows(&self, peer: u64) -> Vec<(u64, Wtxid)> {
        self.peer_seqs
            .get(&peer)
            .map(|rows| rows.iter().copied().collect())
            .unwrap_or_default()
    }

    /// The active promotion claim of `wtxid`, `0` when unclaimed or absent.
    #[cfg(feature = "testutil")]
    #[doc(hidden)]
    pub fn claim_of(&self, wtxid: &Wtxid) -> u64 {
        self.by_wtxid
            .get(wtxid)
            .and_then(|e| e.claim)
            .map_or(0, NonZeroU64::get)
    }

    /// Any witness of `txid` is parked.
    pub fn contains(&self, txid: &Txid) -> bool {
        self.by_txid.contains_key(txid)
    }

    pub fn contains_wtxid(&self, wtxid: &Wtxid) -> bool {
        self.by_wtxid.contains_key(wtxid)
    }

    /// True while a promotion loop holds an active claim on `wtxid`.
    pub fn is_in_flight(&self, wtxid: &Wtxid) -> bool {
        self.by_wtxid.get(wtxid).is_some_and(|e| e.claim.is_some())
    }

    /// Core `TxOrphanage::HaveTxFromPeer`: `wtxid` is parked and `peer`
    /// already announced it.
    pub fn has_announcer_for(&self, wtxid: &Wtxid, peer: u64) -> bool {
        self.by_wtxid
            .get(wtxid)
            .is_some_and(|e| e.announcers.contains_key(&peer))
    }

    /// Unique parent txids referenced by a parked orphan's inputs, without
    /// cloning the transaction (Core `GetUniqueParents`).
    pub fn input_parents_of(&self, wtxid: &Wtxid) -> Vec<Txid> {
        let Some(entry) = self.by_wtxid.get(wtxid) else {
            return Vec::new();
        };
        let mut parents: Vec<Txid> = entry
            .tx
            .input
            .iter()
            .map(|inp| inp.previous_output.txid)
            .collect();
        parents.sort_unstable();
        parents.dedup();
        parents
    }

    pub fn missing_of(&self, wtxid: &Wtxid) -> Option<&BTreeSet<Txid>> {
        self.by_wtxid.get(wtxid).map(|e| &e.missing)
    }

    pub fn txs(&self) -> impl Iterator<Item = &Transaction> {
        self.by_wtxid.values().map(|e| &e.tx)
    }

    fn alloc_seq(&mut self) -> u64 {
        self.next_seq = self.next_seq.wrapping_add(1);
        if self.next_seq == 0 {
            self.next_seq = 1;
        }
        self.next_seq
    }

    fn alloc_claim(&mut self) -> NonZeroU64 {
        NonZeroU64::new(self.alloc_seq()).expect("alloc_seq skips zero")
    }

    /// Insert (or add `from` as announcer if already parked).
    pub fn insert_from(
        &mut self,
        tx: Transaction,
        missing: BTreeSet<Txid>,
        from: Option<u64>,
    ) -> bool {
        self.insert_from_at(tx, missing, from, crate::accept::unix_ms())
    }

    /// [`Self::insert_from`] at an explicit unix millisecond clock.
    ///
    /// Each eviction it causes is a DEBUG line. An INFO summary of the
    /// evictions since the last one follows at most every
    /// [`EVICTION_SUMMARY_MS`], so an operator sees them at the default level.
    pub fn insert_from_at(
        &mut self,
        tx: Transaction,
        missing: BTreeSet<Txid>,
        from: Option<u64>,
        now_ms: u64,
    ) -> bool {
        let parked = self.park(tx, missing, from, now_ms);
        self.summarize_evictions(now_ms);
        parked
    }

    fn park(
        &mut self,
        tx: Transaction,
        missing: BTreeSet<Txid>,
        from: Option<u64>,
        now_ms: u64,
    ) -> bool {
        if missing.is_empty() {
            return false;
        }
        self.expire(now_ms);
        let txid = tx.compute_txid();
        let wtxid = tx.compute_wtxid();
        if self.by_wtxid.contains_key(&wtxid) {
            if let Some(peer) = from {
                self.add_announcer(&wtxid, peer);
            }
            return false;
        }
        let weight = tx.weight().to_wu();
        if weight > MAX_ORPHAN_TX_WEIGHT {
            return false;
        }
        if let Some(peer) = from {
            while self.peer_orphan_weight(peer).saturating_add(weight)
                > ORPHAN_RESERVED_WEIGHT_PER_PEER
            {
                if !self.evict_one_from_peer(peer) {
                    return false;
                }
            }
        }
        // At the count or weight cap, DoS eviction may strip multiple
        // announcements from multi-announcer orphans before an orphan is freed
        // (matching Core).
        while !self.by_wtxid.is_empty()
            && (self.by_wtxid.len() >= self.max_count
                || self.total_weight.saturating_add(weight) > self.max_weight)
        {
            if !self.evict_global_one() {
                break;
            }
        }
        if self.by_wtxid.len() >= self.max_count {
            return false;
        }
        // Room left is the cap minus what is already parked. A tx that lands
        // on the cap still fits; one past it does not.
        if self.max_weight.saturating_sub(self.total_weight) < weight {
            return false;
        }
        for p in &missing {
            self.by_parent.entry(*p).or_default().insert(wtxid);
        }
        let input_score = tx_input_score(&tx);
        let mut announcers = BTreeMap::new();
        let seq = from.map(|_| self.alloc_seq());
        if let (Some(peer), Some(seq)) = (from, seq) {
            announcers.insert(peer, seq);
        }
        self.by_txid.entry(txid).or_default().push(wtxid);
        self.by_wtxid.insert(
            wtxid,
            OrphanEntry {
                tx,
                txid,
                weight,
                input_score,
                missing,
                announcers,
                arrived_ms: now_ms,
                claim: None,
                recheck: false,
            },
        );
        self.fifo.push_back(wtxid);
        self.total_weight = self.total_weight.saturating_add(weight);
        if let (Some(peer), Some(seq)) = (from, seq) {
            self.index_peer_seq(peer, seq, wtxid);
            self.add_peer_accounting(peer, weight, input_score, true);
            self.evict_over_latency_cap();
        } else {
            self.anon_count += 1;
        }
        self.by_wtxid.contains_key(&wtxid)
    }

    #[doc(hidden)]
    pub fn expire(&mut self, now_ms: u64) {
        let stale: Vec<Wtxid> = self
            .by_wtxid
            .iter()
            .filter(|(_, e)| now_ms.saturating_sub(e.arrived_ms) >= ORPHAN_EXPIRE_MS)
            .map(|(wtxid, _)| *wtxid)
            .collect();
        for wtxid in stale {
            if let Some(e) = self.remove_entry(&wtxid) {
                self.note_evicted(&e.txid, &wtxid, EvictReason::Expired);
            }
        }
    }

    fn note_evicted(&mut self, txid: &Txid, wtxid: &Wtxid, reason: EvictReason) {
        match reason {
            EvictReason::PeerReserve(peer) => {
                self.evicted.per_peer += 1;
                rbitcoin_log::debug!(
                    Txrelay,
                    "orphanage: evicted {txid} (wtxid={wtxid}), peer={peer} over its reserve"
                );
            }
            EvictReason::GlobalCap => {
                self.evicted.global += 1;
                rbitcoin_log::debug!(
                    Txrelay,
                    "orphanage: evicted {txid} (wtxid={wtxid}), orphanage full"
                );
            }
            EvictReason::Expired => {
                self.evicted.expired += 1;
                rbitcoin_log::debug!(Txrelay, "orphanage: expired {txid} (wtxid={wtxid})");
            }
        }
    }

    /// Emit the INFO summary of the evictions since the last one, once
    /// [`EVICTION_SUMMARY_MS`] has passed since that one. Every insert calls
    /// it, and so does the mempool's periodic expiry tick, so evictions that
    /// fall inside the window still get their line when no orphan follows.
    #[doc(hidden)]
    pub fn summarize_evictions(&mut self, now_ms: u64) {
        let total = self.evicted.total();
        if total == 0 {
            return;
        }
        let since = *self.evicted_since_ms.get_or_insert(now_ms);
        if self
            .summary_at_ms
            .is_some_and(|at| now_ms.saturating_sub(at) < EVICTION_SUMMARY_MS)
        {
            return;
        }
        let EvictionTally {
            per_peer,
            global,
            expired,
        } = self.evicted;
        let secs = now_ms.saturating_sub(since) / 1000;
        rbitcoin_log::info!(
            "orphanage: evicted {total} orphans in the last {secs} s (per-peer reserve {per_peer}, full {global}, expired {expired})"
        );
        self.evicted = EvictionTally::default();
        self.evicted_since_ms = None;
        self.summary_at_ms = Some(now_ms);
    }

    fn index_peer_seq(&mut self, peer: u64, seq: u64, wtxid: Wtxid) {
        self.peer_seqs.entry(peer).or_default().insert((seq, wtxid));
    }

    fn unindex_peer_seq(&mut self, peer: u64, seq: u64, wtxid: &Wtxid) {
        if let Some(rows) = self.peer_seqs.get_mut(&peer) {
            rows.remove(&(seq, *wtxid));
            if rows.is_empty() {
                self.peer_seqs.remove(&peer);
            }
        }
    }

    fn add_peer_accounting(&mut self, peer: u64, weight: u64, input_score: u64, first: bool) {
        let w = self.peer_weight.entry(peer).or_default();
        *w = w.saturating_add(weight);
        let lat = self.peer_latency_score.entry(peer).or_default();
        *lat = lat.saturating_add(1 + input_score);
        let global_delta = 1 + if first { input_score } else { 0 };
        self.total_latency_score = self.total_latency_score.saturating_add(global_delta);
    }

    fn sub_peer_accounting(&mut self, peer: u64, weight: u64, input_score: u64, last: bool) {
        let next_w = self
            .peer_weight
            .get(&peer)
            .copied()
            .unwrap_or(0)
            .saturating_sub(weight);
        if next_w == 0 {
            self.peer_weight.remove(&peer);
        } else {
            self.peer_weight.insert(peer, next_w);
        }
        let next_lat = self
            .peer_latency_score
            .get(&peer)
            .copied()
            .unwrap_or(0)
            .saturating_sub(1 + input_score);
        if next_lat == 0 {
            self.peer_latency_score.remove(&peer);
        } else {
            self.peer_latency_score.insert(peer, next_lat);
        }
        let global_delta = 1 + if last { input_score } else { 0 };
        self.total_latency_score = self.total_latency_score.saturating_sub(global_delta);
    }

    #[doc(hidden)]
    pub fn peer_orphan_weight(&self, peer: u64) -> u64 {
        self.peer_weight.get(&peer).copied().unwrap_or(0)
    }

    /// Core `GetDosScore` scaled by `ORPHAN_RESERVED_WEIGHT_PER_PEER *
    /// DEFAULT_ORPHAN_MAX_LATENCY_SCORE` so comparison is exact integer math:
    /// `max(weight / reserve, latency / (max_latency / peer_count))`.
    fn peer_dos_score(&self, peer: u64) -> u128 {
        let peer_count = self.peer_latency_score.len().max(1) as u128;
        let weight = self.peer_orphan_weight(peer) as u128;
        let latency = self.peer_latency_score.get(&peer).copied().unwrap_or(0) as u128;
        let mem_score = weight * (DEFAULT_ORPHAN_MAX_LATENCY_SCORE as u128);
        let lat_score = latency * peer_count * (ORPHAN_RESERVED_WEIGHT_PER_PEER as u128);
        mem_score.max(lat_score)
    }

    /// Drop `peer` from its own oldest announcement (`seq`). The tx stays when
    /// another peer still announces it; only that peer's accounting is released.
    #[doc(hidden)]
    pub fn evict_one_from_peer(&mut self, peer: u64) -> bool {
        self.evict_one_from_peer_with_reason(peer, EvictReason::PeerReserve(peer))
    }

    fn evict_one_from_peer_with_reason(&mut self, peer: u64, reason: EvictReason) -> bool {
        let Some(&(_, wtxid)) = self.peer_seqs.get(&peer).and_then(|rows| rows.first()) else {
            return false;
        };
        let txid = self.by_wtxid.get(&wtxid).map(|e| e.txid);
        let removed = self.remove_announcer(&wtxid, peer);
        if let Some(txid) = txid.filter(|_| !self.by_wtxid.contains_key(&wtxid)) {
            self.note_evicted(&txid, &wtxid, reason);
        }
        removed
    }

    fn evict_dosiest_peer(&mut self) -> bool {
        let victim = self.peer_latency_score.keys().copied().max_by_key(|&peer| {
            let lat = self.peer_latency_score.get(&peer).copied().unwrap_or(0);
            (self.peer_dos_score(peer), lat, peer)
        });
        let Some(victim) = victim else {
            return false;
        };
        self.evict_one_from_peer_with_reason(victim, EvictReason::GlobalCap)
    }

    fn evict_over_latency_cap(&mut self) {
        while self.total_latency_score > DEFAULT_ORPHAN_MAX_LATENCY_SCORE {
            if !self.evict_dosiest_peer() {
                break;
            }
        }
    }

    fn evict_global_one(&mut self) -> bool {
        if self.anon_count > 0 {
            if let Some(wtxid) = self
                .fifo
                .iter()
                .find(|w| {
                    self.by_wtxid
                        .get(*w)
                        .is_some_and(|e| e.announcers.is_empty())
                })
                .copied()
            {
                if let Some(e) = self.remove_entry(&wtxid) {
                    self.note_evicted(&e.txid, &wtxid, EvictReason::GlobalCap);
                }
                return true;
            }
        }
        self.evict_dosiest_peer()
    }

    /// Drop `peer` from `wtxid`'s announcers and erase the orphan when
    /// `peer` was its last announcer.
    pub fn remove_announcer(&mut self, wtxid: &Wtxid, peer: u64) -> bool {
        let Some(e) = self.by_wtxid.get(wtxid) else {
            return false;
        };
        let Some(&seq) = e.announcers.get(&peer) else {
            return false;
        };
        if e.announcers.len() == 1 {
            self.remove_wtxid(wtxid);
            return true;
        }
        let weight = e.weight;
        let input_score = e.input_score;
        if let Some(e) = self.by_wtxid.get_mut(wtxid) {
            e.announcers.remove(&peer);
        }
        self.unindex_peer_seq(peer, seq, wtxid);
        self.sub_peer_accounting(peer, weight, input_score, false);
        true
    }

    /// Remove one parked tx and return it. `None` when it is not parked.
    pub fn remove_wtxid(&mut self, wtxid: &Wtxid) -> Option<Transaction> {
        self.remove_entry(wtxid).map(|e| e.tx)
    }

    fn remove_entry(&mut self, wtxid: &Wtxid) -> Option<OrphanEntry> {
        let e = self.unlink(wtxid)?;
        for p in &e.missing {
            self.unlink_parent(p, wtxid);
        }
        Some(e)
    }

    /// Drop `wtxid` from every index but `by_parent`, the insertion order
    /// included, so a later park of the same wtxid is the newest.
    fn unlink(&mut self, wtxid: &Wtxid) -> Option<OrphanEntry> {
        let e = self.by_wtxid.remove(wtxid)?;
        self.fifo.retain(|w| w != wtxid);
        if let Some(versions) = self.by_txid.get_mut(&e.txid) {
            versions.retain(|w| w != wtxid);
            if versions.is_empty() {
                self.by_txid.remove(&e.txid);
            }
        }
        self.total_weight = self.total_weight.saturating_sub(e.weight);
        if e.announcers.is_empty() {
            self.anon_count = self.anon_count.saturating_sub(1);
        } else {
            let mut remaining = e.announcers.len();
            for (&peer, &seq) in &e.announcers {
                remaining -= 1;
                self.unindex_peer_seq(peer, seq, wtxid);
                self.sub_peer_accounting(peer, e.weight, e.input_score, remaining == 0);
            }
        }
        Some(e)
    }

    fn unlink_parent(&mut self, parent: &Txid, wtxid: &Wtxid) {
        if let Some(set) = self.by_parent.get_mut(parent) {
            set.remove(wtxid);
            if set.is_empty() {
                self.by_parent.remove(parent);
            }
        }
    }

    /// Keep `wtxid` out of promotion and 1p1c pairing until the returned
    /// guard drops, also when the holder unwinds or its future is dropped.
    /// Holds nest.
    pub fn hold(&self, wtxid: Wtxid) -> OrphanHold {
        *lock_held(&self.held).entry(wtxid).or_default() += 1;
        OrphanHold {
            held: Arc::clone(&self.held),
            wtxid,
        }
    }

    pub fn is_held(&self, wtxid: &Wtxid) -> bool {
        lock_held(&self.held).contains_key(wtxid)
    }

    /// Claim orphans waiting on `parent` for in-place promotion (Core
    /// `AddChildrenToWorkSet`). Orphans stay in `by_wtxid` with a nonzero
    /// `claim` token until [`Self::finish_promote`] settles them, so
    /// disconnects, evictions, and co-announcers all operate on one source of
    /// truth.
    ///
    /// A child already claimed is marked `recheck = true` instead of being
    /// claimed twice. A child whose txid `pooled` already holds stays parked.
    pub fn claim_children_of(
        &mut self,
        parent: &Txid,
        pooled: impl Fn(&Txid) -> bool,
    ) -> Vec<OrphanSnapshot> {
        let Some(children) = self.by_parent.get(parent) else {
            return Vec::new();
        };
        let candidates: Vec<Wtxid> = children.iter().copied().collect();
        let mut out = Vec::with_capacity(candidates.len());
        for cid in candidates {
            let held = self.is_held(&cid);
            let Some(e) = self.by_wtxid.get(&cid) else {
                continue;
            };
            if pooled(&e.txid) {
                continue;
            }
            if e.claim.is_some() {
                if let Some(e) = self.by_wtxid.get_mut(&cid) {
                    e.recheck = true;
                }
                continue;
            }
            if held {
                continue;
            }
            let token = self.alloc_claim();
            let Some(e) = self.by_wtxid.get_mut(&cid) else {
                continue;
            };
            e.claim = Some(token);
            e.recheck = false;
            out.push(OrphanSnapshot {
                tx: e.tx.clone(),
                announcers: e.announcers.keys().copied().collect(),
                claim: token.get(),
            });
        }
        out
    }

    /// Settle an in-place promotion claimed by [`Self::claim_children_of`].
    /// No-op unless `claim` matches the entry's active claim token. Returns
    /// `Some(snapshot)` when another missing parent arrived while the orphan
    /// was in flight (either marked `recheck` or newly linked while already
    /// `pooled`), so the caller immediately re-evaluates it.
    pub fn finish_promote(
        &mut self,
        wtxid: &Wtxid,
        claim: u64,
        outcome: PromoteOutcome,
        pooled: impl Fn(&Txid) -> bool,
    ) -> Option<OrphanSnapshot> {
        let token = NonZeroU64::new(claim)?;
        if !self
            .by_wtxid
            .get(wtxid)
            .is_some_and(|e| e.claim == Some(token))
        {
            return None;
        }
        match outcome {
            PromoteOutcome::Admitted | PromoteOutcome::Rejected => {
                self.remove_wtxid(wtxid);
                None
            }
            PromoteOutcome::StillMissing(new_missing) => {
                if new_missing.is_empty() {
                    self.remove_wtxid(wtxid);
                    return None;
                }
                let old_missing = self.by_wtxid.get(wtxid)?.missing.clone();
                let mut newly_pooled = false;
                for p in old_missing.difference(&new_missing) {
                    self.unlink_parent(p, wtxid);
                }
                for p in new_missing.difference(&old_missing) {
                    self.by_parent.entry(*p).or_default().insert(*wtxid);
                    if pooled(p) {
                        newly_pooled = true;
                    }
                }
                let e = self.by_wtxid.get_mut(wtxid)?;
                e.missing = new_missing;
                if std::mem::take(&mut e.recheck) || newly_pooled {
                    Some(OrphanSnapshot {
                        tx: e.tx.clone(),
                        announcers: e.announcers.keys().copied().collect(),
                        claim: token.get(),
                    })
                } else {
                    e.claim = None;
                    None
                }
            }
        }
    }

    /// Core `Find1P1CPackage`: erase each of `peer`'s orphans of `parent`
    /// whose txid `pooled` already holds.
    pub fn erase_pooled_children(
        &mut self,
        parent: &Txid,
        peer: u64,
        pooled: impl Fn(&Txid) -> bool,
    ) {
        let Some(children) = self.by_parent.get(parent) else {
            return;
        };
        let gone: Vec<Wtxid> = children
            .iter()
            .filter(|w| {
                self.by_wtxid
                    .get(*w)
                    .is_some_and(|e| e.announcers.contains_key(&peer) && pooled(&e.txid))
            })
            .copied()
            .collect();
        for w in &gone {
            self.remove_wtxid(w);
        }
    }

    pub fn announcers_of(&self, wtxid: &Wtxid) -> Vec<u64> {
        self.by_wtxid
            .get(wtxid)
            .map(|e| e.announcers.keys().copied().collect())
            .unwrap_or_default()
    }

    pub fn has_announcer(&self, peer: u64) -> bool {
        self.peer_seqs.contains_key(&peer)
    }

    pub fn add_announcer(&mut self, wtxid: &Wtxid, peer: u64) -> bool {
        let (weight, input_score) = {
            let Some(e) = self.by_wtxid.get(wtxid) else {
                return false;
            };
            if e.announcers.contains_key(&peer) {
                return false;
            }
            (e.weight, e.input_score)
        };
        while self.peer_orphan_weight(peer).saturating_add(weight) > ORPHAN_RESERVED_WEIGHT_PER_PEER
        {
            if !self.evict_one_from_peer(peer) {
                return false;
            }
        }
        let seq = self.alloc_seq();
        let was_anon = {
            let Some(e) = self.by_wtxid.get_mut(wtxid) else {
                return false;
            };
            let was_empty = e.announcers.is_empty();
            if e.announcers.insert(peer, seq).is_some() {
                return false;
            }
            was_empty
        };
        if was_anon {
            self.anon_count = self.anon_count.saturating_sub(1);
        }
        self.index_peer_seq(peer, seq, *wtxid);
        self.add_peer_accounting(peer, weight, input_score, was_anon);
        self.evict_over_latency_cap();
        self.has_announcer_for(wtxid, peer)
    }

    /// Drop `peer` as announcer; erase orphans with no remaining announcers.
    pub fn erase_for_peer(&mut self, peer: u64) {
        let wtxids: Vec<Wtxid> = self
            .peer_seqs
            .get(&peer)
            .map(|rows| rows.iter().map(|&(_, w)| w).collect())
            .unwrap_or_default();
        for wtxid in wtxids {
            self.remove_announcer(&wtxid, peer);
        }
    }

    pub fn snapshot(&self) -> Vec<OrphanSnapshot> {
        let mut out = Vec::with_capacity(self.fifo.len());
        for wtxid in &self.fifo {
            if let Some(e) = self.by_wtxid.get(wtxid) {
                out.push(OrphanSnapshot {
                    tx: e.tx.clone(),
                    announcers: e.announcers.keys().copied().collect(),
                    claim: 0,
                });
            }
        }
        out
    }

    /// Drop orphans that are themselves included in a confirmed block.
    ///
    /// Children of confirmed parents are **not** erased here — callers should
    /// `claim_children_of` and re-accept (Core `AddChildrenToWorkSet` path).
    /// Spending a parent in the block does not invalidate the orphan; the parent
    /// create is now a chain UTXO.
    pub fn erase_for_block(&mut self, block_txids: &[Txid]) {
        let drop: Vec<Wtxid> = block_txids
            .iter()
            .filter_map(|t| self.by_txid.get(t))
            .flatten()
            .copied()
            .collect();
        for w in drop {
            self.remove_wtxid(&w);
        }
    }
}
