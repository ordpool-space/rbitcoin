//! Transaction orphanage for txs missing in-mempool / chain parents.
//!
//! Weight budget: 404_000 WU reserved per peer × 25-peer budget → ~10.1M WU
//! unique orphans; unique-count cap 3000; global announcement latency-score cap
//! 3000 (`1` per announcement plus `vin.len() / 10` per unique orphan). Per-tx
//! max 404_000 WU.
//!
//! Eviction: DoS-score eviction (`max(mem/reserve, latency/(3000/peers))`)
//! when over the global latency-score, weight, or count caps (FIFO fallback
//! for anonymous orphans without announcers).
//!
//! Keyed by wtxid, as Core since bitcoin/bitcoin#30000: two witnesses of one
//! txid are two orphans. Lookups by txid go through the txid index.

use bitcoin::{Transaction, Txid, Wtxid};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

/// Reserved orphan weight per peer.
pub const ORPHAN_RESERVED_WEIGHT_PER_PEER: u64 = 404_000;
/// Peer multiplier for a fixed global weight budget.
pub const ORPHAN_PEER_BUDGET: u64 = 25;
/// Global unique orphan weight cap (404k × 25 ≈ 10.1M WU).
pub const DEFAULT_ORPHAN_MAX_WEIGHT: u64 = ORPHAN_RESERVED_WEIGHT_PER_PEER * ORPHAN_PEER_BUDGET;
/// Secondary unique-count cap.
pub const DEFAULT_ORPHAN_MAX_COUNT: usize = 3_000;
/// Global announcement latency-score cap (Core `DEFAULT_MAX_ORPHANAGE_LATENCY_SCORE`).
pub const DEFAULT_ORPHAN_MAX_LATENCY_SCORE: u64 = 3_000;
/// Input count per extra latency-score point (Core `TxOrphanageImpl`: `vin.len() / 10`).
const INPUTS_PER_LATENCY_SCORE: u64 = 10;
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
    /// The orphanage was at its weight or count cap.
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
    /// Parent txids it waits on: absent from the mempool and chain when it
    /// was parked. One may be pooled since, when this orphan's own txid is
    /// pooled too and promote left it parked.
    pub missing: BTreeSet<Txid>,
    /// P2P peer ids that announced this orphan → per-peer announcement sequence.
    pub announcers: BTreeMap<u64, u64>,
    pub arrived_ms: u64,
    /// Per-unique-orphan input latency score (`vin.len() / 10`).
    input_score: u64,
}

/// One parked orphan (tx + announcer peer ids).
#[derive(Debug, Clone)]
pub struct OrphanSnapshot {
    pub tx: Transaction,
    pub announcers: Vec<u64>,
    /// In-flight generation from `take_children_of`. Zero for any other snapshot.
    pub taken_gen: u64,
}

/// Side pool of not-yet-acceptable txs waiting on parent(s).
#[derive(Debug, Default)]
pub struct Orphanage {
    pub by_wtxid: HashMap<Wtxid, OrphanEntry>,
    /// txid → every parked witness of it, oldest first.
    pub by_txid: HashMap<Txid, Vec<Wtxid>>,
    /// parent txid → orphan children waiting on it.
    pub by_parent: HashMap<Txid, HashSet<Wtxid>>,
    /// Eviction order, oldest first: each key of `by_wtxid` once.
    pub fifo: VecDeque<Wtxid>,
    pub total_weight: u64,
    /// Announced weight per peer. Eviction reads this instead of scanning the set.
    peer_weight: HashMap<u64, u64>,
    /// Global announcement latency score across all `(orphan, announcer)` pairs.
    total_latency_score: u64,
    /// Per-peer announcement latency score. Used to evict from the DoSiest peer
    /// when any global cap is exceeded.
    peer_latency_score: HashMap<u64, u64>,
    max_weight: u64,
    max_count: usize,
    /// Orphans `take_children_of` removed and that are not parked or admitted
    /// yet, one record per take, keyed by its generation.
    ///
    /// A disconnect in that gap cannot see `by_wtxid`. It edits this map, and
    /// the repark uses the result instead of the announcer list from the take.
    taken: HashMap<u64, TakenOrphan>,
    /// Next generation for [`Self::taken`]. Zero is never assigned.
    next_taken_gen: u64,
    /// Next per-peer announcement sequence for [`OrphanEntry::announcers`].
    next_seq: u64,
    evicted: EvictionTally,
    /// When the first eviction in [`Self::evicted`] was summarized for.
    evicted_since_ms: Option<u64>,
    /// When the last INFO summary went out.
    summary_at_ms: Option<u64>,
}

/// Announcers (and their original per-peer sequence numbers) copied at take
/// time. `drop` means a disconnect or failed-pair cancellation dropped the
/// in-flight take.
#[derive(Clone, Debug)]
struct TakenOrphan {
    wtxid: Wtxid,
    announcers: BTreeMap<u64, u64>,
    drop: bool,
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
            total_latency_score: 0,
            peer_latency_score: HashMap::new(),
            max_weight: max_weight.max(MAX_ORPHAN_TX_WEIGHT),
            max_count: max_count.max(1),
            taken: HashMap::new(),
            next_taken_gen: 0,
            next_seq: 0,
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

    /// Any witness of `txid` is parked.
    pub fn contains(&self, txid: &Txid) -> bool {
        self.by_txid.contains_key(txid)
    }

    pub fn contains_wtxid(&self, wtxid: &Wtxid) -> bool {
        self.by_wtxid.contains_key(wtxid)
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
        let parked = self.park(tx, missing, from.map(|p| (p, None)), now_ms);
        self.summarize_evictions(now_ms);
        parked
    }

    /// Re-park a previously taken orphan preserving `from`'s original per-peer
    /// announcement sequence.
    pub(crate) fn insert_from_with_seq(
        &mut self,
        tx: Transaction,
        missing: BTreeSet<Txid>,
        from: (u64, u64),
    ) -> bool {
        let now_ms = crate::accept::unix_ms();
        let parked = self.park(tx, missing, Some((from.0, Some(from.1))), now_ms);
        self.summarize_evictions(now_ms);
        parked
    }

    fn park(
        &mut self,
        tx: Transaction,
        missing: BTreeSet<Txid>,
        from: Option<(u64, Option<u64>)>,
        now_ms: u64,
    ) -> bool {
        if missing.is_empty() {
            return false;
        }
        self.expire(now_ms);
        let txid = tx.compute_txid();
        let wtxid = tx.compute_wtxid();
        if self.by_wtxid.contains_key(&wtxid) {
            if let Some((peer, seq)) = from {
                self.add_announcer_inner(&wtxid, peer, seq);
            }
            return false;
        }
        let weight = tx.weight().to_wu();
        if weight > MAX_ORPHAN_TX_WEIGHT {
            return false;
        }
        if let Some((peer, _)) = from {
            while self.peer_orphan_weight(peer).saturating_add(weight)
                > ORPHAN_RESERVED_WEIGHT_PER_PEER
            {
                if !self.evict_one_from_peer(peer) {
                    return false;
                }
            }
        }
        while !self.by_wtxid.is_empty()
            && (self.by_wtxid.len() >= self.max_count
                || self.total_weight.saturating_add(weight) > self.max_weight)
        {
            if !self.evict_oldest() {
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
        let mut announcers = BTreeMap::new();
        if let Some((peer, explicit_seq)) = from {
            let seq = explicit_seq.unwrap_or_else(|| self.alloc_seq());
            announcers.insert(peer, seq);
        }
        let input_score = tx_input_latency_score(&tx);
        self.by_txid.entry(txid).or_default().push(wtxid);
        self.by_wtxid.insert(
            wtxid,
            OrphanEntry {
                tx,
                txid,
                weight,
                missing,
                announcers,
                arrived_ms: now_ms,
                input_score,
            },
        );
        self.fifo.push_back(wtxid);
        self.total_weight = self.total_weight.saturating_add(weight);
        if let Some((peer, _)) = from {
            self.add_peer_accounting(peer, weight, input_score, true);
            self.evict_over_latency_cap();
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

    fn alloc_seq(&mut self) -> u64 {
        self.next_seq = self.next_seq.wrapping_add(1);
        if self.next_seq == 0 {
            self.next_seq = 1;
        }
        self.next_seq
    }

    fn add_peer_accounting(
        &mut self,
        peer: u64,
        weight: u64,
        input_score: u64,
        first_announcer: bool,
    ) {
        let w = self.peer_weight.entry(peer).or_default();
        *w = w.saturating_add(weight);
        let peer_delta = input_score.saturating_add(1);
        let s = self.peer_latency_score.entry(peer).or_default();
        *s = s.saturating_add(peer_delta);
        let global_delta = if first_announcer { peer_delta } else { 1 };
        self.total_latency_score = self.total_latency_score.saturating_add(global_delta);
    }

    fn sub_peer_accounting(
        &mut self,
        peer: u64,
        weight: u64,
        input_score: u64,
        last_announcer: bool,
    ) {
        let next = self
            .peer_weight
            .get(&peer)
            .copied()
            .unwrap_or(0)
            .saturating_sub(weight);
        if next == 0 {
            self.peer_weight.remove(&peer);
        } else {
            self.peer_weight.insert(peer, next);
        }
        let peer_delta = input_score.saturating_add(1);
        let next_score = self
            .peer_latency_score
            .get(&peer)
            .copied()
            .unwrap_or(0)
            .saturating_sub(peer_delta);
        if next_score == 0 {
            self.peer_latency_score.remove(&peer);
        } else {
            self.peer_latency_score.insert(peer, next_score);
        }
        let global_delta = if last_announcer { peer_delta } else { 1 };
        self.total_latency_score = self.total_latency_score.saturating_sub(global_delta);
    }

    /// Core `GetDosScore` in exact integer arithmetic: max of normalized
    /// memory usage (`peer_weight / reserve`) and normalized latency score
    /// (`peer_latency / (DEFAULT_ORPHAN_MAX_LATENCY_SCORE / peer_count)`).
    fn peer_dos_score(&self, peer: u64) -> u128 {
        let peer_count = self.peer_latency_score.len().max(1) as u128;
        let mem_scaled =
            (self.peer_orphan_weight(peer) as u128) * (DEFAULT_ORPHAN_MAX_LATENCY_SCORE as u128);
        let lat_scaled = (self.peer_latency_score.get(&peer).copied().unwrap_or(0) as u128)
            * peer_count
            * (ORPHAN_RESERVED_WEIGHT_PER_PEER as u128);
        mem_scaled.max(lat_scaled)
    }

    fn evict_dosiest_peer(&mut self) -> bool {
        let Some((&victim, _)) = self
            .peer_latency_score
            .iter()
            .max_by_key(|(&peer, &score)| (self.peer_dos_score(peer), score, peer))
        else {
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

    #[doc(hidden)]
    pub fn unaccount(&mut self, e: &OrphanEntry) {
        self.total_weight = self.total_weight.saturating_sub(e.weight);
        let mut remaining = e.announcers.len();
        for &peer in e.announcers.keys() {
            remaining -= 1;
            self.sub_peer_accounting(peer, e.weight, e.input_score, remaining == 0);
        }
    }

    #[doc(hidden)]
    pub fn peer_orphan_weight(&self, peer: u64) -> u64 {
        self.peer_weight.get(&peer).copied().unwrap_or(0)
    }

    #[doc(hidden)]
    pub fn announcers_within_reserve(&self, wtxid: &Wtxid) -> bool {
        let Some(e) = self.by_wtxid.get(wtxid) else {
            return false;
        };
        if e.announcers.is_empty() {
            return false;
        }
        e.announcers
            .keys()
            .any(|p| self.peer_orphan_weight(*p) <= ORPHAN_RESERVED_WEIGHT_PER_PEER)
    }

    /// Drop `peer` from the oldest orphan it announced. The tx stays when
    /// another peer still announces it; only that peer's weight is released.
    #[doc(hidden)]
    pub fn evict_one_from_peer(&mut self, peer: u64) -> bool {
        self.evict_one_from_peer_with_reason(peer, EvictReason::PeerReserve(peer))
    }

    fn evict_one_from_peer_with_reason(&mut self, peer: u64, reason: EvictReason) -> bool {
        let victim = self
            .fifo
            .iter()
            .find(|wtxid| {
                self.by_wtxid
                    .get(*wtxid)
                    .is_some_and(|e| e.announcers.contains_key(&peer))
            })
            .copied();
        let Some(wtxid) = victim else {
            return false;
        };
        let txid = self.by_wtxid.get(&wtxid).map(|e| e.txid);
        let removed = self.remove_announcer(&wtxid, peer);
        if let Some(txid) = txid.filter(|_| !self.by_wtxid.contains_key(&wtxid)) {
            self.note_evicted(&txid, &wtxid, reason);
        }
        removed
    }

    /// Drop `peer` from `wtxid`'s announcers and erase the orphan when
    /// `peer` was its last announcer.
    pub fn remove_announcer(&mut self, wtxid: &Wtxid, peer: u64) -> bool {
        let (weight, input_score, last) = {
            let Some(e) = self.by_wtxid.get_mut(wtxid) else {
                return false;
            };
            if e.announcers.remove(&peer).is_none() {
                return false;
            }
            (e.weight, e.input_score, e.announcers.is_empty())
        };
        self.sub_peer_accounting(peer, weight, input_score, last);
        if last {
            self.remove_wtxid(wtxid);
        }
        true
    }

    #[doc(hidden)]
    pub fn evict_oldest(&mut self) -> bool {
        if self.evict_oldest_filtered(true) {
            return true;
        }
        // The reserve is a preference. Once only peer-announced orphans remain,
        // evict from the highest-DoS peer rather than FIFO so heavy peers
        // cannot displace a quiet peer's older orphan.
        if self.evict_dosiest_peer() {
            return true;
        }
        self.evict_oldest_filtered(false)
    }

    #[doc(hidden)]
    pub fn evict_oldest_filtered(&mut self, honor_reserve: bool) -> bool {
        let mut skipped = VecDeque::new();
        while let Some(wtxid) = self.fifo.pop_front() {
            if honor_reserve && self.announcers_within_reserve(&wtxid) {
                skipped.push_back(wtxid);
                continue;
            }
            if let Some(e) = self.remove_entry(&wtxid) {
                self.note_evicted(&e.txid, &wtxid, EvictReason::GlobalCap);
            }
            skipped.append(&mut self.fifo);
            self.fifo = skipped;
            return true;
        }
        self.fifo = skipped;
        false
    }

    /// Remove one parked tx and return it. `None` when it is not parked.
    pub fn remove_wtxid(&mut self, wtxid: &Wtxid) -> Option<Transaction> {
        self.remove_entry(wtxid).map(|e| e.tx)
    }

    /// Remove `wtxid` if parked and cancel any in-flight `take_children_of`
    /// record for it so a concurrent promotion cannot re-park a failed child.
    pub fn cancel_and_remove_wtxid(&mut self, wtxid: &Wtxid) -> Option<Transaction> {
        for taken in self.taken.values_mut() {
            if taken.wtxid == *wtxid {
                taken.announcers.clear();
                taken.drop = true;
            }
        }
        self.remove_wtxid(wtxid)
    }

    fn remove_entry(&mut self, wtxid: &Wtxid) -> Option<OrphanEntry> {
        let e = self.unlink(wtxid)?;
        for p in &e.missing {
            self.unlink_parent(p, wtxid);
        }
        Some(e)
    }

    /// Drop `wtxid` from every index but `by_parent`, the eviction order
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
        self.unaccount(&e);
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

    /// Take all orphans that listed `parent` as missing (for re-accept).
    ///
    /// The announcer list comes with the transaction. A child that still
    /// misses another parent is parked again under those same peers.
    ///
    /// A child whose txid `pooled` already holds stays parked: it cannot
    /// enter. Core leaves such an orphan when it entered the mempool other
    /// than by relay (an RPC package), or when a version with a different
    /// witness entered. `Find1P1CPackage`, a block, or expiry erases it.
    pub fn take_children_of(
        &mut self,
        parent: &Txid,
        pooled: impl Fn(&Txid) -> bool,
    ) -> Vec<OrphanSnapshot> {
        let Some(children) = self.by_parent.remove(parent) else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(children.len());
        let mut stay = HashSet::new();
        for cid in children {
            if self.by_wtxid.get(&cid).is_some_and(|e| pooled(&e.txid)) {
                stay.insert(cid);
                continue;
            }
            if let Some(e) = self.unlink(&cid) {
                for p in &e.missing {
                    if p != parent {
                        self.unlink_parent(p, &cid);
                    }
                }
                let peers: Vec<u64> = e.announcers.keys().copied().collect();
                let gen = self.alloc_taken_gen();
                self.taken.insert(
                    gen,
                    TakenOrphan {
                        wtxid: cid,
                        announcers: e.announcers,
                        drop: false,
                    },
                );
                out.push(OrphanSnapshot {
                    tx: e.tx,
                    announcers: peers,
                    taken_gen: gen,
                });
            }
        }
        if !stay.is_empty() {
            self.by_parent.insert(*parent, stay);
        }
        out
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

    fn alloc_taken_gen(&mut self) -> u64 {
        self.next_taken_gen = self.next_taken_gen.wrapping_add(1);
        if self.next_taken_gen == 0 {
            self.next_taken_gen = 1;
        }
        self.next_taken_gen
    }

    /// Consume take `gen`'s record and return the `(peer, seq)` pairs to park
    /// under, preserving each peer's original announcement sequence.
    /// Empty means the orphan never had an announcer.
    ///
    /// `None` when the last announcer disconnected while the orphan was out,
    /// or when `gen` is not an open take.
    pub(crate) fn claim_taken(&mut self, gen: u64) -> Option<Vec<(u64, u64)>> {
        let taken = self.taken.remove(&gen)?;
        (!taken.drop).then(|| taken.announcers.into_iter().collect())
    }

    /// Drop take `gen`'s record: its orphan was admitted, or rejected without
    /// a repark. Another take of the same orphan keeps its own record.
    pub fn forget_taken_gen(&mut self, gen: u64) {
        self.taken.remove(&gen);
    }

    pub fn announcers_of(&self, wtxid: &Wtxid) -> Vec<u64> {
        self.by_wtxid
            .get(wtxid)
            .map(|e| e.announcers.keys().copied().collect())
            .unwrap_or_default()
    }

    pub fn has_announcer(&self, peer: u64) -> bool {
        self.by_wtxid
            .values()
            .any(|e| e.announcers.contains_key(&peer))
            || self
                .taken
                .values()
                .any(|t| t.announcers.contains_key(&peer))
    }

    pub fn add_announcer(&mut self, wtxid: &Wtxid, peer: u64) -> bool {
        self.add_announcer_inner(wtxid, peer, None)
    }

    pub(crate) fn add_announcer_with_seq(&mut self, wtxid: &Wtxid, peer: u64, seq: u64) -> bool {
        self.add_announcer_inner(wtxid, peer, Some(seq))
    }

    fn add_announcer_inner(&mut self, wtxid: &Wtxid, peer: u64, explicit_seq: Option<u64>) -> bool {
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
        let seq = explicit_seq.unwrap_or_else(|| self.alloc_seq());
        let first_announcer = {
            let Some(e) = self.by_wtxid.get_mut(wtxid) else {
                return false;
            };
            let was_empty = e.announcers.is_empty();
            if e.announcers.insert(peer, seq).is_some() {
                return false;
            }
            was_empty
        };
        self.add_peer_accounting(peer, weight, input_score, first_announcer);
        self.evict_over_latency_cap();
        self.has_announcer_for(wtxid, peer)
    }

    /// Drop `peer` as announcer; erase orphans with no remaining announcers.
    ///
    /// Also edits orphans that are out for a promote. The repark reads that.
    pub fn erase_for_peer(&mut self, peer: u64) {
        let hit: Vec<(Wtxid, u64, u64, bool)> = self
            .by_wtxid
            .iter()
            .filter_map(|(wtxid, e)| {
                if !e.announcers.contains_key(&peer) {
                    return None;
                }
                Some((*wtxid, e.weight, e.input_score, e.announcers.len() == 1))
            })
            .collect();
        let mut drop = Vec::new();
        for (wtxid, weight, input_score, last) in hit {
            if let Some(e) = self.by_wtxid.get_mut(&wtxid) {
                e.announcers.remove(&peer);
            }
            self.sub_peer_accounting(peer, weight, input_score, last);
            if last {
                drop.push(wtxid);
            }
        }
        for w in drop {
            self.remove_wtxid(&w);
        }
        for taken in self.taken.values_mut() {
            if taken.announcers.remove(&peer).is_some() && taken.announcers.is_empty() {
                taken.drop = true;
            }
        }
    }

    pub fn snapshot(&self) -> Vec<OrphanSnapshot> {
        let mut out = Vec::with_capacity(self.fifo.len());
        for wtxid in &self.fifo {
            if let Some(e) = self.by_wtxid.get(wtxid) {
                out.push(OrphanSnapshot {
                    tx: e.tx.clone(),
                    announcers: e.announcers.keys().copied().collect(),
                    taken_gen: 0,
                });
            }
        }
        out
    }

    /// Drop orphans that are themselves included in a confirmed block.
    ///
    /// Children of confirmed parents are **not** erased here — callers should
    /// `take_children_of` and re-accept (Core `AddChildrenToWorkSet` path).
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

fn tx_input_latency_score(tx: &Transaction) -> u64 {
    tx.input.len() as u64 / INPUTS_PER_LATENCY_SCORE
}
