//! Missing-parent GETDATA tracker.
//!
//! One mutex owns the hash map and a per-peer time index. A heartbeat walks
//! only that peer's due entries. The cap is announcements per peer, as Core
//! `MAX_PEER_TX_ANNOUNCEMENTS`. There is no process-wide cap, so one peer's
//! rows never refuse another peer's. The table is at most the cap times the
//! live sessions, because `forget_peer` runs when a session unregisters.
//!
//! Every live peer can therefore wait on the same hashes. When a request
//! ends early, the work is a pass over that hash's rows and one index move
//! per waiter, with no scan of a waiter's other rows. A heartbeat scans at
//! most `MAX_DUE_SCAN_PER_TICK` due entries per peer and defers rows blocked
//! by an active in-flight request to that request's expiry (releasing them
//! early on `notfound` or resolution).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::num::NonZeroU64;
use std::ops::Bound;

use super::{
    GETDATA_TX_INTERVAL_SECS, MAX_PARENTS_PER_PARK, MAX_PEER_TX_REQUEST_IN_FLIGHT,
    NONPREF_PEER_TX_DELAY_SECS, OVERLOADED_PEER_TX_DELAY_SECS, TXID_RELAY_DELAY_SECS,
};

/// Announcements one peer may add. Past this the map does not grow.
pub const MAX_PARENT_ANN_PER_PEER: usize = 5_000;
/// Most due rows `ParentTracker::take_due` inspects for one peer per tick.
const MAX_DUE_SCAN_PER_TICK: usize = MAX_PARENTS_PER_PARK * 4;

/// An announcer, as Core's `TxDownloadConnectionInfo`, plus the one fact
/// about the rest of the node that `TXID_RELAY_DELAY` reads.
#[derive(Clone, Copy, Debug)]
pub struct InvSource {
    pub peer: u64,
    /// Core `fPreferredDownload`: an outbound peer, or one with `noban`.
    pub preferred: bool,
    /// Core `m_relay_permissions`. A peer that has it is never overloaded.
    pub relay_perm: bool,
    /// Core `m_num_wtxid_peers > 0`: a wtxid-relay peer is connected.
    pub wtxid_peers: bool,
}

impl InvSource {
    /// A peer with no relay permission, on a node with no wtxid-relay peer.
    pub fn new(peer: u64, preferred: bool) -> Self {
        Self {
            peer,
            preferred,
            relay_perm: false,
            wtxid_peers: false,
        }
    }
}

/// One parent GETDATA the sweep should send.
pub struct DueParent {
    pub hash: [u8; 32],
    pub wtxid: bool,
}

/// Whether a due announcement should still be requested or dropped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParentHave {
    /// Still needed: emit `getdata`.
    Need,
    /// Reconsiderable reject: drop ordinary rows of this kind, keeping
    /// `orphan_parent` rows intact.
    Reconsiderable,
    /// Already in mempool, orphanage, confirmed, or hard-rejected: drop every
    /// row of this kind (including `orphan_parent`) in one pass.
    Have,
}

/// Why `note_inv` did or did not ask this peer for the transaction now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParentNote {
    /// This peer holds the in-flight request. Send getdata now.
    RequestNow,
    /// Recorded, or already recorded. Another request for these bytes is
    /// in flight, or this peer's own request is already live or failed.
    Deferred,
    /// This peer's own counter is full.
    PeerCapped,
}

#[doc(hidden)]
pub struct ParentAnn {
    pub peer: u64,
    pub preferred: bool,
    pub reqtime: u64,
    /// Bucket in `due_by_peer` while this ann is waiting to be selected.
    pub due_at: Option<u64>,
    pub requested_until: Option<u64>,
    pub failed: bool,
    /// This announcement's getdata type. A wtxid inv does not retarget
    /// another peer's txid row.
    pub wtxid: bool,
    /// True when scheduled for orphan-parent resolution (rather than an
    /// ordinary txid `inv`), so [`ParentHave::Reconsiderable`] keeps it intact.
    pub orphan_parent: bool,
    /// When `schedule` upgrades an ordinary in-flight row to `orphan_parent`,
    /// re-arm it once if that prior request expires or gets `notfound` (never
    /// on a delivered-and-rejected `resolve(false)`). Ordinary `inv` rows are
    /// not re-asked on `notfound`, but an orphan child needs one fetch retry
    /// if the peer missed the parent while it was only an ordinary `inv`.
    pub rearm_after_inflight: bool,
    /// Announcement order across the tracker, set by [`ParentTracker::add_ann`].
    pub seq: u64,
}

#[doc(hidden)]
pub struct ParentSlot {
    pub anns: Vec<ParentAnn>,
    /// The earliest `requested_until` in `anns`. `take_due` skips a hash
    /// whose request is still in flight without reading its rows.
    pub inflight_until: Option<NonZeroU64>,
}

impl ParentSlot {
    /// Call after a row's `requested_until` changes or a row leaves.
    fn sync_inflight(&mut self) {
        self.inflight_until = self
            .anns
            .iter()
            .filter_map(|a| a.requested_until)
            .min()
            .and_then(NonZeroU64::new);
    }
}

/// The slots by hash. Code in this file reaches a hash's rows only through
/// this type. Each fetch of a slot is charged that slot's row count, so a
/// test can pin how often a call fetches the rows of one hash. A loop that
/// scans one fetched slot more than once is not counted.
mod slots {
    use super::{ParentAnn, ParentSlot};
    use std::cell::Cell;
    use std::collections::HashMap;
    use std::num::NonZeroU64;

    #[derive(Default)]
    pub struct Slots {
        map: HashMap<[u8; 32], ParentSlot>,
        steps: Cell<u64>,
    }

    impl Slots {
        fn count(&self, rows: usize) {
            self.steps.set(self.steps.get().wrapping_add(rows as u64));
        }

        /// Charges since the last call: a slot's row count per fetch or
        /// removal, one per [`Self::inflight_until`], and for
        /// [`Self::push`] one plus the rescan of a requested row.
        pub fn take_steps(&self) -> u64 {
            self.steps.replace(0)
        }

        pub fn get(&self, hash: &[u8; 32]) -> Option<&ParentSlot> {
            let slot = self.map.get(hash)?;
            self.count(slot.anns.len());
            Some(slot)
        }

        pub fn get_mut(&mut self, hash: &[u8; 32]) -> Option<&mut ParentSlot> {
            let slot = self.map.get_mut(hash)?;
            self.steps
                .set(self.steps.get().wrapping_add(slot.anns.len() as u64));
            Some(slot)
        }

        /// The slot's earliest request expiry, without its rows.
        pub fn inflight_until(&self, hash: &[u8; 32]) -> Option<NonZeroU64> {
            self.count(1);
            self.map.get(hash)?.inflight_until
        }

        /// Append a row. The slot is not handed out. A requested row
        /// rescans the slot for its earliest request and is charged for it.
        pub fn push(&mut self, hash: [u8; 32], ann: ParentAnn) {
            let requested = ann.requested_until.is_some();
            let slot = self.map.entry(hash).or_insert_with(|| ParentSlot {
                anns: Vec::with_capacity(1),
                inflight_until: None,
            });
            slot.anns.push(ann);
            let mut rows = 1;
            if requested {
                slot.sync_inflight();
                rows += slot.anns.len();
            }
            self.count(rows);
        }

        pub fn remove(&mut self, hash: &[u8; 32]) -> Option<ParentSlot> {
            let slot = self.map.remove(hash)?;
            self.count(slot.anns.len());
            Some(slot)
        }

        pub fn contains_key(&self, hash: &[u8; 32]) -> bool {
            self.map.contains_key(hash)
        }

        pub fn is_empty(&self) -> bool {
            self.map.is_empty()
        }

        pub fn iter(&self) -> impl Iterator<Item = (&[u8; 32], &ParentSlot)> {
            self.map.iter()
        }
    }
}
pub use slots::Slots;

/// One peer's rows by time: `(time, hash, wtxid)`, so a row is removed
/// without a scan. The kind is in the key because one peer can hold a txid
/// row and a wtxid row for the same hash at the same time.
pub type TimeIndex = HashMap<u64, BTreeSet<(u64, [u8; 32], bool)>>;

/// One peer's waiting rows: `(due time, seq, hash, wtxid)`. The sequence
/// lets [`ParentTracker::take_due`] return due rows in announcement order.
type DueIndex = HashMap<u64, BTreeSet<(u64, u64, [u8; 32], bool)>>;

/// Per-peer in-flight expiries for one hash (`txid` and `wtxid` rows may
/// coexist on the same 32-byte hash for a non-segwit transaction).
#[derive(Clone, Copy, Default)]
#[doc(hidden)]
pub struct InflightExps {
    pub txid: Option<u64>,
    pub wtxid: Option<u64>,
}

impl InflightExps {
    fn set(&mut self, wtxid: bool, exp: Option<u64>) {
        if wtxid {
            self.wtxid = exp;
        } else {
            self.txid = exp;
        }
    }

    fn is_empty(self) -> bool {
        self.txid.is_none() && self.wtxid.is_none()
    }

    fn entries(self) -> [(bool, Option<u64>); 2] {
        [(false, self.txid), (true, self.wtxid)]
    }
}

/// Hash map plus per-peer due and in-flight indexes. The indexes are one
/// entry per announcement and stop at the same caps (extra RAM, not a scan
/// of every peer on the heartbeat or a slot scan per duplicate `notfound`).
pub struct ParentTracker {
    pub by_hash: Slots,
    pub due_by_peer: DueIndex,
    pub inflight_by_peer: TimeIndex,
    /// Per-peer in-flight expiries keyed by hash, bounded by the same cap as
    /// `inflight_by_peer`, so `note_not_found` skips peers with no in-flight
    /// requests and non-inflight/duplicate hashes in O(1).
    pub inflight_exp_by_peer: HashMap<u64, HashMap<[u8; 32], InflightExps>>,
    pub hashes_by_peer: HashMap<u64, HashSet<[u8; 32]>>,
    pub ann_per_peer: HashMap<u64, usize>,
    /// Peers that took a row and have not been forgotten. Only these take a
    /// row as another transaction's announcer, so a row added after
    /// `forget_peer` cannot outlive its session.
    pub sessions: HashSet<u64>,
    pub announcements: usize,
    /// Next [`ParentAnn::seq`].
    next_seq: u64,
}

impl Default for ParentTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl ParentTracker {
    pub fn new() -> Self {
        Self {
            by_hash: Slots::default(),
            due_by_peer: HashMap::new(),
            inflight_by_peer: HashMap::new(),
            inflight_exp_by_peer: HashMap::new(),
            hashes_by_peer: HashMap::new(),
            ann_per_peer: HashMap::new(),
            sessions: HashSet::new(),
            announcements: 0,
            next_seq: 0,
        }
    }

    /// This peer has a row not yet requested: waiting for its request time,
    /// or for another peer's request of the same hash to end.
    pub fn peer_has_waiting(&self, peer: u64) -> bool {
        self.due_by_peer
            .get(&peer)
            .is_some_and(|rows| !rows.is_empty())
    }

    #[doc(hidden)]
    pub fn peer_at_cap(&self, peer: u64) -> bool {
        self.ann_per_peer.get(&peer).copied().unwrap_or(0) >= MAX_PARENT_ANN_PER_PEER
    }

    /// An announcer is first due after Core's delays, which add up
    /// (`AddTxAnnouncement`): [`NONPREF_PEER_TX_DELAY_SECS`] when it is not
    /// preferred, [`TXID_RELAY_DELAY_SECS`] for a txid announcement while a
    /// wtxid-relay peer is connected, and [`OVERLOADED_PEER_TX_DELAY_SECS`]
    /// when it has no relay permission and [`MAX_PEER_TX_REQUEST_IN_FLIGHT`]
    /// requests outstanding. Only an announcer whose own wait has passed is
    /// asked, and a due preferred announcer goes before a due non-preferred
    /// one. Due announcers are not ranked by deadline, so a non-preferred
    /// announcer with a shorter wait can be asked before a preferred one.
    ///
    /// Core `TxRequestTracker::GetRequestable` returns a peer's requestable
    /// announcements in announcement order, so a parent announced before its
    /// child is asked first. A new announcement is therefore not asked at once
    /// while an older row of the same peer is already due; it waits for the
    /// next [`Self::take_due`], which keeps that order.
    pub fn note_inv(
        &mut self,
        from: InvSource,
        hash: [u8; 32],
        now: u64,
        wtxid: bool,
    ) -> ParentNote {
        let peer = from.peer;
        let preferred = from.preferred;
        if let Some(note) = self.rearm_existing(peer, hash, now, wtxid) {
            return note;
        }
        if self.peer_at_cap(peer) {
            return ParentNote::PeerCapped;
        }
        let exp = now.saturating_add(GETDATA_TX_INTERVAL_SECS);
        let reqtime = now.saturating_add(self.announce_delay(from, now, wtxid));
        // Same-kind in-flight stays the one request. This announcer waits
        // until that window ends and keeps its own getdata type.
        let (due_at, requested_until) = match self.kind_inflight_until(&hash, wtxid) {
            Some(until) => (Some(until.max(reqtime)), None),
            None if reqtime > now => (Some(reqtime), None),
            None if self.has_due_row(peer, now, None) => (Some(reqtime), None),
            None => (None, Some(exp)),
        };
        let note = if requested_until.is_some() {
            ParentNote::RequestNow
        } else {
            ParentNote::Deferred
        };
        self.add_ann(
            hash,
            ParentAnn {
                peer,
                preferred,
                reqtime,
                due_at,
                requested_until,
                failed: false,
                wtxid,
                orphan_parent: false,
                rearm_after_inflight: false,
                seq: 0,
            },
        );
        note
    }

    /// `peer` has a waiting row due at or before `now`, other than its own
    /// row for `own` (a peer holds at most one row per hash and kind).
    fn has_due_row(&self, peer: u64, now: u64, own: Option<([u8; 32], bool)>) -> bool {
        self.due_by_peer.get(&peer).is_some_and(|rows| {
            rows.range(..=due_through(now))
                .take(2)
                .any(|&(_, _, h, w)| own != Some((h, w)))
        })
    }

    fn announce_delay(&self, from: InvSource, now: u64, wtxid: bool) -> u64 {
        let mut delay = 0;
        if !from.preferred {
            delay += NONPREF_PEER_TX_DELAY_SECS;
        }
        if !wtxid && from.wtxid_peers {
            delay += TXID_RELAY_DELAY_SECS;
        }
        if !from.relay_perm && self.peer_overloaded(from.peer, now) {
            delay += OVERLOADED_PEER_TX_DELAY_SECS;
        }
        delay
    }

    /// Core `CountInFlight(peer) >= MAX_PEER_TX_REQUEST_IN_FLIGHT`. A request
    /// past its expiry is not counted, though it stays indexed until swept.
    /// The walk stops at the threshold, so it never reads a peer's whole index.
    fn peer_overloaded(&self, peer: u64, now: u64) -> bool {
        self.inflight_by_peer.get(&peer).is_some_and(|rows| {
            rows.range((Bound::Excluded(through(now)), Bound::Unbounded))
                .nth(MAX_PEER_TX_REQUEST_IN_FLIGHT - 1)
                .is_some()
        })
    }

    /// Schedule an orphan-parent `!wtxid` fetch for `peer` at `reqtime`.
    ///
    /// Upgrades an existing ordinary `!wtxid` row to `orphan_parent` (without
    /// reviving an already-failed `orphan_parent` row): waiting or failed
    /// ordinary rows take `min(old_reqtime, reqtime)` pinned to any same-kind
    /// in-flight expiry, and in-flight ordinary rows set `rearm_after_inflight`
    /// for one retry on expiry or `notfound`.
    pub fn schedule(&mut self, hash: [u8; 32], peer: u64, preferred: bool, reqtime: u64) {
        let inflight = self.by_hash.inflight_until(&hash).map(NonZeroU64::get);
        let mut reindex: Option<(Option<u64>, u64, u64)> = None;
        if let Some(slot) = self.by_hash.get_mut(&hash) {
            if let Some(ann) = slot.anns.iter_mut().find(|a| a.peer == peer && !a.wtxid) {
                let was_orphan_parent = ann.orphan_parent;
                ann.orphan_parent = true;
                ann.preferred |= preferred;
                if ann.requested_until.is_none() {
                    if was_orphan_parent && ann.failed {
                        return;
                    }
                    ann.failed = false;
                    let new_reqtime = ann.reqtime.min(reqtime);
                    ann.reqtime = new_reqtime;
                    let target_due = inflight.map_or(new_reqtime, |u| u.max(new_reqtime));
                    if ann.due_at != Some(target_due) {
                        let old_due = ann.due_at;
                        ann.due_at = Some(target_due);
                        reindex = Some((old_due, target_due, ann.seq));
                    }
                } else if !was_orphan_parent {
                    ann.rearm_after_inflight = true;
                }
                if let Some((old_due, new_due, seq)) = reindex {
                    if let Some(old) = old_due {
                        unindex_due(&mut self.due_by_peer, peer, old, seq, &hash, false);
                    }
                    index_due(&mut self.due_by_peer, peer, new_due, seq, hash, false);
                }
                return;
            }
        }
        if self.peer_at_cap(peer) {
            return;
        }
        let due_at = inflight.map_or(reqtime, |u| u.max(reqtime));
        self.add_ann(
            hash,
            ParentAnn {
                peer,
                preferred,
                reqtime,
                due_at: Some(due_at),
                requested_until: None,
                failed: false,
                wtxid: false,
                orphan_parent: true,
                rearm_after_inflight: false,
                seq: 0,
            },
        );
    }

    fn has_peer_txid_row(&self, peer: u64, hash: &[u8; 32]) -> bool {
        self.hashes_by_peer
            .get(&peer)
            .is_some_and(|hashes| hashes.contains(hash))
            && self
                .by_hash
                .get(hash)
                .is_some_and(|slot| slot.anns.iter().any(|a| a.peer == peer && !a.wtxid))
    }

    /// Core `MaybeAddOrphanResolutionCandidate` capacity check: schedule all
    /// `missing` parents only when `peer` has room under
    /// [`MAX_PARENT_ANN_PER_PEER`], so a capped peer is not recorded as an
    /// orphan announcer before its parent fetches fit. Parents that already
    /// have a txid row for `peer` do not consume new slots.
    pub fn try_schedule_orphan_parents(
        &mut self,
        missing: impl ExactSizeIterator<Item = [u8; 32]>,
        peer: u64,
        preferred: bool,
        reqtime: u64,
    ) -> bool {
        let current = self.ann_per_peer.get(&peer).copied().unwrap_or(0);
        if current.saturating_add(missing.len()) <= MAX_PARENT_ANN_PER_PEER {
            for hash in missing {
                self.schedule(hash, peer, preferred, reqtime);
            }
            return true;
        }
        let mut all: Vec<[u8; 32]> = missing.collect();
        all.sort_unstable();
        all.dedup();
        let new_rows = all
            .iter()
            .filter(|hash| !self.has_peer_txid_row(peer, hash))
            .count();
        if current.saturating_add(new_rows) > MAX_PARENT_ANN_PER_PEER {
            return false;
        }
        for hash in all {
            self.schedule(hash, peer, preferred, reqtime);
        }
        true
    }

    /// `Some` when this peer already had this kind of announcement for `hash`.
    #[doc(hidden)]
    pub fn rearm_existing(
        &mut self,
        peer: u64,
        hash: [u8; 32],
        now: u64,
        wtxid: bool,
    ) -> Option<ParentNote> {
        let older_due = self.has_due_row(peer, now, Some((hash, wtxid)));
        let slot = self.by_hash.get_mut(&hash)?;
        let pos = slot
            .anns
            .iter()
            .position(|a| a.peer == peer && a.wtxid == wtxid)?;
        let other_inflight = slot
            .anns
            .iter()
            .any(|a| a.wtxid == wtxid && a.peer != peer && a.requested_until.is_some());
        let due_at = {
            // A row still inside its announcement delay stays deferred, so
            // announcing again does not skip the delay. A row behind an
            // older due row of this peer waits for `take_due`.
            if slot.anns[pos].requested_until.is_some()
                || slot.anns[pos].failed
                || other_inflight
                || slot.anns[pos].reqtime > now
                || older_due
            {
                return Some(ParentNote::Deferred);
            }
            let exp = now.saturating_add(GETDATA_TX_INTERVAL_SECS);
            let due_at = slot.anns[pos].due_at.map(|t| (t, slot.anns[pos].seq));
            slot.anns[pos].requested_until = Some(exp);
            slot.anns[pos].due_at = None;
            slot.sync_inflight();
            (due_at, exp)
        };
        if let Some((t, seq)) = due_at.0 {
            unindex_due(&mut self.due_by_peer, peer, t, seq, &hash, wtxid);
        }
        self.index_inflight(peer, due_at.1, hash, wtxid);
        Some(ParentNote::RequestNow)
    }

    #[doc(hidden)]
    pub fn add_ann(&mut self, hash: [u8; 32], mut ann: ParentAnn) {
        let seq = self.next_seq;
        self.next_seq += 1;
        ann.seq = seq;
        let peer = ann.peer;
        let wtxid = ann.wtxid;
        let due_at = ann.due_at;
        let exp = ann.requested_until;
        self.by_hash.push(hash, ann);
        self.sessions.insert(peer);
        *self.ann_per_peer.entry(peer).or_default() += 1;
        self.announcements += 1;
        self.hashes_by_peer.entry(peer).or_default().insert(hash);
        if let Some(exp) = exp {
            self.index_inflight(peer, exp, hash, wtxid);
        } else if let Some(t) = due_at {
            index_due(&mut self.due_by_peer, peer, t, seq, hash, wtxid);
        }
    }

    fn index_inflight(&mut self, peer: u64, exp: u64, hash: [u8; 32], wtxid: bool) {
        index_at(&mut self.inflight_by_peer, peer, exp, hash, wtxid);
        let exps = self
            .inflight_exp_by_peer
            .entry(peer)
            .or_default()
            .entry(hash)
            .or_default();
        exps.set(wtxid, Some(exp));
    }

    fn unindex_inflight(&mut self, peer: u64, exp: u64, hash: &[u8; 32], wtxid: bool) {
        unindex(&mut self.inflight_by_peer, peer, exp, hash, wtxid);
        let Some(by_hash) = self.inflight_exp_by_peer.get_mut(&peer) else {
            return;
        };
        if let Some(exps) = by_hash.get_mut(hash) {
            exps.set(wtxid, None);
            if exps.is_empty() {
                by_hash.remove(hash);
            }
        }
        if by_hash.is_empty() {
            self.inflight_exp_by_peer.remove(&peer);
        }
    }

    /// The peer answered notfound for hashes we asked it for. Each matching
    /// in-flight request ends, and waiters of the same kind become due at
    /// their announcement. A hash whose announcements have all failed is
    /// removed.
    pub fn note_not_found(&mut self, peer: u64, hashes: impl IntoIterator<Item = [u8; 32]>) {
        if !self.inflight_exp_by_peer.contains_key(&peer) {
            return;
        }
        for hash in hashes {
            let Some(&exps) = self
                .inflight_exp_by_peer
                .get(&peer)
                .and_then(|by_hash| by_hash.get(&hash))
            else {
                continue;
            };
            for (wtxid, exp) in exps.entries() {
                if let Some(exp) = exp {
                    self.fail_inflight(&hash, peer, exp, wtxid);
                    self.release_waiters(&hash, wtxid);
                }
            }
            // Core `MakeCompleted`: when the last open announcement of a
            // hash completes, every announcement of it goes, and with them
            // their charge against each announcer's cap.
            if self.slot_all_failed(&hash) {
                self.remove_hash(&hash);
            }
            if !self.inflight_exp_by_peer.contains_key(&peer) {
                break;
            }
        }
    }

    pub fn forget_peer(&mut self, peer: u64) {
        self.sessions.remove(&peer);
        self.due_by_peer.remove(&peer);
        self.inflight_by_peer.remove(&peer);
        self.inflight_exp_by_peer.remove(&peer);
        let Some(hashes) = self.hashes_by_peer.remove(&peer) else {
            return;
        };
        for hash in hashes {
            self.remove_peer_ann_kind(&hash, peer, None);
        }
    }

    pub fn announcer_peers(&self, hashes: [[u8; 32]; 2]) -> Vec<u64> {
        let mut peers = Vec::new();
        for hash in hashes {
            let Some(slot) = self.by_hash.get(&hash) else {
                continue;
            };
            for a in &slot.anns {
                if !a.failed && !peers.contains(&a.peer) {
                    peers.push(a.peer);
                }
            }
        }
        peers
    }

    pub fn resolve(&mut self, from: Option<u64>, hashes: [[u8; 32]; 2], admitted: bool) {
        for hash in hashes {
            if admitted {
                self.remove_hash(&hash);
                continue;
            }
            let inflight = self.inflight_peers(&hash);
            for (peer, exp, wtxid) in inflight {
                self.fail_inflight_inner(&hash, peer, exp, wtxid, false);
                self.release_waiters(&hash, wtxid);
            }
            if let Some(sender) = from {
                self.fail_waiting(&hash, sender);
            }
            if self.slot_all_failed(&hash) {
                self.remove_hash(&hash);
            }
        }
    }

    fn fail_waiting(&mut self, hash: &[u8; 32], peer: u64) {
        let Some(slot) = self.by_hash.get_mut(hash) else {
            return;
        };
        let mut to_unindex = Vec::new();
        for ann in &mut slot.anns {
            if ann.peer != peer || ann.requested_until.is_some() || ann.failed {
                continue;
            }
            ann.failed = true;
            if let Some(old_due) = ann.due_at.take() {
                to_unindex.push((old_due, ann.seq, ann.wtxid));
            }
        }
        for (old_due, seq, wtxid) in to_unindex {
            unindex_due(&mut self.due_by_peer, peer, old_due, seq, hash, wtxid);
        }
    }

    pub fn take_due(
        &mut self,
        peer: u64,
        now: u64,
        mut already_have: impl FnMut(&[u8; 32], bool, bool) -> ParentHave,
    ) -> Vec<DueParent> {
        self.expire_peer_inflight(peer, now);
        let due_hashes = self.due_hashes_bounded(peer, now, MAX_DUE_SCAN_PER_TICK);
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        for hash in due_hashes {
            if out.len() >= MAX_PARENTS_PER_PARK {
                break;
            }
            // A request that has not ended blocks every row of this hash;
            // defer this peer's waiting row(s) until that request expires so
            // subsequent heartbeats do not re-scan them.
            if let Some(until) = self.by_hash.inflight_until(&hash).filter(|u| u.get() > now) {
                self.defer_peer_due_hash(peer, &hash, until.get());
                continue;
            }
            if !seen.insert(hash) {
                continue;
            }
            self.expire_hash_inflight(&hash, now);
            if !self.by_hash.contains_key(&hash) {
                continue;
            }
            if self.slot_all_failed(&hash) {
                self.remove_hash(&hash);
                continue;
            }
            let Some((wtxid, orphan_parent)) = self.select(peer, now, &hash) else {
                continue;
            };
            match already_have(&hash, wtxid, orphan_parent) {
                ParentHave::Have => {
                    self.drop_kind_matching(&hash, wtxid, ParentHave::Have);
                    continue;
                }
                ParentHave::Reconsiderable => {
                    self.drop_kind_matching(&hash, wtxid, ParentHave::Reconsiderable);
                    if !orphan_parent {
                        continue;
                    }
                }
                ParentHave::Need => {}
            }
            out.push(DueParent { hash, wtxid });
        }
        out
    }

    /// Up to `limit` hashes of `peer`'s rows due at or before `now`, ordered
    /// by announcement sequence within that bounded slice.
    fn due_hashes_bounded(&self, peer: u64, now: u64, limit: usize) -> Vec<[u8; 32]> {
        let Some(rows) = self.due_by_peer.get(&peer) else {
            return Vec::new();
        };
        let mut due: Vec<(u64, [u8; 32])> = rows
            .range(..=due_through(now))
            .take(limit)
            .map(|&(_, seq, h, _)| (seq, h))
            .collect();
        due.sort_unstable_by_key(|&(seq, _)| seq);
        due.into_iter().map(|(_, h)| h).collect()
    }

    fn defer_peer_due_hash(&mut self, peer: u64, hash: &[u8; 32], until: u64) {
        let Some(slot) = self.by_hash.get_mut(hash) else {
            return;
        };
        let mut moved = Vec::new();
        for ann in &mut slot.anns {
            if ann.peer != peer || ann.failed || ann.requested_until.is_some() {
                continue;
            }
            let Some(old_due) = ann.due_at.filter(|d| *d < until) else {
                continue;
            };
            let new_due = until.max(ann.reqtime);
            ann.due_at = Some(new_due);
            moved.push((old_due, new_due, ann.seq, ann.wtxid));
        }
        for (old_due, new_due, seq, wtxid) in moved {
            unindex_due(&mut self.due_by_peer, peer, old_due, seq, hash, wtxid);
            index_due(&mut self.due_by_peer, peer, new_due, seq, *hash, wtxid);
        }
    }

    /// When this kind is already in flight, the time that request ends.
    #[doc(hidden)]
    pub fn kind_inflight_until(&self, hash: &[u8; 32], wtxid: bool) -> Option<u64> {
        self.by_hash.get(hash).and_then(|slot| {
            slot.anns
                .iter()
                .filter(|a| a.wtxid == wtxid)
                .filter_map(|a| a.requested_until)
                .min()
        })
    }

    #[doc(hidden)]
    pub fn select(&mut self, peer: u64, now: u64, hash: &[u8; 32]) -> Option<(bool, bool)> {
        let exp = now.saturating_add(GETDATA_TX_INTERVAL_SECS);
        let (due_at, wtxid, orphan_parent) = {
            let slot = self.by_hash.get_mut(hash)?;
            let has_pref = slot
                .anns
                .iter()
                .any(|a| a.preferred && !a.failed && a.reqtime <= now);
            let pos = slot.anns.iter().position(|a| {
                !a.failed && a.reqtime <= now && a.peer == peer && (!has_pref || a.preferred)
            })?;
            let wtxid = slot.anns[pos].wtxid;
            let orphan_parent = slot.anns[pos].orphan_parent;
            // Any in-flight request for these bytes blocks a second getdata.
            // A non-segwit wtxid inv uses the txid, so the orphan parent is
            // already in flight. The kind we would send stays this ann's own.
            if slot.anns.iter().any(|a| a.requested_until.is_some()) {
                return None;
            }
            let ann = &mut slot.anns[pos];
            let due_at = (ann.due_at.unwrap_or(ann.reqtime), ann.seq);
            ann.requested_until = Some(exp);
            ann.due_at = None;
            slot.sync_inflight();
            (due_at, wtxid, orphan_parent)
        };
        unindex_due(&mut self.due_by_peer, peer, due_at.0, due_at.1, hash, wtxid);
        self.index_inflight(peer, exp, *hash, wtxid);
        Some((wtxid, orphan_parent))
    }

    #[doc(hidden)]
    pub fn expire_peer_inflight(&mut self, peer: u64, now: u64) {
        let expired = self
            .inflight_by_peer
            .get(&peer)
            .map(|rows| rows.range(..=through(now)).copied().collect::<Vec<_>>())
            .unwrap_or_default();
        for (exp, hash, wtxid) in expired {
            self.fail_inflight(&hash, peer, exp, wtxid);
            if self.slot_all_failed(&hash) {
                self.remove_hash(&hash);
            }
        }
    }

    #[doc(hidden)]
    pub fn expire_hash_inflight(&mut self, hash: &[u8; 32], now: u64) {
        let expired = self.inflight_peers(hash);
        for (peer, exp, wtxid) in expired {
            if exp <= now {
                self.fail_inflight(hash, peer, exp, wtxid);
            }
        }
        if self.slot_all_failed(hash) {
            self.remove_hash(hash);
        }
    }

    #[doc(hidden)]
    pub fn inflight_peers(&self, hash: &[u8; 32]) -> Vec<(u64, u64, bool)> {
        self.by_hash
            .get(hash)
            .map(|slot| {
                slot.anns
                    .iter()
                    .filter_map(|a| a.requested_until.map(|exp| (a.peer, exp, a.wtxid)))
                    .collect()
            })
            .unwrap_or_default()
    }

    #[doc(hidden)]
    pub fn fail_inflight(&mut self, hash: &[u8; 32], peer: u64, exp: u64, wtxid: bool) {
        self.fail_inflight_inner(hash, peer, exp, wtxid, true);
    }

    fn fail_inflight_inner(
        &mut self,
        hash: &[u8; 32],
        peer: u64,
        exp: u64,
        wtxid: bool,
        allow_rearm: bool,
    ) {
        // Expire the ann whose window is `exp`. A same-peer txid parent is a
        // different row and must stay eligible once this window ends.
        let mut rearm: Option<(u64, u64)> = None;
        if let Some(slot) = self.by_hash.get_mut(hash) {
            if let Some(ann) = slot
                .anns
                .iter_mut()
                .find(|a| a.peer == peer && a.wtxid == wtxid && a.requested_until == Some(exp))
            {
                ann.requested_until = None;
                let should_rearm = std::mem::take(&mut ann.rearm_after_inflight) && allow_rearm;
                if should_rearm {
                    ann.failed = false;
                    rearm = Some((ann.reqtime, ann.seq));
                } else {
                    ann.failed = true;
                }
                slot.sync_inflight();
            }
        }
        self.unindex_inflight(peer, exp, hash, wtxid);
        if let Some((new_reqtime, seq)) = rearm {
            let inflight = self.kind_inflight_until(hash, wtxid);
            let target_due = inflight.map_or(new_reqtime, |u| u.max(new_reqtime));
            if let Some(slot) = self.by_hash.get_mut(hash) {
                if let Some(ann) = slot
                    .anns
                    .iter_mut()
                    .find(|a| a.peer == peer && a.wtxid == wtxid && a.seq == seq)
                {
                    ann.due_at = Some(target_due);
                }
            }
            index_due(&mut self.due_by_peer, peer, target_due, seq, *hash, wtxid);
        }
    }

    #[doc(hidden)]
    pub fn slot_all_failed(&self, hash: &[u8; 32]) -> bool {
        self.by_hash
            .get(hash)
            .is_some_and(|slot| !slot.anns.is_empty() && slot.anns.iter().all(|a| a.failed))
    }

    #[doc(hidden)]
    pub fn remove_hash(&mut self, hash: &[u8; 32]) {
        let Some(slot) = self.by_hash.remove(hash) else {
            return;
        };
        for ann in slot.anns {
            self.note_removed_ann(&ann, hash);
        }
    }

    #[doc(hidden)]
    pub fn drop_kind_matching(&mut self, hash: &[u8; 32], wtxid: bool, have: ParentHave) {
        let include_orphan_parents = match have {
            ParentHave::Have => true,
            ParentHave::Reconsiderable => false,
            ParentHave::Need => return,
        };
        let peers: Vec<u64> = self
            .by_hash
            .get(hash)
            .map(|slot| {
                slot.anns
                    .iter()
                    .filter(|a| a.wtxid == wtxid && (include_orphan_parents || !a.orphan_parent))
                    .map(|a| a.peer)
                    .collect()
            })
            .unwrap_or_default();
        for peer in peers {
            self.remove_peer_ann_kind(hash, peer, Some(wtxid));
        }
    }

    #[doc(hidden)]
    pub fn remove_peer_ann_kind(&mut self, hash: &[u8; 32], peer: u64, kind: Option<bool>) {
        loop {
            let Some(ann) = self.by_hash.get_mut(hash).and_then(|slot| {
                let pos = slot
                    .anns
                    .iter()
                    .position(|a| a.peer == peer && kind.is_none_or(|k| a.wtxid == k))?;
                let ann = slot.anns.swap_remove(pos);
                if ann.requested_until.is_some() {
                    slot.sync_inflight();
                }
                Some(ann)
            }) else {
                return;
            };
            if self
                .by_hash
                .get(hash)
                .is_some_and(|slot| slot.anns.is_empty())
            {
                self.by_hash.remove(hash);
            }
            self.note_removed_ann(&ann, hash);
            // Core `MakeCompleted` after `DisconnectedPeer`: when the
            // remaining announcements of a hash have all failed, the hash
            // and their charges against each announcer's cap go.
            if self.slot_all_failed(hash) {
                self.remove_hash(hash);
                return;
            }
            if kind.is_some() {
                return;
            }
        }
    }

    #[doc(hidden)]
    pub fn note_removed_ann(&mut self, ann: &ParentAnn, hash: &[u8; 32]) {
        self.announcements = self.announcements.saturating_sub(1);
        if let Some(c) = self.ann_per_peer.get_mut(&ann.peer) {
            *c = c.saturating_sub(1);
            if *c == 0 {
                self.ann_per_peer.remove(&ann.peer);
            }
        }
        if let Some(set) = self.hashes_by_peer.get_mut(&ann.peer) {
            let still = self
                .by_hash
                .get(hash)
                .is_some_and(|slot| slot.anns.iter().any(|a| a.peer == ann.peer));
            if !still {
                set.remove(hash);
                if set.is_empty() {
                    self.hashes_by_peer.remove(&ann.peer);
                }
            }
        }
        if let Some(exp) = ann.requested_until {
            self.unindex_inflight(ann.peer, exp, hash, ann.wtxid);
        }
        if let Some(t) = ann.due_at {
            unindex_due(&mut self.due_by_peer, ann.peer, t, ann.seq, hash, ann.wtxid);
        }
        if ann.requested_until.is_some() {
            self.release_waiters(hash, ann.wtxid);
        }
    }

    /// The in-flight request is gone. Waiters deferred behind it are due at
    /// their own announcement time. When no request of either kind remains in
    /// flight on `hash`, waiters of both kinds are released (matching
    /// `schedule` and `take_due` cross-kind deferral).
    #[doc(hidden)]
    pub fn release_waiters(&mut self, hash: &[u8; 32], wtxid: bool) {
        let all_clear = self.by_hash.inflight_until(hash).is_none();
        if !all_clear && self.kind_inflight_until(hash, wtxid).is_some() {
            return;
        }
        let Some(slot) = self.by_hash.get_mut(hash) else {
            return;
        };
        let mut moved = Vec::new();
        for ann in &mut slot.anns {
            if (!all_clear && ann.wtxid != wtxid) || ann.failed {
                continue;
            }
            let Some(due_at) = ann.due_at.filter(|due| *due > ann.reqtime) else {
                continue;
            };
            ann.due_at = Some(ann.reqtime);
            moved.push((ann.peer, due_at, ann.reqtime, ann.seq, ann.wtxid));
        }
        for (peer, due_at, reqtime, seq, ann_wtxid) in moved {
            unindex_due(&mut self.due_by_peer, peer, due_at, seq, hash, ann_wtxid);
            index_due(&mut self.due_by_peer, peer, reqtime, seq, *hash, ann_wtxid);
        }
    }
}

/// Upper bound of every index entry at or before `now`.
fn through(now: u64) -> (u64, [u8; 32], bool) {
    (now, [u8::MAX; 32], true)
}

#[doc(hidden)]
pub fn index_at(index: &mut TimeIndex, peer: u64, time: u64, hash: [u8; 32], wtxid: bool) {
    index.entry(peer).or_default().insert((time, hash, wtxid));
}

/// Upper bound of every due entry at or before `now`.
fn due_through(now: u64) -> (u64, u64, [u8; 32], bool) {
    (now, u64::MAX, [u8::MAX; 32], true)
}

fn index_due(index: &mut DueIndex, peer: u64, time: u64, seq: u64, hash: [u8; 32], wtxid: bool) {
    index
        .entry(peer)
        .or_default()
        .insert((time, seq, hash, wtxid));
}

fn unindex_due(index: &mut DueIndex, peer: u64, time: u64, seq: u64, hash: &[u8; 32], wtxid: bool) {
    let Some(rows) = index.get_mut(&peer) else {
        return;
    };
    rows.remove(&(time, seq, *hash, wtxid));
    if rows.is_empty() {
        index.remove(&peer);
    }
}

#[doc(hidden)]
pub fn unindex(index: &mut TimeIndex, peer: u64, time: u64, hash: &[u8; 32], wtxid: bool) {
    let Some(rows) = index.get_mut(&peer) else {
        return;
    };
    rows.remove(&(time, *hash, wtxid));
    if rows.is_empty() {
        index.remove(&peer);
    }
}
