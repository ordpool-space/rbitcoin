//! Dedicated confirm engine (Class C tip walk) for IBD.

use super::body::BodyPresence;
use super::state::HeightOccupants;
use super::status::LoopStats;
use bitcoin::hashes::Hash;
use bitcoin::BlockHash;
use rbitcoin_log::{debug, info, warn};
use rbitcoin_net::chain::ChainHub;
use rbitcoin_query::WireLoadPipeline;
use std::cell::Cell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Load-thread pipeline caches so load(N+1) can run while write(N) has not advanced tip.
///
/// In-flight creates are one [`rbitcoin_query::InFlight`] map this thread owns:
/// stamp/pin borrow it, then [`rbitcoin_query::InFlight::note_pins`] inserts the
/// current pack.
#[doc(hidden)]
pub struct LoadAheadState {
    pub next_tx_start: u64,
    pub in_flight: rbitcoin_query::InFlight,
    /// Last height successfully loaded (still in pipeline or already committed).
    pub last_loaded: Option<(u32, [u8; 32])>,
    /// Last applied [`Query::take_disconnect`] generation.
    pub disconnect_gen_seen: u64,
    /// Blocks kept below the drain+fence snapshot around a 1 GiB accounted heap.
    pub retain: InflightRetain,
    /// Shared retain window published by load for subsequent lookup waves.
    pub retain_extra: Arc<AtomicU32>,
    /// Where load publishes the in-flight pins for the perf line.
    pub pins: &'static rbitcoin_query::process_mem_stats::PinMeter,
}

impl LoadAheadState {
    #[doc(hidden)]
    pub fn new(hub: &ChainHub) -> Self {
        let next = hub.query.tx_body_count().saturating_add(1).max(1);
        Self {
            next_tx_start: next,
            in_flight: rbitcoin_query::InFlight::new(),
            last_loaded: None,
            disconnect_gen_seen: 0,
            retain: InflightRetain::default(),
            retain_extra: Arc::new(AtomicU32::new(0)),
            pins: &rbitcoin_query::process_mem_stats::PINS,
        }
    }

    /// Drop reorged packs **before** bind so disconnected creates cannot stamp.
    #[doc(hidden)]
    pub fn apply_disconnect(&mut self, hub: &ChainHub) {
        if let Some(h) = hub.query.take_disconnect(&mut self.disconnect_gen_seen) {
            self.in_flight.drop_from_height(h);
            self.publish_pins();
        }
    }

    /// Publish the in-flight pins for the perf line: the governor's estimate
    /// and the maps' heap past it.
    fn publish_pins(&self) {
        let (.., est) = self.in_flight.size_snapshot();
        self.pins
            .note(est, self.in_flight.map_bytes_past_estimate());
    }

    /// Drop packs below `min(floor, hi - extra)` after that batch's in-flight
    /// read, and publish the stepped [`InflightRetain`] window for subsequent
    /// lookup waves. `hi` is the wave's raw `drain_and_fence_hi` snapshot;
    /// `floor` is the wave's monotone `UndrainedCreates` prune floor so a
    /// retain shrink never drops heights that queued waves still expect in
    /// `in_flight`.
    #[doc(hidden)]
    pub fn drop_inflight_below(
        &mut self,
        hi: Option<u32>,
        floor: Option<u32>,
        hub: &ChainHub,
        queues: &ConfirmQueueDepths,
    ) {
        let (.., inflight_bytes) = self.in_flight.size_snapshot();
        let pipe = queues.content_snap();
        let wire = (pipe.load_wire_bytes as u64)
            .saturating_add(pipe.script_wire_bytes as u64)
            .saturating_add(pipe.write_wire_bytes as u64);
        let accounted =
            AccountedHeap::from_hub(hub, inflight_bytes, wire, pipe.undrained_bytes as u64).bytes();
        let would_drop = self
            .in_flight
            .has_tagged_below(inflight_prune_height(hi, self.retain.extra()));
        let extra = self.retain.observe(accounted, inflight_bytes, would_drop);
        self.retain_extra.store(extra, Ordering::Release);
        let desired = inflight_prune_height(hi, extra);
        let prune_at = match (desired, floor) {
            (Some(d), Some(f)) => Some(d.min(f)),
            (d, _) => d,
        };
        self.in_flight.prune_below_height(prune_at);
        self.publish_pins();
    }

    /// Advance create-fk HWM from published body; clear last_loaded once on tip.
    #[doc(hidden)]
    pub fn sync_body_hwm(&mut self, hub: &ChainHub) {
        let body_n = hub.query.tx_body_count();
        self.next_tx_start = self.next_tx_start.max(body_n.saturating_add(1).max(1));
        if let Some((h, _)) = self.last_loaded {
            let tip = hub.tip_height().unwrap_or(0);
            if h <= tip {
                self.last_loaded = None;
            }
        }
    }

    #[doc(hidden)]
    pub fn pipeline_for(
        &self,
        path_lo: u32,
        store_path_lo: u32,
        skeleton: Option<rbitcoin_query::BatchParentIds>,
        carried_need: Vec<[u8; 32]>,
        carried_header_fks: Vec<rbitcoin_primitives::Fk>,
        carried_header_hashes: Vec<[u8; 32]>,
    ) -> WireLoadPipeline<'_> {
        let parent_hash = if path_lo == store_path_lo {
            None
        } else {
            self.last_loaded
                .filter(|(h, _)| *h + 1 == path_lo)
                .map(|(_, hash)| hash)
        };
        WireLoadPipeline {
            path_lo,
            parent_hash,
            next_tx_start: self.next_tx_start,
            in_flight: &self.in_flight,
            skeleton,
            carried_need,
            carried_header_fks,
            carried_header_hashes,
        }
    }

    #[doc(hidden)]
    pub fn note_lookup_ok(
        &mut self,
        plan: &rbitcoin_query::ArchiveWritePlan,
        last_height: u32,
        last_hash: [u8; 32],
    ) {
        self.in_flight.note_pins(
            plan.planned_fks
                .iter()
                .zip(plan.batch_pin.iter())
                .map(|(fk, pin)| (*fk, pin)),
            Some(last_height),
        );
        if let Some(last) = plan.planned_fks.last().and_then(|f| f.get()) {
            self.next_tx_start = last.saturating_add(1).max(1);
        }
        self.last_loaded = Some((last_height, last_hash));
    }

    #[doc(hidden)]
    pub fn note_archived_creates(
        &mut self,
        pairs: Vec<([u8; 32], rbitcoin_primitives::Fk)>,
        last: Option<(u32, [u8; 32])>,
    ) {
        if pairs.is_empty() {
            return;
        }
        if let Some((_, last_id)) = pairs
            .iter()
            .filter_map(|(_, f)| f.get().map(|id| ((), id)))
            .max_by_key(|(_, id)| *id)
        {
            self.next_tx_start = last_id.saturating_add(1).max(1);
        }
        let max_height = last.map(|(h, _)| h);
        self.in_flight.note_creates(pairs, max_height);
        if let Some((h, hash)) = last {
            self.last_loaded = Some((h, hash));
        }
    }

    #[doc(hidden)]
    pub fn clear_all(&mut self, hub: &ChainHub) {
        self.in_flight.clear();
        self.publish_pins();
        self.last_loaded = None;
        self.next_tx_start = hub.query.tx_body_count().saturating_add(1).max(1);
    }
}

/// Height cap, match, and byte allowance last written into the feed.
struct InstalledLead {
    height_limit: Option<u32>,
    lead_from: u32,
    bytes_left: Option<u64>,
}

/// Rewinds can overlap across load, scripts and write. A tip read needs
/// both ends of its queue scan in the same interval between handoffs.
#[derive(Default)]
struct TipReadState {
    handoffs: usize,
    generation: u64,
    writer_failed: bool,
}

struct RetryHandoff<'a>(&'a std::sync::Mutex<TipReadState>);

impl Drop for RetryHandoff<'_> {
    fn drop(&mut self) {
        let mut state = self.0.lock().unwrap();
        state.handoffs -= 1;
        state.generation += 1;
    }
}

/// Shared feed of tip-extension **readiness** for the dedicated confirm engine.
///
/// **Sole intake:** peer/rehydrate enqueues wire into the **body queue**, then
/// notes height/hash here. Lookup/load reload wire from the body queue — the feed
/// stores hashes only. Class A alone is never enough (no hash-only
/// confirm). Tip-follow reorgs use peer wire via `ChainHub::accept_block`.
///
/// **In-flight tracking:** once lookup claims a contiguous run, those heights sit
/// in `inflight` until write finishes (or re-queue). `note` will not re-insert
/// them — otherwise offer re-notes tip+1 every main-loop tick and lookup
/// re-claims the same batch (duplicate work).
pub struct ConfirmFeed {
    tip_reads: std::sync::Mutex<TipReadState>,
    pub inner: std::sync::Mutex<ConfirmFeedInner>,
    pub cv: std::sync::Condvar,
    pub stop: AtomicBool,
    /// Bumped by [`Self::clear`] so in-channel batches claimed earlier are dropped.
    pub epoch: AtomicU64,
    /// Isolate until confirmed tip reaches this height (`u32::MAX` = off).
    pub force_single_until: AtomicU32,
    /// Lookup selects nothing until this IBD mono ms (0: no hold): a block
    /// was too far ahead of the clock to connect.
    pub hold_until_ms: AtomicU64,
    /// Lone consensus-invalid bodies that were not offered back. Assign must
    /// not getdata them before the IBD thread applies the verdict.
    dropped_bodies: std::sync::Mutex<std::collections::HashSet<BlockHash>>,
    /// `height_limit` is `Some`. Offer reads this and skips the mutex once
    /// the lead has lifted.
    height_capped: AtomicBool,
    /// `lead_bytes_left` is `Some`. Accept skips the reserve lock when this
    /// is clear. Written under `inner` before that lock is released.
    byte_capped: AtomicBool,
    /// Last `(height_limit, lead_from, bytes_left)` passed to
    /// [`Self::set_unproven_bounds`]. Offer compares this and skips `inner`
    /// when the triple is unchanged and no reservation has moved.
    lead_bounds: std::sync::Mutex<Option<InstalledLead>>,
    /// A reservation was released or cleared since the last install.
    /// The next identical allowance still has to recompute the remainder.
    lead_bounds_dirty: AtomicBool,
    /// The last lookup wave stopped because the next body did not fit in
    /// `lead_bytes_left`. The remainder stays positive. A fresh allowance
    /// clears it until lookup tries that body again.
    lead_byte_short: AtomicBool,
}

pub struct ConfirmFeedInner {
    /// height → hash. Wire lives in the body queue.
    pub ready: std::collections::BTreeMap<u32, BlockHash>,
    /// Claimed by load; not yet written or released. Offer must not re-note.
    pub inflight: std::collections::HashSet<u32>,
    /// Height → lookup epoch when load claimed it (survives `Self::clear`).
    pub claimed_epoch: HashMap<u32, u64>,
    /// Highest height [`offer_confirm_ready`] may note. `None` is no lead cap.
    pub height_limit: Option<u32>,
    /// Heights at or below this are the matched chain. They do not spend the lead.
    pub lead_from: u32,
    /// Class A bytes still allowed above `lead_from`. `None` is no byte cap.
    /// Lookup selection lowers this as it claims bodies. A new allowance
    /// subtracts wire still reserved above the match, including when the
    /// match did not move.
    pub lead_bytes_left: Option<u64>,
    /// Wire lookup has reserved above the match, by height.
    /// Cleared when that height is accepted or the match moves to or past it.
    /// [`ConfirmFeed::clear`] drops only heights above the confirmed tip.
    pub lead_reserved: std::collections::BTreeMap<u32, u64>,
    /// Lookup epochs sharing each reserved height. A rewind clears `inflight`,
    /// so a later lookup can take the same height again without a second
    /// charge. The reservation goes back only after every claim has dropped;
    /// an old stale batch removes only its own epoch.
    pub lead_claims: std::collections::BTreeMap<u32, Vec<u64>>,
}

impl Default for ConfirmFeed {
    fn default() -> Self {
        Self::new()
    }
}

/// 20ms feed wait. A poisoned mutex returns the guard. The lookup thread
/// stays up. The `Ok` arm is `wait_timeout`'s guard and does not call
/// `into_inner`.
pub(crate) fn wait_feed_timeout<'a>(
    cv: &std::sync::Condvar,
    guard: std::sync::MutexGuard<'a, ConfirmFeedInner>,
) -> std::sync::MutexGuard<'a, ConfirmFeedInner> {
    cv.wait_timeout(guard, Duration::from_millis(20))
        .unwrap_or_else(|err| err.into_inner())
        .0
}

/// A hold from [`ConfirmFeed::hold_for`] has not passed.
/// The stamped millisecond itself is over: `<`, not `<=`.
#[doc(hidden)]
pub fn hold_active(now_ms: u64, until_ms: u64) -> bool {
    now_ms < until_ms
}

impl ConfirmFeed {
    pub fn new() -> Self {
        Self {
            tip_reads: Default::default(),
            inner: std::sync::Mutex::new(ConfirmFeedInner {
                ready: std::collections::BTreeMap::new(),
                inflight: std::collections::HashSet::new(),
                claimed_epoch: HashMap::new(),
                height_limit: None,
                lead_from: 0,
                lead_bytes_left: None,
                lead_reserved: std::collections::BTreeMap::new(),
                lead_claims: std::collections::BTreeMap::new(),
            }),
            cv: std::sync::Condvar::new(),
            stop: AtomicBool::new(false),
            epoch: AtomicU64::new(0),
            force_single_until: AtomicU32::new(u32::MAX),
            hold_until_ms: AtomicU64::new(0),
            dropped_bodies: std::sync::Mutex::new(std::collections::HashSet::new()),
            height_capped: AtomicBool::new(false),
            byte_capped: AtomicBool::new(false),
            lead_bounds: std::sync::Mutex::new(None),
            lead_bounds_dirty: AtomicBool::new(false),
            lead_byte_short: AtomicBool::new(false),
        }
    }

    fn retry_handoff(&self) -> RetryHandoff<'_> {
        self.tip_reads.lock().unwrap().handoffs += 1;
        RetryHandoff(&self.tip_reads)
    }

    fn fail_writer(&self) {
        self.tip_reads.lock().unwrap().writer_failed = true;
    }

    fn tip_read_generation(&self) -> Option<u64> {
        let state = self.tip_reads.lock().unwrap();
        (state.handoffs == 0 && !state.writer_failed).then_some(state.generation)
    }

    /// Never hold a feed lock while scanning the body queue. A complete
    /// rewind and reinsert between that scan and the claim check also
    /// invalidates the observation.
    #[doc(hidden)]
    pub fn tip_read_idle(&self, check: impl FnOnce() -> bool) -> bool {
        let Some(before) = self.tip_read_generation() else {
            return false;
        };
        check() && self.tip_read_generation() == Some(before)
    }

    /// `hash` left the queue as a lone consensus-invalid body and was not
    /// offered back. [`Self::clear`] does not drop this.
    pub fn note_dropped_body(&self, hash: BlockHash) {
        self.dropped_bodies.lock().unwrap().insert(hash);
    }

    /// Assign skips getdata for a hash noted by [`Self::note_dropped_body`].
    pub fn dropped_body(&self, hash: &BlockHash) -> bool {
        self.dropped_bodies.lock().unwrap().contains(hash)
    }

    /// The IBD thread has applied the verdict.
    pub fn release_dropped_body(&self, hash: &BlockHash) {
        self.dropped_bodies.lock().unwrap().remove(hash);
    }

    /// Install the unproven lead. `bytes_left` is the walk's allowance above
    /// `lead_from`. Reservations still held are subtracted, so a block lookup
    /// already claimed is not claimed again, and a rewind that drops Class A
    /// restores the new allowance. `bytes_left == None` lifts the byte cap.
    pub fn set_unproven_bounds(
        &self,
        height_limit: Option<u32>,
        lead_from: u32,
        bytes_left: Option<u64>,
    ) {
        let mut g = self.inner.lock().unwrap();
        let moved = lead_from != g.lead_from;
        g.height_limit = height_limit;
        g.lead_from = lead_from;
        if moved {
            g.lead_reserved.retain(|&h, _| h > lead_from);
            g.lead_claims.retain(|&h, _| h > lead_from);
        }
        g.lead_bytes_left = match bytes_left {
            None => {
                g.lead_reserved.clear();
                g.lead_claims.clear();
                None
            }
            Some(n) => {
                let pending = g
                    .lead_reserved
                    .values()
                    .fold(0u64, |acc, b| acc.saturating_add(*b));
                Some(n.saturating_sub(pending))
            }
        };
        self.height_capped
            .store(g.height_limit.is_some(), Ordering::Release);
        self.byte_capped
            .store(g.lead_bytes_left.is_some(), Ordering::Release);
        self.lead_byte_short.store(false, Ordering::Release);
        *self.lead_bounds.lock().unwrap() = Some(InstalledLead {
            height_limit,
            lead_from,
            bytes_left,
        });
        self.lead_bounds_dirty.store(false, Ordering::Release);
    }

    /// Class A bytes still allowed above the match. `None` once the lead has lifted.
    /// A clear `byte_capped` flag skips the feed lock.
    pub fn unproven_bytes_left(&self) -> Option<u64> {
        if !self.byte_capped.load(Ordering::Acquire) {
            return None;
        }
        self.inner.lock().unwrap().lead_bytes_left
    }

    /// Confirm cannot take the next body. The remainder may still be above zero
    /// when that body is larger than what is left.
    pub fn byte_lead_holds(&self) -> bool {
        self.lead_byte_short.load(Ordering::Acquire) || self.unproven_bytes_left() == Some(0)
    }

    /// Install the next unproven lead. A repeat of the lifted lead does not
    /// lock the feed. `None` means no cap, so the skip runs only once both
    /// caps are already clear. The same height cap, match, and allowance
    /// also skip, until a reservation is released or cleared.
    pub fn install_unproven_bounds(
        &self,
        height_limit: Option<u32>,
        lead_from: u32,
        bytes_left: Option<u64>,
    ) {
        if height_limit.is_none()
            && bytes_left.is_none()
            && !self.height_capped.load(Ordering::Acquire)
            && !self.byte_capped.load(Ordering::Acquire)
        {
            return;
        }
        if !self.lead_bounds_dirty.load(Ordering::Acquire) {
            let snap = self.lead_bounds.lock().unwrap();
            if snap.as_ref().is_some_and(|saved| {
                saved.height_limit == height_limit
                    && saved.lead_from == lead_from
                    && saved.bytes_left == bytes_left
            }) {
                return;
            }
        }
        self.set_unproven_bounds(height_limit, lead_from, bytes_left);
    }

    /// The block at `height` was accepted. Its reservation must not be
    /// subtracted again when a later match refreshes the remainder.
    /// No byte cap means there is nothing reserved.
    pub fn release_lead_reserve(&self, height: u32) {
        if !self.byte_capped.load(Ordering::Acquire) {
            return;
        }
        let mut g = self.inner.lock().unwrap();
        if g.lead_bytes_left.is_none() {
            return;
        }
        g.lead_claims.remove(&height);
        if g.lead_reserved.remove(&height).is_some() {
            self.lead_bounds_dirty.store(true, Ordering::Release);
        }
    }

    /// Height cap, byte cap, or both. Lookup charges the lead only then.
    pub fn unproven_lead_active(&self) -> bool {
        self.height_capped.load(Ordering::Acquire) || self.byte_capped.load(Ordering::Acquire)
    }

    /// Cap that was already on, or one that appeared while the queue was walked.
    pub fn lead_charged_or_now(&self, charged: bool) -> bool {
        charged || self.unproven_lead_active()
    }

    /// Lookup waits `for_` before it selects a body again.
    pub fn hold_for(&self, for_: Duration) {
        let until = super::peer_io::ibd_mono_ms().saturating_add(for_.as_millis() as u64);
        self.hold_until_ms.store(until, Ordering::Release);
    }

    /// A hold from [`Self::hold_for`] has not passed.
    pub fn held(&self) -> bool {
        hold_active(
            super::peer_io::ibd_mono_ms(),
            self.hold_until_ms.load(Ordering::Acquire),
        )
    }

    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    pub fn request_single_block(&self, until: u32) {
        self.force_single_until.store(until, Ordering::Release);
    }

    pub fn isolate_until(&self) -> u32 {
        self.force_single_until.load(Ordering::Acquire)
    }

    pub fn single_block(&self) -> bool {
        self.isolate_until() != u32::MAX
    }

    pub fn release_isolate_if_tip(&self, tip: u32) {
        let until = self.isolate_until();
        if until != u32::MAX && tip >= until {
            // A request stored after the load is newer than `until` and stays.
            let _ = self.force_single_until.compare_exchange(
                until,
                u32::MAX,
                Ordering::Release,
                Ordering::Relaxed,
            );
        }
    }

    /// Load claimed `height` and write has not finished it.
    pub fn holds(&self, height: u32) -> bool {
        self.inner.lock().unwrap().inflight.contains(&height)
    }

    /// Block until load has no claim below `height`: each such batch was
    /// written, rejected, or dropped by a rewind. Load claims in height order
    /// on its own thread, so the set only shrinks here. `stop` ends the wait.
    pub fn wait_claims_below(&self, height: u32, stop: impl Fn() -> bool) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        while g.inflight.iter().any(|&h| h < height) && !stop() {
            g = wait_feed_timeout(&self.cv, g);
        }
    }

    /// Note readiness (wire lives in the body queue — denserels reloads it).
    pub fn note(&self, height: u32, hash: BlockHash) {
        self.note_wire(height, hash);
    }

    /// Note readiness. The feed stores the hash only.
    pub fn note_wire(&self, height: u32, hash: BlockHash) {
        let mut g = self.inner.lock().unwrap();
        if g.inflight.contains(&height) {
            return;
        }
        g.ready.entry(height).or_insert(hash);
        self.cv.notify_one();
    }

    pub fn notify(&self) {
        self.cv.notify_all();
    }

    /// Return heights to the ready map. Hashes only; wire stays in the body queue.
    pub fn requeue_wire(&self, batch: &[(u32, BlockHash)]) {
        if batch.is_empty() {
            return;
        }
        let mut g = self.inner.lock().unwrap();
        for &(h, hash) in batch {
            g.inflight.remove(&h);
            g.ready.entry(h).or_insert(hash);
        }
        self.cv.notify_one();
    }

    fn finish_inner(
        &self,
        heights: impl IntoIterator<Item = u32>,
        release_stale: bool,
        explicit_epoch: Option<u64>,
        load_claimed: bool,
    ) {
        let mut g = self.inner.lock().unwrap();
        let mut released = false;
        for h in heights {
            let stored_claim = g.claimed_epoch.get(&h).copied();
            let epoch = explicit_epoch.or(stored_claim);
            let mut empty = false;
            if let Some(claims) = g.lead_claims.get_mut(&h) {
                match epoch {
                    Some(e) => {
                        if let Some(pos) = claims.iter().position(|&c| c == e) {
                            claims.remove(pos);
                        }
                    }
                    None => {
                        claims.pop();
                    }
                }
                empty = claims.is_empty();
            }
            if empty {
                g.lead_claims.remove(&h);
                if release_stale && g.lead_reserved.remove(&h).is_some() {
                    released = true;
                }
            }
            let owns_load = load_claimed
                && (explicit_epoch.is_none()
                    || stored_claim.is_none()
                    || stored_claim == explicit_epoch);
            if owns_load {
                g.inflight.remove(&h);
                g.claimed_epoch.remove(&h);
            }
        }
        drop(g);
        if released {
            self.lead_bounds_dirty.store(true, Ordering::Release);
        }
        self.cv.notify_one();
    }

    /// Write (or permanent reject) finished — height may be re-offered only after
    /// tip moves past it (or a future requeue path).
    ///
    /// A live claim keeps its lead reservation until the accept arm releases
    /// it. A stale plan that drops before writing uses
    /// [`Self::finish_stale_plan`], which returns the reservation.
    pub fn finish(&self, heights: impl IntoIterator<Item = u32>) {
        self.finish_inner(heights, false, None, true);
    }

    /// Finish a batch that carries its own claim epoch. A newer load that
    /// replaced the height's ownership is left in flight.
    pub fn finish_claim(&self, heights: impl IntoIterator<Item = u32>, claim_epoch: u64) {
        self.finish_inner(heights, false, Some(claim_epoch), true);
    }

    /// A stale plan batch will not write and sends no `Accepted`. Drop the
    /// claim at `claim_epoch` (or the recorded load claim) and return the lead
    /// reservation once no other claim shares it.
    pub fn finish_stale_plan(
        &self,
        heights: impl IntoIterator<Item = u32>,
        claim_epoch: Option<u64>,
    ) {
        self.finish_inner(heights, true, claim_epoch, true);
    }

    /// A lookup wave load did not claim. Return its lead reservation like
    /// [`Self::finish_stale_plan`]. A load claim on the same height belongs
    /// to another batch, possibly of the same epoch, and stays.
    fn release_unclaimed(&self, heights: impl IntoIterator<Item = u32>, claim_epoch: u64) {
        self.finish_inner(heights, true, Some(claim_epoch), false);
    }

    /// Drop ready and inflight and bump the epoch. The lead stays reserved.
    /// A header-walk rewind uses this: the confirmed tip did not move, and
    /// giving the bytes back lets lookup spend them while the old write
    /// still commits. A stale in-channel batch that drops before writing
    /// returns its reservation in [`Self::finish_stale_plan`].
    pub fn drop_plan(&self) {
        let mut g = self.inner.lock().unwrap();
        g.ready.clear();
        g.inflight.clear();
        self.publish_cleared_plan(g);
    }

    /// Drop ready + inflight so a rewind cannot commit a stale plan.
    ///
    /// Bumps [`Self::epoch`] so load/scripts/write still holding a pre-rewind
    /// batch (not in `ready`/`inflight`) will drop it. `claimed_epoch` is kept:
    /// it names the load claim whose lead share a finish without an epoch
    /// returns.
    ///
    /// Reservations above `confirmed_tip` go back to the byte remainder. A
    /// height at or below that tip stays reserved: its Accepted event may
    /// still be waiting, and refunding it lets the next lookup spend those
    /// bytes again. The refund cannot raise the remainder above the installed
    /// allowance minus the reservations still held. A charge whose reservation
    /// was already released stays spent. Call this when the confirmed tip
    /// moved, not when only the header walk did.
    pub fn clear(&self, confirmed_tip: u32) {
        let mut g = self.inner.lock().unwrap();
        g.ready.clear();
        g.inflight.clear();
        let refund = g
            .lead_reserved
            .iter()
            .filter(|(&h, _)| h > confirmed_tip)
            .fold(0u64, |acc, (_, bytes)| acc.saturating_add(*bytes));
        g.lead_reserved.retain(|&h, _| h <= confirmed_tip);
        g.lead_claims.retain(|&h, _| h <= confirmed_tip);
        if let Some(current) = g.lead_bytes_left {
            let pending = g
                .lead_reserved
                .values()
                .fold(0u64, |acc, b| acc.saturating_add(*b));
            let mut next = current.saturating_add(refund);
            if let Some(allowance) = self
                .lead_bounds
                .lock()
                .unwrap()
                .as_ref()
                .and_then(|saved| saved.bytes_left)
            {
                let cap = allowance.saturating_sub(pending);
                next = next.min(cap);
            }
            g.lead_bytes_left = Some(next);
        }
        self.lead_byte_short.store(false, Ordering::Release);
        self.lead_bounds_dirty.store(true, Ordering::Release);
        self.publish_cleared_plan(g);
    }

    /// The epoch moves under the lock that emptied `inflight`, so a load
    /// claim made after that sees the new one.
    fn publish_cleared_plan(&self, cleared: std::sync::MutexGuard<'_, ConfirmFeedInner>) {
        self.epoch.fetch_add(1, Ordering::AcqRel);
        drop(cleared);
        self.force_single_until.store(u32::MAX, Ordering::Release);
        self.cv.notify_all();
    }

    pub fn request_stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
        self.cv.notify_all();
    }

    pub fn stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    /// `(ready_heights, inflight_heights)` — O(1) under feed mutex.
    pub fn size_snap(&self) -> (usize, usize) {
        let g = self.inner.lock().unwrap();
        (g.ready.len(), g.inflight.len())
    }
}

fn is_stale_store_msg(m: &str) -> bool {
    matches!(
        m,
        "chain view moved"
            | "invariant: confirm batch mixed archived"
            | "invariant: write batch spans tip"
            | "connect height not tip+1"
            | "tx put_full_batch fk mismatch (plan not committed in order)"
    )
}

/// Sub-kind for [`ConfirmRejectClass::SoftWire`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SoftWireKind {
    /// Header prev is not the expected tip / batch parent.
    BadPrev,
    /// Body mutated relative to its header (`BLOCK_MUTATED`).
    Mutated,
    /// Missing retarget context or undecodable wire bytes.
    Context,
}

/// How IBD treats a confirm-engine reject (computed at the sender).
///
/// Only [`Self::ConsensusInvalid`] blacklists a hash. Weaker header chains
/// are never a reject class — they are `IgnoreWeaker` at selection time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfirmRejectClass {
    /// Block failed a consensus rule against its intended parent.
    ConsensusInvalid,
    /// Wire / reconstruct mismatch: merkle, witness, BadPrev, retarget context.
    SoftWire(SoftWireKind),
    /// Stale plan after tip moved (`fk mismatch`, height not tip+1).
    Cascade,
    /// Store/pipeline invariant (not a block rule). Requeue once, then halt.
    EngineFault,
    /// Cooperative abort — not a block reject.
    Cancelled,
}

impl ConfirmRejectClass {
    /// Substring map for legacy reject strings. Unknown → [`Self::Cascade`]
    /// (requeue, never blacklist).
    pub fn from_err_str(err: &str) -> Self {
        let s = err.to_ascii_lowercase();
        if s.contains("confirm cancelled") || s.contains("cancelled:") {
            return Self::Cancelled;
        }
        if super::reorg::is_bad_prev_err(err) {
            return Self::SoftWire(SoftWireKind::BadPrev);
        }
        if rbitcoin_net::chain::reject_is_mutated(&s) {
            return Self::SoftWire(SoftWireKind::Mutated);
        }
        if s.contains("missing retarget first header") {
            return Self::SoftWire(SoftWireKind::Context);
        }
        if s.contains("timestamp too far in future") {
            return Self::Cascade;
        }
        if rbitcoin_store::StoreError::is_uring_session_fault_msg(&s) {
            return Self::EngineFault;
        }
        if s.contains("tx put_full_batch fk mismatch")
            || s.contains("plan not committed in order")
            || s.contains("connect height not tip+1")
        {
            return Self::Cascade;
        }
        if s.contains("write encode spend_fk mismatch")
            || s.contains("class a append")
            || s.contains("parent create_fk unresolved")
            || s.contains("spend annotate missing pin denserels")
            || s.contains("create.loc hole after count")
            || s.contains("corrupt record")
            || s.contains("io error")
        {
            return Self::EngineFault;
        }
        if s.contains("script verification")
            || s.contains("prevout already spent")
            || s.contains("pow invalid")
            || s.contains("bad-version")
            || s.contains("bad transaction")
            || s.contains("bad block")
            || s.contains("bad header")
            || s.contains("missing prevout")
        {
            return Self::ConsensusInvalid;
        }
        Self::Cascade
    }

    pub fn from_consensus(err: &rbitcoin_consensus::ConsensusError) -> Self {
        use rbitcoin_consensus::ConsensusError;
        match err {
            ConsensusError::Cancelled => Self::Cancelled,
            ConsensusError::BadPrev => Self::SoftWire(SoftWireKind::BadPrev),
            ConsensusError::BadBlock(r) if rbitcoin_net::chain::reject_is_mutated(r) => {
                Self::SoftWire(SoftWireKind::Mutated)
            }
            ConsensusError::BadHeader("missing retarget first header") => {
                Self::SoftWire(SoftWireKind::Context)
            }
            ConsensusError::BadHeader("timestamp too far in future") => Self::Cascade,
            ConsensusError::Internal(_) => Self::EngineFault,
            ConsensusError::BadBlock(_)
            | ConsensusError::BadTx(_)
            | ConsensusError::Script(_)
            | ConsensusError::PrevoutSpent
            | ConsensusError::InvalidPow
            | ConsensusError::BadVersion(_)
            | ConsensusError::BadHeader(_)
            | ConsensusError::MissingPrevout => Self::ConsensusInvalid,
        }
    }

    pub fn from_confirm(err: &rbitcoin_query::ConfirmError) -> Self {
        use rbitcoin_query::ConfirmError;
        use rbitcoin_store::StoreError;
        match err {
            ConfirmError::Rules(e) => Self::from_consensus(e),
            ConfirmError::Store(StoreError::Cancelled(_)) => Self::Cancelled,
            ConfirmError::Store(StoreError::Stale(_)) => Self::Cascade,
            ConfirmError::Store(_) => Self::EngineFault,
        }
    }

    pub fn from_net(err: &rbitcoin_net::error::NetError) -> Self {
        use rbitcoin_net::error::NetError;
        match err {
            NetError::Cancelled => Self::Cancelled,
            NetError::Mutated(_) => Self::SoftWire(SoftWireKind::Mutated),
            NetError::BadPrev => Self::SoftWire(SoftWireKind::BadPrev),
            NetError::Rules(e) => Self::from_consensus(e),
            NetError::ConnectFailed { rules: Some(e), .. } => Self::from_consensus(e),
            NetError::ConnectFailed { .. } if err.is_mutated() => {
                Self::SoftWire(SoftWireKind::Mutated)
            }
            NetError::ConnectFailed { msg, .. } => Self::from_err_str(msg),
            NetError::Consensus(s) => Self::from_err_str(s),
            NetError::Store(m) if is_stale_store_msg(m) => Self::Cascade,
            NetError::Store(_) => Self::EngineFault,
            other => Self::from_err_str(&other.to_string()),
        }
    }

    pub fn is_soft(self) -> bool {
        matches!(self, Self::SoftWire(_))
    }

    pub fn soft_kind(self) -> Option<SoftWireKind> {
        match self {
            Self::SoftWire(kind) => Some(kind),
            _ => None,
        }
    }

    /// Consensus verdict is trusted only when the connect ran against the tip
    /// (`tip == header.prev`). A stored parent that is not the tip, or a
    /// lookup error, is a cascade. A missing header row is an engine fault:
    /// `hash: None` with `unreadable: false`.
    pub fn trust_consensus(self, parent: RejectParent, tip: Option<BlockHash>) -> Self {
        if self != Self::ConsensusInvalid {
            return self;
        }
        if parent.unreadable {
            return Self::Cascade;
        }
        match parent.hash {
            Some(prev) if tip == Some(prev) => Self::ConsensusInvalid,
            Some(_) => Self::Cascade,
            None => Self::EngineFault,
        }
    }

    /// Multi-block waves attribute rejects to the first hash. Do not blacklist
    /// or re-get that hash — isolate by retrying one block at a time.
    pub fn isolate_if_batched(self, batch_len: usize) -> Self {
        if matches!(self, Self::ConsensusInvalid | Self::SoftWire(_)) && batch_len > 1 {
            Self::Cascade
        } else {
            self
        }
    }
}

/// Class C already committed: finish annotate + head drain here.
/// Requeue through lookup/load cannot work — those heights are stale vs tip.
#[doc(hidden)]
pub fn finish_connected_write_after_session_fault(
    query: &rbitcoin_query::Query,
    items: &[(u32, [u8; 32])],
) -> Result<(), rbitcoin_query::ConfirmError> {
    query.uring_recover_or_abort("ibd-confirm-write");
    loop {
        match rbitcoin_query::finish_post_commit_hashes(query, items) {
            Ok(()) => return Ok(()),
            Err(e) if e.is_uring_session_fault() => {
                query.uring_recover_or_abort("ibd-confirm-write");
            }
            Err(e) => return Err(e),
        }
    }
}

/// A scripts or write session fault: take recover credit, then requeue
/// the wave as an engine fault. Lookup took its bodies off the body queue,
/// so the wave goes back there under a re-arm.
#[doc(hidden)]
pub fn requeue_on_uring_recover(
    hub: &ChainHub,
    feed: &ConfirmFeed,
    reason: &'static str,
    wave: &[(u32, BlockHash, &bitcoin::Block)],
) {
    hub.query.uring_recover_or_abort(reason);
    let _handoff = feed.retry_handoff();
    feed.finish(wave.iter().map(|&(h, _, _)| h));
    rearm_after_reject(hub, feed, ConfirmRejectClass::EngineFault, wave);
}

/// A body to offer back, with the BQ sender id it was enqueued with.
#[doc(hidden)]
pub type OfferBack<'a> = (u32, BlockHash, &'a bitcoin::Block, Option<u64>);

/// A body serialized for the queue, ready to insert.
#[doc(hidden)]
pub struct PreparedOffer {
    pub height: u32,
    pub hash: [u8; 32],
    pub header_fk: u64,
    pub payload: Vec<u8>,
    pub sender: Option<u64>,
}

/// Serialize and look up the header row for each body not yet connected.
/// RAM: the wave's serialized bodies are held together until the insert,
/// which moves them into the queue.
#[doc(hidden)]
pub fn prepare_offer_back<'a>(
    hub: &ChainHub,
    items: impl IntoIterator<Item = OfferBack<'a>>,
) -> Vec<PreparedOffer> {
    use bitcoin::consensus::encode::serialize;
    items
        .into_iter()
        .filter(|(_, hash, _, _)| !hub.has_block(hash))
        .map(|(height, hash, block, sender)| PreparedOffer {
            height,
            hash: hash.to_byte_array(),
            header_fk: hub
                .query
                .get_header_by_hash(&hash.to_byte_array())
                .ok()
                .flatten()
                .map(|(fk, _)| fk.0)
                .unwrap_or(0),
            payload: serialize(block),
            sender,
        })
        .collect()
}

#[doc(hidden)]
pub fn offer_back(hub: &ChainHub, prepared: Vec<PreparedOffer>) {
    for p in prepared {
        let _ = hub
            .query
            .block_queue_offer_vec(p.height, p.hash, p.header_fk, p.payload, p.sender);
    }
}

/// The script wave that goes back on the body queue. A one-block verdict
/// drops its block. A retry, an engine fault, or a session fault keeps it.
#[doc(hidden)]
pub fn script_reject_wave<T>(
    retried: bool,
    session_fault: bool,
    class: ConfirmRejectClass,
    wave: &[T],
) -> &[T] {
    if retried || session_fault || class == ConfirmRejectClass::EngineFault {
        wave
    } else {
        &[]
    }
}

#[doc(hidden)]
pub fn rearm_script_reject(
    hub: &ChainHub,
    feed: &ConfirmFeed,
    retried: bool,
    session_fault: bool,
    class: ConfirmRejectClass,
    wave: &[(u32, BlockHash, &bitcoin::Block)],
) {
    let rearm = if retried {
        ConfirmRejectClass::Cascade
    } else {
        class
    };
    let back = script_reject_wave(retried, session_fault, class, wave);
    // First hash is the reject event. Later hashes are the inflight tail:
    // apply releases only the event, so holding the tail stalls densify.
    if rearm == ConfirmRejectClass::ConsensusInvalid && back.is_empty() {
        if let Some(&(_, hash, _)) = wave.first() {
            feed.note_dropped_body(hash);
        }
    }
    rearm_after_reject(hub, feed, rearm, back);
}

/// A write or scripts reject: lookup took the wave's bodies off the body
/// queue. Re-arm lookup at the tip, which bumps the generation so load
/// drops its look-ahead plan before the next wave. When the wave is retried
/// (a cascade, or a batched reject being isolated), turn on isolation
/// before the re-arm and offer its bodies back after it, so lookup cannot
/// rebuild the same wave from them. An engine fault's wave goes back the
/// same way without isolation: the fault is no block's. Write and scripts
/// re-offer without a sender: load already checked these bodies for
/// mutation. Returns false when the class does not re-arm (cancel).
///
/// Order: serialize, isolate, re-arm, insert. The insert must follow the
/// re-arm: a body queued first could be selected by a lookup pass that read
/// the old generation and isolation off, and its take would still match.
/// Between the re-arm and the insert assign sees these heights neither
/// taken nor queued and may fetch them again, so the serialize runs first
/// and only the queue inserts are left in that window. A lone
/// consensus-invalid wave is noted on the feed before that re-arm.
#[doc(hidden)]
pub fn rearm_after_reject(
    hub: &ChainHub,
    feed: &ConfirmFeed,
    class: ConfirmRejectClass,
    wave: &[(u32, BlockHash, &bitcoin::Block)],
) -> bool {
    if class == ConfirmRejectClass::Cancelled {
        return false;
    }
    let _handoff = feed.retry_handoff();
    let retried = class.isolate_if_batched(wave.len()) == ConfirmRejectClass::Cascade;
    let requeue = retried || class == ConfirmRejectClass::EngineFault;
    let prepared = if requeue {
        prepare_offer_back(hub, wave.iter().map(|&(h, ha, b)| (h, ha, b, None)))
    } else {
        Vec::new()
    };
    if let Some(&(first_h, _, _)) = wave.first() {
        if retried && wave.len() > 1 {
            feed.request_single_block(first_h.saturating_add(wave.len() as u32 - 1));
        }
    }
    // Before lookup_taken falls back to the tip. An unreoffered body is
    // otherwise a fetch hole until the IBD thread applies the verdict.
    if !requeue && class == ConfirmRejectClass::ConsensusInvalid {
        for &(_, hash, _) in wave {
            feed.note_dropped_body(hash);
        }
    }
    let gen = hub.query.set_lookup_taken_hi(hub.tip_height());
    hub.query.set_lookup_started_hi(gen, hub.tip_height());
    if requeue {
        offer_back(hub, prepared);
        feed.notify();
    }
    true
}

/// A cancelled write does not re-arm. Load then drops the plan it stamped
/// for that wave. Every other class re-arms, which already bumps the generation.
#[doc(hidden)]
pub fn apply_write_reject(
    hub: &ChainHub,
    feed: &ConfirmFeed,
    class: ConfirmRejectClass,
    wave: &[(u32, BlockHash, &bitcoin::Block)],
    reset_lookahead: &AtomicBool,
) {
    if !rearm_after_reject(hub, feed, class, wave) {
        reset_lookahead.store(true, Ordering::Release);
    }
}

/// Stop when the feed is stopped or confirm is cancelled. Either flag ends the stage.
/// Scripts keep publishing while this is false.
#[doc(hidden)]
pub fn confirm_stage_stopping(stopped: bool, cancelled: bool) -> bool {
    stopped || cancelled
}

/// Drop a stale write unless a session fault already counted the connected blocks.
#[doc(hidden)]
pub fn drop_stale_write(skip_stale: bool, stale: bool) -> bool {
    !skip_stale && stale
}

/// The write already connected: this hash is on the tip, or a spent-prevout
/// batch whose every block is.
#[doc(hidden)]
pub fn write_already_committed(
    skip_stale: bool,
    tip_has_hash: bool,
    spent_batch_connected: bool,
) -> bool {
    !skip_stale && (tip_has_hash || spent_batch_connected)
}

/// Lookup parks only when the wave did no work.
#[doc(hidden)]
pub fn lookup_should_wait(did_work: bool) -> bool {
    !did_work
}

/// Let every batch below a rejected load wave finish scripts and write before
/// load classes and rewinds. Core connects one block at a time, so the valid
/// prefix is connected when it judges a bad block. The rewind's epoch bump
/// would make write drop those batches, and no stage would hold their bodies.
#[doc(hidden)]
pub fn await_batches_below_reject(hub: &ChainHub, feed: &ConfirmFeed, first_h: u32) {
    let t_wait = Instant::now();
    feed.wait_claims_below(first_h, || {
        confirm_stage_stopping(feed.stopped(), hub.query.confirm_cancelled())
    });
    confirm_thr_stats::add_load_reject(hub.query.confirm_stats(), t_wait.elapsed());
}

/// The class a load reject of `wave` is rewound and sent with. A lone
/// block's verdict holds only while its parent is the tip; otherwise it is
/// a cascade. This is load's one tip sample: the rewind and the event both
/// use it, so a lone `ConsensusInvalid` event always means load dropped the
/// body.
#[doc(hidden)]
pub fn load_reject_class(
    hub: &ChainHub,
    class: ConfirmRejectClass,
    wave: &[OfferBack<'_>],
) -> ConfirmRejectClass {
    match wave {
        [(_, hash, _, _)] => {
            let parent = RejectParent::from_lookup(hub, *hash);
            class.trust_consensus(parent, hub.tip_hash())
        }
        _ => class,
    }
}

/// Stamp/pin fail: drop speculative fks, bump the feed epoch, re-offer to BQ.
/// A one-block verdict drops its failing block; a one-block cascade (a stale
/// plan, or a consensus reject against a parent that is not the tip, see
/// [`load_reject_class`]) goes back for a retry. A batched reject names the
/// first hash but may be any block's fault, so every block goes back and
/// the retry runs one block at a time. An engine fault is no block's fault:
/// every block goes back and the retry is not isolated. A dropped lone
/// consensus-invalid hash is noted on the feed before lookup is re-armed,
/// so assign does not getdata it. Same order as [`rearm_after_reject`]:
/// serialize, isolate, re-arm, insert.
#[doc(hidden)]
pub fn load_fail_rewind_wave(
    feed: &ConfirmFeed,
    hub: &ChainHub,
    lookup_ahead: &mut LoadAheadState,
    first_h: u32,
    class: ConfirmRejectClass,
    wave: &[OfferBack<'_>],
) {
    let fault = class == ConfirmRejectClass::EngineFault;
    let drop_head = wave.len() == 1 && !fault && class != ConfirmRejectClass::Cascade;
    let prepared = prepare_offer_back(hub, wave[usize::from(drop_head)..].iter().copied());
    let _handoff = feed.retry_handoff();
    lookup_ahead.clear_all(hub);
    feed.finish(std::iter::once(first_h));
    feed.clear(hub.tip_height().unwrap_or(0));
    // After `clear` (which drops isolation) and before the re-offer, so
    // lookup cannot rebuild the same wave.
    if wave.len() > 1 && !fault {
        feed.request_single_block(first_h.saturating_add(wave.len() as u32 - 1));
    }
    if drop_head && class == ConfirmRejectClass::ConsensusInvalid {
        feed.note_dropped_body(wave[0].1);
    }
    let gen = hub.query.set_lookup_taken_hi(hub.tip_height());
    hub.query.set_lookup_started_hi(gen, hub.tip_height());
    offer_back(hub, prepared);
    feed.notify();
}

/// A pin-stage engine fault that is not a uring session fault is a stale
/// plan and rewinds as a cascade. A session fault keeps the engine class.
#[doc(hidden)]
pub fn rewind_after_load_reject(
    feed: &ConfirmFeed,
    hub: &ChainHub,
    lookup_ahead: &mut LoadAheadState,
    first_h: u32,
    class: ConfirmRejectClass,
    session_fault: bool,
    wave: &[OfferBack<'_>],
) {
    let rewind = if class == ConfirmRejectClass::EngineFault && !session_fault {
        ConfirmRejectClass::Cascade
    } else {
        class
    };
    load_fail_rewind_wave(feed, hub, lookup_ahead, first_h, rewind, wave);
}

/// Peer id the wire was enqueued with: `sender` on [`ConfirmEvent::Reject`].
#[doc(hidden)]
pub fn wire_sender(wire: &rbitcoin_query::ResolvedWire) -> Option<usize> {
    wire.sender.and_then(|s| usize::try_from(s).ok())
}

pub fn lookup_ready_hash(feed: &ConfirmFeed, height: u32) -> Option<BlockHash> {
    feed.inner
        .lock()
        .ok()
        .and_then(|g| g.ready.get(&height).copied())
}

#[doc(hidden)]
pub const LOOKUP_FAULT_HALT_AFTER: u32 = 8;

#[derive(Debug, Default)]
pub struct LookupFaultPolicy {
    pub consecutive: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupFaultAction {
    Ignore,
    Warn,
    RejectEngineFault,
    /// The wave saw the confirm cancel (IBD teardown): leave the lookup loop.
    Stop,
}

impl LookupFaultPolicy {
    pub fn on_success(&mut self) {
        self.consecutive = 0;
    }

    pub fn on_err(&mut self, e: &rbitcoin_query::ConfirmError) -> LookupFaultAction {
        if e.is_cancelled() {
            return LookupFaultAction::Stop;
        }
        let backpressure = matches!(
            e,
            rbitcoin_query::ConfirmError::Store(se) if se.is_io_backpressure()
        );
        if backpressure {
            return LookupFaultAction::Ignore;
        }
        self.consecutive = self.consecutive.saturating_add(1);
        if self.consecutive >= LOOKUP_FAULT_HALT_AFTER {
            LookupFaultAction::RejectEngineFault
        } else {
            LookupFaultAction::Warn
        }
    }
}

#[doc(hidden)]
pub static LOOKUP_WAVE_FAULTS: AtomicU64 = AtomicU64::new(0);

/// Perf log samples this counter. No session branch reads it.
pub fn take_lookup_wave_faults() -> u64 {
    LOOKUP_WAVE_FAULTS.swap(0, Ordering::Relaxed)
}

/// Parent hash already resolved for a confirm reject.
#[derive(Clone, Copy, Debug, Default)]
pub struct RejectParent {
    pub hash: Option<BlockHash>,
    pub unreadable: bool,
}

impl RejectParent {
    pub fn from_lookup(hub: &ChainHub, hash: BlockHash) -> Self {
        match super::reorg::parent_hash_of(hub, hash) {
            Ok(Some(hash)) => Self {
                hash: Some(hash),
                unreadable: false,
            },
            // No header row. Distinct from a store error so the reject is an
            // engine fault, not a cascade and not a blacklist.
            Ok(None) => Self {
                hash: None,
                unreadable: false,
            },
            Err(_) => Self {
                hash: None,
                unreadable: true,
            },
        }
    }
}

/// Wire size of one confirmed block. A merged write must report each block,
/// not an even split of the batch, or a match inside the batch refunds the
/// wrong height.
#[doc(hidden)]
pub fn accepted_block_wire(sizes: &[u64], index: usize) -> u64 {
    sizes.get(index).copied().unwrap_or(0)
}

pub enum ConfirmEvent {
    /// Tip advanced. `height` is the block that was written. The coordinator
    /// must not look that up in `hash_height`: a fork promotion can remove
    /// the entry before this event is read.
    Accepted {
        hash: BlockHash,
        height: u32,
        wire_bytes: u64,
    },
    /// Height is the attempted confirm height (for operator logs).
    Reject {
        height: u32,
        hash: BlockHash,
        class: ConfirmRejectClass,
        /// Pre-isolation [`SoftWireKind`] so a batched off-path `BadPrev`
        /// still evicts its fork suffix after `class` is downgraded to `Cascade`.
        raw_soft: Option<SoftWireKind>,
        err: String,
        /// Heights in the failing wave. `> 1` means the hash is the batch
        /// first, not necessarily the failing block.
        batch_len: usize,
        /// Peer that sent the copy of `hash` that failed, read from the wire
        /// the confirm thread held. IBD's own record may by now name the
        /// sender of a replacement copy.
        sender: Option<usize>,
        parent: RejectParent,
    },
}

thread_local! {
    static CONFIRM_PROGRESS_LAST: Cell<Option<Instant>> = const { Cell::new(None) };
}

/// Publish operator snapshots when `now` is at least 5s after the last publish.
#[doc(hidden)]
pub fn publish_confirm_progress_at(query: &rbitcoin_query::Query, now: Instant) {
    let due = CONFIRM_PROGRESS_LAST.with(|cell| match cell.get() {
        Some(t) if now.saturating_duration_since(t) < Duration::from_secs(5) => false,
        _ => {
            cell.set(Some(now));
            true
        }
    });
    if due {
        query.publish_progress_snapshots();
    }
}

#[doc(hidden)]
pub fn publish_confirm_progress(query: &rbitcoin_query::Query) {
    publish_confirm_progress_at(query, Instant::now());
}

/// Pause before a block too far ahead of the clock is tried again.
pub const TIME_TOO_NEW_HOLD: Duration = Duration::from_secs(1);

/// A reject for a block more than 2 hours ahead of the clock: it is valid
/// once the clock catches up.
pub fn is_time_too_new(err: &str) -> bool {
    let s = err.to_ascii_lowercase();
    s.contains("timestamp too far in future") || s.contains("time-too-new")
}

#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
#[doc(hidden)]
pub fn emit_confirm_reject(
    tx: &std::sync::mpsc::Sender<ConfirmEvent>,
    feed: &ConfirmFeed,
    height: u32,
    hash: BlockHash,
    class: ConfirmRejectClass,
    err: String,
    batch_len: usize,
    sender: Option<usize>,
    parent: RejectParent,
) -> Result<(), std::sync::mpsc::SendError<ConfirmEvent>> {
    let raw_soft = class.soft_kind();
    let class = class.isolate_if_batched(batch_len);
    // A clock stepped back can leave a stored header more than 2 hours
    // ahead. Try it again after a pause, not at once.
    if is_time_too_new(&err) {
        feed.hold_for(TIME_TOO_NEW_HOLD);
    }
    if class == ConfirmRejectClass::Cascade && batch_len > 1 {
        let until = height.saturating_add(batch_len as u32).saturating_sub(1);
        feed.request_single_block(until);
    }
    tx.send(ConfirmEvent::Reject {
        height,
        hash,
        class,
        raw_soft,
        err,
        batch_len,
        sender,
        parent,
    })
}

/// Hard cap on consecutive ready heights in one confirm wave.
///
/// Primary bound is soft **input** budget ([`confirm_batch_max_inputs`]); this
/// caps how many thin early-chain blocks pack into one lookup/load/script wave.
pub const CONFIRM_RUN_MAX_BLOCKS: usize = 144;

/// Default soft max Σ `tx.input` over a packed confirm run.
pub const CONFIRM_BATCH_INPUTS_DEFAULT: u32 = 8000;

/// How far ahead of tip to pre-note ready bodies into the feed.
/// ≥ [`CONFIRM_RUN_MAX_BLOCKS`] so the engine can fill a full hard-cap wave.
#[doc(hidden)]
pub const OFFER_AHEAD: u32 = 192;

/// Soft max inputs per confirm batch (hardcoded production default).
#[inline]
pub fn confirm_batch_max_inputs() -> u32 {
    CONFIRM_BATCH_INPUTS_DEFAULT
}

/// Whether the packed run should stop **after** accepting a block that left
/// `sum_inputs` / `n_blocks` in this state (soft overshoot + hard block cap).
#[inline]
pub fn pack_stop_after(
    sum_inputs: u32,
    n_blocks: usize,
    soft_max_inputs: u32,
    hard_max_blocks: usize,
) -> bool {
    n_blocks >= hard_max_blocks || sum_inputs > soft_max_inputs
}

/// Default lookup→load depth (`loadq`): prefetch of load-sized batches.
pub const LOAD_QUEUE_CAP_DEFAULT: usize = 14;
/// Default load→scripts depth (`scriptq`): script is the long pole; modest buffer.
pub const SCRIPT_QUEUE_CAP_DEFAULT: usize = 4;
/// Default scripts→write depth: write is bursty (class_a head / tip flush); buffer
/// script output so script thr does not stall on a full writeq.
pub const WRITE_QUEUE_CAP_DEFAULT: usize = 14;

/// Blocks added to or removed from the extra in-flight window per wave.
pub const INFLIGHT_RETAIN_STEP: u32 = 64;
/// Accounted-heap line (1 GiB) shared by the body queue and the pin estimate.
pub const INFLIGHT_RETAIN_OWNED_LIMIT: u64 = 1 << 30;
/// Pin-estimate bytes kept when the rest of that heap already fills the line.
pub const INFLIGHT_PIN_FLOOR_BYTES: u64 = 50 * 1024 * 1024;
/// `height_by_hash` entry estimate used in [`AccountedHeap`].
#[doc(hidden)]
pub const H2H_ENTRY_BYTES: u64 = 48;
/// Height-fence run estimate used in [`AccountedHeap`].
#[doc(hidden)]
pub const FENCE_RUN_BYTES: u64 = 16;

/// Process heap the perf line reports as `accounted`.
///
/// Body queue, in-flight CreatePins, write-loc packs, the hash→height map,
/// the height fence, confirm-queue wire, the heap parts of fuse / MPHF /
/// Class C, and the lookup thread's undrained-creates set. Mapped tables and
/// allocator residue are not in this sum.
#[derive(Clone, Copy, Debug, Default)]
pub struct AccountedHeap {
    pub bq_bytes: u64,
    pub inflight_bytes: u64,
    pub wloc_bytes: u64,
    pub h2h_keys: u64,
    pub fence_runs: u64,
    pub wire_bytes: u64,
    pub fuse8_bytes: u64,
    pub mphf_g_bytes: u64,
    pub mphf_occ_bytes: u64,
    pub class_c_l2_bytes: u64,
    pub undrained_bytes: u64,
}

impl AccountedHeap {
    pub fn bytes(self) -> u64 {
        self.bq_bytes
            .saturating_add(self.inflight_bytes)
            .saturating_add(self.wloc_bytes)
            .saturating_add(self.h2h_keys.saturating_mul(H2H_ENTRY_BYTES))
            .saturating_add(self.fence_runs.saturating_mul(FENCE_RUN_BYTES))
            .saturating_add(self.wire_bytes)
            .saturating_add(self.fuse8_bytes)
            .saturating_add(self.mphf_g_bytes)
            .saturating_add(self.mphf_occ_bytes)
            .saturating_add(self.class_c_l2_bytes)
            .saturating_add(self.undrained_bytes)
    }

    #[doc(hidden)]
    pub fn from_hub(
        hub: &ChainHub,
        inflight_bytes: u64,
        wire_bytes: u64,
        undrained_bytes: u64,
    ) -> Self {
        let owned = hub.query.process_owned_size_snapshot();
        let (bq_bytes, _count) = hub.query.block_queue_stats();
        let head = owned.head;
        Self {
            bq_bytes,
            inflight_bytes,
            wloc_bytes: owned.wloc_bytes,
            h2h_keys: owned.h2h_keys as u64,
            fence_runs: owned.fence_runs as u64,
            wire_bytes,
            fuse8_bytes: head.fuse8_bytes,
            mphf_g_bytes: head.mphf_g_bytes,
            mphf_occ_bytes: head.mphf_occ_bytes,
            class_c_l2_bytes: head.class_c_l2_bytes,
            undrained_bytes,
        }
    }
}

/// Extra blocks kept below the drain+fence snapshot.
///
/// Allowance is the larger of [`INFLIGHT_PIN_FLOOR_BYTES`] and the room under
/// [`INFLIGHT_RETAIN_OWNED_LIMIT`] after every accounted byte except the pins.
/// Under the allowance, a wave that would drop packs keeps
/// [`INFLIGHT_RETAIN_STEP`] more. Over it, each wave gives that many back.
/// Exactly on it, the window holds.
#[derive(Debug, Default)]
pub struct InflightRetain {
    pub extra: u32,
}

impl InflightRetain {
    pub fn extra(&self) -> u32 {
        self.extra
    }

    /// Record one wave. `pin_bytes` is the in-flight CreatePin estimate inside
    /// `accounted_bytes`. `would_drop` is the current window, before this step.
    /// Returns the extra blocks to keep below the drain+fence snapshot.
    pub fn observe(&mut self, accounted_bytes: u64, pin_bytes: u64, would_drop: bool) -> u32 {
        let non_pin = accounted_bytes.saturating_sub(pin_bytes);
        let room = INFLIGHT_RETAIN_OWNED_LIMIT.saturating_sub(non_pin);
        let allowance = room.max(INFLIGHT_PIN_FLOOR_BYTES);
        if pin_bytes > allowance {
            self.extra = self.extra.saturating_sub(INFLIGHT_RETAIN_STEP);
        } else if pin_bytes < allowance && would_drop {
            self.extra = self.extra.saturating_add(INFLIGHT_RETAIN_STEP);
        }
        self.extra
    }
}

pub use rbitcoin_query::inflight_prune_height;

/// One load-sized run produced by lookup (decoded wire + pres, height-ordered).
pub struct LoadBatch {
    pub items: Vec<(u32, [u8; 32], rbitcoin_query::ResolvedWire)>,
    pub parent_ids: Option<rbitcoin_query::BatchParentIds>,
    /// Raw `drain_and_fence_hi` snapshotted before this lookup wave's TipOnly.
    /// `Some` only on the last sent batch of the wave; load steps
    /// [`InflightRetain`] against this height and prunes below
    /// `min(drop_inflight_floor, drop_inflight_below - extra)`.
    pub drop_inflight_below: Option<u32>,
    /// Monotone prune floor for this wave (`drain_and_fence_hi` lowered by the
    /// published retain window). `Some` only on the last sent batch of the
    /// wave; load never prunes above this height for this wave.
    pub drop_inflight_floor: Option<u32>,
    /// [`ConfirmFeed::epoch`] when lookup built this batch.
    pub epoch: u64,
    /// [`rbitcoin_query::Query::lookup_taken_gen`] when lookup selected the
    /// wave. Load drops its look-ahead plan when this changes.
    pub gen: u32,
}

#[allow(clippy::type_complexity)] // packed row / pin / script-hash tuple is the on-disk shape
/// Stamp inputs for one loadq run. Lookup `pres` must ride through (`Some`);
/// load must not drop it and `from_tx` again.
pub fn load_stamp_items(
    items: impl IntoIterator<
        Item = (
            u32,
            std::sync::Arc<bitcoin::Block>,
            std::sync::Arc<[rbitcoin_query::TxPrecompute]>,
        ),
    >,
) -> Vec<(
    rbitcoin_primitives::Height,
    std::sync::Arc<bitcoin::Block>,
    Option<std::sync::Arc<[rbitcoin_query::TxPrecompute]>>,
)> {
    items
        .into_iter()
        .map(|(h, block, pres)| (rbitcoin_primitives::Height(h), block, Some(pres)))
        .collect()
}

/// Split a lookup-wave into load-sized batch lengths.
///
/// Stops on [`pack_stop_after`] (soft 8000 / hard 144) and when `has_body` flips.
/// `has_body` is per height from BQ `header_fk` + Class A range (not hash-head).
/// Empty skips the kind split.
pub fn split_wave_into_load_batches_kind(
    input_counts: &[u32],
    has_body: &[bool],
    soft_max_inputs: u32,
    hard_max_blocks: usize,
) -> Vec<usize> {
    debug_assert!(has_body.is_empty() || has_body.len() == input_counts.len());
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < input_counts.len() {
        let rest = &input_counts[i..];
        let kind0 = has_body.get(i).copied();
        let mut sum = 0u32;
        let mut n = 0usize;
        for (j, &c) in rest.iter().enumerate() {
            if j > 0 {
                if let (Some(k0), Some(&k)) = (kind0, has_body.get(i + j)) {
                    if k != k0 {
                        break;
                    }
                }
            }
            sum = sum.saturating_add(c);
            n += 1;
            if pack_stop_after(sum, n, soft_max_inputs, hard_max_blocks) {
                break;
            }
        }
        if n == 0 {
            break;
        }
        out.push(n);
        i += n;
    }
    out
}

/// Chunk a lookup wave into loadq batches; mark the last sent with `drop_below` and `drop_floor`.
pub fn load_batches_from_wave(
    items: &[(u32, [u8; 32], rbitcoin_query::ResolvedWire)],
    parts: &[usize],
    remaining: usize,
    wave_ids: &rbitcoin_query::BatchParentIds,
    drop_below: Option<u32>,
    drop_floor: Option<u32>,
) -> Vec<LoadBatch> {
    let mut out = Vec::new();
    let mut i = 0usize;
    for &n in parts {
        if out.len() >= remaining {
            break;
        }
        let end = i.saturating_add(n).min(items.len());
        if i >= end {
            break;
        }
        let chunk = &items[i..end];
        out.push(LoadBatch {
            items: chunk.to_vec(),
            parent_ids: Some(wave_ids.clone()),
            drop_inflight_below: None,
            drop_inflight_floor: None,
            epoch: 0,
            gen: 0,
        });
        i = end;
    }
    if let Some(last) = out.last_mut() {
        last.drop_inflight_below = drop_below;
        last.drop_inflight_floor = drop_floor;
    }
    out
}

/// Resolved lookup→load / script / write queue capacities.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConfirmQueueCaps {
    /// lookup→load (`loadq`)
    pub load: usize,
    /// load→scripts (`scriptq`)
    pub script: usize,
    /// scripts→write (`writeq`)
    pub write: usize,
}

/// Per-stage confirm pipeline queue capacities (hardcoded production defaults).
///
/// | Queue | Default |
/// |-------|---------|
/// | lookup→load (`loadq`) | **14** |
/// | load→scripts (`scriptq`) | **4** |
/// | scripts→write (`writeq`) | **14** |
#[inline]
pub fn confirm_queue_caps() -> ConfirmQueueCaps {
    ConfirmQueueCaps {
        load: LOAD_QUEUE_CAP_DEFAULT,
        script: SCRIPT_QUEUE_CAP_DEFAULT,
        write: WRITE_QUEUE_CAP_DEFAULT,
    }
}

/// Lookup→load (`loadq`) capacity.
pub fn load_queue_cap() -> usize {
    confirm_queue_caps().load
}
/// Load→scripts (`scriptq`) capacity.
pub fn script_queue_cap() -> usize {
    confirm_queue_caps().script
}
/// Scripts→write (`writeq`) capacity.
pub fn write_queue_cap() -> usize {
    confirm_queue_caps().write
}

/// How many script-ok parts write may merge in one `confirm_write_phase`.
///
/// Snapshot-drain: take everything already in `writeq` before work starts
/// so one `flush_class_c_tip` covers the queued run and scripts see an empty
/// queue while write runs. Does not pull more parts mid-write.
#[inline]
pub fn write_drain_max_parts(writeq_cap: usize) -> usize {
    writeq_cap.max(1)
}

/// A queued body at or above the confirm cursor, resolve-complete, and not
/// already in the load wave.
#[doc(hidden)]
pub fn confirm_row_is_ready(
    height: u32,
    resolve_complete: bool,
    path_lo: u32,
    inflight: bool,
) -> bool {
    height >= path_lo && !inflight && resolve_complete
}

/// Live depths **and contents** of the bounded confirm pipeline queues.
///
/// Counted before each send and out on recv, so the status loop can log
/// pressure and process-owned retain without peeking into the OS channels.
/// A sender parked on a full queue already counts: a depth can read one
/// past the cap, and the parked batch's bytes count toward in-flight retain
/// (they are live heap either way). See [`Self::send_load`].
///
/// High-water marks (`*_hwm`) track max depth since the last
/// [`ConfirmQueueDepths::sample_hwm_and_reset`] (≈5s status tick). Point
/// samples alone almost always show 0 under a lookup-limited pipeline.
///
/// All counts sit under one leaf lock, so one queue event is one lock and a
/// snapshot shows every field from the same moment. No method returns the
/// guard, and none holds it across a channel send or recv.
#[derive(Debug, Default)]
pub struct ConfirmQueueDepths {
    /// The lookup handle joins the pipeline indirectly. A panic or error
    /// in the writer must not satisfy an RPC read during shutdown.
    pub(super) writer_joined: AtomicBool,
    counts: std::sync::Mutex<QueueCounts>,
}

/// The counts [`ConfirmQueueDepths`] guards.
#[derive(Clone, Copy, Debug, Default)]
struct QueueCounts {
    /// lookup → load (`loadq`; capacity [`load_queue_cap`]). No parents.
    load: StageCounts,
    /// load → scripts (`scriptq`; capacity [`script_queue_cap`]).
    script: StageCounts,
    /// scripts → write (`writeq`; capacity [`write_queue_cap`]).
    write: StageCounts,
    /// Max load→scripts batch depth since last HWM sample.
    script_hwm: usize,
    /// Max scripts→write batch depth since last HWM sample.
    write_hwm: usize,
    /// Estimated heap of the lookup thread's undrained-creates set, as of
    /// its last wave. A gauge.
    undrained_bytes: usize,
}

/// One queue's batches and what they carry.
#[derive(Clone, Copy, Debug, Default)]
struct StageCounts {
    batches: usize,
    /// Sum of `batch.len()`.
    blocks: usize,
    /// Approx decoded wire bytes.
    wire_bytes: usize,
    /// `BatchParents` entries (entry count, not unique Arc).
    parents: usize,
}

impl StageCounts {
    /// Count one batch in. Returns the batch depth after it.
    fn add(&mut self, blocks: usize, wire_bytes: usize, parents: usize) -> usize {
        self.batches = self.batches.saturating_add(1);
        self.blocks = self.blocks.saturating_add(blocks);
        self.wire_bytes = self.wire_bytes.saturating_add(wire_bytes);
        self.parents = self.parents.saturating_add(parents);
        self.batches
    }

    /// Count one batch out. Saturating: a recv with no matching send (a
    /// double recv under teardown) stops at 0 instead of wrapping.
    fn sub(&mut self, blocks: usize, wire_bytes: usize, parents: usize) {
        self.batches = self.batches.saturating_sub(1);
        self.blocks = self.blocks.saturating_sub(blocks);
        self.wire_bytes = self.wire_bytes.saturating_sub(wire_bytes);
        self.parents = self.parents.saturating_sub(parents);
    }
}

/// Snapshot of confirm pipeline retain (queue depths + batch contents + feed).
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct ConfirmPipelineSizes {
    /// lookup→load batches (`loadq`).
    pub load_batches: usize,
    pub load_blocks: usize,
    pub load_wire_bytes: usize,
    /// BQ resolve-complete leftover (not a queue; unused after loadq).
    pub ready: usize,
    pub script_batches: usize,
    pub script_blocks: usize,
    pub script_wire_bytes: usize,
    pub script_parents: usize,
    pub write_batches: usize,
    pub write_blocks: usize,
    pub write_wire_bytes: usize,
    pub write_parents: usize,
    pub undrained_bytes: usize,
    pub feed_ready: usize,
    pub feed_inflight: usize,
}

impl ConfirmPipelineSizes {
    /// Parent entries sitting in scriptq + writeq (pipeline-wide, no budget).
    #[cfg(debug_assertions)]
    #[inline]
    pub fn parents_total(&self) -> usize {
        self.script_parents.saturating_add(self.write_parents)
    }
}

/// Format one confirm pipeline queue slot for logs.
///
/// Depth 0 uses `name<0/cap` (next worker waiting on an empty queue);
/// otherwise `name=n/cap`.
#[inline]
pub fn format_queue_depth(name: &str, depth: usize, cap: usize) -> String {
    if depth == 0 {
        format!("{name}<0/{cap}")
    } else {
        format!("{name}={depth}/{cap}")
    }
}

/// Confirm pipeline: real `loadq` / `scriptq` / `writeq`.
///
/// Depth 0 uses `name<0/cap` (consumer waiting on empty queue).
#[inline]
pub fn format_conf_q(
    load: usize,
    script: usize,
    write: usize,
    load_cap: usize,
    script_cap: usize,
    write_cap: usize,
) -> String {
    format!(
        "{} {} {}",
        format_queue_depth("loadq", load, load_cap),
        format_queue_depth("scriptq", script, script_cap),
        format_queue_depth("writeq", write, write_cap),
    )
}

impl ConfirmQueueDepths {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Run `f` on the counts under the lock. Keep `f` to a few stores.
    fn with<R>(&self, f: impl FnOnce(&mut QueueCounts) -> R) -> R {
        f(&mut self.counts.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// `(lookup→load, load→scripts, scripts→write)`.
    pub fn snap(&self) -> (usize, usize, usize) {
        self.with(|c| (c.load.batches, c.script.batches, c.write.batches))
    }

    /// Max scriptq and writeq depths since last call; resets those HWMs to 0.
    pub fn sample_hwm_and_reset(&self) -> (usize, usize) {
        self.with(|c| {
            (
                std::mem::take(&mut c.script_hwm),
                std::mem::take(&mut c.write_hwm),
            )
        })
    }

    /// Full content snapshot (depths + blocks/wire/parents in each queue),
    /// all from one moment.
    pub fn content_snap(&self) -> ConfirmPipelineSizes {
        let c = self.with(|c| *c);
        ConfirmPipelineSizes {
            load_batches: c.load.batches,
            load_blocks: c.load.blocks,
            load_wire_bytes: c.load.wire_bytes,
            ready: 0,
            script_batches: c.script.batches,
            script_blocks: c.script.blocks,
            script_wire_bytes: c.script.wire_bytes,
            script_parents: c.script.parents,
            write_batches: c.write.batches,
            write_blocks: c.write.blocks,
            write_wire_bytes: c.write.wire_bytes,
            write_parents: c.write.parents,
            undrained_bytes: c.undrained_bytes,
            feed_ready: 0,
            feed_inflight: 0,
        }
    }

    /// The lookup thread's undrained-creates set after a wave. A gauge.
    #[doc(hidden)]
    pub fn note_undrained_bytes(&self, bytes: usize) {
        self.with(|c| c.undrained_bytes = bytes);
    }

    /// Count a lookup→load batch, then `send` it. Load can take the batch and
    /// count it out before `send` returns, so the count goes first: a late add
    /// would land after load's clamped decrement and stay. A sender parked on
    /// a full queue already counts. A failed send takes the count back out.
    /// The lock is not held while `send` runs.
    pub fn send_load<E>(
        &self,
        blocks: usize,
        wire_bytes: usize,
        send: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        self.with(|c| c.load.add(blocks, wire_bytes, 0));
        send().inspect_err(|_| self.note_load_recv(blocks, wire_bytes))
    }

    #[doc(hidden)]
    pub fn note_load_recv(&self, blocks: usize, wire_bytes: usize) {
        self.with(|c| c.load.sub(blocks, wire_bytes, 0));
    }

    /// Count a load→scripts batch, then `send` it. Same order as
    /// [`Self::send_load`].
    pub fn send_script<E>(
        &self,
        blocks: usize,
        wire_bytes: usize,
        parents: usize,
        send: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        self.with(|c| {
            let depth = c.script.add(blocks, wire_bytes, parents);
            c.script_hwm = c.script_hwm.max(depth);
        });
        send().inspect_err(|_| self.note_script_recv(blocks, wire_bytes, parents))
    }

    #[doc(hidden)]
    pub fn note_script_recv(&self, blocks: usize, wire_bytes: usize, parents: usize) {
        self.with(|c| c.script.sub(blocks, wire_bytes, parents));
    }

    /// Count a scripts→write batch, then `send` it. Same order as
    /// [`Self::send_load`].
    pub fn send_write<E>(
        &self,
        blocks: usize,
        wire_bytes: usize,
        parents: usize,
        send: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        self.with(|c| {
            let depth = c.write.add(blocks, wire_bytes, parents);
            c.write_hwm = c.write_hwm.max(depth);
        });
        send().inspect_err(|_| self.note_write_recv(blocks, wire_bytes, parents))
    }

    #[doc(hidden)]
    pub fn note_write_recv(&self, blocks: usize, wire_bytes: usize, parents: usize) {
        self.with(|c| c.write.sub(blocks, wire_bytes, parents));
    }
}

#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
/// Operator line for load stamp reject. Stamp-stage `missing prevout` is the
/// leftover TipOnly miss remapped from `parent create_fk unresolved` — name
/// that so a race is not logged as a bare invalid-block.
pub fn format_stamp_reject_missing_prevout(
    leftover_n: u64,
    leftover_hit: u64,
    miss_n: u64,
    miss_txid: Option<[u8; 32]>,
    pending: bool,
    miss_on: Option<&str>,
    miss_cands: u64,
    diag: bool,
) -> String {
    let mut s = format!(
        "missing prevout (leftover parent create_fk unresolved leftover_n={leftover_n} leftover_hit={leftover_hit}"
    );
    if miss_n > 0 {
        s.push_str(&format!(" miss_n={miss_n}"));
        if let Some(raw) = miss_txid {
            s.push_str(&format!(
                " miss_txid={}",
                bitcoin::Txid::from_byte_array(raw)
            ));
        }
        s.push_str(&format!(" pending={}", u8::from(pending)));
        if let Some(on) = miss_on {
            s.push_str(&format!(" miss_on={on} miss_cands={miss_cands}"));
        }
        if diag {
            s.push_str(" diag=1");
        }
    }
    s.push(')');
    s
}

/// Longest a stamp miss waits for its block's parent to be the tip, with
/// `tx.head` holding every connected create. The parent was stamped just
/// before, and scripts and write never wait on load.
#[doc(hidden)]
pub const PARENT_CHECK_WAIT: Duration = Duration::from_secs(10);

#[cfg(debug_assertions)]
thread_local! {
    /// `Some` advances the parent-check deadline without sleeping. Unset uses
    /// [`Instant::now`] and a 2ms sleep, which is the confirm thread.
    static PARENT_CHECK_CLOCK: Cell<Option<Instant>> = const { Cell::new(None) };
}

#[doc(hidden)]
pub fn parent_now() -> Instant {
    #[cfg(debug_assertions)]
    {
        PARENT_CHECK_CLOCK.with(|cell| cell.get().unwrap_or_else(Instant::now))
    }
    #[cfg(not(debug_assertions))]
    {
        Instant::now()
    }
}

#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn set_parent_check_clock(now: Option<Instant>) {
    PARENT_CHECK_CLOCK.with(|cell| cell.set(now));
}

#[doc(hidden)]
pub fn parent_check_wait_slice() {
    #[cfg(debug_assertions)]
    {
        let advanced = PARENT_CHECK_CLOCK.with(|cell| {
            if let Some(t) = cell.get() {
                cell.set(Some(t + Duration::from_millis(500)));
                true
            } else {
                false
            }
        });
        if advanced {
            return;
        }
    }
    std::thread::sleep(Duration::from_millis(2));
}

/// A fresh read of a lone block's parents after its load stamp missed one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum ParentCheck {
    /// The connected chain does not hold this parent: the block's verdict.
    Missing([u8; 32]),
    /// The block's parent is not the tip, the chain moved during the read,
    /// or confirm is stopping: retry the block.
    OffTip,
    /// The chain holds every parent, or the read could not be trusted: the
    /// pipeline missed it.
    Engine,
}

/// The stamp reads the pipeline's own view (in-flight and load-batch
/// skeleton, then `tx.head` for a key in neither), and a miss there has
/// blacklisted valid blocks before. A
/// verdict needs the tip path's read: the block extends the tip, `tx.head`
/// holds every connected create, a fresh TipOnly read still misses, and no
/// disconnect ran from the wait through the read.
#[doc(hidden)]
pub fn check_missing_parent(
    hub: &ChainHub,
    feed: &ConfirmFeed,
    block: &bitcoin::Block,
) -> ParentCheck {
    let prev = block.header.prev_blockhash;
    let mut disconnects = 0u64;
    let _ = hub.query.take_disconnect(&mut disconnects);
    let on_tip = || hub.tip_hash() == Some(prev);
    let ready = || on_tip() && hub.query.head_covers_fence();
    let stop = || feed.stopped() || hub.query.confirm_cancelled();
    let deadline = parent_now() + PARENT_CHECK_WAIT;
    while !ready() {
        if stop() || parent_now() >= deadline {
            return if on_tip() && !feed.stopped() {
                ParentCheck::Engine
            } else {
                ParentCheck::OffTip
            };
        }
        parent_check_wait_slice();
    }
    // Same HDD gate as lookup and load: this read scans `tx.head`.
    hub.query.store().spindle_wait();
    let read = rbitcoin_query::parent_missing_from_chain(&hub.query, block, stop);
    if stop() || !ready() || hub.query.take_disconnect(&mut disconnects).is_some() {
        return ParentCheck::OffTip;
    }
    match read {
        Ok(Some(txid)) => ParentCheck::Missing(txid),
        Ok(None) => ParentCheck::Engine,
        Err(e) => {
            warn!("ibd: missing-parent read for {}: {e}", block.block_hash());
            ParentCheck::Engine
        }
    }
}

/// A batched stamp miss keeps its consensus class, which isolates the retry
/// to one block at a time. A lone block's miss takes the class of its
/// [`ParentCheck`]; an engine fault goes back once, and a repeat halts IBD.
#[doc(hidden)]
pub fn stamp_reject_class(
    e: &rbitcoin_query::ConfirmError,
    check: Option<ParentCheck>,
) -> ConfirmRejectClass {
    match check {
        Some(ParentCheck::Missing(_)) => ConfirmRejectClass::ConsensusInvalid,
        Some(ParentCheck::OffTip) => ConfirmRejectClass::Cascade,
        Some(ParentCheck::Engine) => ConfirmRejectClass::EngineFault,
        None => ConfirmRejectClass::from_confirm(e),
    }
}

pub fn stamp_reject_operator_msg(err: &str, stats: &rbitcoin_query::ConfirmStats) -> String {
    if err == "missing prevout" {
        let last = stats.last_plan_batch();
        let miss = stats.last_union_miss();
        format_stamp_reject_missing_prevout(
            last.head_need,
            last.head_hit,
            miss.n,
            miss.txid,
            miss.pending,
            miss.miss_on,
            miss.miss_cands,
            rbitcoin_store::leftover_probe_diag_ready(),
        )
    } else {
        err.to_string()
    }
}

/// Archived-body clear waiting on the write thread. Not pushed back onto the
/// channel: `std` mpsc has no unread.
#[doc(hidden)]
pub struct ArchivedBodyClear {
    pub hash: [u8; 32],
    pub reply: std::sync::mpsc::Sender<Result<bool, rbitcoin_store::StoreError>>,
}

/// Drain scripts→write after `first` is already dequeued (and accounted):
/// non-blocking `try_recv` until empty, merge contiguous into one batch.
///
/// `on_extra` runs only for additionally drained parts (queue depth). Non-contig
/// leftover is returned for the next write iteration (ordered scripts should
/// never hit that path).
#[doc(hidden)]
pub fn drain_script_ok_write_queue(
    query: &rbitcoin_query::Query,
    first: rbitcoin_query::ScriptOkBatch,
    rx: &std::sync::mpsc::Receiver<rbitcoin_query::ConfirmWriteMsg>,
    max_parts: usize,
    mut on_extra: impl FnMut(&rbitcoin_query::ScriptOkBatch),
) -> (
    rbitcoin_query::ScriptOkBatch,
    usize,
    Option<rbitcoin_query::ScriptOkBatch>,
    Option<ArchivedBodyClear>,
) {
    let mut batch = first;
    let mut parts = 1usize;
    let max_parts = max_parts.max(1);
    loop {
        if parts >= max_parts {
            break;
        }
        match rx.try_recv() {
            Ok(rbitcoin_query::ConfirmWriteMsg::Pin {
                height,
                hash,
                reply,
            }) => {
                let _ = reply.send(query.publish_seqsigwit_pin(height, hash));
                continue;
            }
            Ok(rbitcoin_query::ConfirmWriteMsg::Unpin {
                height,
                expect,
                reply,
            }) => {
                let _ = reply.send(query.unpin_seqsigwit_pin(height, expect));
                continue;
            }
            Ok(rbitcoin_query::ConfirmWriteMsg::Restore {
                params,
                height,
                epoch,
                block,
                reply,
            }) => {
                let _ = reply.send(query.restore_seqsigwit_height(&params, height, epoch, &block));
                continue;
            }
            Ok(rbitcoin_query::ConfirmWriteMsg::Wake) => {}
            Ok(rbitcoin_query::ConfirmWriteMsg::ClearArchived { hash, reply }) => {
                return (batch, parts, None, Some(ArchivedBodyClear { hash, reply }));
            }
            Ok(rbitcoin_query::ConfirmWriteMsg::Batch(more)) => {
                on_extra(&more);
                match batch.append_contiguous(more) {
                    Ok(()) => {
                        parts = parts.saturating_add(1);
                    }
                    Err(leftover) => {
                        warn!(
                            "ibd: write batch drain stopped after parts={parts} leftover_blks={}",
                            leftover.len()
                        );
                        return (batch, parts, Some(leftover), None);
                    }
                }
            }
            Err(std::sync::mpsc::TryRecvError::Empty) => break,
            Err(std::sync::mpsc::TryRecvError::Disconnected) => break,
        }
    }
    (batch, parts, None, None)
}

fn handle_lookup_wave_err(
    e: &rbitcoin_query::ConfirmError,
    lookup_faults: &mut LookupFaultPolicy,
    hub: &Arc<ChainHub>,
    feed: &Arc<ConfirmFeed>,
    event_tx: &std::sync::mpsc::Sender<ConfirmEvent>,
    wave_h: &[u32],
    path_lo: u32,
) -> bool {
    if e.is_uring_session_fault() {
        hub.query.uring_recover_or_abort("ibd-confirm-lookup");
        lookup_faults.on_success();
        warn!("ibd: bq resolve wave uring recover: {e}");
        return false;
    }
    match lookup_faults.on_err(e) {
        LookupFaultAction::Stop => {
            info!("ibd: confirm lookup cancelled mid-wave");
            true
        }
        LookupFaultAction::Ignore => {
            debug!(Ibd, "bq resolve wave: {e}");
            false
        }
        LookupFaultAction::Warn => {
            LOOKUP_WAVE_FAULTS.fetch_add(1, Ordering::Relaxed);
            warn!("ibd: bq resolve wave: {e}");
            false
        }
        LookupFaultAction::RejectEngineFault => {
            LOOKUP_WAVE_FAULTS.fetch_add(1, Ordering::Relaxed);
            warn!("ibd: bq resolve wave halt: {e}");
            let height = wave_h.first().copied().unwrap_or(path_lo);
            match lookup_ready_hash(feed, height) {
                Some(hash) => {
                    let _ = emit_confirm_reject(
                        event_tx,
                        feed,
                        height,
                        hash,
                        ConfirmRejectClass::EngineFault,
                        e.to_string(),
                        1,
                        None,
                        RejectParent::from_lookup(hub, hash),
                    );
                }
                None => {
                    warn!("ibd: bq resolve wave halt skip emit @{height} (no ready hash)");
                }
            }
            false
        }
    }
}

fn finish_archived_clear(query: &rbitcoin_query::Query, clear: ArchivedBodyClear) {
    let result = (|| {
        let Some(suffix) = query.archived_body_suffix_of(&clear.hash)? else {
            return Ok(false);
        };
        let _commit = query.lock_tip_commit()?;
        query.clear_archived_bodies_locked(&suffix)
    })();
    let _ = clear.reply.send(result);
}

struct ConfirmWriteDetach<'a> {
    query: &'a rbitcoin_query::Query,
    feed: &'a ConfirmFeed,
}

impl Drop for ConfirmWriteDetach<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.feed.fail_writer();
        }
        self.query.detach_confirm_write();
    }
}

/// OS-thread occupancy for the confirm pipeline (lookup / load / scripts / write).
///
/// Stage `plan_ms` / `script_ms` / … are **work** sums and mis-rank the long
/// pole when scriptq is empty. These timers include **wait** (claim, recv, send
/// block) so a 5s window can show who is busy vs idle.
#[doc(hidden)]
pub mod confirm_thr_stats {
    use std::time::Duration;

    #[inline]
    pub fn add_lookup_claim(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_lookup_claim_ns, d);
    }
    #[inline]
    pub fn add_lookup_stamp(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_lookup_stamp_ns, d);
    }
    #[inline]
    pub fn add_lookup_other(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_lookup_other_ns, d);
    }
    #[inline]
    pub fn add_lookup_send_wait(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_lookup_send_wait_ns, d);
    }

    #[inline]
    pub fn add_load_recv_wait(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_load_recv_wait_ns, d);
    }
    #[inline]
    pub fn add_load_pack(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_load_pack_ns, d);
    }
    #[inline]
    pub fn add_load_clone(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_load_clone_ns, d);
    }
    #[inline]
    pub fn add_load_stamp(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_load_stamp_ns, d);
    }
    #[inline]
    pub fn add_load_pin(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_load_pin_ns, d);
    }
    #[inline]
    pub fn add_load_asm(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_load_asm_ns, d);
    }
    #[inline]
    pub fn add_load_prune(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_load_prune_ns, d);
    }
    #[inline]
    pub fn add_load_reject(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_load_reject_ns, d);
    }
    #[inline]
    pub fn add_load_send_wait(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_load_send_wait_ns, d);
    }

    /// Script occupancy is per-batch wave wall on `ibd-confirm`, not steal-pool join.
    #[inline]
    pub fn script_work_from_verify_ns(work_ns: u64) -> Duration {
        Duration::from_nanos(work_ns)
    }

    /// Time from batch start until both the script wave and the index wave
    /// have finished. Both arguments are completion offsets from that start.
    /// The sum double-counts when the waves overlap.
    #[inline]
    pub fn stage_wall_ns(script_done: u64, index_done: u64) -> u64 {
        script_done.max(index_done)
    }

    #[inline]
    pub fn add_script_recv_wait(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_script_recv_wait_ns, d);
    }
    #[inline]
    pub fn add_script_work(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_script_work_ns, d);
    }
    #[inline]
    pub fn add_script_send_wait(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_script_send_wait_ns, d);
    }

    #[inline]
    pub fn add_write_recv_wait(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_write_recv_wait_ns, d);
    }
    #[inline]
    pub fn add_write_work(stats: &rbitcoin_query::ConfirmStats, d: Duration) {
        rbitcoin_query::note_confirm_dur(&stats.thr_write_work_ns, d);
    }
}

/// True when a write batch's first height is no longer tip+1 (rewind raced).
pub fn write_batch_is_stale(hub: &ChainHub, first_h: u32) -> bool {
    let expect = match hub.tip_height() {
        None => 0u32,
        Some(t) => t.saturating_add(1),
    };
    first_h != expect
}

/// Height-stale **or** claimed before a later [`ConfirmFeed::clear`] (sibling
/// at the new tip+1 would still pass the height check).
///
/// The epoch is the batch's own. Load may have claimed the height again for
/// a newer batch, so the feed's record for the height is not this batch's.
pub fn write_batch_is_stale_plan(
    hub: &ChainHub,
    feed: &ConfirmFeed,
    first_h: u32,
    batch_epoch: u64,
) -> bool {
    write_batch_is_stale(hub, first_h) || batch_epoch != feed.epoch()
}

/// A failed write can have connected part of its batch. Send `Accepted` for a
/// height already in the store so the walk charges it and the accept arm
/// releases its reservation; release the rest now because no event follows.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
pub fn settle_failed_write(
    hub: &ChainHub,
    feed: &ConfirmFeed,
    event_tx: &std::sync::mpsc::Sender<ConfirmEvent>,
    heights_hashes: &[(u32, [u8; 32])],
    wire_sizes: &[u64],
    claim_epoch: u64,
    loop_stats: &LoopStats,
    accepted: &AtomicU32,
) {
    let mut written = Vec::new();
    let mut unwritten = Vec::new();
    for (index, &(height, raw)) in heights_hashes.iter().enumerate() {
        let hash = BlockHash::from_byte_array(raw);
        if hub.is_connected(&hash) {
            loop_stats.confirm_blocks.fetch_add(1, Ordering::Relaxed);
            accepted.fetch_add(1, Ordering::SeqCst);
            let _ = event_tx.send(ConfirmEvent::Accepted {
                hash,
                height,
                wire_bytes: accepted_block_wire(wire_sizes, index),
            });
            written.push(height);
        } else {
            unwritten.push(height);
        }
    }
    feed.finish_stale_plan(unwritten, Some(claim_epoch));
    feed.finish_claim(written, claim_epoch);
}

/// Drop a pre-write stale batch without a second `Accepted`. A connected
/// height belongs to another batch that already sent its event, so drop only
/// this claim and keep the reservation until that event lands. An unconnected
/// height has no event coming, so return its reservation now.
#[doc(hidden)]
pub fn finish_pre_write_stale(
    hub: &ChainHub,
    feed: &ConfirmFeed,
    heights_hashes: &[(u32, [u8; 32])],
    claim_epoch: u64,
) {
    let mut connected = Vec::new();
    let mut unconnected = Vec::new();
    for &(height, raw) in heights_hashes {
        let hash_connected = hub.is_connected(&BlockHash::from_byte_array(raw));
        // A different hash can be the connected block at this height. Keep
        // the reservation for any confirmed header at the height.
        let height_connected = hub
            .query
            .header_at_height(rbitcoin_primitives::Height(height))
            .ok()
            .flatten()
            .is_some();
        if hash_connected || height_connected {
            connected.push(height);
        } else {
            unconnected.push(height);
        }
    }
    feed.finish_claim(connected, claim_epoch);
    feed.finish_stale_plan(unconnected, Some(claim_epoch));
}

/// The confirmed tip moved down: drop the plan above it, then let lookup take
/// those heights again. In that order, since a wave lookup takes in between
/// goes stale too.
#[doc(hidden)]
pub fn clear_plan_to_tip(hub: &ChainHub, feed: &ConfirmFeed) {
    let tip = hub.tip_height().unwrap_or(0);
    feed.clear(tip);
    hub.query.lower_lookup_taken_hi(tip);
}

/// Claim a lookup wave for load, less the blocks already connected. `None`:
/// the plan went stale, and its bodies are back on the body queue.
///
/// Stale is an epoch behind a rewind, or a generation behind a lookup
/// re-arm: the re-arm put the mark back at the tip, so lookup may have taken
/// this wave past a parent that was just rejected. Both are read under the
/// claim lock. A height some earlier batch still holds also gives the whole
/// wave back. Unless a re-arm already moved the generation on, lookup is
/// re-armed here so it takes the wave again.
#[doc(hidden)]
pub fn claim_load_wave(
    hub: &ChainHub,
    feed: &ConfirmFeed,
    items: Vec<(u32, [u8; 32], rbitcoin_query::ResolvedWire)>,
    claim_epoch: u64,
    wave_gen: u32,
) -> Option<Vec<(u32, BlockHash, rbitcoin_query::ResolvedWire)>> {
    let connected: Vec<bool> = items
        .iter()
        .map(|(_, raw, _)| hub.has_block(&BlockHash::from_byte_array(*raw)))
        .collect();
    let mut g = feed.inner.lock().unwrap();
    let stale = claim_epoch != feed.epoch() || wave_gen != hub.query.lookup_taken_gen();
    let held = items
        .iter()
        .zip(&connected)
        .any(|((h, _, _), &connected)| !connected && g.inflight.contains(h));
    if !stale && !held {
        let mut run = Vec::with_capacity(items.len());
        for ((h, raw, wire), connected) in items.into_iter().zip(connected) {
            g.ready.remove(&h);
            if !connected {
                g.inflight.insert(h);
                g.claimed_epoch.insert(h, claim_epoch);
                run.push((h, BlockHash::from_byte_array(raw), wire));
            }
        }
        return Some(run);
    }
    drop(g);
    debug!(Ibd,
        "confirm load drop stale plan epoch={claim_epoch} live_epoch={} gen={wave_gen} live_gen={} held={held}",
        feed.epoch(),
        hub.query.lookup_taken_gen()
    );
    // Clear the stale claim and its reservation before the bodies are
    // selectable again. A reoffered height must charge the lead when lookup
    // takes it anew.
    let prepared = prepare_offer_back(
        hub,
        items.iter().map(|(h, raw, w)| {
            let hash = BlockHash::from_byte_array(*raw);
            (*h, hash, w.block.as_ref(), w.sender)
        }),
    );
    let _handoff = feed.retry_handoff();
    feed.release_unclaimed(items.iter().map(|(h, _, _)| *h), claim_epoch);
    if held {
        // Lookup skips a height in flight, and what is above it would reach
        // load without its parent. One block at a time waits for it.
        if let Some((last, _, _)) = items.last() {
            feed.request_single_block(*last);
        }
    }
    let tip = hub.tip_height();
    if let Some(gen) = hub
        .query
        .lower_lookup_taken_since(wave_gen, tip.unwrap_or(0))
    {
        hub.query.set_lookup_started_hi(gen, tip);
    }
    offer_back(hub, prepared);
    feed.notify();
    None
}

/// Spawn confirm **lookup** + **load** + **scripts** + **write** OS threads.
///
/// Lookup (BQ-ahead TipOnly `head_fk`) ∥ load (claim resolve-complete + stamp
/// from in-flight + skeleton + pin + assemble) → scriptq →
/// scripts → writeq → write.
/// Returns the lookup-thread join handle and shared queue-depth counters.
#[allow(clippy::cognitive_complexity)] // lookup also drops undecodable wire before the load batch
pub fn spawn_confirm_engine(
    hub: Arc<ChainHub>,
    feed: Arc<ConfirmFeed>,
    event_tx: std::sync::mpsc::Sender<ConfirmEvent>,
    accepted: Arc<AtomicU32>,
    loop_stats: Arc<LoopStats>,
) -> (std::thread::JoinHandle<()>, Arc<ConfirmQueueDepths>) {
    let queues = ConfirmQueueDepths::new();
    let caps = confirm_queue_caps();
    type ScriptsIn = (rbitcoin_query::LoadedBatch, u64);
    let (mat_tx, mat_rx) = std::sync::mpsc::sync_channel::<ScriptsIn>(caps.script);
    let (write_tx, write_rx) =
        std::sync::mpsc::sync_channel::<rbitcoin_query::ConfirmWriteMsg>(caps.write);
    hub.query.attach_confirm_write(write_tx.clone());
    let (load_tx, load_rx) = std::sync::mpsc::sync_channel::<LoadBatch>(caps.load);
    // A write fault that does not re-arm lookup: plan drops reserved fks +
    // last_loaded so re-lookup after Class A partial commit does not drift
    // next_tx_start. A re-arm resets load through the lookup generation.
    let load_ahead_reset = Arc::new(AtomicBool::new(false));
    hub.query.ensure_tip_flush_worker();

    let hub_wb = Arc::clone(&hub);
    let feed_wb = Arc::clone(&feed);
    let event_tx_wb = event_tx.clone();
    let accepted_wb = Arc::clone(&accepted);
    let loop_stats_wb = Arc::clone(&loop_stats);
    let q_wb = Arc::clone(&queues);
    let load_ahead_reset_wb = Arc::clone(&load_ahead_reset);
    let write_thr = std::thread::Builder::new()
        .name("ibd-confirm-write".into())
        .spawn(
            #[allow(clippy::cognitive_complexity)] // confirm write OS pipeline
            move || {
            info!("ibd: confirm write on dedicated OS thread");
            let stats = hub_wb.query.confirm_stats_arc();
            let _detach = ConfirmWriteDetach { query: &hub_wb.query, feed: &feed_wb };
            let freed = DropThread::spawn();
            // Non-contig leftover already note_write_recv'd; write it next iter.
            let mut leftover: Option<rbitcoin_query::ScriptOkBatch> = None;
            let mut pending_clear: Option<ArchivedBodyClear> = None;
            // A receive that brings no batch seals the barrier the last
            // batches left owed. A control message must not put that off.
            let seal_owed = || {
                if let Err(e) = hub_wb.query.seal_owed_tip() {
                    warn!("ibd: tip flush with no batch to write: {e}");
                }
            };
            loop {
                if let Some(clear) = pending_clear.take() {
                    finish_archived_clear(&hub_wb.query, clear);
                    continue;
                }
                let t_recv = Instant::now();
                let first = match leftover.take() {
                    Some(b) => b,
                    None => match write_rx.recv_timeout(Duration::from_millis(200)) {
                        Ok(rbitcoin_query::ConfirmWriteMsg::Batch(b)) => {
                            let n = b.len();
                            let wire = b.approx_wire_bytes();
                            let parents = b.parent_count();
                            q_wb.note_write_recv(n, wire, parents);
                            b
                        }
                        Ok(rbitcoin_query::ConfirmWriteMsg::Pin { height, hash, reply }) => {
                            let _ = reply.send(hub_wb.query.publish_seqsigwit_pin(height, hash));
                            seal_owed();
                            continue;
                        }
                        Ok(rbitcoin_query::ConfirmWriteMsg::Unpin {
                            height,
                            expect,
                            reply,
                        }) => {
                            let _ = reply.send(hub_wb.query.unpin_seqsigwit_pin(height, expect));
                            seal_owed();
                            continue;
                        }
                        Ok(rbitcoin_query::ConfirmWriteMsg::Restore {
                            params,
                            height,
                            epoch,
                            block,
                            reply,
                        }) => {
                            let _ = reply.send(
                                hub_wb.query.restore_seqsigwit_height(&params, height, epoch, &block),
                            );
                            seal_owed();
                            continue;
                        }
                        Ok(rbitcoin_query::ConfirmWriteMsg::ClearArchived { hash, reply }) => {
                            finish_archived_clear(
                                &hub_wb.query,
                                ArchivedBodyClear { hash, reply },
                            );
                            seal_owed();
                            continue;
                        }
                        // Query keeps a sender so clear can arrive. That sender
                        // also keeps `recv` from seeing disconnect at shutdown.
                        Ok(rbitcoin_query::ConfirmWriteMsg::Wake)
                        | Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                            if feed_wb.stopped() || hub_wb.query.confirm_cancelled() {
                                break;
                            }
                            seal_owed();
                            continue;
                        }
                        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                    },
                };
                let (mut batch, parts, next_left, clear) = drain_script_ok_write_queue(
                    &hub_wb.query,
                    first,
                    &write_rx,
                    write_drain_max_parts(write_queue_cap()),
                    |b| {
                        let n = b.len();
                        let wire = b.approx_wire_bytes();
                        let parents = b.parent_count();
                        q_wb.note_write_recv(n, wire, parents);
                    },
                );
                leftover = next_left;
                pending_clear = clear;
                let unheld = batch.wire_blocks.len().saturating_sub(batch.holds.len());
                loop_stats_wb
                    .decoded_unheld
                    .fetch_add(unheld as u64, Ordering::Relaxed);
                confirm_thr_stats::add_write_recv_wait(&stats, t_recv.elapsed());
                if confirm_stage_stopping(feed_wb.stopped(), hub_wb.query.confirm_cancelled()) {
                    // The writer already received a batch it will not commit.
                    feed_wb.fail_writer();
                    break;
                }
                publish_confirm_progress(&hub_wb.query);
                let first_h = batch.heights_hashes().first().map(|(h, _)| *h).unwrap_or(0);
                let t0 = Instant::now();
                let heights_hashes = batch.heights_hashes();
                let wire_sizes: Vec<u64> = batch
                    .wire_blocks()
                    .iter()
                    .map(|b| b.total_size() as u64)
                    .collect();
                let batch_epoch = batch.epoch;
                if write_batch_is_stale_plan(&hub_wb, &feed_wb, first_h, batch_epoch) {
                    debug!(Ibd,
                        "confirm write drop stale batch first={first_h} (tip moved)"
                    );
                    // This batch never reached the write, so a connected
                    // height was accepted by another batch that already sent
                    // its event. Release only an unconnected height; a
                    // connected one waits for that existing event.
                    finish_pre_write_stale(
                        &hub_wb,
                        &feed_wb,
                        &heights_hashes,
                        batch_epoch,
                    );
                    continue;
                }
                let headers = match batch.wire_headers() {
                    Ok(h) => h,
                    Err(e) => {
                        warn!("ibd: confirm write {e}");
                        // Publish failure before the last claim can disappear.
                        feed_wb.fail_writer();
                        feed_wb.finish_claim(heights_hashes.iter().map(|(h, _)| *h), batch_epoch);
                        break;
                    }
                };
                let meta: Vec<(u32, BlockHash)> = heights_hashes
                    .iter()
                    .map(|&(h, raw)| (h, BlockHash::from_byte_array(raw)))
                    .collect();
                // Same lock as a block connect. The chain tip must not move
                // while the relay-on purge is choosing the tip it stripped.
                // API reads are held only from the tip move to the strip's end.
                let mp_hold = hub_wb.mempool().cloned();
                let mut template_hold = mp_hold.as_ref().map(|mp| mp.connect_hold());
                let settle_window = mp_hold.as_ref().map(|mp| mp.settle_window());
                if let Some(window) = &settle_window {
                    let stats = Arc::clone(&stats);
                    window.on_close(move |held| {
                        rbitcoin_query::note_confirm(
                            &stats.write_settle_window_ns,
                            u64::try_from(held.as_nanos()).unwrap_or(u64::MAX),
                        );
                    });
                }
                let written = rbitcoin_net::tx_relay::open_at_tip_move(settle_window.as_ref(), || {
                    write_batch_trusted(&hub_wb, &mut batch)
                });
                match written {
                    Ok(_fks) => {
                        if let Some(window) = &settle_window {
                            window.open();
                        }
                        if let Err(e) = hub_wb.note_confirmed_tip_while(
                            &meta,
                            &headers,
                            template_hold.as_mut(),
                            settle_window,
                        ) {
                            warn!("ibd: confirm write note tip: {e}");
                        }
                        let t_deq = Instant::now();
                        for (index, (height, raw)) in heights_hashes.iter().enumerate() {
                            let hash = BlockHash::from_byte_array(*raw);
                            if let Err(e) = hub_wb.query.block_queue_dequeue_height(*height) {
                                rbitcoin_log::debug!(Ibd,
                                    "block_queue dequeue h={height}: {e}"
                                );
                            }
                            loop_stats_wb
                                .confirm_blocks
                                .fetch_add(1, Ordering::Relaxed);
                            accepted_wb.fetch_add(1, Ordering::SeqCst);
                            let share = accepted_block_wire(&wire_sizes, index);
                            if event_tx_wb
                                .send(ConfirmEvent::Accepted {
                                    hash,
                                    height: *height,
                                    wire_bytes: share,
                                })
                                .is_err()
                            {
                                feed_wb.fail_writer();
                                feed_wb.finish_claim(heights_hashes.iter().map(|(h, _)| *h), batch_epoch);
                                return;
                            }
                        }
                        feed_wb.finish_claim(heights_hashes.iter().map(|(h, _)| *h), batch_epoch);
                        let deq_ns = t_deq.elapsed().as_nanos() as u64;
                        rbitcoin_query::note_confirm(&stats.write_dequeue_ns, deq_ns);
                        // A full slot parks this thread, so the template goes first.
                        drop(template_hold);
                        let t_free = Instant::now();
                        freed.free(batch);
                        rbitcoin_query::note_confirm(
                            &stats.write_free_wait_ns,
                            t_free.elapsed().as_nanos() as u64,
                        );
                        let elapsed = t0.elapsed();
                        confirm_thr_stats::add_write_work(&stats, elapsed);
                    }
                    Err(e) => {
                        confirm_thr_stats::add_write_work(&stats, t0.elapsed());
                        let mut err = e;
                        let msg = err.to_string();
                        if confirm_stage_stopping(feed_wb.stopped(), err.is_cancelled()) {
                            feed_wb.fail_writer();
                            info!("ibd: confirm write aborted: {msg}");
                            break;
                        }
                        let (height, hash) = heights_hashes
                            .first()
                            .map(|(h, raw)| (*h, BlockHash::from_byte_array(*raw)))
                            .unwrap_or((first_h, BlockHash::from_byte_array([0u8; 32])));
                        let mut skip_stale = false;
                        if err.is_uring_session_fault() {
                            let all_connected = heights_hashes.iter().all(|(_, raw)| {
                                hub_wb.is_connected(&BlockHash::from_byte_array(*raw))
                            });
                            if all_connected {
                                match finish_connected_write_after_session_fault(
                                    &hub_wb.query,
                                    &heights_hashes,
                                ) {
                                    Ok(()) => {
                                        if let Some(window) = &settle_window {
                                            window.open();
                                        }
                                        if let Err(e) = hub_wb.note_confirmed_tip_while(
                                            &meta,
                                            &headers,
                                            template_hold.as_mut(),
                                            settle_window,
                                        ) {
                                            warn!("ibd: confirm write note tip: {e}");
                                        }
                                        for (index, (h, raw)) in heights_hashes.iter().enumerate() {
                                            let ha = BlockHash::from_byte_array(*raw);
                                            if let Err(e) =
                                                hub_wb.query.block_queue_dequeue_height(*h)
                                            {
                                                rbitcoin_log::debug!(Ibd,
                                                    "block_queue dequeue h={h}: {e}"
                                                );
                                            }
                                            loop_stats_wb
                                                .confirm_blocks
                                                .fetch_add(1, Ordering::Relaxed);
                                            accepted_wb.fetch_add(1, Ordering::SeqCst);
                                            let share = accepted_block_wire(&wire_sizes, index);
                                            if event_tx_wb
                                                .send(ConfirmEvent::Accepted {
                                                    hash: ha,
                                                    height: *h,
                                                    wire_bytes: share,
                                                })
                                                .is_err()
                                            {
                                                feed_wb.fail_writer();
                                                feed_wb.finish_claim(
                                                    heights_hashes.iter().map(|(hh, _)| *hh),
                                                    batch_epoch,
                                                );
                                                return;
                                            }
                                        }
                                        feed_wb.finish_claim(heights_hashes.iter().map(|(h, _)| *h), batch_epoch);
                                        continue;
                                    }
                                    Err(e2) => {
                                        err = e2;
                                        skip_stale = true;
                                    }
                                }
                            } else {
                                let t_rearm = Instant::now();
                                let wave: Vec<(u32, BlockHash, &bitcoin::Block)> = meta
                                    .iter()
                                    .zip(batch.wire_blocks())
                                    .map(|(&(h, ha), b)| (h, ha, b.as_ref()))
                                    .collect();
                                requeue_on_uring_recover(
                                    &hub_wb,
                                    &feed_wb,
                                    "ibd-confirm-write",
                                    &wave,
                                );
                                confirm_thr_stats::add_write_work(&stats, t_rearm.elapsed());
                                warn!(
                                    "ibd: confirm write uring recover @ {height} batch_parts={parts}: {err}"
                                );
                                continue;
                            }
                        }
                        let msg = err.to_string();
                        if drop_stale_write(
                            skip_stale,
                            write_batch_is_stale_plan(&hub_wb, &feed_wb, height, batch_epoch),
                        ) {
                            debug!(Ibd,
                                "confirm write drop stale batch first={height} ({msg})"
                            );
                            settle_failed_write(
                                &hub_wb,
                                &feed_wb,
                                &event_tx_wb,
                                &heights_hashes,
                                &wire_sizes,
                                batch_epoch,
                                &loop_stats_wb,
                                &accepted_wb,
                            );
                            continue;
                        }
                        let spent_connected = msg.contains("prevout already spent")
                            && heights_hashes.iter().all(|(_, raw)| {
                                hub_wb.is_connected(&BlockHash::from_byte_array(*raw))
                            });
                        if write_already_committed(
                            skip_stale,
                            hub_wb.is_connected(&hash),
                            spent_connected,
                        )
                        {
                            debug!(Ibd,
                                "confirm write skip already-committed @{height} ({msg})"
                            );
                            settle_failed_write(
                                &hub_wb,
                                &feed_wb,
                                &event_tx_wb,
                                &heights_hashes,
                                &wire_sizes,
                                batch_epoch,
                                &loop_stats_wb,
                                &accepted_wb,
                            );
                            continue;
                        }
                        let _handoff = feed_wb.retry_handoff();
                        feed_wb.finish_claim(heights_hashes.iter().map(|(h, _)| *h), batch_epoch);
                        loop_stats_wb
                            .confirm_reject_stops
                            .fetch_add(1, Ordering::Relaxed);
                        warn!(
                            "ibd: confirm write reject @ {height} batch_parts={parts}: {err}"
                        );
                        let class = ConfirmRejectClass::from_confirm(&err);
                        let t_rearm = Instant::now();
                        let wave: Vec<(u32, BlockHash, &bitcoin::Block)> = meta
                            .iter()
                            .zip(batch.wire_blocks())
                            .map(|(&(h, ha), b)| (h, ha, b.as_ref()))
                            .collect();
                        apply_write_reject(&hub_wb, &feed_wb, class, &wave, &load_ahead_reset_wb);
                        confirm_thr_stats::add_write_work(&stats, t_rearm.elapsed());
                        let _ = emit_confirm_reject(
                            &event_tx_wb,
                            &feed_wb,
                            height,
                            hash,
                            class,
                            msg,
                            heights_hashes.len(),
                            None,
                            RejectParent::from_lookup(&hub_wb, hash),
                        );
                    }
                }
            }
            info!("ibd: confirm write exit");
        })
        .unwrap_or_else(|e| {
            hub.query.detach_confirm_write();
            panic!("spawn ibd-confirm-write: {e}");
        });

    let hub_sc = Arc::clone(&hub);
    let feed_sc = Arc::clone(&feed);
    let event_tx_sc = event_tx.clone();
    let loop_stats_sc = Arc::clone(&loop_stats);
    let q_sc = Arc::clone(&queues);
    let scripts = std::thread::Builder::new()
        .name("ibd-confirm".into())
        .spawn(move || {
            info!(
                "ibd: confirm scripts on dedicated OS thread (publish waves; steal pool verifies)"
            );
            let stats = hub_sc.query.confirm_stats_arc();
            rbitcoin_query::drive_script_waves_with(
                &mat_rx,
                |batch, wait| {
                    confirm_thr_stats::add_script_recv_wait(&stats, wait);
                    q_sc.note_script_recv(
                        batch.len(),
                        batch.approx_wire_bytes(),
                        batch.parent_count(),
                    );
                },
                |outcome, _meta| {
                    let stage_ns =
                        confirm_thr_stats::stage_wall_ns(outcome.work_ns, outcome.index_done_ns);
                    loop_stats_sc
                        .confirm_ns
                        .fetch_add(stage_ns, Ordering::Relaxed);
                    confirm_thr_stats::add_script_work(
                        &stats,
                        confirm_thr_stats::script_work_from_verify_ns(stage_ns),
                    );
                    let wb = outcome.batch.len();
                    let ww = outcome.batch.approx_wire_bytes();
                    let parents = outcome.batch.parent_count();
                    let t_send = Instant::now();
                    if q_sc
                        .send_write(wb, ww, parents, || {
                            write_tx
                                .send(rbitcoin_query::ConfirmWriteMsg::Batch(outcome.batch))
                                .map_err(drop)
                        })
                        .is_err()
                    {
                        info!("ibd: confirm write channel closed");
                        return false;
                    }
                    confirm_thr_stats::add_script_send_wait(&stats, t_send.elapsed());
                    !confirm_stage_stopping(feed_sc.stopped(), hub_sc.query.confirm_cancelled())
                },
                |e, meta, dropped| {
                    confirm_thr_stats::add_script_work(&stats, Duration::ZERO);
                    let msg = e.to_string();
                    if confirm_stage_stopping(feed_sc.stopped(), e.is_cancelled()) {
                        info!("ibd: confirm scripts aborted: {msg}");
                        return false;
                    }
                    let session_fault = e.is_uring_session_fault();
                    let class = ConfirmRejectClass::from_confirm(&e);
                    // A retried, engine-faulted, or session-faulted wave goes
                    // back with the batches dropped behind it; a one-block
                    // verdict drops its block.
                    let retried = class.isolate_if_batched(meta.heights_hashes.len())
                        == ConfirmRejectClass::Cascade;
                    let t_rearm = Instant::now();
                    let full: Vec<(u32, BlockHash, &bitcoin::Block)> = std::iter::once(&meta)
                        .chain(dropped)
                        .flat_map(|m| m.heights_hashes.iter().zip(&m.wire_blocks))
                        .map(|(&(h, raw), b)| (h, BlockHash::from_byte_array(raw), b.as_ref()))
                        .collect();
                    if session_fault {
                        requeue_on_uring_recover(
                            &hub_sc,
                            &feed_sc,
                            "ibd-confirm-scripts",
                            script_reject_wave(retried, session_fault, class, &full),
                        );
                        confirm_thr_stats::add_script_work(&stats, t_rearm.elapsed());
                        warn!("ibd: confirm scripts uring recover @ {}: {e}", meta.first_h);
                        return true;
                    }
                    let (height, hash) = meta
                        .heights_hashes
                        .first()
                        .map(|(h, raw)| (*h, BlockHash::from_byte_array(*raw)))
                        .unwrap_or((meta.first_h, BlockHash::from_byte_array([0u8; 32])));
                    let _handoff = feed_sc.retry_handoff();
                    feed_sc.finish_claim(meta.heights_hashes.iter().map(|(h, _)| *h), meta.epoch);
                    for d in dropped {
                        feed_sc.finish_claim(d.heights_hashes.iter().map(|(h, _)| *h), d.epoch);
                    }
                    loop_stats_sc
                        .confirm_reject_stops
                        .fetch_add(1, Ordering::Relaxed);
                    warn!("ibd: confirm scripts reject @ {height} (batch first {hash}): {e}");
                    rearm_script_reject(&hub_sc, &feed_sc, retried, session_fault, class, &full);
                    confirm_thr_stats::add_script_work(&stats, t_rearm.elapsed());
                    let _ = emit_confirm_reject(
                        &event_tx_sc,
                        &feed_sc,
                        height,
                        hash,
                        class,
                        msg,
                        meta.heights_hashes.len(),
                        None,
                        RejectParent::from_lookup(&hub_sc, hash),
                    );
                    true
                },
                || confirm_stage_stopping(feed_sc.stopped(), hub_sc.query.confirm_cancelled()),
            );
            drop(write_tx);
            let clean =
                write_thr.join().is_ok() && !feed_sc.tip_reads.lock().unwrap().writer_failed;
            q_sc.writer_joined.store(clean, Ordering::Release);
            info!("ibd: confirm scripts exit");
        })
        .expect("spawn ibd-confirm");

    let hub_load = Arc::clone(&hub);
    let feed_load = Arc::clone(&feed);
    let event_tx_load = event_tx.clone();
    let loop_stats_load = Arc::clone(&loop_stats);
    let queues_load = Arc::clone(&queues);
    let load_ahead_reset_load = Arc::clone(&load_ahead_reset);
    let retain_extra = Arc::new(AtomicU32::new(0));
    let retain_extra_load = Arc::clone(&retain_extra);
    let load_join = std::thread::Builder::new()
        .name("ibd-confirm-load".into())
        .spawn(
            #[allow(clippy::cognitive_complexity)] // confirm load OS pipeline
            move || {
            info!(
                "ibd: confirm load on dedicated OS thread (claim resolve-complete → stamp+pin)"
            );
            let mut lookup_ahead = LoadAheadState::new(&hub_load);
            lookup_ahead.retain_extra = retain_extra_load;
            let mut stamped_gen: Option<u32> = None;
            let stats = hub_load.query.confirm_stats_arc();
            loop {
                if confirm_stage_stopping(feed_load.stopped(), hub_load.query.confirm_cancelled()) {
                    break;
                }
                let t_hygiene = Instant::now();
                lookup_ahead.apply_disconnect(&hub_load);
                confirm_thr_stats::add_load_prune(&stats, t_hygiene.elapsed());
                if feed_load.stopped() {
                    drop(mat_tx);
                    rbitcoin_consensus::unpark_script_publisher();
                    let _ = scripts.join();
                    return;
                }
                let t_recv = Instant::now();
                let lb = match load_rx.recv_timeout(Duration::from_millis(20)) {
                    Ok(b) => b,
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                        confirm_thr_stats::add_load_recv_wait(&stats, t_recv.elapsed());
                        continue;
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                };
                confirm_thr_stats::add_load_pack(&stats, t_recv.elapsed());
                let drop_below = lb.drop_inflight_below;
                let drop_floor = lb.drop_inflight_floor;
                let n = lb.items.len();
                let wire: usize = lb
                    .items
                    .iter()
                    .map(|(_, _, w)| {
                        rbitcoin_query::block_wire_len_from_pres(
                            w.block.txdata.len(),
                            w.pres.as_ref(),
                        )
                    })
                    .sum();
                queues_load.note_load_recv(n, wire);
                let parent_ids = lb.parent_ids;
                let claim_epoch = lb.epoch;
                let wave_gen = lb.gen;
                let Some(batch) =
                    claim_load_wave(&hub_load, &feed_load, lb.items, claim_epoch, wave_gen)
                else {
                    continue;
                };
                // After the recv: a rejected wave's bodies are offered back
                // and retaken at once, so a reset seen only before the recv
                // lets the retake stamp from the plan it just failed with.
                let t_reset = Instant::now();
                if load_ahead_reset_load.swap(false, Ordering::AcqRel)
                    || stamped_gen != Some(wave_gen)
                {
                    lookup_ahead.clear_all(&hub_load);
                }
                stamped_gen = Some(wave_gen);
                confirm_thr_stats::add_load_prune(&stats, t_reset.elapsed());
                if batch.is_empty() {
                    if drop_below.is_some() {
                        let t_prune = Instant::now();
                        lookup_ahead.drop_inflight_below(
                            drop_below,
                            drop_floor,
                            &hub_load,
                            &queues_load,
                        );
                        confirm_thr_stats::add_load_prune(&stats, t_prune.elapsed());
                    }
                    continue;
                }
                let expect_h = batch[0].0;
                if confirm_stage_stopping(feed_load.stopped(), hub_load.query.confirm_cancelled()) {
                    let req: Vec<(u32, BlockHash)> =
                        batch.iter().map(|(h, ha, _)| (*h, *ha)).collect();
                    feed_load.requeue_wire(&req);
                    drop(mat_tx);
                    rbitcoin_consensus::unpark_script_publisher();
                    let _ = scripts.join();
                    return;
                }

                let store_path_lo = match hub_load.tip_height() {
                    None => 0u32,
                    Some(t) => t.saturating_add(1),
                };
                let use_pipe = expect_h >= store_path_lo;
                let wire_batch = batch;
                let t_clone = Instant::now();
                let plan_items = load_stamp_items(wire_batch.iter().map(|(h, _, w)| {
                    (
                        *h,
                        Arc::clone(&w.block),
                        Arc::clone(&w.pres),
                    )
                }));
                confirm_thr_stats::add_load_clone(&stats, t_clone.elapsed());
                let mut carried_need = Vec::new();
                let mut carried_header_fks = Vec::with_capacity(wire_batch.len());
                let mut carried_header_hashes = Vec::with_capacity(wire_batch.len());
                for (_, ha, w) in &wire_batch {
                    carried_need.extend_from_slice(&w.spend_keys);
                    carried_header_fks.push(rbitcoin_primitives::Fk(w.header_fk));
                    carried_header_hashes.push(ha.to_byte_array());
                }
                let t_stamp = Instant::now();
                let plan_res = {
                    let pipe = lookup_ahead.pipeline_for(
                        expect_h,
                        store_path_lo,
                        parent_ids.clone(),
                        carried_need,
                        carried_header_fks,
                        carried_header_hashes,
                    );
                    load_bulk_stamp(
                        &hub_load.query,
                        &hub_load.params,
                        hub_load.milestone,
                        &plan_items,
                        if use_pipe { Some(&pipe) } else { None },
                    )
                };
                confirm_thr_stats::add_load_stamp(&stats, t_stamp.elapsed());
                let stamped = match plan_res {
                    Ok(s) => s,
                    Err(e) => {
                        let msg = e.to_string();
                        if confirm_stage_stopping(feed_load.stopped(), e.is_cancelled()) {
                            drop(mat_tx);
                            rbitcoin_consensus::unpark_script_publisher();
                            let _ = scripts.join();
                            return;
                        }
                        let session_fault = e.is_uring_session_fault();
                        await_batches_below_reject(&hub_load, &feed_load, expect_h);
                        let parent_check = match (&e, wire_batch.as_slice()) {
                            (
                                rbitcoin_query::ConfirmError::Rules(
                                    rbitcoin_consensus::ConsensusError::MissingPrevout,
                                ),
                                [(_, _, w)],
                            ) => {
                                let t_check = Instant::now();
                                let check = check_missing_parent(&hub_load, &feed_load, &w.block);
                                confirm_thr_stats::add_load_reject(&stats, t_check.elapsed());
                                Some(check)
                            }
                            _ => None,
                        };
                        let t_rewind = Instant::now();
                        if session_fault {
                            hub_load.query.uring_recover_or_abort("ibd-confirm-load");
                        }
                        let first_hash = wire_batch[0].1;
                        let sender = wire_sender(&wire_batch[0].2);
                        let wave = wire_batch
                            .iter()
                            .map(|(h, ha, w)| (*h, *ha, w.block.as_ref(), w.sender))
                            .collect::<Vec<_>>();
                        let class = if session_fault {
                            ConfirmRejectClass::EngineFault
                        } else {
                            load_reject_class(&hub_load, stamp_reject_class(&e, parent_check), &wave)
                        };
                        load_fail_rewind_wave(
                            &feed_load,
                            &hub_load,
                            &mut lookup_ahead,
                            expect_h,
                            class,
                            &wave,
                        );
                        confirm_thr_stats::add_load_prune(&stats, t_rewind.elapsed());
                        if session_fault {
                            warn!(
                                "ibd: confirm load stamp uring recover {first_hash} @ {expect_h}: {e}"
                            );
                            continue;
                        }
                        loop_stats_load
                            .confirm_reject_stops
                            .fetch_add(1, Ordering::Relaxed);
                        let log_msg = match parent_check {
                            Some(ParentCheck::Missing(txid)) => format!(
                                "missing prevout: parent {} is not on the connected chain",
                                bitcoin::Txid::from_byte_array(txid)
                            ),
                            Some(ParentCheck::OffTip) => {
                                "missing prevout before its parent block is the tip (retry)".into()
                            }
                            Some(ParentCheck::Engine) | None => {
                                stamp_reject_operator_msg(&msg, &stats)
                            }
                        };
                        let (if_l, if_n, _) = lookup_ahead.in_flight.size_snapshot();
                        let drain_fk = hub_load.query.head_drain_fk();
                        let fence_h = hub_load.query.fence_tip_height();
                        warn!(
                            "ibd: confirm load stamp reject {first_hash} @ {expect_h}: {log_msg} \
                             iflight={if_l}L/{if_n} drain_fk={drain_fk} fence_h={fence_h:?}"
                        );
                        let _ = emit_confirm_reject(
                            &event_tx_load,
                            &feed_load,
                            expect_h,
                            first_hash,
                            class,
                            log_msg,
                            wire_batch.len(),
                            sender,
                            RejectParent::from_lookup(&hub_load, first_hash),
                        );
                        std::thread::sleep(Duration::from_millis(50));
                        continue;
                    }
                };
                if let Some(ref p) = stamped.plan {
                    if let Some((lh, raw)) = wire_batch
                        .iter()
                        .map(|(h, ha, _)| (*h, ha.to_byte_array()))
                        .max_by_key(|(h, _)| *h)
                    {
                        lookup_ahead.note_lookup_ok(p, lh, raw);
                    }
                } else {
                    lookup_ahead.note_archived_creates(
                        stamped.archived_create_pairs(),
                        stamped.last_height_hash(),
                    );
                }
                if drop_below.is_some() {
                    let t_prune = Instant::now();
                    lookup_ahead.drop_inflight_below(
                        drop_below,
                        drop_floor,
                        &hub_load,
                        &queues_load,
                    );
                    confirm_thr_stats::add_load_prune(&stats, t_prune.elapsed());
                }
                let pipe = lookup_ahead.pipeline_for(
                    expect_h,
                    store_path_lo,
                    parent_ids,
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                );
                let heights_hashes: Vec<(u32, BlockHash)> = wire_batch
                    .iter()
                    .map(|(h, ha, _)| (*h, *ha))
                    .collect();
                let first_hash = heights_hashes[0].1;

                struct LiveGuard<'a> {
                    stats: &'a LoopStats,
                }
                impl Drop for LiveGuard<'_> {
                    fn drop(&mut self) {
                        self.stats.confirm_end();
                    }
                }
                loop_stats_load.confirm_begin(expect_h, heights_hashes.len() as u32, 0);
                let _live_guard = LiveGuard {
                    stats: &loop_stats_load,
                };

                let pin0 = stats.load_ns.load(std::sync::atomic::Ordering::Relaxed);
                let asm0 = stats.connect_ns.load(std::sync::atomic::Ordering::Relaxed);
                let mat_res = rbitcoin_query::confirm_run::waive_batch(hub_load.query.trust_peer(), || {
                    hub_load.confirm_wire_load_from_plan(stamped, Some(&pipe))
                });
                let pin_d = stats
                    .load_ns
                    .load(std::sync::atomic::Ordering::Relaxed)
                    .saturating_sub(pin0);
                let asm_d = stats
                    .connect_ns
                    .load(std::sync::atomic::Ordering::Relaxed)
                    .saturating_sub(asm0);
                confirm_thr_stats::add_load_pin(&stats, Duration::from_nanos(pin_d));
                confirm_thr_stats::add_load_asm(&stats, Duration::from_nanos(asm_d));
                drop(_live_guard);

                if confirm_stage_stopping(feed_load.stopped(), hub_load.query.confirm_cancelled()) {
                    drop(mat_tx);
                    rbitcoin_consensus::unpark_script_publisher();
                    let _ = scripts.join();
                    return;
                }

                match mat_res {
                    Ok(mut outcome) => {
                        outcome.batch.epoch = claim_epoch;
                        outcome.batch.holds = wire_batch
                            .iter()
                            .map(|(_, _, w)| Arc::clone(&w.heap))
                            .collect();
                        let prepared_n = outcome.batch.len();
                        let wire = outcome.batch.approx_wire_bytes();
                        let parents = outcome.batch.parent_count();
                        let t_send = Instant::now();
                        if queues_load
                            .send_script(prepared_n, wire, parents, || {
                                mat_tx
                                    .send((outcome.batch, outcome.work_ns))
                                    .map_err(drop)
                            })
                            .is_err()
                        {
                            info!("ibd: confirm scripts channel closed");
                            rbitcoin_consensus::unpark_script_publisher();
                            let _ = scripts.join();
                            return;
                        }
                        rbitcoin_consensus::unpark_script_publisher();
                        confirm_thr_stats::add_load_send_wait(&stats, t_send.elapsed());
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        if matches!(e, rbitcoin_net::error::NetError::Cancelled) {
                            info!("ibd: confirm load cancelled @ {expect_h}");
                            drop(mat_tx);
                            rbitcoin_consensus::unpark_script_publisher();
                            let _ = scripts.join();
                            return;
                        }
                        let session_fault =
                            rbitcoin_store::StoreError::is_uring_session_fault_msg(&msg);
                        await_batches_below_reject(&hub_load, &feed_load, expect_h);
                        let t_rewind = Instant::now();
                        if session_fault {
                            hub_load.query.uring_recover_or_abort("ibd-confirm-load");
                        }
                        let wave = wire_batch
                            .iter()
                            .map(|(h, ha, w)| (*h, *ha, w.block.as_ref(), w.sender))
                            .collect::<Vec<_>>();
                        let class = if session_fault {
                            ConfirmRejectClass::EngineFault
                        } else {
                            load_reject_class(&hub_load, ConfirmRejectClass::from_net(&e), &wave)
                        };
                        let sender = wire_sender(&wire_batch[0].2);
                        // A pin-stage invariant miss can be a stale-fk plan
                        // race, not a store fault: retry it one block at a
                        // time, as a cascade. A session fault is not a race.
                        rewind_after_load_reject(
                            &feed_load,
                            &hub_load,
                            &mut lookup_ahead,
                            expect_h,
                            class,
                            session_fault,
                            &wave,
                        );
                        confirm_thr_stats::add_load_prune(&stats, t_rewind.elapsed());
                        if session_fault {
                            warn!(
                                "ibd: confirm load uring recover {first_hash} @ {expect_h}: {e}"
                            );
                            continue;
                        }
                        loop_stats_load
                            .confirm_reject_stops
                            .fetch_add(1, Ordering::Relaxed);
                        warn!("ibd: confirm load reject {first_hash} @ {expect_h}: {e}");
                        if emit_confirm_reject(
                            &event_tx_load,
                            &feed_load,
                            expect_h,
                            first_hash,
                            class,
                            msg,
                            heights_hashes.len(),
                            sender,
                            RejectParent::from_lookup(&hub_load, first_hash),
                        )
                        .is_err()
                        {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(10));
                        continue;
                    }
                }
                // Body HWM only — in-flight drop is the marked last-batch path above.
                lookup_ahead.sync_body_hwm(&hub_load);
            }
            drop(mat_tx);
            rbitcoin_consensus::unpark_script_publisher();
            let _ = scripts.join();
            info!("ibd: confirm load exit");
        })
        .expect("spawn ibd-confirm-load");

    let queues_lookup = Arc::clone(&queues);
    let event_tx_lookup = event_tx.clone();
    let lookup_join = std::thread::Builder::new()
        .name("ibd-confirm-lookup".into())
        .spawn(move || {
            info!("ibd: confirm lookup on dedicated OS thread (in-order BQ take → loadq)");
            let queues_lookup = queues_lookup;
            let stats = hub.query.confirm_stats_arc();
            let mut disco_seen = 0u64;
            let mut lookup_faults = LookupFaultPolicy::default();
            let mut undrained = rbitcoin_query::UndrainedCreates::default();
            loop {
                if feed.stopped() {
                    break;
                }
                if feed.held() {
                    let g = feed.inner.lock().unwrap_or_else(|err| err.into_inner());
                    drop(wait_feed_timeout(&feed.cv, g));
                    continue;
                }
                if hub.query.take_disconnect(&mut disco_seen).is_some() {
                    let _handoff = feed.retry_handoff();
                    hub.query.set_lookup_taken_hi(None);
                }
                let t_sel = Instant::now();
                let skip: std::collections::HashSet<u32> = {
                    let g = feed.inner.lock().unwrap();
                    g.inflight.iter().copied().collect()
                };
                let tip = hub.tip_height();
                let path_lo = if tip.is_none() {
                    0u32
                } else {
                    tip.unwrap_or(0).saturating_add(1)
                };
                let remaining = load_queue_cap().saturating_sub(queues_lookup.snap().0);
                if remaining == 0 {
                    let t_wait = Instant::now();
                    let g = feed.inner.lock().unwrap();
                    if feed.stopped() {
                        break;
                    }
                    drop(wait_feed_timeout(&feed.cv, g));
                    confirm_thr_stats::add_lookup_send_wait(&stats, t_wait.elapsed());
                    confirm_thr_stats::add_lookup_claim(&stats, t_wait.elapsed());
                    continue;
                }
                // Isolation retries one block through the whole pipeline. A
                // reject while an earlier block is still in write would
                // rewind under it and stamp the next plan from stale fks.
                // A re-arm isolates, bumps the generation, then offers bodies
                // back: read the generation first and re-check it after the
                // selection, so a wave never mixes the two sides of a re-arm.
                let taken_gen = hub.query.lookup_taken_gen();
                let single = feed.single_block();
                if single && (!skip.is_empty() || hub.query.lookup_taken_hi() > tip) {
                    let t_wait = Instant::now();
                    confirm_thr_stats::add_lookup_other(&stats, t_wait.duration_since(t_sel));
                    let g = feed.inner.lock().unwrap();
                    if feed.stopped() {
                        break;
                    }
                    drop(wait_feed_timeout(&feed.cv, g));
                    confirm_thr_stats::add_lookup_claim(&stats, t_wait.elapsed());
                    continue;
                }
                let run_max = if single { 1 } else { CONFIRM_RUN_MAX_BLOCKS };
                let max_blocks = if single {
                    1
                } else {
                    remaining
                        .saturating_mul(run_max)
                        .min(rbitcoin_query::BQ_RESOLVE_WAVE_MAX_BLOCKS)
                };
                let max_inputs = (remaining as u32)
                    .saturating_mul(confirm_batch_max_inputs())
                    .min(rbitcoin_query::BQ_RESOLVE_WAVE_MAX_INPUTS);
                let mut lens = Vec::new();
                let charge = feed.unproven_lead_active();
                let wave_h = hub.query.block_queue_unresolved_heights(
                    path_lo,
                    &skip,
                    max_blocks,
                    charge.then_some(&mut lens),
                );
                // A cap that appears during the queue walk still applies. No
                // copied size means a byte charge stops instead of overspending.
                // Both caps clear leaves the wave as the queue returned it.
                let claim_epoch = feed.epoch();
                let wave_h = if feed.lead_charged_or_now(charge) {
                    take_unproven_lead_at(
                        &feed,
                        charge.then_some(lens.as_slice()),
                        wave_h,
                        claim_epoch,
                    )
                } else {
                    wave_h
                };
                confirm_thr_stats::add_lookup_other(&stats, t_sel.elapsed());
                if hub.query.lookup_taken_gen() != taken_gen {
                    feed.release_unclaimed(wave_h.iter().copied(), claim_epoch);
                    continue;
                }
                let mut did = false;
                if !wave_h.is_empty() {
                    let t_wave = Instant::now();
                    undrained.set_retain_extra(retain_extra.load(Ordering::Acquire));
                    let wave = lookup_bulk_wave(
                        &hub.query,
                        &hub.params,
                        hub.milestone,
                        &wave_h,
                        taken_gen,
                        max_blocks,
                        max_inputs,
                        &mut undrained,
                    );
                    queues_lookup.note_undrained_bytes(undrained.heap_bytes());
                    match wave {
                        Ok(wave) if wave.items.is_empty() && wave.undecodable.is_none() => {
                            lookup_faults.on_success();
                            feed.release_unclaimed(wave_h.iter().copied(), claim_epoch);
                        }
                        Ok(wave) => {
                            if let Some((h, hash)) = wave.undecodable {
                                warn!("ibd: body queue wire @{h} does not decode; dropped");
                                if emit_confirm_reject(
                                    &event_tx_lookup,
                                    &feed,
                                    h,
                                    BlockHash::from_byte_array(hash),
                                    ConfirmRejectClass::SoftWire(SoftWireKind::Context),
                                    "body queue wire does not decode".into(),
                                    1,
                                    None,
                                    RejectParent::from_lookup(
                                        &hub,
                                        BlockHash::from_byte_array(hash),
                                    ),
                                )
                                .is_err()
                                {
                                    feed.release_unclaimed(wave_h.iter().copied(), claim_epoch);
                                    break;
                                }
                                feed.release_unclaimed([h], claim_epoch);
                            }
                            let counts: Vec<u32> =
                                wave.items.iter().map(|(_, _, w)| w.n_inputs).collect();
                            let t_kind = Instant::now();
                            let probe = || {
                                wave.items
                                    .iter()
                                    .map(|(_, _, w)| hub.query.header_has_class_a_body(w.header_fk))
                                    .collect::<Result<Vec<_>, _>>()
                            };
                            let kinds: Vec<bool> = match probe().and_then(|k| {
                                if !k.iter().any(|&has_body| has_body) {
                                    return Ok(k);
                                }
                                let fks: Vec<rbitcoin_primitives::Fk> = wave
                                    .items
                                    .iter()
                                    .filter_map(|(_, _, w)| {
                                        rbitcoin_primitives::Fk::new(w.header_fk)
                                    })
                                    .collect();
                                hub.query.clear_stale_archived_bodies(&fks)?;
                                probe()
                            }) {
                                Ok(k) => {
                                    lookup_faults.on_success();
                                    k
                                }
                                Err(e) => {
                                    confirm_thr_stats::add_lookup_other(&stats, t_kind.elapsed());
                                    let stop = handle_lookup_wave_err(
                                        &rbitcoin_query::ConfirmError::from(e),
                                        &mut lookup_faults,
                                        &hub,
                                        &feed,
                                        &event_tx_lookup,
                                        &wave_h,
                                        path_lo,
                                    );
                                    let undecoded = wave.undecodable.map(|(h, _)| h);
                                    feed.release_unclaimed(
                                        wave_h.iter().copied().filter(|&h| Some(h) != undecoded),
                                        claim_epoch,
                                    );
                                    if stop {
                                        break;
                                    }
                                    continue;
                                }
                            };
                            did = true;
                            confirm_thr_stats::add_lookup_other(&stats, t_kind.elapsed());
                            if kinds.iter().any(|&has_body| has_body) {
                                let archived: Vec<u32> = wave
                                    .items
                                    .iter()
                                    .zip(kinds.iter())
                                    .filter_map(|(&(h, _, _), &has_body)| has_body.then_some(h))
                                    .collect();
                                undrained.forget_heights(&archived);
                            }
                            let parts = split_wave_into_load_batches_kind(
                                &counts,
                                &kinds,
                                confirm_batch_max_inputs(),
                                run_max,
                            );
                            let mut batches = load_batches_from_wave(
                                &wave.items,
                                &parts,
                                remaining,
                                &wave.parent_ids,
                                wave.drain_fence_hi,
                                wave.prune_floor,
                            );
                            for batch in &mut batches {
                                batch.epoch = claim_epoch;
                                batch.gen = taken_gen;
                            }
                            let mut batches = batches.into_iter();
                            while let Some(batch) = batches.next() {
                                let t_send = Instant::now();
                                let n = batch.items.len();
                                let claim_heights: Vec<u32> =
                                    batch.items.iter().map(|(h, _, _)| *h).collect();
                                let wire: usize = batch
                                    .items
                                    .iter()
                                    .map(|(_, _, w)| {
                                        rbitcoin_query::block_wire_len_from_pres(
                                            w.block.txdata.len(),
                                            w.pres.as_ref(),
                                        )
                                    })
                                    .sum();
                                // Take before the send: a take that loses to a
                                // re-arm leaves its rows queued and is not sent.
                                if !matches!(
                                    rbitcoin_query::take_wave_items_for_load(
                                        &hub.query,
                                        &batch.items,
                                        taken_gen,
                                    ),
                                    Ok(true)
                                ) {
                                    feed.release_unclaimed(claim_heights, claim_epoch);
                                    for rest in batches {
                                        feed.release_unclaimed(
                                            rest.items.iter().map(|(h, _, _)| *h),
                                            claim_epoch,
                                        );
                                    }
                                    break;
                                }
                                if queues_lookup
                                    .send_load(n, wire, || load_tx.send(batch).map_err(drop))
                                    .is_err()
                                {
                                    feed.release_unclaimed(claim_heights, claim_epoch);
                                    for rest in batches {
                                        feed.release_unclaimed(
                                            rest.items.iter().map(|(h, _, _)| *h),
                                            claim_epoch,
                                        );
                                    }
                                    break;
                                }
                                confirm_thr_stats::add_lookup_send_wait(&stats, t_send.elapsed());
                            }
                            feed.notify();
                        }
                        Err(e) => {
                            let stop = handle_lookup_wave_err(
                                &e,
                                &mut lookup_faults,
                                &hub,
                                &feed,
                                &event_tx_lookup,
                                &wave_h,
                                path_lo,
                            );
                            feed.release_unclaimed(wave_h.iter().copied(), claim_epoch);
                            if stop {
                                break;
                            }
                        }
                    }
                    confirm_thr_stats::add_lookup_stamp(&stats, t_wave.elapsed());
                }
                if lookup_should_wait(did) {
                    let t_wait = Instant::now();
                    let g = feed.inner.lock().unwrap();
                    if feed.stopped() {
                        break;
                    }
                    drop(wait_feed_timeout(&feed.cv, g));
                    confirm_thr_stats::add_lookup_send_wait(&stats, t_wait.elapsed());
                    confirm_thr_stats::add_lookup_claim(&stats, t_wait.elapsed());
                }
            }
            feed.notify();
            let _ = load_join.join();
            hub.query.stop_tip_flush_worker();
            info!("ibd: confirm lookup exit");
        })
        .expect("spawn ibd-confirm-lookup");
    (lookup_join, queues)
}

/// Offer a run of claim-ready heights starting at tip+1 into the confirm feed.
///
/// Pre-noting ahead of tip lets the engine batch multi-block waves when the
/// **body queue** leads tip. Caps at [`OFFER_AHEAD`].
///
/// Claim-ready = body-queue wire only (not Class A alone, not zombie pending).
///
/// Uses `height_to_hash` for **O(OFFER_AHEAD)** work — never scans the full
/// ordered path (that pegged a core at ~130k headers with tip frozen).
pub fn offer_confirm_ready<S: std::hash::BuildHasher>(
    feed: &ConfirmFeed,
    height_to_hash: &impl HeightOccupants,
    prev_of: &std::collections::HashMap<BlockHash, BlockHash, S>,
    body: &mut BodyPresence,
    hub: &ChainHub,
    max_ready_height: &mut u32,
    max_ready_shared: &AtomicU32,
) -> u32 {
    let height_limit = if feed.height_capped.load(Ordering::Acquire) {
        feed.inner.lock().unwrap().height_limit
    } else {
        None
    };
    let expect = match hub.tip_height() {
        None => 0u32,
        Some(t) => t.saturating_add(1),
    };
    let limit = expect.saturating_add(OFFER_AHEAD);
    let mut noted = 0u32;
    for ht in expect..=limit {
        if height_limit.is_some_and(|cap| ht > cap) {
            break;
        }
        let Some(hash) = height_to_hash.occupant(ht) else {
            break;
        };
        if hub.has_block(&hash) {
            continue;
        }
        if ht == expect {
            match prev_of.get(&hash) {
                Some(prev) if hub.tip_hash() == Some(*prev) => {}
                _ => break,
            }
        }
        if body.is_rejected(&hash) {
            // Tip is frozen on a consensus-invalid block. Densify must not
            // keep fetching above this height (download gate).
            break;
        }
        if !super::progress::claim_ready(hub, body, ht, &hash) {
            break;
        }
        *max_ready_height = (*max_ready_height).max(ht);
        max_ready_shared.store(*max_ready_height, Ordering::Relaxed);
        feed.note(ht, hash);
        noted += 1;
    }
    noted
}

/// Heights lookup may claim. Above the matched height, a body spends
/// `lead_bytes_left` once. A height already reserved is claimed again without
/// a second charge, but a larger replacement body charges the increase so the
/// reservation still covers what the new claim loads. Each claim records its
/// lookup epoch so a stale drop releases only its own claim. `wires` is each
/// height's charge, copied with the unresolved-heights walk. A missing charge
/// stops the run while a byte cap is set, so an unsized body cannot pass the
/// budget. Both caps empty returns `heights` unchanged.
#[doc(hidden)]
pub fn take_unproven_lead(
    feed: &ConfirmFeed,
    wires: Option<&[u64]>,
    heights: Vec<u32>,
) -> Vec<u32> {
    take_unproven_lead_at(feed, wires, heights, feed.epoch())
}

/// [`take_unproven_lead`] with the lookup epoch that owns the new claims.
#[doc(hidden)]
pub fn take_unproven_lead_at(
    feed: &ConfirmFeed,
    wires: Option<&[u64]>,
    heights: Vec<u32>,
    claim_epoch: u64,
) -> Vec<u32> {
    let mut g = feed.inner.lock().unwrap();
    if g.height_limit.is_none() && g.lead_bytes_left.is_none() {
        drop(g);
        feed.lead_byte_short.store(false, Ordering::Release);
        return heights;
    }
    let wave_empty = heights.is_empty();
    let mut out = Vec::with_capacity(heights.len());
    let mut bytes_left = g.lead_bytes_left;
    let mut reserved = Vec::new();
    let mut short = false;
    let mut missing_wire = false;
    for (i, ht) in heights.into_iter().enumerate() {
        if g.height_limit.is_some_and(|cap| ht > cap) {
            break;
        }
        if ht > g.lead_from {
            if let Some(&held) = g.lead_reserved.get(&ht) {
                let Some(wire) = wires.and_then(|w| w.get(i)).copied() else {
                    missing_wire = true;
                    break;
                };
                if wire > held {
                    let Some(left) = bytes_left else {
                        missing_wire = true;
                        break;
                    };
                    let extra = wire - held;
                    if extra > left {
                        short = true;
                        break;
                    }
                    bytes_left = Some(left - extra);
                    reserved.push((ht, wire));
                }
            } else if let Some(left) = bytes_left {
                let Some(wire) = wires.and_then(|w| w.get(i)).copied() else {
                    missing_wire = true;
                    break;
                };
                if wire > left {
                    short = true;
                    break;
                }
                bytes_left = Some(left - wire);
                reserved.push((ht, wire));
            }
        }
        out.push(ht);
    }
    if g.lead_bytes_left.is_some() {
        // The remainder already matches the next install of the same allowance.
        g.lead_bytes_left = bytes_left;
        for (ht, wire) in reserved {
            g.lead_reserved.insert(ht, wire);
        }
        for &ht in &out {
            if ht > g.lead_from {
                g.lead_claims.entry(ht).or_default().push(claim_epoch);
            }
        }
    }
    if !wave_empty {
        if short {
            feed.lead_byte_short.store(true, Ordering::Release);
        } else if !missing_wire {
            feed.lead_byte_short.store(false, Ordering::Release);
        }
    }
    drop(g);
    out
}

/// The batch stays with the caller: a failed write offers its bodies back,
/// and a finished one goes to the [`DropThread`].
fn write_batch_trusted(
    hub: &rbitcoin_net::ChainHub,
    batch: &mut rbitcoin_query::ScriptOkBatch,
) -> Result<Vec<rbitcoin_primitives::Fk>, rbitcoin_query::ConfirmError> {
    rbitcoin_query::confirm_run::waive_batch(hub.query.trust_peer(), || {
        rbitcoin_query::confirm_run::write::write_phase(
            &hub.query,
            &hub.params,
            hub.milestone,
            batch,
        )
    })
}

/// Frees values on its own thread. The confirm write hands each finished
/// batch here, so it starts the next batch without first freeing the last
/// one's blocks and parent maps. One value waits in the slot behind the one
/// being freed. A send that finds the slot full blocks until it empties, so
/// at most three handed-over values are alive, the sender's included.
/// Dropping this joins the thread, so nothing handed over outlives it.
#[doc(hidden)]
pub struct DropThread<T: Send + 'static> {
    tx: Option<std::sync::mpsc::SyncSender<T>>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl<T: Send + 'static> DropThread<T> {
    pub fn spawn() -> Self {
        let (tx, rx) = std::sync::mpsc::sync_channel::<T>(1);
        // A failed spawn drops `rx`, and then every send fails.
        let join = std::thread::Builder::new()
            .name("ibd-confirm-drop".into())
            .spawn(move || while rx.recv().is_ok() {})
            .ok();
        Self { tx: Some(tx), join }
    }

    /// A failed send returns the value in its error, and it drops here.
    pub fn free(&self, value: T) {
        if let Some(tx) = &self.tx {
            let _ = tx.send(value);
        }
    }
}

impl<T: Send + 'static> Drop for DropThread<T> {
    fn drop(&mut self) {
        self.tx = None;
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

/// One lookup batch: wait out a rotating-media write burst, then identity / `create.loc`.
#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
fn lookup_bulk_wave(
    query: &rbitcoin_query::Query,
    params: &rbitcoin_consensus::ChainParams,
    milestone: rbitcoin_consensus::Milestone,
    heights: &[u32],
    gen: u32,
    max_blocks: usize,
    max_inputs: u32,
    undrained: &mut rbitcoin_query::UndrainedCreates,
) -> Result<rbitcoin_query::BqResolveWave, rbitcoin_query::ConfirmError> {
    query.store().spindle_wait();
    rbitcoin_query::confirm_bq_resolve_wave_capped(
        query, params, milestone, heights, gen, max_blocks, max_inputs, undrained,
    )
}

/// One load batch: wait out a rotating-media write burst, then pin / stamp IO.
fn load_bulk_stamp(
    query: &rbitcoin_query::Query,
    params: &rbitcoin_consensus::ChainParams,
    milestone: rbitcoin_consensus::Milestone,
    blocks: &[rbitcoin_query::WireBlockIn],
    pipeline: Option<&rbitcoin_query::WireLoadPipeline>,
) -> Result<rbitcoin_query::PlanStampOutcome, rbitcoin_query::ConfirmError> {
    if query.trust_peer() && !rbitcoin_query::confirm_run::confirm_waive(query) {
        return rbitcoin_query::confirm_run::waive_batch(true, || {
            load_bulk_stamp(query, params, milestone, blocks, pipeline)
        });
    }
    query.store().spindle_wait();
    rbitcoin_query::confirm_wire_lookup_stamp(query, params, milestone, blocks, pipeline)
}
