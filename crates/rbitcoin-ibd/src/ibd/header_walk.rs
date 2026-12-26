//! One headers ask during IBD.
//!
//! The ordered queue is a window over headers already written. One peer, the
//! lowest time to a first block byte among peers that have not failed the
//! walk, is asked for the next header that is not already stored. While the
//! queue has room the locator starts at the stored tip, so the reply can be
//! enqueued, then a lighter fork still being weighed when it is taller than
//! the confirmed tip, then the proved points under an unproved queue. The
//! candidate, that fork, the checkpoints, and the confirmed chain follow by
//! descending height. A full queue starts with those. Headers already written
//! are appended locally while the queue is under [`ORDERED_HEADERS_SOFT_CAP`].
//! An accepted batch is written and recorded as a checkpoint.
//! Above the work floor, one short reply that leaves the candidate
//! unextended retires that peer and the reservation moves. A full
//! 2,000-header window that advances a lighter fork stays eligible. A
//! block inv is one challenge ask when that peer is not already the walk's
//! next ask: a reply that beats the candidate takes the reservation, and any
//! other reply leaves it where it was. One competing chain is kept until it
//! loses or replaces the candidate. Work for a stored header between
//! checkpoints is the previous checkpoint plus those stored headers. That
//! replay runs only when a competing headers batch forks there.

use super::state::{ConfirmedLocatorTail, IbdWorkState};
use super::ORDERED_HEADERS_SOFT_CAP;
use bitcoin::block::Header;
use bitcoin::hashes::Hash;
use bitcoin::BlockHash;
use bitcoin::CompactTarget;
use bitcoin::Work;
use rbitcoin_net::chain::ChainHub;
use rbitcoin_net::most_work::saturating_add_work;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

/// Headers a chain may grow per second of its age. A longer walk is not
/// a chain this clock can still be validating.
pub const HEADER_RATE_PER_SEC: u64 = 6;
/// Local clock further than this behind the walk's starting median time
/// does not start the walk. Same window as a future block.
pub const WALK_CLOCK_SKEW: u64 = 2 * 60 * 60;
/// Blocks confirm may run past the last height a second peer matched,
/// while the walk has not proved minimum chain work.
pub const UNPROVEN_LEAD_BLOCKS: u32 = 65_536;
/// Class A bytes above the matched height. A full gibibyte stops further
/// blocks above that height. The height cap stays the match plus
/// [`UNPROVEN_LEAD_BLOCKS`].
pub const UNPROVEN_LEAD_BYTES: u64 = 1024 * 1024 * 1024;

/// Difficulty state after a header, so a fork or rewind can retarget without
/// the abandoned tip's period.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct DiffSnap {
    /// Header that opened the current difficulty period.
    pub period_header: Option<Header>,
    pub period_height: u32,
    /// Last header in this period whose `nBits` are not the min-difficulty limit.
    pub full_diff_bits: Option<CompactTarget>,
    pub full_diff_height: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    pub hash: BlockHash,
    pub height: u32,
    /// Height when it does not fit in [`u32`]. The stored chain stays `u32`.
    pub height_wide: u64,
    pub work: [u8; 32],
    /// Last header of this reply. Lets the next batch check `nBits` and time
    /// without a row in `header.body`.
    pub header: Option<Header>,
    /// Up to 11 timestamps ending at `header`, oldest first.
    pub times: Vec<u32>,
    /// Difficulty after this reply. A later fork from this hash retargets
    /// from here, not from the walk tip.
    pub diff: DiffSnap,
    /// Address that supplied this reply. A reconnect keeps the address and
    /// must not count as a second peer. Not written to `header.adopt`.
    pub supplied_by: Option<rbitcoin_net::NetAddr>,
}

/// Fork point, the chain built from it, and one checkpoint per reply.
/// Replaced when a different fork has more work, or when it beats the candidate.
#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct Challenger {
    pub fork_hash: BlockHash,
    pub fork_height: u32,
    pub tip: WalkTip,
    pub checkpoints: Vec<Checkpoint>,
}

/// Role and walk tip named by one sent `getheaders` ask.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AskedKind {
    /// Probe or witness-lead ask; an empty reply never retires the peer or
    /// counts toward IBD header EOF.
    Probe,
    /// Walk or challenge ask at the given walk tip (`None` before origin).
    Walk(Option<BlockHash>),
}

#[derive(Debug, Default)]
pub struct HeaderWalk {
    pub report_epoch: Option<rbitcoin_net::chain::IbdHeaderEpoch>,
    pub checkpoints: Vec<Checkpoint>,
    /// Confirmed tip, or the stored path tip, before any look-ahead checkpoint.
    pub base_hash: Option<BlockHash>,
    pub base_height: u32,
    pub base_work: [u8; 32],
    /// Moving candidate. Hash stays empty until the origin is known.
    pub tip: WalkTip,
    pub origin: bool,
    /// Look-ahead tips that every peer left empty before the work floor.
    pub dead_ends: HashSet<BlockHash>,
    /// `dead_ends` in insertion order, so the cap drops the oldest.
    pub dead_end_order: std::collections::VecDeque<BlockHash>,
    /// The last header of each refused batch that built on a rejected block.
    /// A batch that builds on one is refused too.
    pub invalid_tips: HashSet<BlockHash>,
    /// `invalid_tips` in insertion order, so the cap drops the oldest.
    pub invalid_tip_order: std::collections::VecDeque<BlockHash>,
    /// Peers that have answered empty at the current tip.
    pub emptied: HashSet<usize>,
    /// Checkpoint work has reached the milestone floor.
    pub proven: bool,
    /// Tip height last written to `header.adopt`. Short proved batches move
    /// the in-memory tip past this without rewriting the file.
    pub last_adopt_height: Option<u32>,
    /// Stored header hashes from this peer that are not on the download path.
    pub off_path: std::collections::HashMap<usize, HashSet<BlockHash>>,
    /// Peers retired from the walk after a reply made no useful progress.
    /// A block inv or a redial clears the bit. Not written to `header.adopt`.
    pub walk_quiet: HashSet<usize>,
    /// This batch fills in headers from the [`refetch_point`]. They may not
    /// reach the queue, and are progress all the same.
    pub refetched: bool,
    /// Productive block peers with late headers. Prefer other header peers,
    /// but retain their advertised horizon and use them as a fallback.
    /// A header reply or disconnect clears this process-local preference.
    pub header_timeout_peers: HashSet<usize>,
    /// Peer that serves the one headers ask. Not written to `header.adopt`.
    pub reserved: Option<usize>,
    /// One ask owed after a block inv.
    pub challenge: Option<usize>,
    /// The challenge came from a session that has no header slot. A reply
    /// that does not beat the candidate must not retire the reserved peer.
    pub challenge_external: bool,
    /// Challenge ask already sent. Judged when that peer replies or times out.
    pub challenge_open: Option<usize>,
    /// Block peer owed one chain probe: a headers ask that shows what it holds
    /// above the confirmed chain, from below the path top or the confirmed
    /// tip.
    /// Not a walk ask. Not written to `header.adopt`.
    pub probe: Option<usize>,
    /// Probe ask already sent. Its reply is read into that peer's chain
    /// record, not by the walk.
    pub probe_open: Option<usize>,
    /// The path block the open probe asked headers after, the one below the
    /// path top; none when it asked from the confirmed tip.
    pub probe_after: Option<(u32, BlockHash)>,
    /// One checkpoint replay so confirm can extend this unproven lead.
    /// Not written to `header.adopt`.
    pub witness_lead: WitnessLead,
    /// The one in-flight headers ask. Not written to `header.adopt`.
    pub walk: Lane,
    /// Expired asks. Not written to `header.adopt`.
    pub header_misses: HashMap<usize, u8>,
    /// Walk tip each unanswered headers ask to a peer named, oldest first;
    /// [`AskedKind::Probe`] for a probe or checkpoint replay. A headers
    /// message has no request id, so each one from that peer answers the
    /// oldest. Not written to `header.adopt`.
    pub asked_tips: HashMap<usize, std::collections::VecDeque<AskedKind>>,
    /// Difficulty at `base_hash`, restored when every checkpoint is rewound.
    pub base_diff: DiffSnap,
    /// Heavier-so-far alternate that has not yet passed the candidate.
    pub challenger: Option<Challenger>,
    /// Confirmed chain already proved the anchor; stop stat'ing the sidecar.
    pub adopt_retired: bool,
    /// Header count this walk may reach, fixed when the walk starts.
    pub max_headers: Option<u64>,
    /// The clock was behind the starting median time, so the walk did not start.
    pub clock_refused: bool,
    /// The refusal has already been logged. Survives the reset in
    /// `install_origin`, so a later ask does not log it again.
    clock_logged: bool,
    /// A batch would have passed [`Self::max_headers`].
    pub length_exceeded: bool,
    /// Highest checkpoint height a non-reserved peer's full batch matched.
    pub witness_height: Option<u32>,
    /// Class A wire accepted above the matched height, keyed by block height.
    /// A later match drops heights at or below the new line.
    pub lead_class_a: BTreeMap<u32, u64>,
    /// This process loaded an unproved `header.adopt`. The first headers ask
    /// drops it when stored headers already continue past that tip. Not written.
    restored_unproved: bool,
}

/// One in-flight header ask on one lane. Not written to `header.adopt`.
#[derive(Debug, Default)]
#[doc(hidden)]
pub struct Lane {
    pub peer: Option<usize>,
    pub at: Option<Instant>,
    /// The peer asked before this one. A late reply can still count.
    pub prev_peer: Option<usize>,
}

/// How long one header reply may take before another peer is asked.
/// Each lane has its own request. A miss skips that peer on that lane when
/// someone else can be asked. A second miss deprioritizes an actively downloading
/// header peer; without recent solicited block progress it disconnects.
/// Shorter than a stall cooldown: one headers reply, not a silent peer.
#[doc(hidden)]
pub const LOOKAHEAD_ASK: Duration = Duration::from_secs(5);
/// Missed header asks before header-role retirement or disconnection.
#[doc(hidden)]
pub const HEADER_MISS_DISCONNECT: u8 = 2;
/// Unanswered asks remembered per peer; past it the oldest is forgotten. A
/// peer that answers in order is dropped for its expired asks long before it
/// has this many open.
const ASKED_TIPS_MAX: usize = 8;
/// Recent block traffic permits two extra header misses, not indefinite silence.
const PRODUCTIVE_HEADER_MISS_DISCONNECT: u8 = 4;
/// Header-only timeouts must not destroy a productive block session. Match
/// the minimum block-stall window; pings and unrelated bytes do not renew it.
#[doc(hidden)]
pub const HEADER_BLOCK_PROGRESS_GRACE_MS: u64 = 30_000;
/// Past the cap the oldest dead end gives way, so the newest marks are kept.
#[doc(hidden)]
pub const DEAD_END_CAP: usize = 1024;
/// Past the cap the oldest refused tip gives way, so the newest is kept: the
/// next batch of a long invalid chain links to it.
const INVALID_TIP_CAP: usize = 1024;

impl HeaderWalk {
    pub fn tip_height(&self) -> u32 {
        self.tip.height
    }

    /// The walk has met the work floor and is not past `tip_h`.
    pub fn proved_at_or_below(&self, tip_h: u32) -> bool {
        self.proven && self.tip.height <= tip_h
    }

    pub fn tip_hash(&self) -> Option<BlockHash> {
        self.tip.hash
    }

    #[doc(hidden)]
    pub fn tip_work(&self) -> [u8; 32] {
        self.tip.work.to_be_bytes()
    }

    #[doc(hidden)]
    pub fn tip_header(&self) -> Option<Header> {
        self.tip.header
    }

    #[doc(hidden)]
    pub fn milestone_hash(&self) -> Option<BlockHash> {
        self.tip.milestone_hash
    }

    pub fn checkpoints(&self) -> &[Checkpoint] {
        &self.checkpoints
    }

    pub fn has_checkpoints(&self) -> bool {
        !self.checkpoints.is_empty()
    }

    /// Candidate tip, a lighter fork, and checkpoints stepping back, each with
    /// its height.
    pub fn locator_entries(&self) -> Vec<(u32, BlockHash)> {
        let mut out = Vec::new();
        if let Some(h) = self.tip.hash {
            out.push((self.tip.height, h));
        }
        if let Some(ch) = &self.challenger {
            if let Some(h) = ch.tip.hash {
                if !out.iter().any(|(_, seen)| *seen == h) {
                    out.push((ch.tip.height, h));
                }
            }
        }
        let mut step = 1usize;
        let mut i = self.checkpoints.len();
        while i > 0 && out.len() < 8 {
            i = i.saturating_sub(step);
            let c = &self.checkpoints[i];
            if !out.iter().any(|(_, seen)| *seen == c.hash) {
                out.push((c.height, c.hash));
            }
            step = step.saturating_mul(2);
        }
        out
    }

    /// Height of the header after the candidate, when the walk has a tip.
    ///
    /// Callers run after the origin is installed, so a missing tip hash is the
    /// only stop. A height of zero is the parent, not a later header.
    pub fn next_height(&self) -> Option<u32> {
        self.tip.hash?;
        Some(self.tip.height.saturating_add(1))
    }

    /// Walk tip when every height up to it is on the candidate.
    ///
    /// Per-second hygiene keeps that band and does not visit it.
    pub(crate) fn indexed_band_end(&self) -> Option<u32> {
        if self.tip.hash.is_none() || !self.origin {
            None
        } else {
            Some(self.tip.height)
        }
    }

    /// Test stand-in for a walk that already proved the confirmed tip.
    #[cfg(debug_assertions)]
    pub fn prove_through(&mut self, height: u32) {
        self.origin = true;
        self.proven = true;
        self.tip.height = height;
    }
}

pub struct OriginInput {
    pub already: bool,
    pub height: u32,
    pub hash: Option<BlockHash>,
    pub ordered_empty: bool,
    pub queue_tail: Option<u32>,
    pub next_hashes: Vec<(u32, BlockHash)>,
    pub milestone_height: u32,
    pub milestone_hash: Option<BlockHash>,
}

pub struct OriginLoaded {
    pub report_epoch: Option<rbitcoin_net::chain::IbdHeaderEpoch>,
    /// Walk tip. This may be the stored header queue, past the confirmed tip.
    pub height: u32,
    pub hash: Option<BlockHash>,
    pub work: Work,
    /// Confirmed tip. The unproved lead is measured from here, not from the
    /// queue tail.
    pub base_height: u32,
    pub base_hash: Option<BlockHash>,
    pub base_work: Work,
    pub milestone_hash: Option<BlockHash>,
    pub tip_header: Option<Header>,
}

pub fn origin_input(st: &IbdWorkState, hub: &ChainHub) -> OriginInput {
    let height = hub.tip_height().unwrap_or(0);
    let queue_tail = st
        .ordered
        .back()
        .and_then(|h| st.hash_height.get(h).copied());
    let mut next_hashes = Vec::new();
    if !st.ordered.is_empty() {
        let mut next_h = height.saturating_add(1);
        while queue_tail.is_none_or(|tail| next_h <= tail) {
            let Some(next) = st.height_to_hash.get(&next_h).copied() else {
                break;
            };
            next_hashes.push((next_h, next));
            next_h = next_h.saturating_add(1);
        }
    }
    OriginInput {
        already: st.header_walk.origin,
        height,
        hash: hub.tip_hash(),
        ordered_empty: st.ordered.is_empty(),
        queue_tail,
        next_hashes,
        milestone_height: hub.milestone.height,
        milestone_hash: st.header_walk.tip.milestone_hash,
    }
}

/// Header-store reads for the walk origin. No `IbdWorkState` borrow.
pub fn load_origin(hub: &ChainHub, input: &OriginInput) -> OriginLoaded {
    let mut report_epoch = Some(hub.ibd_header_epoch());
    let invalid: HashSet<_> = hub.invalid_blocks().into_iter().collect();
    if input.hash.is_some_and(|hash| invalid.contains(&hash)) {
        report_epoch = None;
    }
    let base_height = input.height;
    let base_hash = input.hash;
    let base_work = hub
        .chain_work()
        .unwrap_or_else(|_| Work::from_be_bytes([0u8; 32]));
    let mut height = base_height;
    let mut hash = base_hash;
    let mut work = base_work;
    let mut milestone_hash = input.milestone_hash;
    if !input.ordered_empty {
        for (next_h, next) in &input.next_hashes {
            if input.queue_tail.is_some_and(|tail| *next_h > tail) {
                break;
            }
            let Some(hdr) = hub.header_of(next) else {
                break;
            };
            if hash.is_some_and(|h| hdr.prev_blockhash != h) {
                break;
            }
            if invalid.contains(next) {
                report_epoch = None;
            }
            work = saturating_add_work(work, hdr.work());
            if input.milestone_height == *next_h {
                let mut latch = WalkTip {
                    height: *next_h,
                    hash: Some(*next),
                    ..WalkTip::default()
                };
                remember_milestone(&mut latch, hub);
                milestone_hash = latch.milestone_hash;
            }
            height = *next_h;
            hash = Some(*next);
        }
    }
    let tip_header = hash.and_then(|h| hub.header_of(&h));
    OriginLoaded {
        report_epoch,
        height,
        hash,
        work,
        base_height,
        base_hash,
        base_work,
        milestone_hash,
        tip_header,
    }
}

pub fn install_origin(st: &mut IbdWorkState, hub: &ChainHub, loaded: OriginLoaded) {
    if st.header_walk.origin {
        return;
    }
    let OriginLoaded {
        report_epoch,
        height,
        hash,
        work,
        base_height,
        base_hash,
        base_work,
        milestone_hash,
        tip_header,
    } = loaded;
    st.header_walk.tip = WalkTip {
        hash,
        height,
        work,
        milestone_hash,
        ..WalkTip::default()
    };
    st.header_walk.base_hash = base_hash;
    st.header_walk.base_height = base_height;
    st.header_walk.base_work = base_work.to_be_bytes();
    st.header_walk.report_epoch = report_epoch;
    if let Some(h) = tip_header {
        seed_tip_times(st, hub, h);
        note_period_snap(&mut st.header_walk.tip.diff, hub, h, height);
        note_full_diff_snap(&mut st.header_walk.tip.diff, hub, &h, height);
    }
    if let Some(base_hash) = base_hash {
        if let Some(hdr) = hub.header_of(&base_hash) {
            note_period_snap(&mut st.header_walk.base_diff, hub, hdr, base_height);
            note_full_diff_snap(&mut st.header_walk.base_diff, hub, &hdr, base_height);
        }
    }
    if !arm_walk_bounds(st, hub) {
        // Keep the loaded base. Wiping the walk would look proved and lift
        // the confirm caps over headers already stored.
        refuse_walk_clock(st);
        return;
    }
    st.header_walk.clock_refused = false;
    st.header_walk.origin = true;
    publish_work(st, hub);
    if let Some(anchor) = hub.milestone.anchor {
        if st.header_walk.tip.milestone_hash == Some(anchor.hash) {
            note_proven_ancestors(st, hub, hub.milestone.height, anchor.hash);
        }
    }
}

fn refuse_walk_clock(st: &mut IbdWorkState) {
    let logged = st.header_walk.clock_logged;
    st.header_walk.origin = true;
    st.header_walk.proven = false;
    st.header_walk.clock_refused = true;
    st.header_walk.clock_logged = true;
    if !logged {
        rbitcoin_log::warn!(
            "ibd: header walk refused: clock is more than two hours behind the starting median time"
        );
    }
}

/// Fix the length cap from Bitcoin's start. False when the clock is too far
/// behind the starting median time to start the walk.
fn arm_walk_bounds(st: &mut IbdWorkState, hub: &ChainHub) -> bool {
    let mtp = starting_mtp(&st.header_walk.tip);
    let now = hub.clock.now_secs();
    if u64::from(mtp) > now.saturating_add(WALK_CLOCK_SKEW) {
        return false;
    }
    let genesis_time = rbitcoin_consensus::params::genesis_block(&hub.params)
        .header
        .time;
    let span = now.saturating_sub(u64::from(genesis_time));
    st.header_walk.max_headers = Some(span.saturating_mul(HEADER_RATE_PER_SEC));
    true
}

fn starting_mtp(tip: &WalkTip) -> u32 {
    if tip.times.len() >= 11 {
        let mut sorted = tip.times[tip.times.len() - 11..].to_vec();
        sorted.sort_unstable();
        return sorted[5];
    }
    tip.header.map(|h| h.time).unwrap_or(0)
}

#[doc(hidden)]
pub fn ensure_origin(st: &mut IbdWorkState, hub: &ChainHub) {
    if st.header_walk.origin {
        if st.header_walk.clock_refused && arm_walk_bounds(st, hub) {
            st.header_walk.clock_refused = false;
            // The loaded tip may already be past the floor. No new header
            // arrives to publish that work.
            publish_work(st, hub);
        }
        return;
    }
    let input = origin_input(st, hub);
    let loaded = load_origin(hub, &input);
    install_origin(st, hub, loaded);
}

pub(crate) fn work_floor(hub: &ChainHub) -> Option<[u8; 32]> {
    match (
        hub.milestone.anchor.map(|anchor| anchor.min_work_be),
        hub.min_chain_work_floor(),
    ) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    }
}

#[doc(hidden)]
pub fn below_floor(hub: &ChainHub, work: &[u8; 32]) -> bool {
    work_floor(hub).is_some_and(|floor| *work < floor)
}

/// Header fields for the status thread. No store read.
pub struct HeaderStatusView {
    pub origin: bool,
    pub height: u32,
    pub stored: u32,
    pub queue: usize,
    pub work_ok: bool,
    pub walk: bool,
    pub quiet: bool,
    pub horizon: u32,
}

pub fn header_status_view(st: &IbdWorkState, hub: &ChainHub) -> HeaderStatusView {
    let walk = wants_lookahead(st);
    // Proven is set only after the origin is installed, so origin is not a
    // second input to the caught-up line.
    let quiet = st.header_walk.proven && !walk;
    HeaderStatusView {
        origin: st.header_walk.origin,
        height: st.header_walk.tip_height(),
        stored: path_top(st, hub).map(|(_, h)| h).unwrap_or(0),
        queue: st.ordered.len(),
        work_ok: st.header_walk.proven,
        walk,
        quiet,
        horizon: peer_horizon(st),
    }
}

/// A connected peer is still ahead of the walk and has not been retired from it.
///
/// The advertised high-water mark is not a second signal. A disconnected
/// peer leaves that mark behind, and the ask goes out only when someone
/// still connected can serve the next header.
pub fn wants_lookahead(st: &IbdWorkState) -> bool {
    let tip = st.header_walk.tip_height();
    st.slots
        .iter()
        .any(|s| s.alive && s.peer_height > tip && !st.header_walk.walk_quiet.contains(&s.id))
}

/// The walk stands at genesis and a live peer has not yet answered headers
/// there. A version `start_height` of 0 is the peer's claim at connect, not
/// its chain, so at genesis every live peer is asked before IBD can end.
#[doc(hidden)]
pub fn genesis_peer_unconfirmed(st: &IbdWorkState) -> bool {
    st.header_walk.origin
        && st.header_walk.tip_height() == 0
        && st.slots.iter().any(|s| {
            s.alive
                && !st.header_walk.walk_quiet.contains(&s.id)
                && !st.empty_header_peers.contains(&s.id)
        })
}

/// The proven walk is at or below the confirmed tip, and every connected
/// peer that advertised more has failed to extend it.
pub fn headers_complete(st: &IbdWorkState, tip_h: u32) -> bool {
    st.header_walk.origin
        && st.header_walk.proven
        && st.header_walk.tip_height() <= tip_h
        && !wants_lookahead(st)
}

/// Height the progress line counts toward. Before the walk has an origin,
/// the advertised high-water mark. After that, the walk tip or the tallest
/// connected peer still on the walk: a peer that disconnected or failed to
/// extend the walk no longer sets it. Exit still uses `max_peer_height`.
pub fn peer_horizon(st: &IbdWorkState) -> u32 {
    if !st.header_walk.origin {
        return st.max_peer_height;
    }
    st.slots
        .iter()
        .filter(|s| s.alive && !st.header_walk.walk_quiet.contains(&s.id))
        .map(|s| s.peer_height)
        .fold(st.header_walk.tip_height(), u32::max)
}

/// Candidate hash before a headers reply is applied.
pub fn candidate_tip(st: &IbdWorkState) -> Option<BlockHash> {
    st.header_walk.tip_hash()
}

/// Retire `peer` from the walk when this reply did not extend the candidate.
///
/// A full [`rbitcoin_net::codec::MAX_HEADERS_RESULTS`] window stays only when
/// it advances a lighter fork, so that fork can grow across locators without
/// repeated batches holding IBD open. Below the work floor the empty-reply
/// rewind still owns the peer. An extension, a block inv, or peer death
/// clears a previous retirement.
pub fn settle_walk_peer(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    tip_before: Option<BlockHash>,
    queued_before: usize,
    challenger_work_before: Option<Work>,
    batch_len: usize,
) {
    let fork_advanced = batch_len >= rbitcoin_net::codec::MAX_HEADERS_RESULTS
        && st
            .header_walk
            .challenger
            .as_ref()
            .is_some_and(|ch| challenger_work_before.is_none_or(|before| ch.tip.work > before));
    let refetched = std::mem::take(&mut st.header_walk.refetched);
    let extended = st.header_walk.tip_hash() != tip_before
        || st.ordered.len() > queued_before
        || fork_advanced
        || refetched;
    if extended {
        st.header_walk.walk_quiet.remove(&peer);
    }
    if !st.header_walk.origin {
        return;
    }
    // Below the floor a short reply ended light, even when the store kept
    // one connecting header. A full window that moved the queue stays.
    // An empty reply stays with the all-peers rewind.
    if below_floor(hub, &st.header_walk.tip_work()) {
        let stored_window = batch_len >= rbitcoin_net::codec::MAX_HEADERS_RESULTS
            && st.ordered.len() > queued_before;
        let advanced =
            st.header_walk.tip_hash() != tip_before || stored_window || fork_advanced || refetched;
        if batch_len > 0 && !advanced {
            st.header_walk.walk_quiet.insert(peer);
            if st.header_walk.reserved == Some(peer) {
                st.header_walk.reserved = None;
            }
        }
        return;
    }
    if extended {
        return;
    }
    // This reply is the walk's answer to someone else's block inv.
    if st.header_walk.challenge_open == Some(peer) && st.header_walk.challenge_external {
        return;
    }
    st.header_walk.walk_quiet.insert(peer);
}

/// A block announcement may be a header this peer has and we do not.
///
/// The reserved peer is already the walk's ask while some peer is still
/// above the walk and this peer can serve it. Once that stops, their inv
/// is the challenge: connect-time height does not move when a new block
/// is found.
pub fn note_block_inv(st: &mut IbdWorkState, peer: usize) {
    st.header_walk.challenge_external = false;
    st.header_walk.walk_quiet.remove(&peer);
    st.empty_header_peers.remove(&peer);
    let above = st.header_walk.tip_height();
    let walk_will_ask = st.header_walk.reserved == Some(peer)
        && wants_lookahead(st)
        && peer_can_head(st, peer, above);
    if !walk_will_ask {
        st.header_walk.challenge = Some(peer);
    }
}

/// Heights above the confirmed tip a peer's record should decide before it
/// is probed again.
const PROBE_AHEAD: u32 = 4_096;

/// One replay of a checkpoint another peer supplied, so the unproven lead
/// can move. Process-local, like a probe.
#[derive(Clone, Debug)]
pub struct WitnessLead {
    /// `lead_from` this attempt belongs to.
    pub matched: Option<u32>,
    /// Checkpoint height the reply has to pass through.
    pub target: u32,
    /// Previous checkpoint hash. The reply starts after it.
    pub locator: BlockHash,
    /// Peer not yet asked.
    pub owed: Option<usize>,
    /// Ask already sent.
    pub open: Option<usize>,
    /// Peers whose reply for this lead did not reach the target.
    pub tried: HashSet<usize>,
}

impl Default for WitnessLead {
    fn default() -> Self {
        Self {
            matched: None,
            target: 0,
            locator: BlockHash::from_byte_array([0; 32]),
            owed: None,
            open: None,
            tried: HashSet::new(),
        }
    }
}

impl WitnessLead {
    fn retire(&mut self) {
        *self = Self {
            matched: self.matched,
            ..Self::default()
        };
    }
}

/// Ask one block peer for headers, so block getdata follows what it holds:
/// one that has not announced a chain (Core starts header sync with each
/// peer), or one whose record no longer decides the next blocks. One probe
/// at a time, never the reserved header peer, and not a peer with a walk ask
/// open.
pub fn probe_unprobed_peer(st: &mut IbdWorkState, hub: &ChainHub) {
    use super::peer_io::PeerSlot;
    let walk = &st.header_walk;
    // A record only chooses among peers. With one live peer it would only
    // take the header lane, and its reply would not reach the walk.
    if walk.probe.is_some()
        || walk.probe_open.is_some()
        || st.slots.iter().filter(|s| s.alive).count() < 2
    {
        return;
    }
    let tip = hub.tip_height().unwrap_or(0);
    let ahead = tip.saturating_add(PROBE_AHEAD).min(st.max_ordered_height);
    let now = Instant::now();
    let due = |s: &PeerSlot| {
        !s.chain.probed() || (ahead > tip && s.chain.needs_refresh(&st.height_to_hash, ahead, now))
    };
    let Some(slot) = st
        .slots
        .iter()
        .find(|s| s.alive && !walk_busy(walk, s.id) && due(s))
    else {
        return;
    };
    st.header_walk.probe = Some(slot.id);
}

/// The header peer, or a peer with a walk ask open or expired and not yet
/// answered, whose late reply could be read as a probe's.
fn walk_busy(walk: &HeaderWalk, peer: usize) -> bool {
    [
        walk.reserved,
        walk.challenge_open,
        walk.walk.peer,
        walk.walk.prev_peer,
    ]
    .contains(&Some(peer))
        || walk.header_misses.contains_key(&peer)
}

/// A follow-session block inv has no IBD slot. Poke one live header peer
/// the same way [`note_block_inv`] does. Returns false when nobody is live
/// yet, so the caller keeps the flag.
pub fn note_external_block_inv(st: &mut IbdWorkState) -> bool {
    let Some(peer) = st.slots.iter().find(|slot| slot.alive).map(|slot| slot.id) else {
        return false;
    };
    note_block_inv(st, peer);
    if st.header_walk.challenge == Some(peer) {
        st.header_walk.challenge_external = true;
        // The ask already in flight is the answer. Waiting for the lane to
        // clear lets this reply retire the peer, and a quiet peer then drops
        // the challenge.
        if st.header_walk.walk.peer == Some(peer) {
            st.header_walk.challenge = None;
            st.header_walk.challenge_open = Some(peer);
        }
    }
    true
}

/// A redialed slot can reuse this id. Do not inherit the previous walk retirement.
pub fn forget_walk_peer(st: &mut IbdWorkState, peer: usize) {
    st.header_walk.walk_quiet.remove(&peer);
    st.header_walk.header_timeout_peers.remove(&peer);
    st.header_walk.header_misses.remove(&peer);
    st.header_walk.asked_tips.remove(&peer);
    st.header_walk.emptied.remove(&peer);
    st.empty_header_peers.remove(&peer);
    if st.header_walk.reserved == Some(peer) {
        st.header_walk.reserved = None;
    }
    if st.header_walk.challenge == Some(peer) {
        st.header_walk.challenge = None;
        st.header_walk.challenge_external = false;
    }
    if st.header_walk.challenge_open == Some(peer) {
        st.header_walk.challenge_open = None;
        st.header_walk.challenge_external = false;
    }
    if st.header_walk.probe == Some(peer) {
        st.header_walk.probe = None;
    }
    if st.header_walk.probe_open == Some(peer) {
        st.header_walk.probe_open = None;
        st.header_walk.probe_after = None;
    }
    let lead = &mut st.header_walk.witness_lead;
    if lead.owed == Some(peer) || lead.open == Some(peer) {
        lead.owed = None;
        lead.open = None;
        lead.tried.insert(peer);
    }
}

/// Chainwork of the candidate, for judging a challenge reply.
pub fn candidate_work(st: &IbdWorkState) -> [u8; 32] {
    st.header_walk.tip_work()
}

/// Move the reservation when this reply beat the candidate, or retire a
/// challenge that did not. A reserved peer who was just retired loses it.
pub fn note_reservation(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    tip_before: Option<BlockHash>,
    work_before: [u8; 32],
) {
    let beat = st.header_walk.tip_hash() != tip_before && st.header_walk.tip_work() > work_before;
    if st.header_walk.challenge_open == Some(peer) {
        let external = st.header_walk.challenge_external;
        st.header_walk.challenge_open = None;
        st.header_walk.challenge_external = false;
        if beat {
            st.header_walk.reserved = Some(peer);
            st.header_walk.walk_quiet.remove(&peer);
        } else if !external && !below_floor(hub, &st.header_walk.tip_work()) {
            st.header_walk.walk_quiet.insert(peer);
            if st.header_walk.reserved == Some(peer) {
                st.header_walk.reserved = None;
            }
        }
        return;
    }
    if st.header_walk.walk_quiet.contains(&peer) && st.header_walk.reserved == Some(peer) {
        st.header_walk.reserved = None;
    }
}

/// Whether block `hash` may be asked of `peer`. As in Core, a peer is asked
/// only for a block its chain showed (`PeerChain::shows`), and not for one it
/// answered `notfound`. The reserved header peer is asked only when no other
/// peer shows the block. A single peer still does both.
pub fn may_serve(st: &IbdWorkState, peer: usize, hash: &BlockHash) -> bool {
    use super::peer_io::PeerSlot;
    let height = st.hash_height.get(hash).copied();
    let now = super::peer_io::ibd_mono_ms();
    let path = &st.height_to_hash;
    let kept_off = st.mutated_copies.get(hash);
    let askable = |s: &PeerSlot| {
        s.may_take_block(hash, now) && !kept_off.is_some_and(|c| c.keeps_off(s.copy_sender(), now))
    };
    let shows = |s: &PeerSlot| askable(s) && height.is_some_and(|ht| s.chain.shows(path, ht));
    let open =
        |s: &PeerSlot| askable(s) && !height.is_some_and(|ht| s.chain.left_path_by(path, ht));
    let Some(slot) = st.slots.iter().find(|s| s.id == peer) else {
        return false;
    };
    // With no peer that shows the block, a record can be stale: a peer whose
    // chain has not left the path is asked, else any peer that did not answer
    // `notfound`, the header peer too. Otherwise the header peer stays on
    // headers while another peer can fetch the block.
    let tier: &dyn Fn(&PeerSlot) -> bool = if st.slots.iter().any(&shows) {
        &shows
    } else if st.slots.iter().any(&open) {
        &open
    } else {
        return askable(slot);
    };
    tier(slot)
        && (st.header_walk.reserved != Some(peer)
            || !st.slots.iter().any(|s| s.id != peer && tier(s)))
}

/// Heights whose recorded split has left the download path.
pub fn split_heights_off_path(st: &IbdWorkState) -> Vec<u32> {
    let mut heights = Vec::new();
    for slot in &st.slots {
        if let Some(at) = slot.chain.off_path_split_height(&st.height_to_hash) {
            heights.push(at);
        }
    }
    heights.sort_unstable();
    heights.dedup();
    heights
}

/// Apply confirms already read for off-path splits. A height missing from
/// `confirmed` appeared while the coordinator lock was down and waits.
pub(crate) fn apply_split_confirms(
    st: &mut IbdWorkState,
    confirmed: &HashMap<u32, Option<BlockHash>>,
) {
    let path = &st.height_to_hash;
    for slot in &mut st.slots {
        let Some(at) = slot.chain.off_path_split_height(path) else {
            continue;
        };
        if !confirmed.contains_key(&at) {
            continue;
        }
        slot.chain
            .settle_split(path, |ht| confirmed.get(&ht).copied().flatten());
    }
}

/// Inputs for one main-loop header poll. The loop owns the cadence clock.
pub struct HeaderPollIn {
    pub live: usize,
    pub need_ready_headroom: bool,
    pub lag: u32,
    pub min_cache: usize,
    pub fan: usize,
}

/// What the header poll should do with `headers_done` and `send_getheaders`.
pub enum HeaderPoll {
    /// Send getheaders.
    Ask,
    /// Empty path and peers are not ahead: latch `headers_done`.
    LatchDone,
    /// Leave header sync alone this turn.
    Wait,
}

/// A block inv, a probe, or a checkpoint replay is waiting, or an open
/// probe is past its window, and the walk lane is not already in flight.
///
/// An in-flight ask keeps the challenge until the lane clears. The poll
/// must not call `send_getheaders` on every block event during that window.
pub fn inv_challenge_due(st: &IbdWorkState) -> bool {
    probe_or_challenge_owed(st) && !lane_fresh(&st.header_walk.walk)
}

/// A challenge or probe waits to be sent, or a probe waits to be answered
/// or expire. Either keeps the lane.
fn probe_or_challenge_owed(st: &IbdWorkState) -> bool {
    let walk = &st.header_walk;
    walk.challenge.is_some()
        || walk.probe.is_some()
        || walk.probe_open.is_some()
        || walk.witness_lead.owed.is_some()
        || walk.witness_lead.open.is_some()
}

/// The queue still has room, or a gap / look-ahead still needs headers.
#[doc(hidden)]
pub fn header_sync_open(st: &IbdWorkState, poll: &HeaderPollIn) -> bool {
    poll.live < ORDERED_HEADERS_SOFT_CAP
        || poll.need_ready_headroom
        || wants_lookahead(st)
        || walk_ahead_of_stored(st)
}

/// Something other than a full quiet queue is waiting on the next header.
#[doc(hidden)]
pub fn header_ask_due(st: &IbdWorkState, poll: &HeaderPollIn) -> bool {
    poll.live < poll.min_cache
        || poll.lag > 0
        || poll.need_ready_headroom
        || wants_lookahead(st)
        || walk_ahead_of_stored(st)
}

/// Decide the main-loop header poll.
///
/// A pending block-inv challenge is an ask even when the queue is at the
/// soft cap, `headers_done` is latched, or no peer's connect-time height
/// is past the walk.
pub fn header_poll(st: &IbdWorkState, poll: HeaderPollIn) -> HeaderPoll {
    if inv_challenge_due(st) {
        return HeaderPoll::Ask;
    }
    if st.headers_done || poll.live >= super::MAX_ORDERED_HEADERS {
        return HeaderPoll::Wait;
    }
    if !header_sync_open(st, &poll) {
        return HeaderPoll::Wait;
    }
    if poll.live == 0 {
        return if poll.fan == 0 && !walk_ahead_of_stored(st) && !genesis_peer_unconfirmed(st) {
            HeaderPoll::LatchDone
        } else {
            HeaderPoll::Ask
        };
    }
    if header_ask_due(st, &poll) {
        return HeaderPoll::Ask;
    }
    HeaderPoll::Wait
}

/// A proven-chain reply that must not be written.
///
/// A heavier chain replaces the checkpoints, including one that forks from a
/// confirmed ancestor while that ancestor is still below `-minimumchainwork`.
/// The queue drops hashes that are not on it. A lighter chain is not stored.
/// Returns true when the reply was consumed. A heavier chain whose queue has
/// room is not consumed: the caller stores it because those blocks will be
/// fetched.
pub fn suppress_competing_chain(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    headers: &[Header],
) -> bool {
    if headers.is_empty() || !pow_linked(headers) {
        return false;
    }
    let below = below_floor(hub, &st.header_walk.tip_work());
    if !st.header_walk.proven && !below {
        return false;
    }
    if !st.header_walk.origin {
        return false;
    }
    let prev = headers[0].prev_blockhash;
    if st.header_walk.tip_hash() == Some(prev) || batch_ends_on_checkpoint(st, headers) {
        return false;
    }
    // A short queue whose batch continues the stored tip is a refill. Classify
    // returns that before this function runs, so the length comparison is not
    // a second gate.
    if challenger_extends(st, prev) {
        // The challenger can replace the candidate: it takes no header no
        // peer is asked for, as the candidate does not.
        if through_abandoned(st, headers) {
            return true;
        }
        return extend_challenger(st, hub, Some(peer), headers);
    }
    // A batch that has not met the next checkpoint is not a competing chain.
    // Treating it as one would evict a real fork that has less work so far.
    // `!proven && !below` already returned, so `proven` is not a second gate.
    if !below && candidate_prev(st, prev) {
        if let Some(start_h) = height_of(st, hub, prev) {
            if matches!(path_agree(st, start_h, headers, true), PathAgree::Short) {
                return true;
            }
        }
    }
    // The first header of a real chain is below `-minimumchainwork` for most
    // of IBD. Compare the batch when the parent work is known; only an
    // uncomparable low-work header is dropped here.
    if work_at(st, hub, prev).is_none() && hub.header_batch_below_anti_dos(&prev, headers) {
        return true;
    }
    // `Some(false)`: adopted, and the queue has room so the caller stores it.
    offer_alternate(st, hub, Some(peer), headers).unwrap_or_default()
}

#[doc(hidden)]
pub fn clear_off_path(st: &mut IbdWorkState) {
    st.header_walk.off_path.clear();
}

#[doc(hidden)]
pub fn note_dead(st: &mut IbdWorkState, hash: BlockHash) {
    let walk = &mut st.header_walk;
    if !walk.dead_ends.insert(hash) {
        return;
    }
    walk.dead_end_order.push_back(hash);
    if walk.dead_end_order.len() > DEAD_END_CAP {
        if let Some(oldest) = walk.dead_end_order.pop_front() {
            walk.dead_ends.remove(&oldest);
        }
    }
}

#[doc(hidden)]
fn note_invalid_tip(st: &mut IbdWorkState, hash: BlockHash) {
    let walk = &mut st.header_walk;
    if !walk.invalid_tips.insert(hash) {
        return;
    }
    walk.invalid_tip_order.push_back(hash);
    if walk.invalid_tip_order.len() > INVALID_TIP_CAP {
        if let Some(oldest) = walk.invalid_tip_order.pop_front() {
            walk.invalid_tips.remove(&oldest);
        }
    }
}

/// Refuse a linked batch that holds or builds on a rejected block, and
/// retire `peer` from the walk. The batch's last header is remembered, so
/// the next batch of that chain is refused too.
pub fn refuse_invalid_batch(st: &mut IbdWorkState, peer: usize, headers: &[Header]) -> bool {
    let linked = !headers.is_empty() && pow_linked(headers);
    refuse_invalid_linked(st, peer, headers, linked)
}

#[doc(hidden)]
pub fn refuse_invalid_linked(
    st: &mut IbdWorkState,
    peer: usize,
    headers: &[Header],
    linked: bool,
) -> bool {
    let Some(first) = headers.first() else {
        return false;
    };
    // An unlinked batch does not build on what it names, so its last
    // header is not remembered. The usual checks drop it.
    if !linked {
        return false;
    }
    let rejected = |hash: &BlockHash| {
        st.header_walk.invalid_tips.contains(hash)
            || st.reorg.invalid.contains(hash.to_byte_array())
    };
    if !rejected(&first.prev_blockhash) && !headers.iter().any(|h| rejected(&h.block_hash())) {
        return false;
    }
    if let Some(last) = headers.last() {
        note_invalid_tip(st, last.block_hash());
    }
    st.header_walk.walk_quiet.insert(peer);
    if st.header_walk.reserved == Some(peer) {
        st.header_walk.reserved = None;
    }
    true
}

/// Forget the recorded equal-work siblings the confirmed tip has reached.
/// A walk move alone does not retire a sibling: the walk can step past its
/// height while the body at the old tip is still outstanding, and that body
/// can still be abandoned, which makes the sibling the next target. Only a
/// confirmed block at or above the sibling's height makes it moot.
#[doc(hidden)]
pub fn forget_tip_siblings(st: &mut IbdWorkState, confirmed_tip: u32) {
    let siblings = std::mem::take(&mut st.tip_siblings);
    for h in siblings {
        if st
            .hash_height
            .get(&h)
            .is_some_and(|ht| *ht <= confirmed_tip)
        {
            forget_sibling_rows(st, h);
        } else {
            st.tip_siblings.push(h);
        }
    }
}

/// Record `sibling` as a tip+1 equal-work target, evicting and forgetting the
/// oldest when the list is full.
#[doc(hidden)]
pub fn record_tip_sibling(st: &mut IbdWorkState, sibling: BlockHash) {
    if st.tip_siblings.contains(&sibling) {
        return;
    }
    if st.tip_siblings.len() >= TIP_SIBLINGS_CAP {
        let evicted = st.tip_siblings.remove(0);
        forget_sibling_rows(st, evicted);
    }
    st.tip_siblings.push(sibling);
}

/// Drop the rows a tip+1 sibling occupies. It is not a stored header, so
/// leaving it in the maps keeps bodies for a tip the walk left askable.
/// A hash that is the path occupant at its height has been planted and must
/// keep its rows: they are what lets `apply_block_framed` accept its body.
#[doc(hidden)]
pub fn forget_sibling_rows(st: &mut IbdWorkState, hash: BlockHash) {
    let Some(&ht) = st.hash_height.get(&hash) else {
        return;
    };
    if st.is_on_path(&hash, ht) {
        return;
    }
    st.hash_height.remove(&hash);
    st.known_headers.remove(&hash);
    st.header_fks.remove(&hash);
}

/// Equal-work siblings kept for planting at one tip. Small: each is at most
/// one distinct header at tip+1, and a peer can announce them for free.
#[doc(hidden)]
pub const TIP_SIBLINGS_CAP: usize = 8;

/// The block at `height` failed consensus. When the download path holds it,
/// the path above its parent is dropped and every peer may be asked for
/// headers again. A candidate built on it falls back to that parent.
pub fn retire_invalid(st: &mut IbdWorkState, hub: &ChainHub, hash: BlockHash, height: u32) {
    if !cut_walk_to_parent(st, hub, hash, height) {
        return;
    }
    // A challenger's headers are not stored, and its fork can sit below the
    // confirmed tip. Peers are asked again from the parent, and a heavier
    // chain comes back as headers that are stored and can be rewound onto.
    st.header_walk.challenger = None;
    rbitcoin_log::warn!(
        "ibd: header candidate retired at {hash} height={height}; walk back to {:?} height={}",
        st.header_walk.tip_hash(),
        st.header_walk.tip_height()
    );
    publish_work(st, hub);
    save_adopt(st, hub);
}

/// Abandon a header whose body only ever arrived mutated (`reject_is_mutated`)
/// from peers IBD keeps (`-connect` / noban, so `punish_mutated_sender` cannot
/// drop them). Without this each copy re-opens the hash, `ordered` never
/// empties, and IBD never leaves catch-up (#1811).
///
/// This is not an invalidity claim: the header breaks no rule, so it is not
/// marked failed. It is taken off the download path, and the path above its
/// parent is re-seeded so an equal-work sibling at tip+1 can be asked for
/// instead. A peer that sent none of the copies puts it back by announcing it
/// (`events::reopen_for_announcer`). After IBD, tip-follow can still connect
/// a block a peer serves for it.
#[doc(hidden)]
pub fn retire_unservable(st: &mut IbdWorkState, hub: &ChainHub, hash: BlockHash, height: u32) {
    retire_undeliverable(
        st,
        hub,
        hash,
        height,
        "every body copy arrived mutated and the sender cannot be dropped",
    );
}

/// Retire a header the store will not write. Its body cannot be attached this
/// session; it is dropped like a mutated one. The parent comes from
/// [`IbdWorkState::path_prev`] because the failed write leaves no store row.
#[doc(hidden)]
pub fn retire_unwritable_header(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    hash: BlockHash,
    height: u32,
) {
    retire_undeliverable(st, hub, hash, height, "its header could not be written");
}

fn retire_undeliverable(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    hash: BlockHash,
    height: u32,
    why: &str,
) {
    if !cut_walk_to_parent(st, hub, hash, height) {
        return;
    }
    rbitcoin_log::warn!(
        "ibd: header abandoned at {hash} height={height}: {why}; walk back to {:?} height={}",
        st.header_walk.tip_hash(),
        st.header_walk.tip_height()
    );
    publish_work(st, hub);
    save_adopt(st, hub);
    // The recorded sibling at tip+1 keeps its height and parent across the
    // walk cut, so the plant does not need the store reseed (`resume_index_children`
    // scans every stored header, and this runs while the drain holds
    // `shared`). `HeaderCmd::Reseed` loads the same path off the lock.
    super::path::plant_valid_tip_child(st, hub);
}

/// The parent a work-path hash entered with. The store row is preferred; a
/// sibling whose header write failed has none, and `path_prev` is its only
/// record.
fn parent_of(st: &IbdWorkState, hub: &ChainHub, hash: BlockHash) -> Option<BlockHash> {
    hub.header_of(&hash)
        .map(|h| h.prev_blockhash)
        .or_else(|| st.path_prev.get(&hash).copied())
}

/// Drop the walk and the download path above `hash`'s parent. False when the
/// hash is not on the path or its parent header is unknown, which leaves the
/// caller nothing safe to cut.
fn cut_walk_to_parent(st: &mut IbdWorkState, hub: &ChainHub, hash: BlockHash, height: u32) -> bool {
    let report_epoch = hub.ibd_header_epoch();
    if !st.is_on_path(&hash, height) {
        return false;
    }
    let Some(parent) = parent_of(st, hub, hash) else {
        return false;
    };
    let parent_h = height.saturating_sub(1);
    drop_dead_path(st, hub.query.as_ref(), parent_h);
    if !st.header_walk.origin {
        return false;
    }
    if st.header_walk.tip_height() < height {
        // The hash was planted at tip+1 by an earlier abandon, so it sits
        // above the walk tip. The path above its parent is already dropped;
        // the walk already ends at that parent. Reporting true lets the
        // caller plant the next recorded sibling at the same height.
        return st.header_walk.tip_height() == parent_h;
    }
    let tip = cut_back_to(st, hub, parent, parent_h);
    if st.header_walk.base_height > parent_h {
        st.header_walk.base_hash = tip.hash;
        st.header_walk.base_height = parent_h;
        st.header_walk.base_work = tip.work.to_be_bytes();
        st.header_walk.base_diff = tip.diff;
    }
    st.header_walk.tip = tip;
    st.header_walk.report_epoch = Some(report_epoch);
    // `header.adopt` restores the tip from the last checkpoint.
    if st
        .header_walk
        .checkpoints
        .last()
        .is_none_or(|c| c.height < parent_h)
    {
        let at_parent = checkpoint_at(&st.header_walk.tip);
        st.header_walk.checkpoints.push(at_parent);
    }
    recompute_witness(st);
    drop_lead_past_tip(st, hub);
    true
}

/// Forget the download path above `keep`: queued hashes, bodies waiting in
/// the body queue, the confirm plan, and the densify cursor. Every peer may
/// be asked for headers again. The queue drop runs before the path clear so
/// a hash popped off the front of `ordered` is still forgotten from
/// `hash_height`.
pub(crate) fn drop_dead_path(st: &mut IbdWorkState, query: &rbitcoin_query::Query, keep: u32) {
    drop_queue_above(st, keep, &HashSet::new());
    st.clear_path_above(keep);
    let _ = query.block_queue_dequeue_above(keep);
    st.quiesce_plan();
    st.max_ready_height = st.max_ready_height.min(keep);
    let next = keep.saturating_add(1);
    st.densify_scan_lo = st.densify_scan_lo.min(next);
    st.densify_ready_through = st.densify_ready_through.min(next);
    st.header_walk.reserved = None;
    st.header_walk.walk_quiet.clear();
    st.header_walk.emptied.clear();
    st.empty_header_peers.clear();
    clear_off_path(st);
}

/// A walk tip at stored `hash`, `height` on the candidate. Checkpoints and a
/// milestone above it are dropped.
fn cut_back_to(st: &mut IbdWorkState, hub: &ChainHub, hash: BlockHash, height: u32) -> WalkTip {
    let mut tip = WalkTip {
        hash: Some(hash),
        height,
        work: work_at(st, hub, hash).unwrap_or(Work::from_be_bytes([0; 32])),
        header: parent_header(st, hub, hash),
        times: times_ending_at(st, hub, hash),
        diff: diff_at(st, hub, hash),
        milestone_hash: st.header_walk.tip.milestone_hash,
        ..WalkTip::default()
    };
    forget_milestone_below(st, hub, height);
    if height < hub.milestone.height {
        tip.milestone_hash = None;
    }
    keep_checkpoints_under(st, hub, hash, height);
    tip
}

/// Drop every walk checkpoint that is not `hash` or under it. A chain can
/// leave from a confirmed or queued block the walk is not on, so a lower
/// checkpoint is not always one of its ancestors.
fn keep_checkpoints_under(st: &mut IbdWorkState, hub: &ChainHub, hash: BlockHash, height: u32) {
    let confirmed = |hash: &BlockHash| {
        let found = hub.query.height_of_hash(hash.as_byte_array());
        found.is_ok_and(|height| height.is_some())
    };
    let (mut at, mut height) = (hash, height);
    let checkpoints = &mut st.header_walk.checkpoints;
    checkpoints.truncate(checkpoints.partition_point(|c| c.height <= height));
    while let Some(last) = checkpoints.last() {
        if last.height > height || (last.height == height && last.hash != at) {
            checkpoints.pop();
            continue;
        }
        if last.height == height {
            return;
        }
        let header = hub.header_of(&at).filter(|_| !confirmed(&at));
        let Some(header) = header else {
            // What is under a confirmed block is confirmed. Under a header
            // that is not stored, that is all there is to go by.
            checkpoints.truncate(checkpoints.partition_point(|c| confirmed(&c.hash)));
            return;
        };
        at = header.prev_blockhash;
        height -= 1;
    }
}

pub fn rewind_above(st: &mut IbdWorkState, hub: &ChainHub, height: u32) {
    rewind_to(st, hub, height, None);
}

/// Pop checkpoints above `height`, or the current tip when `dead` is set.
/// `dead` is the hash that every peer left empty. The base is not a
/// look-ahead tip, so it is never marked dead.
#[doc(hidden)]
pub fn rewind_to(st: &mut IbdWorkState, hub: &ChainHub, height: u32, dead: Option<BlockHash>) {
    let dead_height = st.header_walk.tip_height();
    let tip_before = st.header_walk.tip_hash();
    let marked = dead.filter(|hash| st.header_walk.base_hash != Some(*hash));
    if dead.is_some() {
        if let Some(hash) = marked {
            note_dead(st, hash);
        }
        st.header_walk.checkpoints.pop();
    } else {
        while st
            .header_walk
            .checkpoints
            .last()
            .is_some_and(|c| c.height > height)
        {
            st.header_walk.checkpoints.pop();
        }
    }
    let milestone_hash = st.header_walk.tip.milestone_hash;
    st.header_walk.tip = match st.header_walk.checkpoints.last() {
        Some(prev) => tip_from_checkpoint(prev),
        None => tip_from_base(st),
    };
    st.header_walk.tip.milestone_hash = milestone_hash;
    let keep = st.header_walk.tip_height();
    st.clear_path_above(keep);
    forget_milestone_below(st, hub, keep);
    restore_tip_header(st, hub);
    retain_challenger(st);
    let keep_hashes: HashSet<BlockHash> = st
        .ordered
        .iter()
        .copied()
        .filter(|h| match st.hash_height.get(h) {
            Some(ht) => *ht <= keep,
            None => dead != Some(*h),
        })
        .collect();
    // `clear_path_above` already dropped path slots above `keep`. An ordered
    // hash with no height stays unless it is the abandoned tip.
    drop_queue_above(st, keep, &keep_hashes);
    // `emptied` names the tip those peers answered empty at. A rewind that
    // moves the tip invalidates every entry, whether or not a dead hash was
    // named.
    if dead.is_some() || st.header_walk.tip_hash() != tip_before {
        st.header_walk.emptied.clear();
        st.empty_header_peers.clear();
    }
    if let Some(dead) = marked {
        rbitcoin_log::warn!("ibd: headers dead-end hash={dead} height={dead_height} rewind={keep}");
    }
    clear_off_path(st);
    recompute_witness(st);
    drop_lead_past_tip(st, hub);
    mark_unproved_if_below_floor(st, hub);
    st.quiesce_plan();
    publish_header_tip(st, hub);
    save_adopt(st, hub);
}

#[doc(hidden)]
pub fn batch_ends_on_checkpoint(st: &IbdWorkState, headers: &[Header]) -> bool {
    let mut hash = headers[0].prev_blockhash;
    for hdr in headers {
        if hdr.prev_blockhash != hash {
            break;
        }
        hash = hdr.block_hash();
    }
    st.header_walk.tip_hash() == Some(hash)
        || st.header_walk.checkpoints.iter().any(|c| c.hash == hash)
}

#[doc(hidden)]
pub fn challenger_extends(st: &IbdWorkState, prev: BlockHash) -> bool {
    st.header_walk
        .challenger
        .as_ref()
        .is_some_and(|ch| ch.tip.hash == Some(prev))
}

/// `None` when this reply is not a chain we can compare. `Some(true)` when the
/// caller must not write it. `Some(false)` when it was adopted and the queue
/// has room for those headers.
#[doc(hidden)]
pub fn offer_alternate(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: Option<usize>,
    headers: &[Header],
) -> Option<bool> {
    // Callers reject an empty batch. An unlinked batch is not a chain we can
    // compare: judging its first header would open a challenger for a reply
    // that does not connect.
    if !pow_linked(headers) {
        return None;
    }
    // A chain through an abandoned header, at its start or later, is not
    // one the walk can download.
    if through_abandoned(st, headers) {
        return Some(true);
    }
    if short_below_floor(st, hub, headers) {
        return Some(true);
    }
    let prev = headers[0].prev_blockhash;
    let parent = work_at(st, hub, prev)?;
    let fork_height = height_of(st, hub, prev)?;
    if parent_header(st, hub, prev).is_none() {
        return Some(true);
    }
    let end_h = u64::from(fork_height).saturating_add(headers.len() as u64);
    if over_length_at(st, end_h) {
        st.header_walk.length_exceeded = true;
        return Some(true);
    }
    let diff = diff_at(st, hub, prev);
    if !batch_context_ok(st, hub, headers, &diff) {
        if let Some(peer) = peer {
            punish_header_peer(st, peer);
        }
        return Some(true);
    }
    let work = chain_work_after(parent, headers);
    if work > Work::from_be_bytes(st.header_walk.tip_work()) {
        adopt_heavier(st, hub, prev, headers, work, peer);
        return Some(st.ordered.len() >= ORDERED_HEADERS_SOFT_CAP);
    }
    note_challenger(st, hub, prev, fork_height, parent, headers, peer);
    // The walk stays first-seen, but a sibling of the walk tip is a block the
    // announcing peer has and we never ask for. Core moves a peer's best known
    // block on equal work (`UpdateBlockAvailability`, `nChainWork >=`), so
    // `FindNextBlocksToDownload` asks for it. Record it so the tip can be
    // planted at this height once the header in that slot is abandoned; the
    // announcement itself is still not written, and it is not asked for
    // before the slot frees (a body for a non-occupant cannot be applied).
    if st.header_walk.tip_height() == fork_height.saturating_add(1) {
        if let Some(sibling) = headers.first().map(Header::block_hash) {
            st.hash_height
                .insert(sibling, fork_height.saturating_add(1));
            st.known_headers.insert(sibling);
            st.note_path_prev(sibling, prev);
            record_tip_sibling(st, sibling);
        }
    }
    Some(true)
}

/// The old match counts only while its checkpoint is still on this chain.
/// Bytes at or below the match that remains are not the lead.
fn recompute_witness(st: &mut IbdWorkState) {
    let floor = st.header_walk.base_height;
    let kept = st.header_walk.witness_height.and_then(|old| {
        st.header_walk
            .checkpoints
            .iter()
            .filter(|c| c.height <= old && c.supplied_by.is_some())
            .map(|c| c.height)
            .max()
            .filter(|&h| h > floor)
    });
    st.header_walk.witness_height = kept;
    let above = kept.unwrap_or(floor);
    st.header_walk.lead_class_a.retain(|&h, _| h > above);
}

fn peer_net(st: &IbdWorkState, peer: usize) -> Option<rbitcoin_net::NetAddr> {
    st.slots.iter().find(|s| s.id == peer).map(|s| s.net)
}

fn stamp_supplier(checkpoints: &mut [Checkpoint], supplier: Option<rbitcoin_net::NetAddr>) {
    if let Some(c) = checkpoints.last_mut() {
        c.supplied_by = supplier;
    }
}

/// A header rewind can sit under blocks already confirmed. Those bytes stay
/// on the lead until the confirmed tip moves.
fn drop_lead_past_tip(st: &mut IbdWorkState, hub: &ChainHub) {
    let keep = st
        .header_walk
        .tip_height()
        .max(hub.tip_height().unwrap_or(0));
    st.header_walk.lead_class_a.retain(|&h, _| h <= keep);
}

fn mark_unproved_if_below_floor(st: &mut IbdWorkState, hub: &ChainHub) {
    if below_floor(hub, &st.header_walk.tip_work()) {
        st.header_walk.proven = false;
    }
}

fn chain_work_after(parent: Work, headers: &[Header]) -> Work {
    let mut work = parent;
    let mut link = headers[0].prev_blockhash;
    for hdr in headers {
        if hdr.prev_blockhash != link {
            break;
        }
        work = saturating_add_work(work, hdr.work());
        link = hdr.block_hash();
    }
    work
}

#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct WalkTip {
    pub hash: Option<BlockHash>,
    pub height: u32,
    /// Same count as `height` until the chain passes `u32::MAX`.
    pub height_wide: u64,
    pub work: Work,
    pub header: Option<Header>,
    pub times: Vec<u32>,
    pub diff: DiffSnap,
    pub milestone_hash: Option<BlockHash>,
}

impl Default for WalkTip {
    fn default() -> Self {
        Self {
            hash: None,
            height: 0,
            height_wide: 0,
            work: Work::from_be_bytes([0; 32]),
            header: None,
            times: Vec::new(),
            diff: DiffSnap::default(),
            milestone_hash: None,
        }
    }
}

/// `height` when `wide` was never stored, and `wide` after the walk passes `u32::MAX`.
fn wide_height(wide: u64, height: u32) -> u64 {
    wide.max(u64::from(height))
}

/// One header onto the tip. Milestone latch and the query note stay with the caller.
#[doc(hidden)]
pub fn push_header(tip: &mut WalkTip, hub: &ChainHub, hdr: &Header) -> bool {
    let Some(cur) = tip.hash else {
        return false;
    };
    if hdr.prev_blockhash != cur {
        return false;
    }
    tip.work = saturating_add_work(tip.work, hdr.work());
    let next = wide_height(tip.height_wide, tip.height).saturating_add(1);
    tip.height_wide = next;
    tip.height = u32::try_from(next).unwrap_or(u32::MAX);
    tip.hash = Some(hdr.block_hash());
    push_times(&mut tip.times, *hdr);
    note_period_snap(&mut tip.diff, hub, *hdr, tip.height);
    note_full_diff_snap(&mut tip.diff, hub, hdr, tip.height);
    tip.header = Some(*hdr);
    true
}

fn advance_tip(tip: &mut WalkTip, hub: &ChainHub, headers: &[Header]) {
    for hdr in headers {
        if tip.hash.is_none() {
            break;
        }
        if !push_header(tip, hub, hdr) {
            break;
        }
        if hub.milestone.height > 0 && tip.height == hub.milestone.height {
            // A challenger tip starts with no milestone, and height only
            // increases, so this assignment runs at most once per tip.
            tip.milestone_hash = tip.hash;
        }
    }
}

#[doc(hidden)]
pub fn latch_milestone(tip: &WalkTip, hub: &ChainHub) {
    let Some(hash) = tip.milestone_hash else {
        return;
    };
    // The milestone hash is set only at `milestone.height`, then the tip
    // only grows, so the latched tip is already at or above that height.
    hub.query
        .note_milestone_header(hub.milestone.height, hash.to_byte_array());
}

#[doc(hidden)]
pub fn push_times(times: &mut Vec<u32>, header: Header) {
    times.push(header.time);
    if times.len() > 11 {
        times.remove(0);
    }
}

#[doc(hidden)]
pub fn checkpoint_at(tip: &WalkTip) -> Checkpoint {
    Checkpoint {
        hash: tip
            .hash
            .unwrap_or_else(|| BlockHash::from_byte_array([0; 32])),
        height: tip.height,
        height_wide: wide_height(tip.height_wide, tip.height),
        work: tip.work.to_be_bytes(),
        header: tip.header,
        times: tip.times.clone(),
        diff: tip.diff,
        supplied_by: None,
    }
}

#[doc(hidden)]
pub fn tip_from_checkpoint(c: &Checkpoint) -> WalkTip {
    WalkTip {
        hash: Some(c.hash),
        height: c.height,
        height_wide: wide_height(c.height_wide, c.height),
        work: Work::from_be_bytes(c.work),
        ..WalkTip::default()
    }
}

#[doc(hidden)]
pub fn tip_from_base(st: &IbdWorkState) -> WalkTip {
    WalkTip {
        hash: st.header_walk.base_hash,
        height: st.header_walk.base_height,
        work: Work::from_be_bytes(st.header_walk.base_work),
        ..WalkTip::default()
    }
}

#[doc(hidden)]
pub fn note_challenger(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    fork_hash: BlockHash,
    fork_height: u32,
    parent_work: Work,
    headers: &[Header],
    peer: Option<usize>,
) {
    let end = chain_work_after(parent_work, headers);
    if st
        .header_walk
        .challenger
        .as_ref()
        .is_some_and(|ch| end <= ch.tip.work)
    {
        return;
    }
    let mut tip = WalkTip {
        hash: Some(fork_hash),
        height: fork_height,
        work: parent_work,
        times: times_ending_at(st, hub, fork_hash),
        diff: diff_at(st, hub, fork_hash),
        header: parent_header(st, hub, fork_hash),
        ..WalkTip::default()
    };
    // The fork is a checkpoint too: the headers after it are not stored, so
    // it is where they are asked for if this chain wins (`refetch_point`).
    // From a checkpoint of the last challenger, this chain has that one's
    // fork and the checkpoints up to there.
    let last = st.header_walk.challenger.take();
    let shared = last.and_then(|mut ch| {
        let at = ch.checkpoints.iter().position(|c| c.hash == fork_hash)?;
        ch.checkpoints.truncate(at + 1);
        Some((ch.fork_hash, ch.fork_height, ch.checkpoints))
    });
    let (fork_hash, fork_height, mut checkpoints) =
        shared.unwrap_or_else(|| (fork_hash, fork_height, vec![checkpoint_at(&tip)]));
    advance_tip(&mut tip, hub, headers);
    checkpoints.push(checkpoint_at(&tip));
    if let Some(peer) = peer {
        stamp_supplier(&mut checkpoints, peer_net(st, peer));
    }
    st.header_walk.challenger = Some(Challenger {
        fork_hash,
        fork_height,
        checkpoints,
        tip,
    });
}

#[doc(hidden)]
pub fn extend_challenger(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: Option<usize>,
    headers: &[Header],
) -> bool {
    let Some(ch) = st.header_walk.challenger.as_ref() else {
        return false;
    };
    let diff = ch.tip.diff;
    if !batch_context_ok(st, hub, headers, &diff) {
        if let Some(peer) = peer {
            punish_header_peer(st, peer);
        }
        return true;
    }
    let too_long = st.header_walk.challenger.as_ref().is_some_and(|ch| {
        let wide = wide_height(ch.tip.height_wide, ch.tip.height);
        over_length_at(st, wide.saturating_add(headers.len() as u64))
    });
    if too_long {
        st.header_walk.length_exceeded = true;
        return true;
    }
    let Some(ch) = st.header_walk.challenger.as_ref() else {
        return true;
    };
    let mut tip = ch.tip.clone();
    advance_tip(&mut tip, hub, headers);
    let beat = tip.work > st.header_walk.tip.work;
    let supplier = peer.and_then(|id| peer_net(st, id));
    let Some(ch) = st.header_walk.challenger.as_mut() else {
        return true;
    };
    ch.checkpoints.push(checkpoint_at(&tip));
    if peer.is_some() {
        stamp_supplier(&mut ch.checkpoints, supplier);
    }
    ch.tip = tip;
    if beat {
        promote_challenger(st, hub);
    }
    true
}

fn promote_challenger(st: &mut IbdWorkState, hub: &ChainHub) {
    let Some(mut ch) = st.header_walk.challenger.take() else {
        return;
    };
    if ch
        .checkpoints
        .last()
        .is_none_or(|c| c.height < ch.tip.height)
    {
        ch.checkpoints.push(checkpoint_at(&ch.tip));
    }
    forget_milestone_below(st, hub, ch.fork_height);
    keep_checkpoints_under(st, hub, ch.fork_hash, ch.fork_height);
    if st
        .header_walk
        .checkpoints
        .last()
        .is_some_and(|c| c.hash == ch.fork_hash)
    {
        ch.checkpoints.remove(0);
    }
    recompute_witness(st);
    st.header_walk.checkpoints.extend(ch.checkpoints);
    let kept = st.header_walk.tip.milestone_hash;
    st.header_walk.tip = ch.tip;
    if kept.is_some() {
        st.header_walk.tip.milestone_hash = kept;
    } else {
        latch_milestone(&st.header_walk.tip, hub);
    }
    publish_work(st, hub);
    st.header_walk.emptied.clear();
    st.empty_header_peers.clear();
    st.header_walk.dead_ends.clear();
    st.header_walk.dead_end_order.clear();
    clear_off_path(st);
    save_adopt(st, hub);
    drop_queue_above(st, ch.fork_height, &HashSet::new());
}

/// Drop queued hashes above `height`, and any path slot above it that is not
/// in `keep`. A queued hash with no height is not known to be at or below the
/// cut, so it leaves unless `keep` names it.
fn drop_queue_above(st: &mut IbdWorkState, height: u32, keep: &HashSet<BlockHash>) {
    let mut drop: HashSet<BlockHash> = st
        .ordered
        .iter()
        .copied()
        .filter(|h| {
            if keep.contains(h) {
                return false;
            }
            !matches!(st.hash_height.get(h), Some(ht) if *ht <= height)
        })
        .collect();
    for (ht, hash) in st.height_to_hash.iter() {
        if ht > height && !keep.contains(hash) {
            drop.insert(*hash);
        }
    }
    let drop: Vec<BlockHash> = drop.into_iter().collect();
    forget_queue_hashes(st, &drop);
}

/// One header the walk already knows, before the store fallback.
#[doc(hidden)]
pub struct Known {
    pub height: Option<u32>,
    pub work: Option<Work>,
    pub header: Option<Header>,
    pub diff: Option<DiffSnap>,
    pub times: Option<Vec<u32>>,
}

#[doc(hidden)]
pub fn consider_tip(found: &mut Known, tip: &WalkTip, hash: BlockHash) {
    if tip.hash != Some(hash) {
        return;
    }
    found.height.get_or_insert(tip.height);
    found.work.get_or_insert(tip.work);
    if found.header.is_none() {
        found.header = tip.header;
    }
    if found.diff.is_none() {
        found.diff = Some(tip.diff);
    }
    if found.times.is_none() && !tip.times.is_empty() {
        found.times = Some(tip.times.clone());
    }
}

#[doc(hidden)]
pub fn consider_checkpoint(found: &mut Known, c: &Checkpoint) {
    found.height.get_or_insert(c.height);
    found.work.get_or_insert(Work::from_be_bytes(c.work));
    if found.header.is_none() {
        found.header = c.header;
    }
    if found.diff.is_none() {
        found.diff = Some(c.diff);
    }
    if found.times.is_none() && !c.times.is_empty() {
        found.times = Some(c.times.clone());
    }
}

/// Tip, then checkpoints, then the challenger, then the base.
fn known(st: &IbdWorkState, hash: BlockHash) -> Known {
    let mut found = Known {
        height: None,
        work: None,
        header: None,
        diff: None,
        times: None,
    };
    consider_tip(&mut found, &st.header_walk.tip, hash);
    if let Some(c) = st
        .header_walk
        .checkpoints
        .iter()
        .rev()
        .find(|c| c.hash == hash)
    {
        consider_checkpoint(&mut found, c);
    }
    if let Some(ch) = &st.header_walk.challenger {
        consider_tip(&mut found, &ch.tip, hash);
        if ch.fork_hash == hash {
            found.height.get_or_insert(ch.fork_height);
        }
        if let Some(c) = ch.checkpoints.iter().rev().find(|c| c.hash == hash) {
            consider_checkpoint(&mut found, c);
        }
    }
    if st.header_walk.base_hash == Some(hash) {
        found.height.get_or_insert(st.header_walk.base_height);
        found
            .work
            .get_or_insert(Work::from_be_bytes(st.header_walk.base_work));
        if found.diff.is_none() {
            found.diff = Some(st.header_walk.base_diff);
        }
    }
    found
}

/// Difficulty to use for a batch that builds on `hash`.
///
/// The walk tip's latch is only for the tip. A fork from an earlier checkpoint
/// retargets from that checkpoint's period, never from the chain being left.
#[doc(hidden)]
pub fn diff_at(st: &IbdWorkState, hub: &ChainHub, hash: BlockHash) -> DiffSnap {
    known(st, hash).diff.unwrap_or_else(|| {
        stored_path_state(st, hub, hash)
            .map(|(_, diff)| diff)
            .unwrap_or_default()
    })
}

#[doc(hidden)]
pub fn note_period_snap(diff: &mut DiffSnap, hub: &ChainHub, header: Header, height: u32) {
    let interval = hub.params.difficulty_adjustment_interval();
    if interval > 0 && height.is_multiple_of(interval) {
        diff.period_header = Some(header);
        diff.period_height = height;
    }
}

#[doc(hidden)]
pub fn note_full_diff_snap(diff: &mut DiffSnap, hub: &ChainHub, header: &Header, height: u32) {
    let limit = hub.params.pow_limit.to_compact_lossy();
    if header.bits != limit {
        diff.full_diff_bits = Some(header.bits);
        diff.full_diff_height = height;
    }
}

#[doc(hidden)]
pub fn times_ending_at(st: &IbdWorkState, hub: &ChainHub, hash: BlockHash) -> Vec<u32> {
    if let Some(times) = known(st, hash).times {
        return times;
    }
    let Some(parent) = parent_header(st, hub, hash) else {
        return Vec::new();
    };
    let mut times = vec![parent.time];
    let mut prev_hash = parent.prev_blockhash;
    for _ in 0..10 {
        let Some(prev) = parent_header(st, hub, prev_hash) else {
            break;
        };
        times.push(prev.time);
        prev_hash = prev.prev_blockhash;
    }
    times.reverse();
    times
}

/// Drop a competing chain whose fork is no longer on the candidate.
#[doc(hidden)]
pub fn retain_challenger(st: &mut IbdWorkState) {
    let keep = st.header_walk.challenger.as_ref().is_some_and(|ch| {
        let fork = ch.fork_hash;
        // `rewind_to` has already set the tip from the last checkpoint, or
        // from the base when no checkpoint remains. The tip hash is one of
        // those, so it is not a third keep.
        st.header_walk.base_hash == Some(fork)
            || st.header_walk.checkpoints.iter().any(|c| c.hash == fork)
    });
    if !keep {
        st.header_walk.challenger = None;
    }
}

#[doc(hidden)]
pub fn work_at(st: &IbdWorkState, hub: &ChainHub, hash: BlockHash) -> Option<Work> {
    if let Some(work) = known(st, hash).work {
        return Some(work);
    }
    if hub.tip_hash() == Some(hash) {
        return hub.chain_work().ok();
    }
    if let Some(found) = stored_path_state(st, hub, hash) {
        return Some(found.0);
    }
    // Not the tip, and not on the download path. A confirmed ancestor still
    // has work, so a heavier chain can fork below the tip.
    confirmed_ancestor_work(hub, hash)
}

#[doc(hidden)]
pub fn confirmed_ancestor_work(hub: &ChainHub, hash: BlockHash) -> Option<Work> {
    let height = hub
        .query
        .height_of_hash(hash.as_byte_array())
        .ok()
        .flatten()?;
    hub.work_through_height(height.0).ok()
}

/// Work and difficulty at a header the download path has stored.
///
/// A checkpoint knows both. A header between checkpoints does not, so a
/// heavier chain that forks there cannot be compared. Replay from the
/// nearest earlier checkpoint, the walk base, or the confirmed tip.
#[doc(hidden)]
pub fn stored_path_state(
    st: &IbdWorkState,
    hub: &ChainHub,
    hash: BlockHash,
) -> Option<(Work, DiffSnap)> {
    let height = *st.hash_height.get(&hash)?;
    if st.height_to_hash.get(&height) != Some(&hash) {
        return None;
    }
    for c in st.header_walk.checkpoints.iter().rev() {
        if let Some(found) = fold_stored_anchor(
            st,
            hub,
            StoredAnchor {
                height: c.height,
                hash: c.hash,
                work: Work::from_be_bytes(c.work),
                diff: c.diff,
            },
            height,
            hash,
        ) {
            return Some(found);
        }
    }
    if let Some(base) = st.header_walk.base_hash {
        if let Some(found) = fold_stored_anchor(
            st,
            hub,
            StoredAnchor {
                height: st.header_walk.base_height,
                hash: base,
                work: Work::from_be_bytes(st.header_walk.base_work),
                diff: st.header_walk.base_diff,
            },
            height,
            hash,
        ) {
            return Some(found);
        }
    }
    // Confirmed tip, when the walk base does not link through to this header.
    let tip_h = hub.tip_height()?;
    let tip = hub.tip_hash()?;
    fold_stored_anchor(
        st,
        hub,
        StoredAnchor {
            height: tip_h,
            hash: tip,
            work: hub.chain_work().ok()?,
            diff: DiffSnap::default(),
        },
        height,
        hash,
    )
}

#[doc(hidden)]
pub struct StoredAnchor {
    pub height: u32,
    pub hash: BlockHash,
    pub work: Work,
    pub diff: DiffSnap,
}

#[doc(hidden)]
pub fn fold_stored_anchor(
    st: &IbdWorkState,
    hub: &ChainHub,
    anchor: StoredAnchor,
    height: u32,
    hash: BlockHash,
) -> Option<(Work, DiffSnap)> {
    let StoredAnchor {
        height: anchor_h,
        hash: anchor_hash,
        mut work,
        mut diff,
    } = anchor;
    let mut prev = anchor_hash;
    for h in anchor_h.saturating_add(1)..=height {
        let next = *st.height_to_hash.get(&h)?;
        let hdr = hub.header_of(&next)?;
        if hdr.prev_blockhash != prev {
            return None;
        }
        work = saturating_add_work(work, hdr.work());
        note_period_snap(&mut diff, hub, hdr, h);
        note_full_diff_snap(&mut diff, hub, &hdr, h);
        prev = next;
    }
    (prev == hash).then_some((work, diff))
}

#[doc(hidden)]
pub fn adopt_heavier(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    prev: BlockHash,
    headers: &[Header],
    work: Work,
    peer: Option<usize>,
) {
    let Some(fork_height) = height_of(st, hub, prev) else {
        return;
    };
    // Under one of the challenger's own checkpoints is the challenger's chain,
    // so the walk moves onto it before it is cut.
    let challenger = st.header_walk.challenger.as_ref();
    if challenger.is_some_and(|ch| ch.checkpoints.iter().any(|c| c.hash == prev)) {
        promote_challenger(st, hub);
    }
    // Capture the fork's period and timestamps before the challenger is dropped.
    let mut tip = cut_back_to(st, hub, prev, fork_height);
    st.header_walk.challenger = None;
    recompute_witness(st);
    let mut link = prev;
    for hdr in headers {
        if !push_header(&mut tip, hub, hdr) {
            break;
        }
        remember_milestone(&mut tip, hub);
        link = tip.hash.unwrap_or(link);
    }
    // `work` already includes every header that linked. An early break in
    // `push_header` must not leave the parent work in its place.
    if link != prev {
        tip.work = work;
    }
    st.header_walk.tip = tip;
    let supplier = peer.and_then(|id| peer_net(st, id));
    st.header_walk
        .checkpoints
        .push(checkpoint_at(&st.header_walk.tip));
    if peer.is_some() {
        stamp_supplier(&mut st.header_walk.checkpoints, supplier);
    }
    publish_work(st, hub);
    note_proven_ancestors(st, hub, fork_height, prev);
    st.header_walk.emptied.clear();
    st.empty_header_peers.clear();
    st.header_walk.dead_ends.clear();
    st.header_walk.dead_end_order.clear();
    clear_off_path(st);
    save_adopt(st, hub);
    let keep: HashSet<BlockHash> = headers.iter().map(|h| h.block_hash()).collect();
    drop_queue_above(st, fork_height, &keep);
}

#[doc(hidden)]
pub fn forget_queue_hashes(st: &mut IbdWorkState, drop: &[BlockHash]) {
    if drop.is_empty() {
        return;
    }
    let gone: HashSet<BlockHash> = drop.iter().copied().collect();
    st.ordered.retain(|h| !gone.contains(h));
    for h in &gone {
        st.ordered_set.remove(h);
        st.known_headers.remove(h);
        if let Some(ht) = st.hash_height.remove(h) {
            if st.height_to_hash.get(&ht) == Some(h) {
                st.height_to_hash.remove(&ht);
            }
        }
    }
}

/// Queue tail, or the confirmed tip when the queue is empty.
#[doc(hidden)]
pub fn path_top(st: &IbdWorkState, hub: &ChainHub) -> Option<(BlockHash, u32)> {
    if let Some(tail) = st.ordered.back().copied() {
        return st.hash_height.get(&tail).copied().map(|h| (tail, h));
    }
    Some((hub.tip_hash()?, hub.tip_height()?))
}

/// The walk tip is past the stored path, so a further reply is not a refill.
#[doc(hidden)]
pub fn walk_ahead_of_queue(st: &IbdWorkState, hub: &ChainHub) -> bool {
    let Some((_, top_h)) = path_top(st, hub) else {
        return false;
    };
    st.header_walk.origin && st.header_walk.tip_height() > top_h
}

/// The walk tip is past the highest header recorded on the work path.
#[doc(hidden)]
pub fn walk_ahead_of_stored(st: &IbdWorkState) -> bool {
    st.header_walk.origin && st.header_walk.tip_height() > st.max_ordered_height
}

/// Queue tail, or the confirmed tip when the queue is empty.
#[doc(hidden)]
pub fn stored_top_hash(st: &IbdWorkState, hub: &ChainHub) -> Option<BlockHash> {
    st.ordered.back().copied().or_else(|| hub.tip_hash())
}

/// What a headers batch is, from the hash it builds on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeaderClass {
    /// Checkpoint. The batch is not a header row.
    WalkAbsorb,
    /// Continues the walk at the stored top. Write it and advance the walk.
    WalkStore,
    /// Continues the stored top while the walk is ahead, or fills in headers
    /// the walk skipped ([`refetch_point`]).
    Refill,
    /// A competing chain, or a batch from before the walk has a tip.
    Fork,
    /// Below the work floor, and parent of neither the walk nor the stored top.
    Stray,
}

/// One class per batch. The lane only says whether the peer was asked.
pub fn classify(
    st: &IbdWorkState,
    hub: &ChainHub,
    ask: HeaderAsk,
    headers: &[Header],
) -> HeaderClass {
    let linked = !headers.is_empty() && pow_linked(headers);
    classify_linked(st, hub, ask, headers, linked)
}

#[doc(hidden)]
pub fn classify_linked(
    st: &IbdWorkState,
    hub: &ChainHub,
    ask: HeaderAsk,
    headers: &[Header],
    linked: bool,
) -> HeaderClass {
    if headers.is_empty() || !linked {
        return HeaderClass::Fork;
    }
    if !st.header_walk.origin {
        if st.ordered.len() >= ORDERED_HEADERS_SOFT_CAP {
            return HeaderClass::WalkAbsorb;
        }
        if stored_top_hash(st, hub) == Some(headers[0].prev_blockhash) {
            return HeaderClass::Refill;
        }
        return HeaderClass::Fork;
    }
    let prev = headers[0].prev_blockhash;
    let on_walk = st.header_walk.tip_hash() == Some(prev);
    let on_top = stored_top_hash(st, hub) == Some(prev);
    let under = st.ordered.len() < ORDERED_HEADERS_SOFT_CAP;
    let solicited = ask != HeaderAsk::Unsolicited;
    // Full queue, a solicited reply while the walk is ahead, or the first
    // solicited continuation of the stored tip. That first checkpoint is what
    // puts the walk ahead. A later caught-up continuation is stored.
    let checkpoint = !under
        || (solicited && walk_ahead_of_queue(st, hub))
        || (solicited && on_walk && st.header_walk.checkpoints.is_empty());
    if st
        .header_walk
        .tip
        .hash
        .is_some_and(|tip| st.header_walk.dead_ends.contains(&tip))
        && checkpoint
    {
        return HeaderClass::WalkAbsorb;
    }
    if on_walk && checkpoint {
        return HeaderClass::WalkAbsorb;
    }
    if on_walk && under {
        return HeaderClass::WalkStore;
    }
    if on_top && under {
        return HeaderClass::Refill;
    }
    if under && refetched_prefix(st, hub, headers) > 0 {
        return HeaderClass::Refill;
    }
    if ignore_below_floor(st, hub, headers) {
        return HeaderClass::Stray;
    }
    HeaderClass::Fork
}

/// Record a look-ahead batch as a checkpoint. True when the batch was consumed
/// and must not be written. The caller has already decided this is a walk
/// checkpoint: queue length does not choose again.
pub fn absorb_lookahead(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    ask: HeaderAsk,
    headers: &[Header],
) -> bool {
    if headers.is_empty() {
        return false;
    }
    ensure_origin(st, hub);
    let Some(tip) = st.header_walk.tip_hash() else {
        return false;
    };
    if st.header_walk.dead_ends.contains(&tip) {
        return true;
    }
    if headers[0].prev_blockhash != tip {
        return false;
    }
    if ask == HeaderAsk::Unsolicited {
        return true;
    }
    if !batch_context_ok(st, hub, headers, &st.header_walk.tip.diff) {
        punish_header_peer(st, peer);
        clear_peer_ask(st, peer);
        return true;
    }
    let extended = extend_tip(st, hub, headers, Some(peer));
    if st.header_walk.length_exceeded {
        clear_peer_ask(st, peer);
        return true;
    }
    clear_peer_ask(st, peer);
    if extended && ask == HeaderAsk::Late {
        rbitcoin_log::info!(
            "ibd: headers late peer={peer} height={}",
            st.header_walk.tip_height()
        );
    }
    extended
}

/// A batch that does not extend the live candidate below the work floor.
///
/// Building on a dead end, or on an earlier checkpoint while the candidate is
/// still live, must not be written.
pub fn ignore_below_floor(st: &IbdWorkState, hub: &ChainHub, headers: &[Header]) -> bool {
    if headers.is_empty() || !st.header_walk.origin || !below_floor(hub, &st.header_walk.tip_work())
    {
        return false;
    }
    let prev = headers[0].prev_blockhash;
    if st.header_walk.dead_ends.contains(&prev) {
        return true;
    }
    let Some(tip) = st.header_walk.tip_hash() else {
        return false;
    };
    if prev == tip {
        return false;
    }
    if st.ordered.len() < ORDERED_HEADERS_SOFT_CAP && stored_top_hash(st, hub) == Some(prev) {
        return false;
    }
    true
}

/// A queue refill below or above the floor that does not land on the next
/// checkpoint. True when the reply was consumed and must not be written.
pub fn reject_refill_miss(st: &mut IbdWorkState, hub: &ChainHub, headers: &[Header]) -> bool {
    if headers.is_empty()
        || !st.header_walk.origin
        || st.header_walk.checkpoints.is_empty()
        || st.ordered.len() >= ORDERED_HEADERS_SOFT_CAP
    {
        return false;
    }
    let prev = headers[0].prev_blockhash;
    // A proven walk is the most-work header chain so far. A refill that
    // disagrees with its next checkpoint is not the download path. A short
    // refill that has not reached that checkpoint still is: refusing it
    // leaves the block queue empty. A later batch from the same anchor that
    // does meet the checkpoint replaces that unproved queue.
    if let Some(tail) = st.ordered.back().copied() {
        if prev != tail {
            return replace_unproved_queue(st, hub, prev, headers);
        }
        let Some(&tail_h) = st.hash_height.get(&tail) else {
            return false;
        };
        return judge_refill(st, hub, tail_h, headers);
    }
    if !proved_above_floor(st, hub) || hub.tip_hash() != Some(prev) {
        return false;
    }
    let Some(tip_h) = hub.tip_height() else {
        return false;
    };
    judge_refill(st, hub, tip_h, headers)
}

#[doc(hidden)]
pub fn proved_above_floor(st: &IbdWorkState, hub: &ChainHub) -> bool {
    st.header_walk.proven && !below_floor(hub, &st.header_walk.tip_work())
}

#[doc(hidden)]
pub fn judge_refill(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    start_h: u32,
    headers: &[Header],
) -> bool {
    if proved_above_floor(st, hub) {
        return match path_agree(st, start_h, headers, true) {
            PathAgree::Diverges => offer_alternate(st, hub, None, headers).unwrap_or(true),
            PathAgree::Short | PathAgree::Checkpoint(_) => false,
        };
    }
    if !refill_misses_checkpoint(st, start_h, headers) {
        return false;
    }
    rewind_above(st, hub, start_h);
    false
}

/// Queue that continues the stored tip but has not met the next checkpoint.
/// The hash is the proved parent those headers extend: the highest checkpoint
/// under the queue front, or the confirmed tip when the front is tip+1 and no
/// checkpoint sits below it. A queue that reaches a checkpoint at or above its
/// front is already proved and has no anchor.
#[doc(hidden)]
pub fn unproved_anchor(st: &IbdWorkState, hub: &ChainHub) -> Option<(BlockHash, u32)> {
    let front = st.ordered.front().copied()?;
    let front_h = st.hash_height.get(&front).copied()?;
    let checkpoints = &st.header_walk.checkpoints;
    let lowest_ahead = checkpoints
        .iter()
        .map(|c| c.height)
        .filter(|h| *h >= front_h)
        .min();
    if lowest_ahead.is_some_and(|need| ordered_reaches(st, need)) {
        return None;
    }
    let below = checkpoints
        .iter()
        .filter(|c| c.height < front_h)
        .reduce(|best, c| if c.height > best.height { c } else { best });
    if let Some(cp) = below {
        return Some((cp.hash, cp.height));
    }
    let tip_h = hub.tip_height()?;
    if front_h == tip_h.saturating_add(1) {
        return Some((hub.tip_hash()?, tip_h));
    }
    None
}

/// Whether some ordered hash sits at or above `height`. Walks from the back,
/// where the highest headers usually are, and stops at the first one.
fn ordered_reaches(st: &IbdWorkState, height: u32) -> bool {
    st.ordered
        .iter()
        .rev()
        .any(|hash| st.hash_height.get(hash).is_some_and(|ht| *ht >= height))
}

/// The confirmed tip when it sits under the queue front and above `anchor`.
///
/// It is proved too, and a peer forked at it answers from it. Named after
/// the anchor, that peer got the window above the anchor, which the node
/// already had; the anchor stays, for a peer on the candidate's own chain
/// when the tip is on another branch.
#[doc(hidden)]
pub fn confirmed_tip_above_anchor(
    st: &IbdWorkState,
    hub: &ChainHub,
    anchor_h: u32,
) -> Option<BlockHash> {
    let front = st.ordered.front()?;
    let front_h = *st.hash_height.get(front)?;
    let tip_h = hub.tip_height()?;
    (tip_h < front_h && tip_h > anchor_h)
        .then(|| hub.tip_hash())
        .flatten()
}

/// A batch from the proved anchor under an unproved queue.
///
/// True when the reply was consumed. A batch that meets the next checkpoint
/// clears that queue so the caller can write it. A short guess does not
/// replace the one already queued. A checkpoint miss is a competing chain.
#[doc(hidden)]
pub fn replace_unproved_queue(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    prev: BlockHash,
    headers: &[Header],
) -> bool {
    if !proved_above_floor(st, hub) {
        return false;
    }
    let Some((anchor, anchor_h)) = unproved_anchor(st, hub) else {
        return false;
    };
    if prev != anchor {
        return false;
    }
    match path_agree(st, anchor_h, headers, false) {
        PathAgree::Checkpoint(_) => {
            drop_queue_above(st, anchor_h, &HashSet::new());
            false
        }
        PathAgree::Diverges => offer_alternate(st, hub, None, headers).unwrap_or(true),
        PathAgree::Short => true,
    }
}

/// The highest walk checkpoint whose header is stored, when the walk tip's is
/// not. The walk's own headers above it have to be asked for again: a chain
/// that won only in a later window was weighed without being written, and a
/// peer on it has no block of a confirmed tip that is on the losing side.
///
/// Every stored header's parent is stored, so the stored checkpoints are a
/// prefix.
#[doc(hidden)]
pub fn refetch_point(st: &IbdWorkState, hub: &ChainHub) -> Option<(BlockHash, u32)> {
    let tip = st.header_walk.tip_hash()?;
    if hub.header_of(&tip).is_some() {
        return None;
    }
    let checkpoints = &st.header_walk.checkpoints;
    let stored = checkpoints.partition_point(|c| hub.header_of(&c.hash).is_some());
    let at = checkpoints.get(stored.checked_sub(1)?)?;
    Some((at.hash, at.height))
}

/// How many headers of a batch that starts at one walk checkpoint lead to the
/// last later one it meets. Those are the walk's own. Headers past it are not
/// proved, and a batch that meets none is `0`.
#[doc(hidden)]
pub fn between_checkpoints(st: &IbdWorkState, headers: &[Header]) -> usize {
    let Some(prev) = headers.first().map(|h| h.prev_blockhash) else {
        return 0;
    };
    let checkpoints = &st.header_walk.checkpoints;
    checkpoints.iter().find(|c| c.hash == prev).map_or(0, |c| {
        match path_agree(st, c.height, headers, false) {
            PathAgree::Checkpoint(met) => (met - c.height) as usize,
            PathAgree::Short | PathAgree::Diverges => 0,
        }
    })
}

/// [`between_checkpoints`] for a batch that starts at the [`refetch_point`],
/// or `0`.
pub fn refetched_prefix(st: &IbdWorkState, hub: &ChainHub, headers: &[Header]) -> usize {
    let from_point = headers.first().is_some_and(|first| {
        refetch_point(st, hub).is_some_and(|(hash, _)| hash == first.prev_blockhash)
    });
    if from_point {
        between_checkpoints(st, headers)
    } else {
        0
    }
}

/// A checkpoint this batch meets is an ancestor of the milestone walk.
/// Headers past that checkpoint, or a batch that never meets one, are not.
#[doc(hidden)]
pub enum PathAgree {
    Checkpoint(u32),
    Short,
    Diverges,
}

#[doc(hidden)]
pub fn candidate_prev(st: &IbdWorkState, prev: BlockHash) -> bool {
    st.ordered.back().copied() == Some(prev)
        || st.header_walk.base_hash == Some(prev)
        || st.header_walk.tip_hash() == Some(prev)
        || st.header_walk.checkpoints.iter().any(|c| c.hash == prev)
        || st
            .hash_height
            .get(&prev)
            .is_some_and(|h| st.height_to_hash.get(h) == Some(&prev))
}

/// `slots` is false when an unproved queue already occupies `height_to_hash`.
/// The next checkpoint is the proof, not that guess.
#[doc(hidden)]
pub fn path_agree(st: &IbdWorkState, start_h: u32, headers: &[Header], slots: bool) -> PathAgree {
    let Some(first) = headers.first() else {
        return PathAgree::Short;
    };
    let mut height = start_h;
    let mut prev = first.prev_blockhash;
    let mut agreed: Option<u32> = None;
    let mut any = false;
    for hdr in headers {
        if hdr.prev_blockhash != prev {
            break;
        }
        any = true;
        height = height.saturating_add(1);
        let hash = hdr.block_hash();
        if let Some(c) = st
            .header_walk
            .checkpoints
            .iter()
            .find(|c| c.height == height)
        {
            if c.hash != hash {
                return PathAgree::Diverges;
            }
            agreed = Some(height);
        } else if slots {
            if let Some(want) = st.height_to_hash.get(&height) {
                if *want != hash {
                    return PathAgree::Diverges;
                }
            } else if agreed.is_some() {
                break;
            }
        }
        prev = hash;
    }
    if !any {
        return PathAgree::Short;
    }
    match agreed {
        Some(h) => PathAgree::Checkpoint(h),
        None => PathAgree::Short,
    }
}

/// How many headers of a proven-chain reply may be written.
///
/// The whole reply stays writable below the work floor, and when it does not
/// build on the candidate. On a proven candidate, only the prefix through the
/// checkpoint the reply actually met is on the chain toward the milestone.
pub fn proven_header_prefix(st: &IbdWorkState, hub: &ChainHub, headers: &[Header]) -> usize {
    if headers.is_empty()
        || !st.header_walk.proven
        || below_floor(hub, &st.header_walk.tip_work())
        || !st.header_walk.origin
        || st.header_walk.checkpoints.is_empty()
    {
        return headers.len();
    }
    let prev = headers[0].prev_blockhash;
    if !candidate_prev(st, prev) {
        return headers.len();
    }
    let Some(start_h) = height_of(st, hub, prev) else {
        return headers.len();
    };
    let stop = match path_agree(st, start_h, headers, true) {
        PathAgree::Checkpoint(stop) => stop,
        // Continues the stored tip and has not missed a checkpoint. The
        // block queue needs these headers even when the next checkpoint is
        // further than this reply.
        PathAgree::Short => {
            if stored_top_hash(st, hub) == Some(prev) {
                return headers.len();
            }
            return 0;
        }
        // A fork that is not the queue-tail refill stays in the header store.
        // The proven tail path already consumed its own divergent refill.
        PathAgree::Diverges => return headers.len(),
    };
    let mut height = start_h;
    let mut link = prev;
    let mut n = 0usize;
    for hdr in headers {
        if hdr.prev_blockhash != link {
            break;
        }
        height = height.saturating_add(1);
        if height > stop {
            break;
        }
        n += 1;
        link = hdr.block_hash();
    }
    n
}

#[doc(hidden)]
pub fn refill_misses_checkpoint(st: &IbdWorkState, tail_h: u32, headers: &[Header]) -> bool {
    let checkpoints = st.header_walk.checkpoints();
    let Some(mut next_i) = checkpoints.iter().position(|c| c.height > tail_h) else {
        return false;
    };
    let mut height = tail_h;
    let mut prev = headers[0].prev_blockhash;
    for hdr in headers {
        if hdr.prev_blockhash != prev {
            break;
        }
        height = height.saturating_add(1);
        if height == checkpoints[next_i].height {
            if hdr.block_hash() != checkpoints[next_i].hash {
                return true;
            }
            next_i += 1;
            if next_i >= checkpoints.len() {
                return false;
            }
        }
        prev = hdr.block_hash();
    }
    // A linked prefix that has not reached the next checkpoint is the same
    // chain, still short of the proof. Only a hash at a checkpoint height
    // that is not the checkpoint is a miss.
    false
}

/// Every alive peer answered an ask empty before the work floor. True when the
/// walk consumed the reply. `asked` is the walk tip this peer's ask named; an
/// empty reply says nothing about any other tip.
pub fn note_empty(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    asked: Option<BlockHash>,
) -> bool {
    if !st.header_walk.origin || !below_floor(hub, &st.header_walk.tip_work()) {
        return false;
    }
    if asked.is_some() && asked == st.header_walk.tip_hash() {
        st.header_walk.emptied.insert(peer);
    }
    // A quiet peer is retired from the walk, so it cannot answer another ask
    // at this tip. Waiting on one would keep the rewind from ever firing.
    let tall: Vec<usize> = st
        .slots
        .iter()
        .filter(|s| {
            s.alive
                && !st.header_walk.walk_quiet.contains(&s.id)
                && s.peer_height > st.header_walk.tip_height()
        })
        .map(|s| s.id)
        .collect();
    let alive: Vec<usize> = if tall.is_empty() {
        st.slots
            .iter()
            .filter(|s| s.alive && !st.header_walk.walk_quiet.contains(&s.id))
            .map(|s| s.id)
            .collect()
    } else {
        tall
    };
    let waiting = alive.iter().any(|id| !st.header_walk.emptied.contains(id));
    if alive.is_empty() || waiting {
        let _ = send_getheaders(st, hub);
        return true;
    }
    // The whole tip is abandoned. The rewind changes the tip, so the ask
    // starts from the new one instead of keeping the last empty peer.
    st.header_walk.reserved = None;
    rewind(st, hub);
    let _ = send_getheaders(st, hub);
    true
}

/// Checkpoint at the batch end when these stored headers extend the candidate.
///
/// `reply_len` is the headers message, before the store drops a rejected tail.
/// A full window follows the prefix that was kept. A shorter reply still has
/// to clear the floor on that prefix.
pub fn note_stored_candidate(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    headers: &[Header],
    reply_len: usize,
) {
    if !st.header_walk.origin || headers.is_empty() || !pow_linked(headers) {
        return;
    }
    let Some(tip) = st.header_walk.tip_hash() else {
        return;
    };
    if headers[0].prev_blockhash != tip || st.header_walk.dead_ends.contains(&tip) {
        return;
    }
    if reply_len >= rbitcoin_net::codec::MAX_HEADERS_RESULTS {
        let _ = extend_connected(st, hub, headers, Some(peer));
    } else {
        let _ = extend_tip(st, hub, headers, Some(peer));
    }
}

/// A batch shorter than a full window whose work, after the batch, is still
/// under the floor. A short batch that itself crosses the floor is kept.
/// A batch that does not prove its target is not this case: adding that
/// work overflows, and it is not a reason to retire the peer.
#[doc(hidden)]
pub fn short_below_floor(st: &IbdWorkState, hub: &ChainHub, headers: &[Header]) -> bool {
    if !st.header_walk.origin
        || headers.is_empty()
        || headers.len() >= rbitcoin_net::codec::MAX_HEADERS_RESULTS
        || !pow_linked(headers)
    {
        return false;
    }
    let prev = headers[0].prev_blockhash;
    // A stored side header is off the walk, but its own work is exact. The
    // walk tip stands in only for a parent this node has never stored.
    let after = work_at(st, hub, prev)
        .or_else(|| hub.exact_stored_header_work(&prev))
        .map(|parent| chain_work_after(parent, headers))
        .unwrap_or_else(|| Work::from_be_bytes(st.header_walk.tip_work()));
    below_floor(hub, &after.to_be_bytes())
}

fn over_length_at(st: &IbdWorkState, end_height: u64) -> bool {
    match st.header_walk.max_headers {
        Some(cap) => end_height > cap,
        None => false,
    }
}

fn over_length(st: &IbdWorkState, extra: usize) -> bool {
    let wide = wide_height(st.header_walk.tip.height_wide, st.header_walk.tip.height);
    over_length_at(st, wide.saturating_add(extra as u64))
}

/// A stored continuation that would pass the length cap. Sets the flag.
/// The caller must not write or enqueue the batch.
#[doc(hidden)]
pub fn store_would_pass_length(st: &mut IbdWorkState, extra: usize) -> bool {
    if !over_length(st, extra) {
        return false;
    }
    st.header_walk.length_exceeded = true;
    true
}

pub fn extend_tip(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    headers: &[Header],
    peer: Option<usize>,
) -> bool {
    if headers.is_empty() || !pow_linked(headers) {
        return false;
    }
    if short_below_floor(st, hub, headers) {
        return false;
    }
    extend_connected(st, hub, headers, peer)
}

/// Whether any of `headers` is abandoned (`unservable`). A batch that
/// reopened its abandoned headers first ([`crate::ibd::events`]) holds only
/// those this peer could not reopen.
fn through_abandoned(st: &IbdWorkState, headers: &[Header]) -> bool {
    headers
        .iter()
        .any(|h| st.unservable.contains(&h.block_hash()))
}

/// Record `headers` on the candidate. The caller already decided this batch
/// is allowed to extend, including a stored prefix of a full reply.
fn extend_connected(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    headers: &[Header],
    peer: Option<usize>,
) -> bool {
    if through_abandoned(st, headers) {
        return false;
    }
    if over_length(st, headers.len()) {
        st.header_walk.length_exceeded = true;
        return false;
    }
    let Some(start) = st.header_walk.tip.hash else {
        return false;
    };
    let start_h = st.header_walk.tip.height;
    for hdr in headers {
        if !push_header(&mut st.header_walk.tip, hub, hdr) {
            break;
        }
        remember_milestone(&mut st.header_walk.tip, hub);
    }
    if st.header_walk.tip.hash == Some(start) {
        return false;
    }
    let was_proven = st.header_walk.proven;
    let supplier = peer.and_then(|id| peer_net(st, id));
    st.header_walk
        .checkpoints
        .push(checkpoint_at(&st.header_walk.tip));
    if peer.is_some() {
        stamp_supplier(&mut st.header_walk.checkpoints, supplier);
    }
    st.header_walk.emptied.clear();
    st.empty_header_peers.clear();
    st.header_walk.restored_unproved = false;
    publish_work(st, hub);
    note_proven_ancestors(st, hub, start_h, start);
    if adopt_checkpoint_due(
        st.header_walk.proven,
        was_proven,
        st.header_walk.last_adopt_height,
        st.header_walk.tip_height(),
        headers.len(),
    ) {
        save_adopt(st, hub);
    }
    true
}

/// Whether this batch should rewrite `header.adopt`.
///
/// An unproved walk returns true and [`save_adopt`] writes nothing. The
/// batch that first proves the floor writes. A later proved batch writes
/// when the tip is a full headers window past the last saved checkpoint, or
/// this batch is itself a full window. A saved height above the tip writes.
/// In-memory checkpoints stay per reply.
fn adopt_checkpoint_due(
    proven: bool,
    was_proven: bool,
    last_height: Option<u32>,
    tip_height: u32,
    batch_len: usize,
) -> bool {
    if !proven || !was_proven {
        return true;
    }
    let Some(saved) = last_height else {
        return true;
    };
    // A rewind or a failed save can leave the stamp above the tip. That
    // file is not the walk we have now, so the next batch rewrites it.
    if saved > tip_height {
        return true;
    }
    let window = rbitcoin_net::codec::MAX_HEADERS_RESULTS;
    let gap = tip_height - saved;
    gap >= window as u32 || batch_len >= window
}

#[doc(hidden)]
pub fn remember_milestone(tip: &mut WalkTip, hub: &ChainHub) {
    if hub.milestone.height == 0 || tip.height != hub.milestone.height {
        return;
    }
    let Some(hash) = tip.hash else {
        return;
    };
    if let Some(existing) = tip.milestone_hash {
        if existing != hash {
            rbitcoin_log::warn!(
                "ibd: headers anchor mismatch height={} hash={hash} previous={existing}",
                tip.height
            );
            return;
        }
    }
    tip.milestone_hash = Some(hash);
    hub.query
        .note_milestone_header(tip.height, hash.to_byte_array());
}

#[doc(hidden)]
pub fn publish_work(st: &mut IbdWorkState, hub: &ChainHub) {
    publish_header_tip(st, hub);
    if below_floor(hub, &st.header_walk.tip_work()) {
        st.header_walk.proven = false;
        return;
    }
    let opened = publish_just_opened(st.header_walk.proven);
    st.header_walk.proven = true;
    let Some(anchor) = hub.milestone.anchor else {
        return;
    };
    let Some(hash) = st.header_walk.milestone_hash() else {
        return;
    };
    // From here the anchor compare and the `opened` gate only pick which
    // line logs (mismatch warn or milestone info). The suite cannot see
    // either line.
    if hash != anchor.hash {
        if opened {
            rbitcoin_log::warn!(
                "ibd: headers anchor mismatch height={} hash={hash} anchor={}",
                hub.milestone.height,
                anchor.hash
            );
        }
        return;
    }
    if !opened {
        return;
    }
    rbitcoin_log::info!(
        "ibd: headers milestone height={} hash={hash} work=ok",
        hub.milestone.height
    );
}

/// The first proved publish logs. A later one does not. The proved bit
/// is written either way.
fn publish_just_opened(proven: bool) -> bool {
    !proven
}

fn publish_header_tip(st: &mut IbdWorkState, hub: &ChainHub) {
    let Some(epoch) = st.header_walk.report_epoch else {
        return;
    };
    let mut anchors = Vec::new();
    if let Some(hash) = st.header_walk.base_hash {
        anchors.push((hash, st.header_walk.base_height));
    }
    anchors.extend(
        st.header_walk
            .checkpoints
            .iter()
            .filter(|c| c.height <= st.header_walk.tip_height())
            .map(|c| (c.hash, c.height)),
    );
    if let Some(hash) = st.header_walk.tip_hash() {
        anchors.push((hash, st.header_walk.tip_height()));
    }
    anchors.sort_by_key(|a| a.1);
    anchors.dedup();
    if let Some(epoch) = hub.publish_ibd_header_tip(epoch, anchors) {
        st.header_walk.report_epoch = Some(epoch);
    } else {
        request_report_refresh(st, hub);
    }
}

pub(super) fn request_report_refresh(st: &mut IbdWorkState, hub: &ChainHub) {
    if st.header_cmd.is_some() {
        super::state::enqueue_header_cmd(st, super::state::HeaderCmd::Report);
    } else {
        hub.refresh_header_report();
    }
}

#[doc(hidden)]
pub fn rewind(st: &mut IbdWorkState, hub: &ChainHub) {
    let Some(dead) = st.header_walk.tip_hash() else {
        return;
    };
    rewind_to(st, hub, 0, Some(dead));
}

#[doc(hidden)]
pub fn forget_milestone_below(st: &mut IbdWorkState, hub: &ChainHub, height: u32) {
    if hub.milestone.height == 0 || height >= hub.milestone.height {
        return;
    }
    st.header_walk.tip.milestone_hash = None;
    hub.query.clear_milestone_path_above(height);
}

#[doc(hidden)]
pub fn lane_fresh(lane: &Lane) -> bool {
    lane.peer.is_some() && lane.at.is_some_and(|t| t.elapsed() <= LOOKAHEAD_ASK)
}

/// Lanes still inside their ask window when a reply arrives. Time spent
/// handling that reply is not part of the window: a slow store must not
/// rotate a peer who has not missed.
pub struct InFlight {
    pub walk: Option<(usize, Instant)>,
    pub started: Instant,
    pub held: bool,
}

impl InFlight {
    pub fn capture(st: &IbdWorkState) -> Self {
        Self {
            walk: fresh_mark(&st.header_walk.walk),
            started: Instant::now(),
            held: false,
        }
    }

    /// Move a still-waiting ask's start forward by the time since [`capture`].
    pub fn hold(&mut self, st: &mut IbdWorkState) {
        if self.held {
            return;
        }
        self.held = true;
        let paused = self.started.elapsed();
        hold_mark(&mut st.header_walk.walk, self.walk, paused);
    }
}

#[doc(hidden)]
pub fn fresh_mark(lane: &Lane) -> Option<(usize, Instant)> {
    if !lane_fresh(lane) {
        return None;
    }
    Some((lane.peer?, lane.at?))
}

#[doc(hidden)]
pub fn hold_mark(lane: &mut Lane, saved: Option<(usize, Instant)>, paused: Duration) {
    let Some((peer, at)) = saved else {
        return;
    };
    if lane.peer == Some(peer) && lane.at == Some(at) {
        lane.at = at.checked_add(paused);
    }
}

#[doc(hidden)]
pub fn release_lane(lane: &mut Lane) {
    if let Some(peer) = lane.peer.take() {
        lane.prev_peer = Some(peer);
    }
    lane.at = None;
}

/// Drop this peer's in-flight ask on every lane. A late reply still matches
/// `prev_peer`.
#[doc(hidden)]
pub fn clear_peer_ask(st: &mut IbdWorkState, peer: usize) {
    let lane = &mut st.header_walk.walk;
    if lane.peer == Some(peer) {
        lane.peer = None;
        lane.at = None;
    }
}

/// Whether a headers reply is the one we asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeaderAsk {
    /// This peer was not asked.
    Unsolicited,
    /// Reply inside the window.
    InWindow,
    /// The window expired. The reply still extends the tip when it builds on it.
    Late,
}

/// Consume `peer`'s lane ask without touching `asked_tips`. Callers that
/// already popped `asked_tips` via [`take_asked_tip`] use this so they do not
/// pop twice.
pub(crate) fn take_lane_ask(st: &mut IbdWorkState, peer: usize) -> HeaderAsk {
    let lane = &mut st.header_walk.walk;
    let current = lane.peer == Some(peer);
    let previous = lane.prev_peer == Some(peer);
    if !current && !previous {
        return HeaderAsk::Unsolicited;
    }
    let fresh = current && lane_fresh(lane);
    if current {
        lane.peer = None;
        lane.at = None;
    }
    if previous {
        lane.prev_peer = None;
    }
    clear_header_misses(st, peer);
    if fresh {
        HeaderAsk::InWindow
    } else {
        HeaderAsk::Late
    }
}

/// The peer answered. A late reply from the peer we asked, or from the peer
/// we skipped after one miss, is [`HeaderAsk::Late`].
pub fn take_header_ask(st: &mut IbdWorkState, peer: usize) -> HeaderAsk {
    let ask = take_lane_ask(st, peer);
    if ask != HeaderAsk::Unsolicited {
        let _ = take_asked_tip(st, peer);
    }
    ask
}

/// Count an expired ask on this lane. The peer is skipped on this pick. A
/// second expiry deprioritizes their header role if solicited blocks are progressing;
/// otherwise it disconnects them. Existing block-stall checks remain active.
#[doc(hidden)]
pub fn expire_header_ask(st: &mut IbdWorkState) -> Option<usize> {
    let peer = {
        let lane = &mut st.header_walk.walk;
        let peer = lane.peer?;
        lane.peer = None;
        lane.at = None;
        peer
    };
    let n = {
        let e = st.header_walk.header_misses.entry(peer).or_insert(0);
        *e = e.saturating_add(1);
        *e
    };
    if st.header_walk.probe_open == Some(peer) {
        st.header_walk.probe_open = None;
        st.header_walk.probe_after = None;
        if n >= HEADER_MISS_DISCONNECT {
            finish_header_timeout(st, peer);
        }
        return None;
    }
    if st.header_walk.witness_lead.open == Some(peer) {
        st.header_walk.witness_lead.open = None;
        st.header_walk.witness_lead.tried.insert(peer);
        if n >= HEADER_MISS_DISCONNECT {
            finish_header_timeout(st, peer);
        }
        return None;
    }
    st.header_walk.walk.prev_peer = Some(peer);
    if st.header_walk.challenge_open == Some(peer) {
        st.header_walk.challenge_open = None;
        st.header_walk.challenge_external = false;
        if n >= HEADER_MISS_DISCONNECT {
            finish_header_timeout(st, peer);
        } else if !header_peer_has_block_progress(st, peer) {
            st.header_walk.walk_quiet.insert(peer);
        }
        return None;
    }
    if st.header_walk.reserved == Some(peer) {
        st.header_walk.reserved = None;
    }
    if n >= HEADER_MISS_DISCONNECT {
        finish_header_timeout(st, peer);
        return None;
    }
    Some(peer)
}

/// Only a completed solicited body renews this grace. Outstanding getdata must
/// already be on the wire; queued commands or generic stream traffic do not.
#[doc(hidden)]
pub fn header_timeout_has_block_progress(slot: &super::peer_io::PeerSlot, now_ms: u64) -> bool {
    slot.alive
        && !slot.task.is_finished()
        && !slot.in_flight.is_empty()
        && slot.getdata_wire.unwritten() < slot.in_flight.len()
        && slot.getdata_wire.window_ms.load(Ordering::Relaxed) >= 0
        && slot.solicited_bytes.load(Ordering::Relaxed) > 0
        && now_ms.saturating_sub(slot.solicited_ms.load(Ordering::Relaxed))
            < HEADER_BLOCK_PROGRESS_GRACE_MS
}

fn finish_header_timeout(st: &mut IbdWorkState, peer: usize) {
    let misses = st
        .header_walk
        .header_misses
        .get(&peer)
        .copied()
        .unwrap_or(0);
    if misses < PRODUCTIVE_HEADER_MISS_DISCONNECT && retain_productive_header_timeout_peer(st, peer)
    {
        return;
    }
    st.header_walk.header_misses.remove(&peer);
    punish_header_peer(st, peer);
}

fn header_peer_has_block_progress(st: &IbdWorkState, peer: usize) -> bool {
    let now_ms = super::peer_io::ibd_mono_ms();
    st.slots
        .iter()
        .any(|slot| slot.id == peer && header_timeout_has_block_progress(slot, now_ms))
}

fn retain_productive_header_timeout_peer(st: &mut IbdWorkState, peer: usize) -> bool {
    if !header_peer_has_block_progress(st, peer) {
        return false;
    }
    st.header_walk.header_timeout_peers.insert(peer);
    if st.header_walk.reserved == Some(peer) {
        st.header_walk.reserved = None;
    }
    rbitcoin_log::info!(
        "ibd: peer[{peer}] header replies timed out; keeping productive block connection"
    );
    true
}

#[doc(hidden)]
pub fn note_lane(st: &mut IbdWorkState, peer: usize) {
    let lane = &mut st.header_walk.walk;
    if let Some(prev) = lane.peer {
        if prev != peer {
            lane.prev_peer = Some(prev);
        }
    }
    lane.peer = Some(peer);
    lane.at = Some(Instant::now());
}

#[doc(hidden)]
pub fn punish_header_peer(st: &mut IbdWorkState, peer: usize) {
    super::dial::disconnect_peer(st, peer);
}

/// Ask for the next header when it is not already stored. The locator starts
/// at the stored path tip while the queue has room ([`header_ask_locator`]
/// supplies the other tips). A request still inside its window stays in
/// flight. One miss moves the reservation when another peer can take it. A
/// second miss deprioritizes a productive block peer for headers, or
/// disconnects an idle one. A block-inv challenge is one ask to that peer and
/// does not replace the reservation until the reply beats the candidate.
pub fn send_getheaders(
    st: &mut IbdWorkState,
    hub: &ChainHub,
) -> Result<bool, rbitcoin_net::error::NetError> {
    ensure_origin(st, hub);
    super::path::append_stored_headers(st, hub);
    // An older binary saved this tip and then stored more headers without
    // rewriting the file. The next height is already indexed, so the ask
    // would never go out. Start again from the stored path.
    if st.header_walk.restored_unproved {
        let behind = !st.header_walk.proven && super::path::walk_successor_indexed(st, hub);
        st.header_walk.restored_unproved = false;
        if behind {
            forget_adopt(hub);
            st.header_walk = HeaderWalk::default();
            ensure_origin(st, hub);
            super::path::append_stored_headers(st, hub);
        }
    }
    let owed = probe_or_challenge_owed(st);
    if !owed && super::path::walk_successor_indexed(st, hub) {
        release_lane(&mut st.header_walk.walk);
        return Ok(false);
    }
    let want =
        owed || wants_lookahead(st) || walk_ahead_of_queue(st, hub) || genesis_peer_unconfirmed(st);
    if !want {
        release_lane(&mut st.header_walk.walk);
        return Ok(false);
    }
    arm_header_ask(st, hub)
}

/// What one headers ask names, before the confirmed chain joins it.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct AskTips {
    /// Named first and in this order, at any height.
    pub refill: Vec<BlockHash>,
    /// Ranked by height with the confirmed chain.
    pub walk: Vec<(u32, BlockHash)>,
}

/// Locator hashes for one headers ask.
///
/// Bitcoin answers after the first locator hash the peer knows. While the
/// queue can take headers, that hash is the stored tip, which can sit below
/// the candidate. A lighter fork still being weighed comes next when it is
/// taller than the confirmed tip, so its peer continues it with the next
/// window instead of resending the one that did not beat the candidate. An
/// unproved queue then names the proved points under it ahead of the
/// candidate, highest first: the confirmed tip when it is above the anchor
/// ([`confirmed_tip_above_anchor`]), then the anchor ([`unproved_anchor`]).
/// A peer that does not have the guess still sends the gap from the highest
/// one it shares, and a peer that has the candidate does not answer above
/// the guess. A [`refetch_point`] is named ahead of an anchor under it, and
/// in place of one above it. With no anchor it is named unless it is the
/// stored top, which is named already. A full queue is look-ahead and names
/// none.
#[doc(hidden)]
pub fn header_ask_locator(st: &IbdWorkState, hub: &ChainHub) -> AskTips {
    let mut tips = AskTips {
        refill: Vec::new(),
        walk: st.header_walk.locator_entries(),
    };
    if st.ordered.len() < ORDERED_HEADERS_SOFT_CAP {
        tips.refill.extend(stored_top_hash(st, hub));
        if let Some(ch) = &st.header_walk.challenger {
            if hub.tip_height().is_none_or(|tip_h| ch.tip.height > tip_h) {
                tips.refill.extend(ch.tip.hash);
            }
        }
        let anchor = unproved_anchor(st, hub);
        let anchor = match refetch_point(st, hub) {
            // Everything under the point is stored, so a reply from an anchor
            // under it has nothing new.
            Some(point) if anchor.is_some_and(|anchor| point.1 > anchor.1) => {
                tips.refill.push(point.0);
                anchor
            }
            // An anchor above the point is not stored, so a reply that starts
            // there cannot be written.
            Some(point) if anchor.is_some() || stored_top_hash(st, hub) != Some(point.0) => {
                Some(point)
            }
            _ => anchor,
        };
        if let Some((anchor, anchor_h)) = anchor {
            tips.refill
                .extend(confirmed_tip_above_anchor(st, hub, anchor_h));
            tips.refill.push(anchor);
        }
    }
    if tips.refill.is_empty() && tips.walk.is_empty() {
        tips.refill = super::path::work_path_tips(st);
    }
    tips
}

#[doc(hidden)]
pub fn arm_header_ask(
    st: &mut IbdWorkState,
    hub: &ChainHub,
) -> Result<bool, rbitcoin_net::error::NetError> {
    if lane_fresh(&st.header_walk.walk) {
        return Ok(true);
    }
    let skip = expire_header_ask(st);
    let tips = header_ask_locator(st, hub);
    let above = path_top(st, hub).map(|(_, height)| height).unwrap_or(0);
    if let Some(peer) = take_challenge(st) {
        if ask_header_peer(st, hub, peer, &tips)? {
            note_asked_tip(st, peer);
            st.header_walk.challenge_open = Some(peer);
            return Ok(true);
        }
        st.header_walk.challenge_external = false;
    }
    if let Some((peer, locator)) = take_witness(st) {
        let sent = super::dial::request_headers_from(
            &st.slots,
            peer,
            &mut st.header_req_seq,
            vec![locator],
        )?;
        if sent {
            note_lane(st, peer);
            note_ask(st, peer, AskedKind::Probe);
            st.header_walk.witness_lead.open = Some(peer);
            return Ok(true);
        }
        st.header_walk.witness_lead.tried.insert(peer);
    }
    if let Some(peer) = take_probe(st) {
        // After the path block below the top alone: a reply that builds
        // on it starts with the top, so it shows the whole path, also from a
        // peer whose chain ends at the top. A peer that did not show it is
        // asked with the confirmed chain only, whose first hash it has is at
        // or below the tip, so the reply is what it has above it. So is
        // every peer while the block below the top is the tip itself.
        let tip_h = hub.tip_height().unwrap_or(0);
        let from_tip = st
            .slots
            .iter()
            .any(|s| s.id == peer && s.chain.probe_from_tip());
        let after = path_top(st, hub)
            .filter(|&(_, h)| h > tip_h.saturating_add(1) && !from_tip)
            .and_then(|(_, h)| {
                let below = h.checked_sub(1)?;
                Some((*st.height_to_hash.get(&below)?, below))
            });
        let sent = match after {
            Some((hash, height)) => {
                let sent = super::dial::request_headers_from(
                    &st.slots,
                    peer,
                    &mut st.header_req_seq,
                    vec![hash],
                )?;
                if sent {
                    note_lane(st, peer);
                }
                st.header_walk.probe_after = sent.then_some((height, hash));
                sent
            }
            None => {
                st.header_walk.probe_after = None;
                ask_header_peer(st, hub, peer, &AskTips::default())?
            }
        };
        if sent {
            note_ask(st, peer, AskedKind::Probe);
            st.header_walk.probe_open = Some(peer);
            let now = Instant::now();
            if let Some(slot) = st.slots.iter_mut().find(|s| s.id == peer) {
                slot.chain.note_probe_sent(now, after.is_none());
            }
            return Ok(true);
        }
    }
    ensure_reserved(st, above, skip);
    if st.header_walk.reserved.is_none() {
        // Connect-time start height can sit on the stored tip, so no peer
        // looks taller than a header this node already holds.
        st.header_walk.reserved = pick_any_header_peer(st, skip);
    }
    let Some(peer) = st.header_walk.reserved else {
        return Ok(false);
    };
    let sent = ask_header_peer(st, hub, peer, &tips)?;
    if sent {
        note_asked_tip(st, peer);
    }
    Ok(sent)
}

/// Record the walk tip a walk or challenge ask to `peer` named.
#[doc(hidden)]
pub fn note_asked_tip(st: &mut IbdWorkState, peer: usize) {
    let tip = st.header_walk.tip_hash();
    note_ask(st, peer, AskedKind::Walk(tip));
}

/// Queue one sent headers ask behind the asks `peer` has not answered.
fn note_ask(st: &mut IbdWorkState, peer: usize, kind: AskedKind) {
    let asks = st.header_walk.asked_tips.entry(peer).or_default();
    if asks.len() == ASKED_TIPS_MAX {
        asks.pop_front();
    }
    asks.push_back(kind);
}

/// The ask role and walk tip this headers message from `peer` answers. An
/// answer clears the peer's misses, also when it is late and the walk lane
/// has moved on to other peers.
#[doc(hidden)]
pub fn take_asked_tip(st: &mut IbdWorkState, peer: usize) -> Option<AskedKind> {
    let asked = st.header_walk.asked_tips.get_mut(&peer)?.pop_front()?;
    clear_header_misses(st, peer);
    Some(asked)
}

fn clear_header_misses(st: &mut IbdWorkState, peer: usize) {
    st.header_walk.header_timeout_peers.remove(&peer);
    st.header_walk.header_misses.remove(&peer);
}

pub(crate) fn has_queued_ask(st: &IbdWorkState, peer: usize) -> bool {
    st.header_walk
        .asked_tips
        .get(&peer)
        .is_some_and(|asks| !asks.is_empty())
}

/// Time from connect to the first block body. `None` until a body arrives.
#[doc(hidden)]
pub fn header_ttfb(slot: &super::peer_io::PeerSlot) -> Option<u64> {
    if slot.first_data_ms == 0 {
        None
    } else {
        Some(slot.first_data_ms.saturating_sub(slot.connected_ms))
    }
}

#[doc(hidden)]
pub fn peer_can_head(st: &IbdWorkState, id: usize, above: u32) -> bool {
    st.slots.iter().any(|s| {
        s.alive && s.id == id && s.peer_height > above && !st.header_walk.walk_quiet.contains(&id)
    })
}

/// Timed-out peers sort last. A peer with no body yet sorts after one who has
/// delivered. Both header picks use this key.
fn header_peer_rank_key(
    st: &IbdWorkState,
    slot: &super::peer_io::PeerSlot,
) -> (bool, u8, u64, usize) {
    match header_ttfb(slot) {
        Some(ttfb) => (
            st.header_walk.header_timeout_peers.contains(&slot.id),
            0u8,
            ttfb,
            slot.id,
        ),
        None => (
            st.header_walk.header_timeout_peers.contains(&slot.id),
            1u8,
            0,
            slot.id,
        ),
    }
}

fn peer_answered_empty(st: &IbdWorkState, id: usize) -> bool {
    st.header_walk.emptied.contains(&id) || st.empty_header_peers.contains(&id)
}

/// A live peer when nobody's connect-time height is above the stored path.
/// Peers still on the walk come first; peers that have not yet answered empty
/// come before peers that already did so resets still rotate across every peer.
#[doc(hidden)]
pub fn pick_any_header_peer(st: &IbdWorkState, skip: Option<usize>) -> Option<usize> {
    fn rank(
        st: &IbdWorkState,
        skip: Option<usize>,
        quiet_ok: bool,
        empty_ok: bool,
    ) -> Option<usize> {
        let mut best: Option<(bool, u8, u64, usize)> = None;
        for slot in &st.slots {
            if !slot.alive || skip == Some(slot.id) {
                continue;
            }
            if !quiet_ok && st.header_walk.walk_quiet.contains(&slot.id) {
                continue;
            }
            if !empty_ok && st.empty_header_peers.contains(&slot.id) {
                continue;
            }
            let key = header_peer_rank_key(st, slot);
            // The id is in the key, so two peers never tie.
            if best.is_none_or(|cur| key.cmp(&cur).is_lt()) {
                best = Some(key);
            }
        }
        if let Some((_, _, _, id)) = best {
            return Some(id);
        }
        // The first pass refuses a quiet skip so another quiet peer can be
        // ranked. The fallback asks that skip when they are the last live peer.
        skip.filter(|&id| {
            st.slots.iter().any(|s| {
                s.alive
                    && s.id == id
                    && (quiet_ok || !st.header_walk.walk_quiet.contains(&id))
                    && (empty_ok || !st.empty_header_peers.contains(&id))
            })
        })
    }
    rank(st, skip, false, false)
        .or_else(|| rank(st, skip, false, true))
        .or_else(|| rank(st, skip, true, false))
        .or_else(|| rank(st, skip, true, true))
}

/// Lowest time-to-first-byte among peers still on the walk. A peer with no
/// body yet sorts after one who has delivered. A peer that answered empty at
/// this tip sorts after every peer that has not. `skip` is the peer whose ask
/// just expired, unless they are the only one left.
#[doc(hidden)]
pub fn pick_header_peer(st: &IbdWorkState, above: u32, skip: Option<usize>) -> Option<usize> {
    fn rank(
        st: &IbdWorkState,
        above: u32,
        skip: Option<usize>,
        accept_emptied: bool,
    ) -> Option<usize> {
        let mut best: Option<(bool, u8, u64, usize)> = None;
        for slot in &st.slots {
            if !peer_can_head(st, slot.id, above) || skip == Some(slot.id) {
                continue;
            }
            if !accept_emptied && peer_answered_empty(st, slot.id) {
                continue;
            }
            let key = header_peer_rank_key(st, slot);
            // The id is in the key, so two peers never tie.
            if best.is_none_or(|cur| key.cmp(&cur).is_lt()) {
                best = Some(key);
            }
        }
        if let Some((_, _, _, id)) = best {
            return Some(id);
        }
        skip.filter(|&id| {
            peer_can_head(st, id, above) && (accept_emptied || !peer_answered_empty(st, id))
        })
    }
    // A peer that answered empty at this tip cannot extend it. Another taller
    // peer still can. Fall back to the empty peer only when nobody else can
    // head, so a probe or a later tip can still use it.
    rank(st, above, skip, false).or_else(|| rank(st, above, skip, true))
}

#[doc(hidden)]
pub fn ensure_reserved(st: &mut IbdWorkState, above: u32, skip: Option<usize>) {
    if let Some(id) = st.header_walk.reserved {
        // An empty reply asks again before that challenge is judged. Moving
        // the reservation here would drop the header peer for an inv that
        // did not come from them.
        let unjudged_external =
            st.header_walk.challenge_open == Some(id) && st.header_walk.challenge_external;
        // A peer that answered empty at this tip cannot head it. Give the ask
        // to another taller peer that has not answered empty here.
        let tip = st.header_walk.tip_height();
        let another_can_head = st
            .slots
            .iter()
            .any(|s| s.id != id && !peer_answered_empty(st, s.id) && peer_can_head(st, s.id, tip));
        let empty_at_tip = peer_answered_empty(st, id) && another_can_head;
        if unjudged_external || (peer_can_head(st, id, above) && skip != Some(id) && !empty_at_tip)
        {
            return;
        }
        if empty_at_tip {
            st.header_walk.reserved = pick_header_peer(st, tip, skip);
            return;
        }
    }
    st.header_walk.reserved = pick_header_peer(st, above, skip);
}

/// A probe peer who is still connected and not [`walk_busy`]. A busy peer
/// is dropped unprobed, so it is picked again later.
#[doc(hidden)]
pub fn take_probe(st: &mut IbdWorkState) -> Option<usize> {
    let peer = st.header_walk.probe.take()?;
    let alive = st.slots.iter().any(|s| s.alive && s.id == peer);
    (alive && !walk_busy(&st.header_walk, peer)).then_some(peer)
}

/// A challenge peer who is still connected and not retired.
#[doc(hidden)]
pub fn take_challenge(st: &mut IbdWorkState) -> Option<usize> {
    let peer = st.header_walk.challenge.take()?;
    let usable = st
        .slots
        .iter()
        .any(|s| s.alive && s.id == peer && !st.header_walk.walk_quiet.contains(&peer));
    if usable {
        Some(peer)
    } else {
        None
    }
}

#[doc(hidden)]
pub fn ask_header_peer(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    tips: &AskTips,
) -> Result<bool, rbitcoin_net::error::NetError> {
    let tail = confirmed_chain_tail(st, hub)?;
    let locator = super::dial::ibd_header_locator(hub, &tips.refill, &tips.walk, &tail);
    if !super::dial::request_headers_from(&st.slots, peer, &mut st.header_req_seq, locator)? {
        return Ok(false);
    }
    note_lane(st, peer);
    Ok(true)
}

/// Confirmed-chain tail for `getheaders`, each hash with its height.
///
/// Rebuilt when `published_tip` height or hash changes. The work-path prefix
/// is not part of this vec.
#[doc(hidden)]
pub fn confirmed_chain_tail(
    st: &mut IbdWorkState,
    hub: &ChainHub,
) -> Result<Vec<(u32, BlockHash)>, rbitcoin_net::error::NetError> {
    let published = hub.query.published_tip();
    let height = published.map(|tip| tip.height);
    let hash = published.map(|tip| tip.hash);
    if let Some(cached) = &st.confirmed_locator_tail {
        if cached.height == height && cached.hash == hash {
            return Ok(cached.entries.clone());
        }
    }
    let read_failed =
        |e: rbitcoin_query::QueryError| rbitcoin_net::error::NetError::Consensus(e.to_string());
    let hashes = hub.query.locator_hashes().map_err(read_failed)?;
    let mut entries = Vec::with_capacity(hashes.len());
    for block in hashes {
        // A reorg since that walk took the hash off the chain. So does the
        // null hash an empty store answers with.
        let at = hub
            .query
            .height_of_hash(block.as_byte_array())
            .map_err(read_failed)?;
        if let Some(at) = at {
            entries.push((at.0, block));
        }
    }
    st.confirmed_locator_tail = Some(ConfirmedLocatorTail {
        height,
        hash,
        entries: entries.clone(),
    });
    Ok(entries)
}

#[doc(hidden)]
pub fn parent_header(st: &IbdWorkState, hub: &ChainHub, hash: BlockHash) -> Option<Header> {
    known(st, hash).header.or_else(|| hub.header_of(&hash))
}

#[doc(hidden)]
pub fn height_of(st: &IbdWorkState, hub: &ChainHub, hash: BlockHash) -> Option<u32> {
    known(st, hash).height.or_else(|| {
        st.hash_height.get(&hash).copied().or_else(|| {
            hub.query
                .height_of_hash(hash.as_byte_array())
                .ok()
                .flatten()
                .map(|h| h.0)
        })
    })
}

#[doc(hidden)]
pub fn seed_tip_times(st: &mut IbdWorkState, hub: &ChainHub, header: Header) {
    let mut times = vec![header.time];
    let mut prev_hash = header.prev_blockhash;
    for _ in 0..10 {
        let Some(prev) = parent_header(st, hub, prev_hash) else {
            break;
        };
        times.push(prev.time);
        prev_hash = prev.prev_blockhash;
    }
    times.reverse();
    st.header_walk.tip.header = Some(header);
    st.header_walk.tip.times = times;
}

#[doc(hidden)]
pub fn restore_tip_header(st: &mut IbdWorkState, hub: &ChainHub) {
    let saved = st.header_walk.checkpoints.last().cloned();
    if let Some(c) = saved {
        st.header_walk.tip.diff = c.diff;
        if let Some(header) = c.header {
            st.header_walk.tip.header = Some(header);
            st.header_walk.tip.times = c.times;
            return;
        }
        if let Some(header) = hub.header_of(&c.hash) {
            seed_tip_times(st, hub, header);
            return;
        }
    } else {
        st.header_walk.tip.diff = st.header_walk.base_diff;
        if let Some(header) = st.header_walk.base_hash.and_then(|h| hub.header_of(&h)) {
            seed_tip_times(st, hub, header);
            return;
        }
    }
    st.header_walk.tip.header = None;
    st.header_walk.tip.times.clear();
}

/// Trust-peer warning only. The node does not branch on which hash it names.
fn warn_hash_at_height(y: u32, hh: u32) -> bool {
    y == hh
}

#[doc(hidden)]
pub fn batch_context_ok(
    st: &IbdWorkState,
    hub: &ChainHub,
    headers: &[Header],
    diff: &DiffSnap,
) -> bool {
    if headers.is_empty() {
        return false;
    }
    // The header batch opts in while the mode is on. Flag-off does not write the cell.
    // The recursive call already holds the cell, so it does not opt in again.
    if hub.query.trust_peer() && !rbitcoin_query::confirm_run::confirm_waive(hub.query.as_ref()) {
        return rbitcoin_query::confirm_run::waive_batch(true, || {
            batch_context_ok(st, hub, headers, diff)
        });
    }
    let Some(mut parent) = parent_header(st, hub, headers[0].prev_blockhash) else {
        return false;
    };
    let Some(mut height) = height_of(st, hub, parent.block_hash()) else {
        return false;
    };
    let mut times = times_ending_at(st, hub, parent.block_hash());
    let mut parent_hash = parent.block_hash();
    // The min-difficulty walk-back can land on a header earlier in this
    // reply, so the snapshot advances with the batch. Every header from
    // `easy_from` through the parent is at the limit, so the walk reads each
    // stored header once per batch and not once per header.
    let mut diff = *diff;
    let limit = hub.params.pow_limit.to_compact_lossy();
    let mut easy_from = height.saturating_add(u32::from(parent.bits != limit));
    let own_guard = rbitcoin_query::confirm_run::confirm_waive(hub.query.as_ref())
        && !rbitcoin_consensus::collecting();
    let guard = own_guard.then(rbitcoin_consensus::TrustCollect::enter);
    let mut stopped: Option<(u32, [u8; 32], rbitcoin_consensus::ConsensusError)> = None;
    // Warning lines are the only reader. Default mainnet leaves trust-peer off.
    let mut seen: Vec<(u32, [u8; 32])> = if own_guard {
        Vec::with_capacity(headers.len())
    } else {
        Vec::new()
    };
    let mut accepted = true;
    for hdr in headers {
        let hash = hdr.block_hash();
        if hdr.prev_blockhash != parent_hash {
            stopped = Some((
                height.saturating_add(1),
                hash.to_byte_array(),
                rbitcoin_consensus::ConsensusError::BadPrev,
            ));
            accepted = false;
            break;
        }
        height = height.saturating_add(1);
        if own_guard {
            seen.push((height, hash.to_byte_array()));
        }
        let mtp = match rbitcoin_primitives::MedianWindow::at_least_eleven(&times) {
            Some(window) => rbitcoin_primitives::median_time_past_times(window),
            None => 0,
        };
        parent_hash = hash;
        let first = period_first(hub, height, st, &diff);
        let Some(bits) = rbitcoin_consensus::next_work_bits(
            &hub.params,
            height,
            parent.bits,
            parent.time,
            hdr.time,
            first,
            |h| {
                if h >= easy_from {
                    return Some(limit);
                }
                let bits = lookahead_bits_at(&diff, st, hub, h)?;
                if bits == limit {
                    easy_from = h;
                }
                Some(bits)
            },
        ) else {
            stopped = Some((
                height,
                hash.to_byte_array(),
                rbitcoin_consensus::ConsensusError::BadHeader("missing retarget first header"),
            ));
            accepted = false;
            break;
        };
        if let Err(e) = rbitcoin_consensus::validate_header_on_parent(
            &hub.params,
            rbitcoin_primitives::Height(height),
            hdr,
            mtp,
            parent.time,
            first,
            bits,
            hash.to_byte_array(),
        ) {
            stopped = Some((height, hash.to_byte_array(), e));
            accepted = false;
            break;
        }
        if times.len() == 11 {
            times.remove(0);
        }
        times.push(hdr.time);
        note_period_snap(&mut diff, hub, *hdr, height);
        note_full_diff_snap(&mut diff, hub, hdr, height);
        if hdr.bits != limit {
            easy_from = height.saturating_add(1);
        }
        parent = *hdr;
    }
    let warns = if own_guard {
        rbitcoin_consensus::drain_warnings()
    } else {
        Vec::new()
    };
    drop(guard);
    if own_guard {
        for (h, err) in warns {
            let hh = h.unwrap_or(height);
            let hash = seen
                .iter()
                .find(|(y, _)| warn_hash_at_height(*y, hh))
                .map(|(_, hash)| *hash)
                .unwrap_or([0; 32]);
            rbitcoin_query::confirm_run::warn_trust_block(accepted, hash, hh, &err);
        }
        if let Some((h, hash, err)) = stopped {
            rbitcoin_query::confirm_run::warn_trust_block(false, hash, h, &err);
        }
    }
    accepted
}

#[doc(hidden)]
pub fn period_first(
    hub: &ChainHub,
    height: u32,
    st: &IbdWorkState,
    diff: &DiffSnap,
) -> Option<rbitcoin_consensus::PeriodFirst> {
    let start_h = hub.params.period_first_height(height)?;
    let first = if diff.period_height == start_h {
        diff.period_header
    } else {
        None
    };
    first
        .or_else(|| header_on_store(st, hub, start_h))
        .map(|h| rbitcoin_consensus::PeriodFirst::of(&h))
}

#[doc(hidden)]
pub fn lookahead_bits_at(
    diff: &DiffSnap,
    st: &IbdWorkState,
    hub: &ChainHub,
    height: u32,
) -> Option<CompactTarget> {
    let limit = hub.params.pow_limit.to_compact_lossy();
    if let Some(bits) = diff.full_diff_bits {
        if height == diff.full_diff_height {
            return Some(bits);
        }
        // Equality already returned the sampled bits. A later height with
        // harder bits uses the limit.
        if height
            .checked_sub(diff.full_diff_height)
            .is_some_and(|gap| gap != 0)
            && bits != limit
        {
            return Some(limit);
        }
    }
    if let Some(hdr) = header_on_store(st, hub, height) {
        return Some(hdr.bits);
    }
    if hub.params.allow_min_difficulty_blocks() && diff.full_diff_bits.is_none() {
        return Some(limit);
    }
    None
}

#[doc(hidden)]
pub fn header_on_store(st: &IbdWorkState, hub: &ChainHub, height: u32) -> Option<Header> {
    if st.header_walk.tip_height() == height {
        if let Some(hdr) = st.header_walk.tip_header() {
            return Some(hdr);
        }
    }
    if st.header_walk.base_height == height {
        if let Some(hdr) = st.header_walk.base_hash.and_then(|h| hub.header_of(&h)) {
            return Some(hdr);
        }
    }
    if let Some(hdr) = st
        .height_to_hash
        .get(&height)
        .and_then(|h| hub.header_of(h))
    {
        return Some(hdr);
    }
    let hash = hub
        .query
        .header_at_height(rbitcoin_primitives::Height(height))
        .ok()
        .flatten()?
        .1
        .hash;
    hub.header_of(&BlockHash::from_byte_array(hash))
}

#[doc(hidden)]
pub fn pow_linked(headers: &[Header]) -> bool {
    let mut prev_hash = None;
    for hdr in headers {
        let Ok(hash) = hdr.validate_pow(hdr.target()) else {
            return false;
        };
        if prev_hash.is_some_and(|prev| hdr.prev_blockhash != prev) {
            return false;
        }
        prev_hash = Some(hash);
    }
    true
}

#[doc(hidden)]
pub const ADOPT_MAGIC: &[u8; 8] = b"rbtchdr1";
/// period height u32 ‖ period header 80 ‖ full-diff height u32 ‖ full-diff bits u32.
#[doc(hidden)]
pub const DIFF_SNAP_LEN: usize = 4 + 80 + 4 + 4;

/// A missing adopt file is already gone. Any other remove or read error
/// only changes the log line. Both paths resume from the store.
fn adopt_file_missing(kind: std::io::ErrorKind) -> bool {
    kind == std::io::ErrorKind::NotFound
}

#[doc(hidden)]
/// Drop `header.adopt`; the next start walks again from the confirmed tip.
pub fn forget_adopt(hub: &ChainHub) {
    let path = adopt_path(hub);
    match std::fs::remove_file(&path) {
        Ok(()) => {
            if let Some(dir) = path.parent() {
                let _ = rbitcoin_store::file::fsync_parent_dir(dir);
            }
        }
        Err(e) if adopt_file_missing(e.kind()) => {}
        Err(e) => rbitcoin_log::warn!("ibd: remove {}: {e}", path.display()),
    }
}

pub fn adopt_path(hub: &ChainHub) -> std::path::PathBuf {
    hub.query.store().path().join("header.adopt")
}

#[doc(hidden)]
pub fn write_header(buf: &mut Vec<u8>, header: Option<Header>) {
    let mut raw = [0u8; 80];
    if let Some(header) = header {
        let enc = bitcoin::consensus::serialize(&header);
        if enc.len() == raw.len() {
            raw.copy_from_slice(&enc);
        }
    }
    buf.extend_from_slice(&raw);
}

#[doc(hidden)]
pub fn read_header(raw: &[u8]) -> Option<Header> {
    if raw.iter().all(|b| *b == 0) {
        return None;
    }
    bitcoin::consensus::deserialize(raw).ok()
}

#[doc(hidden)]
pub fn write_diff(buf: &mut Vec<u8>, diff: &DiffSnap) {
    buf.extend_from_slice(&diff.period_height.to_le_bytes());
    write_header(buf, diff.period_header);
    buf.extend_from_slice(&diff.full_diff_height.to_le_bytes());
    let bits = diff.full_diff_bits.map(|b| b.to_consensus()).unwrap_or(0);
    buf.extend_from_slice(&bits.to_le_bytes());
}

fn le_u32_exact(bytes: &[u8], off: usize) -> u32 {
    let mut word = [0u8; 4];
    word.copy_from_slice(&bytes[off..off + 4]);
    u32::from_le_bytes(word)
}

#[doc(hidden)]
pub fn read_diff(bytes: &[u8]) -> Option<DiffSnap> {
    if bytes.len() < DIFF_SNAP_LEN {
        return None;
    }
    let period_height = le_u32_exact(bytes, 0);
    let period_header = read_header(&bytes[4..84]);
    let full_diff_height = le_u32_exact(bytes, 84);
    let full_bits = le_u32_exact(bytes, 88);
    let full_diff_bits = (full_bits != 0).then_some(CompactTarget::from_consensus(full_bits));
    Some(DiffSnap {
        period_header,
        period_height,
        full_diff_bits,
        full_diff_height,
    })
}

#[doc(hidden)]
pub fn base_conflicts(st: &IbdWorkState, hub: &ChainHub, walk: &HeaderWalk) -> bool {
    let Some(base) = walk.base_hash else {
        return false;
    };
    if st
        .height_to_hash
        .get(&walk.base_height)
        .is_some_and(|h| *h != base)
    {
        return true;
    }
    match hub
        .query
        .header_at_height(rbitcoin_primitives::Height(walk.base_height))
    {
        Ok(Some((_, rec))) => rec.hash != *base.as_byte_array(),
        _ => false,
    }
}

/// A confirmed rewind disconnects every height above `lca_h`. A match that
/// sits above that fork is the chain that was left. A match at or below the
/// fork can stay. Class A above the fork is not the new chain's lead.
fn settle_lead_after_confirmed_rewind(st: &mut IbdWorkState, lca_h: u32) {
    if st.header_walk.witness_height.is_some_and(|h| h > lca_h) {
        let floor = st.header_walk.base_height;
        let kept = st
            .header_walk
            .checkpoints
            .iter()
            .filter(|c| c.supplied_by.is_some() && c.height <= lca_h && c.height > floor)
            .map(|c| c.height)
            .max();
        st.header_walk.witness_height = kept;
    }
    st.header_walk.lead_class_a.retain(|&h, _| h <= lca_h);
}

/// A confirmed reorg under the walk's base drops `header.adopt`. The file must
/// not bring back a hash from the chain that was disconnected. A reorg under
/// the milestone height drops the latched hash. Putting that hash back is
/// unsafe: the walk above the fork can still be the chain that was
/// disconnected, while the base is still the confirmed block. Script checks
/// stay on until this chain records the milestone block. A reorg that stays
/// above the milestone puts that hash back after the path clear.
pub fn on_confirmed_rewind(st: &mut IbdWorkState, hub: &ChainHub, lca_h: u32) {
    let report_epoch = hub.ibd_header_epoch();
    if st.header_walk.base_hash.is_some() && lca_h < st.header_walk.base_height {
        let _ = hub.publish_ibd_header_tip(report_epoch, Vec::new());
        st.header_walk = HeaderWalk::default();
        forget_adopt(hub);
        return;
    }
    // The confirmed chain left these heights. A match above the fork belongs
    // to the chain that was disconnected, and its Class A bytes are not the
    // new chain's lead.
    settle_lead_after_confirmed_rewind(st, lca_h);
    if hub.milestone.height == 0 || !st.header_walk.origin {
        return;
    }
    if lca_h < hub.milestone.height {
        if st.header_walk.tip.milestone_hash.take().is_some() {
            rbitcoin_log::warn!(
                "ibd: headers milestone dropped lca={lca_h} milestone={} script checks stay on until this chain records that block",
                hub.milestone.height
            );
            save_adopt(st, hub);
        }
        return;
    }
    let Some(hash) = st.header_walk.milestone_hash() else {
        return;
    };
    // An empty path means the confirmed chain is the source. Inserting only
    // this hash would hide every earlier block on that chain.
    if !hub.query.has_milestone_path() {
        return;
    }
    hub.query
        .note_milestone_header(hub.milestone.height, hash.to_byte_array());
}

#[doc(hidden)]
pub fn save_adopt(st: &mut IbdWorkState, hub: &ChainHub) {
    if !st.header_walk.origin || !st.header_walk.proven {
        return;
    }
    // A walk saved while a failure is not on disk could resume onto the
    // invalid chain. No walk is the resume point until the mark is.
    if !hub.invalid_marks_on_disk() {
        forget_adopt(hub);
        st.header_walk.last_adopt_height = None;
        return;
    }
    let mut buf = Vec::new();
    buf.extend_from_slice(ADOPT_MAGIC);
    let n = st.header_walk.checkpoints.len() as u32;
    buf.extend_from_slice(&n.to_le_bytes());
    for c in st.header_walk.checkpoints() {
        buf.extend_from_slice(c.hash.as_byte_array());
        buf.extend_from_slice(&c.height.to_le_bytes());
        buf.extend_from_slice(&c.work);
        write_header(&mut buf, c.header);
        write_times(&mut buf, &c.times);
        write_diff(&mut buf, &c.diff);
    }
    let milestone = st
        .header_walk
        .tip
        .milestone_hash
        .map(|h| *h.as_byte_array())
        .unwrap_or([0u8; 32]);
    buf.extend_from_slice(&milestone);
    let base = st
        .header_walk
        .base_hash
        .map(|h| *h.as_byte_array())
        .unwrap_or([0u8; 32]);
    buf.extend_from_slice(&base);
    buf.extend_from_slice(&st.header_walk.base_height.to_le_bytes());
    buf.extend_from_slice(&st.header_walk.base_work);
    write_header(&mut buf, st.header_walk.tip.header);
    buf.extend_from_slice(&st.header_walk.tip.diff.period_height.to_le_bytes());
    write_header(&mut buf, st.header_walk.tip.diff.period_header);
    buf.extend_from_slice(&st.header_walk.tip.diff.full_diff_height.to_le_bytes());
    let full_bits = st
        .header_walk
        .tip
        .diff
        .full_diff_bits
        .map(|b| b.to_consensus())
        .unwrap_or(0);
    buf.extend_from_slice(&full_bits.to_le_bytes());
    write_diff(&mut buf, &st.header_walk.base_diff);
    let path = adopt_path(hub);
    let tmp = path.with_extension("tmp");
    if std::fs::write(&tmp, &buf).is_ok() && std::fs::rename(&tmp, &path).is_ok() {
        st.header_walk.last_adopt_height = Some(st.header_walk.tip_height());
    } else {
        // The bytes on disk are not this tip. The next proved batch retries.
        st.header_walk.last_adopt_height = None;
    }
}

/// Drop `header.adopt` once the confirmed chain itself proves the anchor.
/// Until then the file is how a restart turns the script skip back on.
pub fn retire_adopt_if_confirmed(st: &mut IbdWorkState, hub: &ChainHub) {
    if st.header_walk.adopt_retired {
        return;
    }
    let Some(anchor) = hub.milestone.anchor else {
        return;
    };
    if hub.milestone.height == 0 {
        return;
    }
    let tip_h = hub.tip_height().unwrap_or(0);
    if tip_h < hub.milestone.height {
        return;
    }
    let Ok(Some((_, rec))) = hub
        .query
        .header_at_height(rbitcoin_primitives::Height(hub.milestone.height))
    else {
        return;
    };
    if rec.hash != *anchor.hash.as_byte_array() {
        return;
    }
    let Ok(work) = hub.chain_work() else {
        return;
    };
    if work.to_be_bytes() < anchor.min_work_be {
        return;
    }
    st.header_walk.adopt_retired = true;
    // The confirmed chain already contains the anchor. Noting only that hash
    // into an empty path would hide the confirmed ancestors.
    if hub.query.has_milestone_path() {
        hub.query
            .note_milestone_header(hub.milestone.height, rec.hash);
    }
    forget_adopt(hub);
}

/// Ancestors walked to find a stored failure's height.
const FAILURE_HEIGHT_WALK: usize = 64;

/// A stored failure that a walk saved from `base_height` may build on: one
/// above that base, or one whose height is not found within a few headers
/// of the best chain. The chain at or below the base is the confirmed one.
fn failure_above(hub: &ChainHub, base_height: u32) -> bool {
    hub.invalid_blocks()
        .into_iter()
        .any(|hash| failure_height(hub, hash).is_none_or(|h| h > base_height))
}

fn failure_height(hub: &ChainHub, hash: BlockHash) -> Option<u32> {
    let path =
        super::reorg::header_hashes_to_best_ancestor_n(hub, hash, FAILURE_HEIGHT_WALK).ok()?;
    let join = super::reorg::parent_hash_of(hub, *path.first()?).ok()??;
    if !hub.is_connected(&join) {
        return None;
    }
    let join_h = hub.query.height_of_hash(&join.to_byte_array()).ok()??.0;
    Some(join_h.saturating_add(path.len() as u32))
}

/// The clock warning logs once. Both arms refuse the walk.
fn clock_warning_due(logged: bool) -> bool {
    !logged
}

/// Read `header.adopt`. A file that does not parse does not restore
/// checkpoints. Stored headers are still noted only when they link backward
/// from the milestone anchor.
pub fn restore_adopt(st: &mut IbdWorkState, hub: &ChainHub) -> bool {
    let report_epoch = hub.ibd_header_epoch();
    retire_adopt_if_confirmed(st, hub);
    let started = std::time::Instant::now();
    let path = adopt_path(hub);
    let bytes = match std::fs::read(&path) {
        Ok(b) => b,
        Err(e) if adopt_file_missing(e.kind()) => {
            renote_stored_path(st, hub);
            return false;
        }
        Err(_) => {
            rbitcoin_log::info!("ibd: headers resume failed took={:?}", started.elapsed());
            renote_stored_path(st, hub);
            return false;
        }
    };
    let took = started.elapsed();
    let Some(parsed) = parse_adopt(&bytes) else {
        rbitcoin_log::info!("ibd: headers resume failed took={took:?}");
        renote_stored_path(st, hub);
        return false;
    };
    if base_conflicts(st, hub, &parsed) {
        rbitcoin_log::info!(
            "ibd: headers resume refused height={} took={took:?}",
            parsed.base_height
        );
        renote_stored_path(st, hub);
        return false;
    }
    // A saved tip that does not reach past the confirmed chain is an old
    // unproved resume. Installing it pins the walk behind stored headers.
    let confirmed = hub.tip_height().unwrap_or(0);
    if parsed.tip.height <= confirmed {
        renote_stored_path(st, hub);
        return false;
    }
    // A saved candidate above the confirmed tip may build on a block marked
    // invalid after it was saved. The walk starts again from the tip.
    if failure_above(hub, parsed.base_height) {
        rbitcoin_log::info!(
            "ibd: headers resume refused height={}: invalid blocks are stored",
            parsed.tip.height
        );
        renote_stored_path(st, hub);
        return false;
    }
    st.header_walk = parsed;
    st.header_walk.report_epoch = Some(report_epoch);
    restore_tip_header(st, hub);
    renote_stored_path(st, hub);
    if let Some(hash) = st.header_walk.milestone_hash() {
        if hub.milestone.height > 0 {
            hub.query
                .note_milestone_header(hub.milestone.height, hash.to_byte_array());
        }
    }
    publish_work(st, hub);
    if st.header_walk.proven {
        st.header_walk.last_adopt_height = Some(st.header_walk.tip_height());
    }
    rebase_unproved_base(st, hub);
    st.header_walk.restored_unproved = !st.header_walk.proven;
    if arm_walk_bounds(st, hub) {
        st.header_walk.clock_refused = false;
    } else if clock_warning_due(st.header_walk.clock_logged) {
        st.header_walk.clock_refused = true;
        st.header_walk.clock_logged = true;
        rbitcoin_log::warn!(
            "ibd: header walk refused: clock is more than two hours behind the starting median time"
        );
    } else {
        st.header_walk.clock_refused = true;
    }
    let work = if st.header_walk.proven { "ok" } else { "below" };
    rbitcoin_log::info!(
        "ibd: headers resume height={} work={work} took={took:?}",
        st.header_walk.tip_height()
    );
    true
}

#[doc(hidden)]
pub fn parse_adopt(bytes: &[u8]) -> Option<HeaderWalk> {
    // Magic, count, and the first hash. A shorter slice never parses.
    let prefix = bytes.get(..44)?;
    if &prefix[..8] != ADOPT_MAGIC {
        return None;
    }
    let n = le_u32_exact(bytes, 8) as usize;
    const CKPT: usize = 32 + 4 + 32 + 80 + 1 + 11 * 4 + DIFF_SNAP_LEN;
    let body = 12 + n * CKPT;
    const TAIL: usize = 32 + 32 + 4 + 32 + 80 + 4 + 80 + 4 + 4 + DIFF_SNAP_LEN;
    if bytes.len() != body + TAIL {
        return None;
    }
    let mut checkpoints = Vec::with_capacity(n);
    let mut off = 12;
    for _ in 0..n {
        let mut hash = [0u8; 32];
        hash.copy_from_slice(&bytes[off..off + 32]);
        off += 32;
        let height = le_u32_exact(bytes, off);
        off += 4;
        let mut work = [0u8; 32];
        work.copy_from_slice(&bytes[off..off + 32]);
        off += 32;
        let header = read_header(&bytes[off..off + 80]);
        off += 80;
        let times = read_times(&bytes[off..off + 1 + 11 * 4])?;
        off += 1 + 11 * 4;
        let diff = read_diff(&bytes[off..off + DIFF_SNAP_LEN])?;
        off += DIFF_SNAP_LEN;
        checkpoints.push(Checkpoint {
            hash: BlockHash::from_byte_array(hash),
            height,
            height_wide: 0,
            work,
            header,
            times,
            diff,
            supplied_by: None,
        });
    }
    let mut milestone = [0u8; 32];
    milestone.copy_from_slice(&bytes[off..off + 32]);
    off += 32;
    let milestone_hash = (milestone != [0u8; 32]).then_some(BlockHash::from_byte_array(milestone));
    let mut base = [0u8; 32];
    base.copy_from_slice(&bytes[off..off + 32]);
    off += 32;
    let base_height = le_u32_exact(bytes, off);
    off += 4;
    let mut base_work = [0u8; 32];
    base_work.copy_from_slice(&bytes[off..off + 32]);
    off += 32;
    let tip_header = read_header(&bytes[off..off + 80]);
    off += 80;
    let period_height = le_u32_exact(bytes, off);
    off += 4;
    let period_header = read_header(&bytes[off..off + 80]);
    off += 80;
    let full_diff_height = le_u32_exact(bytes, off);
    off += 4;
    let full_bits = le_u32_exact(bytes, off);
    off += 4;
    let full_diff_bits = (full_bits != 0).then_some(CompactTarget::from_consensus(full_bits));
    let base_diff = read_diff(&bytes[off..off + DIFF_SNAP_LEN])?;
    let (hash, height, work) = match checkpoints.last() {
        Some(c) => (Some(c.hash), c.height, c.work),
        None => (None, 0, [0u8; 32]),
    };
    Some(HeaderWalk {
        report_epoch: None,
        checkpoints,
        base_hash: (base != [0u8; 32]).then_some(BlockHash::from_byte_array(base)),
        base_height,
        base_work,
        tip: WalkTip {
            hash,
            height,
            work: Work::from_be_bytes(work),
            header: tip_header,
            diff: DiffSnap {
                period_header,
                period_height,
                full_diff_bits,
                full_diff_height,
            },
            milestone_hash,
            ..WalkTip::default()
        },
        origin: true,
        dead_ends: HashSet::new(),
        dead_end_order: std::collections::VecDeque::new(),
        invalid_tips: HashSet::new(),
        invalid_tip_order: std::collections::VecDeque::new(),
        emptied: HashSet::new(),
        proven: false,
        last_adopt_height: None,
        off_path: std::collections::HashMap::new(),
        walk_quiet: HashSet::new(),
        refetched: false,
        header_timeout_peers: HashSet::new(),
        reserved: None,
        challenge: None,
        challenge_external: false,
        challenge_open: None,
        probe: None,
        probe_open: None,
        probe_after: None,
        witness_lead: WitnessLead::default(),
        walk: Lane::default(),
        header_misses: HashMap::new(),
        asked_tips: HashMap::new(),
        base_diff,
        challenger: None,
        adopt_retired: false,
        max_headers: None,
        clock_refused: false,
        clock_logged: false,
        length_exceeded: false,
        witness_height: None,
        lead_class_a: BTreeMap::new(),
        restored_unproved: false,
    })
}

/// A saved walk from an older binary stored the queue tail as `base_height`.
/// While this walk is still under the floor, the lead is the confirmed tip.
fn rebase_unproved_base(st: &mut IbdWorkState, hub: &ChainHub) {
    if st.header_walk.proven {
        return;
    }
    let Some(tip_h) = hub.tip_height() else {
        return;
    };
    // Above or below: an older file stored the queue tail, which is often
    // under the blocks already confirmed. The lead is this tip either way.
    if st.header_walk.base_height == tip_h {
        return;
    }
    let hash = hub.tip_hash();
    let work = hub
        .chain_work()
        .unwrap_or_else(|_| Work::from_be_bytes([0; 32]));
    st.header_walk.base_height = tip_h;
    st.header_walk.base_hash = hash;
    st.header_walk.base_work = work.to_be_bytes();
    st.header_walk.witness_height = None;
    if let Some(hdr) = hash.and_then(|h| hub.header_of(&h)) {
        note_period_snap(&mut st.header_walk.base_diff, hub, hdr, tip_h);
        note_full_diff_snap(&mut st.header_walk.base_diff, hub, &hdr, tip_h);
    }
}

/// Class A bytes still charged against the lead: only heights above the
/// current match.
fn class_a_above_match(walk: &HeaderWalk) -> u64 {
    let matched = walk.witness_height.unwrap_or(walk.base_height);
    walk.lead_class_a
        .range((
            std::ops::Bound::Excluded(matched),
            std::ops::Bound::Unbounded,
        ))
        .fold(0u64, |acc, (_, n)| acc.saturating_add(*n))
}

/// What confirm may still offer while the walk is unproved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct UnprovenOfferBounds {
    /// Highest height confirm may claim. `None` once work is proved.
    pub height_limit: Option<u32>,
    /// Class A at or below this height is the matched chain, not the lead.
    pub lead_from: u32,
    /// Class A bytes still allowed above `lead_from`. `None` once work is proved.
    pub bytes_left: Option<u64>,
}

#[doc(hidden)]
pub fn unproven_matched(st: &IbdWorkState) -> Option<u32> {
    if !st.header_walk.origin || st.header_walk.proven {
        return None;
    }
    Some(
        st.header_walk
            .witness_height
            .unwrap_or(st.header_walk.base_height),
    )
}

/// Height and byte bounds for the next confirm offer.
///
/// The height cap is always the matched height plus [`UNPROVEN_LEAD_BLOCKS`].
/// The byte remainder is the lead minus Class A above that height. The feed
/// subtracts reservations it still holds, so a rewind that drops Class A
/// installs this allowance again.
#[doc(hidden)]
pub fn unproven_offer_bounds(st: &IbdWorkState) -> UnprovenOfferBounds {
    let Some(matched) = unproven_matched(st) else {
        return UnprovenOfferBounds {
            height_limit: None,
            lead_from: 0,
            bytes_left: None,
        };
    };
    let spent = class_a_above_match(&st.header_walk);
    UnprovenOfferBounds {
        height_limit: Some(matched.saturating_add(UNPROVEN_LEAD_BLOCKS)),
        lead_from: matched,
        bytes_left: Some(UNPROVEN_LEAD_BYTES.saturating_sub(spent)),
    }
}

/// Highest height confirm may offer while the walk is unproved.
/// `None` once the walk has proved work: the lead has lifted.
#[doc(hidden)]
pub fn unproven_confirm_limit(st: &IbdWorkState) -> Option<u32> {
    unproven_matched(st).map(|matched| matched.saturating_add(UNPROVEN_LEAD_BLOCKS))
}

/// Queue one checkpoint replay when confirm is 75% through the current lead,
/// or when the next body does not fit in the byte lead.
///
/// `tip` is the confirmed height. `byte_blocked` is
/// [`super::confirm::ConfirmFeed::byte_lead_holds`]. The reply is not a walk
/// batch. A match moves the witness to the checkpoint the reply passes
/// through, and the next cap is that height plus another [`UNPROVEN_LEAD_BLOCKS`].
#[doc(hidden)]
pub fn queue_witness_extension(st: &mut IbdWorkState, tip: u32, byte_blocked: bool) {
    let Some(matched) = unproven_matched(st) else {
        st.header_walk.witness_lead = WitnessLead::default();
        return;
    };
    let cap = matched.saturating_add(UNPROVEN_LEAD_BLOCKS);
    // An ask already on the wire has to stay open. A later reply is still
    // consumed, including after the matched height moves. Peers who missed
    // the previous match can be asked for the new one.
    if st.header_walk.witness_lead.matched != Some(matched) {
        st.header_walk.witness_lead.matched = Some(matched);
        st.header_walk.witness_lead.tried.clear();
    }
    let lead = &st.header_walk.witness_lead;
    if lead.owed.is_some() || lead.open.is_some() {
        return;
    }
    let height_due =
        tip.saturating_sub(matched).saturating_mul(4) >= UNPROVEN_LEAD_BLOCKS.saturating_mul(3);
    let bytes_due = byte_blocked && tip > matched;
    if !height_due && !bytes_due {
        return;
    }
    // No full window yet, or every free peer is busy. The next poll tries again.
    // A peer whose reply missed stays in `tried` for this lead.
    let Some((target, locator)) = witness_window(st, matched, cap) else {
        return;
    };
    let tried = st.header_walk.witness_lead.tried.clone();
    let Some(peer) = witness_peer(st, target, &tried) else {
        return;
    };
    let lead = &mut st.header_walk.witness_lead;
    lead.target = target;
    lead.locator = locator;
    lead.owed = Some(peer);
}

/// Highest checkpoint a full reply can prove.
///
/// Prefer one at or below the cap whose previous checkpoint is exactly 2,000
/// headers below it. After a restart the stored headers have no checkpoint,
/// so the next one the walk adds sits above the cap. Use that checkpoint when
/// the header 2,000 below it is still inside the lead and [`height_of`] can
/// see its hash. A locator above the cap is not a window.
fn witness_window(st: &IbdWorkState, matched: u32, cap: u32) -> Option<(u32, BlockHash)> {
    aligned_witness_window(&st.header_walk, matched, cap)
        .or_else(|| replay_witness_window(st, matched, cap))
}

fn aligned_witness_window(walk: &HeaderWalk, matched: u32, cap: u32) -> Option<(u32, BlockHash)> {
    let full = rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32;
    let checkpoints = &walk.checkpoints;
    let mut best = None;
    for (i, target) in checkpoints.iter().enumerate() {
        if target.height <= matched || target.height > cap || target.supplied_by.is_none() {
            continue;
        }
        let (prev_height, prev_hash) =
            if let Some(prev) = i.checked_sub(1).and_then(|j| checkpoints.get(j)) {
                (prev.height, prev.hash)
            } else {
                let Some(hash) = walk.base_hash else {
                    continue;
                };
                (walk.base_height, hash)
            };
        if target.height.saturating_sub(prev_height) != full {
            continue;
        }
        best = Some((target.height, prev_hash));
    }
    best
}

/// Lowest checkpoint whose locator is inside the lead. The reply still has to
/// be 2,000 headers, so the locator is that far below the checkpoint even
/// when the checkpoint itself is above the cap.
fn replay_witness_window(st: &IbdWorkState, matched: u32, cap: u32) -> Option<(u32, BlockHash)> {
    let full = rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32;
    let mut best: Option<(u32, BlockHash)> = None;
    for target in &st.header_walk.checkpoints {
        if target.supplied_by.is_none() {
            continue;
        }
        let Some(locator_height) = target.height.checked_sub(full) else {
            continue;
        };
        if locator_height <= matched || locator_height > cap {
            continue;
        }
        let Some(hash) = witness_locator_hash(st, locator_height) else {
            continue;
        };
        if best.is_none_or(|(height, _)| target.height < height) {
            best = Some((target.height, hash));
        }
    }
    best
}

/// Hash at `height` that [`height_of`] can resolve. `height_to_hash` alone is
/// not enough: a reply's start height is read from `hash_height`, the walk
/// tip, a checkpoint, or the base.
fn witness_locator_hash(st: &IbdWorkState, height: u32) -> Option<BlockHash> {
    let walk = &st.header_walk;
    if walk.tip.height == height {
        if let Some(hash) = walk.tip.hash {
            return Some(hash);
        }
    }
    if let Some(checkpoint) = walk.checkpoints.iter().find(|c| c.height == height) {
        return Some(checkpoint.hash);
    }
    if walk.base_height == height {
        if let Some(hash) = walk.base_hash {
            return Some(hash);
        }
    }
    let hash = st.height_to_hash.get(&height).copied()?;
    (st.hash_height.get(&hash) == Some(&height)).then_some(hash)
}

fn witness_peer(st: &IbdWorkState, target: u32, tried: &HashSet<usize>) -> Option<usize> {
    let supplier = st
        .header_walk
        .checkpoints
        .iter()
        .rev()
        .find(|c| c.height == target)?
        .supplied_by?;
    st.slots.iter().find_map(|slot| {
        let free = slot.alive
            && slot.peer_height >= target
            && slot.net != supplier
            && !tried.contains(&slot.id)
            && !walk_busy(&st.header_walk, slot.id)
            && st.header_walk.probe != Some(slot.id)
            && st.header_walk.probe_open != Some(slot.id)
            && st
                .header_walk
                .asked_tips
                .get(&slot.id)
                .is_none_or(|queued| queued.is_empty());
        free.then_some(slot.id)
    })
}

fn take_witness(st: &mut IbdWorkState) -> Option<(usize, BlockHash)> {
    let lead = &mut st.header_walk.witness_lead;
    let peer = lead.owed.take()?;
    Some((peer, lead.locator))
}

/// The open checkpoint replay. A bad proof is left for the walk to punish.
/// Any other reply is consumed, so it cannot move the tip or the reservation.
#[doc(hidden)]
pub fn answer_witness_ask(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    headers: &[Header],
) -> bool {
    if st.header_walk.witness_lead.open != Some(peer) {
        return false;
    }
    if headers
        .iter()
        .any(|hdr| hdr.validate_pow(hdr.target()).is_err())
    {
        return false;
    }
    let _ = take_asked_tip(st, peer);
    let _ = take_lane_ask(st, peer);
    let matched = st.header_walk.witness_lead.matched;
    let locator = st.header_walk.witness_lead.locator;
    let target = st.header_walk.witness_lead.target;
    st.header_walk.witness_lead.open = None;
    let starts_at_locator = headers
        .first()
        .is_some_and(|hdr| hdr.prev_blockhash == locator);
    if starts_at_locator {
        let linked = pow_linked(headers);
        note_header_witness(st, hub, peer, HeaderAsk::InWindow, headers, linked);
    }
    let reached = st
        .header_walk
        .witness_height
        .is_some_and(|height| height >= target && matched.is_none_or(|start| height > start));
    if reached {
        st.header_walk.witness_lead.retire();
    } else {
        st.header_walk.witness_lead.tried.insert(peer);
    }
    true
}

/// Add Class A bytes for a block confirmed above the matched height.
#[doc(hidden)]
pub fn note_unproven_class_a(st: &mut IbdWorkState, height: u32, wire_bytes: u64) {
    if !st.header_walk.origin || st.header_walk.proven || wire_bytes == 0 {
        return;
    }
    let matched = st
        .header_walk
        .witness_height
        .unwrap_or(st.header_walk.base_height);
    if height > matched {
        let slot = st.header_walk.lead_class_a.entry(height).or_insert(0);
        *slot = slot.saturating_add(wire_bytes);
    }
}

/// A full batch we asked for, checked against checkpoints another peer supplied.
/// A match moves the height confirm may follow.
///
/// `linked` is the caller's single [`pow_linked`] result. The batch is hashed
/// only when a checkpoint was supplied by a different address. A proved walk
/// ignores the match.
#[doc(hidden)]
pub fn note_header_witness(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    ask: HeaderAsk,
    headers: &[Header],
    linked: bool,
) {
    if st.header_walk.proven {
        return;
    }
    if !st.header_walk.origin
        || !matches!(ask, HeaderAsk::InWindow | HeaderAsk::Late)
        || headers.len() < rbitcoin_net::codec::MAX_HEADERS_RESULTS
        || !linked
    {
        return;
    }
    let Some(mine) = peer_net(st, peer) else {
        return;
    };
    if !st
        .header_walk
        .checkpoints
        .iter()
        .any(|c| c.supplied_by.is_some_and(|supplier| supplier != mine))
    {
        return;
    }
    let prev = headers[0].prev_blockhash;
    let Some(start) = height_of(st, hub, prev) else {
        return;
    };
    let PathAgree::Checkpoint(height) = path_agree(st, start, headers, true) else {
        return;
    };
    let other = st
        .header_walk
        .checkpoints
        .iter()
        .rev()
        .find(|c| c.height == height)
        .is_some_and(|c| c.supplied_by.is_some_and(|supplier| supplier != mine));
    if !other {
        return;
    }
    let next = st.header_walk.witness_height.unwrap_or(0).max(height);
    st.header_walk.witness_height = Some(next);
    st.header_walk.lead_class_a.retain(|&h, _| h > next);
}

/// Rewind depth for this walk. [`super::reorg::REWIND_MAX_DEPTH`] stays 1,024.
/// The wide cap follows the confirmed tip. `publish_work` can mark the new
/// headers proved while that tip is still under the floor.
#[doc(hidden)]
pub fn rewind_depth_cap(st: &IbdWorkState, hub: &ChainHub) -> u32 {
    rewind_depth_cap_of(st.header_walk.origin, st.header_walk.proven, hub)
}

/// [`rewind_depth_cap`] from the walk's `origin` and `proven`, so the
/// chain-work read can run after the caller drops `shared`.
#[doc(hidden)]
pub fn rewind_depth_cap_of(origin: bool, proven: bool, hub: &ChainHub) -> u32 {
    if origin && leaving_unproved_lead(proven, hub) {
        UNPROVEN_LEAD_BLOCKS
    } else {
        super::reorg::REWIND_MAX_DEPTH
    }
}

/// True while a rewind would leave the unproved lead. The confirmed chain's
/// own work decides, including when a refused clock has cleared `proven`.
/// If that work cannot be read, an unproved walk stays wide.
fn leaving_unproved_lead(proven: bool, hub: &ChainHub) -> bool {
    match hub.chain_work() {
        Ok(work) => below_floor(hub, &work.to_be_bytes()),
        Err(_) => unproved_when_work_unreadable(proven),
    }
}

/// Chain work could not be read. An unproved walk stays on the wide cap.
fn unproved_when_work_unreadable(proven: bool) -> bool {
    !proven
}

#[doc(hidden)]
pub const TIMES_SLOTS: usize = 11;

#[doc(hidden)]
pub fn write_times(buf: &mut Vec<u8>, times: &[u32]) {
    let n = times.len().min(TIMES_SLOTS);
    let start = times.len().saturating_sub(TIMES_SLOTS);
    buf.push(n as u8);
    for i in 0..TIMES_SLOTS {
        let t = times.get(start + i).copied().unwrap_or(0);
        buf.extend_from_slice(&t.to_le_bytes());
    }
}

#[doc(hidden)]
pub fn read_times(bytes: &[u8]) -> Option<Vec<u32>> {
    if bytes.len() < 1 + TIMES_SLOTS * 4 {
        return None;
    }
    let n = bytes[0] as usize;
    if n > TIMES_SLOTS {
        return None;
    }
    let mut times = Vec::with_capacity(n);
    for row in bytes[1..1 + n * 4].as_chunks::<4>().0 {
        times.push(u32::from_le_bytes(*row));
    }
    Some(times)
}

/// Below the work floor, more than this many stored headers that are
/// not on the download path disconnects the peer.
#[doc(hidden)]
pub const OFF_PATH_HEADER_BUDGET: u32 = 4_000;

/// Count one stored header that is not on the download path. True when the
/// peer is over the budget and still below the work floor.
pub fn note_off_path(st: &mut IbdWorkState, hub: &ChainHub, peer: usize, hash: BlockHash) -> bool {
    if work_floor(hub).is_none() {
        return false;
    }
    if st.header_walk.proven && !below_floor(hub, &st.header_walk.tip_work()) {
        return false;
    }
    let seen = st.header_walk.off_path.entry(peer).or_default();
    if seen.len() > OFF_PATH_HEADER_BUDGET as usize {
        return true;
    }
    if !seen.insert(hash) {
        return false;
    }
    seen.len() > OFF_PATH_HEADER_BUDGET as usize
}

/// Note stored work-path headers on the milestone map only when they link
/// backward from the milestone anchor or a walk checkpoint at or below it.
pub fn renote_stored_path(st: &IbdWorkState, hub: &ChainHub) {
    let Some(anchor) = hub.milestone.anchor else {
        return;
    };
    if hub.milestone.height == 0 {
        return;
    }
    if st
        .header_walk
        .milestone_hash()
        .is_some_and(|m| m != anchor.hash)
    {
        return;
    }
    let anchor_start = (st.height_to_hash.get(&hub.milestone.height) == Some(&anchor.hash)
        && hub.header_of(&anchor.hash).is_some())
    .then_some((hub.milestone.height, anchor.hash));
    let start = anchor_start.or_else(|| {
        st.header_walk
            .checkpoints
            .iter()
            .rev()
            .find(|c| {
                c.height <= hub.milestone.height
                    && st.height_to_hash.get(&c.height) == Some(&c.hash)
                    && hub.header_of(&c.hash).is_some()
            })
            .map(|c| (c.height, c.hash))
    });
    if let Some((h, hash)) = start {
        note_proven_ancestors(st, hub, h, hash);
    }
}

fn note_proven_ancestors(st: &IbdWorkState, hub: &ChainHub, start_h: u32, start_hash: BlockHash) {
    let Some(anchor) = hub.milestone.anchor else {
        return;
    };
    if hub.milestone.height == 0 || start_h > hub.milestone.height {
        return;
    }
    if st
        .header_walk
        .milestone_hash()
        .is_some_and(|m| m != anchor.hash)
    {
        return;
    }
    let tip_h = hub.tip_height().unwrap_or(0);
    let (mut h, mut cur) = (start_h, start_hash);
    let mut proven = Vec::new();
    while h > tip_h {
        if st.height_to_hash.get(&h) != Some(&cur) {
            break;
        }
        if h < hub.milestone.height && hub.query.milestone_header_at(h) == Some(cur.to_byte_array())
        {
            break;
        }
        proven.push((h, cur.to_byte_array()));
        let Some(prev) = st
            .path_prev
            .get(&cur)
            .copied()
            .or_else(|| hub.header_of(&cur).map(|hdr| hdr.prev_blockhash))
        else {
            break;
        };
        h -= 1;
        cur = prev;
    }
    // Note ascending so `MilestonePath::note_below` reallocates at most once.
    for (h, hash) in proven.into_iter().rev() {
        hub.query.note_milestone_header(h, hash);
    }
}

/// Record milestone-path entries only for headers proved by a backward link
/// from a walk checkpoint or the milestone anchor itself.
pub(super) fn note_proven_milestone_headers(st: &IbdWorkState, hub: &ChainHub, stored: &[Header]) {
    let Some(anchor) = hub.milestone.anchor else {
        return;
    };
    for hdr in stored.iter().rev() {
        let hash = hdr.block_hash();
        let Some(&h) = st.hash_height.get(&hash) else {
            continue;
        };
        if h > hub.milestone.height {
            continue;
        }
        let is_anchor = h == hub.milestone.height && hash == anchor.hash;
        let is_checkpoint = st
            .header_walk
            .checkpoints
            .iter()
            .any(|c| c.height == h && c.hash == hash);
        if is_anchor || is_checkpoint {
            note_proven_ancestors(st, hub, h, hash);
            return;
        }
    }
}
