//! Peer / body event drain and apply (IBD main loop).

use super::assign::clear_hash_inflight;
use super::assign_plan::{
    remove_from_ordered, should_enqueue_header, want_headers_beyond_soft_cap,
};
use super::dial::{
    disconnect_peer, note_dead_without_block_bytes, note_misbehavior_dead, release_peer_block_work,
};
use super::exit::{
    header_lag_behind_peers, should_advance_locator_after_known_batch,
    should_log_empty_headers_lag, should_rerequest_headers_on_empty_lag,
    should_reseed_work_path_on_empty_lag,
};
use super::peer_io::{note_block_progress, note_block_rx, PeerCmd, PeerEvent};
use super::state::{HeaderCmd, HeaderCmdTx, IbdWorkState};
use super::status::LoopStats;
use super::{CONTIG_DENSIFY_AHEAD, MAX_ORDERED_HEADERS, MAX_PEER_POOL, ORDERED_HEADERS_SOFT_CAP};
use bitcoin::hashes::Hash;
use bitcoin::BlockHash;
use rbitcoin_log::{info, trace, warn};
use rbitcoin_net::chain::ChainHub;
use rbitcoin_net::codec::MAX_HEADERS_RESULTS;
use rbitcoin_net::error::NetError;
use rbitcoin_net::seeds::AddrMan;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// Persist the headers classification kept. A short acceptance is the prefix
/// binary search, so the locked commit does not call the store again.
pub fn prepare_header_store(
    hub: &ChainHub,
    headers: &[bitcoin::block::Header],
) -> Vec<rbitcoin_primitives::Fk> {
    let fks = hub.ensure_headers_batch(headers).unwrap_or_default();
    if fks.len() == headers.len() {
        return fks;
    }
    let accepted = ensure_accepted_prefix(hub, headers);
    accepted.into_iter().map(|(_, fk)| fk).collect()
}

/// Immediately stop getdata and disconnect every peer (SIGINT / IBD exit).
pub fn disconnect_all_peers(st: &mut IbdWorkState) {
    let n = st.slots.len();
    if n == 0 {
        return;
    }
    for s in &st.slots {
        let _ = s.cmd_tx.send(PeerCmd::Shutdown);
        s.task.abort();
    }
    st.inflight.clear();
    for s in &mut st.slots {
        s.track_clear();
        s.alive = false;
    }
    st.slots.clear();
    info!("ibd: disconnected {n} peer(s)");
}

/// Header/control events per turn (anti-livelock under multi-peer header spam).
const CTRL_DRAIN_EVENT_BUDGET: u64 = 512;
const CTRL_DRAIN_TIME_BUDGET: Duration = Duration::from_millis(5);
/// Events that may wait on the peer queue for the header thread. Past this,
/// one is taken without room and a headers batch may be dropped, so a header
/// flood does not pile up behind a slow store write. Replies to our own asks
/// stay well under it: at most two per peer.
pub const CTRL_WAITING_MAX: usize = 512;
/// Body path (framed/decoded blocks): process as much as possible so delivered
/// bytes are not stranded behind headers. Soft wall so cancel/assign still run.
const BODY_DRAIN_TIME_BUDGET: Duration = Duration::from_millis(40);

/// Another header still fits on the ordered path, including past the soft cap
/// when the body window needs headroom.
#[doc(hidden)]
pub fn ordered_live_has_header_room(live: usize, need_ready_headroom: bool) -> bool {
    live < MAX_ORDERED_HEADERS && (live < ORDERED_HEADERS_SOFT_CAP || need_ready_headroom)
}

/// The next header or control event, once the header thread has room for it.
/// Until then the event stays on the peer queue. The permit keeps that room
/// from the other senders: drop it under the state lock, just before
/// [`apply_peer_event`]. `None` for the permit when the header thread is gone,
/// or when it is full and more than [`CTRL_WAITING_MAX`] events wait.
///
/// The count is read once. The main loop drops this wait every turn tick, and
/// its drain applies the same bound, so a burst can pass it for one tick.
pub async fn next_ctrl_event<'a>(
    header_cmd: &'a HeaderCmdTx,
    ctrl_rx: &mut mpsc::UnboundedReceiver<PeerEvent>,
) -> (Option<PeerEvent>, Option<mpsc::Permit<'a, HeaderCmd>>) {
    let room = if ctrl_rx.len() > CTRL_WAITING_MAX {
        header_cmd.try_reserve().ok()
    } else {
        header_cmd.reserve().await.ok()
    };
    (ctrl_rx.recv().await, room)
}

// Perf meter only. `drain_events` is not a session result; the drain returns `Ok(true)` either way.
fn count_drain_event(events: &mut u64) {
    *events += 1;
}

#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
/// Non-blocking drain of archive results + peer events.
///
/// **Priority:** body (`BlockFramed`/…) → headers.
/// Delivered block bytes must not wait on header floods (single-FIFO waste).
/// Headers remain budgeted so apply cannot livelock.
///
/// Sole Class A path is body queue → confirm.
pub fn drain_ready_peer_and_body_events(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    body_rx: &mut mpsc::UnboundedReceiver<PeerEvent>,
    ctrl_rx: &mut mpsc::UnboundedReceiver<PeerEvent>,
    archive_write_next: &AtomicU32,
    loop_stats: &LoopStats,
    peer_book: &mut AddrMan,
    local_addr: SocketAddr,
    confirm_feed: Option<&super::confirm::ConfirmFeed>,
) -> Result<bool, NetError> {
    let t0 = Instant::now();
    let mut events = 0u64;

    let body_t0 = Instant::now();
    loop {
        if body_t0.elapsed() >= BODY_DRAIN_TIME_BUDGET {
            break;
        }
        match body_rx.try_recv() {
            Ok(ev) => {
                count_drain_event(&mut events);
                apply_peer_event(
                    st,
                    hub,
                    ev,
                    archive_write_next,
                    peer_book,
                    local_addr,
                    confirm_feed,
                );
            }
            Err(_) => break,
        }
    }

    let ctrl_t0 = Instant::now();
    let mut ctrl_n = 0u64;
    while ctrl_n < CTRL_DRAIN_EVENT_BUDGET && ctrl_t0.elapsed() < CTRL_DRAIN_TIME_BUDGET {
        let full = st.header_cmd.as_ref().is_some_and(|tx| tx.capacity() == 0);
        if full && ctrl_rx.len() <= CTRL_WAITING_MAX {
            break;
        }
        match ctrl_rx.try_recv() {
            Ok(ev) => {
                count_drain_event(&mut events);
                ctrl_n += 1;
                apply_peer_event(
                    st,
                    hub,
                    ev,
                    archive_write_next,
                    peer_book,
                    local_addr,
                    confirm_feed,
                );
            }
            Err(_) => break,
        }
    }

    loop_stats
        .drain_ns
        .fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
    loop_stats.drain_events.fetch_add(events, Ordering::Relaxed);
    Ok(true)
}

#[doc(hidden)]
pub fn note_header_path(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    hash: BlockHash,
    height: u32,
    prev: BlockHash,
) {
    // An abandoned header can be announced again by the peer we keep. Its
    // reply still gets written, but it must not take the path slot at this
    // height back: a stored reply that continues the cut-back walk tip would
    // otherwise queue the same body and start the loop over (#1811).
    if st.unservable.contains(&hash) {
        return;
    }
    let tip = hub.tip_height().zip(hub.tip_hash());
    if st.try_set_path_slot(hash, height, prev, tip) {
        st.max_peer_height = st.max_peer_height.max(height);
        st.max_ordered_height = st.max_ordered_height.max(height);
        return;
    }
    if let Some(&cur) = st.height_to_hash.get(&height) {
        if cur != hash {
            st.reorg.register_explore(std::iter::once(hash), Some(hash));
        }
    }
}

fn try_enqueue_ordered_header(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    hash: BlockHash,
    prev: BlockHash,
) -> bool {
    if hub.has_block(&hash) {
        st.known_headers.insert(hash);
        return false;
    }
    if st.body.is_rejected(&hash)
        || st.reorg.invalid.contains(hash.to_byte_array())
        || st.unservable.contains(&hash)
    {
        return false;
    }
    let prev_ok = st.known_headers.contains(&prev)
        || hub.has_block(&prev)
        || prev.to_byte_array() == [0u8; 32]
        || hub.tip_hash() == Some(prev);
    if !prev_ok && hub.tip_height().is_some() && !st.known_headers.is_empty() {
        return false;
    }
    st.known_headers.insert(hash);
    let Some(ht) = st.hash_height.get(&hash).copied() else {
        return false;
    };
    if !st.is_on_path(&hash, ht) || st.ordered.len() >= MAX_ORDERED_HEADERS {
        return false;
    }
    if super::path::next_path_height(st, hub).is_some_and(|next| ht > next) {
        return false;
    }
    // The queue is a window over headers already written. Stop at the soft cap.
    if st.header_walk.has_checkpoints() && st.ordered.len() >= ORDERED_HEADERS_SOFT_CAP {
        return false;
    }
    if !should_enqueue_header(
        st.ordered_set.contains(&hash),
        st.inflight.contains_key(&hash),
        st.body.is_pending(&hash),
        st.body.is_rejected(&hash),
        hub.has_block(&hash),
        Some(ht),
        hub.tip_height(),
    ) {
        return false;
    }
    if st.ordered_set.insert(hash) {
        st.ordered.push_back(hash);
        return true;
    }
    false
}

/// After the full batch fails, probe one header before searching.
///
/// A rejected first header means no longer prefix can be stored.
#[doc(hidden)]
pub fn accepted_prefix_after_failure<T>(
    len: usize,
    mut probe: impl FnMut(usize) -> Result<Vec<T>, NetError>,
) -> (usize, Vec<T>) {
    let Ok(mut lo_fks) = probe(1) else {
        return (0, Vec::new());
    };
    let mut lo = 1usize;
    let mut hi = len;
    for _ in 0..len {
        let width = hi - lo;
        if width <= 1 {
            break;
        }
        let mid = lo + width / 2;
        match probe(mid) {
            Ok(fks) => {
                lo = mid;
                lo_fks = fks;
            }
            Err(_) => hi = mid,
        }
    }
    (lo, lo_fks)
}

/// Longest prefix [`ChainHub::ensure_headers_batch`] accepts.
///
/// A rejected tail is not stored and must not update path or explore state.
/// The success path is one batch. A failing batch probes the first header
/// and stops when that header is rejected. Otherwise the rest of the prefix
/// is binary-searched.
fn ensure_accepted_prefix(
    hub: &ChainHub,
    headers: &[bitcoin::block::Header],
) -> Vec<(bitcoin::block::Header, rbitcoin_primitives::Fk)> {
    if headers.is_empty() || headers.len() == 1 {
        return Vec::new();
    }
    let (lo, lo_fks) = accepted_prefix_after_failure(headers.len(), |mid| {
        hub.ensure_headers_batch(&headers[..mid])
    });
    headers[..lo].iter().copied().zip(lo_fks).collect()
}

/// `fks` comes from [`prepare_header_store`] after classification.
#[doc(hidden)]
pub fn accepted_headers(
    headers: &[bitcoin::block::Header],
    fks: &[rbitcoin_primitives::Fk],
) -> Vec<(bitcoin::block::Header, rbitcoin_primitives::Fk)> {
    let n = fks.len().min(headers.len());
    headers
        .iter()
        .copied()
        .zip(fks.iter().copied())
        .take(n)
        .collect()
}

#[doc(hidden)]
pub fn on_headers_batch(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    headers: Vec<bitcoin::block::Header>,
    fks: &[rbitcoin_primitives::Fk],
) -> usize {
    // A block in this batch can fail while its headers are written outside
    // the lock. The retire already dropped that path.
    if super::header_walk::refuse_invalid_batch(st, peer, &headers) {
        return 0;
    }
    // Below the confirmed tip these take no path slot, but they were asked for.
    let refetched = super::header_walk::between_checkpoints(st, &headers);
    let accepted = accepted_headers(&headers, fks);
    let mut added = 0usize;
    let mut batch_prev: Option<(BlockHash, u32)> = None;
    let mut stored = Vec::with_capacity(accepted.len());
    for (i, (hdr, fk)) in accepted.into_iter().enumerate() {
        let hash = hdr.block_hash();
        let prev = hdr.prev_blockhash;
        st.header_fks.insert(hash, fk);
        let height = parent_height(&st.hash_height, hub, prev).or_else(|| {
            batch_prev.and_then(|(ph, pht)| (ph == prev).then_some(pht.saturating_add(1)))
        });
        if let Some(h) = height {
            note_header_path(st, hub, hash, h, prev);
            if i >= refetched
                && !st.is_on_path(&hash, h)
                && super::header_walk::note_off_path(st, hub, peer, hash)
            {
                disconnect_peer(st, peer);
            }
            batch_prev = Some((hash, h));
        }
        if try_enqueue_ordered_header(st, hub, hash, prev) {
            added += 1;
        }
        stored.push(hdr);
    }
    // Another chain can hold the path over these, up from the confirmed tip,
    // and then no slot names them to the rewind.
    if let Some(last) = stored.last().filter(|_| st.header_walk.refetched) {
        let last = last.block_hash();
        st.reorg.register_explore(std::iter::empty(), Some(last));
    }
    super::header_walk::note_stored_candidate(st, hub, peer, &stored, headers.len());
    super::header_walk::note_proven_milestone_headers(st, hub, &stored);
    added
}

#[doc(hidden)]
pub fn on_empty_headers(st: &mut IbdWorkState, hub: &ChainHub, peer: usize) -> bool {
    st.empty_header_streak = st.empty_header_streak.saturating_add(1);
    if st.slots.iter().any(|s| s.alive && s.id == peer) {
        st.empty_header_peers.insert(peer);
    }
    let tip_h = hub.tip_height().unwrap_or(0);
    let lag = header_lag_behind_peers(st, tip_h);
    let path_idle = st.ordered.is_empty() && st.inflight.is_empty();
    let confirmed = super::exit::empty_headers_peers_confirmed(st, tip_h);
    if confirmed && st.empty_header_streak >= 2 && path_idle {
        st.headers_done = true;
    } else if lag > 2 {
        if should_log_empty_headers_lag(st.empty_header_streak) {
            let known = st
                .max_ready_height
                .max(st.hash_height.values().copied().max().unwrap_or(0));
            if st.ordered_set.is_empty() {
                warn!(
                    "ibd: empty headers but lag={lag} behind max_peer_height={} (known≈{known}, tip={tip_h}) — keep header sync",
                    st.max_peer_height,
                );
            } else {
                trace!(Ibd,
                    "empty headers but lag={lag} behind max_peer_height={} (known≈{known}, tip={tip_h}) — keep header sync",
                    st.max_peer_height,
                );
            }
        }
        st.headers_done = false;
        if should_rerequest_headers_on_empty_lag(st.empty_header_streak) {
            if should_reseed_work_path_on_empty_lag(
                st.empty_header_streak,
                st.ordered_set.is_empty(),
            ) {
                return true;
            }
            let _ = super::header_walk::send_getheaders(st, hub);
        }
    } else if st.empty_header_streak < 8 && st.ordered_set.len() < ORDERED_HEADERS_SOFT_CAP {
        let _ = super::header_walk::send_getheaders(st, hub);
    } else if confirmed && st.empty_header_streak >= 8 && lag <= 2 {
        st.headers_done = true;
    }
    false
}

#[doc(hidden)]
pub fn on_known_headers_batch(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    _peer: usize,
    batch_len: usize,
) {
    let live = st.ordered_set.len();
    let need_ready_headroom = want_headers_beyond_soft_cap(
        live,
        st.body.known_len(),
        st.max_ordered_height.saturating_sub(st.max_ready_height),
        4096,
    );
    let lag = header_lag_behind_peers(st, hub.tip_height().unwrap_or(0));
    if ordered_live_has_header_room(live, need_ready_headroom)
        && should_advance_locator_after_known_batch(
            live,
            lag,
            batch_len >= MAX_HEADERS_RESULTS,
            need_ready_headroom,
        )
    {
        let _ = super::header_walk::send_getheaders(st, hub);
    }
}

pub fn apply_peer_event(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    ev: PeerEvent,
    archive_write_next: &AtomicU32,
    peer_book: &mut AddrMan,
    local_addr: SocketAddr,
    confirm_feed: Option<&super::confirm::ConfirmFeed>,
) {
    match ev {
        PeerEvent::Headers { peer, headers } => apply_headers_event(st, hub, peer, headers),
        PeerEvent::BlockFramed {
            peer,
            hash,
            payload,
        } => apply_block_framed(
            st,
            hub,
            archive_write_next,
            confirm_feed,
            FramedBody {
                peer,
                hash,
                payload,
            },
        ),
        PeerEvent::BlockDecodeFailed { peer, hash } => apply_block_decode_failed(st, peer, hash),
        PeerEvent::NotFound { peer, hashes } => apply_notfound(st, peer, hashes),
        PeerEvent::BlocksInv { peer, hashes } => {
            if !hashes.is_empty() {
                // Only a block this node has not seen can put the peer back
                // on the walk: its connect-time height never moves, so a
                // re-armed peer holds IBD open until it is asked again.
                let unseen = hashes.iter().any(|h| {
                    !st.hash_height.contains_key(h)
                        && hub
                            .query
                            .published_height_of_hash(&h.to_byte_array())
                            .is_none()
                });
                note_announcement(st, peer, hashes.iter().copied());
                // The peer's chain no longer ends below a path block it
                // announces, or below a block this node has not seen. Only
                // one inv with an unseen block becomes the walk's challenge,
                // so each such inv reopens the end.
                let on_path = (!unseen)
                    .then(|| {
                        hashes
                            .iter()
                            .filter_map(|h| {
                                let height = *st.hash_height.get(h)?;
                                (st.height_to_hash.get(&height) == Some(h)).then_some(height)
                            })
                            .max()
                    })
                    .flatten();
                if unseen || on_path.is_some() {
                    if let Some(s) = st.slots.iter_mut().find(|s| s.id == peer) {
                        s.chain.note_announced_at(on_path);
                    }
                }
                if unseen {
                    super::header_walk::note_block_inv(st, peer);
                }
            }
        }
        PeerEvent::Addrs {
            peer,
            from,
            rpc_id,
            mut addrs,
        } => {
            // The sender's netgroup bounds what it may replace. The event
            // names the sender: its reader runs as soon as the handshake ends,
            // before the loop gives it a slot.
            let allow = take_addr_tokens(st, peer, rpc_id, addrs.len());
            addrs.truncate(allow);
            if let Some(peers) = st.perms.as_ref() {
                addrs.retain(|(_, addr)| !peers.is_own_address(*addr));
            }
            learn_peer_addrs(
                st.pinned_only,
                peer_book,
                &addrs,
                local_addr,
                from,
                peer,
                hub.clock.now_secs(),
            );
        }
        PeerEvent::Dead { peer, reason } => {
            // Core `FinalizeNode` refreshes an outbound full-relay row's
            // time after the peer is gone. The catch-up slot ending is that
            // point; the dial success only set the flags.
            if let Some(s) = st.slots.iter().find(|s| s.id == peer) {
                if matches!(
                    s.conn_type,
                    rbitcoin_net::peers::PeerConnType::OutboundFullRelay
                        | rbitcoin_net::peers::PeerConnType::Manual
                ) {
                    let net = s.net;
                    peer_book.note_disconnected_addr(
                        net,
                        hub.clock.now_secs().min(u64::from(u32::MAX)) as u32,
                    );
                }
            }
            apply_peer_dead(st, peer_book, peer, reason)
        }
    }
}

pub fn apply_headers_event(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    headers: Vec<bitcoin::block::Header>,
) {
    if st.header_cmd.is_some() {
        super::state::enqueue_header_cmd(st, super::state::HeaderCmd::Batch { peer, headers });
        return;
    }
    let owned = std::mem::replace(st, IbdWorkState::new(Vec::new(), None, None));
    let shared = std::sync::Mutex::new(owned);
    run_header_batch(&shared, hub, peer, headers);
    *st = shared.into_inner().unwrap_or_else(|err| err.into_inner());
}

#[doc(hidden)]
pub enum HeaderPlan {
    Done,
    Resume,
    Store {
        headers: Vec<bitcoin::block::Header>,
        known: Vec<rbitcoin_primitives::Fk>,
        inflight: super::header_walk::InFlight,
    },
}

#[doc(hidden)]
pub struct BatchMark {
    pub tip_before: Option<BlockHash>,
    pub work_before: [u8; 32],
    pub queued_before: usize,
    pub challenger_work_before: Option<bitcoin::Work>,
    pub outer_len: usize,
}

#[doc(hidden)]
pub fn finish_mark(st: &mut IbdWorkState, hub: &ChainHub, peer: usize, mark: &BatchMark) {
    if mark.outer_len > 0 {
        super::header_walk::settle_walk_peer(
            st,
            hub,
            peer,
            mark.tip_before,
            mark.queued_before,
            mark.challenger_work_before,
            mark.outer_len,
        );
    }
    super::header_walk::note_reservation(st, hub, peer, mark.tip_before, mark.work_before);
}

/// Classify under the lock, persist only the new suffix outside it, then
/// commit the in-memory path. This is the only header-batch apply.
pub fn run_header_batch(
    shared: &std::sync::Mutex<IbdWorkState>,
    hub: &ChainHub,
    peer: usize,
    headers: Vec<bitcoin::block::Header>,
) {
    let (mark, plan) = {
        let mut st = shared.lock().unwrap_or_else(|err| err.into_inner());
        plan_header_batch(&mut st, hub, peer, headers)
    };
    match plan {
        HeaderPlan::Done => {}
        HeaderPlan::Resume => {
            let exclude: Vec<[u8; 32]> = {
                let st = shared.lock().unwrap_or_else(|err| err.into_inner());
                super::path::resume_exclude(&st)
            };
            let path = super::path::load_resume_entries(hub, &exclude);
            {
                let mut st = shared.lock().unwrap_or_else(|err| err.into_inner());
                super::path::stage_resumed_path(&mut st, hub, &path);
            }
            if let Err(e) = super::reorg::rewind_off_coord_lock(shared, hub) {
                rbitcoin_log::warn!("ibd: header-thread rewind failed: {e}");
            }
            let mut st = shared.lock().unwrap_or_else(|err| err.into_inner());
            let _ = super::header_walk::send_getheaders(&mut st, hub);
            finish_mark(&mut st, hub, peer, &mark);
        }
        HeaderPlan::Store {
            headers,
            known,
            mut inflight,
        } => {
            let fks = fks_for_kept(&known, hub, &headers[known.len()..]);
            let n = fks.len().min(headers.len());
            let ask = {
                let mut st = shared.lock().unwrap_or_else(|err| err.into_inner());
                let added = on_headers_batch(&mut st, hub, peer, headers, &fks);
                let ask = complete_stored_headers(&mut st, hub, &mut inflight, added, n);
                finish_mark(&mut st, hub, peer, &mark);
                ask
            };
            let _ = super::reorg::rewind_off_coord_lock(shared, hub);
            if ask {
                let mut st = shared.lock().unwrap_or_else(|err| err.into_inner());
                let _ = super::header_walk::send_getheaders(&mut st, hub);
            }
        }
    }
}

/// Fks for a kept batch. Headers already in the work map are not written again.
#[doc(hidden)]
pub fn fks_for_kept(
    known: &[rbitcoin_primitives::Fk],
    hub: &ChainHub,
    rest: &[bitcoin::block::Header],
) -> Vec<rbitcoin_primitives::Fk> {
    if rest.is_empty() {
        return known.to_vec();
    }
    let mut fks = known.to_vec();
    fks.extend(prepare_header_store(hub, rest));
    fks
}

#[doc(hidden)]
pub fn plan_header_batch(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    headers: Vec<bitcoin::block::Header>,
) -> (BatchMark, HeaderPlan) {
    let mark = BatchMark {
        tip_before: super::header_walk::candidate_tip(st),
        work_before: super::header_walk::candidate_work(st),
        queued_before: st.ordered.len(),
        challenger_work_before: st.header_walk.challenger.as_ref().map(|ch| ch.tip.work),
        outer_len: headers.len(),
    };
    if super::header_walk::answer_witness_ask(st, hub, peer, &headers)
        || answer_probe(st, hub, peer, &headers)
    {
        return (mark, HeaderPlan::Done);
    }
    if mark.outer_len == 0 {
        let Some(plan) = plan_empty_header_reply(st, hub, peer, &mark) else {
            return (mark, HeaderPlan::Done);
        };
        if matches!(plan, HeaderPlan::Done) {
            finish_mark(st, hub, peer, &mark);
        }
        return (mark, plan);
    }
    note_announcement(st, peer, headers.iter().map(|h| h.block_hash()));
    note_peer_headers(st, hub, peer, &headers);
    let clock_refused = st.header_walk.clock_refused;
    // Failed proof disconnects in `plan_header_reply`. This mark is the
    // low-work miss, so a proof failure must not take it. Non-contiguous
    // batches are dropped in `plan_header_reply` without storing.
    let bad_pow = headers
        .iter()
        .any(|hdr| hdr.validate_pow(hdr.target()).is_err());
    let plan = plan_header_reply(st, hub, peer, headers);
    if matches!(plan, HeaderPlan::Done) && !clock_refused && !bad_pow {
        finish_mark(st, hub, peer, &mark);
    }
    (mark, plan)
}

/// Match an empty `headers` message against the oldest queued ask for `peer`.
/// Returns `None` when the message is unsolicited, answers a probe/witness ask,
/// or answers an ask for an older walk tip — skipping retirement and
/// `finish_mark`.
fn plan_empty_header_reply(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    mark: &BatchMark,
) -> Option<HeaderPlan> {
    if st.header_walk.clock_refused {
        let _ = super::header_walk::take_asked_tip(st, peer);
        let _ = super::header_walk::take_lane_ask(st, peer);
        return None;
    }
    let asked = super::header_walk::take_asked_tip(st, peer);
    let tip_now = st.header_walk.tip_hash();
    let asked_tip = match asked {
        Some(super::header_walk::AskedKind::Probe) => {
            if !super::header_walk::has_queued_ask(st, peer) {
                let _ = super::header_walk::take_lane_ask(st, peer);
            }
            return None;
        }
        Some(super::header_walk::AskedKind::Walk(tip)) if tip != tip_now => {
            if !super::header_walk::has_queued_ask(st, peer) {
                let _ = super::header_walk::take_lane_ask(st, peer);
            }
            return None;
        }
        Some(super::header_walk::AskedKind::Walk(tip)) => {
            let _ = super::header_walk::take_lane_ask(st, peer);
            tip
        }
        None => {
            if super::header_walk::take_lane_ask(st, peer)
                == super::header_walk::HeaderAsk::Unsolicited
            {
                return None;
            }
            None
        }
    };
    let mut inflight = super::header_walk::InFlight::capture(st);
    if st.header_walk.reserved != Some(peer) {
        if let Some(s) = st.slots.iter_mut().find(|s| s.id == peer) {
            s.chain.forget_probe();
        }
    }
    super::header_walk::settle_walk_peer(
        st,
        hub,
        peer,
        mark.tip_before,
        mark.queued_before,
        mark.challenger_work_before,
        mark.outer_len,
    );
    inflight.hold(st);
    if super::header_walk::note_empty(st, hub, peer, asked_tip) {
        return Some(HeaderPlan::Done);
    }
    Some(if on_empty_headers(st, hub, peer) {
        HeaderPlan::Resume
    } else {
        HeaderPlan::Done
    })
}

#[doc(hidden)]
pub fn plan_header_reply(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    headers: Vec<bitcoin::block::Header>,
) -> HeaderPlan {
    // Failed proof is not a low-work miss. Drop the sender and the ask so
    // the next live peer can walk. Leaving the ask in flight blocks that peer.
    if headers
        .iter()
        .any(|hdr| hdr.validate_pow(hdr.target()).is_err())
    {
        let _ = super::header_walk::take_lane_ask(st, peer);
        super::header_walk::forget_walk_peer(st, peer);
        super::header_walk::punish_header_peer(st, peer);
        return HeaderPlan::Done;
    }
    if st.header_walk.clock_refused {
        if st.header_walk.probe_open != Some(peer) {
            let _ = super::header_walk::take_asked_tip(st, peer);
            let _ = super::header_walk::take_lane_ask(st, peer);
        }
        return HeaderPlan::Done;
    }
    // A batch that crossed this peer's open probe leaves that ask in flight.
    let ask = if st.header_walk.probe_open == Some(peer) {
        super::header_walk::HeaderAsk::Unsolicited
    } else {
        let _ = super::header_walk::take_asked_tip(st, peer);
        super::header_walk::take_lane_ask(st, peer)
    };
    let inflight = super::header_walk::InFlight::capture(st);
    if super::header_walk::short_below_floor(st, hub, &headers) {
        return HeaderPlan::Done;
    }
    let linked = super::header_walk::pow_linked(&headers);
    if !headers.is_empty() && !linked {
        return HeaderPlan::Done;
    }
    super::header_walk::note_header_witness(st, hub, peer, ask, &headers, true);
    if super::header_walk::refuse_invalid_linked(st, peer, &headers, true) {
        return HeaderPlan::Done;
    }
    // Before the batch is judged: a fork or alternate that starts at an
    // abandoned header is refused while it stays abandoned. A header the
    // plan then does not store would be left off the path with a reopen
    // spent, so it is abandoned again.
    let reopened = reopen_announced(st, peer, &headers);
    let hashes: Vec<BlockHash> = headers.iter().map(|h| h.block_hash()).collect();
    let before = super::header_walk::candidate_tip(st);
    let challenger = st.header_walk.challenger.clone();
    let plan = plan_linked(st, hub, peer, ask, headers, inflight);
    // A candidate that moved onto the batch holds it up to its new tip, at
    // the soft cap with nothing stored.
    let after = super::header_walk::candidate_tip(st);
    let held = match after.filter(|_| after != before) {
        Some(tip) => hashes
            .iter()
            .position(|h| *h == tip)
            .map_or(&[][..], |at| &hashes[..=at]),
        None => &[],
    };
    // A batch whose reopens are given back is refused through those
    // headers, so a challenger it recorded through them goes too.
    if settle_reopens(st, reopened, &plan, held) {
        st.header_walk.challenger = challenger;
    }
    plan
}

/// Abandon again each header [`reopen_announced`] reopened that neither
/// `plan` stores nor the walk's candidate `held`, with its record as it was.
/// True when one was.
#[doc(hidden)]
pub fn settle_reopens(
    st: &mut IbdWorkState,
    mut reopened: Vec<(BlockHash, super::state::MutatedCopies)>,
    plan: &HeaderPlan,
    held: &[BlockHash],
) -> bool {
    reopened.retain(|(hash, _)| !held.contains(hash));
    // A stored plan can keep only a prefix of the batch (`proven_header_prefix`).
    if let HeaderPlan::Store { headers, .. } = plan {
        reopened.retain(|(hash, _)| !headers.iter().any(|h| h.block_hash() == *hash));
    }
    let closed = !reopened.is_empty();
    close_reopened(st, reopened);
    closed
}

/// [`plan_header_reply`] for a batch past its proof and validity checks.
fn plan_linked(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    ask: super::header_walk::HeaderAsk,
    headers: Vec<bitcoin::block::Header>,
    inflight: super::header_walk::InFlight,
) -> HeaderPlan {
    st.header_walk.refetched = false;
    let class = super::header_walk::classify_linked(st, hub, ask, &headers, true);
    let mut headers = headers;
    let keep = match class {
        super::header_walk::HeaderClass::WalkAbsorb => {
            let before = super::header_walk::candidate_tip(st);
            let absorbed = super::header_walk::absorb_lookahead(st, hub, peer, ask, &headers);
            let extended = super::header_walk::candidate_tip(st) != before;
            // At the soft cap the checkpoint is the record. Under it, the
            // confirm window still stores the headers.
            if absorbed && (!extended || st.ordered.len() >= ORDERED_HEADERS_SOFT_CAP) {
                return HeaderPlan::Done;
            }
            headers.len()
        }
        super::header_walk::HeaderClass::WalkStore => {
            if super::header_walk::store_would_pass_length(st, headers.len()) {
                return HeaderPlan::Done;
            }
            headers.len()
        }
        super::header_walk::HeaderClass::Stray => {
            let before = super::header_walk::candidate_tip(st);
            if super::header_walk::suppress_competing_chain(st, hub, peer, &headers)
                || super::header_walk::candidate_tip(st) == before
            {
                return HeaderPlan::Done;
            }
            headers.len()
        }
        super::header_walk::HeaderClass::Refill => {
            let refetched = super::header_walk::refetched_prefix(st, hub, &headers);
            if refetched > 0 {
                st.header_walk.refetched = true;
                refetched
            } else if super::header_walk::reject_refill_miss(st, hub, &headers) {
                return HeaderPlan::Done;
            } else {
                super::header_walk::proven_header_prefix(st, hub, &headers)
            }
        }
        super::header_walk::HeaderClass::Fork => {
            if super::header_walk::suppress_competing_chain(st, hub, peer, &headers) {
                return HeaderPlan::Done;
            }
            if super::header_walk::reject_refill_miss(st, hub, &headers) {
                return HeaderPlan::Done;
            }
            super::header_walk::proven_header_prefix(st, hub, &headers)
        }
    };
    if keep == 0 {
        return HeaderPlan::Done;
    }
    headers.truncate(keep);
    let known = headers
        .iter()
        .map_while(|h| st.header_fks.get(&h.block_hash()).copied())
        .collect();
    HeaderPlan::Store {
        headers,
        known,
        inflight,
    }
}

#[doc(hidden)]
pub fn complete_stored_headers(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    inflight: &mut super::header_walk::InFlight,
    added: usize,
    batch_len: usize,
) -> bool {
    inflight.hold(st);
    if added > 0 {
        st.reset_empty_headers();
        let live = st.ordered_set.len();
        let need_ready_headroom = want_headers_beyond_soft_cap(
            live,
            st.body.known_len(),
            st.max_ordered_height.saturating_sub(st.max_ready_height),
            4096,
        );
        return batch_len >= MAX_HEADERS_RESULTS
            && ordered_live_has_header_room(live, need_ready_headroom);
    }
    // A stored plan has at least one header. An empty batch never reaches here.
    on_known_headers_batch(st, hub, 0, batch_len);
    false
}

pub struct FramedBody {
    pub peer: usize,
    pub hash: BlockHash,
    pub payload: Vec<u8>,
}

#[doc(hidden)]
pub fn apply_block_framed(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    archive_write_next: &AtomicU32,
    confirm_feed: Option<&super::confirm::ConfirmFeed>,
    body: FramedBody,
) {
    let FramedBody {
        peer,
        hash,
        payload,
    } = body;
    let wire_bytes = payload.len();
    // Unsolicited wire is not a body we asked for. Drop it before any copy
    // and before it can move this peer's progress clock. An answer to a
    // getdata that was withdrawn from this peer is a body, as in Core.
    let late = st
        .slots
        .iter_mut()
        .find(|s| s.id == peer)
        .is_some_and(|s| s.note_answer(&hash));
    if !late && !st.inflight.contains_key(&hash) {
        return;
    }
    note_block_rx(&mut st.slots, peer, wire_bytes);
    super::assign::note_block_len(st, wire_bytes);
    clear_hash_inflight(&mut st.slots, &mut st.inflight, hash);
    if st.body.is_rejected(&hash) || hub.has_block(&hash) {
        return;
    }
    let Some(height) = st.hash_height.get(&hash).copied() else {
        st.body.mark_missing(hash);
        return;
    };
    let header_fk = match st.header_fks.get(&hash) {
        Some(&fk) => {
            st.header_write_misses.remove(&hash);
            fk
        }
        None => {
            // A recorded sibling's header is not written with its
            // announcement, and the body cannot be queued without its fk.
            // Write the 80-byte header here (not the body) and keep going.
            // A store that keeps refusing it is bounded by
            // `SIBLING_HEADER_WRITE_TRIES`; the follow-up issue moves this
            // write to the ibd-header thread so it leaves the drain lock.
            let Some(header) = header_from_body(&payload, hash) else {
                st.body.mark_missing(hash);
                return;
            };
            let fks = prepare_header_store(hub, &[header]);
            match fks.first() {
                Some(&fk) => {
                    st.header_fks.insert(hash, fk);
                    st.header_write_misses.remove(&hash);
                    fk
                }
                None => {
                    if note_header_write_miss(st, hash) {
                        abandon_unwritable_sibling(st, hub, hash, height);
                        return;
                    }
                    st.body.mark_missing(hash);
                    return;
                }
            }
        }
    };
    let tip_h = hub.tip_height().unwrap_or(0);
    let write_next = archive_write_next.load(Ordering::Relaxed);
    let tip_hi = tip_h.saturating_add(CONTIG_DENSIFY_AHEAD);
    let densify_hi = write_next.saturating_add(CONTIG_DENSIFY_AHEAD);
    if height > tip_hi && height > densify_hi {
        st.body.mark_missing(hash);
        return;
    }
    let tip_hash = hub.tip_hash();
    if height <= tip_h && tip_hash != Some(hash) {
        if let Ok(block) = bitcoin::consensus::deserialize::<bitcoin::Block>(&payload) {
            st.reorg.hold_body(block);
            st.body.mark_pending(hash);
            if try_apply_exploration(st, hub) {
                return;
            }
        }
    }
    if super::progress::claim_ready(hub, &mut st.body, height, &hash) {
        return;
    }
    let raw = hash.to_byte_array();
    if hub.query.block_queue_has_hash(&raw) {
        return;
    }
    match hub.query.block_queue_offer_vec(
        height,
        raw,
        header_fk.0,
        payload,
        u64::try_from(peer).ok(),
    ) {
        Ok(_offer) => {
            let _ = try_apply_exploration(st, hub);
        }
        Err(e) => {
            if store_reject_drops_peer(&e) {
                warn!("ibd: peer[{peer}] block {hash} h={height}: {e}; dropping peer");
                st.body.mark_missing(hash);
                st.reopen_for_densify(&[hash]);
                disconnect_peer(st, peer);
                return;
            }
            rbitcoin_log::warn!("ibd: body queue offer failed ({e}) h={height}");
            st.body.mark_missing(hash);
            return;
        }
    }
    st.body.mark_pending(hash);
    if let Some(feed) = confirm_feed {
        feed.note(height, hash);
    }
}

/// The header a delivered body carries, when it hashes to `hash`. Decodes the
/// 80-byte header only; the body itself is not decoded here.
fn header_from_body(payload: &[u8], hash: BlockHash) -> Option<bitcoin::block::Header> {
    use bitcoin::consensus::Decodable;
    let mut cursor = std::io::Cursor::new(payload);
    let header = bitcoin::block::Header::consensus_decode(&mut cursor).ok()?;
    (header.block_hash() == hash).then_some(header)
}

/// Undecodable wire is the sender's block. Any other store refusal stays a
/// re-get: the peer may still have an honest copy.
#[doc(hidden)]
pub fn store_reject_drops_peer(err: &rbitcoin_store::StoreError) -> bool {
    match err {
        rbitcoin_store::StoreError::Rejected(why) => {
            *why == rbitcoin_query::Query::UNDECODABLE_WIRE_MSG
        }
        _ => false,
    }
}

#[doc(hidden)]
pub fn apply_block_decode_failed(st: &mut IbdWorkState, peer: usize, hash: BlockHash) {
    note_block_progress(&mut st.slots, peer);
    clear_hash_inflight(&mut st.slots, &mut st.inflight, hash);
    if st.body.is_pending(&hash) {
        st.body.mark_missing(hash);
    }
}

#[doc(hidden)]
fn note_peer_headers(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    headers: &[bitcoin::block::Header],
) {
    let Some(height) = headers
        .first()
        .and_then(|h| parent_height(&st.hash_height, hub, h.prev_blockhash))
    else {
        return;
    };
    let tip = hub.tip_height().unwrap_or(0);
    let path = &st.height_to_hash;
    if let Some(s) = st.slots.iter_mut().find(|s| s.id == peer) {
        s.chain.note_headers(
            path,
            |ht| super::peer_chain::confirmed_at(hub, ht),
            tip,
            height,
            headers,
        );
    }
}

/// The reply to this peer's open probe, read into its chain record and kept
/// from the walk. A probe after the path block below the top is answered
/// empty, on that block, or from genesis when the peer does not have it. A
/// probe from the confirmed chain is answered empty or on a confirmed block.
/// A batch of another shape is an announcement that crossed the probe. True
/// when the reply was consumed.
fn answer_probe(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    peer: usize,
    headers: &[bitcoin::block::Header],
) -> bool {
    if st.header_walk.probe_open != Some(peer) {
        return false;
    }
    // A failed target is not this peer's chain. Consuming it would leave
    // them connected and queue them as the next challenge. The reply path
    // drops that peer.
    if headers
        .iter()
        .any(|hdr| hdr.validate_pow(hdr.target()).is_err())
    {
        return false;
    }
    let tip = hub.tip_height().unwrap_or(0);
    let after = st.header_walk.probe_after;
    if let Some(first) = headers.first() {
        let prev = first.prev_blockhash;
        let confirmed_h = hub
            .query
            .height_of_hash(&prev.to_byte_array())
            .ok()
            .flatten()
            .map(|h| h.0)
            .filter(|&h| h <= tip && super::peer_chain::confirmed_at(hub, h) == Some(prev));
        let shaped = match after {
            Some((_, hash)) => {
                prev == hash || prev.to_byte_array() == [0u8; 32] || confirmed_h == Some(0)
            }
            None => confirmed_h.is_some(),
        };
        if !shaped {
            return false;
        }
    }
    st.header_walk.probe_open = None;
    st.header_walk.probe_after = None;
    // This reply does not reach `plan_header_reply`, which takes the entry
    // for every other headers message.
    let _ = super::header_walk::take_asked_tip(st, peer);
    let _ = super::header_walk::take_lane_ask(st, peer);
    let past_tip = headers.first().is_some_and(|first| {
        parent_height(&st.hash_height, hub, first.prev_blockhash)
            .is_some_and(|h| h.saturating_add(headers.len() as u32) > tip.saturating_add(1))
    });
    if !headers.is_empty() {
        note_announcement(st, peer, headers.iter().map(|h| h.block_hash()));
        note_peer_headers(st, hub, peer, headers);
        if !st.header_walk.proven {
            let linked = super::header_walk::pow_linked(headers);
            super::header_walk::note_header_witness(
                st,
                hub,
                peer,
                super::header_walk::HeaderAsk::InWindow,
                headers,
                linked,
            );
        }
        // An abandoned header this peer may reopen is not reopened here: this
        // reply is kept from the walk, so nothing would settle the reopen. The
        // walk asks the peer again, and its batch reopens the header where a
        // refused batch gives the reopen back.
        let ip = st
            .slots
            .iter()
            .find(|s| s.id == peer)
            .map(|s| s.copy_sender());
        let reopenable = ip.is_some_and(|ip| {
            headers.iter().any(|h| {
                let hash = h.block_hash();
                st.unservable.contains(&hash)
                    && st
                        .mutated_copies
                        .get(&hash)
                        .is_some_and(|c| c.may_reopen(ip))
            })
        });
        // A header this node has not seen: the peer's chain leaves this one
        // or runs past the path. The walk asks it, as after a block inv.
        let last = headers[headers.len() - 1].block_hash();
        let seen = st.hash_height.contains_key(&last)
            || matches!(hub.query.height_of_hash(&last.to_byte_array()), Ok(Some(_)));
        if reopenable || !seen {
            super::header_walk::note_block_inv(st, peer);
        }
    }
    if let Some(s) = st.slots.iter_mut().find(|s| s.id == peer) {
        match after {
            Some((height, hash)) if headers.first().map(|h| h.prev_blockhash) == Some(hash) => {
                s.chain.note_reaches(height, hash);
            }
            // A reply from genesis that goes past the tip says what a probe
            // from the tip would. Empty is also a peer that sends nothing
            // below the minimum work.
            Some(_) if past_tip => {}
            Some(_) => s.chain.note_lacks_top(),
            None if headers.is_empty() => s.chain.note_ends_at(tip),
            None => {}
        }
    }
    true
}

fn note_announcement(
    st: &mut IbdWorkState,
    peer: usize,
    hashes: impl IntoIterator<Item = BlockHash>,
) {
    if let Some(s) = st.slots.iter_mut().find(|s| s.id == peer) {
        s.chain.note_announcement(hashes);
    }
}

/// A `notfound` is an answer, not a block: it frees the hashes this peer
/// owed but leaves the stall clock alone, so a peer that owes another block
/// still stalls. The peer is not asked for a freed block again for one stall
/// window, unless it announces it. A hash it was not asked for is ignored, and so is one its full
/// record cannot take: that block stays owed, as in Core.
pub fn apply_notfound(st: &mut IbdWorkState, peer: usize, hashes: Vec<BlockHash>) {
    let mut freed = Vec::new();
    if let Some(s) = st.slots.iter_mut().find(|s| s.id == peer) {
        let now = super::peer_io::ibd_mono_ms();
        for h in &hashes {
            let owed = s.in_flight.contains(h) || s.late_answers.contains_key(h);
            if !owed || !s.chain.note_notfound(*h, now) {
                continue;
            }
            s.note_answer(h);
            let empty = st
                .inflight
                .get_mut(h)
                .map(|e| e.remove_peer(peer))
                .unwrap_or(false);
            if empty {
                st.inflight.remove(h);
                if st.body.is_pending(h) {
                    st.body.mark_missing(*h);
                }
                freed.push(*h);
            }
        }
    }
    st.reopen_for_densify(&freed);
}

fn unreported_peer_permissions(
    peers: &rbitcoin_net::PeerHub,
    slot: &super::peer_io::PeerSlot,
) -> rbitcoin_net::net_permissions::NetPermissionFlags {
    let granted = slot.conn_type.takes_net_permissions();
    slot.net.socket_addr().filter(|_| granted).map_or(
        rbitcoin_net::net_permissions::NetPermissionFlags::NONE,
        |addr| peers.permission_flags(addr, false, addr),
    )
}

/// Charge advertised addresses to the reported peer's bucket, or the IBD bucket
/// for an unreported slot. The `addr` permission exempts the logical peer from
/// rate limits while its bucket still spends tokens.
#[doc(hidden)]
pub fn take_addr_tokens(
    st: &mut IbdWorkState,
    peer: usize,
    rpc_id: Option<u64>,
    want: usize,
) -> usize {
    let slot = st.slots.iter().find(|s| s.id == peer);
    let rpc_id = rpc_id.or_else(|| slot.and_then(|s| s.rpc_id));
    if let Some(reported) = st
        .perms
        .as_ref()
        .and_then(|peers| rpc_id.and_then(|id| peers.get(id)))
    {
        return reported.take_addr_tokens(want, reported.clock_now().saturating_mul(1000));
    }
    let now = super::peer_io::ibd_mono_ms();
    let start = slot.map_or(now, |s| s.connected_ms);
    let exempt = slot.zip(st.perms.as_ref()).is_some_and(|(s, p)| {
        unreported_peer_permissions(p, s)
            .has(rbitcoin_net::net_permissions::NetPermissionFlags::ADDR)
    });
    let took = st
        .addr_buckets
        .entry(peer)
        .or_insert_with(|| rbitcoin_net::peer::AddrTokenBucket::new(start))
        .take(want, now);
    if exempt {
        want
    } else {
        took
    }
}

#[doc(hidden)]
pub fn apply_peer_dead(
    st: &mut IbdWorkState,
    peer_book: &mut AddrMan,
    peer: usize,
    reason: String,
) {
    warn!("ibd: peer[{peer}] dead: {reason}");
    st.addr_buckets.remove(&peer);
    super::header_walk::forget_walk_peer(st, peer);
    if let Some(s) = st.slots.iter().find(|s| s.id == peer) {
        if reason == "peer misbehavior threshold" {
            note_misbehavior_dead(peer_book, &mut st.addr_cooldown, s.net, Instant::now());
        } else {
            note_dead_without_block_bytes(
                peer_book,
                &mut st.addr_cooldown,
                s.net,
                s.first_data_ms,
                Instant::now(),
            );
        }
        let lat = s.first_data_ms.saturating_sub(s.connected_ms);
        let cooled = st.addr_cooldown.contains_key(&s.net);
        peer_book.apply_ibd_dead_speed_addr(s.net, lat, s.rate.bps(), cooled);
    }
    let freed = release_peer_block_work(&mut st.slots, &mut st.inflight, &mut st.body, peer);
    st.reopen_for_densify(&freed);
}

/// Grow the IBD dial book from peer-advertised addresses.
///
/// `--connect` and `--trust-peer` keep the book at the pinned targets: gossip is not a dial
/// candidate.
pub fn learn_peer_addrs(
    pinned_only: bool,
    book: &mut AddrMan,
    addrs: &[(u32, rbitcoin_net::NetAddr)],
    local_addr: SocketAddr,
    source: rbitcoin_net::NetAddr,
    from_peer: usize,
    now: u64,
) {
    if pinned_only {
        return;
    }
    inject_learned_addrs(book, addrs, local_addr, source, from_peer, now);
}

/// Grow the IBD dial book from peer-advertised addresses (getaddr responses).
///
/// `source` is the peer at `from_peer`; its netgroup bounds how much of a
/// full book it may replace. `now` is the node clock; each row keeps its
/// claimed time, sanitized and charged as `learn_addrv2` does.
pub fn inject_learned_addrs(
    book: &mut AddrMan,
    addrs: &[(u32, rbitcoin_net::NetAddr)],
    local_addr: SocketAddr,
    source: rbitcoin_net::NetAddr,
    from_peer: usize,
    now: u64,
) {
    if addrs.is_empty() {
        return;
    }
    let mut added = 0usize;
    for &(time, a) in addrs {
        if (a.port() == 0 && !matches!(a, rbitcoin_net::NetAddr::I2p { .. }))
            || rbitcoin_net::netaddr::netaddr_unroutable_gossip(a)
        {
            continue;
        }
        match a {
            rbitcoin_net::NetAddr::Ip(s) if s == local_addr => continue,
            _ => {}
        }
        if book.add_gossiped_addr(a, source, time, now, MAX_PEER_POOL) {
            tally_learned_addr(&mut added);
        }
    }
    log_learned_addrs(from_peer, added, book.len());
}

// Learned-address tally only feeds the debug line. The book insert is the session result.
fn tally_learned_addr(added: &mut usize) {
    *added += 1;
}

// The total only chooses whether the debug line is emitted.
fn log_learned_addrs(from_peer: usize, added: usize, book_len: usize) {
    if added > 0 {
        rbitcoin_log::debug!(
            Ibd,
            "peer[{from_peer}] taught {added} addr(s); book={book_len}"
        );
    }
}

pub fn update_confirm_lag(lag: &AtomicU32, tip: Option<u32>, max_ready: u32) {
    let t = tip.unwrap_or(0);
    lag.store(max_ready.saturating_sub(t), Ordering::Relaxed);
}

pub fn apply_confirm_events(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    rx: &std::sync::mpsc::Receiver<super::confirm::ConfirmEvent>,
    archive_write_next: &AtomicU32,
    max_ready_shared: &AtomicU32,
    last_progress: &mut Instant,
    feed: Option<&super::confirm::ConfirmFeed>,
) {
    let pending = take_confirm_events(
        st,
        hub,
        rx,
        archive_write_next,
        max_ready_shared,
        last_progress,
        feed,
    );
    for item in &pending {
        send_deferred_archived_clear(hub.query.as_ref(), item);
    }
    for item in &pending {
        finish_deferred_archived_clear(st, hub, item);
    }
}

#[doc(hidden)]
pub fn take_confirm_events(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    rx: &std::sync::mpsc::Receiver<super::confirm::ConfirmEvent>,
    archive_write_next: &AtomicU32,
    max_ready_shared: &AtomicU32,
    last_progress: &mut Instant,
    feed: Option<&super::confirm::ConfirmFeed>,
) -> Vec<DeferredArchivedClear> {
    let mut deferred = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        match ev {
            super::confirm::ConfirmEvent::Accepted {
                hash,
                height,
                wire_bytes,
            } => {
                *last_progress = Instant::now();
                st.confirm_stuck_since = None;
                remove_from_ordered(&mut st.ordered, &mut st.ordered_set, hash);
                st.body.mark_archived(hash);
                // A valid copy arrived after all (another peer, or the same
                // one on retry): this hash is servable and keeps its path.
                st.unservable.remove(&hash);
                st.mutated_copies.remove(&hash);
                st.tip_siblings.retain(|h| *h != hash);
                let tip = hub.tip_height().unwrap_or(0);
                // A confirmed block at or above a recorded sibling's height
                // makes that sibling moot; a walk move does not.
                super::header_walk::forget_tip_siblings(st, tip);
                // The write recorded this height. Do not look it up: a fork
                // promotion can drop `hash_height` first, and a header read
                // here runs while the coordinator holds `shared`. A rewind
                // already marked this drain stale, so a height above the new
                // tip is the chain that was left and must not be charged.
                if st.confirm_quiesce == super::state::ConfirmQuiesce::Live || height <= tip {
                    super::header_walk::note_unproven_class_a(st, height, wire_bytes);
                    if let Some(f) = feed {
                        f.release_lead_reserve(height);
                    }
                }
                archive_write_next.store(tip.saturating_add(1), Ordering::Relaxed);
                st.max_ready_height = st.max_ready_height.max(tip);
                max_ready_shared.store(st.max_ready_height, Ordering::Relaxed);
                if let Some(f) = feed {
                    f.release_isolate_if_tip(tip);
                }
            }
            super::confirm::ConfirmEvent::Reject {
                height,
                hash,
                class,
                raw_soft,
                err,
                batch_len,
                sender,
                parent,
            } => {
                if let Some(item) = apply_confirm_reject_pending(
                    st, height, hash, class, raw_soft, &err, hub, batch_len, feed, sender, parent,
                ) {
                    deferred.push(item);
                }
            }
        }
    }
    let quiesce = std::mem::replace(&mut st.confirm_quiesce, super::state::ConfirmQuiesce::Live);
    if let Some(f) = feed {
        match quiesce {
            super::state::ConfirmQuiesce::Refund => f.clear(hub.tip_height().unwrap_or(0)),
            super::state::ConfirmQuiesce::Plan => f.drop_plan(),
            super::state::ConfirmQuiesce::Live => {}
        }
    }
    // Every batch above the confirmed tip went stale and its bodies come back
    // to the queue, so the mark goes no higher than the tip. Lower it only
    // after the epoch moved: lookup can take again between the rewind and
    // the plan drop, and that batch goes stale too.
    if quiesce != super::state::ConfirmQuiesce::Live {
        if let Some(tip) = hub.tip_height() {
            hub.query.lower_lookup_taken_hi(tip);
        }
    }
    deferred
}

#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
pub fn apply_confirm_reject(
    st: &mut IbdWorkState,
    height: u32,
    hash: BlockHash,
    class: super::confirm::ConfirmRejectClass,
    err: &str,
    hub: &rbitcoin_net::chain::ChainHub,
    batch_len: usize,
    feed: Option<&super::confirm::ConfirmFeed>,
    sender: Option<usize>,
    parent: super::confirm::RejectParent,
) {
    let Some(item) = apply_confirm_reject_pending(
        st,
        height,
        hash,
        class,
        class.soft_kind(),
        err,
        hub,
        batch_len,
        feed,
        sender,
        parent,
    ) else {
        return;
    };
    send_deferred_archived_clear(hub.query.as_ref(), &item);
    finish_deferred_archived_clear(st, hub, &item);
}

#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
pub(crate) fn apply_confirm_reject_pending(
    st: &mut IbdWorkState,
    height: u32,
    hash: BlockHash,
    class: super::confirm::ConfirmRejectClass,
    raw_soft: Option<super::confirm::SoftWireKind>,
    err: &str,
    hub: &rbitcoin_net::chain::ChainHub,
    batch_len: usize,
    feed: Option<&super::confirm::ConfirmFeed>,
    sender: Option<usize>,
    parent: super::confirm::RejectParent,
) -> Option<DeferredArchivedClear> {
    use super::confirm::{ConfirmRejectClass, SoftWireKind};
    if let Some(f) = feed {
        f.release_dropped_body(&hash);
    }
    let sent = class;
    let class = if class == ConfirmRejectClass::ConsensusInvalid {
        class.trust_consensus(parent, hub.tip_hash())
    } else {
        class
    };
    let class = class.isolate_if_batched(batch_len);
    // A batched stamp isolates to Cascade and would requeue this hash.
    // Off-path BadPrev is a competing fork: the soft arm drops that height
    // and every later block on the same download, and does not ask for
    // those blocks again. Tip and committing parents stay on the retry below.
    if raw_soft == Some(SoftWireKind::BadPrev)
        && bad_prev_parent(st, hub, hash, height) == BadPrevParent::OffPath
    {
        return apply_soft_wire_reject(st, height, hash, SoftWireKind::BadPrev, err, hub, sender);
    }
    if let ConfirmRejectClass::SoftWire(kind) = class {
        return apply_soft_wire_reject(st, height, hash, kind, err, hub, sender);
    }
    match class {
        ConfirmRejectClass::Cancelled => {
            warn!("ibd: confirm reject cancelled @{height} {hash}: {err}");
        }
        ConfirmRejectClass::SoftWire(_) => {}
        ConfirmRejectClass::Cascade => {
            apply_cascade_reject(st, height, hash, err, hub);
            if sent == ConfirmRejectClass::ConsensusInvalid && batch_len == 1 {
                reget_dropped_verdict_body(st, hash);
            }
        }
        ConfirmRejectClass::EngineFault => {
            apply_engine_fault_reject(st, height, hash, err, hub.query.as_ref());
        }
        ConfirmRejectClass::ConsensusInvalid => {
            apply_consensus_invalid_reject(st, height, hash, err, hub);
        }
    }
    None
}

/// Mutated clear that must wait until the coordinator has dropped `shared`.
#[doc(hidden)]
pub struct DeferredArchivedClear {
    pub height: u32,
    pub hash: BlockHash,
    pub err: String,
    pub sender: Option<usize>,
    pub parent: BadPrevParent,
    pub retry_tip_child: bool,
    pub soft_kind: super::confirm::SoftWireKind,
    /// This hash occupied `height` after the pre-clear updates.
    pub was_occupant: bool,
}

pub(crate) fn send_deferred_archived_clear(
    query: &rbitcoin_query::Query,
    item: &DeferredArchivedClear,
) {
    note_archived_body_clear(
        item.height,
        item.hash,
        query.clear_archived_body(item.hash.as_byte_array()),
    );
}

pub(crate) fn note_archived_body_clear(
    height: u32,
    hash: BlockHash,
    result: Result<bool, rbitcoin_query::QueryError>,
) {
    match result {
        Ok(true) => {
            warn!("ibd: cleared corrupt Class A body for {hash} @{height} (mutated body)")
        }
        Ok(false) => {}
        Err(e) => warn!("ibd: clear Class A body {hash} @{height}: {e}"),
    }
}

/// Post-clear reject updates. Skips them when `height` changed hands while
/// the coordinator lock was down, so the new occupant is not marked missing.
#[doc(hidden)]
pub fn finish_deferred_archived_clear(
    st: &mut IbdWorkState,
    hub: &rbitcoin_net::chain::ChainHub,
    item: &DeferredArchivedClear,
) {
    use super::confirm::SoftWireKind;
    if item.was_occupant && st.height_to_hash.get(&item.height) != Some(&item.hash) {
        return;
    }
    let height = item.height;
    let hash = item.hash;
    let err = item.err.as_str();
    let sender = item.sender;
    let parent = item.parent;
    let retry_tip_child = item.retry_tip_child;
    let bad_prev = item.soft_kind == SoftWireKind::BadPrev;
    if !bad_prev || retry_tip_child {
        // `isolate_if_batched` leaves SoftWire only for a one-block wave, so
        // `hash` is the block that failed and `sender` sent that copy. The
        // live pending sender may be a replacement's.
        if !retry_tip_child && item.soft_kind == SoftWireKind::Mutated {
            // A dropped sender is a different peer next round, so only the
            // copies from peers we keep count toward the abandon bound.
            let sender_ip = sender
                .and_then(|id| st.slots.iter().find(|s| s.id == id))
                .map(|s| s.copy_sender());
            let dropped = sender.is_some_and(|peer| punish_mutated_sender(st, peer, hash));
            if dropped {
                cap_tracked(&mut st.mutated_copies, hash, MUTATED_TRACK_CAP);
                st.mutated_copies
                    .entry(hash)
                    .or_default()
                    .note_sender(sender_ip);
            }
            // The sender is still connected (`-connect` / noban), so the hash
            // re-opens and is asked for again on every copy. Past
            // `MUTATED_COPIES_BEFORE_ABANDON` copies no peer we keep can serve
            // it: stop the re-get and take the header off the path, or
            // `ordered` never empties and IBD never leaves catch-up (#1811).
            if !dropped && note_mutated_copy(st, hash, sender_ip) {
                abandon_mutated(st, hash);
                if !st.is_on_path(&hash, height) {
                    super::header_walk::forget_sibling_rows(st, hash);
                    return;
                }
                super::header_walk::retire_unservable(st, hub, hash, height);
                return;
            }
        }
        // A batched soft reject was isolated as a cascade. It landed here on
        // its own block, so it does not count toward the cascade halt. This
        // also clears a count for another hash: the tip+1 retry got a
        // verdict, so the pipeline is not stuck repeating that cascade.
        // A tip-child BadPrev is fetched again as the same hash. It has its
        // own counter: this clear must not restart those three strikes. A
        // committing parent is not a strike: the tip has not moved yet.
        match parent {
            BadPrevParent::Tip => {
                apply_tip_child_bad_prev(st, height, hash, err, hub);
                if st.halt.is_some() {
                    st.body.stop_reget(hash);
                    return;
                }
            }
            BadPrevParent::Committing => {}
            BadPrevParent::OffPath => st.cascade_at = None,
        }
        st.body.mark_missing(hash);
        st.reopen_for_densify(&[hash]);
        match parent {
            BadPrevParent::Tip => warn!(
                "ibd: confirm reject BadPrev @{height} {hash}: {err} (parent is tip, re-getdata)"
            ),
            BadPrevParent::Committing => warn!(
                "ibd: confirm reject BadPrev @{height} {hash}: {err} \
                 (parent is the path block still committing, re-getdata)"
            ),
            BadPrevParent::OffPath => warn!(
                "ibd: confirm reject soft @{height} {hash}: {err} (re-getdata, not blacklisted)"
            ),
        }
    } else {
        warn!(
            "ibd: confirm reject BadPrev @{height} {hash}: {err} (slot evicted, not re-get same hash)"
        );
    }
}

fn apply_soft_wire_reject(
    st: &mut IbdWorkState,
    height: u32,
    hash: BlockHash,
    kind: super::confirm::SoftWireKind,
    err: &str,
    hub: &rbitcoin_net::chain::ChainHub,
    sender: Option<usize>,
) -> Option<DeferredArchivedClear> {
    use super::confirm::SoftWireKind;
    let bad_prev = kind == SoftWireKind::BadPrev;
    // A BadPrev whose parent is the current tip is a missing header slot,
    // and one whose parent is still committing is a stale stamp. Neither is
    // a competing fork. Keep the hash so densify asks for it again.
    let parent = if bad_prev {
        bad_prev_parent(st, hub, hash, height)
    } else {
        BadPrevParent::OffPath
    };
    let retry_tip_child = parent != BadPrevParent::OffPath;
    if bad_prev {
        st.unlatch_headers_done();
        st.reorg
            .register_explore(std::iter::empty::<bitcoin::BlockHash>(), Some(hash));
        let rewound = super::reorg::maybe_rewind_to_best_work(st, hub).unwrap_or(false);
        if rewound {
            return None;
        }
        if !retry_tip_child && st.height_to_hash.get(&height) == Some(&hash) {
            evict_off_path_suffix(st, height, hub.query.as_ref());
        }
    }
    clear_hash_inflight(&mut st.slots, &mut st.inflight, hash);
    let _ = hub.query.block_queue_dequeue_height(height);
    let item = DeferredArchivedClear {
        height,
        hash,
        err: err.to_string(),
        sender,
        parent,
        retry_tip_child,
        soft_kind: kind,
        was_occupant: st.height_to_hash.get(&height) == Some(&hash),
    };
    if kind == SoftWireKind::Mutated {
        return Some(item);
    }
    finish_deferred_archived_clear(st, hub, &item);
    None
}

/// Drop the work path and body queue from `height` upward.
///
/// One BadPrev names one block. Later blocks of that fork stay queued, and
/// `block_queue_unresolved_heights` stops at the first missing height, so a
/// valid header cannot take those slots. The named hash must still occupy
/// `height`; a stale stamp for a different occupant does not call this.
fn evict_off_path_suffix(st: &mut IbdWorkState, height: u32, query: &rbitcoin_query::Query) {
    let keep = height.saturating_sub(1);
    let mut dropped = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (ht, hash) in st.height_to_hash.iter() {
        if ht > keep && seen.insert(*hash) {
            dropped.push(*hash);
        }
    }
    for hash in &st.ordered {
        if seen.contains(hash) {
            continue;
        }
        if !matches!(st.hash_height.get(hash), Some(ht) if *ht <= keep) && seen.insert(*hash) {
            dropped.push(*hash);
        }
    }
    super::header_walk::drop_dead_path(st, query, keep);
    for hash in dropped {
        clear_hash_inflight(&mut st.slots, &mut st.inflight, hash);
        st.body.stop_reget(hash);
    }
}

/// Where a BadPrev block's parent sits relative to this IBD path.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BadPrevParent {
    /// The hub tip: a missing header slot, under the tip-child strikes.
    Tip,
    /// This path's own block at `height - 1`, not the tip yet. Load stamped
    /// the child while that parent was still being written, and the reject
    /// arrived before the parent's `Accepted`. The tip has not moved, so it
    /// is not a strike.
    Committing,
    /// Anything else: a competing fork.
    OffPath,
}

#[doc(hidden)]
pub fn bad_prev_parent(
    st: &IbdWorkState,
    hub: &rbitcoin_net::chain::ChainHub,
    hash: BlockHash,
    height: u32,
) -> BadPrevParent {
    let Some(prev) = st
        .path_prev
        .get(&hash)
        .copied()
        .or_else(|| hub.prev_of(&hash))
    else {
        return BadPrevParent::OffPath;
    };
    if hub.tip_hash() == Some(prev) {
        BadPrevParent::Tip
    } else if height
        .checked_sub(1)
        .and_then(|below| st.height_to_hash.get(&below))
        == Some(&prev)
    {
        BadPrevParent::Committing
    } else {
        BadPrevParent::OffPath
    }
}

/// Bodies for one hash whose header write produced no fk before the header is
/// abandoned. Bounds a store that keeps refusing the header; the hash is then
/// dropped from the sibling lane instead of re-asked forever.
#[doc(hidden)]
pub const SIBLING_HEADER_WRITE_TRIES: u8 = 4;

/// Tracked hashes with failed sibling header writes. Bounds the map a peer can
/// grow.
const HEADER_WRITE_TRACK_CAP: usize = 256;

/// Count one delivered body whose header could not be written (`None` fk).
/// True once [`SIBLING_HEADER_WRITE_TRIES`] is reached.
#[doc(hidden)]
pub fn note_header_write_miss(st: &mut IbdWorkState, hash: BlockHash) -> bool {
    cap_tracked(&mut st.header_write_misses, hash, HEADER_WRITE_TRACK_CAP);
    let misses = st.header_write_misses.entry(hash).or_insert(0);
    *misses = misses.saturating_add(1);
    *misses >= SIBLING_HEADER_WRITE_TRIES
}

/// The header write for `hash` failed its bound. Stop the sibling lane and take
/// the hash off the path: a planted sibling keeps its slot otherwise, `ordered`
/// never empties, and the next recorded sibling is never planted.
#[doc(hidden)]
pub fn abandon_unwritable_sibling(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    hash: BlockHash,
    height: u32,
) {
    st.unservable.insert(hash);
    // Abandoned for a failed write, not for mutated copies: an older
    // mutated-copy record must not let an announcer reopen it.
    st.mutated_copies.remove(&hash);
    st.body.stop_reget(hash);
    st.tip_siblings.retain(|h| *h != hash);
    st.header_write_misses.remove(&hash);
    if st.is_on_path(&hash, height) {
        super::header_walk::retire_unwritable_header(st, hub, hash, height);
    } else {
        super::header_walk::forget_sibling_rows(st, hash);
    }
}

/// Mutated copies of one hash before its header is abandoned. Three matches
/// `TIP_CHILD_HALT_AFTER`: one can be a fluke, two a peer still resending the
/// same bad copy, three means the kept peers that answered cannot serve it.
/// A peer that sent none of them reopens it ([`reopen_for_announcer`]).
#[doc(hidden)]
pub const MUTATED_COPIES_BEFORE_ABANDON: u8 = 3;

/// Tracked hashes with mutated copies. Bounds the map a peer can grow.
const MUTATED_TRACK_CAP: usize = 256;

/// Make room for one more count without growing past `cap`: drop an arbitrary
/// tracked hash. A dropped count only costs that hash more retries; it can
/// never retire a hash that has not been copied that often.
fn cap_tracked<V>(counts: &mut crate::ibd::state::BlockHashMap<V>, hash: BlockHash, cap: usize) {
    if counts.len() >= cap && !counts.contains_key(&hash) {
        if let Some(victim) = counts.keys().next().copied() {
            counts.remove(&victim);
        }
    }
}

/// Count one mutated body copy for `hash` from a kept peer at `sender`. True
/// once the abandon limit is reached (see [`MUTATED_COPIES_BEFORE_ABANDON`]).
///
/// Dropping a count at the tracking cap only costs retries for that hash; it
/// can never retire a hash that has not been copied that often.
pub fn note_mutated_copy(
    st: &mut IbdWorkState,
    hash: BlockHash,
    sender: Option<rbitcoin_net::NetAddr>,
) -> bool {
    cap_tracked(&mut st.mutated_copies, hash, MUTATED_TRACK_CAP);
    let copies = st.mutated_copies.entry(hash).or_default();
    copies.note(sender);
    copies.copies >= MUTATED_COPIES_BEFORE_ABANDON
}

/// A header abandoned for mutated copies (#1811) goes back on the path when
/// `peer` announces it and sent none of those copies, kept or dropped
/// (#1992). The peers that did are kept off it by address for one stall window,
/// on any connection ([`super::header_walk::may_serve`]), so the re-get
/// goes to `peer`. The count stays: the next mutated copy abandons it again.
/// At most `MUTATED_REOPENS` reopens per hash keep #1811 bounded. A header
/// abandoned for another reason stays abandoned.
pub fn reopen_for_announcer(st: &mut IbdWorkState, peer: usize, hash: BlockHash) {
    if !st.unservable.contains(&hash) {
        return;
    }
    let Some(ip) = st
        .slots
        .iter()
        .find(|s| s.id == peer)
        .map(|s| s.copy_sender())
    else {
        return;
    };
    let Some(copies) = st.mutated_copies.get_mut(&hash) else {
        return;
    };
    let until = super::peer_io::ibd_mono_ms().saturating_add(super::peer_chain::STALL_WINDOW_MS);
    if copies.take_reopen(ip, until) {
        st.unservable.remove(&hash);
    }
}

/// [`reopen_for_announcer`] for each header `peer` sent. Each reopened hash
/// comes back with its record as it was, for [`close_reopened`].
fn reopen_announced(
    st: &mut IbdWorkState,
    peer: usize,
    headers: &[bitcoin::block::Header],
) -> Vec<(BlockHash, super::state::MutatedCopies)> {
    let mut reopened = Vec::new();
    for hdr in headers {
        let hash = hdr.block_hash();
        if !st.unservable.contains(&hash) {
            continue;
        }
        let before = st.mutated_copies.get(&hash).copied();
        reopen_for_announcer(st, peer, hash);
        if let (false, Some(before)) = (st.unservable.contains(&hash), before) {
            reopened.push((hash, before));
        }
    }
    reopened
}

/// Abandon again the headers [`reopen_announced`] reopened, and give back
/// the reopens it counted.
fn close_reopened(st: &mut IbdWorkState, reopened: Vec<(BlockHash, super::state::MutatedCopies)>) {
    for (hash, before) in reopened {
        abandon_mutated(st, hash);
        if let Some(copies) = st.mutated_copies.get_mut(&hash) {
            *copies = before;
        }
    }
}

/// Abandon `hash` for mutated copies: off the path, no re-get, and no ask
/// lane. A tip+1 sibling is never on the path, so a walk cut does not reach
/// it; its lane is dropped here or assign keeps asking for a body the peer
/// always sends mutated, or for a header a refused batch briefly reopened.
fn abandon_mutated(st: &mut IbdWorkState, hash: BlockHash) {
    st.unservable.insert(hash);
    st.body.stop_reget(hash);
    st.tip_siblings.retain(|h| *h != hash);
}

/// Core `MaybePunishNodeForBlock` (`BLOCK_MUTATED`): drop the sender and
/// cool down its address so the re-get goes to another peer. Redial falls
/// back to a cooling address when no other is dialable. A noban peer stays,
/// and so does a manual one (`--connect`): Core `MaybeDiscourageAndDisconnect`
/// never drops a manual peer for misbehavior.
///
/// False when the peer is kept (`-connect` / noban), which is the case the
/// re-get bound in [`note_mutated_copy`] exists for.
#[doc(hidden)]
pub fn punish_mutated_sender(st: &mut IbdWorkState, peer: usize, hash: BlockHash) -> bool {
    let Some(conn_type) = st
        .slots
        .iter()
        .find(|s| s.id == peer && s.alive)
        .map(|s| s.conn_type)
    else {
        // The slot is gone: this copy is a stale answer from a peer that is
        // no longer kept, so it does not count toward the abandon bound.
        return true;
    };
    if conn_type == rbitcoin_net::peers::PeerConnType::Manual {
        warn!("ibd: peer[{peer}] sent mutated block {hash}; not punishing manually connected peer");
        return false;
    }
    // Catch-up dials every slot, so one that is not manual is an automatic
    // outbound peer, which holds no grant of its own.
    if st.perms.as_ref().is_some_and(|peers| peers.is_noban()) {
        warn!("ibd: peer[{peer}] sent mutated block {hash}; not punishing noban peer");
        return false;
    }
    warn!("ibd: peer[{peer}] sent mutated block {hash}; dropping peer");
    disconnect_peer(st, peer);
    true
}

fn apply_tip_child_bad_prev(
    st: &mut IbdWorkState,
    height: u32,
    hash: BlockHash,
    err: &str,
    hub: &rbitcoin_net::chain::ChainHub,
) {
    clear_hash_inflight(&mut st.slots, &mut st.inflight, hash);
    const TIP_CHILD_HALT_AFTER: u8 = 3;
    let tip = hub
        .tip_hash()
        .map(|t| t.to_byte_array())
        .unwrap_or([0u8; 32]);
    let n = match st.tip_child_bad_prev {
        Some((h, t, c)) if h == hash && t == tip => c.saturating_add(1),
        _ => 1u8,
    };
    st.tip_child_bad_prev = Some((hash, tip, n));
    if n >= TIP_CHILD_HALT_AFTER {
        st.halt = Some(format!(
            "cascade repeated {n}× @{height} {hash} (tip unchanged): {err}"
        ));
        warn!(
            "ibd: confirm reject BadPrev halt @{height} {hash}: {err} ({n} at same tip, not blacklisted)"
        );
        return;
    }
    note_confirm_stuck(st);
}

// Clock-wait log rate only. The halt reads `cascade_at`, not this sample.
fn log_time_too_new_wait(height: u32, hash: BlockHash, err: &str) {
    static N: AtomicU32 = AtomicU32::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed) + 1;
    if n <= 3 || n.is_multiple_of(60) {
        warn!("ibd: confirm waits @{height} {hash}: {err} (n={n})");
    }
}

#[doc(hidden)]
pub fn apply_cascade_reject(
    st: &mut IbdWorkState,
    height: u32,
    hash: BlockHash,
    err: &str,
    hub: &rbitcoin_net::chain::ChainHub,
) {
    // Leave the body queue: the plan was stale, and the confirm thread that
    // rejected offered any body it held back.
    clear_hash_inflight(&mut st.slots, &mut st.inflight, hash);
    // A block too far ahead of the clock is not a stale plan: the engine
    // waits before it tries again, and it connects once the clock catches up.
    if super::confirm::is_time_too_new(err) {
        note_confirm_stuck(st);
        log_time_too_new_wait(height, hash, err);
        return;
    }
    const CASCADE_HALT_AFTER: u8 = 3;
    let tip = hub
        .tip_hash()
        .map(|t| t.to_byte_array())
        .unwrap_or([0u8; 32]);
    let n = match st.cascade_at {
        Some((h, t, c)) if h == hash && t == tip => c.saturating_add(1),
        _ => 1u8,
    };
    st.cascade_at = Some((hash, tip, n));
    if n >= CASCADE_HALT_AFTER {
        st.halt = Some(format!(
            "cascade repeated {n}× @{height} {hash} (tip unchanged): {err}"
        ));
        warn!(
            "ibd: confirm reject cascade halt @{height} {hash}: {err} ({n} at same tip, not blacklisted)"
        );
        return;
    }
    note_confirm_stuck(st);
    warn!("ibd: confirm reject cascade @{height} {hash}: {err} (requeue, not blacklisted)");
}

/// Load, scripts, and write each drop the body of a lone block they judge
/// invalid. When apply no longer trusts that verdict (the block's parent is
/// not the tip now), no stage holds the body: ask for it again.
#[doc(hidden)]
pub fn reget_dropped_verdict_body(st: &mut IbdWorkState, hash: BlockHash) {
    st.body.mark_missing(hash);
    st.reopen_for_densify(&[hash]);
}

#[doc(hidden)]
pub fn apply_engine_fault_reject(
    st: &mut IbdWorkState,
    height: u32,
    hash: BlockHash,
    err: &str,
    query: &rbitcoin_query::Query,
) {
    clear_hash_inflight(&mut st.slots, &mut st.inflight, hash);
    if st.engine_fault_seen.contains(&hash) {
        let _ = query.block_queue_dequeue_height(height);
        st.halt = Some(format!("engine fault repeated @{height} {hash}: {err}"));
        warn!(
            "ibd: engine fault halt @{height} {hash}: {err} (second occurrence, not blacklisted)"
        );
        return;
    }
    st.engine_fault_seen.insert(hash);
    note_confirm_stuck(st);
    warn!(
        "ibd: confirm reject engine-fault @{height} {hash}: {err} (requeue once, not blacklisted)"
    );
}

// Consensus-invalid log rate only. Stuck, rewind, and the height map do not read it.
fn log_consensus_invalid(height: u32, hash: BlockHash, err: &str) {
    static N: AtomicU32 = AtomicU32::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed) + 1;
    if n <= 8 || n.is_multiple_of(50) {
        warn!("ibd: confirm reject applied {hash} @{height}: {err} (consensus-invalid, count={n})");
    }
}

#[doc(hidden)]
pub fn apply_consensus_invalid_reject(
    st: &mut IbdWorkState,
    height: u32,
    hash: BlockHash,
    err: &str,
    hub: &rbitcoin_net::chain::ChainHub,
) {
    let _ = hub.query.block_queue_dequeue_height(height);
    st.body.mark_rejected(hash);
    st.reorg.invalid.mark(hash.to_byte_array());
    st.tip_siblings.retain(|h| *h != hash);
    // The failure goes to disk before the retired walk does: a walk saved
    // with its failure lost would resume onto the invalid chain, and
    // `save_adopt` saves none while a mark is not on disk.
    let _ = hub.note_failed_connect(hash);
    super::header_walk::retire_invalid(st, hub, hash, height);
    super::header_walk::request_report_refresh(st, hub);
    if st.height_to_hash.get(&height) == Some(&hash) {
        st.height_to_hash.remove(&height);
    }
    remove_from_ordered(&mut st.ordered, &mut st.ordered_set, hash);
    clear_hash_inflight(&mut st.slots, &mut st.inflight, hash);
    log_consensus_invalid(height, hash, err);
    for t in super::reorg::competing_valid_header_tips(st, hub) {
        st.reorg
            .register_explore(std::iter::empty::<bitcoin::BlockHash>(), Some(t));
    }
    let rewound = super::reorg::maybe_rewind_to_best_work(st, hub).unwrap_or(false);
    if !rewound {
        super::path::seed_work_path_from_store(st, hub);
    }
    super::path::plant_valid_tip_child(st, hub);
    let expect = if hub.tip_height().is_none() {
        0u32
    } else {
        hub.tip_height().unwrap_or(0).saturating_add(1)
    };
    let next_ok = st.height_to_hash.get(&expect).is_some_and(|nh| {
        !st.reorg.invalid.contains(nh.to_byte_array()) && !st.body.is_rejected(nh)
    });
    if rewound || next_ok {
        st.confirm_stuck_since = None;
        return;
    }
    note_confirm_stuck(st);
}

#[doc(hidden)]
pub fn note_confirm_stuck(st: &mut IbdWorkState) {
    if st.confirm_stuck_since.is_none() {
        st.confirm_stuck_since = Some(Instant::now());
    }
}

/// Proactive most-work apply: header-work rewind only (no gathered `accept_branch`).
#[doc(hidden)]
pub fn try_apply_exploration(st: &mut IbdWorkState, hub: &rbitcoin_net::chain::ChainHub) -> bool {
    if st.reorg.explore_tips().is_empty() {
        return false;
    }
    match super::reorg::maybe_rewind_to_best_work(st, hub) {
        Ok(true) => {
            rbitcoin_log::info!(
                "ibd: most-work header rewind after exploration (no accept_branch)"
            );
            true
        }
        Ok(false) => {
            st.reorg.clear_explore();
            false
        }
        Err(e) => {
            warn!("ibd: exploration rewind failed: {e}");
            false
        }
    }
}

pub fn parent_height<S: std::hash::BuildHasher>(
    hash_height: &std::collections::HashMap<BlockHash, u32, S>,
    hub: &ChainHub,
    prev: BlockHash,
) -> Option<u32> {
    if prev.to_byte_array() == [0u8; 32] {
        return Some(0);
    }
    if let Some(&ph) = hash_height.get(&prev) {
        return Some(ph.saturating_add(1));
    }
    if hub.tip_hash() == Some(prev) {
        return Some(hub.tip_height().unwrap_or(0).saturating_add(1));
    }
    // Confirmed ancestor (tip−1 / deeper): competing headers often attach to a
    // non-tip parent that is not yet in the RAM height map. height_of_hash is
    // best-chain only — orphan prevs stay None (peer batch_prev can fill).
    if let Ok(Some(h)) = hub.query.height_of_hash(&prev.to_byte_array()) {
        return Some(h.0.saturating_add(1));
    }
    None
}
