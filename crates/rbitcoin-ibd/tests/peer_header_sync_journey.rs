// Header-sync pins. Each chapter drives the IBD loop's own functions and
// checks the getheaders, getdata, shutdown, datadir header, or status line
// a peer or operator would see.

use rbitcoin_ibd::ibd::{
    apply_confirm_reject, apply_headers_event, assign_work_ordered, candidate_tip, candidate_work,
    drain_ready_peer_and_body_events, forget_walk_peer, header_poll, header_status_view,
    install_origin, load_origin, log_progress_tick, need_ready_headroom, note_block_inv,
    note_reservation, origin_input, read_progress_published, send_getheaders, settle_walk_peer,
    solicit_track, spawn_header_thread, take_header_ask, AssignDepth, ConfirmRejectClass,
    GetdataWire, HeaderPoll, HeaderPollIn, IbdWorkState, LoopStats, PeerCmd, PeerEvent, PeerSlot,
    RejectParent, StatusClock, StatusSnap, ORDERED_HEADERS_SOFT_CAP,
};

use bitcoin::block::Header;
use bitcoin::hashes::Hash;
use bitcoin::{BlockHash, CompactTarget, TxMerkleNode};
use rbitcoin_net::seeds::AddrMan;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU32, AtomicU64};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::mpsc;

fn mine(prev: BlockHash, n: u32) -> Header {
    let mut h = Header {
        version: bitcoin::block::Version::from_consensus(4),
        prev_blockhash: prev,
        merkle_root: TxMerkleNode::from_byte_array([n as u8; 32]),
        time: 1_600_000_000 + n,
        bits: CompactTarget::from_consensus(0x207f_ffff),
        nonce: n,
    };
    rbitcoin_consensus::grind_regtest_pow(&mut h);
    h
}

fn chain_of(mut prev: BlockHash, n: u32) -> Vec<Header> {
    let mut out = Vec::with_capacity(n as usize);
    for i in 1..=n {
        let h = mine(prev, i);
        prev = h.block_hash();
        out.push(h);
    }
    out
}

fn slot_at(id: usize, ip: Ipv4Addr, height: u32) -> (PeerSlot, mpsc::UnboundedReceiver<PeerCmd>) {
    let (cmd_tx, rx) = mpsc::unbounded_channel();
    let task = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .spawn(async {});
    let addr = SocketAddr::new(IpAddr::V4(ip), 8333);
    let (requested, solicited_bytes, solicited_ms) = solicit_track();
    (
        PeerSlot {
            rpc_id: None,
            id,
            addr,
            net: rbitcoin_net::NetAddr::from_socket(addr),
            cmd_tx,
            in_flight: Default::default(),
            requested,
            headers_asks: Default::default(),
            solicited_bytes,
            solicited_ms,
            open_block_bytes: Arc::new(AtomicU64::new(0)),
            any_rx_ms: Arc::new(AtomicU64::new(0)),
            getdata_wire: GetdataWire::new(),
            peer_height: height,
            connected_ms: 1,
            first_data_ms: 0,
            bytes_rx_total: Arc::new(AtomicU64::new(0)),
            rate: Default::default(),
            chain: Default::default(),
            conn_type: rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
            block_download_paused_until: None,
            late_answers: Default::default(),
            alive: true,
            task,
        },
        rx,
    )
}

fn slot(id: usize, height: u32) -> (PeerSlot, mpsc::UnboundedReceiver<PeerCmd>) {
    slot_at(id, Ipv4Addr::new(10, 9, 0, id as u8), height)
}

fn hub_pair(
    label: &str,
) -> (
    rbitcoin_query::testutil::TempDir,
    rbitcoin_net::chain::ChainHub,
) {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled(label);
    hub.ensure_genesis().unwrap();
    (dir, hub)
}

fn fresh(
    label: &str,
    height: u32,
) -> (
    rbitcoin_query::testutil::TempDir,
    rbitcoin_net::chain::ChainHub,
    IbdWorkState,
    mpsc::UnboundedReceiver<PeerCmd>,
) {
    let (dir, hub) = hub_pair(label);
    let (s0, rx) = slot(0, height);
    let st = IbdWorkState::new(vec![s0], hub.tip_hash(), hub.tip_height());
    (dir, hub, st, rx)
}

fn poll_in(live: usize, headroom: bool, lag: u32, min_cache: usize, fan: usize) -> HeaderPollIn {
    HeaderPollIn {
        live,
        need_ready_headroom: headroom,
        lag,
        min_cache,
        fan,
    }
}

/// The coordination loop's header arm: ask, latch, or leave the peer alone.
fn drive_poll(st: &mut IbdWorkState, hub: &rbitcoin_net::chain::ChainHub, poll: HeaderPollIn) {
    match header_poll(st, poll) {
        HeaderPoll::Ask => {
            let _ = send_getheaders(st, hub);
        }
        HeaderPoll::LatchDone => {
            st.headers_done = true;
        }
        HeaderPoll::Wait => {}
    }
}

fn took_getheaders(rx: &mut mpsc::UnboundedReceiver<PeerCmd>) -> bool {
    matches!(rx.try_recv(), Ok(PeerCmd::GetHeaders { .. }))
}

fn locator_of(rx: &mut mpsc::UnboundedReceiver<PeerCmd>) -> Vec<BlockHash> {
    match rx.try_recv() {
        Ok(PeerCmd::GetHeaders { locator }) => locator,
        Ok(_) => panic!("expected getheaders, got another command"),
        Err(_) => panic!("expected getheaders, channel was empty"),
    }
}

fn status_line(st: &IbdWorkState, hub: &rbitcoin_net::chain::ChainHub) -> String {
    let view = header_status_view(st, hub);
    let snap = StatusSnap {
        peers: st.slots.iter().filter(|s| s.alive).count(),
        horizon: view.horizon,
        hole: 0,
        header_origin: view.origin,
        header_height: view.height,
        header_stored: view.stored,
        header_queue: view.queue,
        header_work_ok: view.work_ok,
        header_walk: view.walk,
        header_quiet: view.quiet,
        confirm_hold: None,
    };
    rbitcoin_log::capture_logs(true);
    let published = read_progress_published(hub.query.as_ref());
    let mut clock = StatusClock::new(published.tip.unwrap_or(0), Instant::now());
    log_progress_tick(
        &mut clock,
        &snap,
        &published,
        (0, 0, 0),
        0,
        0,
        Instant::now(),
    );
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    logs.into_iter()
        .map(|(_, msg)| msg)
        .collect::<Vec<_>>()
        .join("\n")
}

fn plant_origin(st: &mut IbdWorkState, hub: &rbitcoin_net::chain::ChainHub) {
    let input = origin_input(st, hub);
    let loaded = load_origin(hub, &input);
    install_origin(st, hub, loaded);
}

fn fill_soft_queue(st: &mut IbdWorkState) {
    st.ordered.clear();
    st.ordered_set.clear();
    for i in 0..ORDERED_HEADERS_SOFT_CAP {
        let mut raw = [0xab; 32];
        raw[..4].copy_from_slice(&(i as u32).to_le_bytes());
        let placeholder = BlockHash::from_byte_array(raw);
        st.ordered.push_back(placeholder);
        st.ordered_set.insert(placeholder);
    }
}

/// Retarget every 20 headers. Look-ahead batches are not in the header store,
/// so a later fork has to keep the period header it saw.
fn arm_retarget(hub: &mut rbitcoin_net::chain::ChainHub) {
    hub.params.btc.no_pow_retargeting = false;
    hub.params.btc.allow_min_difficulty_blocks = false;
    let spacing = hub.params.btc.pow_target_spacing;
    hub.params.btc.pow_target_timespan = spacing.saturating_mul(20);
}

fn mine_bits(prev: BlockHash, n: u32, time: u32, bits: CompactTarget, salt: u8) -> Header {
    let mut merkle = [salt; 32];
    merkle[28..32].copy_from_slice(&n.to_le_bytes());
    let mut h = Header {
        version: bitcoin::block::Version::from_consensus(4),
        prev_blockhash: prev,
        merkle_root: TxMerkleNode::from_byte_array(merkle),
        time,
        bits,
        nonce: 0,
    };
    rbitcoin_consensus::grind_regtest_pow(&mut h);
    h
}

fn chain_time(genesis_time: u32, spacing: u32, height: u32) -> u32 {
    genesis_time.saturating_add(spacing.saturating_mul(height))
}

fn bits_for(
    hub: &rbitcoin_net::chain::ChainHub,
    genesis: &Header,
    prior: &[Header],
    height: u32,
    time: u32,
    parent: &Header,
) -> CompactTarget {
    let interval = hub.params.difficulty_adjustment_interval();
    let period_first = if interval > 0 && height.is_multiple_of(interval) {
        let start = height - interval;
        if start == 0 {
            Some(rbitcoin_consensus::PeriodFirst::of(genesis))
        } else {
            prior
                .get((start as usize) - 1)
                .map(rbitcoin_consensus::PeriodFirst::of)
        }
    } else {
        None
    };
    rbitcoin_consensus::next_work_bits(
        &hub.params,
        height,
        parent.bits,
        parent.time,
        time,
        period_first,
        |_| None,
    )
    .expect("difficulty bits")
}

fn extend_chain(
    hub: &rbitcoin_net::chain::ChainHub,
    genesis: &Header,
    prior: &[Header],
    extra: u32,
    salt: u8,
) -> Vec<Header> {
    let spacing = hub.params.btc.pow_target_spacing as u32;
    let mut all = prior.to_vec();
    let mut parent = prior.last().copied().unwrap_or(*genesis);
    let start = prior.len() as u32;
    let mut out = Vec::with_capacity(extra as usize);
    for n in 1..=extra {
        let height = start + n;
        let time = chain_time(genesis.time, spacing, height);
        let bits = bits_for(hub, genesis, &all, height, time, &parent);
        let hdr = mine_bits(parent.block_hash(), height, time, bits, salt);
        all.push(hdr);
        out.push(hdr);
        parent = hdr;
    }
    out
}

/// One accepted header, then an empty download queue, so the walk sits above
/// the stored tip while the ordered-height mark says the path is already there.
/// One stored header, recorded before the walk has an origin, so the origin
/// load lifts the candidate without a checkpoint. The queue is then a full
/// window of placeholders whose tail is the confirmed tip: a later ask is
/// ahead of that path and is not filled from the header index.
fn walk_ahead_of_store(st: &mut IbdWorkState, hub: &rbitcoin_net::chain::ChainHub) -> BlockHash {
    let gen = hub.tip_hash().unwrap();
    let hdr = mine(gen, 1);
    let hash = hdr.block_hash();
    apply_headers_event(st, hub, 0, vec![hdr]);
    plant_origin(st, hub);
    fill_soft_queue(st);
    let tail = st.ordered.back().copied().expect("soft-cap queue");
    st.hash_height.insert(tail, 0);
    st.max_ordered_height = u32::MAX;
    hash
}

fn two_peer_walk(
    label: &str,
    h0: u32,
    first_ms0: u64,
    h1: u32,
    first_ms1: u64,
    with_origin: bool,
) -> (
    rbitcoin_query::testutil::TempDir,
    rbitcoin_net::chain::ChainHub,
    IbdWorkState,
    mpsc::UnboundedReceiver<PeerCmd>,
    mpsc::UnboundedReceiver<PeerCmd>,
) {
    let (dir, hub) = hub_pair(label);
    let (mut p0, rx0) = slot(0, h0);
    p0.first_data_ms = first_ms0;
    p0.connected_ms = 1;
    let (mut p1, rx1) = slot(1, h1);
    p1.first_data_ms = first_ms1;
    p1.connected_ms = 1;
    let mut st = IbdWorkState::new(vec![p0, p1], hub.tip_hash(), hub.tip_height());
    if with_origin {
        plant_origin(&mut st, &hub);
    }
    (dir, hub, st, rx0, rx1)
}

fn drive_walk_poll(
    label: &str,
    peer_height: Option<u32>,
    max_ordered: u32,
    poll: HeaderPollIn,
) -> (bool, bool) {
    let (_dir, hub, mut st, mut rx) = fresh(label, peer_height.unwrap_or(0));
    walk_ahead_of_store(&mut st, &hub);
    st.slots[0].peer_height = peer_height.unwrap_or_else(|| st.header_walk.tip_height());
    st.max_ordered_height = max_ordered;
    drive_poll(&mut st, &hub, poll);
    (took_getheaders(&mut rx), st.headers_done)
}

#[test]
fn header_poll_latch_and_cache_gate_matrix() {
    // Empty path with no peer ahead latches; a later advertisement waits.
    let (_dir, hub, mut st, mut rx) = fresh("sync-latch", 0);
    drive_poll(&mut st, &hub, poll_in(0, false, 0, 10, 0));
    st.slots[0].peer_height = 100_000;
    drive_poll(&mut st, &hub, poll_in(0, false, 0, 10, 1));
    assert!(!took_getheaders(&mut rx));

    // A latched header sync does not ask again; an idle lane with no pending
    // challenge does not ask either.
    for latched in [true, false] {
        let (_dir, hub, mut st, mut rx) = fresh("poll-idle", 100_000);
        st.headers_done = latched;
        let poll = if latched {
            poll_in(5, false, 3, 10, 1)
        } else {
            poll_in(0, false, 0, 10, 0)
        };
        drive_poll(&mut st, &hub, poll);
        assert!(!took_getheaders(&mut rx), "latched={latched}");
    }

    // Empty queue below the walk does not latch.
    let (_asked, done) =
        drive_walk_poll("poll-walk-empty", Some(0), 0, poll_in(0, false, 0, 10, 0));
    assert!(!done, "a walk above the stored path is not caught up");

    let cases = [
        (
            "empty-no-fan",
            0,
            u32::MAX,
            poll_in(0, false, 0, 10, 0),
            false,
        ),
        (
            "short-queue",
            0,
            u32::MAX,
            poll_in(5, false, 0, 10, 0),
            true,
        ),
        ("full-cache", 0, u32::MAX, poll_in(5, false, 0, 5, 0), false),
        ("full-lag", 0, u32::MAX, poll_in(10, false, 3, 5, 0), true),
        (
            "full-headroom",
            0,
            u32::MAX,
            poll_in(10, true, 0, 5, 0),
            true,
        ),
        (
            "full-taller",
            100_000,
            u32::MAX,
            poll_in(10, false, 0, 5, 0),
            true,
        ),
        ("full-lookahead", 0, 0, poll_in(10, false, 0, 5, 0), true),
    ];
    for (name, peer_h, max_ord, poll, want_ask) in cases {
        let (asked, _) = drive_walk_poll(name, Some(peer_h), max_ord, poll);
        assert_eq!(asked, want_ask, "case {name}");
    }
}

#[test]
fn header_poll_soft_cap_boundary_matrix() {
    let cap = ORDERED_HEADERS_SOFT_CAP;
    let cases = [
        (
            "cap-lag",
            Some(0),
            u32::MAX,
            poll_in(cap, false, 1, 1, 0),
            false,
        ),
        (
            "above-cap-lag",
            Some(0),
            u32::MAX,
            poll_in(cap + 1, false, 1, 1, 0),
            false,
        ),
        (
            "cap-headroom",
            Some(0),
            u32::MAX,
            poll_in(cap, true, 0, 1, 0),
            true,
        ),
        (
            "cap-taller",
            Some(100_000),
            u32::MAX,
            poll_in(cap, false, 0, 1, 0),
            true,
        ),
        (
            "cap-lookahead",
            Some(0),
            0,
            poll_in(cap, false, 1, 1, 0),
            true,
        ),
        (
            "peer-level",
            None,
            u32::MAX,
            poll_in(cap, false, 0, 1, 0),
            false,
        ),
    ];
    for (name, peer_h, max_ord, poll, want_ask) in cases {
        let (asked, _) = drive_walk_poll(name, peer_h, max_ord, poll);
        assert_eq!(asked, want_ask, "case {name}");
    }

    // With no checkpoint yet, a full queue still asks when bodies want headroom.
    let (_dir, hub, mut st, mut rx) = fresh("ck-head", 0);
    walk_ahead_of_store(&mut st, &hub);
    st.slots[0].peer_height = 0;
    st.max_ordered_height = u32::MAX;
    let headroom = need_ready_headroom(true, st.header_walk.has_checkpoints());
    drive_poll(&mut st, &hub, poll_in(cap, headroom, 0, 1, 0));
    assert!(took_getheaders(&mut rx));
}

#[test]
fn locator_checkpoints_and_successor_ask() {
    // Earlier checkpoint appears in the getheaders locator.
    let (_dir, hub, mut st, mut rx) = fresh("loc-ck", 100_000);
    plant_origin(&mut st, &hub);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = rx.try_recv();
    let gen = hub.tip_hash().unwrap();
    let first = mine(gen, 1);
    let first_hash = first.block_hash();
    apply_headers_event(&mut st, &hub, 0, vec![first]);
    while rx.try_recv().is_ok() {}
    assert!(send_getheaders(&mut st, &hub).unwrap());
    while rx.try_recv().is_ok() {}
    apply_headers_event(&mut st, &hub, 0, vec![mine(first_hash, 2)]);
    while rx.try_recv().is_ok() {}
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let locator = locator_of(&mut rx);
    assert!(locator.contains(&first_hash), "got {locator:?}");

    // 256 single-header checkpoints cap the locator at 8 walk hashes + tip.
    let (_dir, hub, mut st, mut rx) = fresh("loc-eight", 100_000);
    plant_origin(&mut st, &hub);
    let headers = chain_of(hub.tip_hash().unwrap(), 256);
    let early = headers[1].block_hash();
    for hdr in headers {
        apply_headers_event(&mut st, &hub, 0, vec![hdr]);
    }
    while rx.try_recv().is_ok() {}
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let locator = locator_of(&mut rx);
    assert!(locator.contains(&early), "got {locator:?}");
    assert_eq!(locator.len(), 9, "got {locator:?}");

    // Nothing indexed at tip+1 asks the peer with getheaders.
    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("next-h");
    let (s0, mut rx) = slot(0, 50_000);
    let mut st = IbdWorkState::new(vec![s0], None, None);
    st.record_height(BlockHash::from_byte_array([0x11; 32]), 0);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(took_getheaders(&mut rx));
}

#[test]
fn full_header_window_soft_cap_gate() {
    let (_dir, hub, mut st, mut rx) = fresh("batch-under", 500_000);
    let headers = chain_of(
        hub.tip_hash().unwrap(),
        rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32,
    );
    apply_headers_event(&mut st, &hub, 0, headers.clone());
    assert!(
        took_getheaders(&mut rx),
        "a full header window under the soft cap asks for the next window"
    );

    let (_dir, hub, mut st, mut rx) = fresh("batch-cap", 500_000);
    let pad = ORDERED_HEADERS_SOFT_CAP - rbitcoin_net::codec::MAX_HEADERS_RESULTS;
    for i in 0..pad {
        let mut raw = [0u8; 32];
        raw[..4].copy_from_slice(&(i as u32).to_le_bytes());
        st.ordered_set.insert(BlockHash::from_byte_array(raw));
    }
    apply_headers_event(&mut st, &hub, 0, headers);
    assert!(
        !took_getheaders(&mut rx),
        "a full window that lands on the soft cap does not ask for more"
    );
}

#[test]
fn ctrl_headers_are_applied_while_the_header_thread_has_room() {
    let (_dir, hub) = hub_pair("drain-room");
    let hub = Arc::new(hub);
    let (s0, _rx) = slot(0, 10);
    let mut st = IbdWorkState::new(vec![s0], hub.tip_hash(), hub.tip_height());
    let (tx, rx) = mpsc::channel(1);
    st.header_cmd = Some(tx.clone());
    let shared = Arc::new(Mutex::new(st));
    let join = spawn_header_thread(Arc::clone(&shared), Arc::clone(&hub), rx);
    let gen = hub.tip_hash().unwrap();
    let hdr = mine(gen, 7);
    let hash = hdr.block_hash();
    let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel();
    ctrl_tx
        .send(PeerEvent::Headers {
            peer: 0,
            headers: vec![hdr],
        })
        .unwrap();
    let (body_tx, mut body_rx) = mpsc::unbounded_channel();
    let mut book = AddrMan::new();
    let local = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    {
        let mut st = shared.lock().unwrap();
        drain_ready_peer_and_body_events(
            &mut st,
            hub.as_ref(),
            &mut body_rx,
            &mut ctrl_rx,
            &AtomicU32::new(0),
            &LoopStats::default(),
            &mut book,
            local,
            None,
        )
        .unwrap();
        st.header_cmd = None;
    }
    drop(tx);
    drop(ctrl_tx);
    drop(body_tx);
    join.join().unwrap();
    assert!(
        hub.header_of(&hash).is_some(),
        "a headers message is written while the header thread still has room"
    );
}

#[test]
fn a_mutated_block_drops_the_sender_not_its_neighbor() {
    let (_dir, hub) = hub_pair("punish-or");
    let (neighbor, _neighbor_rx) = slot_at(1, Ipv4Addr::new(10, 1, 1, 1), 10);
    let (sender, mut sender_rx) = slot_at(2, Ipv4Addr::new(10, 1, 1, 2), 10);
    let mut st = IbdWorkState::new(vec![neighbor, sender], hub.tip_hash(), hub.tip_height());
    let hash = BlockHash::from_byte_array([0x44; 32]);
    apply_confirm_reject(
        &mut st,
        1,
        hash,
        ConfirmRejectClass::SoftWire(rbitcoin_ibd::ibd::SoftWireKind::Mutated),
        "bad-txnmrklroot",
        &hub,
        1,
        None,
        Some(2),
        RejectParent::default(),
    );
    assert!(
        matches!(sender_rx.try_recv(), Ok(PeerCmd::Shutdown)),
        "the sender of a mutated block is dropped"
    );
    assert!(st.slots[0].alive, "the neighbor stays connected");
}

#[test]
fn a_batched_consensus_reject_does_not_reget_the_first_hash() {
    let (_dir, hub, mut st, mut rx) = fresh("cascade-and", 20);
    let hash = BlockHash::from_byte_array([0x55; 32]);
    st.record_height(hash, 50);
    st.densify_scan_lo = 100;
    st.body.mark_pending(hash);
    apply_confirm_reject(
        &mut st,
        50,
        hash,
        ConfirmRejectClass::ConsensusInvalid,
        "consensus: bad-txns",
        &hub,
        2,
        None,
        None,
        RejectParent {
            hash: Some(BlockHash::from_byte_array([0x01; 32])),
            unreadable: false,
        },
    );
    let stats = LoopStats::default();
    let cfg = rbitcoin_ibd::ibd::IbdConfig::for_test();
    assign_work_ordered(&mut st, &hub, &cfg, &stats, AssignDepth::Full, None);
    assert!(
        !took_getdata(&mut rx),
        "a two-block consensus wave does not ask again for the first hash"
    );
}

fn took_getdata(rx: &mut mpsc::UnboundedReceiver<PeerCmd>) -> bool {
    matches!(rx.try_recv(), Ok(PeerCmd::GetData { .. }))
}

#[test]
fn walk_peer_settle_keeps_or_retires_by_origin_queue_and_floor() {
    // Reply that grows the ordered queue keeps the fast peer on the walk.
    let (_dir, hub, mut st, mut fast_rx, _slow_rx) =
        two_peer_walk("settle-grow", 100_000, 2, 100_000, 0, true);
    let before = st.ordered.len();
    let tip = candidate_tip(&st);
    let dummy = BlockHash::from_byte_array([0x61; 32]);
    st.ordered.push_back(dummy);
    st.ordered_set.insert(dummy);
    settle_walk_peer(&mut st, &hub, 0, tip, before, None, 1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(took_getheaders(&mut fast_rx));

    // Before the origin is known, a short reply does not move the ask.
    let (_dir, hub, mut st, mut ra, _rb) =
        two_peer_walk("settle-origin", 100_000, 2, 100_000, 0, false);
    settle_walk_peer(&mut st, &hub, 0, None, 0, None, 1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(took_getheaders(&mut ra));

    // Work equal to the milestone floor is not below the floor, so the fast peer retires.
    let (_dir, mut hub, mut st, mut fast_rx, mut slow_rx) =
        two_peer_walk("floor-eq", 100_000, 2, 100_000, 80, true);
    let work = candidate_work(&st);
    hub.milestone = rbitcoin_consensus::Milestone {
        height: 1,
        anchor: Some(rbitcoin_consensus::MilestoneAnchor {
            hash: hub.tip_hash().unwrap(),
            min_work_be: work,
        }),
    };
    let tip = candidate_tip(&st);
    let queued = st.ordered.len();
    settle_walk_peer(&mut st, &hub, 0, tip, queued, None, 1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(took_getheaders(&mut slow_rx));
    assert!(fast_rx.try_recv().is_err());

    // A short reply to our own block-inv challenge retires that peer.
    let (_dir, hub, mut st, mut fast_rx, mut slow_rx) =
        two_peer_walk("settle-ch", 100_000, 2, 100_000, 80, true);
    challenge_answered(&mut st, &hub, 0, &mut fast_rx);
    let tip = candidate_tip(&st);
    let queued = st.ordered.len();
    settle_walk_peer(&mut st, &hub, 0, tip, queued, None, 1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(took_getheaders(&mut slow_rx));
    assert!(fast_rx.try_recv().is_err());
}

#[test]
fn status_line_tracks_proven_and_unproven_walk() {
    let (_dir, mut hub, mut st, _rx) = fresh("quiet-and", 0);
    hub.milestone = rbitcoin_consensus::Milestone {
        height: 1,
        anchor: Some(rbitcoin_consensus::MilestoneAnchor {
            hash: hub.tip_hash().unwrap(),
            min_work_be: [0xff; 32],
        }),
    };
    plant_origin(&mut st, &hub);
    let line = status_line(&st, &hub);
    assert!(
        line.contains("phase=write") || line.contains("phase=walk"),
        "an unproved origin is still in progress: {line}"
    );
    assert!(!line.contains("headers done"), "{line}");

    let (_dir, hub, mut st, _rx) = fresh("quiet-not", 0);
    st.header_walk.prove_through(0);
    let line = status_line(&st, &hub);
    assert!(line.contains("headers done"), "{line}");
}

#[test]
fn block_getdata_skips_the_reserved_header_peer() {
    let (_dir, hub) = hub_pair("peers-le");
    let (a, mut ra) = slot(0, 10);
    let (b, mut rb) = slot(1, 10);
    let mut st = IbdWorkState::new(vec![a, b], hub.tip_hash(), hub.tip_height());
    st.slots[0].peer_height = 100_000;
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = ra.try_recv();
    let hash = BlockHash::from_byte_array([0x72; 32]);
    st.record_height(hash, 40);
    st.body.mark_missing(hash);
    st.reorg.register_explore([hash], None);
    let stats = LoopStats::default();
    let cfg = rbitcoin_ibd::ibd::IbdConfig::for_test();
    assign_work_ordered(&mut st, &hub, &cfg, &stats, AssignDepth::Full, None);
    assert!(
        matches!(rb.try_recv(), Ok(PeerCmd::GetData { .. })),
        "block getdata goes to the peer that is not serving headers"
    );
    assert!(
        ra.try_recv().is_err(),
        "the reserved header peer does not also get the block"
    );
}

/// A block inv opened a challenge and the reply has arrived, so the lane is
/// clear and the challenge is waiting to be judged.
fn challenge_answered(
    st: &mut IbdWorkState,
    hub: &rbitcoin_net::chain::ChainHub,
    peer: usize,
    rx: &mut mpsc::UnboundedReceiver<PeerCmd>,
) {
    note_block_inv(st, peer);
    assert!(send_getheaders(st, hub).unwrap());
    assert!(took_getheaders(rx), "the block inv asks that peer");
    let _ = take_header_ask(st, peer);
}

#[test]
fn walk_forgetting_and_non_beating_challenge_replies() {
    // Forgetting another peer keeps a pending block-inv challenge on its sender.
    let (_dir, hub, mut st, mut challenged_rx, mut other_rx) =
        two_peer_walk("forget-ch", 100_000, 80, 100_000, 2, true);
    note_block_inv(&mut st, 0);
    forget_walk_peer(&mut st, 1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(took_getheaders(&mut challenged_rx));
    assert!(other_rx.try_recv().is_err());

    // Forgetting another peer keeps the reserved header peer.
    let (_dir, hub, mut st, mut slow_rx, mut fast_rx) =
        two_peer_walk("forget-res", 100_000, 80, 0, 2, true);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(took_getheaders(&mut slow_rx));
    apply_headers_event(&mut st, &hub, 0, vec![mine(hub.tip_hash().unwrap(), 1)]);
    while slow_rx.try_recv().is_ok() {}
    st.slots[1].peer_height = 100_000;
    forget_walk_peer(&mut st, 1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(took_getheaders(&mut slow_rx));
    assert!(fast_rx.try_recv().is_err());

    // Non-beating challenge replies (equal work, same tip, same tip+work) and
    // forgetting an unrelated peer while a challenge is open all retire peer 0.
    for (label, same_tip, same_work, forget_other) in [
        ("beat-ge", false, true, false),
        ("beat-or", true, false, false),
        ("beat-not", true, true, false),
        ("forget-open", true, true, true),
    ] {
        let (_dir, hub, mut st, mut fast_rx, mut slow_rx) =
            two_peer_walk(label, 100_000, 2, 100_000, 80, true);
        let tip_before = if same_tip {
            candidate_tip(&st)
        } else {
            Some(BlockHash::from_byte_array([0x22; 32]))
        };
        let work_before = if same_work {
            candidate_work(&st)
        } else {
            [0u8; 32]
        };
        challenge_answered(&mut st, &hub, 0, &mut fast_rx);
        if forget_other {
            forget_walk_peer(&mut st, 1);
        }
        note_reservation(&mut st, &hub, 0, tip_before, work_before);
        assert!(send_getheaders(&mut st, &hub).unwrap(), "{label}");
        assert!(took_getheaders(&mut slow_rx), "{label}");
        assert!(fast_rx.try_recv().is_err(), "{label}");
    }
}

#[test]
fn side_header_writes_distinguish_short_forks_from_unlinked_and_off_walk() {
    // Unlinked batch off a stored side header is still written without dropping the peer.
    let (_dir, hub, mut st, _rx) = fresh("sup-or", 100_000);
    plant_origin(&mut st, &hub);
    let side = mine(hub.tip_hash().unwrap(), 7);
    hub.ensure_headers_batch(&[side]).unwrap();
    let side_hash = side.block_hash();
    st.record_height(side_hash, 1);
    let before = hub.query.store().header_count();
    apply_headers_event(
        &mut st,
        &hub,
        0,
        vec![mine(side_hash, 8), mine(side_hash, 9)],
    );
    assert!(st.slots[0].alive);
    assert_eq!(hub.query.store().header_count(), before + 2);

    // Short fork off a side header on the walk is not stored and does not drop the peer.
    let (_dir, hub, mut st, _rx) = fresh("sup-and", 100_000);
    plant_origin(&mut st, &hub);
    let side = mine(hub.tip_hash().unwrap(), 4);
    hub.ensure_headers_batch(&[side]).unwrap();
    let side_hash = side.block_hash();
    st.record_height(side_hash, 1);
    let before = hub.query.store().header_count();
    apply_headers_event(&mut st, &hub, 0, vec![mine(side_hash, 5)]);
    assert_eq!(hub.query.store().header_count(), before);
    assert!(st.slots[0].alive);

    // Stored parent not on the walk path is extended normally.
    let (_dir, hub, mut st, _rx) = fresh("sup-or2", 100_000);
    plant_origin(&mut st, &hub);
    let side = mine(hub.tip_hash().unwrap(), 6);
    hub.ensure_headers_batch(&[side]).unwrap();
    let side_hash = side.block_hash();
    st.record_height(side_hash, 1);
    st.height_to_hash.remove(&1);
    let before = hub.query.store().header_count();
    apply_headers_event(&mut st, &hub, 0, vec![mine(side_hash, 11)]);
    assert_eq!(hub.query.store().header_count(), before + 1);
    assert!(st.slots[0].alive);
}

/// A lighter fork off an unstored look-ahead checkpoint retargets from that
/// checkpoint's period header. Dropping the snap makes the next period's
/// `nBits` uncomputable, and the peer is disconnected.
#[test]
fn a_fork_retarget_uses_the_challenger_period() {
    let (_dir, mut hub, mut st, mut rx) = fresh("chal-diff", 100_000);
    arm_retarget(&mut hub);
    let gen_hash = hub.tip_hash().unwrap();
    let genesis = hub.header_of(&gen_hash).unwrap();
    plant_origin(&mut st, &hub);
    fill_soft_queue(&mut st);
    assert_eq!(
        hub.best_header_height(),
        0,
        "peer height is not a local header"
    );
    let main_a = extend_chain(&hub, &genesis, &[], 20, 1);
    let main_b = extend_chain(&hub, &genesis, &main_a, 10, 1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(
        took_getheaders(&mut rx),
        "the look-ahead ask goes to the peer"
    );
    apply_headers_event(&mut st, &hub, 0, main_a.clone());
    assert!(st.slots[0].alive, "the first look-ahead window is accepted");
    assert_eq!(hub.best_header_height(), 20);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(
        took_getheaders(&mut rx),
        "the next look-ahead ask goes to the peer"
    );
    apply_headers_event(&mut st, &hub, 0, main_b);
    assert!(
        st.slots[0].alive,
        "the second look-ahead window is accepted"
    );
    assert_eq!(hub.best_header_height(), 30);
    // The download path names a different header at the period height than the
    // checkpoint that opened that period. The store fallback would retarget
    // from this decoy; the challenger snap must keep the checkpoint header.
    let period = main_a[19];
    let parent = main_a[18];
    let decoy = mine_bits(
        parent.block_hash(),
        20,
        period.time.saturating_add(2_000_000),
        period.bits,
        9,
    );
    // Look-ahead past the soft cap is a checkpoint, so the parent row is not
    // there until this test writes the chain the decoy hangs off.
    hub.ensure_headers_batch(&main_a).unwrap();
    hub.ensure_headers_batch(&[decoy]).unwrap();
    st.record_height(decoy.block_hash(), 20);
    let fork_a = extend_chain(&hub, &genesis, &main_a, 10, 2);
    apply_headers_event(&mut st, &hub, 0, fork_a.clone());
    assert!(
        st.slots[0].alive,
        "a lighter fork off the first checkpoint stays on that peer"
    );
    let fork_b = extend_chain(&hub, &genesis, &[&main_a[..], &fork_a[..]].concat(), 10, 2);
    apply_headers_event(&mut st, &hub, 0, fork_b);
    assert!(
        st.slots[0].alive,
        "the retarget on that fork uses the checkpoint period, so the peer stays"
    );
}

#[test]
fn unsolicited_or_single_peer_empty_headers_do_not_exit_ibd() {
    use crate::Mine;
    use rbitcoin_ibd::ibd::exit::ibd_caught_up;
    use rbitcoin_ibd::ibd::header_walk::expire_header_ask;

    let (_dir, hub) = hub_pair("empty-headers-gate");
    let hub = Arc::new(hub);
    let op_true = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(2, op_true.clone(), vec![]).unwrap();
    let tip = hub.tip_height().unwrap();
    let tip_hash = hub.tip_hash().unwrap();

    let (mut honest, mut honest_rx) = slot(0, 500);
    honest.first_data_ms = 80;
    honest.connected_ms = 1;
    let (mut attacker, mut attacker_rx) = slot(1, 500);
    attacker.first_data_ms = 2;
    attacker.connected_ms = 1;
    let mut st = IbdWorkState::new(vec![honest, attacker], Some(tip_hash), Some(tip));

    let ask_empty =
        |st: &mut IbdWorkState, peer_id: usize, rx: &mut mpsc::UnboundedReceiver<PeerCmd>| {
            if st.header_walk.walk.peer != Some(peer_id) {
                assert!(send_getheaders(st, &hub).unwrap());
            }
            assert!(took_getheaders(rx));
            apply_headers_event(st, &hub, peer_id, vec![]);
        };

    for _ in 0..4 {
        apply_headers_event(&mut st, &hub, 1, vec![]);
    }
    assert!(
        !st.headers_done,
        "unsolicited empty headers must not latch headers_done"
    );
    assert_eq!(st.empty_header_streak, 0);
    assert!(
        !ibd_caught_up(&st, tip),
        "unsolicited empty headers must not exit IBD while peers advertise higher heights"
    );

    ask_empty(&mut st, 1, &mut attacker_rx);
    assert!(!st.headers_done);
    assert!(!ibd_caught_up(&st, tip));
    // Resume after streak 1 opened a walk ask on the honest peer; expire it
    // once so the attacker's block-inv challenges take the walk lane instead.
    assert_eq!(st.header_walk.walk.peer, Some(0));
    assert!(took_getheaders(&mut honest_rx));
    assert_eq!(expire_header_ask(&mut st), Some(0));

    for _ in 0..3 {
        note_block_inv(&mut st, 1);
        ask_empty(&mut st, 1, &mut attacker_rx);
        assert!(
            !st.headers_done,
            "repeated solicited empty replies from one peer must not latch while another peer is unconfirmed"
        );
        assert!(
            !ibd_caught_up(&st, tip),
            "one peer answering empty repeatedly must not exit IBD while honest peer is ahead"
        );
    }

    ask_empty(&mut st, 0, &mut honest_rx);
    assert!(
        st.headers_done,
        "distinct solicited peers all answering empty latches headers_done"
    );
    assert!(
        ibd_caught_up(&st, tip),
        "IBD completes once every distinct live peer confirms empty at the tip"
    );

    let time = hub.tip_header().unwrap().time + 1;
    let next = rbitcoin_consensus::mine_regtest_paying(tip_hash, time, 3, op_true, vec![]);
    note_block_inv(&mut st, 0);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(took_getheaders(&mut honest_rx));
    apply_headers_event(&mut st, &hub, 0, vec![next.header]);
    hub.accept_block(next).unwrap();
    let tip = hub.tip_height().unwrap();
    st.ordered.clear();
    st.ordered_set.clear();
    st.max_ready_height = tip;
    assert!(!st.headers_done, "a new header clears the empty latch");

    for _ in 0..2 {
        if st.header_walk.walk.peer == Some(0) {
            assert!(took_getheaders(&mut honest_rx));
            assert_eq!(expire_header_ask(&mut st), Some(0));
        }
        note_block_inv(&mut st, 1);
        ask_empty(&mut st, 1, &mut attacker_rx);
    }
    assert!(
        !st.headers_done,
        "empty-peer memory must reset after headers advance"
    );
    assert!(!ibd_caught_up(&st, tip));
}

#[test]
fn late_probe_and_old_tip_empty_headers_do_not_retire_peer_above_floor() {
    use crate::Mine;
    use rbitcoin_ibd::ibd::exit::ibd_caught_up;
    use rbitcoin_ibd::ibd::header_walk::{expire_header_ask, headers_complete};

    let (_dir, hub) = hub_pair("empty-late-probe-old-tip");
    let hub = Arc::new(hub);
    let op_true = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(2, op_true.clone(), vec![]).unwrap();
    let tip = hub.tip_height().unwrap();
    let tip_hash = hub.tip_hash().unwrap();

    let (mut p0, mut rx0) = slot(0, 500);
    p0.first_data_ms = 2;
    p0.connected_ms = 1;
    let (mut p1, mut rx1) = slot(1, 500);
    p1.first_data_ms = 80;
    p1.connected_ms = 1;
    let (mut p2, mut rx2) = slot(2, 500);
    p2.first_data_ms = 120;
    p2.connected_ms = 1;
    let mut st = IbdWorkState::new(vec![p0, p1, p2], Some(tip_hash), Some(tip));
    plant_origin(&mut st, &hub);
    assert!(st.header_walk.proven, "walk is above the work floor");

    let ask_peer =
        |st: &mut IbdWorkState, peer_id: usize, rx: &mut mpsc::UnboundedReceiver<PeerCmd>| {
            if st.header_walk.walk.peer != Some(peer_id) {
                assert!(send_getheaders(st, &hub).unwrap());
            }
            assert!(took_getheaders(rx));
        };

    // A probe to peer 1 expires, then its delayed empty reply arrives. It must
    // not retire peer 1 or let headers_complete / ibd_caught_up exit IBD.
    st.header_walk.probe = Some(1);
    ask_peer(&mut st, 1, &mut rx1);
    assert_eq!(st.header_walk.probe_open, Some(1));
    assert_eq!(expire_header_ask(&mut st), None);
    apply_headers_event(&mut st, &hub, 1, vec![]);
    assert!(
        !st.header_walk.walk_quiet.contains(&1),
        "a delayed empty probe reply must not retire the peer from the walk"
    );

    // Peers 0 and 1 answer empty at tip 2 and retire; peer 2 is asked at tip 2
    // and its ask expires.
    ask_peer(&mut st, 0, &mut rx0);
    apply_headers_event(&mut st, &hub, 0, vec![]);
    ask_peer(&mut st, 1, &mut rx1);
    apply_headers_event(&mut st, &hub, 1, vec![]);
    assert!(st.header_walk.walk_quiet.contains(&0) && st.header_walk.walk_quiet.contains(&1));
    assert!(!headers_complete(&st, tip) && !ibd_caught_up(&st, tip));

    ask_peer(&mut st, 2, &mut rx2);
    assert_eq!(expire_header_ask(&mut st), Some(2));

    // Peer 0 advances the walk to tip 3 and retires at tip 3. Peer 2's delayed
    // empty reply from tip 2 must not retire peer 2 at tip 3.
    let time = hub.tip_header().unwrap().time + 1;
    let b3 = rbitcoin_consensus::mine_regtest_paying(tip_hash, time, 3, op_true, vec![]);
    let h3 = b3.header;
    note_block_inv(&mut st, 0);
    ask_peer(&mut st, 0, &mut rx0);
    apply_headers_event(&mut st, &hub, 0, vec![h3]);
    hub.accept_block(b3).unwrap();
    let tip3 = hub.tip_height().unwrap();
    st.ordered.clear();
    st.ordered_set.clear();
    st.max_ready_height = tip3;
    assert_eq!(st.header_walk.tip_hash(), Some(h3.block_hash()));

    ask_peer(&mut st, 0, &mut rx0);
    apply_headers_event(&mut st, &hub, 0, vec![]);
    assert!(st.header_walk.walk_quiet.contains(&0));
    if st.header_walk.walk.peer == Some(2) {
        assert!(took_getheaders(&mut rx2));
    }

    // Peer 2's delayed empty reply from old tip 2 arrives now. It must consume
    // only the old tip-2 ask, leaving peer 2 unretired at tip 3 (and its open
    // tip-3 ask, if sent, intact).
    apply_headers_event(&mut st, &hub, 2, vec![]);
    assert!(
        !st.header_walk.walk_quiet.contains(&2),
        "a delayed empty reply for an old walk tip must not retire the peer at the new tip"
    );
    assert!(!headers_complete(&st, tip3) && !ibd_caught_up(&st, tip3));

    // Answering the tip-3 ask with empty now retires peer 2 and completes IBD.
    if st.header_walk.walk.peer != Some(2) {
        ask_peer(&mut st, 2, &mut rx2);
    }
    apply_headers_event(&mut st, &hub, 2, vec![]);
    assert!(
        st.header_walk.walk_quiet.contains(&2)
            && headers_complete(&st, tip3)
            && ibd_caught_up(&st, tip3)
    );
}

#[test]
fn three_quiet_peers_relatch_headers_done_after_reset() {
    use crate::Mine;
    use rbitcoin_ibd::ibd::exit::ibd_caught_up;
    use rbitcoin_ibd::ibd::header_walk::arm_header_ask;

    let (_dir, hub) = hub_pair("empty-three-peer-relatch");
    let hub = Arc::new(hub);
    let op_true = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(2, op_true, vec![]).unwrap();
    let tip = hub.tip_height().unwrap();
    let tip_hash = hub.tip_hash().unwrap();

    let (mut p0, mut rx0) = slot(0, 500);
    p0.first_data_ms = 2;
    p0.connected_ms = 1;
    let (mut p1, mut rx1) = slot(1, 500);
    p1.first_data_ms = 20;
    p1.connected_ms = 1;
    let (mut p2, mut rx2) = slot(2, 500);
    p2.first_data_ms = 40;
    p2.connected_ms = 1;
    let mut st = IbdWorkState::new(vec![p0, p1, p2], Some(tip_hash), Some(tip));

    // Natural header cadence rotates across all three peers and latches
    // headers_done once every peer confirms empty.
    let mut asked_peers = Vec::new();
    for _ in 0..3 {
        if st.header_walk.walk.peer.is_none() {
            assert!(send_getheaders(&mut st, &hub).unwrap());
        }
        let peer = st.header_walk.walk.peer.expect("walk ask open");
        asked_peers.push(peer);
        match peer {
            0 => assert!(took_getheaders(&mut rx0)),
            1 => assert!(took_getheaders(&mut rx1)),
            2 => assert!(took_getheaders(&mut rx2)),
            other => panic!("unexpected peer {other}"),
        }
        apply_headers_event(&mut st, &hub, peer, vec![]);
    }
    asked_peers.sort_unstable();
    assert_eq!(asked_peers, vec![0, 1, 2]);
    assert!(
        st.headers_done,
        "natural header cadence must rotate across all three peers and latch headers_done"
    );
    assert!(ibd_caught_up(&st, tip));

    // When all three peers are already in walk_quiet (e.g. after a stall reset
    // when headers_complete is false), re-asking must still rotate and re-latch.
    st.header_walk.proven = false;
    st.headers_done = false;
    st.empty_header_streak = 0;
    let mut reasked = Vec::new();
    for _ in 0..3 {
        if st.headers_done {
            break;
        }
        if st.header_walk.walk.peer.is_none() {
            assert!(arm_header_ask(&mut st, &hub).unwrap());
        }
        let peer = st.header_walk.walk.peer.expect("walk ask open");
        reasked.push(peer);
        match peer {
            0 => assert!(took_getheaders(&mut rx0)),
            1 => assert!(took_getheaders(&mut rx1)),
            2 => assert!(took_getheaders(&mut rx2)),
            other => panic!("unexpected peer {other}"),
        }
        apply_headers_event(&mut st, &hub, peer, vec![]);
    }
    assert!(
        st.headers_done,
        "headers_done must re-latch when all three peers are already in walk_quiet (asked={reasked:?})"
    );
}

/// One live peer whose chain is genesis alone, and the walk installed at
/// genesis. The walk is proven only when genesis meets the `--min-chain-work`
/// floor.
struct GenesisWalk {
    _dir: rbitcoin_query::testutil::TempDir,
    hub: rbitcoin_net::chain::ChainHub,
    st: IbdWorkState,
    rx0: mpsc::UnboundedReceiver<PeerCmd>,
}

fn genesis_walk(
    label: &str,
    params: rbitcoin_consensus::ChainParams,
    floor: Option<[u8; 32]>,
    others: Vec<PeerSlot>,
) -> GenesisWalk {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    let hub = rbitcoin_net::chain::ChainHub::new(q, params, rbitcoin_consensus::Milestone::NONE);
    hub.ensure_genesis().unwrap();
    hub.set_minimum_chain_work(floor);
    assert_eq!(hub.tip_height(), Some(0));
    assert!(hub.milestone.anchor.is_none());
    let (s0, rx0) = slot(0, 0);
    let mut slots = vec![s0];
    slots.extend(others);
    let mut st = IbdWorkState::new(slots, hub.tip_hash(), hub.tip_height());
    plant_origin(&mut st, &hub);
    assert!(st.header_walk.origin);
    assert_eq!(st.header_walk.proven, floor.is_none());
    assert_eq!(st.header_walk.tip_height(), 0);
    GenesisWalk {
        _dir: dir,
        hub,
        st,
        rx0,
    }
}

/// The IBD loop's header poll on an empty path with no peer ahead.
fn genesis_poll(w: &mut GenesisWalk) {
    match header_poll(&w.st, poll_in(0, false, 0, 4096, 0)) {
        HeaderPoll::Ask => {
            send_getheaders(&mut w.st, &w.hub).unwrap();
        }
        HeaderPoll::LatchDone => w.st.headers_done = true,
        HeaderPoll::Wait => {}
    }
}

/// Peer 0 is asked for headers at genesis and answers empty, then the poll
/// latches header sync.
fn genesis_peer_answers_empty(w: &mut GenesisWalk) {
    genesis_poll(w);
    assert!(took_getheaders(&mut w.rx0), "peer 0 is asked at genesis");
    apply_headers_event(&mut w.st, &w.hub, 0, vec![]);
    genesis_poll(w);
    assert!(w.st.headers_done);
}

#[test]
fn genesis_peer_exit_waits_for_answers_and_work_floor() {
    use rbitcoin_ibd::ibd::exit::ibd_caught_up;

    // Regtest default floor (None): an unanswered peer at genesis is asked
    // rather than latched, holds exit even if headers_done is forced, and ends
    // IBD once it answers empty.
    let regtest_floor = rbitcoin_consensus::params::default_min_chain_work_be(
        rbitcoin_primitives::Network::Regtest,
    );
    let mut w = genesis_walk(
        "genesis-peer-asked",
        rbitcoin_consensus::ChainParams::regtest(),
        regtest_floor,
        Vec::new(),
    );
    assert!(matches!(
        header_poll(&w.st, poll_in(0, false, 0, 4096, 0)),
        HeaderPoll::Ask
    ));
    assert!(send_getheaders(&mut w.st, &w.hub).unwrap());
    assert!(took_getheaders(&mut w.rx0));
    w.st.headers_done = true;
    assert!(!ibd_caught_up(&w.st, 0));
    apply_headers_event(&mut w.st, &w.hub, 0, vec![]);
    assert!(ibd_caught_up(&w.st, 0));

    // Fresh regtest walk using the poll cadence ends IBD once peer 0 answers empty.
    let mut w = genesis_walk(
        "genesis-peer-regtest",
        rbitcoin_consensus::ChainParams::regtest(),
        regtest_floor,
        Vec::new(),
    );
    genesis_peer_answers_empty(&mut w);
    assert!(ibd_caught_up(&w.st, 0));

    // Testnet4 has a non-zero work floor, so genesis stays unproven and holds
    // IBD after empty replies (which rewind and re-ask instead of latching).
    let floor = rbitcoin_consensus::params::default_min_chain_work_be(
        rbitcoin_primitives::Network::Testnet4,
    );
    assert!(floor.is_some());
    let mut w = genesis_walk(
        "genesis-peer-testnet4",
        rbitcoin_consensus::ChainParams::testnet4(),
        floor,
        Vec::new(),
    );
    genesis_poll(&mut w);
    assert!(took_getheaders(&mut w.rx0));
    apply_headers_event(&mut w.st, &w.hub, 0, vec![]);
    assert!(!w.st.header_walk.proven);
    assert!(!w.st.headers_done);
    assert!(!ibd_caught_up(&w.st, 0));

    // A departed taller peer leaves max_peer_height=1, yet the live genesis peer ends IBD.
    let (mut gone, _rx) = slot(1, 1);
    gone.alive = false;
    let mut w = genesis_walk(
        "genesis-peer-departed",
        rbitcoin_consensus::ChainParams::regtest(),
        None,
        vec![gone],
    );
    genesis_peer_answers_empty(&mut w);
    assert_eq!(w.st.max_peer_height, 1);
    assert!(ibd_caught_up(&w.st, 0));

    // A live taller peer is asked first, then the genesis peer, before IBD ends.
    let (taller, mut rx1) = slot(1, 1);
    let mut w = genesis_walk(
        "genesis-peer-taller",
        rbitcoin_consensus::ChainParams::regtest(),
        None,
        vec![taller],
    );
    genesis_poll(&mut w);
    assert!(took_getheaders(&mut rx1));
    w.st.headers_done = true;
    assert!(!ibd_caught_up(&w.st, 0));
    apply_headers_event(&mut w.st, &w.hub, 1, vec![]);
    assert!(!ibd_caught_up(&w.st, 0));
    w.st.headers_done = false;
    genesis_poll(&mut w);
    assert!(took_getheaders(&mut w.rx0));
    apply_headers_event(&mut w.st, &w.hub, 0, vec![]);
    genesis_poll(&mut w);
    assert!(w.st.headers_done);
    assert!(ibd_caught_up(&w.st, 0));
}

fn assert_unanchored_off_path_and_hold(st: &mut IbdWorkState, hub: &rbitcoin_net::chain::ChainHub) {
    use rbitcoin_ibd::ibd::header_walk::{note_off_path, OFF_PATH_HEADER_BUDGET};
    use rbitcoin_ibd::ibd::progress::{StatusBoard, UnprovenHoldWhy};
    use rbitcoin_ibd::ibd::publish_status_snap;

    for n in 0..OFF_PATH_HEADER_BUDGET {
        let mut raw = [0u8; 32];
        raw[..4].copy_from_slice(&n.to_le_bytes());
        assert!(!note_off_path(st, hub, 0, BlockHash::from_byte_array(raw)));
    }
    let mut over = [0u8; 32];
    over[4] = 1;
    assert!(note_off_path(st, hub, 0, BlockHash::from_byte_array(over)));
    let board = StatusBoard::new();
    st.header_walk.tip.height = 10;
    publish_status_snap(st, hub, &board, true);
    let hold = board
        .snap
        .lock()
        .unwrap()
        .confirm_hold
        .expect("hold below --min-chain-work");
    assert!(matches!(hold.why, UnprovenHoldWhy::Work(pct) if pct < 100));
}

#[test]
fn min_chain_work_floor_governs_walk_without_milestone_anchor() {
    use crate::Mine;
    use rbitcoin_ibd::ibd::exit::ibd_caught_up;
    use rbitcoin_ibd::ibd::header_walk::{below_floor, header_status_view, headers_complete};

    // 1. Unanchored hub (`--milestone 0`, explicit `--milestone`, or Testnet4)
    // with a min-chain-work floor above the confirmed tip must stay unproven
    // and must not exit IBD early when taller peers go quiet or disconnect.
    let (_dir, hub) = hub_pair("min-work-without-anchor");
    let hub = Arc::new(hub);
    let op_true = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(2, op_true.clone(), vec![]).unwrap();
    let tip = hub.tip_height().unwrap();
    let tip_hash = hub.tip_hash().unwrap();
    let tip_work = hub.chain_work().unwrap().to_be_bytes();
    let mut floor = tip_work;
    floor[31] = floor[31].saturating_add(6);
    hub.set_minimum_chain_work(Some(floor));
    assert!(hub.milestone.anchor.is_none());

    // Above genesis, zero lag permits tip-follow even while the walk is unproven.
    let (peer, _rx) = slot(0, tip);
    let mut equal = IbdWorkState::new(vec![peer], Some(tip_hash), Some(tip));
    plant_origin(&mut equal, &hub);
    assert!(!equal.header_walk.proven);
    assert!(!headers_complete(&equal, tip));
    assert!(ibd_caught_up(&equal, tip));

    let (p0, mut rx0) = slot(0, 500);
    let (p1, mut rx1) = slot(1, 500);
    let mut st = IbdWorkState::new(vec![p0, p1], Some(tip_hash), Some(tip));
    plant_origin(&mut st, &hub);

    assert!(below_floor(&hub, &st.header_walk.tip_work()));
    assert!(!st.header_walk.proven);
    assert!(!header_status_view(&st, &hub).quiet);

    // Short replies below --min-chain-work retire both taller peers into
    // walk_quiet via the shipped batch path, and losing all peers also clears
    // wants_lookahead. Neither may satisfy headers_complete or ibd_caught_up.
    let short_next = mine(tip_hash, 1);
    apply_headers_event(&mut st, &hub, 0, vec![short_next]);
    apply_headers_event(&mut st, &hub, 1, vec![short_next]);
    assert!(st.header_walk.walk_quiet.contains(&0) && st.header_walk.walk_quiet.contains(&1));
    assert!(!headers_complete(&st, tip) && !ibd_caught_up(&st, tip));
    assert!(!header_status_view(&st, &hub).quiet);
    st.slots[0].alive = false;
    st.slots[1].alive = false;
    assert!(!headers_complete(&st, tip) && !ibd_caught_up(&st, tip));

    // Empty replies stay on the below-floor rewind path instead of latching headers_done.
    st.slots[0].alive = true;
    st.slots[1].alive = true;
    st.header_walk.walk_quiet.clear();
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let first = st.header_walk.walk.peer.expect("first walk ask");
    let asked_rx = if first == 0 { &mut rx0 } else { &mut rx1 };
    assert!(took_getheaders(asked_rx));
    apply_headers_event(&mut st, &hub, first, vec![]);
    assert!(!st.headers_done && !ibd_caught_up(&st, tip));

    // Mine one block above the walk base (still below floor) so a spent byte
    // lead publishes a Work hold instead of NoAnchor, and check off-path cap.
    hub.mine(1, op_true.clone(), vec![]).unwrap();
    assert_unanchored_off_path_and_hold(&mut st, &hub);

    // Once chain work reaches --min-chain-work, the walk proves and can exit
    // once no taller peer extends it.
    hub.mine(2, op_true, vec![]).unwrap();
    let tip2 = hub.tip_height().unwrap();
    let tip2_hash = hub.tip_hash().unwrap();
    let (p2, _rx2) = slot(0, 500);
    let mut st2 = IbdWorkState::new(vec![p2], Some(tip2_hash), Some(tip2));
    plant_origin(&mut st2, &hub);
    assert!(!below_floor(&hub, &st2.header_walk.tip_work()) && st2.header_walk.proven);
    st2.header_walk.walk_quiet.insert(0);
    assert!(headers_complete(&st2, tip2) && ibd_caught_up(&st2, tip2));

    // 2. When both milestone.anchor and --min-chain-work are set, below_floor
    // enforces the higher of the two in either direction.
    let (_dir2, mut hub_both) = hub_pair("min-work-above-anchor");
    let low_work = hub_both.chain_work().unwrap().to_be_bytes();
    let mut higher = low_work;
    higher[31] = higher[31].saturating_add(4);
    hub_both.milestone = rbitcoin_consensus::Milestone {
        height: 0,
        anchor: Some(rbitcoin_consensus::MilestoneAnchor {
            hash: hub_both.tip_hash().unwrap(),
            min_work_be: low_work,
        }),
    };
    hub_both.set_minimum_chain_work(Some(higher));
    assert!(below_floor(&hub_both, &low_work) && !below_floor(&hub_both, &higher));
    hub_both.milestone.anchor.as_mut().unwrap().min_work_be = higher;
    hub_both.set_minimum_chain_work(Some(low_work));
    assert!(below_floor(&hub_both, &low_work) && !below_floor(&hub_both, &higher));
}
