use crate::Mine;
use bitcoin::block::Header;
use bitcoin::hashes::Hash;
use bitcoin::BlockHash;
use bitcoin::CompactTarget;
use bitcoin::Work;
use rbitcoin_ibd::ibd::events::apply_peer_event;
use rbitcoin_ibd::ibd::header_walk::*;
use rbitcoin_ibd::ibd::peer_io::{solicit_track, PeerCmd, PeerEvent, PeerSlot};
use rbitcoin_ibd::ibd::state::IbdWorkState;
use rbitcoin_ibd::ibd::ORDERED_HEADERS_SOFT_CAP;
use rbitcoin_net::chain::ChainHub;
use rbitcoin_net::tip_accept::run_on_tip_accept;
use std::time::{Duration, Instant};

use rbitcoin_net::seeds::AddrMan;

use bitcoin::TxMerkleNode;
use rbitcoin_consensus::testutil::{op_true_out, seal_merkle};
use rbitcoin_ibd::ibd::events::take_confirm_events;
use rbitcoin_ibd::ibd::peer_io::ibd_mono_ms;
use rbitcoin_ibd::ibd::state::InflightReq;
use rbitcoin_ibd::ibd::state::MutatedCopies;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::Ordering;
use std::sync::atomic::{AtomicU32, AtomicU64};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

fn mine(prev: BlockHash, n: u32) -> Header {
    let mut h = Header {
        version: bitcoin::block::Version::from_consensus(4),
        prev_blockhash: prev,
        merkle_root: TxMerkleNode::from_byte_array([n as u8; 32]),
        time: 1_600_000_000 + n,
        bits: CompactTarget::from_consensus(0x207fffff),
        nonce: n,
    };
    rbitcoin_consensus::grind_regtest_pow(&mut h);
    h
}

fn single_slot_state(gen: BlockHash) -> (IbdWorkState, mpsc::UnboundedReceiver<PeerCmd>) {
    let (s0, rx0) = slot(0);
    (IbdWorkState::new(vec![s0], Some(gen), Some(0)), rx0)
}

fn pop_ordered_front(st: &mut IbdWorkState) -> BlockHash {
    let dropped = st.ordered.pop_front().unwrap();
    st.ordered_set.remove(&dropped);
    dropped
}

fn hw_hub(label: &str) -> (rbitcoin_query::testutil::TempDir, ChainHub, BlockHash) {
    let (dir, hub) = super::tiny_genesis_hub(label);
    let gen = hub.tip_hash().unwrap();
    (dir, hub, gen)
}

fn milestone(height: u32, hash: BlockHash, min_work_be: [u8; 32]) -> rbitcoin_consensus::Milestone {
    rbitcoin_consensus::Milestone {
        height,
        anchor: Some(rbitcoin_consensus::MilestoneAnchor { hash, min_work_be }),
    }
}

/// A header with a zero/failed target is never stored or marked low-work,
/// drops both the active walk peer and a probed peer so the next peer walks,
/// and `pow_linked` rejects broken parent links and invalid PoW.
#[test]
fn failed_target_header_drops_sender_and_pow_linked_rejects_bad_chains() {
    use rbitcoin_ibd::ibd::events::{plan_header_batch, HeaderPlan};

    let zero_target = |gen: Header| Header {
        version: bitcoin::block::Version::from_consensus(4),
        prev_blockhash: gen.block_hash(),
        merkle_root: TxMerkleNode::from_byte_array([9; 32]),
        time: gen.time.saturating_add(1),
        bits: CompactTarget::from_consensus(0),
        nonce: 1,
    };

    // 1. Short zero-target batch is neither stored nor treated as low-work quiet.
    let (_dir, hub, mut st, gen) = opened("unproven-zero-bits", true);
    let before = hub.query.store().header_count();
    let (_mark, plan) = plan_header_batch(&mut st, &hub, 0, vec![zero_target(gen)]);
    assert_eq!(hub.query.store().header_count(), before);
    assert!(!matches!(plan, HeaderPlan::Store { .. }));
    assert!(!st.header_walk.walk_quiet.contains(&0));

    // 2. Active walk peer sending a failed-target header is dropped; peer 1 takes the walk.
    let (_dir, hub, mut st, gen) = opened("unproven-bad-pow-next-peer", true);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(st.header_walk.reserved, Some(0));
    let before = hub.query.store().header_count();
    apply(&mut st, &hub, 0, vec![zero_target(gen)]);
    assert_eq!(hub.query.store().header_count(), before);
    assert!(!st.header_walk.walk_quiet.contains(&0));
    assert!(!st.slots[0].alive);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(
        (st.header_walk.reserved, st.header_walk.walk.peer),
        (Some(1), Some(1))
    );

    // 3. Probed peer sending a failed-target header is dropped; peer 0 stays reserved.
    let (_dir, hub, mut st, gen) = opened("unproven-bad-pow-probe", true);
    st.header_walk.reserved = Some(0);
    st.header_walk.probe_open = Some(1);
    st.header_walk.probe_after = Some((0, gen.block_hash()));
    note_lane(&mut st, 1);
    let before = hub.query.store().header_count();
    apply(&mut st, &hub, 1, vec![zero_target(gen)]);
    assert_eq!(hub.query.store().header_count(), before);
    assert!(!st.slots[1].alive && st.slots[0].alive);
    assert_ne!(st.header_walk.challenge, Some(1));
    assert!(st.header_walk.probe_open.is_none());
    assert!(!st.header_walk.walk_quiet.contains(&1));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(
        (st.header_walk.reserved, st.header_walk.walk.peer),
        (Some(0), Some(0))
    );

    // 4. `pow_linked` accepts valid chains and rejects broken links or bad PoW.
    let a = mine(BlockHash::from_byte_array([0; 32]), 1);
    let b = mine(a.block_hash(), 2);
    let c = mine(b.block_hash(), 3);
    assert!(pow_linked(&[a, b, c]) && pow_linked(&[a]));
    assert!(!pow_linked(&[a, b, mine(a.block_hash(), 9)]));
    let mut bad_pow = c;
    bad_pow.bits = CompactTarget::from_consensus(0x1d00ffff);
    assert!(!pow_linked(&[a, b, bad_pow]));
}

/// A confirmed header whose `bits` decode to a zero target leaves
/// `chain_work` all-ones. Each walk sum that starts there saturates on the
/// next header instead of overflowing.
#[test]
fn walk_sums_saturate_past_a_zero_target_confirmed_header() {
    let (_dir, hub) = super::tiny_genesis_hub("header-walk-zero-target");
    let mut prev = hub.tip_hash().unwrap();
    for h in 1..=3 {
        let b = rbitcoin_consensus::mine_empty_regtest(prev, 1_600_000_000 + 100 * h, h);
        hub.accept_block(b.clone()).unwrap();
        prev = b.block_hash();
    }
    let (parent_fk, parent) = hub
        .query
        .header_at_height(rbitcoin_primitives::Height(1))
        .unwrap()
        .unwrap();
    let mut bad = rbitcoin_store::HeaderRecord {
        prev_fk: parent_fk,
        bits: 0,
        ..parent.clone()
    };
    bad.hash = rbitcoin_store::block_header_hash(
        bad.version,
        &parent.hash,
        &bad.merkle_root,
        bad.timestamp,
        bad.bits,
        bad.nonce,
    );
    let bad_fk = hub.query.put_header(&bad).unwrap();
    hub.query
        .store()
        .confirmed
        .set(
            &rbitcoin_store::ClassCWrite::new(),
            rbitcoin_primitives::Height(2),
            bad_fk,
        )
        .unwrap();
    hub.test_clear_chain_work_prefix();
    let saturated = Work::from_be_bytes([0xff; 32]);
    assert_eq!(hub.chain_work().unwrap(), saturated);

    let tip = hub.tip_hash().unwrap();
    let next = mine(tip, 1_000);
    let (tip_fk, _) = hub
        .query
        .get_header_by_hash(tip.as_byte_array())
        .unwrap()
        .unwrap();
    hub.query
        .put_header(&rbitcoin_store::HeaderRecord {
            prev_fk: tip_fk,
            version: next.version.to_consensus(),
            timestamp: next.time,
            bits: next.bits.to_consensus(),
            nonce: next.nonce,
            merkle_root: next.merkle_root.to_byte_array(),
            hash: next.block_hash().to_byte_array(),
            ..rbitcoin_store::HeaderRecord::default()
        })
        .unwrap();
    let mut walk = WalkTip {
        hash: Some(tip),
        height: 3,
        work: saturated,
        ..WalkTip::default()
    };
    assert!(push_header(&mut walk, &hub, &next));
    assert_eq!(walk.work, saturated, "push_header");

    let mut st = IbdWorkState::new(Vec::new(), Some(tip), Some(3));
    st.height_to_hash.insert(4, next.block_hash());
    let anchor = StoredAnchor {
        height: 3,
        hash: tip,
        work: saturated,
        diff: DiffSnap::default(),
    };
    let folded = fold_stored_anchor(&st, &hub, anchor, 4, next.block_hash());
    assert_eq!(
        folded.map(|(w, _)| w),
        Some(saturated),
        "fold_stored_anchor"
    );

    let loaded = load_origin(
        &hub,
        &OriginInput {
            already: false,
            height: 3,
            hash: Some(tip),
            ordered_empty: false,
            queue_tail: None,
            next_hashes: vec![(4, next.block_hash())],
            milestone_height: 0,
            milestone_hash: None,
        },
    );
    assert_eq!(loaded.work, saturated, "load_origin");

    st.header_walk.origin = true;
    assert!(
        !short_below_floor(&st, &hub, &[next]),
        "saturated work after the batch is not under the floor"
    );
}

fn slot(id: usize) -> (PeerSlot, mpsc::UnboundedReceiver<PeerCmd>) {
    let (cmd_tx, rx) = mpsc::unbounded_channel();
    let task = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .spawn(async {});
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 9, 0, id as u8)), 8333);
    (
        PeerSlot {
            rpc_id: None,
            id,
            addr,
            net: rbitcoin_net::NetAddr::from_socket(addr),
            cmd_tx,
            in_flight: Default::default(),
            requested: solicit_track().0,
            headers_asks: Default::default(),
            solicited_bytes: solicit_track().1,
            solicited_ms: solicit_track().2,
            open_block_bytes: Arc::new(AtomicU64::new(0)),
            any_rx_ms: Arc::new(AtomicU64::new(0)),
            getdata_wire: rbitcoin_ibd::ibd::peer_io::GetdataWire::new(),
            peer_height: 50_000,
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

/// Expire an actually-aged walk ask without waiting five wall-clock seconds.
fn expire_walk_ask_for(st: &mut IbdWorkState, peer: usize) -> Option<usize> {
    st.header_walk.reserved = Some(peer);
    note_lane(st, peer);
    st.header_walk.walk.at = Instant::now().checked_sub(LOOKAHEAD_ASK + Duration::from_secs(1));
    assert!(!lane_fresh(&st.header_walk.walk));
    expire_header_ask(st)
}

/// Solicited block progress grace boundaries, timeout role handoff, probe/challenge
/// timeouts, sole-peer fallback, and sustained silence disconnect across lanes.
#[test]
fn header_timeouts_grace_handoff_and_silence() {
    assert_header_timeout_grace_and_handoff();
    check_continued_header_silence();
}

fn assert_header_timeout_grace_and_handoff() {
    use rbitcoin_ibd::ibd::peer_io::{
        ibd_mono_ms, note_block_rx, note_read_progress, note_solicited_block,
    };

    // 1. Active solicited block download survives HEADER_MISS_DISCONNECT header timeouts.
    {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (mut downloading, mut rx) = slot(0);
        downloading.task = runtime.spawn(std::future::pending::<()>());
        let (requested, bytes, ms) = solicit_track();
        downloading.requested = requested;
        downloading.solicited_bytes = bytes;
        downloading.solicited_ms = ms;
        let mut st = IbdWorkState::new(vec![downloading], None, None);
        let owed = BlockHash::from_byte_array([0xa5; 32]);
        st.slots[0].track_insert(owed);
        st.slots[0].getdata_wire.queue(1);
        st.slots[0].getdata_wire.wrote(1, ibd_mono_ms());
        st.inflight.insert(owed, InflightReq::new(0));
        st.body.mark_missing(owed);
        rbitcoin_ibd::ibd::peer_io::wait_past_mono_sentinel();
        for miss in 0..HEADER_MISS_DISCONNECT {
            let delivered = BlockHash::from_byte_array([0x20 + miss; 32]);
            st.inflight.insert(delivered, InflightReq::new(0));
            let s = &mut st.slots[0];
            s.track_insert(delivered);
            s.getdata_wire.queue(1);
            s.getdata_wire.wrote(1, ibd_mono_ms());
            let mut progress_mark = 0;
            note_read_progress(
                &s.bytes_rx_total,
                &s.any_rx_ms,
                &mut progress_mark,
                1_000_000,
            );
            assert!(note_solicited_block(
                &s.requested,
                &s.solicited_bytes,
                &s.solicited_ms,
                &delivered,
                1_000_000
            ));
            s.track_remove(&delivered);
            st.inflight.remove(&delivered);
            note_block_rx(&mut st.slots, 0, 1_000_000);
            assert!(
                !st.slots[0].task.is_finished()
                    && st.slots[0].solicited_ms.load(Ordering::Relaxed) > 0
            );
            assert_eq!(st.slots[0].getdata_wire.unwritten(), 0);
            let _ = expire_walk_ask_for(&mut st, 0);
            if miss == 0 {
                assert!(st.slots[0].alive && st.header_walk.header_misses.get(&0) == Some(&1));
            }
        }
        let owns_block = st.slots[0].in_flight.contains(&owed)
            && st.inflight.get(&owed).is_some_and(|r| r.holds(0));
        let shutdown =
            std::iter::from_fn(|| rx.try_recv().ok()).any(|c| matches!(c, PeerCmd::Shutdown));
        assert!(
            st.slots[0].alive
                && owns_block
                && st.slots[0].requested_set().contains(&owed)
                && !shutdown
        );
    }

    // 2. Idle, ping-only, and punished peers disconnect; grace boundaries hold.
    {
        let now_ms = ibd_mono_ms();
        let (idle, mut rx) = slot(0);
        let mut st = IbdWorkState::new(vec![idle], None, None);
        assert_eq!(expire_walk_ask_for(&mut st, 0), Some(0));
        assert!(st.slots[0].alive);
        assert_eq!(expire_walk_ask_for(&mut st, 0), None);
        assert!(!st.slots[0].alive && matches!(rx.try_recv(), Ok(PeerCmd::Shutdown)));
        let (_rt1, peer, mut rx, _owed) = productive_block_peer(0, now_ms);
        peer.solicited_bytes.store(0, Ordering::Relaxed);
        let mut st = IbdWorkState::new(vec![peer], None, None);
        let _ = expire_walk_ask_for(&mut st, 0);
        let _ = expire_walk_ask_for(&mut st, 0);
        assert!(!st.slots[0].alive && matches!(rx.try_recv(), Ok(PeerCmd::Shutdown)));
        let (_rt2, peer, mut rx, _owed) = productive_block_peer(0, now_ms);
        assert!(header_timeout_has_block_progress(&peer, now_ms));
        let mut st = IbdWorkState::new(vec![peer], None, None);
        punish_header_peer(&mut st, 0);
        assert!(!st.slots[0].alive && matches!(rx.try_recv(), Ok(PeerCmd::Shutdown)));
        check_header_timeout_block_progress_grace();
    }

    assert_timeout_role_handoff();
}

fn assert_timeout_role_handoff() {
    // 3. Timeout hands header role off without releasing block work; probe/challenge/sole peer.
    {
        let now_ms = ibd_mono_ms();
        let (_dir, hub) = super::tiny_genesis_hub("header-timeout-handoff");
        let (_rt, mut peer, mut rx, owed) = productive_block_peer(0, now_ms);
        let (replacement, mut replacement_rx) = slot(1);
        peer.peer_height = 100_000;
        let mut st = IbdWorkState::new(vec![peer, replacement], hub.tip_hash(), Some(0));
        st.inflight.insert(owed, InflightReq::new(0));
        fill_queue(&mut st);
        assert_eq!(expire_walk_ask_for(&mut st, 0), Some(0));
        assert_eq!(expire_walk_ask_for(&mut st, 0), None);
        assert!(st.slots[0].alive && st.slots[0].in_flight.contains(&owed));
        assert!(st.inflight.get(&owed).is_some_and(|r| r.holds(0)));
        assert!(
            st.header_walk.header_timeout_peers.contains(&0)
                && !st.header_walk.walk_quiet.contains(&0)
        );
        assert_eq!(peer_horizon(&st), 100_000);
        assert_ne!(st.header_walk.reserved, Some(0));
        assert!(may_serve(&st, 0, &owed) && send_getheaders(&mut st, &hub).unwrap());
        assert_eq!(st.header_walk.walk.peer, Some(1));
        assert_eq!(drain_getheaders(&mut replacement_rx), 1);
        assert!(!std::iter::from_fn(|| rx.try_recv().ok()).any(|c| matches!(c, PeerCmd::Shutdown)));
        assert_eq!(take_header_ask(&mut st, 0), HeaderAsk::Late);
        assert!(
            !st.header_walk.header_misses.contains_key(&0)
                && !st.header_walk.header_timeout_peers.contains(&0)
        );
        assert_eq!(pick_header_peer(&st, 0, None), Some(0));
        st.header_walk.header_timeout_peers.insert(0);
        st.header_walk.header_misses.insert(0, 1);
        st.header_walk.emptied.insert(0);
        forget_walk_peer(&mut st, 0);
        assert!(
            !st.header_walk.header_timeout_peers.contains(&0)
                && !st.header_walk.header_misses.contains_key(&0)
                && !st.header_walk.emptied.contains(&0)
        );
        check_header_timeout_probe_and_sole_peer(&hub, now_ms);
    }
}

fn check_continued_header_silence() {
    for lane in ["walk", "probe", "challenge"] {
        for replacement in [false, true] {
            let (_runtime, peer, mut rx, owed) = productive_block_peer(0, ibd_mono_ms());
            let mut slots = vec![peer];
            if replacement {
                let (mut other, _rx) = slot(1);
                other.peer_height = 0;
                slots.push(other);
            }
            let mut st = IbdWorkState::new(slots, None, None);
            st.inflight.insert(owed, InflightReq::new(0));
            for miss in 1..=4 {
                st.slots[0]
                    .solicited_ms
                    .store(ibd_mono_ms(), Ordering::Relaxed);
                assert!(header_timeout_has_block_progress(
                    &st.slots[0],
                    ibd_mono_ms()
                ));
                if lane == "probe" {
                    st.header_walk.probe_open = Some(0);
                } else if lane == "challenge" {
                    st.header_walk.challenge_open = Some(0);
                    st.header_walk.challenge_external = true;
                }
                let _ = expire_walk_ask_for(&mut st, 0);
                if miss < 4 {
                    assert!(
                        st.slots[0].alive,
                        "{lane}, replacement={replacement}, miss={miss}"
                    );
                    assert_eq!(st.header_walk.header_misses.get(&0), Some(&miss));
                    assert!(st.inflight[&owed].holds(0));
                }
            }
            assert!(!st.slots[0].alive, "{lane}, replacement={replacement}");
            assert!(!st.inflight.contains_key(&owed));
            assert!(!wants_lookahead(&st));
            assert!(std::iter::from_fn(|| rx.try_recv().ok())
                .any(|command| matches!(command, PeerCmd::Shutdown)));
        }
    }
}

fn check_header_timeout_block_progress_grace() {
    // 3. Block-progress grace boundaries: solicited bytes, stall age, wire window, alive, finished task.
    let g_ms = 60_000;
    let (_rt3, mut gp, _rx, owed) = productive_block_peer(0, g_ms);
    assert!(header_timeout_has_block_progress(&gp, g_ms));
    gp.solicited_bytes.store(0, Ordering::Relaxed);
    assert!(!header_timeout_has_block_progress(&gp, g_ms));
    gp.solicited_bytes.store(1_000_000, Ordering::Relaxed);
    gp.solicited_ms
        .store(g_ms - HEADER_BLOCK_PROGRESS_GRACE_MS, Ordering::Relaxed);
    assert!(!header_timeout_has_block_progress(&gp, g_ms));
    gp.solicited_ms
        .store(g_ms - HEADER_BLOCK_PROGRESS_GRACE_MS + 1, Ordering::Relaxed);
    assert!(header_timeout_has_block_progress(&gp, g_ms));
    gp.getdata_wire.queue(1);
    assert!(!header_timeout_has_block_progress(&gp, g_ms));
    gp.getdata_wire.wrote(1, g_ms);
    assert!(header_timeout_has_block_progress(&gp, g_ms));
    gp.getdata_wire.disarm_window();
    assert!(!header_timeout_has_block_progress(&gp, g_ms));
    gp.getdata_wire.arm_window_if_closed(g_ms);
    gp.track_remove(&owed);
    assert!(!header_timeout_has_block_progress(&gp, g_ms));
    gp.track_insert(owed);
    gp.getdata_wire.wrote(1, g_ms);
    gp.alive = false;
    assert!(!header_timeout_has_block_progress(&gp, g_ms));

    let (rt4, mut finished, _rx, _owed) = productive_block_peer(0, g_ms);
    assert!(header_timeout_has_block_progress(&finished, g_ms));
    finished.task.abort();
    assert!(rt4.block_on(&mut finished.task).unwrap_err().is_cancelled());
    assert!(!header_timeout_has_block_progress(&finished, g_ms));
}

fn productive_block_peer(
    id: usize,
    now_ms: u64,
) -> (
    tokio::runtime::Runtime,
    PeerSlot,
    mpsc::UnboundedReceiver<PeerCmd>,
    BlockHash,
) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (mut peer, rx) = slot(id);
    peer.task = runtime.spawn(std::future::pending::<()>());
    let (requested, bytes, ms) = solicit_track();
    peer.requested = requested;
    peer.solicited_bytes = bytes;
    peer.solicited_ms = ms;
    let owed = BlockHash::from_byte_array([0xa5; 32]);
    peer.track_insert(owed);
    peer.getdata_wire.queue(1);
    peer.getdata_wire.wrote(1, now_ms.saturating_sub(1));
    peer.solicited_bytes.store(1_000_000, Ordering::Relaxed);
    peer.solicited_ms
        .store(now_ms.saturating_sub(1), Ordering::Relaxed);
    peer.bytes_rx_total.store(1_000_000, Ordering::Relaxed);
    peer.any_rx_ms.store(now_ms, Ordering::Relaxed);
    (runtime, peer, rx, owed)
}

fn check_header_timeout_probe_and_sole_peer(hub: &ChainHub, now_ms: u64) {
    // 2. Probe and challenge timeouts preserve productive block work.
    for probe in [true, false] {
        let (_rt, peer, mut rx, owed) = productive_block_peer(0, now_ms);
        let mut st = IbdWorkState::new(vec![peer], None, None);
        let _ = expire_walk_ask_for(&mut st, 0);
        if probe {
            st.header_walk.probe_open = Some(0);
        } else {
            st.header_walk.challenge_open = Some(0);
            st.header_walk.challenge_external = true;
        }
        let _ = expire_walk_ask_for(&mut st, 0);
        assert!(st.slots[0].alive && st.slots[0].in_flight.contains(&owed));
        assert!(
            st.header_walk.probe_open.is_none()
                && st.header_walk.challenge_open.is_none()
                && !st.header_walk.challenge_external
        );
        assert_ne!(st.header_walk.reserved, Some(0));
        assert!(!std::iter::from_fn(|| rx.try_recv().ok()).any(|c| matches!(c, PeerCmd::Shutdown)));
    }
    let (_rt, peer, _rx, owed) = productive_block_peer(0, now_ms);
    let mut st = IbdWorkState::new(vec![peer], None, None);
    st.inflight.insert(owed, InflightReq::new(0));
    st.header_walk.challenge_open = Some(0);
    let _ = expire_walk_ask_for(&mut st, 0);
    assert!(st.slots[0].alive && !st.header_walk.header_timeout_peers.contains(&0));
    assert_eq!(st.header_walk.header_misses.get(&0), Some(&1));
    assert!(st.inflight[&owed].is_racing(0) && st.slots[0].in_flight.contains(&owed));
    assert!(!st.header_walk.walk_quiet.contains(&0) && wants_lookahead(&st));

    // 3. Deprioritized sole block peer can still answer headers; external block inv pokes live peer only.
    let (_rt, peer, mut rx, owed) = productive_block_peer(0, now_ms);
    let mut sole = IbdWorkState::new(vec![peer], hub.tip_hash(), Some(0));
    fill_queue(&mut sole);
    let _ = expire_walk_ask_for(&mut sole, 0);
    let _ = expire_walk_ask_for(&mut sole, 0);
    assert!(
        sole.slots[0].alive
            && sole.header_walk.header_timeout_peers.contains(&0)
            && !sole.header_walk.walk_quiet.contains(&0)
    );
    assert!(wants_lookahead(&sole) && send_getheaders(&mut sole, hub).unwrap());
    assert_eq!(sole.header_walk.walk.peer, Some(0));
    assert!(sole.slots[0].in_flight.contains(&owed));
    assert!(matches!(rx.try_recv(), Ok(PeerCmd::GetHeaders { .. })) && rx.try_recv().is_err());

    let (s0, _rx0) = slot(0);
    let mut inv_st = IbdWorkState::new(vec![s0], None, None);
    assert!(note_external_block_inv(&mut inv_st));
    assert_eq!(inv_st.header_walk.challenge, Some(0));
    inv_st.slots[0].alive = false;
    inv_st.header_walk.challenge = None;
    assert!(!note_external_block_inv(&mut inv_st));
}

/// Fill an empty queue to the soft cap with dummy hashes. The full queue is
/// built once and cloned: filling 64,000 hashes costs each test tens of ms.
fn fill_queue(st: &mut IbdWorkState) {
    use rbitcoin_ibd::ibd::state::BlockHashSet;
    use std::collections::VecDeque;
    use std::sync::OnceLock;
    static FULL: OnceLock<(VecDeque<BlockHash>, BlockHashSet)> = OnceLock::new();
    let (ordered, set) = FULL.get_or_init(|| {
        let mut ordered = VecDeque::with_capacity(ORDERED_HEADERS_SOFT_CAP);
        let mut set = BlockHashSet::default();
        for i in 0..ORDERED_HEADERS_SOFT_CAP {
            let mut b = [0u8; 32];
            b[28..32].copy_from_slice(&(i as u32).to_le_bytes());
            let h = BlockHash::from_byte_array(b);
            ordered.push_back(h);
            set.insert(h);
        }
        (ordered, set)
    });
    assert!(st.ordered.is_empty(), "fill_queue fills an empty queue");
    st.ordered.clone_from(ordered);
    st.ordered_set.clone_from(set);
}

fn apply(st: &mut IbdWorkState, hub: &ChainHub, peer: usize, headers: Vec<Header>) {
    apply_peer_event(
        st,
        hub,
        PeerEvent::Headers { peer, headers },
        &AtomicU32::new(0),
        &mut AddrMan::new(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
        None,
    );
}

/// An empty reply to a walk ask this peer was sent at the current tip, with
/// every earlier ask to it already answered.
fn asked_empty(st: &mut IbdWorkState, hub: &ChainHub, peer: usize) {
    st.header_walk.asked_tips.remove(&peer);
    note_lane(st, peer);
    note_asked_tip(st, peer);
    apply(st, hub, peer, vec![]);
}

fn blocks_inv(st: &mut IbdWorkState, hub: &ChainHub, peer: usize, hashes: Vec<BlockHash>) {
    apply_peer_event(
        st,
        hub,
        PeerEvent::BlocksInv { peer, hashes },
        &AtomicU32::new(0),
        &mut AddrMan::new(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
        None,
    );
}

fn plant_on_queue(st: &mut IbdWorkState, hash: BlockHash, height: u32) {
    let old = st.ordered.pop_back().unwrap();
    st.ordered_set.remove(&old);
    st.ordered.push_back(hash);
    st.ordered_set.insert(hash);
    st.hash_height.insert(hash, height);
}

#[test]
fn lookahead_full_queue_quiet_peer_short_fork_and_reserved_inv() {
    let (_dir, hub, gen) = hw_hub("header-walk-lookahead");
    let good = mine(gen, 1);
    let fork = mine(gen, 2);

    // 1. Full queue checkpoints lookahead without writing a store row; stops when no peer is ahead.
    let (mut st, mut rx) = single_slot_state(gen);
    fill_queue(&mut st);
    assert!(!st.header_walk.has_checkpoints());
    let before = hub.query.store().header_count();
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = rx.try_recv();
    apply(&mut st, &hub, 0, vec![good]);
    assert_eq!(hub.query.store().header_count(), before);
    assert!(!st.ordered_set.contains(&good.block_hash()));
    assert_eq!(st.ordered.len(), ORDERED_HEADERS_SOFT_CAP);
    assert_eq!(
        (
            st.header_walk.checkpoints().len(),
            st.header_walk.tip_hash()
        ),
        (1, Some(good.block_hash()))
    );
    assert!(wants_lookahead(&st));
    let tip = st.header_walk.tip_height();
    st.max_peer_height = tip;
    assert!(wants_lookahead(&st));
    st.slots[0].peer_height = tip;
    assert!(!wants_lookahead(&st));

    // 2. Short lighter fork does not keep the walk asking.
    let (mut tall, mut trx) = slot(0);
    tall.peer_height = 100_000;
    let mut st_f = IbdWorkState::new(vec![tall], Some(gen), Some(0));
    fill_queue(&mut st_f);
    assert!(send_getheaders(&mut st_f, &hub).unwrap());
    let _ = trx.try_recv();
    apply(&mut st_f, &hub, 0, vec![good]);
    assert!(send_getheaders(&mut st_f, &hub).unwrap());
    let _ = trx.try_recv();
    apply(&mut st_f, &hub, 0, vec![fork]);
    assert_eq!(st_f.header_walk.tip_hash(), Some(good.block_hash()));
    assert!(!wants_lookahead(&st_f) && trx.try_recv().is_err());
    check_reserved_inv_and_quiet_peer(&hub, gen, good);
}

fn check_reserved_inv_and_quiet_peer(hub: &ChainHub, gen: BlockHash, good: Header) {
    // 3. Reserved peer's block inv still triggers a challenge & getheaders with a full queue.
    let (mut rpeer, mut rrx) = slot(0);
    rpeer.peer_height = 100;
    let mut st_r = IbdWorkState::new(vec![rpeer], Some(gen), Some(0));
    fill_queue(&mut st_r);
    assert!(send_getheaders(&mut st_r, hub).unwrap());
    assert_eq!(drain_getheaders(&mut rrx), 1);
    let _ = take_header_ask(&mut st_r, 0);
    assert_eq!(st_r.header_walk.reserved, Some(0));
    st_r.header_walk.tip.height = 100;
    assert!(!wants_lookahead(&st_r) && st_r.ordered.len() == ORDERED_HEADERS_SOFT_CAP);
    blocks_inv(
        &mut st_r,
        hub,
        0,
        vec![BlockHash::from_byte_array([7u8; 32])],
    );
    assert_eq!(st_r.header_walk.challenge, Some(0));
    assert!(matches!(
        header_poll(
            &st_r,
            HeaderPollIn {
                live: st_r.ordered_set.len(),
                need_ready_headroom: false,
                lag: 0,
                min_cache: 8192,
                fan: 0
            }
        ),
        HeaderPoll::Ask
    ));
    assert!(send_getheaders(&mut st_r, hub).unwrap());
    assert!(matches!(rrx.try_recv(), Ok(PeerCmd::GetHeaders { .. })));

    // 4. Taller peer unable to extend leaves the walk; new inv or redial re-arms it.
    let (mut quiet, mut qrx) = slot(0);
    quiet.peer_height = 100_000;
    let mut st_q = IbdWorkState::new(vec![quiet], Some(gen), Some(0));
    assert!(send_getheaders(&mut st_q, hub).unwrap());
    let _ = qrx.try_recv();
    apply(&mut st_q, hub, 0, vec![good]);
    assert_eq!(st_q.header_walk.tip_hash(), Some(good.block_hash()));
    assert!(wants_lookahead(&st_q));
    assert!(send_getheaders(&mut st_q, hub).unwrap());
    let _ = qrx.try_recv();
    apply(&mut st_q, hub, 0, vec![]);
    assert!(!wants_lookahead(&st_q) && qrx.try_recv().is_err());
    blocks_inv(&mut st_q, hub, 0, vec![good.block_hash()]);
    assert!(!wants_lookahead(&st_q) && qrx.try_recv().is_err());
    blocks_inv(
        &mut st_q,
        hub,
        0,
        vec![mine(good.block_hash(), 2).block_hash()],
    );
    assert!(wants_lookahead(&st_q) && send_getheaders(&mut st_q, hub).unwrap());
    assert!(matches!(qrx.try_recv(), Ok(PeerCmd::GetHeaders { .. })));
    apply(&mut st_q, hub, 0, vec![]);
    assert!(!wants_lookahead(&st_q));
    apply_peer_event(
        &mut st_q,
        hub,
        PeerEvent::Dead {
            peer: 0,
            reason: "drop".into(),
        },
        &AtomicU32::new(0),
        &mut AddrMan::new(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
        None,
    );
    st_q.slots[0].alive = true;
    assert!(wants_lookahead(&st_q));
}

/// False peer heights on restart and live walk: IBD exits once the false-height
/// peer fails to extend, and an honest peer's block inv still writes the next header.
#[test]
fn false_peer_height_exit_restart_and_stored_tip_block_inv() {
    let (_dir, hub) = super::tiny_genesis_hub("header-walk-false-height");
    let hub = Arc::new(hub);
    let op_true = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(2, op_true.clone(), vec![]).unwrap();
    let tip2 = hub.tip_height().unwrap();
    let tip2_hash = hub.tip_hash().unwrap();
    let time = hub.tip_header().unwrap().time + 1;
    hub.clock.set_mock((u64::from(time) + 10_000) as i64);
    let third =
        rbitcoin_consensus::mine_regtest_paying(tip2_hash, time, 3, op_true.clone(), vec![]);
    let third_hash = third.block_hash();
    let fourth = rbitcoin_consensus::mine_regtest_paying(third_hash, time + 1, 4, op_true, vec![]);

    // 1. Restarted tip exits once false-height peer returns empty.
    let (mut liar_r, mut liar_rrx) = slot(0);
    liar_r.peer_height = 100_000;
    let (mut honest_r, _hrx) = slot(1);
    honest_r.peer_height = tip2;
    let mut st_r = IbdWorkState::new(vec![liar_r, honest_r], Some(tip2_hash), Some(tip2));
    assert_eq!(st_r.max_peer_height, 100_000);
    assert!(send_getheaders(&mut st_r, &hub).unwrap());
    assert_eq!(drain_getheaders(&mut liar_rrx), 1);
    assert!(!rbitcoin_ibd::ibd::exit::ibd_caught_up(&st_r, tip2));
    apply(&mut st_r, &hub, 0, vec![]);
    assert!(!wants_lookahead(&st_r) && st_r.ordered.is_empty());
    assert!(rbitcoin_ibd::ibd::exit::ibd_caught_up(&st_r, tip2));
    assert_eq!(st_r.max_peer_height, 100_000);

    // 2. Block inv from peer at stored tip writes next header on a fresh hub.
    let (_dir2, hub2) = super::tiny_genesis_hub("header-walk-refill-at-tip");
    let hub2 = Arc::new(hub2);
    hub2.mine(2, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let t2_i = hub2.tip_height().unwrap();
    let h2_i = hub2.tip_hash().unwrap();
    let time_i = hub2.tip_header().unwrap().time + 1;
    hub2.clock.set_mock((u64::from(time_i) + 10_000) as i64);
    let next_i = rbitcoin_consensus::mine_regtest_paying(
        h2_i,
        time_i,
        3,
        bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        vec![],
    );
    let (mut liar_i, mut liar_irx) = slot(0);
    liar_i.peer_height = 100_000;
    let (mut honest_i, mut honest_irx) = slot(1);
    honest_i.peer_height = t2_i;
    let mut st_i = IbdWorkState::new(vec![liar_i, honest_i], Some(h2_i), Some(t2_i));
    assert!(send_getheaders(&mut st_i, &hub2).unwrap());
    assert_eq!(drain_getheaders(&mut liar_irx), 1);
    apply(&mut st_i, &hub2, 0, vec![]);
    assert!(!wants_lookahead(&st_i));
    blocks_inv(&mut st_i, &hub2, 1, vec![next_i.block_hash()]);
    assert!(send_getheaders(&mut st_i, &hub2).unwrap());
    assert_eq!(locator_front(&mut honest_irx), Some(h2_i));
    let before = hub2.query.store().header_count();
    apply(&mut st_i, &hub2, 1, vec![next_i.header]);
    assert_eq!(st_i.header_walk.tip_height(), t2_i + 1);
    assert!(
        st_i.ordered_set.contains(&next_i.block_hash())
            && hub2.query.store().header_count() > before
    );
    assert_eq!(drain_getheaders(&mut liar_irx), 0);
    assert!(!send_getheaders(&mut st_i, &hub2).unwrap());
    assert!(!rbitcoin_ibd::ibd::exit::ibd_caught_up(&st_i, t2_i));
    check_live_false_height_and_honest_inv(&hub, tip2_hash, third, fourth);
}

fn check_live_false_height_and_honest_inv(
    hub: &ChainHub,
    tip2_hash: BlockHash,
    third: bitcoin::Block,
    fourth: bitcoin::Block,
) {
    let third_hash = third.block_hash();
    // 3. Live walk advances to 3, liar retires on empty, honest inv at 4 unlatches catch-up.
    let (mut liar, mut liar_rx) = slot(0);
    liar.peer_height = 100_000;
    let (mut honest, mut honest_rx) = slot(1);
    honest.peer_height = 2;
    let mut st = IbdWorkState::new(vec![liar, honest], Some(tip2_hash), Some(2));
    assert_eq!(st.max_peer_height, 100_000);
    assert!(send_getheaders(&mut st, hub).unwrap());
    assert_eq!(drain_getheaders(&mut liar_rx), 1);
    assert_eq!(peer_horizon(&st), 100_000);
    apply(&mut st, hub, 0, vec![third.header]);
    assert_eq!(st.header_walk.tip_height(), 3);
    hub.accept_block(third).unwrap();
    assert_eq!(hub.tip_height(), Some(3));
    assert!(!rbitcoin_ibd::ibd::exit::ibd_caught_up(&st, 3));
    assert!(send_getheaders(&mut st, hub).unwrap());
    assert_eq!(drain_getheaders(&mut liar_rx), 1);
    apply(&mut st, hub, 0, vec![]);
    assert!(!wants_lookahead(&st));
    st.ordered.clear();
    st.ordered_set.clear();
    assert!(rbitcoin_ibd::ibd::exit::ibd_caught_up(&st, 3));
    assert_eq!((st.max_peer_height, peer_horizon(&st)), (100_000, 3));
    blocks_inv(&mut st, hub, 1, vec![fourth.block_hash()]);
    assert!(send_getheaders(&mut st, hub).unwrap());
    assert_eq!(locator_front(&mut honest_rx), Some(third_hash));
    assert_eq!(drain_getheaders(&mut liar_rx), 0);
    apply(&mut st, hub, 1, vec![fourth.header]);
    assert_eq!((st.header_walk.tip_height(), peer_horizon(&st)), (4, 4));
    assert!(st.ordered_set.contains(&fourth.block_hash()));
    assert!(!rbitcoin_ibd::ibd::exit::ibd_caught_up(&st, 3));
}

/// Several peers advertised a height no chain has (#1157). Each fails
/// to extend the stored tip once. Their later announcements of blocks this
/// node already has do not put them back on the walk, so IBD stays caught
/// up instead of waiting for each one to be asked again.
#[test]
fn known_block_invs_from_false_height_peers_keep_ibd_caught_up() {
    let (_dir, hub) = super::tiny_genesis_hub("header-walk-known-inv");
    let hub = Arc::new(hub);
    let op_true = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(2, op_true.clone(), vec![]).unwrap();
    let tip = hub.tip_height().unwrap();
    let tip_hash = hub.tip_hash().unwrap();
    let below_tip = hub.header_of(&tip_hash).unwrap().prev_blockhash;
    let mut slots = Vec::new();
    let mut rxs = Vec::new();
    for id in 0..3 {
        let (mut liar, rx) = slot(id);
        liar.peer_height = 100_000;
        slots.push(liar);
        rxs.push(rx);
    }
    let mut st = IbdWorkState::new(slots, Some(tip_hash), Some(tip));

    for _ in 0..3 {
        assert!(send_getheaders(&mut st, &hub).unwrap());
        let asked = rxs
            .iter_mut()
            .position(|rx| drain_getheaders(rx) == 1)
            .expect("one peer is asked");
        apply(&mut st, &hub, asked, vec![]);
    }
    assert!(!wants_lookahead(&st));
    assert!(rbitcoin_ibd::ibd::exit::ibd_caught_up(&st, tip));

    for id in 0..3 {
        blocks_inv(&mut st, &hub, id, vec![tip_hash]);
        blocks_inv(&mut st, &hub, id, vec![below_tip, tip_hash]);
    }
    assert!(
        !wants_lookahead(&st),
        "an announced block this node holds is no evidence of a taller chain"
    );
    assert_eq!(st.header_walk.challenge, None);
    assert!(
        rbitcoin_ibd::ibd::exit::ibd_caught_up(&st, tip),
        "catch-up still exits at the tip"
    );
    assert!(!send_getheaders(&mut st, &hub).unwrap());

    // A new block reaches every peer at once. Each announces it before its
    // header lands, so all three are back on the walk. Each is asked once
    // more, fails to extend it, and catch-up exits again.
    let time = hub.tip_header().unwrap().time + 1;
    let next = rbitcoin_consensus::mine_regtest_paying(tip_hash, time, 3, op_true, vec![]);
    for id in 0..3 {
        blocks_inv(&mut st, &hub, id, vec![tip_hash, next.block_hash()]);
    }
    assert!(
        wants_lookahead(&st),
        "a block this node lacks still puts the announcer back on the walk"
    );
    let mut asks = 0;
    let mut have_next = false;
    while wants_lookahead(&st) && asks < 6 {
        assert!(send_getheaders(&mut st, &hub).unwrap());
        let asked = rxs
            .iter_mut()
            .position(|rx| drain_getheaders(rx) == 1)
            .expect("one peer is asked");
        let reply = if have_next { vec![] } else { vec![next.header] };
        have_next = true;
        apply(&mut st, &hub, asked, reply);
        asks += 1;
    }
    assert_eq!(
        asks, 4,
        "the header, then one empty reply per re-armed peer"
    );
    assert_eq!(st.header_walk.tip_height(), tip + 1);
    hub.accept_block(next).unwrap();
    st.ordered.clear();
    st.ordered_set.clear();
    assert!(
        rbitcoin_ibd::ibd::exit::ibd_caught_up(&st, tip + 1),
        "catch-up exits at the new tip"
    );
}

/// One ask from the stored tip. An accepted batch is written and
/// checkpointed. A header already indexed is appended and not asked for.
/// On that same hub, a second ask at one confirmed tip reuses the
/// confirmed-chain tail. A same-height tip hash, then a taller tip, each
/// rebuild it.
#[test]
fn a_seeded_header_walk_stores_drains_and_refills() {
    let (_dir, hub) = super::tiny_genesis_hub("header-walk-seeded");
    let hub = Arc::new(hub);
    let gen = hub.tip_hash().unwrap();
    let first = mine(gen, 1);
    let second = mine(first.block_hash(), 2);

    let (s0, mut rx0) = slot(0);
    let (s1, mut rx1) = slot(1);
    let mut st = IbdWorkState::new(vec![s0, s1], Some(gen), Some(0));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(
        st.header_walk.origin,
        "the first ask starts the walk at the stored tip"
    );
    assert_eq!(st.header_walk.tip_hash(), Some(gen));
    let asked = st.header_walk.walk.peer.expect("walk lane");
    let front = if asked == 0 {
        locator_front(&mut rx0)
    } else {
        locator_front(&mut rx1)
    };
    assert_eq!(front, Some(gen), "the first locator is the stored tip");
    let before = hub.query.store().header_count();
    apply(&mut st, &hub, asked, vec![first, second]);
    assert!(
        hub.query.store().header_count() > before,
        "an accepted batch is written"
    );
    assert!(st.ordered_set.contains(&second.block_hash()));
    assert_eq!(st.header_walk.tip_hash(), Some(second.block_hash()));

    st.ordered.clear();
    st.ordered_set.clear();
    st.ordered.push_back(gen);
    st.ordered_set.insert(gen);
    st.hash_height.insert(gen, 0);
    st.height_to_hash.remove(&1);
    st.height_to_hash.remove(&2);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let ask = st.header_walk.walk.peer.expect("one ask");
    let front = if ask == 0 {
        locator_front(&mut rx0)
    } else {
        locator_front(&mut rx1)
    };
    assert_eq!(
        front,
        Some(gen),
        "a missing next header is asked from the stored tip, not the walk"
    );
    let other = if ask == 0 {
        rx1.try_recv()
    } else {
        rx0.try_recv()
    };
    assert!(other.is_err(), "a second peer is not asked in parallel");

    let _ = take_header_ask(&mut st, ask);
    let stored = BlockHash::from_byte_array([0x44; 32]);
    st.height_to_hash.insert(1, stored);
    st.hash_height.insert(stored, 1);
    st.height_to_hash.insert(2, second.block_hash());
    st.hash_height.insert(second.block_hash(), 2);
    st.slots[0].peer_height = st.header_walk.tip_height();
    st.slots[1].peer_height = st.header_walk.tip_height();
    assert!(!send_getheaders(&mut st, &hub).unwrap());
    assert!(st.ordered_set.contains(&stored));
    assert!(st.ordered_set.contains(&second.block_hash()));
    assert!(rx0.try_recv().is_err());
    assert!(rx1.try_recv().is_err());
    confirmed_tail_follows_the_published_tip(&hub);
}

/// Same hub as the seeded walk. Two asks share one confirmed tail. A
/// same-height hash, then a taller tip, each rebuild it.
fn confirmed_tail_follows_the_published_tip(hub: &Arc<ChainHub>) {
    let script = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(2, script.clone(), vec![]).unwrap();
    let tip = hub.tip_hash().unwrap();
    let tip_h = hub.tip_height().unwrap();
    let genesis = hub.params.genesis_hash;
    let ancestor = hub
        .query
        .locator_hashes()
        .unwrap()
        .into_iter()
        .find(|hash| *hash != tip && *hash != genesis)
        .expect("the confirmed chain locator has an ancestor between tip and genesis");
    let (peer, mut rx) = slot(0);
    let mut st = IbdWorkState::new(vec![peer], Some(tip), Some(tip_h));
    let ahead = BlockHash::from_byte_array([0xab; 32]);
    st.ordered.push_back(ahead);
    st.ordered_set.insert(ahead);
    st.hash_height.insert(ahead, tip_h.saturating_add(100));
    assert!(st.ordered.len() < ORDERED_HEADERS_SOFT_CAP);
    assert!(send_getheaders(&mut st, hub).unwrap());
    let first = take_locator(&mut rx);
    assert_eq!(
        first.first().copied(),
        Some(ahead),
        "a queue with room asks from the stored path tip"
    );
    assert!(
        first.contains(&ancestor),
        "the confirmed ancestor stays in the locator"
    );
    assert!(first.contains(&tip));
    same_tip_repeats_the_locator(&mut st, hub, &mut rx, &first);
    let same_h_tip = same_height_rebuilds_the_tail(&mut st, hub, &mut rx, tip, tip_h, ahead);
    taller_tip_rebuilds_the_tail(&mut st, hub, &mut rx, &script, same_h_tip, ahead);
}

fn same_tip_repeats_the_locator(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    rx: &mut mpsc::UnboundedReceiver<PeerCmd>,
    first: &[BlockHash],
) {
    assert_ne!(take_header_ask(st, 0), HeaderAsk::Unsolicited);
    assert!(send_getheaders(st, hub).unwrap());
    assert_eq!(take_locator(rx), first);
}

fn same_height_rebuilds_the_tail(
    st: &mut IbdWorkState,
    hub: &Arc<ChainHub>,
    rx: &mut mpsc::UnboundedReceiver<PeerCmd>,
    tip: BlockHash,
    tip_h: u32,
    ahead: BlockHash,
) -> BlockHash {
    run_on_tip_accept(|| hub.invalidate_block_inner(tip)).unwrap();
    assert_eq!(hub.tip_height(), Some(tip_h - 1));
    let alt_script = bitcoin::ScriptBuf::from_bytes(vec![0x52]);
    hub.mine(1, alt_script, vec![]).unwrap();
    let same_h_tip = hub.tip_hash().unwrap();
    let published = hub.query.published_tip().expect("published tip");
    assert_eq!(hub.tip_height(), Some(tip_h));
    assert_eq!(published.height, tip_h);
    assert_eq!(published.hash, same_h_tip.to_byte_array());
    assert_ne!(same_h_tip, tip);
    assert_ne!(take_header_ask(st, 0), HeaderAsk::Unsolicited);
    assert!(send_getheaders(st, hub).unwrap());
    let reorged = take_locator(rx);
    assert_eq!(reorged.first().copied(), Some(ahead));
    assert!(
        reorged.contains(&same_h_tip),
        "the rebuilt tail names the replacement tip"
    );
    let tail = st
        .confirmed_locator_tail
        .as_ref()
        .expect("the same-height ask stored a tail");
    assert_eq!(tail.height, Some(tip_h));
    assert_eq!(tail.hash, Some(*same_h_tip.as_byte_array()));
    assert!(tail.entries.contains(&(tip_h, same_h_tip)));
    assert!(
        !tail.entries.iter().any(|(_, hash)| *hash == tip),
        "the replaced tip hash leaves the confirmed tail"
    );
    same_h_tip
}

fn taller_tip_rebuilds_the_tail(
    st: &mut IbdWorkState,
    hub: &Arc<ChainHub>,
    rx: &mut mpsc::UnboundedReceiver<PeerCmd>,
    script: &bitcoin::ScriptBuf,
    same_h_tip: BlockHash,
    ahead: BlockHash,
) {
    hub.mine(1, script.clone(), vec![]).unwrap();
    let new_tip = hub.tip_hash().unwrap();
    assert_ne!(new_tip, same_h_tip);
    assert_ne!(take_header_ask(st, 0), HeaderAsk::Unsolicited);
    assert!(send_getheaders(st, hub).unwrap());
    let taller = take_locator(rx);
    assert_eq!(taller.first().copied(), Some(ahead));
    assert!(
        taller.contains(&new_tip),
        "the rebuilt tail names the new confirmed tip"
    );
}

fn locator_front(rx: &mut mpsc::UnboundedReceiver<PeerCmd>) -> Option<BlockHash> {
    match rx.try_recv() {
        Ok(PeerCmd::GetHeaders { locator }) => locator.first().copied(),
        _ => None,
    }
}

fn shrink_queue(st: &mut IbdWorkState, keep: usize) {
    while st.ordered.len() > keep {
        let _ = pop_ordered_front(st);
    }
}

fn take_locator(rx: &mut mpsc::UnboundedReceiver<PeerCmd>) -> Vec<BlockHash> {
    match rx.try_recv() {
        Ok(PeerCmd::GetHeaders { locator }) => locator,
        _ => panic!("expected one getheaders"),
    }
}

/// Walk tip is `first` (height 1). Queue tail height is 0, so the walk is ahead.
fn walk_ahead_of_a_short_queue(
    label: &str,
    keep: usize,
    peers: usize,
) -> (
    rbitcoin_query::testutil::TempDir,
    ChainHub,
    IbdWorkState,
    Vec<mpsc::UnboundedReceiver<PeerCmd>>,
    Header,
    BlockHash,
) {
    let (dir, hub, gen) = hw_hub(label);
    let first = mine(gen, 1);
    let mut rxs = Vec::new();
    let mut slots = Vec::new();
    for id in 0..peers {
        let (slot_i, rx) = slot(id);
        slots.push(slot_i);
        rxs.push(rx);
    }
    let mut st = IbdWorkState::new(slots, Some(gen), Some(0));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    for rx in &mut rxs {
        let _ = rx.try_recv();
    }
    apply(&mut st, &hub, 0, vec![first]);
    fill_to_cap(&mut st);
    shrink_queue(&mut st, keep);
    let tail = st.ordered.back().copied().unwrap();
    st.hash_height.insert(tail, 0);
    (dir, hub, st, rxs, first, tail)
}

/// Short-queue refill semantics: an empty queue reseeds stored work path and
/// asks from the stored tip, a missing next header asks from the stored tip,
/// an indexed next header appends without asking, and a caught-up reply writes.
#[test]
fn short_queue_reseed_missing_next_indexed_append_and_caught_up_store() {
    // 1. Empty queue reseeds stored work path and asks from the stored tip.
    let (_dir, hub, mut st, mut rxs, first, _tail) =
        walk_ahead_of_a_short_queue("header-walk-reseed", 1, 2);
    let second = mine(first.block_hash(), 2);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    for rx in &mut rxs {
        let _ = rx.try_recv();
    }
    apply(&mut st, &hub, 0, vec![second]);
    assert_eq!(st.header_walk.tip_height(), 2);
    st.ordered.clear();
    st.ordered_set.clear();
    let stored = BlockHash::from_byte_array([0x44; 32]);
    st.height_to_hash.insert(1, stored);
    st.hash_height.insert(stored, 1);
    st.height_to_hash.remove(&2);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(st.ordered_set.contains(&stored));
    let fronts: Vec<_> = rxs.iter_mut().filter_map(locator_front).collect();
    assert!(fronts.contains(&stored), "got {fronts:?}");

    // 2. Missing next header asks from the stored tip, not the walk tip.
    let (_dir, hub, mut st, mut rxs, first, tail) =
        walk_ahead_of_a_short_queue("header-walk-missing", 20_000, 1);
    st.height_to_hash.remove(&1);
    assert_ne!(tail, first.block_hash());
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(locator_front(&mut rxs[0]), Some(tail));

    // 3. Already-indexed next header appends without sending a getheaders ask.
    let (_dir, hub, mut st, mut rxs, first, _tail) =
        walk_ahead_of_a_short_queue("header-walk-indexed", 100, 1);
    st.slots[0].peer_height = st.header_walk.tip_height();
    assert!(!send_getheaders(&mut st, &hub).unwrap());
    assert!(st.ordered_set.contains(&first.block_hash()));
    assert!(rxs[0].try_recv().is_err());

    // 4. Caught-up walk reply writes to the store and advances ordered + walk tip.
    let (_dir, hub, gen) = hw_hub("header-walk-caught");
    let (first, second) = (mine(gen, 1), mine(mine(gen, 1).block_hash(), 2));
    let (slot0, mut rx) = slot(0);
    let mut st = IbdWorkState::new(vec![slot0], Some(gen), Some(0));
    fill_queue(&mut st);
    let _ = pop_ordered_front(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = rx.try_recv();
    apply(&mut st, &hub, 0, vec![first]);
    assert_eq!(st.header_walk.tip_hash(), Some(first.block_hash()));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = rx.try_recv();
    let before = hub.query.store().header_count();
    let _ = pop_ordered_front(&mut st);
    let queued = st.ordered.len();
    apply(&mut st, &hub, 0, vec![second]);
    assert!(hub.query.store().header_count() > before);
    assert!(st.ordered.len() > queued);
    assert_eq!(st.header_walk.tip_hash(), Some(second.block_hash()));
}

#[test]
fn short_chain_rewinds_and_the_next_peer_is_followed() {
    let (_dir, mut hub) = super::tiny_genesis_hub("header-walk-2");
    hub.milestone = milestone(840_000, BlockHash::from_byte_array([0xab; 32]), [0xff; 32]);
    let gen = hub.tip_hash().unwrap();
    let gen_hdr = hub.header_of(&gen).unwrap();
    let a1 = mine(gen, 1);
    let a2 = mine(a1.block_hash(), 2);
    let b1 = mine(gen, 11);
    let (s0, _rx0) = slot(0);
    let (s1, _rx1) = slot(1);
    let mut st = IbdWorkState::new(vec![s0, s1], Some(gen), Some(0));
    fill_queue(&mut st);
    let before = hub.query.store().header_count();

    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a1, a2]);
    assert_eq!(hub.query.store().header_count(), before);
    assert!(!st.header_walk.proven, "work is still below the floor");
    assert_eq!(st.header_walk.tip_hash(), Some(gen));
    assert!(st.header_walk.walk_quiet.contains(&0));

    st.header_walk.walk_quiet.clear();
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let full = headers_after(gen_hdr, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 10);
    let tip = full.last().unwrap().block_hash();
    apply(&mut st, &hub, 0, full);
    assert_eq!(st.header_walk.tip_hash(), Some(tip));
    assert_eq!(hub.query.store().header_count(), before);

    apply(&mut st, &hub, 1, vec![b1]);
    assert_eq!(st.header_walk.tip_hash(), Some(tip));
    assert!(st.header_walk.challenger.is_none());

    st.header_walk.tip.work = Work::from_be_bytes([0; 32]);
    st.header_walk.walk_quiet.remove(&1);
    let other = headers_after(gen_hdr, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 40);
    let other_tip = other.last().unwrap().block_hash();
    apply(&mut st, &hub, 1, other);
    assert_eq!(st.header_walk.tip_hash(), Some(other_tip));
    assert!(
        hub.query.store().header_count() > before,
        "adopting the heavier window clears the queue, so those headers are stored"
    );
}

fn skips(hub: &ChainHub, height: u32, hash: &[u8; 32]) -> bool {
    hub.milestone
        .skips_scripts(height, hash, |h| hub.query.milestone_header_at(h))
}

fn fill_to_cap(st: &mut IbdWorkState) {
    let mut i = st.ordered.len();
    while st.ordered.len() < ORDERED_HEADERS_SOFT_CAP {
        let mut b = [0xee; 32];
        b[28..32].copy_from_slice(&(i as u32).to_le_bytes());
        let h = BlockHash::from_byte_array(b);
        st.ordered.push_back(h);
        st.ordered_set.insert(h);
        i += 1;
    }
}

#[test]
fn milestone_checkpoint_opens_script_skip_without_the_lookahead_headers() {
    let (_dir, mut hub, gen) = hw_hub("header-walk-3");
    let h1 = mine(gen, 1);
    let h2 = mine(h1.block_hash(), 2);
    let h3 = mine(h2.block_hash(), 3);
    let mut floor = [0u8; 32];
    floor[31] = 1;
    hub.milestone = milestone(2, h2.block_hash(), floor);
    let (mut st, _rx0) = single_slot_state(gen);
    apply(&mut st, &hub, 0, vec![h1]);
    let after_queue = hub.query.store().header_count();
    fill_to_cap(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![h2, h3]);

    assert_eq!(
        hub.query.store().header_count(),
        after_queue,
        "an at-cap look-ahead is a checkpoint, not a header row"
    );
    assert_eq!(st.header_walk.checkpoints().len(), 1);
    assert_eq!(st.header_walk.tip_hash(), Some(h3.block_hash()));
    assert!(st.ordered_set.contains(&h1.block_hash()));
    assert!(
        skips(&hub, 1, h1.block_hash().as_byte_array()),
        "the queued block skips when the checkpoint hash is the anchor"
    );
    assert!(!skips(&hub, 1, &[0x44; 32]));
    assert!(
        !skips(&hub, 2, &[0x55; 32]),
        "a different hash at the milestone height does not skip"
    );
}

#[test]
fn heavier_chain_replaces_checkpoints_and_a_cheap_fork_is_not_stored() {
    let (_dir, mut hub, gen) = hw_hub("header-walk-4");
    let a1 = mine(gen, 1);
    let a2 = mine(a1.block_hash(), 2);
    let c2 = mine(a1.block_hash(), 21);
    let c3 = mine(c2.block_hash(), 22);
    let c4 = mine(c3.block_hash(), 23);
    let c5 = mine(c4.block_hash(), 24);
    let light = mine(gen, 31);
    let less = mine(a1.block_hash(), 41);
    let mut floor = [0u8; 32];
    floor[31] = 1;
    hub.milestone = milestone(2, a2.block_hash(), floor);
    let (mut st, _rx0) = single_slot_state(gen);
    apply(&mut st, &hub, 0, vec![a1]);
    fill_to_cap(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a2]);
    plant_on_queue(&mut st, a2.block_hash(), 2);
    let before = hub.query.store().header_count();
    hub.set_minimum_chain_work(Some([0xff; 32]));

    apply(&mut st, &hub, 0, vec![c2, c3, c4, c5]);
    assert_eq!(st.header_walk.tip_hash(), Some(c5.block_hash()));
    assert!(!st.ordered_set.contains(&a2.block_hash()));
    assert_eq!(hub.query.store().header_count(), before + 4);
    assert!(st.ordered_set.contains(&c5.block_hash()));

    let after_heavy = hub.query.store().header_count();
    apply(&mut st, &hub, 0, vec![light]);
    apply(&mut st, &hub, 0, vec![less]);
    assert_eq!(hub.query.store().header_count(), after_heavy);
    assert_eq!(st.header_walk.tip_hash(), Some(c5.block_hash()));
    assert!(hub
        .query
        .get_header_by_hash(light.block_hash().as_byte_array())
        .unwrap()
        .is_none());
    assert!(hub
        .query
        .get_header_by_hash(less.block_hash().as_byte_array())
        .unwrap()
        .is_none());
    assert!(
        hub.query
            .get_header_by_hash(a2.block_hash().as_byte_array())
            .unwrap()
            .is_none(),
        "an at-cap look-ahead is a checkpoint, not a header row"
    );
}

/// Checkpoint refill, proved-walk unlatch gate, unproved queue hiding rules,
/// and anchor-based guess replacement.
#[test]
fn checkpoint_refill_unproved_queue_and_guess_replacement() {
    // 1. Proved walk at tip ignores tall peer; proved walk above tip unlatches.
    let (s0, _rx) = slot(0);
    let mut st_u = IbdWorkState::new(vec![s0], None, Some(100));
    st_u.max_peer_height = 50_000;
    st_u.headers_done = true;
    st_u.header_walk.prove_through(100);
    assert!(!rbitcoin_ibd::ibd::exit::should_unlatch_headers_done(
        &st_u, 100
    ));
    st_u.header_walk.prove_through(150);
    assert!(rbitcoin_ibd::ibd::exit::should_unlatch_headers_done(
        &st_u, 100
    ));

    let (_dir, hub, gen) = hw_hub("header-walk-cp-refill");
    let genesis = hub.header_of(&gen).unwrap();
    let good = mine(gen, 1);
    let later = mine(good.block_hash(), 2);
    let miss = mine(gen, 9);
    let miss2 = mine(miss.block_hash(), 8);

    // 2. Reply short of checkpoint fills queue; lighter miss stays unwritten & not dead-ended.
    let (mut st, mut rx) = single_slot_state(gen);
    let before = hub.query.store().header_count();
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = rx.try_recv();
    apply(&mut st, &hub, 0, vec![good, later]);
    assert_eq!(hub.query.store().header_count(), before + 2);
    assert_eq!(st.header_walk.tip_hash(), Some(later.block_hash()));
    st.ordered.clear();
    st.ordered_set.clear();
    st.height_to_hash.remove(&1);
    st.height_to_hash.remove(&2);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(locator_front(&mut rx), Some(gen));
    apply(&mut st, &hub, 0, vec![good]);
    assert!(st.ordered_set.contains(&good.block_hash()));
    assert_eq!(hub.query.store().header_count(), before + 2);
    let after = hub.query.store().header_count();
    apply(&mut st, &hub, 0, vec![miss]);
    assert_eq!(hub.query.store().header_count(), after);
    assert!(!st.header_walk.dead_ends.contains(&miss.block_hash()) && st.slots[0].alive);
    assert_eq!(st.header_walk.tip_hash(), Some(later.block_hash()));
    assert!(hub
        .query
        .get_header_by_hash(miss.block_hash().as_byte_array())
        .unwrap()
        .is_none());

    // 3. Window missing checkpoint is dropped; short guess does not hide checkpoint;
    //    Core-style reply from shared anchor replaces the guess (on a fresh store).
    let (_dir2, hub2) = super::tiny_genesis_hub("header-walk-unproved");
    let (s1, mut rx1) = slot(0);
    let mut st2 = IbdWorkState::new(vec![s1], Some(gen), Some(0));
    assert!(send_getheaders(&mut st2, &hub2).unwrap());
    let _ = rx1.try_recv();
    apply(&mut st2, &hub2, 0, vec![good, later]);
    st2.ordered.clear();
    st2.ordered_set.clear();
    st2.height_to_hash.remove(&1);
    st2.height_to_hash.remove(&2);
    apply(&mut st2, &hub2, 0, vec![miss, miss2]);
    assert!(
        !st2.ordered_set.contains(&miss.block_hash())
            && !st2.ordered_set.contains(&miss2.block_hash())
    );
    assert_eq!(st2.header_walk.tip_hash(), Some(later.block_hash()));

    apply(&mut st2, &hub2, 0, vec![miss]);
    assert!(st2.ordered_set.contains(&miss.block_hash()));
    assert!(send_getheaders(&mut st2, &hub2).unwrap());
    let locator = take_locator(&mut rx1);
    assert!(locator.contains(&gen));
    let honest = [genesis, good, later];
    let reply = core_reply(&honest, &locator, 5);
    assert_eq!(reply, vec![good, later]);
    apply(&mut st2, &hub2, 0, reply);
    assert!(
        st2.ordered_set.contains(&good.block_hash())
            && !st2.ordered_set.contains(&miss.block_hash())
    );
    assert_eq!(st2.header_walk.tip_hash(), Some(later.block_hash()));
    assert!(!st2.header_walk.walk_quiet.contains(&0));
}

/// The confirmed tip is on another branch than the proved candidate, and the
/// queue holds a guess that continues the confirmed chain. A peer on the
/// candidate's chain has neither the guess nor the confirmed tip. Its reply,
/// taken from the locator as Core answers it, must start at the candidate's
/// checkpoint and drop the guess, not after the candidate, which would be
/// empty and leave the guess queued.
#[test]
fn a_confirmed_tip_on_another_branch_keeps_the_candidate_anchor() {
    let (_dir, hub) = super::tiny_genesis_hub("locator-other-branch");
    let hub = Arc::new(hub);
    let gen = hub.tip_hash().unwrap();
    let mined = hub
        .mine(
            LOCATOR_FIXTURE_TIP,
            bitcoin::ScriptBuf::from_bytes(vec![0x51]),
            vec![],
        )
        .unwrap();
    let confirmed: Vec<Header> = std::iter::once(gen)
        .chain(mined)
        .map(|hash| hub.header_of(&hash).expect("a mined header"))
        .collect();
    let tip = *confirmed.last().unwrap();
    let fork_at = 20usize;
    let branch = headers_on(confirmed[fork_at], 21..=34);
    let branch_tip = branch.last().unwrap().block_hash();
    let (s0, mut rx) = slot(0);
    let mut st = IbdWorkState::new(vec![s0], Some(tip.block_hash()), Some(LOCATOR_FIXTURE_TIP));
    ensure_origin(&mut st, &hub);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = rx.try_recv();
    // A heavier branch below the confirmed tip becomes the candidate. The
    // walk had recorded the batch that ended at the fork as a checkpoint.
    apply(&mut st, &hub, 0, branch.clone());
    assert_eq!(st.header_walk.tip_hash(), Some(branch_tip));
    let at_fork = checkpoint_at(&WalkTip {
        hash: Some(confirmed[fork_at].block_hash()),
        height: fork_at as u32,
        work: hub.work_through_height(fork_at as u32).unwrap(),
        header: Some(confirmed[fork_at]),
        ..WalkTip::default()
    });
    st.header_walk.checkpoints.insert(0, at_fork);
    // Its queue drains, then a peer still on the confirmed chain refills one
    // header above the confirmed tip: short of the candidate's checkpoint,
    // the guess is queued.
    st.ordered.clear();
    st.ordered_set.clear();
    for height in 21..=34u32 {
        st.height_to_hash.remove(&height);
    }
    let guess = mine_at(tip.block_hash(), 40, tip.time + 40);
    apply(&mut st, &hub, 0, vec![guess]);
    assert!(
        st.ordered_set.contains(&guess.block_hash()),
        "a short refill above the confirmed tip is queued"
    );

    assert!(send_getheaders(&mut st, &hub).unwrap());
    let locator = take_locator(&mut rx);
    assert_eq!(
        locator[..3],
        [
            guess.block_hash(),
            tip.block_hash(),
            confirmed[fork_at].block_hash()
        ],
        "the guess, the confirmed tip, then the candidate's checkpoint"
    );
    let on_branch: Vec<Header> = confirmed[..=fork_at]
        .iter()
        .chain(branch.iter())
        .copied()
        .collect();
    let reply = core_reply(&on_branch, &locator, 20);
    assert_eq!(
        reply.first().map(|hdr| hdr.prev_blockhash),
        Some(confirmed[fork_at].block_hash()),
        "a peer on the candidate's chain answers from the checkpoint it shares"
    );
    assert_eq!(reply.len(), branch.len());
    apply(&mut st, &hub, 0, reply);
    assert!(
        !st.ordered_set.contains(&guess.block_hash()),
        "a reply that meets the candidate's checkpoint drops the guess"
    );
    assert_eq!(st.header_walk.tip_hash(), Some(branch_tip));
}

fn confirmed_base_keeps_adopt_across_rewind(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    kept: BlockHash,
) {
    assert!(restore_adopt(st, hub));
    assert_eq!(
        st.header_walk.base_height, 0,
        "the saved base is the confirmed tip, not the stored queue"
    );
    let path = hub.query.store().path().join("header.adopt");
    assert_eq!(
        hub.best_header_height(),
        3,
        "the look-ahead report still names the checkpoint tip"
    );
    // Restore does not mark the walk proved. The live walk was, and that is
    // what writes the milestone drop.
    st.header_walk.proven = true;
    on_confirmed_rewind(st, hub, 0);
    assert!(
        path.exists(),
        "a rewind to the confirmed base keeps header.adopt"
    );
    hub.query.clear_milestone_path_above(0);
    assert!(!skips(hub, 1, kept.as_byte_array()));
    st.header_walk = HeaderWalk::default();
    assert!(restore_adopt(st, hub));
    assert!(
        st.header_walk.milestone_hash().is_none(),
        "the rewind dropped the milestone, so the restored walk does not skip"
    );
    assert!(!skips(hub, 1, kept.as_byte_array()));
}

#[test]
fn restart_restores_the_checkpoint_skip_and_garbage_does_not() {
    let (_dir, mut hub, gen) = hw_hub("header-walk-6");
    let h1 = mine(gen, 1);
    let h2 = mine(h1.block_hash(), 2);
    let h3 = mine(h2.block_hash(), 3);
    let mut floor = [0u8; 32];
    floor[31] = 1;
    hub.milestone = milestone(2, h2.block_hash(), floor);
    let (mut st, _rx0) = single_slot_state(gen);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![h1]);
    fill_to_cap(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![h2, h3]);
    save_adopt(&mut st, &hub);
    assert!(skips(&hub, 1, h1.block_hash().as_byte_array()));
    assert!(
        hub.query
            .get_header_by_hash(h2.block_hash().as_byte_array())
            .unwrap()
            .is_none(),
        "an at-cap look-ahead is a checkpoint, not a header row"
    );

    st.header_walk = HeaderWalk::default();
    hub.query.clear_milestone_path_above(0);
    assert!(!skips(&hub, 1, h1.block_hash().as_byte_array()));
    assert!(restore_adopt(&mut st, &hub));
    assert!(
        skips(&hub, 1, h1.block_hash().as_byte_array()),
        "the skip is on again from header.adopt without the look-ahead rows"
    );
    assert_eq!(
        st.header_walk.tip_header().map(|h| h.block_hash()),
        Some(h3.block_hash()),
        "restart keeps the tip header for the next look-ahead"
    );

    let base_h = st.header_walk.base_height;
    st.header_walk = HeaderWalk::default();
    hub.query.clear_milestone_path_above(0);
    st.height_to_hash
        .insert(base_h, BlockHash::from_byte_array([0x11; 32]));
    assert!(
        !restore_adopt(&mut st, &hub),
        "a base hash that is not on this chain is not restored"
    );
    assert!(!skips(&hub, 1, h1.block_hash().as_byte_array()));

    st.height_to_hash.remove(&base_h);
    confirmed_base_keeps_adopt_across_rewind(&mut st, &hub, h1.block_hash());

    st.header_walk = HeaderWalk::default();
    hub.query.clear_milestone_path_above(0);
    let path = hub.query.store().path().join("header.adopt");
    std::fs::write(&path, b"not-a-checkpoint-file").unwrap();
    assert!(!restore_adopt(&mut st, &hub));
    assert!(
        !skips(&hub, 1, h1.block_hash().as_byte_array()),
        "a file that does not parse does not skip scripts by height"
    );

    // A candidate retired on a failed block restarts at its parent.
    let (_dir, hub, gen) = hw_hub("header-walk-retire");
    let p1 = mine(gen, 61);
    let p2 = mine(p1.block_hash(), 62);
    let p3 = mine(p2.block_hash(), 63);
    let (s1, _rx1) = slot(1);
    let mut st = IbdWorkState::new(vec![s1], Some(gen), Some(0));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 1, vec![p1, p2, p3]);
    assert!(st.is_on_path(&p3.block_hash(), 3));
    retire_invalid(&mut st, &hub, p3.block_hash(), 3);
    st.header_walk = HeaderWalk::default();
    assert!(restore_adopt(&mut st, &hub));
    assert_eq!(st.header_walk.tip_hash(), Some(p2.block_hash()));
    assert_eq!(st.header_walk.tip_height(), 2);
    // Once a failed block is stored, a saved candidate above the confirmed
    // tip may build on it and is not restored.
    hub.note_failed_connect(p3.block_hash());
    st.header_walk = HeaderWalk::default();
    assert!(!restore_adopt(&mut st, &hub));
}

/// Adopt resume across a failure below the saved base (or unknown height)
/// and queued-path milestone re-noting when `header.adopt` is corrupt or missing.
#[test]
fn adopt_resume_failure_below_base_and_failed_adopt_renote() {
    // 1. Failure below saved base keeps resume; failure with unknown height rejects it.
    let (_dir, hub, gen) = hw_hub("header-walk-resume-below");
    let b1 = mine_block(gen, 1);
    hub.accept_block(b1.clone()).unwrap();
    let b2 = mine_block(b1.block_hash(), 2);
    hub.accept_block(b2.clone()).unwrap();
    let stale = mine(gen, 64);
    hub.ensure_header(&stale).unwrap();
    assert!(hub.note_failed_connect(stale.block_hash()));
    let (s2, _rx2) = slot(2);
    let mut st = IbdWorkState::new(vec![s2], hub.tip_hash(), hub.tip_height());
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let q3 = mine(b2.block_hash(), 65);
    let q4 = mine(q3.block_hash(), 66);
    apply(&mut st, &hub, 2, vec![q3, q4]);
    save_adopt(&mut st, &hub);
    st.header_walk = HeaderWalk::default();
    assert!(restore_adopt(&mut st, &hub));
    assert_eq!(st.header_walk.tip_hash(), Some(q4.block_hash()));
    assert!(hub.note_failed_connect(BlockHash::from_byte_array([0x5a; 32])));
    st.header_walk = HeaderWalk::default();
    assert!(!restore_adopt(&mut st, &hub));

    // 2. Corrupt or missing header.adopt still re-notes a linked queued milestone path.
    let (_dir2, mut hub2, gen2) = hw_hub("header-walk-renote");
    let h1 = mine(gen2, 1);
    let h2 = mine(h1.block_hash(), 2);
    let mut floor = [0u8; 32];
    floor[31] = 1;
    hub2.milestone = milestone(2, h2.block_hash(), floor);
    let (s0, _rx0) = slot(0);
    let mut st2 = IbdWorkState::new(vec![s0], Some(gen2), Some(0));
    apply(&mut st2, &hub2, 0, vec![h1, h2]);
    assert!(skips(&hub2, 1, h1.block_hash().as_byte_array()));

    let path = hub2.query.store().path().join("header.adopt");
    hub2.query.clear_milestone_path_above(0);
    st2.header_walk = HeaderWalk::default();
    assert!(!skips(&hub2, 1, h1.block_hash().as_byte_array()));
    std::fs::write(&path, b"not-a-checkpoint-file").unwrap();
    assert!(!restore_adopt(&mut st2, &hub2));
    assert_eq!(
        hub2.query.milestone_header_at(1),
        Some(h1.block_hash().to_byte_array())
    );
    assert_eq!(
        hub2.query.milestone_header_at(2),
        Some(h2.block_hash().to_byte_array())
    );
    assert!(skips(&hub2, 1, h1.block_hash().as_byte_array()));

    hub2.query.clear_milestone_path_above(0);
    std::fs::remove_file(&path).unwrap();
    assert!(!restore_adopt(&mut st2, &hub2));
    assert_eq!(
        hub2.query.milestone_header_at(1),
        Some(h1.block_hash().to_byte_array())
    );

    hub2.query.clear_milestone_path_above(0);
    st2.height_to_hash
        .insert(2, BlockHash::from_byte_array([0x22; 32]));
    assert!(!restore_adopt(&mut st2, &hub2));
    assert_eq!(hub2.query.milestone_header_at(1), None);
    assert_eq!(hub2.query.milestone_header_at(2), None);
    assert!(!skips(&hub2, 1, h1.block_hash().as_byte_array()));
}

/// Two peers, one walk. The fast peer keeps headers until a short miss,
/// a heavier inv takes the reservation back, a lighter inv restores it,
/// and a low queue refills from that same peer. A miss that disconnects
/// needs both peers still eligible, which a retired challenger is not,
/// so that arc is a second chapter on this hub. One peer alone is a
/// third: nobody else can take the reservation.
#[test]
#[allow(clippy::cognitive_complexity)] // one hub, many reservation arms
fn two_peers_reserve_the_header_walk() {
    let (_dir, hub, gen) = hw_hub("header-walk-reserve");
    let (mut slow, mut slow_rx) = slot(0);
    let (mut fast, mut fast_rx) = slot(1);
    slow.first_data_ms = 5_000;
    fast.first_data_ms = 50;
    let mut st = IbdWorkState::new(vec![slow, fast], Some(gen), Some(0));

    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(slow_rx.try_recv().is_err(), "the slower peer is not asked");
    assert!(
        matches!(fast_rx.try_recv(), Ok(PeerCmd::GetHeaders { .. })),
        "the lowest time-to-first-byte peer takes the walk"
    );
    assert_eq!(st.header_walk.reserved, Some(1));

    let hash = {
        let mut b = [0u8; 32];
        b[0..4].copy_from_slice(&1u32.to_le_bytes());
        BlockHash::from_byte_array(b)
    };
    st.record_height(hash, 1);
    st.height_to_hash.insert(1, hash);
    st.ordered_set.insert(hash);
    st.ordered.push_back(hash);
    st.max_ordered_height = 1;
    st.body.mark_missing(hash);
    let cfg = rbitcoin_ibd::ibd::IbdConfig::for_test();
    let stats = rbitcoin_ibd::ibd::status::LoopStats::default();
    rbitcoin_ibd::ibd::assign::assign_work_ordered(
        &mut st,
        &hub,
        &cfg,
        &stats,
        rbitcoin_ibd::ibd::assign::AssignDepth::Full,
        None,
    );
    assert!(
        st.slots[0].in_flight.contains(&hash),
        "block getdata goes to the peer who is not walking headers"
    );
    assert!(
        !st.slots[1].in_flight.contains(&hash),
        "the reserved header peer is not given a block"
    );
    assert!(matches!(slow_rx.try_recv(), Ok(PeerCmd::GetData { .. })));
    assert!(fast_rx.try_recv().is_err());

    apply_peer_event(
        &mut st,
        &hub,
        PeerEvent::NotFound {
            peer: 0,
            hashes: vec![hash],
        },
        &AtomicU32::new(0),
        &mut AddrMan::new(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
        None,
    );
    rbitcoin_ibd::ibd::assign::assign_work_ordered(
        &mut st,
        &hub,
        &cfg,
        &stats,
        rbitcoin_ibd::ibd::assign::AssignDepth::Full,
        None,
    );
    assert!(
        st.slots[1].in_flight.contains(&hash),
        "the header peer takes a block the other peer does not have"
    );
    assert!(slow_rx.try_recv().is_err(), "notfound is not asked again");
    assert!(matches!(fast_rx.try_recv(), Ok(PeerCmd::GetData { .. })));
    let _ = st.slots[1].track_remove(&hash);
    st.inflight.remove(&hash);

    st.ordered.clear();
    st.ordered_set.clear();
    st.height_to_hash.remove(&1);
    st.hash_height.remove(&hash);
    fill_queue(&mut st);
    let _ = take_header_ask(&mut st, 1);

    let good = mine(gen, 1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(drain_getheaders(&mut fast_rx), 1);
    assert_eq!(drain_getheaders(&mut slow_rx), 0);
    apply(&mut st, &hub, 1, vec![good]);
    assert_eq!(st.header_walk.reserved, Some(1));

    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(drain_getheaders(&mut fast_rx), 1);
    apply(&mut st, &hub, 1, vec![]);
    assert!(st.slots[1].alive, "less work does not disconnect");
    assert_eq!(drain_getheaders(&mut fast_rx), 0);
    assert_eq!(drain_getheaders(&mut slow_rx), 1);
    assert_eq!(st.header_walk.reserved, Some(0));

    let _ = take_header_ask(&mut st, 0);
    let fork_a = mine(gen, 2);
    let fork_b = mine(fork_a.block_hash(), 3);
    blocks_inv(&mut st, &hub, 1, vec![fork_b.block_hash()]);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(drain_getheaders(&mut slow_rx), 0);
    assert_eq!(drain_getheaders(&mut fast_rx), 1);
    apply(&mut st, &hub, 1, vec![fork_a, fork_b]);
    assert_eq!(st.header_walk.tip_hash(), Some(fork_b.block_hash()));
    assert_eq!(st.header_walk.reserved, Some(1));
    assert!(st.slots[0].alive);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(drain_getheaders(&mut slow_rx), 0);
    assert_eq!(drain_getheaders(&mut fast_rx), 1);

    let _ = take_header_ask(&mut st, 1);
    let fork = mine(gen, 4);
    blocks_inv(&mut st, &hub, 0, vec![fork.block_hash()]);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(drain_getheaders(&mut slow_rx), 1);
    apply(&mut st, &hub, 0, vec![fork]);
    assert_eq!(st.header_walk.tip_hash(), Some(fork_b.block_hash()));
    assert_eq!(st.header_walk.reserved, Some(1));
    assert!(st.header_walk.walk_quiet.contains(&0));
    assert!(st.slots[0].alive);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(drain_getheaders(&mut fast_rx), 1);
    assert_eq!(drain_getheaders(&mut slow_rx), 0);
    let _ = take_header_ask(&mut st, 1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(drain_getheaders(&mut fast_rx), 1);
    assert_eq!(drain_getheaders(&mut slow_rx), 0);

    let _ = take_header_ask(&mut st, 1);
    shrink_queue(&mut st, 100);
    let tail = st.ordered.back().copied().unwrap();
    st.hash_height.insert(tail, st.header_walk.tip_height());
    assert!(walk_ahead_of_queue(&st, &hub) || wants_lookahead(&st));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(drain_getheaders(&mut fast_rx), 1);
    assert_eq!(drain_getheaders(&mut slow_rx), 0);
    assert_eq!(st.header_walk.reserved, Some(1));
    assert_eq!(st.header_walk.walk.peer, Some(1));

    // Both peers have to be eligible. The lighter challenger is retired.
    let (quiet, mut quiet_rx) = slot(2);
    let (mut busy, mut busy_rx) = slot(3);
    busy.in_flight.insert(BlockHash::from_byte_array([9u8; 32]));
    let quiet_addr = quiet.addr;
    let mut st = IbdWorkState::new(vec![quiet, busy], Some(gen), Some(0));
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(drain_getheaders(&mut quiet_rx), 1);
    assert_eq!(drain_getheaders(&mut busy_rx), 0);
    age_header_ask(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(
        drain_getheaders(&mut quiet_rx),
        0,
        "one missed header ask skips that peer while another tall peer is up"
    );
    assert_eq!(drain_getheaders(&mut busy_rx), 1);
    assert!(st.slots.iter().any(|s| s.id == 2 && s.alive));
    age_header_ask(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(
        drain_getheaders(&mut quiet_rx),
        1,
        "the next miss moves the reservation back"
    );
    assert_eq!(drain_getheaders(&mut busy_rx), 0);
    age_header_ask(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(
        st.slots.iter().any(|s| s.id == 2 && !s.alive),
        "a second missed header ask disconnects that peer"
    );
    assert!(st
        .addr_cooldown
        .contains_key(&rbitcoin_net::NetAddr::from_socket(quiet_addr)));
    assert!(matches!(quiet_rx.try_recv(), Ok(PeerCmd::Shutdown)));
    assert_eq!(drain_getheaders(&mut busy_rx), 1);

    // The survivor already has a miss, so a fresh sole peer is required.
    let (only, mut rx) = slot(4);
    let addr = only.addr;
    let mut st = IbdWorkState::new(vec![only], Some(gen), Some(0));
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(drain_getheaders(&mut rx), 1);
    age_header_ask(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(
        drain_getheaders(&mut rx),
        1,
        "the only tall peer is asked again after one miss"
    );
    assert!(st.slots[0].alive);
    age_header_ask(&mut st);
    assert!(!send_getheaders(&mut st, &hub).unwrap());
    assert!(!st.slots[0].alive);
    assert!(st
        .addr_cooldown
        .contains_key(&rbitcoin_net::NetAddr::from_socket(addr)));
    assert!(matches!(rx.try_recv(), Ok(PeerCmd::Shutdown)));

    // A fourth, because the header peer must hold the path: a block peer
    // that never announced a chain is asked for headers once. Its reply
    // forks below the path, so it is not asked for path blocks.
    let (mut head, mut head_rx) = slot(5);
    let (mut other, mut other_rx) = slot(6);
    let (mut short, _short_rx) = slot(7);
    // Asked once, and answered nothing yet.
    let (mut unknown, _unknown_rx) = slot(12);
    head.first_data_ms = 50;
    other.first_data_ms = 5_000;
    short.first_data_ms = 6_000;
    unknown.first_data_ms = 7_000;
    unknown.chain.note_probe_sent(Instant::now(), true);
    let mut st = IbdWorkState::new(vec![head, other, short, unknown], Some(gen), Some(0));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(drain_getheaders(&mut head_rx), 1);
    let path = [mine(gen, 41), mine(mine(gen, 41).block_hash(), 42)];
    apply(&mut st, &hub, 5, path.to_vec());
    assert_eq!(st.header_walk.reserved, Some(5));
    let _ = take_header_ask(&mut st, 5);
    probe_unprobed_peer(&mut st, &hub);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(
        drain_getheaders(&mut other_rx),
        1,
        "the silent peer is asked once"
    );
    assert_eq!(drain_getheaders(&mut head_rx), 0);
    let fork = mine(gen, 43);
    apply(&mut st, &hub, 6, vec![fork, mine(fork.block_hash(), 46)]);
    // A short reply is everything that peer has: its chain ends at height 1.
    apply(&mut st, &hub, 7, vec![path[0]]);
    probe_unprobed_peer(&mut st, &hub);
    assert!(st.header_walk.probe.is_none(), "a peer is probed once");
    for h in &path {
        st.body.mark_missing(h.block_hash());
    }
    rbitcoin_ibd::ibd::assign::assign_work_ordered(
        &mut st,
        &hub,
        &cfg,
        &stats,
        rbitcoin_ibd::ibd::assign::AssignDepth::Full,
        None,
    );
    assert!(
        st.slots[1].in_flight.is_empty(),
        "a peer whose chain left the path below a block is not asked for it"
    );
    assert!(
        !st.slots[2].in_flight.contains(&path[1].block_hash()),
        "a peer whose whole chain ends below a block is not asked for it"
    );
    rbitcoin_ibd::ibd::assign::assign_work_ordered(
        &mut st,
        &hub,
        &cfg,
        &stats,
        rbitcoin_ibd::ibd::assign::AssignDepth::Full,
        None,
    );
    assert!(!st.slots[2].in_flight.contains(&path[1].block_hash()));
    assert!(
        may_serve(&st, 5, &path[1].block_hash()),
        "a peer that announced nothing does not keep the header peer from a block it showed"
    );
    assert!(
        [0, 3]
            .iter()
            .any(|&i| st.slots[i].in_flight.contains(&path[1].block_hash())),
        "the header peer, or a peer with no record, takes what no other peer holds"
    );

    // With no peer that holds the block by what it announced, a peer that
    // did not answer `notfound` is still asked.
    st.slots[0].chain.note_notfound(
        path[1].block_hash(),
        rbitcoin_ibd::ibd::peer_io::ibd_mono_ms(),
    );
    st.slots[2].chain.note_notfound(
        path[1].block_hash(),
        rbitcoin_ibd::ibd::peer_io::ibd_mono_ms(),
    );
    st.slots[3].chain.note_notfound(
        path[1].block_hash(),
        rbitcoin_ibd::ibd::peer_io::ibd_mono_ms(),
    );
    assert!(may_serve(&st, 6, &path[1].block_hash()));

    // A batch stored after one of its blocks failed is not planted, and does
    // not grow the candidate again.
    let late0 = mine(path[1].block_hash(), 44);
    let late = [late0, mine(late0.block_hash(), 45)];
    st.reorg.invalid.mark(late[0].block_hash().to_byte_array());
    let tip = st.header_walk.tip_hash();
    let fks = rbitcoin_ibd::ibd::events::prepare_header_store(&hub, &late);
    let added = rbitcoin_ibd::ibd::events::on_headers_batch(&mut st, &hub, 5, late.to_vec(), &fks);
    assert_eq!(added, 0);
    assert!(!st.ordered_set.contains(&late[1].block_hash()));
    assert_eq!(st.header_walk.tip_hash(), tip);

    // A fifth, on its own hub, because this node takes the forked peer's
    // chain: once the fork height is confirmed and leaves the path, that peer
    // holds the next path block again, also while a peer that announced
    // nothing is up.
    let (_dir5, hub5, gen5) = hw_hub("header-walk-taken");
    let (mut head, _head_rx) = slot(8);
    let (forked, _forked_rx) = slot(9);
    let (silent, _silent_rx) = slot(10);
    let (other_fork, _other_rx) = slot(11);
    head.first_data_ms = 50;
    let mut st = IbdWorkState::new(vec![head, forked, silent, other_fork], Some(gen5), Some(0));
    assert!(send_getheaders(&mut st, &hub5).unwrap());
    let lost0 = mine(gen5, 81);
    apply(&mut st, &hub5, 8, vec![lost0, mine(lost0.block_hash(), 82)]);
    let taken1 = mine_block(gen5, 1);
    let taken2 = mine_block(taken1.block_hash(), 2);
    apply(&mut st, &hub5, 9, vec![taken1.header, taken2.header]);
    let elsewhere = mine(gen5, 83);
    apply(
        &mut st,
        &hub5,
        11,
        vec![elsewhere, mine(elsewhere.block_hash(), 84)],
    );
    hub5.accept_block(taken1.clone()).unwrap();
    st.height_to_hash.remove(&1);
    st.height_to_hash.insert(2, taken2.block_hash());
    st.record_height(taken2.block_hash(), 2);
    st.body.mark_missing(taken2.block_hash());
    rbitcoin_ibd::ibd::assign::assign_work_ordered(
        &mut st,
        &hub5,
        &cfg,
        &stats,
        rbitcoin_ibd::ibd::assign::AssignDepth::Full,
        None,
    );
    assert!(
        may_serve(&st, 9, &taken2.block_hash()),
        "the peer whose chain this node took is asked again"
    );
    assert!(
        !may_serve(&st, 11, &taken2.block_hash()),
        "a peer that left where this node confirmed a different block has still left"
    );
    // With no peer that holds a block by what it announced, the header peer
    // is asked too.
    st.slots[1].chain.note_notfound(
        taken2.block_hash(),
        rbitcoin_ibd::ibd::peer_io::ibd_mono_ms(),
    );
    st.slots[2].chain.note_notfound(
        taken2.block_hash(),
        rbitcoin_ibd::ibd::peer_io::ibd_mono_ms(),
    );
    assert!(may_serve(&st, 8, &taken2.block_hash()));

    // A sixth, on its own hub, because a probe must say what a peer has. It
    // asks after the path block below the top alone, and a reply on that
    // block starts with the top, so it shows the whole path, also from a peer
    // whose chain ends at the top. A peer that does not show it is asked from
    // the confirmed tip, where an empty reply is a chain that ends there. The
    // probe is not a walk answer, and a reply with a header the walk has not
    // seen gets the walk's own ask. An empty reply to a walk ask is a
    // caught-up peer as well as one behind, so that peer is probed again.
    let (_dir6, hub6, gen6) = hw_hub("header-walk-probe");
    let (mut head, mut head_rx) = slot(13);
    let (mut caught, mut caught_rx) = slot(14);
    let (mut behind, mut behind_rx) = slot(15);
    let (mut fallback, mut fallback_rx) = slot(26);
    let (mut side, mut side_rx) = slot(16);
    head.first_data_ms = 50;
    caught.first_data_ms = 5_000;
    behind.first_data_ms = 6_000;
    fallback.first_data_ms = 6_500;
    side.first_data_ms = 7_000;
    let mut st = IbdWorkState::new(
        vec![head, caught, behind, fallback, side],
        Some(gen6),
        Some(0),
    );
    assert!(send_getheaders(&mut st, &hub6).unwrap());
    assert_eq!(drain_getheaders(&mut head_rx), 1);
    let path = [mine(gen6, 51), mine(mine(gen6, 51).block_hash(), 52)];
    apply(&mut st, &hub6, 13, path.to_vec());
    assert_eq!(st.header_walk.reserved, Some(13));
    let _ = take_header_ask(&mut st, 13);

    probe_unprobed_peer(&mut st, &hub6);
    assert!(send_getheaders(&mut st, &hub6).unwrap());
    let locator = getheaders_locator(&mut caught_rx).expect("the caught-up peer is probed");
    assert_eq!(
        locator,
        vec![path[0].block_hash()],
        "the probe asks after the path block below the top alone"
    );
    // An announcement that crosses the probe is not its reply.
    let stray = mine(BlockHash::from_byte_array([0x77; 32]), 53);
    apply(&mut st, &hub6, 14, vec![stray]);
    assert_eq!(
        st.header_walk.walk.peer,
        Some(14),
        "the probe ask stays open, so it can still expire"
    );
    // That stray batch went to the walk, which retired the peer from it.
    st.header_walk.walk_quiet.remove(&14);
    // A peer whose chain ends at the top answers with the top, and that
    // one reply shows the path.
    apply(&mut st, &hub6, 14, vec![path[1]]);
    assert_eq!(st.header_walk.probe_open, None);
    assert!(
        !st.header_walk.walk_quiet.contains(&14),
        "a probe reply is not a walk answer"
    );
    assert_eq!(st.header_walk.reserved, Some(13));
    assert!(may_serve(&st, 14, &path[1].block_hash()));
    assert!(
        !st.slots[1].chain.probe_from_tip(),
        "so it is not asked again from the tip"
    );

    // A peer without that block answers from genesis: this node sends genesis
    // itself, Core the header after it. One that stops at or below the tip
    // is asked again from the tip, where an empty reply is a chain that ends
    // there.
    probe_unprobed_peer(&mut st, &hub6);
    assert!(send_getheaders(&mut st, &hub6).unwrap());
    assert_eq!(getheaders_locator(&mut behind_rx).map(|l| l.len()), Some(1));
    apply(&mut st, &hub6, 15, vec![hub6.header_of(&gen6).unwrap()]);
    assert_eq!(st.header_walk.probe_open, None);
    assert!(st.slots[2].chain.probe_from_tip());
    probe_unprobed_peer(&mut st, &hub6);
    assert!(send_getheaders(&mut st, &hub6).unwrap());
    let locator = getheaders_locator(&mut behind_rx).expect("the peer is asked again");
    assert_eq!(locator.first(), Some(&gen6), "from the confirmed tip");
    assert!(
        !st.slots[2].chain.probe_from_tip(),
        "and the probe after that asks below the top again"
    );
    apply(&mut st, &hub6, 15, Vec::new());
    assert!(
        st.slots[2].chain.left_path_by(&st.height_to_hash, 1),
        "a peer with nothing above the tip does not hold a path block"
    );
    probe_unprobed_peer(&mut st, &hub6);
    assert!(send_getheaders(&mut st, &hub6).unwrap());
    assert!(getheaders_locator(&mut fallback_rx).is_some());
    // A reply from genesis that already goes past the tip says what a probe
    // from the tip would.
    apply(&mut st, &hub6, 26, vec![mine(gen6, 55)]);
    assert_eq!(st.header_walk.probe_open, None);
    assert!(!st.slots[3].chain.probe_from_tip());
    assert!(st.slots[3].chain.left_path_by(&st.height_to_hash, 1));
    st.header_walk.challenge = None;

    // A reply that runs past the top shows the path too. Its new header is
    // one the walk has not seen, so that peer gets the walk's own ask.
    probe_unprobed_peer(&mut st, &hub6);
    assert!(send_getheaders(&mut st, &hub6).unwrap());
    assert!(getheaders_locator(&mut side_rx).is_some());
    apply(
        &mut st,
        &hub6,
        16,
        vec![path[1], mine(path[1].block_hash(), 54)],
    );
    assert!(st.slots[4].chain.shows(&st.height_to_hash, 2));
    assert_eq!(st.header_walk.challenge, Some(16));
    st.header_walk.challenge = None;

    // A block inv's ask carries the path top, so an empty reply is a peer at
    // that top as well as one behind it.
    note_block_inv(&mut st, 14);
    assert!(send_getheaders(&mut st, &hub6).unwrap());
    assert!(getheaders_locator(&mut caught_rx).is_some());
    apply(&mut st, &hub6, 14, Vec::new());
    assert!(
        may_serve(&st, 14, &path[1].block_hash()),
        "an empty walk reply does not take a caught-up peer off the path"
    );
    assert!(
        !st.slots[1].chain.probed(),
        "an empty walk reply is followed by a probe"
    );

    // A late reply to a walk ask could be read as the probe's, so a peer
    // with one out is neither picked nor asked.
    st.header_walk.walk.peer = None;
    st.header_walk.walk.at = None;
    st.header_walk.walk.prev_peer = Some(14);
    probe_unprobed_peer(&mut st, &hub6);
    assert_ne!(st.header_walk.probe, Some(14));
    st.header_walk.probe = Some(14);
    assert!(send_getheaders(&mut st, &hub6).unwrap());
    assert_eq!(st.header_walk.probe, None);
    assert_ne!(st.header_walk.probe_open, Some(14));
    assert!(!st.slots[1].chain.probed(), "it is picked again later");
    // Neither is a peer with an expired walk ask that it has not answered,
    // after another peer's expiry took the lane's last slot for it.
    st.header_walk.walk.prev_peer = None;
    st.header_walk.header_misses.insert(14, 1);
    probe_unprobed_peer(&mut st, &hub6);
    assert_ne!(st.header_walk.probe, Some(14));
    st.header_walk.header_misses.clear();

    // An open probe keeps the lane until it is answered or expires, also
    // when the walk has nothing left to ask.
    for s in &mut st.slots {
        s.peer_height = 0;
    }
    st.header_walk.walk.peer = None;
    st.header_walk.walk.at = None;
    probe_unprobed_peer(&mut st, &hub6);
    assert_eq!(st.header_walk.probe, Some(14));
    assert!(send_getheaders(&mut st, &hub6).unwrap());
    assert_eq!(st.header_walk.probe_open, Some(14));
    let _ = send_getheaders(&mut st, &hub6);
    assert_eq!(
        st.header_walk.walk.peer,
        Some(14),
        "the probe keeps its lane"
    );
    // With header sync otherwise done, the poll still asks once the probe is
    // past its window, so the ask that expires it is sent.
    st.headers_done = true;
    let quiet = || HeaderPollIn {
        live: 0,
        need_ready_headroom: false,
        lag: 0,
        min_cache: 0,
        fan: 0,
    };
    assert!(matches!(header_poll(&st, quiet()), HeaderPoll::Wait));
    age_header_ask(&mut st);
    assert!(
        matches!(header_poll(&st, quiet()), HeaderPoll::Ask),
        "a probe past its window is polled"
    );
    let _ = send_getheaders(&mut st, &hub6);
    assert_eq!(
        st.header_walk.probe_open, None,
        "an unanswered probe expires"
    );

    // A seventh, on its own hub, because a rewind replaces the confirmed
    // blocks a peer's record took as its chain: that peer is not asked for
    // the new chain's blocks, and one that had shown the new chain, all of
    // it or only its top, is.
    let (_dir7, hub7, gen7) = hw_hub("header-walk-rewound");
    let l1 = mine_block(gen7, 1);
    hub7.accept_block(l1.clone()).unwrap();
    let l2 = mine_block(l1.block_hash(), 2);
    hub7.accept_block(l2.clone()).unwrap();
    let w1 = mine(gen7, 71);
    let w2 = mine(w1.block_hash(), 72);
    let w3 = mine(w2.block_hash(), 73);
    for w in [&w1, &w2, &w3] {
        hub7.ensure_header(w).unwrap();
    }
    let (old, _old_rx) = slot(17);
    let (fresh, _fresh_rx) = slot(18);
    let (taken, _taken_rx) = slot(19);
    let (suffix, _suffix_rx) = slot(20);
    let mut st = IbdWorkState::new(
        vec![old, fresh, taken, suffix],
        hub7.tip_hash(),
        hub7.tip_height(),
    );
    let confirmed = |h| rbitcoin_ibd::ibd::peer_chain::confirmed_at(&hub7, h);
    let l3 = mine(l2.block_hash(), 74);
    st.slots[0].chain.note_headers(
        &st.height_to_hash,
        confirmed,
        2,
        1,
        &[l1.header, l2.header, l3],
    );
    st.slots[2]
        .chain
        .note_headers(&st.height_to_hash, confirmed, 2, 1, &[w1, w2]);
    // Announced only the new chain's top, above the old tip.
    st.slots[3]
        .chain
        .note_headers(&st.height_to_hash, confirmed, 2, 3, &[w3]);
    st.header_walk.tip.hash = Some(w3.block_hash());
    st.header_walk.tip.height = 3;
    let shared = Mutex::new(st);
    assert!(rbitcoin_ibd::ibd::reorg::consider_disconnected_heavier(&shared, &hub7).unwrap());
    let st = shared.into_inner().unwrap_or_else(|err| err.into_inner());
    assert_eq!(st.height_to_hash.get(&1), Some(&w1.block_hash()));
    assert!(
        !may_serve(&st, 17, &w1.block_hash()),
        "a peer on the rewound chain is not asked for the new one"
    );
    assert!(!st.slots[0].chain.probed(), "and is probed again");
    assert!(
        !st.slots[1].chain.left_path_by(&st.height_to_hash, 1),
        "a peer with no record is not left stale by the rewind"
    );
    assert!(!may_serve(&st, 18, &w1.block_hash()));
    assert!(
        may_serve(&st, 19, &w1.block_hash()),
        "a peer whose split is the new chain's block shows it"
    );
    assert!(
        may_serve(&st, 20, &w3.block_hash()),
        "a peer that announced the new chain is asked for it"
    );

    // An eighth, because a block is asked only of a peer whose chain showed
    // it: a peer whose full reply ended below the block, or one with no
    // record, is not asked for it while another peer shows it. With no peer
    // that shows a block, a peer that has not left the path is asked first.
    let (_dir8, hub8, gen8) = hw_hub("header-walk-shown");
    let (head, _head_rx) = slot(22);
    let (full, _full_rx) = slot(23);
    let (blank, _blank_rx) = slot(24);
    let (left, _left_rx) = slot(25);
    let mut st = IbdWorkState::new(vec![head, full, blank, left], Some(gen8), Some(0));
    let mut prev = gen8;
    let mut chain8 = Vec::new();
    for n in 0..2_004u32 {
        let h = mine(prev, 90_000 + n);
        prev = h.block_hash();
        chain8.push(h);
    }
    for (i, h) in chain8.iter().enumerate() {
        st.record_height(h.block_hash(), i as u32 + 1);
        st.height_to_hash.insert(i as u32 + 1, h.block_hash());
    }
    st.header_walk.reserved = Some(22);
    let none = |_| None;
    let path8 = st.height_to_hash.clone();
    st.slots[0]
        .chain
        .note_headers(&path8, none, 0, 1, &chain8[..2_003]);
    st.slots[1]
        .chain
        .note_headers(&path8, none, 0, 1, &chain8[..2_000]);
    let fork = mine(chain8[0].block_hash(), 99_999);
    st.slots[3].chain.note_headers(&path8, none, 0, 2, &[fork]);
    let at = |h: u32| chain8[h as usize - 1].block_hash();
    assert!(may_serve(&st, 23, &at(100)));
    assert!(
        !may_serve(&st, 22, &at(100)),
        "the header peer stays on headers while another peer shows the block"
    );
    assert!(
        !may_serve(&st, 23, &at(2_003)),
        "a full reply that ended below a block does not show it"
    );
    assert!(
        !may_serve(&st, 24, &at(2_003)),
        "a peer with no record is not asked for a block another peer shows"
    );
    assert!(
        may_serve(&st, 22, &at(2_003)),
        "the header peer shows it alone"
    );
    assert!(may_serve(&st, 24, &at(2_004)));
    assert!(
        !may_serve(&st, 25, &at(2_004)),
        "with nobody showing a block, a peer that left the path is not asked"
    );
    // A peer whose record stops short of the next blocks is probed again; one
    // probed just now is not.
    st.max_ordered_height = 2_004;
    probe_unprobed_peer(&mut st, &hub8);
    assert_eq!(st.header_walk.probe, Some(23));
    st.header_walk.probe = None;
    st.slots[1].chain.note_probe_sent(Instant::now(), true);
    probe_unprobed_peer(&mut st, &hub8);
    assert_eq!(
        st.header_walk.probe,
        Some(24),
        "the next is the peer with no record"
    );
}

/// A long chain on an invalid block stays refused past the cap on
/// remembered tips: the newest link is kept.
#[test]
fn a_long_chain_on_an_invalid_block_stays_refused() {
    let (_dir, _hub, gen) = hw_hub("header-walk-refuse-cap");
    let (mut st, _rx0) = single_slot_state(gen);
    let bad = mine(gen, 1);
    st.reorg.invalid.mark(bad.block_hash().to_byte_array());
    let mut prev = bad.block_hash();
    let mut branch = None;
    for n in 0..1_100u32 {
        let next = mine(prev, 2 + n);
        assert!(
            refuse_invalid_batch(&mut st, 0, &[next]),
            "batch {n} builds on the refused chain"
        );
        prev = next.block_hash();
        if n == 100 {
            // A second branch off the invalid block, refused once.
            let side = mine(bad.block_hash(), 5_000);
            assert!(refuse_invalid_batch(&mut st, 0, &[side]));
            branch = Some(side.block_hash());
        }
    }
    let side_next = mine(branch.unwrap(), 5_001);
    assert!(
        refuse_invalid_batch(&mut st, 0, &[side_next]),
        "a branch refused after the oldest tips is still refused past the cap"
    );

    // A batch that is not one linked chain does not build on the invalid
    // block, so its last header is not remembered: an honest header cannot
    // be refused by sending it after one that is.
    let honest1 = mine(gen, 7_001);
    let honest2 = mine(honest1.block_hash(), 7_002);
    let junk = Header {
        prev_blockhash: bad.block_hash(),
        ..honest1
    };
    assert!(!refuse_invalid_batch(&mut st, 0, &[junk, honest2]));
    assert!(!refuse_invalid_batch(&mut st, 0, &[bad, honest1]));
    assert!(
        !refuse_invalid_batch(&mut st, 0, &[honest1, honest2]),
        "the honest chain is not refused"
    );
}

/// A peer that announced the path and then forks below the confirmed tip no
/// longer shows path blocks, so it does not keep the header peer that
/// announced them from them.
#[test]
fn a_peer_that_forks_below_the_tip_does_not_keep_the_header_peer_off() {
    let (_dir, hub, gen) = hw_hub("header-walk-fork-below");
    let b1 = mine_block(gen, 1);
    hub.accept_block(b1.clone()).unwrap();
    let b2 = mine_block(b1.block_hash(), 2);
    hub.accept_block(b2.clone()).unwrap();
    let (mut head, _head_rx) = slot(0);
    let (mut other, _other_rx) = slot(1);
    head.first_data_ms = 50;
    other.first_data_ms = 5_000;
    let mut st = IbdWorkState::new(vec![head, other], Some(b2.block_hash()), Some(2));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let h3 = mine(b2.block_hash(), 3);
    let path = [h3, mine(h3.block_hash(), 4)];
    apply(&mut st, &hub, 0, path.to_vec());
    apply(&mut st, &hub, 1, path.to_vec());
    assert_eq!(st.header_walk.reserved, Some(0));
    assert!(st.slots[1].chain.shows(&st.height_to_hash, 3));
    apply(&mut st, &hub, 1, vec![mine(b1.block_hash(), 92)]);
    assert!(
        !st.slots[1].chain.shows(&st.height_to_hash, 3),
        "a peer that left the path does not show a block on it"
    );
    assert!(
        may_serve(&st, 0, &path[0].block_hash()),
        "the header peer that announced the block is still asked"
    );
}

/// When the failure cannot be written, this process still retires the
/// candidate, but the retired walk is not left on disk as the resume point.
#[test]
fn a_retire_whose_failure_is_not_written_leaves_no_resume_point() {
    let (_dir, hub, gen) = hw_hub("header-walk-retire-unsaved");
    let store = hub.query.store().path().to_path_buf();
    std::fs::create_dir(store.join("block.invalid")).unwrap();
    let (s1, _rx1) = slot(1);
    let mut st = IbdWorkState::new(vec![s1], Some(gen), Some(0));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let p1 = mine(gen, 61);
    apply(&mut st, &hub, 1, vec![p1, mine(p1.block_hash(), 62)]);
    assert_eq!(hub.best_header_height(), 2);
    assert!(st.is_on_path(&p1.block_hash(), 1));
    rbitcoin_ibd::ibd::events::apply_consensus_invalid_reject(
        &mut st,
        1,
        p1.block_hash(),
        "bad block: coinbase excess value",
        &hub,
    );
    assert_eq!(st.header_walk.tip_height(), 0, "the candidate is retired");
    assert_eq!(
        hub.best_header_height(),
        0,
        "the retired tip is not reported"
    );
    assert!(
        !store.join("header.adopt").exists(),
        "a retired walk is not the resume point while its failure is not on disk"
    );
    assert!(
        !hub.note_failed_connect(p1.block_hash()),
        "a mark whose write failed is still not on disk"
    );
    save_adopt(&mut st, &hub);
    assert!(
        !store.join("header.adopt").exists(),
        "no walk is saved while a failure is not on disk"
    );
    std::fs::remove_dir(store.join("block.invalid")).unwrap();
    assert!(
        hub.note_failed_connect(p1.block_hash()),
        "once the file can be written the pending mark goes to disk"
    );
    assert!(std::fs::read(store.join("block.invalid"))
        .unwrap()
        .windows(32)
        .any(|w| w == p1.block_hash().as_byte_array()));
    save_adopt(&mut st, &hub);
    assert!(store.join("header.adopt").exists());
}

#[test]
fn idle_header_requests_rotate_and_skip_a_short_peer() {
    let (_dir, hub, gen) = hw_hub("header-walk-rotate");
    let (a, mut rx_a) = slot(0);
    let (b, mut rx_b) = slot(1);
    let (mut short, mut rx_short) = slot(2);
    short.peer_height = 10;
    let mut st = IbdWorkState::new(vec![a, b, short], Some(gen), Some(0));
    st.header_walk.origin = true;
    st.header_walk.tip.height = 100;
    st.ordered.clear();
    for _ in 0..ORDERED_HEADERS_SOFT_CAP {
        push_dummy(&mut st, 0);
    }
    let mut got = [0u32; 3];
    for _ in 0..6 {
        assert!(send_getheaders(&mut st, &hub).unwrap());
        if rx_a.try_recv().is_ok() {
            got[0] += 1;
        }
        if rx_b.try_recv().is_ok() {
            got[1] += 1;
        }
        if rx_short.try_recv().is_ok() {
            got[2] += 1;
        }
        if let Some(peer) = st.header_walk.walk.peer {
            let _ = take_header_ask(&mut st, peer);
        }
    }
    assert_eq!(got[2], 0, "a peer at or below the walk tip is not asked");
    assert_eq!(got[0], 6, "one peer keeps the walk until they miss");
    assert_eq!(got[1], 0, "a second tall peer is not asked in parallel");
}

#[test]
fn a_challenger_can_extend_past_the_current_tip() {
    let (_dir, mut hub, gen) = hw_hub("header-challenger-extend");
    let common = mine(gen, 1);
    let current = mine(common.block_hash(), 2);
    let current_tip = mine(current.block_hash(), 3);
    let side = mine(common.block_hash(), 12);
    let side_tip = mine(side.block_hash(), 13);
    let heavier = mine(side_tip.block_hash(), 14);
    hub.milestone.height = 4;
    let (first, mut first_rx) = slot(0);
    let (second, mut second_rx) = slot(1);
    let mut st = IbdWorkState::new(vec![first, second], Some(gen), Some(0));
    fill_queue(&mut st);

    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = drain_getheaders(&mut first_rx);
    apply(&mut st, &hub, 0, vec![common]);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = drain_getheaders(&mut first_rx);
    apply(&mut st, &hub, 0, vec![current, current_tip]);
    assert_eq!(st.header_walk.tip_hash(), Some(current_tip.block_hash()));

    apply_peer_event(
        &mut st,
        &hub,
        PeerEvent::BlocksInv {
            peer: 1,
            hashes: vec![side_tip.block_hash()],
        },
        &AtomicU32::new(0),
        &mut AddrMan::new(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
        None,
    );
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(drain_getheaders(&mut second_rx), 1);
    apply(&mut st, &hub, 1, vec![side, side_tip]);
    assert_eq!(st.header_walk.tip_hash(), Some(current_tip.block_hash()));
    assert!(st.header_walk.challenger.is_some());

    apply(&mut st, &hub, 1, vec![heavier]);
    assert_eq!(st.header_walk.tip_hash(), Some(heavier.block_hash()));
    assert_eq!(st.header_walk.tip_height(), 4);
    assert!(st.header_walk.challenger.is_none());
    assert_eq!(
        hub.query.milestone_header_at(4),
        Some(heavier.block_hash().to_byte_array())
    );
}

/// A batch that extends the challenger through a header this peer cannot
/// reopen (it sent that header's copies) is refused, though its first header
/// reopens: a challenger that then beat the candidate would move the walk
/// onto a header no peer is asked for (#1992).
#[test]
fn a_challenger_extension_through_a_header_still_abandoned_is_refused() {
    let (_dir, mut hub, gen) = hw_hub("reopen-challenger");
    let common = mine(gen, 1);
    let current = mine(common.block_hash(), 2);
    let current_tip = mine(current.block_hash(), 3);
    let side = mine(common.block_hash(), 12);
    let side_tip = mine(side.block_hash(), 13);
    let x4 = mine(side_tip.block_hash(), 14);
    let x5 = mine(x4.block_hash(), 15);
    hub.milestone.height = 5;
    let (first, mut first_rx) = slot(0);
    let (second, mut second_rx) = slot(1);
    let mut st = IbdWorkState::new(vec![first, second], Some(gen), Some(0));
    fill_queue(&mut st);

    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = drain_getheaders(&mut first_rx);
    apply(&mut st, &hub, 0, vec![common]);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = drain_getheaders(&mut first_rx);
    apply(&mut st, &hub, 0, vec![current, current_tip]);
    apply_peer_event(
        &mut st,
        &hub,
        PeerEvent::BlocksInv {
            peer: 1,
            hashes: vec![side_tip.block_hash()],
        },
        &AtomicU32::new(0),
        &mut AddrMan::new(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
        None,
    );
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = drain_getheaders(&mut second_rx);
    apply(&mut st, &hub, 1, vec![side, side_tip]);
    assert!(
        st.header_walk.challenger.is_some(),
        "the side chain challenges"
    );

    // x4 was abandoned for another peer's copies, x5 for peer 1's own.
    let other = rbitcoin_net::NetAddr::from_socket(([10, 9, 9, 9], 0).into());
    let me = st.slots.iter().find(|s| s.id == 1).unwrap().copy_sender();
    for (h, sender) in [(x4, other), (x5, me)] {
        let mut copies = MutatedCopies::default();
        for _ in 0..3 {
            copies.note(Some(sender));
        }
        st.mutated_copies.insert(h.block_hash(), copies);
        st.unservable.insert(h.block_hash());
    }
    apply(&mut st, &hub, 1, vec![x4, x5]);
    assert_ne!(
        st.header_walk.tip_hash(),
        Some(x5.block_hash()),
        "the walk does not move onto a header still abandoned"
    );
    assert!(st
        .header_walk
        .challenger
        .as_ref()
        .is_none_or(|c| c.tip.hash != Some(x5.block_hash())));
    assert!(st.unservable.contains(&x5.block_hash()));
    assert!(
        st.unservable.contains(&x4.block_hash()),
        "the refused batch gives x4's reopen back"
    );
}

/// Median time while the tip is still genesis, then that same hub confirms
/// a stale ancestor and rewinds onto it. Retarget is a second hub: its
/// period length is not regtest difficulty, and each checkpoint layout
/// replaces the candidate the previous layout measured.
#[test]
#[allow(clippy::cognitive_complexity)] // one chain story, many context arms
fn a_heavier_header_chain_keeps_its_context() {
    {
        let (_dir, mut hub) = super::tiny_genesis_hub("header-heavier-chain");

        // Eleven ancestors on a genesis tip. A confirmed block would hide this median.
        let gen = hub.tip_hash().unwrap();
        let chain = (1..=12).fold((Vec::new(), gen), |(mut headers, prev), n| {
            let header = mine(prev, n);
            headers.push(header);
            (headers, header.block_hash())
        });
        let main = chain.0;
        let side12 = mine(main[10].block_hash(), 32);
        let (first, mut first_rx) = slot(0);
        let (second, mut second_rx) = slot(1);
        let mut st = IbdWorkState::new(vec![first, second], Some(gen), Some(0));
        fill_queue(&mut st);

        assert!(send_getheaders(&mut st, &hub).unwrap());
        let _ = drain_getheaders(&mut first_rx);
        apply(&mut st, &hub, 0, main[..11].to_vec());
        assert!(send_getheaders(&mut st, &hub).unwrap());
        let _ = drain_getheaders(&mut first_rx);
        apply(&mut st, &hub, 0, main[11..].to_vec());
        let current_tip = main[11].block_hash();

        apply_peer_event(
            &mut st,
            &hub,
            PeerEvent::BlocksInv {
                peer: 1,
                hashes: vec![side12.block_hash()],
            },
            &AtomicU32::new(0),
            &mut AddrMan::new(),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
            None,
        );
        assert!(send_getheaders(&mut st, &hub).unwrap());
        assert_eq!(drain_getheaders(&mut second_rx), 1);
        apply(&mut st, &hub, 1, vec![side12]);
        assert!(st.header_walk.challenger.is_some());

        let side_times = st
            .header_walk
            .challenger
            .as_ref()
            .unwrap()
            .tip
            .times
            .clone();
        let mtp = rbitcoin_primitives::median_time_past_times(
            rbitcoin_primitives::MedianWindow::new(&side_times).unwrap(),
        );
        let invalid = mine_at(side12.block_hash(), 40, mtp);
        apply(&mut st, &hub, 1, vec![invalid]);
        assert_eq!(st.header_walk.tip_hash(), Some(current_tip));
        assert_eq!(
            st.header_walk.challenger.as_ref().unwrap().tip.hash,
            Some(side12.block_hash())
        );

        let valid = mine_at(side12.block_hash(), 41, mtp + 1);
        apply(&mut st, &hub, 1, vec![valid]);
        assert_eq!(st.header_walk.tip_hash(), Some(valid.block_hash()));
        {
            // A stale height-1 anchor on this hub. The median-time walk left the confirmed tip at genesis.
            let gen = hub.tip_hash().unwrap();
            let stale = mine_block(gen, 1);
            hub.accept_block(stale.clone()).unwrap();
            assert_eq!(hub.tip_height(), Some(1));
            let stale_hash = stale.block_hash();
            let stale_next = mine(stale_hash, 2);
            let mut floor = [0u8; 32];
            floor[31] = 1;
            hub.milestone = milestone(2, stale_next.block_hash(), floor);
            // Mainnet sets this above the confirmed tip for most of IBD. One
            // header on that tip is below the threshold; the chain is not.
            hub.set_minimum_chain_work(Some([0xff; 32]));
            let (s0, _rx0) = slot(0);
            let mut st = IbdWorkState::new(vec![s0], hub.tip_hash(), hub.tip_height());
            fill_queue(&mut st);
            assert!(send_getheaders(&mut st, &hub).unwrap());
            apply(&mut st, &hub, 0, vec![stale_next]);
            assert!(st.header_walk.proven);
            assert!(
                skips(&hub, 2, stale_next.block_hash().as_byte_array()),
                "the first chain through the anchor may skip until a heavier one wins"
            );

            let mut prev = gen;
            let mut honest = Vec::new();
            for n in 10..16 {
                let hdr = mine(prev, n);
                prev = hdr.block_hash();
                honest.push(hdr);
            }
            let heavy = prev;
            apply(&mut st, &hub, 0, honest);
            assert!(
                st.slots[0].alive,
                "a heavier chain forking below the confirmed tip does not disconnect"
            );
            assert_eq!(st.header_walk.tip_hash(), Some(heavy));
            assert_eq!(st.header_walk.tip_height(), 6);
            assert!(
                !skips(&hub, 2, stale_next.block_hash().as_byte_array()),
                "script skip does not stay on the chain that lost"
            );
        }
        {
            // Rewind onto the confirmed chain this hub just grew past the stale block.
            let have = hub.tip_height().unwrap();
            let shared = Arc::new(hub);
            shared
                .mine(5 - have, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
                .unwrap();
            hub = Arc::into_inner(shared).expect("mine released the hub");
            let base_height = hub.tip_height().unwrap();
            let base_hash = hub.tip_hash().unwrap();
            let base_header = hub.tip_header().unwrap();
            let (s0, _rx0) = slot(0);
            let mut st = IbdWorkState::new(vec![s0], Some(base_hash), Some(base_height));
            fill_queue(&mut st);
            let first = mine_at(base_hash, 50, base_header.time + 1);
            let second = mine_at(first.block_hash(), 51, base_header.time + 2);
            // The confirmed tip is stamped at the test clock, so the walk's
            // header-rate cap is zero unless the clock moves ahead of it.
            hub.clock
                .set_mock((u64::from(base_header.time) + 10_000) as i64);

            set_min_work(&mut hub, [0; 32]);
            assert!(send_getheaders(&mut st, &hub).unwrap());
            apply(&mut st, &hub, 0, vec![first, second]);
            set_min_work(&mut hub, [0xff; 32]);
            asked_empty(&mut st, &hub, 0);
            assert_eq!(st.header_walk.tip_hash(), Some(base_hash));
            assert_eq!(st.header_walk.tip_height(), base_height);
            assert_eq!(
                st.header_walk.tip.work,
                Work::from_be_bytes(st.header_walk.base_work)
            );
            assert!(
                st.header_walk.tip.work > Work::from_be_bytes([0; 32]),
                "an empty rewind keeps the confirmed chain's work"
            );

            set_min_work(&mut hub, [0; 32]);
            assert!(send_getheaders(&mut st, &hub).unwrap());
            apply(&mut st, &hub, 0, vec![first, second]);
            assert_eq!(st.header_walk.tip_hash(), Some(second.block_hash()));
            assert_eq!(st.header_walk.tip_height(), base_height + 2);

            let parent = hub
                .query
                .wire_header_at_height(rbitcoin_primitives::Height(base_height - 1))
                .unwrap();
            let side = mine_at(parent.block_hash(), 52, parent.time + 1);
            apply(&mut st, &hub, 0, vec![side]);
            assert_eq!(
                st.header_walk.tip_hash(),
                Some(second.block_hash()),
                "one less-work header from the confirmed parent does not replace the walk"
            );
        }
    }
    {
        // Retarget every 20 blocks. The walks above leave regtest difficulty in place.
        let (_dir, mut hub) =
            rbitcoin_net::chain::tiny_regtest_hub_labeled("header-heavier-retarget");
        hub.ensure_genesis().unwrap();
        arm_retarget(&mut hub);
        {
            let gen_hash = hub.tip_hash().unwrap();
            let genesis = hub.header_of(&gen_hash).unwrap();
            let (s0, _rx0) = slot(0);
            let mut st = IbdWorkState::new(vec![s0], Some(gen_hash), Some(0));
            fill_queue(&mut st);
            assert_eq!(hub.params.difficulty_adjustment_interval(), 20);
            let chain = extend_chain(&hub, &genesis, &[], 45, 1);
            assert!(send_getheaders(&mut st, &hub).unwrap());
            apply(&mut st, &hub, 0, chain[..20].to_vec());
            assert!(st.slots[0].alive, "the first period is valid");
            assert_eq!(st.header_walk.tip_height(), 20);
            assert!(send_getheaders(&mut st, &hub).unwrap());
            apply(&mut st, &hub, 0, chain[20..40].to_vec());
            assert!(
                st.slots[0].alive,
                "the retarget at the period start is valid"
            );
            assert_eq!(st.header_walk.tip_height(), 40);
            assert!(send_getheaders(&mut st, &hub).unwrap());
            apply(&mut st, &hub, 0, chain[40..].to_vec());
            assert!(st.slots[0].alive, "the walk continues past that retarget");
            assert_eq!(st.header_walk.tip_height(), 45);

            let fork = extend_chain(&hub, &genesis, &chain[..20], 30, 2);
            let fork_tip = fork.last().unwrap().block_hash();
            apply(&mut st, &hub, 0, fork);
            assert!(
                st.slots[0].alive,
                "a heavier fork whose period start is only on the fork checkpoint is valid"
            );
            assert_eq!(st.header_walk.tip_height(), 50);
            assert_eq!(st.header_walk.tip_hash(), Some(fork_tip));
        }
        {
            // The gap fork replaces the candidate, so this rewind keeps its own checkpoints.
            let gen_hash = hub.tip_hash().unwrap();
            let genesis = hub.header_of(&gen_hash).unwrap();
            let (s0, _rx0) = slot(0);
            let mut st = IbdWorkState::new(vec![s0], Some(gen_hash), Some(0));
            fill_queue(&mut st);
            assert_eq!(hub.params.difficulty_adjustment_interval(), 20);
            let chain = extend_chain(&hub, &genesis, &[], 46, 1);
            assert!(send_getheaders(&mut st, &hub).unwrap());
            apply(&mut st, &hub, 0, chain[..16].to_vec());
            assert!(st.slots[0].alive);
            assert_eq!(st.header_walk.tip_height(), 16);
            assert!(send_getheaders(&mut st, &hub).unwrap());
            apply(&mut st, &hub, 0, chain[16..36].to_vec());
            assert!(
                st.slots[0].alive,
                "the retarget inside the second reply is valid"
            );
            assert_eq!(st.header_walk.tip_height(), 36);
            assert!(send_getheaders(&mut st, &hub).unwrap());
            apply(&mut st, &hub, 0, chain[36..].to_vec());
            assert!(st.slots[0].alive);
            assert_eq!(st.header_walk.tip_height(), 46);

            set_min_work(&mut hub, [0xff; 32]);
            asked_empty(&mut st, &hub, 0);
            assert_eq!(
                st.header_walk.tip_height(),
                36,
                "an empty reply steps back one checkpoint"
            );
            let checkpoint = st.header_walk.checkpoints.last().unwrap();
            assert_eq!(
                st.header_walk.tip_hash(),
                Some(checkpoint.hash),
                "an empty rewind lands on that checkpoint"
            );
            let checkpoint_work = Work::from_be_bytes(checkpoint.work);
            assert_eq!(st.header_walk.tip.work, checkpoint_work);
            assert!(
                checkpoint_work > Work::from_be_bytes([0; 32]),
                "an empty rewind keeps that checkpoint's work"
            );
            let next = extend_chain(&hub, &genesis, &chain[..36], 20, 3);
            let tip = next.last().unwrap().block_hash();
            set_min_work(&mut hub, [0; 32]);
            assert!(send_getheaders(&mut st, &hub).unwrap());
            apply(&mut st, &hub, 0, next);
            assert!(
                st.slots[0].alive,
                "the period start on the checkpoint we rewound to still checks nBits"
            );
            assert_eq!(st.header_walk.tip_height(), 56);
            assert_eq!(st.header_walk.tip_hash(), Some(tip));

            let lighter = extend_chain(&hub, &genesis, &[], 55, 4);
            apply(&mut st, &hub, 0, lighter);
            assert_eq!(
                st.header_walk.tip_hash(),
                Some(tip),
                "work before the restored checkpoint still counts when comparing a lighter fork"
            );
        }
        {
            // A second peer's snapshot. The rewind chain has no challenger and a different tip.
            let gen = hub.tip_hash().unwrap();
            let genesis = hub.header_of(&gen).unwrap();
            let main = extend_chain(&hub, &genesis, &[], 22, 1);
            let side = extend_chain(&hub, &genesis, &main[..20], 21, 2);
            hub.milestone.height = 41;
            let (first, mut first_rx) = slot(0);
            let (second, mut second_rx) = slot(1);
            let mut st = IbdWorkState::new(vec![first, second], Some(gen), Some(0));
            fill_queue(&mut st);

            assert!(send_getheaders(&mut st, &hub).unwrap());
            let _ = drain_getheaders(&mut first_rx);
            apply(&mut st, &hub, 0, main[..20].to_vec());
            assert!(send_getheaders(&mut st, &hub).unwrap());
            let _ = drain_getheaders(&mut first_rx);
            apply(&mut st, &hub, 0, main[20..].to_vec());
            assert_eq!(st.header_walk.tip_height(), 22);

            apply_peer_event(
                &mut st,
                &hub,
                PeerEvent::BlocksInv {
                    peer: 1,
                    hashes: vec![side[0].block_hash()],
                },
                &AtomicU32::new(0),
                &mut AddrMan::new(),
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
                None,
            );
            assert!(send_getheaders(&mut st, &hub).unwrap());
            assert_eq!(drain_getheaders(&mut second_rx), 1);
            apply(&mut st, &hub, 1, side[..2].to_vec());
            assert_eq!(st.header_walk.tip_hash(), Some(main[21].block_hash()));
            assert!(
                st.header_walk.challenger.is_some(),
                "a fork that misses the checkpoint is a challenger until it has more work"
            );

            apply(&mut st, &hub, 1, side[2..].to_vec());
            assert_eq!(st.header_walk.tip_height(), 41);
            assert_eq!(st.header_walk.tip_hash(), Some(side[20].block_hash()));
            assert!(st.header_walk.challenger.is_none());
            assert_eq!(
                hub.query.milestone_header_at(41),
                Some(side[20].block_hash().to_byte_array())
            );
        }
    }
}

fn getheaders_locator(rx: &mut mpsc::UnboundedReceiver<PeerCmd>) -> Option<Vec<BlockHash>> {
    loop {
        match rx.try_recv() {
            Ok(PeerCmd::GetHeaders { locator }) => return Some(locator),
            Ok(_) => {}
            Err(_) => return None,
        }
    }
}

fn drain_getheaders(rx: &mut mpsc::UnboundedReceiver<PeerCmd>) -> usize {
    let mut n = 0usize;
    loop {
        match rx.try_recv() {
            Ok(PeerCmd::GetHeaders { .. }) => n += 1,
            Ok(_) => {}
            Err(_) => return n,
        }
    }
}

fn age_header_ask(st: &mut IbdWorkState) {
    let old = Instant::now().checked_sub(Duration::from_secs(6));
    if st.header_walk.walk.peer.is_some() {
        st.header_walk.walk.at = old;
    }
}

/// Refill ask window/rotation, late lookahead from asked peer, refill below
/// floor, easy-bits lookahead rejection, and unsolicited lookahead ignore.
#[test]
fn lookahead_refill_late_floor_easy_and_unasked() {
    assert_refill_miss_and_late_lookahead();
    assert_floor_easy_and_unasked_lookahead();
}

fn assert_refill_miss_and_late_lookahead() {
    // 1. Refill ask waits inside window, then skips the peer that missed.
    {
        let (_dir, hub, gen) = hw_hub("header-walk-refill-miss");
        let (quiet, mut quiet_rx) = slot(0);
        let (mut busy, mut busy_rx) = slot(1);
        busy.in_flight.insert(BlockHash::from_byte_array([8u8; 32]));
        let mut st = IbdWorkState::new(vec![quiet, busy], Some(gen), Some(0));
        assert!(send_getheaders(&mut st, &hub).unwrap());
        assert_eq!(drain_getheaders(&mut quiet_rx), 1);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        assert_eq!(
            drain_getheaders(&mut quiet_rx),
            0,
            "a refill still inside the window is not sent again"
        );
        age_header_ask(&mut st);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        assert_eq!(drain_getheaders(&mut quiet_rx), 0);
        assert_eq!(drain_getheaders(&mut busy_rx), 1);
    }

    // 2. Late lookahead from asked peer still extends tip; unasked peer is ignored.
    {
        let (_dir, hub, gen) = hw_hub("header-walk-late");
        let good = mine(gen, 1);
        let (quiet, mut quiet_rx) = slot(0);
        let (mut busy, mut busy_rx) = slot(1);
        busy.in_flight.insert(BlockHash::from_byte_array([7u8; 32]));
        let mut st = IbdWorkState::new(vec![quiet, busy], Some(gen), Some(0));
        fill_queue(&mut st);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        assert_eq!(drain_getheaders(&mut quiet_rx), 1);
        age_header_ask(&mut st);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        assert_eq!(drain_getheaders(&mut quiet_rx), 0);
        assert_eq!(drain_getheaders(&mut busy_rx), 1);
        rbitcoin_log::capture_logs(true);
        apply(&mut st, &hub, 0, vec![good]);
        let logs = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        assert_eq!(
            st.header_walk.tip_hash(),
            Some(good.block_hash()),
            "a late look-ahead from the peer that was asked still extends the tip"
        );
        assert!(
            logs.iter()
                .any(|(level, line)| *level == rbitcoin_log::Level::Info
                    && line.contains("ibd: headers late")),
            "a late look-ahead is logged"
        );
        assert!(st.slots.iter().any(|s| s.id == 0 && s.alive));
        let next = mine(good.block_hash(), 2);
        let tip = st.header_walk.tip_hash();
        apply(&mut st, &hub, 2, vec![next]);
        assert_eq!(
            st.header_walk.tip_hash(),
            tip,
            "a look-ahead from a peer that was not asked is ignored"
        );
    }
}

fn assert_floor_easy_and_unasked_lookahead() {
    assert_refill_below_floor();
    assert_easy_bits_and_unasked_lookahead();
}

fn assert_refill_below_floor() {
    // 3. Queue refill below floor does not store successor.
    {
        let (_dir, mut hub, gen) = hw_hub("header-walk-refill");
        let a1 = mine(gen, 1);
        let a2 = mine(a1.block_hash(), 2);
        let a3 = mine(a2.block_hash(), 3);
        floor_above(&mut hub);
        let (mut st, _rx0) = single_slot_state(gen);
        queue_at_cap_ending_on(&mut st, &hub, a1);
        assert_eq!(st.ordered.back().copied(), Some(a1.block_hash()));
        let before = hub.query.store().header_count();
        assert!(send_getheaders(&mut st, &hub).unwrap());
        apply(&mut st, &hub, 0, vec![a2]);
        assert_eq!(
            hub.query.store().header_count(),
            before,
            "a short refill below the work floor is not stored"
        );
        assert_eq!(
            st.header_walk.tip_hash(),
            Some(a1.block_hash()),
            "a short refill below the floor does not move past the queued tail"
        );
        assert!(st.header_walk.walk_quiet.contains(&0));
        st.header_walk.walk_quiet.clear();
        for _ in 0..2 {
            let _ = pop_ordered_front(&mut st);
        }
        apply(&mut st, &hub, 0, vec![a2, a3]);
        assert_eq!(
            hub.query.store().header_count(),
            before,
            "a short refill below the work floor is not stored"
        );
        assert!(
            !st.ordered_set.contains(&a2.block_hash())
                && !st.ordered_set.contains(&a3.block_hash())
        );
    }
}

fn assert_easy_bits_and_unasked_lookahead() {
    // 4. Easy-bits lookahead disconnects sender; unsolicited lookahead from another peer is ignored.
    {
        let (_dir, hub, gen) = hw_hub("header-walk-easy");
        let honest = mine(gen, 1);
        let mut easy = honest;
        easy.bits = CompactTarget::from_consensus(0x2100ffff);
        let (s0, _rx0) = slot(0);
        let (s1, _rx1) = slot(1);
        let bad_addr = s0.addr;
        let mut st = IbdWorkState::new(vec![s0, s1], Some(gen), Some(0));
        fill_queue(&mut st);
        let before = hub.query.store().header_count();
        assert!(send_getheaders(&mut st, &hub).unwrap());
        apply(&mut st, &hub, 0, vec![easy]);
        assert_eq!(hub.query.store().header_count(), before);
        assert_eq!(st.header_walk.tip_hash(), Some(gen));
        assert!(st.header_walk.checkpoints().is_empty());
        assert!(
            !st.slots[0].alive,
            "the peer that sent the easy header is down"
        );
        assert!(st
            .addr_cooldown
            .contains_key(&rbitcoin_net::NetAddr::from_socket(bad_addr)));
        assert!(st.slots[1].alive);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        apply(&mut st, &hub, 1, vec![honest]);
        assert_eq!(st.header_walk.tip_hash(), Some(honest.block_hash()));
        assert_eq!(
            hub.query.store().header_count(),
            before,
            "a look-ahead at the soft cap is a checkpoint, not a header row"
        );
        assert_eq!(st.header_walk.checkpoints().len(), 1);
        assert!(st.slots[1].alive);
    }
    {
        let (_dir, hub, gen) = hw_hub("header-walk-unasked");
        let good = mine(gen, 1);
        let (s0, _rx0) = slot(0);
        let (s1, _rx1) = slot(1);
        let mut st = IbdWorkState::new(vec![s0, s1], Some(gen), Some(0));
        fill_queue(&mut st);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        apply(&mut st, &hub, 1, vec![good]);
        assert_eq!(st.header_walk.tip_hash(), Some(gen));
        assert!(st.header_walk.checkpoints().is_empty());
        assert!(st.slots[1].alive, "an unasked peer is not disconnected");
        apply(&mut st, &hub, 0, vec![good]);
        assert_eq!(st.header_walk.tip_hash(), Some(good.block_hash()));
        assert!(st.slots[1].alive);
    }
}

#[test]
fn off_path_headers_disconnect_the_peer_and_path_headers_do_not() {
    let (_dir, mut hub, gen) = hw_hub("header-walk-8");
    let h1 = mine(gen, 1);
    let h2 = mine(h1.block_hash(), 2);
    floor_unreachable(&mut hub);
    let owed = BlockHash::from_byte_array([0x5a; 32]);
    let (path_peer, _rx0) = slot(0);
    let (mut side_peer, _rx1) = slot(1);
    let path_addr = path_peer.addr;
    let side_addr = side_peer.addr;
    side_peer.track_insert(owed);
    let mut st = IbdWorkState::new(vec![path_peer, side_peer], Some(gen), Some(0));
    rbitcoin_ibd::ibd::assign::inflight_add_peer(&mut st.inflight, owed, 1);
    apply(&mut st, &hub, 0, vec![h1, h2]);
    assert!(st.slots.iter().any(|s| s.id == 0 && s.alive));
    assert!(!st
        .addr_cooldown
        .contains_key(&rbitcoin_net::NetAddr::from_socket(path_addr)));
    assert!(
        st.inflight.contains_key(&owed),
        "the side peer still owes the block while it is connected"
    );

    let mut prev = gen;
    let mut side = Vec::with_capacity(4_001);
    for n in 0..4_001 {
        let hdr = mine(prev, 10_000 + n);
        prev = hdr.block_hash();
        side.push(hdr);
    }
    apply(&mut st, &hub, 1, side);
    assert!(
        st.slots.iter().any(|s| s.id == 1 && !s.alive),
        "a peer over the off-path budget is disconnected"
    );
    assert!(st
        .addr_cooldown
        .contains_key(&rbitcoin_net::NetAddr::from_socket(side_addr)));
    assert!(st.slots.iter().any(|s| s.id == 0 && s.alive));
    assert!(
        !st.inflight.contains_key(&owed),
        "the disconnected peer's block getdata is free to ask another peer"
    );
}

fn push_dummy(st: &mut IbdWorkState, n: u32) {
    let mut b = [0x11; 32];
    b[28..32].copy_from_slice(&n.to_le_bytes());
    let h = BlockHash::from_byte_array(b);
    st.ordered.push_back(h);
    st.ordered_set.insert(h);
}

/// An anchor with no work floor, so a short header batch still extends.
fn floor_unreachable(hub: &mut ChainHub) {
    hub.milestone = milestone(840_000, BlockHash::from_byte_array([0xab; 32]), [0; 32]);
}

fn set_min_work(hub: &mut ChainHub, min_work_be: [u8; 32]) {
    match &mut hub.milestone.anchor {
        Some(anchor) => anchor.min_work_be = min_work_be,
        None => {
            hub.milestone.anchor = Some(rbitcoin_consensus::MilestoneAnchor {
                hash: BlockHash::from_byte_array([0xab; 32]),
                min_work_be,
            });
        }
    }
}

fn queue_at_cap_ending_on(st: &mut IbdWorkState, hub: &ChainHub, tail: Header) {
    let mut n = 0u32;
    while st.ordered.len() + 1 < ORDERED_HEADERS_SOFT_CAP {
        push_dummy(st, n);
        n += 1;
    }
    apply(st, hub, 0, vec![tail]);
}

#[test]
fn rewind_clears_a_milestone_hash_from_the_abandoned_chain() {
    let (_dir, mut hub, gen) = hw_hub("header-walk-milestone");
    let a1 = mine(gen, 1);
    let a2 = mine(a1.block_hash(), 2);
    let b1 = mine(gen, 11);
    let b2 = mine(b1.block_hash(), 12);
    hub.milestone.height = 2;
    hub.milestone.anchor = Some(rbitcoin_consensus::MilestoneAnchor {
        hash: b2.block_hash(),
        min_work_be: [0; 32],
    });
    let (s0, _rx0) = slot(0);
    let (s1, _rx1) = slot(1);
    let mut st = IbdWorkState::new(vec![s0, s1], Some(gen), Some(0));
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a1, a2]);
    assert_eq!(st.header_walk.milestone_hash(), Some(a2.block_hash()));
    set_min_work(&mut hub, [0xff; 32]);
    let side = BlockHash::from_byte_array([0x42; 32]);
    assert!(!note_off_path(&mut st, &hub, 0, side));
    assert!(!note_off_path(&mut st, &hub, 0, side));
    assert_eq!(st.header_walk.off_path.get(&0).map(|s| s.len()), Some(1));
    plant_on_queue(&mut st, a1.block_hash(), 1);
    plant_on_queue(&mut st, a2.block_hash(), 2);

    set_min_work(&mut hub, [0xff; 32]);
    asked_empty(&mut st, &hub, 0);
    asked_empty(&mut st, &hub, 1);
    assert_eq!(st.header_walk.tip_hash(), Some(gen));
    assert!(
        st.header_walk.off_path.is_empty(),
        "a rewind forgets side headers from the abandoned chain"
    );
    assert!(
        st.header_walk.milestone_hash().is_none(),
        "rewinding under the milestone drops the abandoned hash"
    );

    set_min_work(&mut hub, [0; 32]);
    apply(&mut st, &hub, 1, vec![b1, b2]);
    assert_eq!(st.header_walk.milestone_hash(), Some(b2.block_hash()));
}

/// Confirmed reorg milestone drop, origin stopping at queue tail, and refill
/// matching the first of two checkpoints.
#[test]
fn milestone_reorg_origin_tail_and_two_checkpoint_refill() {
    // 1. Confirmed reorg drops milestone hash only when fork is below it.
    {
        let (_dir, mut hub, gen) = hw_hub("header-walk-reorg-ms");
        let a1 = mine(gen, 1);
        let a2 = mine(a1.block_hash(), 2);
        hub.milestone.height = 2;
        hub.milestone.anchor = Some(rbitcoin_consensus::MilestoneAnchor {
            hash: a2.block_hash(),
            min_work_be: [0; 32],
        });
        let (mut st, _rx0) = single_slot_state(gen);
        fill_queue(&mut st);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        apply(&mut st, &hub, 0, vec![a1, a2]);
        assert_eq!(st.header_walk.base_height, 0);
        assert_eq!(st.header_walk.milestone_hash(), Some(a2.block_hash()));
        rbitcoin_log::capture_logs(true);
        hub.query.clear_milestone_path_above(2);
        on_confirmed_rewind(&mut st, &hub, 2);
        let above = rbitcoin_log::take_logs();
        assert_eq!(st.header_walk.milestone_hash(), Some(a2.block_hash()));
        assert_eq!(
            hub.query.milestone_header_at(2),
            Some(a2.block_hash().to_byte_array())
        );
        assert!(
            above
                .iter()
                .all(|(_, line)| !line.contains("milestone dropped")),
            "a reorg that stays above the milestone keeps the latched hash"
        );
        hub.query.clear_milestone_path_above(0);
        on_confirmed_rewind(&mut st, &hub, 0);
        let below = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        assert!(
            st.header_walk.milestone_hash().is_none(),
            "a fork under the milestone drops the latched hash and does not put it back"
        );
        assert!(
            below
                .iter()
                .any(|(level, line)| *level == rbitcoin_log::Level::Warn
                    && line.contains("ibd: headers milestone dropped")),
            "dropping the latch is logged so script checks staying on is visible"
        );
        st.header_walk = HeaderWalk::default();
        assert!(restore_adopt(&mut st, &hub));
        assert!(
            st.header_walk.milestone_hash().is_none(),
            "header.adopt does not restore a hash from below the fork"
        );
    }

    // 2. Origin stops at the queue tail rather than the stored header tip.
    {
        let (_dir, hub, gen) = hw_hub("header-walk-origin");
        let h1 = mine(gen, 1);
        let h2 = mine(h1.block_hash(), 2);
        let h3 = mine(h2.block_hash(), 3);
        let next = mine(h2.block_hash(), 4);
        let (mut st, _rx0) = single_slot_state(gen);
        apply(&mut st, &hub, 0, vec![h1, h2, h3]);
        fill_to_cap(&mut st);
        plant_on_queue(&mut st, h2.block_hash(), 2);
        st.height_to_hash.remove(&3);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        apply(&mut st, &hub, 0, vec![next]);
        assert_eq!(st.header_walk.tip_hash(), Some(next.block_hash()));
        assert_eq!(
            st.header_walk.base_height, 0,
            "the lead starts at the confirmed tip, not the stored queue tail"
        );
    }

    // 3. Refill matching the first of two checkpoints is stored.
    {
        let (_dir, hub, gen) = hw_hub("header-walk-two-ckpt");
        let a1 = mine(gen, 1);
        let a2 = mine(a1.block_hash(), 2);
        let a3 = mine(a2.block_hash(), 3);
        let a4 = mine(a3.block_hash(), 4);
        let (mut st, _rx0) = single_slot_state(gen);
        queue_at_cap_ending_on(&mut st, &hub, a1);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        apply(&mut st, &hub, 0, vec![a2, a3]);
        while st.ordered.len() + 4 > ORDERED_HEADERS_SOFT_CAP {
            let Some(dropped) = st.ordered.pop_front() else {
                break;
            };
            st.ordered_set.remove(&dropped);
        }
        assert!(send_getheaders(&mut st, &hub).unwrap());
        apply(&mut st, &hub, 0, vec![a4]);
        assert!(
            st.slots[0].alive,
            "the peer that extended the walk stays up"
        );
        assert_eq!(st.header_walk.checkpoints().len(), 2);
        let _ = pop_ordered_front(&mut st);
        let before = hub.query.store().header_count();
        apply(&mut st, &hub, 0, vec![a2, a3]);
        assert!(
            hub.query.store().header_count() > before,
            "a refill that matches the first checkpoint is stored"
        );
        assert!(hub
            .query
            .get_header_by_hash(a3.block_hash().as_byte_array())
            .unwrap()
            .is_some());
        assert_eq!(st.header_walk.checkpoints().len(), 2);
    }
}

fn mine_at(prev: BlockHash, n: u32, time: u32) -> Header {
    let mut h = Header {
        version: bitcoin::block::Version::from_consensus(4),
        prev_blockhash: prev,
        merkle_root: TxMerkleNode::from_byte_array([n as u8; 32]),
        time,
        bits: CompactTarget::from_consensus(0x207fffff),
        nonce: n,
    };
    rbitcoin_consensus::grind_regtest_pow(&mut h);
    h
}

#[test]
fn refill_that_contradicts_a_checkpoint_rewinds_and_stores() {
    let (_dir, hub, gen) = hw_hub("header-walk-rewind-miss");
    let a1 = mine(gen, 1);
    let a2 = mine(a1.block_hash(), 2);
    let mid = mine(a1.block_hash(), 9);
    let next = mine(mid.block_hash(), 10);
    let honest = mine(next.block_hash(), 11);
    let (mut st, _rx0) = single_slot_state(gen);
    queue_at_cap_ending_on(&mut st, &hub, a1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a2]);
    assert_eq!(st.header_walk.tip_hash(), Some(a2.block_hash()));
    let _ = pop_ordered_front(&mut st);
    let before = hub.query.store().header_count();
    apply(&mut st, &hub, 0, vec![mid, next, honest]);
    assert_eq!(hub.query.store().header_count(), before + 3);
    assert_eq!(st.header_walk.tip_hash(), Some(honest.block_hash()));
    assert!(st
        .header_walk
        .checkpoints()
        .iter()
        .all(|c| c.hash != a2.block_hash()));
    assert!(!st.header_walk.dead_ends.contains(&honest.block_hash()));
    assert!(hub
        .query
        .get_header_by_hash(honest.block_hash().as_byte_array())
        .unwrap()
        .is_some());
    assert!(st.slots[0].alive);
}

/// Lookahead ask latching, adopting a heavier chain below the floor without an
/// empty reply, short peers not blocking an empty rewind, and ignoring queued
/// side headers between checkpoints while the queue is full.
#[test]
fn lookahead_latch_heavier_below_floor_short_peer_rewind_and_between_checkpoints() {
    // 1. In-window lookahead ask waits for its reply instead of resending.
    let (_dir, hub, gen) = hw_hub("header-walk-latch");
    let good = mine(gen, 1);
    let (mut st, mut rx) = single_slot_state(gen);
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(matches!(rx.try_recv(), Ok(PeerCmd::GetHeaders { .. })));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(rx.try_recv().is_err());
    apply(&mut st, &hub, 0, vec![good]);
    assert_eq!(st.header_walk.tip_hash(), Some(good.block_hash()));
    assert!(st.slots[0].alive);

    // 2. Heavier chain below the floor replaces stale checkpoint without an empty reply.
    let (_dir, hub, gen) = hw_hub("header-walk-heavy-floor");
    let (mut st, _rx0) = single_slot_state(gen);
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let stale = mine(gen, 1);
    apply(&mut st, &hub, 0, vec![stale]);
    assert_eq!(st.header_walk.tip_hash(), Some(stale.block_hash()));
    let mut prev = gen;
    let honest: Vec<_> = (10..14)
        .map(|n| {
            let hdr = mine(prev, n);
            prev = hdr.block_hash();
            hdr
        })
        .collect();
    let tip = honest.last().unwrap().block_hash();
    apply(&mut st, &hub, 0, honest);
    assert_eq!(st.header_walk.tip_hash(), Some(tip));
    assert!(st.slots[0].alive);
    assert!(st
        .header_walk
        .checkpoints()
        .iter()
        .all(|c| c.hash != stale.block_hash()));

    // 3. A short peer does not block an empty rewind.
    let (_dir, mut hub, gen) = hw_hub("header-walk-short-empty");
    let a1 = mine(gen, 1);
    let a2 = mine(a1.block_hash(), 2);
    let (tall, _rx0) = slot(0);
    let (mut short, _rx1) = slot(1);
    short.peer_height = 1;
    let mut st = IbdWorkState::new(vec![tall, short], Some(gen), Some(0));
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a1, a2]);
    assert_eq!(st.header_walk.tip_height(), 2);
    plant_on_queue(&mut st, a1.block_hash(), 1);
    plant_on_queue(&mut st, a2.block_hash(), 2);
    set_min_work(&mut hub, [0xff; 32]);
    asked_empty(&mut st, &hub, 0);
    assert_eq!(st.header_walk.tip_hash(), Some(gen));
    assert!(st.slots.iter().any(|s| s.id == 1 && s.alive));

    // 4. Queued hash between checkpoints is not stored while the queue is full.
    let (_dir, mut hub, gen) = hw_hub("header-walk-between");
    let a1 = mine(gen, 1);
    floor_unreachable(&mut hub);
    let (mut st, _rx0) = single_slot_state(gen);
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a1]);
    let tip = st.header_walk.tip_hash();
    let before = hub.query.store().header_count();
    let side = mine(st.ordered[st.ordered.len() / 2], 40);
    apply(&mut st, &hub, 0, vec![side]);
    assert_eq!(hub.query.store().header_count(), before);
    assert_eq!(st.header_walk.tip_hash(), tip);
    assert!(!st.ordered_set.contains(&side.block_hash()));
}

/// Restored checkpoints preserve MTP windows and fork adoption, while a
/// missing parent header is consumed without disconnecting the peer.
#[test]
fn restored_checkpoint_times_missing_parent_and_fork_adoption() {
    // 1. Restored checkpoint MTP accepts a header below tip.time but rejects <= MTP.
    let (_dir, mut hub, gen) = hw_hub("header-walk-mtp");
    let mut prev = gen;
    let chain: Vec<_> = (1..=12)
        .map(|n| {
            let hdr = mine(prev, n);
            prev = hdr.block_hash();
            hdr
        })
        .collect();
    let (mut st, _rx0) = single_slot_state(gen);
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, chain.clone());
    assert_eq!(st.header_walk.tip.times.len(), 11);
    let tip = chain[11];
    st.header_walk = HeaderWalk::default();
    assert!(restore_adopt(&mut st, &hub));
    assert_eq!(st.header_walk.tip.times.len(), 11);
    assert_eq!(
        st.header_walk.tip_header().map(|h| h.block_hash()),
        Some(tip.block_hash())
    );
    let soft = mine_at(tip.block_hash(), 13, tip.time - 2);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![soft]);
    assert_eq!(st.header_walk.tip_hash(), Some(soft.block_hash()));
    assert!(st.slots[0].alive);
    set_min_work(&mut hub, [0xff; 32]);
    asked_empty(&mut st, &hub, 0);
    assert_eq!(st.header_walk.tip_hash(), Some(tip.block_hash()));
    let mtp = rbitcoin_primitives::median_time_past_times(
        rbitcoin_primitives::MedianWindow::new(&st.header_walk.tip.times).unwrap(),
    );
    apply(&mut st, &hub, 0, vec![mine_at(tip.block_hash(), 14, mtp)]);
    assert_eq!(st.header_walk.tip_hash(), Some(tip.block_hash()));

    // 2. Missing parent header is consumed without disconnecting.
    let (_dir, mut hub, gen) = hw_hub("header-walk-no-parent");
    let stale = mine(gen, 1);
    floor_unreachable(&mut hub);
    let (mut st, _rx0) = single_slot_state(gen);
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![stale]);
    st.header_walk.tip.header = None;
    st.header_walk.tip.times.clear();
    if let Some(c) = st.header_walk.checkpoints.last_mut() {
        c.header = None;
        c.times.clear();
    }
    let mut prev = stale.block_hash();
    let heavier: Vec<_> = (20..24)
        .map(|n| {
            let hdr = mine(prev, n);
            prev = hdr.block_hash();
            hdr
        })
        .collect();
    let before = st.header_walk.tip_hash();
    apply(&mut st, &hub, 0, heavier);
    assert_eq!(st.header_walk.tip_hash(), before);
    assert!(st.slots[0].alive);

    // 3. Restored multi-checkpoint file can adopt a heavier fork off the earlier checkpoint.
    let (_dir, hub, gen) = hw_hub("header-walk-restore-fork");
    let fork = mine(gen, 1);
    let tip = mine(fork.block_hash(), 2);
    let (mut st, _rx0) = single_slot_state(gen);
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![fork]);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![tip]);
    assert_eq!(st.header_walk.checkpoints().len(), 2);
    save_adopt(&mut st, &hub);
    st.header_walk = HeaderWalk::default();
    assert!(restore_adopt(&mut st, &hub));
    let mut prev = fork.block_hash();
    let heavier: Vec<_> = (30..34)
        .map(|n| {
            let hdr = mine(prev, n);
            prev = hdr.block_hash();
            hdr
        })
        .collect();
    let heavy_tip = heavier.last().unwrap().block_hash();
    apply(&mut st, &hub, 0, heavier);
    assert_eq!(st.header_walk.tip_hash(), Some(heavy_tip));
    assert!(st.slots[0].alive);
}

/// Min-difficulty walk-back rejects a limit-bits header within 20m of a
/// non-limit parent (cooling the sender), and accepts a header matching an
/// in-batch retarget before a min-difficulty block.
#[test]
fn min_difficulty_walk_back_rejects_limit_and_finds_in_batch_retarget() {
    let (_dir, mut hub) = super::tiny_genesis_hub("header-walk-mindiff");
    hub.params.btc.allow_min_difficulty_blocks = true;
    let gen = hub.tip_hash().unwrap();
    let tip = mine(gen, 1);
    let (s0, _rx0) = slot(0);
    let addr = s0.addr;
    let mut st = IbdWorkState::new(vec![s0], Some(gen), Some(0));
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![tip]);
    assert!(st.slots[0].alive);
    st.header_walk.tip.diff.full_diff_bits = Some(CompactTarget::from_consensus(0x1d00ffff));
    st.header_walk.tip.diff.full_diff_height = st.header_walk.tip_height().saturating_sub(1);
    let next = mine_at(tip.block_hash(), 2, tip.time + 1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![next]);
    assert_eq!(st.header_walk.tip_hash(), Some(tip.block_hash()));
    assert!(!st.slots[0].alive);
    assert!(st
        .addr_cooldown
        .contains_key(&rbitcoin_net::NetAddr::from_socket(addr)));

    let (_dir, mut hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("header-walk-mindiff-batch");
    hub.ensure_genesis().unwrap();
    arm_retarget(&mut hub);
    let gen = hub.tip_hash().unwrap();
    let genesis = hub.header_of(&gen).unwrap();
    let mut chain = extend_chain(&hub, &genesis, &[], 20, 1);
    hub.params.btc.allow_min_difficulty_blocks = true;
    let limit = hub.params.pow_limit.to_compact_lossy();
    let retarget = chain[19];
    assert_ne!(retarget.bits, limit);
    let spacing = hub.params.btc.pow_target_spacing as u32;
    let min_diff = mine_bits(
        retarget.block_hash(),
        21,
        retarget.time + 2 * spacing + 1,
        limit,
        1,
    );
    let next = mine_bits(
        min_diff.block_hash(),
        22,
        min_diff.time + 1,
        retarget.bits,
        1,
    );
    chain.extend([min_diff, next]);
    let (mut st, _rx0) = single_slot_state(gen);
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, chain);
    assert!(st.slots[0].alive);
    assert_eq!(st.header_walk.tip_hash(), Some(next.block_hash()));
}

fn arm_retarget(hub: &mut ChainHub) {
    hub.params.btc.no_pow_retargeting = false;
    hub.params.btc.allow_min_difficulty_blocks = false;
    let spacing = hub.params.btc.pow_target_spacing;
    hub.params.btc.pow_target_timespan = spacing.saturating_mul(20);
}

fn chain_time(genesis_time: u32, spacing: u32, height: u32) -> u32 {
    genesis_time.saturating_add(spacing.saturating_mul(height))
}

fn bits_for(
    hub: &ChainHub,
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

/// Headers at heights `prior.len()+1` onward. `prior` is the shared prefix
/// (height 1 first). Difficulty matches `hub.params`.
fn extend_chain(
    hub: &ChainHub,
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

/// At-cap lookahead asks from the walk tip without skipping stored successors,
/// pruned queue refill, short heavier fork below floor, and external block inv
/// keeping the header peer reserved.
#[test]
fn full_queue_ask_pruned_refill_and_external_inv() {
    assert_full_queue_and_no_gap();
    assert_pruned_refill_and_external_inv();
}

fn assert_full_queue_and_no_gap() {
    // 1. Full-queue next ask starts at walk tip (checkpoint), not queue tail.
    {
        let (_dir, hub, gen) = hw_hub("header-walk-ask-past-cap");
        let a1 = mine(gen, 1);
        let a2 = mine(a1.block_hash(), 2);
        let (mut peer, mut rx) = slot(0);
        peer.peer_height = 100_000;
        let mut st = IbdWorkState::new(vec![peer], Some(gen), Some(0));
        queue_at_cap_ending_on(&mut st, &hub, a1);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        let _ = rx.try_recv();
        apply(&mut st, &hub, 0, vec![a2]);
        assert!(
            !st.ordered_set.contains(&a2.block_hash()),
            "the soft cap keeps the new header off the queue"
        );
        assert_eq!(st.header_walk.tip_hash(), Some(a2.block_hash()));
        assert_eq!(
            st.header_walk.checkpoints().last().map(|c| c.hash),
            Some(a2.block_hash()),
            "an at-cap look-ahead is a checkpoint, not a header row"
        );
        assert!(
            send_getheaders(&mut st, &hub).unwrap(),
            "the walk still needs the header after the checkpoint"
        );
        match rx.try_recv() {
            Ok(PeerCmd::GetHeaders { locator }) => {
                assert_eq!(
                    locator[0],
                    a2.block_hash(),
                    "the ask starts at the walk tip, not the queue tail"
                );
            }
            Ok(_) => panic!("expected getheaders"),
            Err(_) => panic!("peer was not asked for the next header"),
        }
    }

    // 2. New lookahead batch leaves free queue slots for already-stored successors.
    {
        let (_dir, hub, genesis) = hw_hub("header-walk-no-queue-gap");
        let (peer, _rx) = slot(0);
        let mut st = IbdWorkState::new(vec![peer], Some(genesis), Some(0));
        let tail = mine(genesis, 1);
        let next = mine(tail.block_hash(), 2);
        let third = mine(next.block_hash(), 3);
        let fourth = mine(third.block_hash(), 4);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        apply(&mut st, &hub, 0, vec![tail, next, third]);
        st.ordered.clear();
        st.ordered_set.clear();
        for i in 0..ORDERED_HEADERS_SOFT_CAP as u32 - 1 {
            let mut b = [0xee; 32];
            b[28..32].copy_from_slice(&i.to_le_bytes());
            let h = BlockHash::from_byte_array(b);
            st.ordered.push_back(h);
            st.ordered_set.insert(h);
        }
        st.ordered.push_back(tail.block_hash());
        st.ordered_set.insert(tail.block_hash());
        assert!(send_getheaders(&mut st, &hub).unwrap());
        apply(&mut st, &hub, 0, vec![fourth]);
        assert_eq!(st.header_walk.tip_hash(), Some(fourth.block_hash()));
        assert!(
            !st.ordered_set.contains(&fourth.block_hash()),
            "an at-cap look-ahead is a checkpoint, not a header row"
        );
        for _ in 0..2 {
            let _ = pop_ordered_front(&mut st);
        }
        rbitcoin_ibd::ibd::path::append_stored_headers(&mut st, &hub);
        let queued: Vec<_> = st.ordered.iter().rev().take(2).copied().collect();
        assert_eq!(
            queued,
            vec![third.block_hash(), next.block_hash()],
            "new lookahead must leave the free queue slots for already stored successors"
        );
    }
}

fn assert_pruned_refill_and_external_inv() {
    // 3. Drained queue refills after hygiene pruning; short heavier fork below floor is dropped.
    {
        let (_dir, hub, genesis) = hw_hub("header-walk-pruned-refill");
        let (peer, _rx) = slot(0);
        let mut st = IbdWorkState::new(vec![peer], Some(genesis), Some(0));
        let tail = mine(genesis, 1);
        let next = mine(tail.block_hash(), 2);
        let last = mine(next.block_hash(), 3);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        apply(&mut st, &hub, 0, vec![tail, next, last]);
        assert_eq!(st.header_walk.tip_hash(), Some(last.block_hash()));
        st.ordered.clear();
        st.ordered_set.clear();
        st.ordered.push_back(tail.block_hash());
        st.ordered_set.insert(tail.block_hash());
        st.known_headers.extend(st.ordered.iter().copied());
        st.hygiene();
        st.deep_hygiene();
        assert_eq!(
            rbitcoin_ibd::ibd::path::append_stored_headers(&mut st, &hub),
            2
        );
        assert_eq!(path_top(&st, &hub), Some((last.block_hash(), 3)));
    }
    {
        let (_dir2, mut hub2, gen) = hw_hub("header-walk-stray-write");
        floor_above(&mut hub2);
        let (s0, mut rx) = slot(0);
        let mut st2 = IbdWorkState::new(vec![s0], Some(gen), Some(0));
        let mut prev = gen;
        let candidate: Vec<_> = (1..=2)
            .map(|n| {
                let h = mine(prev, n);
                prev = h.block_hash();
                h
            })
            .collect();
        assert!(send_getheaders(&mut st2, &hub2).unwrap());
        let _ = rx.try_recv();
        apply(&mut st2, &hub2, 0, candidate);
        let before = hub2.query.store().header_count();
        let mut prev = gen;
        let fork: Vec<_> = (20..26)
            .map(|n| {
                let h = mine(prev, n);
                prev = h.block_hash();
                h
            })
            .collect();
        apply(&mut st2, &hub2, 0, fork);
        assert_eq!(st2.header_walk.tip_hash(), Some(gen));
        assert_eq!(hub2.query.store().header_count(), before);
        assert!(st2.header_walk.walk_quiet.contains(&0));
    }

    // 4. External block inv keeps header peer reserved both in-flight and idle on empty reply.
    {
        let (_dir, mut hub, gen) = hw_hub("header-walk-external-inv");
        hub.milestone.anchor = Some(rbitcoin_consensus::MilestoneAnchor {
            hash: gen,
            min_work_be: [0; 32],
        });
        let make_st = || {
            let (mut peer, rx) = slot(0);
            peer.peer_height = 1;
            let (mut tall, _tall_rx) = slot(1);
            tall.peer_height = 50;
            (IbdWorkState::new(vec![peer, tall], Some(gen), Some(0)), rx)
        };
        let (mut st2, mut rx2) = make_st();
        assert!(send_getheaders(&mut st2, &hub).unwrap());
        let _ = rx2.try_recv();
        assert_eq!(
            (st2.header_walk.reserved, st2.header_walk.walk.peer),
            (Some(0), Some(0))
        );
        st2.header_walk.tip.height = st2.slots[0].peer_height;
        assert!(note_external_block_inv(&mut st2) && st2.header_walk.challenge_open == Some(0));
        apply(&mut st2, &hub, 0, vec![]);
        assert!(st2.header_walk.reserved == Some(0) && !st2.header_walk.walk_quiet.contains(&0));

        let (mut st, mut rx) = make_st();
        assert!(send_getheaders(&mut st, &hub).unwrap());
        let _ = rx.try_recv();
        apply(&mut st, &hub, 0, vec![mine(gen, 1)]);
        assert_eq!(
            (st.header_walk.reserved, st.header_walk.tip_height()),
            (Some(0), 1)
        );
        assert!(note_external_block_inv(&mut st) && st.header_walk.challenge == Some(0));
        assert!(send_getheaders(&mut st, &hub).unwrap());
        let _ = rx.try_recv();
        apply(&mut st, &hub, 0, vec![]);
        assert!(st.header_walk.reserved == Some(0) && !st.header_walk.walk_quiet.contains(&0));
    }
}

#[test]
fn a_heavier_chain_arriving_in_two_batches_replaces_the_candidate() {
    let (_dir, hub, gen) = hw_hub("header-walk-two-batch");
    let (mut st, mut rx) = single_slot_state(gen);
    fill_queue(&mut st);
    let mut prev = gen;
    let mut candidate = Vec::new();
    for n in 1..=4 {
        let hdr = mine(prev, n);
        prev = hdr.block_hash();
        candidate.push(hdr);
    }
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = rx.try_recv();
    apply(&mut st, &hub, 0, candidate);
    let candidate_tip = st.header_walk.tip_hash();
    assert_eq!(st.header_walk.tip_height(), 4);
    let before = hub.query.store().header_count();

    let mut prev = gen;
    let mut first = Vec::new();
    for n in 20..24 {
        let hdr = mine(prev, n);
        prev = hdr.block_hash();
        first.push(hdr);
    }
    apply(&mut st, &hub, 0, first);
    assert_eq!(
        st.header_walk.tip_hash(),
        candidate_tip,
        "equal work stays a challenger and does not replace the candidate"
    );
    assert_eq!(hub.query.store().header_count(), before);
    assert!(st.slots[0].alive);
    st.header_walk.walk_quiet.clear();
    let _ = pop_ordered_front(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    match rx.try_recv() {
        Ok(PeerCmd::GetHeaders { locator }) => {
            assert!(
                locator.contains(&prev),
                "the ask names the lighter fork so that peer can send the next window"
            );
        }
        Ok(_) => panic!("expected getheaders"),
        Err(_) => panic!("peer was not asked for headers"),
    }

    let mut second = Vec::new();
    for n in 24..25 {
        let hdr = mine(prev, n);
        prev = hdr.block_hash();
        second.push(hdr);
    }
    let heavy = prev;
    apply(&mut st, &hub, 0, second);
    assert!(
        st.slots[0].alive,
        "feeding the heavier chain does not disconnect"
    );
    assert_eq!(st.header_walk.tip_height(), 5);
    assert_eq!(st.header_walk.tip_hash(), Some(heavy));
    assert_eq!(
        hub.query.store().header_count(),
        before,
        "headers past the full queue stay off header.body"
    );
}

#[test]
fn a_fork_from_the_confirmed_tip_keeps_that_height() {
    let (_dir, mut hub, gen) = hw_hub("header-walk-fork-height");
    let h1 = mine(gen, 1);
    let h2 = mine(h1.block_hash(), 2);
    let h3 = mine(h2.block_hash(), 3);
    hub.milestone.height = 2;
    let (mut st, _rx0) = single_slot_state(gen);
    apply(&mut st, &hub, 0, vec![h1, h2]);
    fill_to_cap(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![h3]);
    assert_eq!(
        st.header_walk.base_height, 0,
        "the lead starts at the confirmed tip, not the stored queue tail"
    );
    assert_eq!(st.header_walk.tip_height(), 3);
    assert_eq!(st.header_walk.milestone_hash(), Some(h2.block_hash()));

    let mut prev = gen;
    let mut fork = Vec::new();
    for n in 30..35 {
        let hdr = mine(prev, n);
        prev = hdr.block_hash();
        fork.push(hdr);
    }
    let on_milestone = fork[1].block_hash();
    hub.milestone.anchor = Some(rbitcoin_consensus::MilestoneAnchor {
        hash: on_milestone,
        min_work_be: [0; 32],
    });
    apply(&mut st, &hub, 0, fork);
    assert!(st.slots[0].alive);
    assert_eq!(
        st.header_walk.tip_height(),
        5,
        "the fork height is the confirmed tip, not the queue tail"
    );
    assert_eq!(
        st.header_walk.milestone_hash(),
        Some(on_milestone),
        "a fork under the milestone drops the abandoned hash"
    );
    assert!(!st.ordered_set.contains(&h2.block_hash()));
}

#[test]
fn a_short_refill_keeps_the_lookahead() {
    let (_dir, hub, gen) = hw_hub("header-walk-short-refill");
    let a1 = mine(gen, 1);
    let a2 = mine(a1.block_hash(), 2);
    let a3 = mine(a2.block_hash(), 3);
    let a4 = mine(a3.block_hash(), 4);
    let (mut st, _rx0) = single_slot_state(gen);
    queue_at_cap_ending_on(&mut st, &hub, a1);
    while st.ordered.len() + 2 > ORDERED_HEADERS_SOFT_CAP {
        let Some(dropped) = st.ordered.pop_front() else {
            break;
        };
        st.ordered_set.remove(&dropped);
    }
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a2, a3]);
    while st.ordered.len() + 4 > ORDERED_HEADERS_SOFT_CAP {
        let Some(dropped) = st.ordered.pop_front() else {
            break;
        };
        st.ordered_set.remove(&dropped);
    }
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a4]);
    assert_eq!(st.header_walk.checkpoints().len(), 2);
    let tip = st.header_walk.tip_hash();
    let _ = pop_ordered_front(&mut st);
    let before = hub.query.store().header_count();
    apply(&mut st, &hub, 0, vec![a2]);
    assert_eq!(hub.query.store().header_count(), before);
    assert!(st.ordered_set.contains(&a2.block_hash()));
    assert_eq!(st.header_walk.checkpoints().len(), 2);
    assert_eq!(
        st.header_walk.tip_hash(),
        tip,
        "a prefix that has not reached the next checkpoint is not a contradiction"
    );
}

#[test]
fn a_divergent_refill_does_not_drop_a_proven_lookahead() {
    let (_dir, mut hub, gen) = hw_hub("header-walk-proven-refill");
    let a1 = mine(gen, 1);
    let a2 = mine(a1.block_hash(), 2);
    let sibling = mine(a1.block_hash(), 9);
    let mut floor = [0u8; 32];
    floor[31] = 1;
    hub.milestone = milestone(2, a2.block_hash(), floor);
    let (mut st, _rx0) = single_slot_state(gen);
    queue_at_cap_ending_on(&mut st, &hub, a1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a2]);
    assert!(st.header_walk.proven);
    assert_eq!(st.header_walk.tip_hash(), Some(a2.block_hash()));
    let _ = pop_ordered_front(&mut st);
    let before = hub.query.store().header_count();
    apply(&mut st, &hub, 0, vec![sibling]);
    assert_eq!(hub.query.store().header_count(), before);
    assert_eq!(st.header_walk.tip_hash(), Some(a2.block_hash()));
    assert!(st
        .header_walk
        .checkpoints()
        .iter()
        .any(|c| c.hash == a2.block_hash()));
    assert!(hub
        .query
        .get_header_by_hash(sibling.block_hash().as_byte_array())
        .unwrap()
        .is_none());
    assert!(st.slots[0].alive);
}

#[test]
fn a_header_between_checkpoints_does_not_skip_scripts() {
    let (_dir, mut hub, gen) = hw_hub("header-walk-between-skip");
    let h1 = mine(gen, 1);
    let h2 = mine(h1.block_hash(), 2);
    let h3 = mine(h2.block_hash(), 3);
    let h4 = mine(h3.block_hash(), 4);
    let side = mine(h1.block_hash(), 9);
    let mut floor = [0u8; 32];
    floor[31] = 1;
    hub.milestone = milestone(4, h4.block_hash(), floor);
    let (mut st, _rx0) = single_slot_state(gen);
    queue_at_cap_ending_on(&mut st, &hub, h1);
    while st.ordered.len() + 3 > ORDERED_HEADERS_SOFT_CAP {
        let Some(dropped) = st.ordered.pop_front() else {
            break;
        };
        st.ordered_set.remove(&dropped);
    }
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![h2, h3, h4]);
    assert!(st.header_walk.proven);
    assert!(
        skips(&hub, 1, h1.block_hash().as_byte_array()),
        "the queued ancestor of the milestone skips"
    );
    let before = hub.query.store().header_count();

    apply(&mut st, &hub, 0, vec![side]);
    assert_eq!(hub.query.store().header_count(), before);
    assert_eq!(
        hub.query.milestone_header_at(2),
        Some(h2.block_hash().to_byte_array())
    );
    assert!(!skips(&hub, 2, side.block_hash().as_byte_array()));
    assert_eq!(
        st.header_walk.tip_hash(),
        Some(h4.block_hash()),
        "a one-block fork does not replace the candidate"
    );
    assert_eq!(st.header_walk.tip_hash(), Some(h4.block_hash()));
    assert!(st.slots[0].alive);

    for _ in 0..3 {
        let _ = pop_ordered_front(&mut st);
    }
    apply(&mut st, &hub, 0, vec![side]);
    assert_eq!(
        hub.query.store().header_count(),
        before,
        "a refill that has not reached the next checkpoint is not stored"
    );
    assert!(!st.ordered_set.contains(&side.block_hash()));
    assert!(!st.is_on_path(&side.block_hash(), 2));
    assert!(!skips(&hub, 2, side.block_hash().as_byte_array()));
    assert!(skips(&hub, 1, h1.block_hash().as_byte_array()));
    assert_eq!(st.header_walk.tip_hash(), Some(h4.block_hash()));
    assert!(st.slots[0].alive);

    apply(&mut st, &hub, 0, vec![h2, h3, h4]);
    assert!(st.ordered_set.contains(&h2.block_hash()));
    assert!(
        skips(&hub, 2, h2.block_hash().as_byte_array()),
        "a refill that meets the milestone checkpoint skips"
    );
    assert!(skips(&hub, 4, h4.block_hash().as_byte_array()));
}

#[test]
fn a_refill_stops_at_the_agreed_checkpoint() {
    let (_dir, mut hub, gen) = hw_hub("header-walk-stop-at-ckpt");
    let h1 = mine(gen, 1);
    let h2 = mine(h1.block_hash(), 2);
    let h3 = mine(h2.block_hash(), 3);
    let h4 = mine(h3.block_hash(), 4);
    let h5 = mine(h4.block_hash(), 5);
    let h6 = mine(h5.block_hash(), 6);
    let mut floor = [0u8; 32];
    floor[31] = 1;
    hub.milestone = milestone(6, h6.block_hash(), floor);
    let (mut st, _rx0) = single_slot_state(gen);
    queue_at_cap_ending_on(&mut st, &hub, h1);
    while st.ordered.len() + 2 > ORDERED_HEADERS_SOFT_CAP {
        let Some(dropped) = st.ordered.pop_front() else {
            break;
        };
        st.ordered_set.remove(&dropped);
    }
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![h2, h3]);
    while st.ordered.len() + 4 > ORDERED_HEADERS_SOFT_CAP {
        let Some(dropped) = st.ordered.pop_front() else {
            break;
        };
        st.ordered_set.remove(&dropped);
    }
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![h4, h5, h6]);
    assert!(st.header_walk.proven);
    assert_eq!(st.header_walk.tip_hash(), Some(h6.block_hash()));

    for _ in 0..3 {
        let _ = pop_ordered_front(&mut st);
    }
    apply(&mut st, &hub, 0, vec![h2, h3, h4]);
    assert_eq!(
        st.header_walk.tip_hash(),
        Some(h6.block_hash()),
        "a prefix of the written chain is not a contradiction"
    );
    assert!(hub
        .query
        .get_header_by_hash(h3.block_hash().as_byte_array())
        .unwrap()
        .is_some());
    assert!(
        hub.query
            .get_header_by_hash(h4.block_hash().as_byte_array())
            .unwrap()
            .is_some(),
        "headers the walk already accepted stay written"
    );
    assert!(skips(&hub, 4, h4.block_hash().as_byte_array()));
    assert!(skips(&hub, 3, h3.block_hash().as_byte_array()));

    let _ = pop_ordered_front(&mut st);
    let mut prev = h3.block_hash();
    let mut fork = Vec::new();
    for n in 40..44 {
        let hdr = mine(prev, n);
        prev = hdr.block_hash();
        fork.push(hdr);
    }
    let heavy = prev;
    apply(&mut st, &hub, 0, fork);
    assert!(
        st.slots[0].alive,
        "a heavier fork from the agreed checkpoint does not disconnect"
    );
    assert_eq!(st.header_walk.tip_height(), 7);
    assert_eq!(st.header_walk.tip_hash(), Some(heavy));
    assert!(st
        .header_walk
        .checkpoints()
        .iter()
        .all(|c| c.hash != h6.block_hash()));
}

#[test]
fn a_heavier_fork_from_a_stored_gap_header_is_adopted() {
    let (_dir, mut hub, gen) = hw_hub("header-walk-gap-fork");
    let h1 = mine(gen, 1);
    let h2 = mine(h1.block_hash(), 2);
    let h3 = mine(h2.block_hash(), 3);
    let h4 = mine(h3.block_hash(), 4);
    let h5 = mine(h4.block_hash(), 5);
    let h6 = mine(h5.block_hash(), 6);
    let mut floor = [0u8; 32];
    floor[31] = 1;
    hub.milestone = milestone(6, h6.block_hash(), floor);
    let (mut st, _rx0) = single_slot_state(gen);
    queue_at_cap_ending_on(&mut st, &hub, h1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![h2, h3]);
    while st.ordered.len() + 4 > ORDERED_HEADERS_SOFT_CAP {
        let Some(dropped) = st.ordered.pop_front() else {
            break;
        };
        st.ordered_set.remove(&dropped);
    }
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![h4, h5, h6]);
    assert!(st.header_walk.proven);
    assert_eq!(st.header_walk.tip_hash(), Some(h6.block_hash()));

    let _ = pop_ordered_front(&mut st);
    apply(&mut st, &hub, 0, vec![h2, h3, h4]);
    assert_eq!(
        st.header_walk.tip_hash(),
        Some(h6.block_hash()),
        "a stored prefix between checkpoints does not replace the candidate"
    );
    assert!(st
        .header_walk
        .checkpoints()
        .iter()
        .all(|c| c.hash != h2.block_hash()));
    assert!(hub
        .query
        .get_header_by_hash(h2.block_hash().as_byte_array())
        .unwrap()
        .is_some());

    let _ = pop_ordered_front(&mut st);
    let mut prev = h2.block_hash();
    let mut fork = Vec::new();
    for n in 40..45 {
        let hdr = mine(prev, n);
        prev = hdr.block_hash();
        fork.push(hdr);
    }
    let heavy = prev;
    let fork_child = fork[0].block_hash();
    apply(&mut st, &hub, 0, fork);
    assert!(
        st.slots[0].alive,
        "a heavier fork from a stored header between checkpoints does not disconnect"
    );
    assert_eq!(st.header_walk.tip_height(), 7);
    assert_eq!(st.header_walk.tip_hash(), Some(heavy));
    assert!(
        st.is_on_path(&fork_child, 3),
        "the adopted fork becomes the download path"
    );
    assert!(!skips(&hub, 6, h6.block_hash().as_byte_array()));
}

/// Block that extends `prev` at `height`, with a real coinbase.
fn mine_block(prev: BlockHash, height: u32) -> bitcoin::Block {
    use bitcoin::absolute::LockTime;
    use bitcoin::script::ScriptBuf;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{OutPoint, Sequence, Transaction, TxIn, Witness};
    let mut ss = rbitcoin_consensus::bip34_height_script(height);
    while ss.len() < 2 {
        ss.push(0x00);
    }
    let coinbase = Transaction {
        version: TxVersion::ONE,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint::null(),
            script_sig: ScriptBuf::from_bytes(ss),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![op_true_out(50_0000_0000)],
    };
    let mut block = bitcoin::Block {
        header: mine(prev, height),
        txdata: vec![coinbase],
    };
    seal_merkle(&mut block);
    rbitcoin_consensus::grind_regtest_pow(&mut block.header);
    block
}

/// Stale block announcement polling (idle vs in-flight ask) and checkpoint
/// median-time window fallback when tip times are empty.
#[test]
fn stale_announcement_poll_and_checkpoint_median_time_window() {
    let (_dir, hub, gen) = hw_hub("header-walk-inv-times");

    // 1. Stale announcement asks when idle and waits while a walk ask is in flight.
    let (mut st, _rx0) = single_slot_state(gen);
    st.headers_done = true;
    st.header_walk.challenge = Some(0);
    let poll = || HeaderPollIn {
        live: ORDERED_HEADERS_SOFT_CAP,
        need_ready_headroom: false,
        lag: 0,
        min_cache: 1,
        fan: 0,
    };
    assert!(matches!(header_poll(&st, poll()), HeaderPoll::Ask));
    st.header_walk.walk.peer = Some(0);
    st.header_walk.walk.at = Some(std::time::Instant::now());
    assert!(matches!(header_poll(&st, poll()), HeaderPoll::Wait));

    // 2. Checkpoint timestamps stand in for an empty tip; tip's own window wins when present.
    let mut prev = gen;
    let chain: Vec<_> = (1..=12)
        .map(|n| {
            let h = mine(prev, n);
            prev = h.block_hash();
            h
        })
        .collect();
    let (s1, _rx1) = slot(0);
    let mut st2 = IbdWorkState::new(vec![s1], Some(gen), Some(0));
    fill_queue(&mut st2);
    assert!(send_getheaders(&mut st2, &hub).unwrap());
    apply(&mut st2, &hub, 0, chain.clone());
    let tip = chain[11];
    let real = st2.header_walk.tip.times.clone();
    assert_eq!(real.len(), 11);
    let raised: Vec<u32> = real.iter().map(|t| t.saturating_add(10_000)).collect();
    st2.header_walk.checkpoints.last_mut().unwrap().times = raised.clone();
    st2.header_walk.tip.times.clear();
    assert_eq!(times_ending_at(&st2, &hub, tip.block_hash()), raised);
    st2.header_walk.tip.times = real.clone();
    assert_eq!(times_ending_at(&st2, &hub, tip.block_hash()), real);
}

/// Two empty replies abandon the candidate. The previous dead tip stays
/// dead, and a queued hash with no height is not the abandoned one.
#[test]
fn two_abandoned_candidates_both_stay_dead() {
    let (_dir, mut hub, gen) = hw_hub("header-walk-two-dead");
    let a1 = mine(gen, 1);
    let b1 = mine(gen, 11);
    let (s0, _rx0) = slot(0);
    let (s1, _rx1) = slot(1);
    let mut st = IbdWorkState::new(vec![s0, s1], Some(gen), Some(0));
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a1]);
    let kept = BlockHash::from_byte_array([0x44; 32]);
    st.ordered.push_back(kept);
    st.ordered_set.insert(kept);
    set_min_work(&mut hub, [0xff; 32]);
    asked_empty(&mut st, &hub, 0);
    asked_empty(&mut st, &hub, 1);
    assert_eq!(st.header_walk.tip_hash(), Some(gen));
    assert!(
        st.header_walk.dead_ends.contains(&a1.block_hash()),
        "the first abandoned tip stays dead"
    );
    assert!(
        st.ordered_set.contains(&kept),
        "a queued hash with no height is not the dead tip"
    );

    set_min_work(&mut hub, [0; 32]);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![b1]);
    set_min_work(&mut hub, [0xff; 32]);
    asked_empty(&mut st, &hub, 0);
    asked_empty(&mut st, &hub, 1);
    assert!(st.header_walk.dead_ends.contains(&a1.block_hash()));
    assert!(
        st.header_walk.dead_ends.contains(&b1.block_hash()),
        "a second abandoned tip does not forget the first"
    );
}

fn walk_with_a1(
    label: &str,
    peers: usize,
) -> (
    rbitcoin_query::testutil::TempDir,
    ChainHub,
    IbdWorkState,
    BlockHash,
    Header,
) {
    let (dir, hub, gen) = hw_hub(label);
    let a1 = mine(gen, 1);
    let slots = (0..peers)
        .map(|id| {
            let (s, rx) = slot(id);
            std::mem::forget(rx);
            s
        })
        .collect();
    let mut st = IbdWorkState::new(slots, Some(gen), Some(0));
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let asked = st.header_walk.walk.peer.unwrap();
    apply(&mut st, &hub, asked, vec![a1]);
    (dir, hub, st, gen, a1)
}

fn unproved_note_empty_state(
    label: &str,
    heights: &[u32],
    tip_height: u32,
) -> (
    rbitcoin_query::testutil::TempDir,
    ChainHub,
    IbdWorkState,
    BlockHash,
) {
    let (dir, mut hub, gen) = hw_hub(label);
    floor_above(&mut hub);
    let slots = heights
        .iter()
        .enumerate()
        .map(|(id, &h)| {
            let (mut s, rx) = slot(id);
            std::mem::forget(rx);
            s.peer_height = h;
            s
        })
        .collect();
    let mut st = IbdWorkState::new(slots, Some(gen), Some(0));
    st.header_walk.origin = true;
    st.header_walk.base_hash = Some(gen);
    st.header_walk.base_height = 0;
    st.header_walk.tip.hash = Some(byte_hash(4));
    st.header_walk.tip.height = tip_height;
    st.header_walk.tip.work = Work::from_be_bytes([0; 32]);
    st.header_walk.reserved = Some(0);
    (dir, hub, st, gen)
}

/// Unasked empty replies keep the candidate, while late empty replies answer
/// only the ask (and tip) they were issued for — in FIFO order across asks.
#[test]
fn late_and_unasked_empty_replies_match_asked_tip() {
    // 1. Unasked empty replies from every peer do not abandon the candidate.
    let (_dir, mut hub, mut st, _gen, a1) = walk_with_a1("header-walk-unasked", 2);
    assert_eq!(st.header_walk.tip_hash(), Some(a1.block_hash()));
    set_min_work(&mut hub, [0xff; 32]);
    for peer in [0, 1] {
        st.header_walk.walk = Default::default();
        st.header_walk.asked_tips.clear();
        apply(&mut st, &hub, peer, vec![]);
    }
    assert_eq!(st.header_walk.tip_hash(), Some(a1.block_hash()));
    assert!(st.header_walk.dead_ends.is_empty());

    // 2. Late empty reply still counts after a later ask expired.
    let (_dir, mut hub, mut st, gen, a1) = walk_with_a1("header-walk-late-empty", 3);
    set_min_work(&mut hub, [0xff; 32]);
    for peer in [0, 1] {
        note_lane(&mut st, peer);
        note_asked_tip(&mut st, peer);
        assert_eq!(expire_header_ask(&mut st), Some(peer));
    }
    apply(&mut st, &hub, 0, vec![]);
    assert!(st.header_walk.emptied.contains(&0));
    asked_empty(&mut st, &hub, 1);
    asked_empty(&mut st, &hub, 2);
    assert_eq!(st.header_walk.tip_hash(), Some(gen));
    assert!(st.header_walk.dead_ends.contains(&a1.block_hash()));

    // 3. Late empty for old tip leaves a moved tip live; if asked again at the
    // new tip, the first empty answers the old tip and the second abandons the new.
    for ask_second in [false, true] {
        let (_dir, mut hub, mut st, _gen, a1) = walk_with_a1("header-walk-late-moved", 2);
        let a2 = mine(a1.block_hash(), 2);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        assert_eq!(st.header_walk.walk.peer, Some(0));
        assert_eq!(expire_header_ask(&mut st), Some(0));
        note_lane(&mut st, 1);
        apply(&mut st, &hub, 1, vec![a2]);
        assert_eq!(st.header_walk.tip_hash(), Some(a2.block_hash()));
        st.slots[1].peer_height = 2;
        set_min_work(&mut hub, [0xff; 32]);
        if ask_second {
            st.header_walk.walk = Default::default();
            note_lane(&mut st, 0);
            note_asked_tip(&mut st, 0);
        }
        apply(&mut st, &hub, 0, vec![]);
        assert!(!st.header_walk.emptied.contains(&0));
        assert_eq!(st.header_walk.tip_hash(), Some(a2.block_hash()));
        assert!(!st.header_walk.dead_ends.contains(&a2.block_hash()));
        if ask_second {
            apply(&mut st, &hub, 0, vec![]);
            assert!(st.header_walk.dead_ends.contains(&a2.block_hash()));
        }
    }
}

/// Probe, challenge, answered-ask empty accounting, empty-reply rotation below
/// the work floor, and `note_empty` peer selection/rewind matrix.
#[test]
fn probe_challenge_and_empty_reply_rotation() {
    assert_probe_and_challenge_empty_accounting();
    assert_empty_reply_rotation_and_note_empty();
}

fn assert_probe_and_challenge_empty_accounting() {
    // 1. Probe, answered probe, answered ask, and challenge empty accounting.
    for (label, mode) in [
        ("header-walk-late-probe", 0u8),
        ("header-walk-probe-reply", 1),
        ("header-walk-answered-ask", 2),
        ("header-walk-challenge", 3),
    ] {
        let (_dir, mut hub, mut st, _gen, a1) = walk_with_a1(label, 2);
        match mode {
            0 => {
                st.header_walk.walk = Default::default();
                st.header_walk.probe = Some(1);
                assert!(send_getheaders(&mut st, &hub).unwrap());
                assert_eq!(st.header_walk.probe_open, Some(1));
                assert_eq!(expire_header_ask(&mut st), None);
                set_min_work(&mut hub, [0xff; 32]);
                note_lane(&mut st, 1);
                note_asked_tip(&mut st, 1);
                apply(&mut st, &hub, 1, vec![]);
                assert!(!st.header_walk.emptied.contains(&1));
                apply(&mut st, &hub, 1, vec![]);
                assert!(st.header_walk.emptied.contains(&1));
            }
            1 => {
                st.header_walk.walk = Default::default();
                st.header_walk.probe = Some(1);
                assert!(send_getheaders(&mut st, &hub).unwrap());
                assert_eq!(st.header_walk.probe_open, Some(1));
                apply(&mut st, &hub, 1, vec![]);
                assert_eq!(st.header_walk.probe_open, None);
                set_min_work(&mut hub, [0xff; 32]);
                st.header_walk.walk = Default::default();
                note_lane(&mut st, 1);
                note_asked_tip(&mut st, 1);
                apply(&mut st, &hub, 1, vec![]);
                assert!(st.header_walk.emptied.contains(&1));
            }
            2 => {
                set_min_work(&mut hub, [0xff; 32]);
                st.header_walk.asked_tips.clear();
                note_lane(&mut st, 0);
                note_asked_tip(&mut st, 0);
                apply(&mut st, &hub, 0, vec![mine(a1.block_hash(), 2)]);
                assert!(st.header_walk.asked_tips[&0].is_empty());
                apply(&mut st, &hub, 0, vec![]);
                assert!(!st.header_walk.emptied.contains(&0));
            }
            _ => {
                st.header_walk.walk = Default::default();
                st.header_walk.challenge = Some(1);
                assert!(send_getheaders(&mut st, &hub).unwrap());
                assert_eq!(st.header_walk.challenge_open, Some(1));
                set_min_work(&mut hub, [0xff; 32]);
                apply(&mut st, &hub, 1, vec![]);
                assert!(st.header_walk.emptied.contains(&1));
            }
        }
    }
}

fn assert_empty_reply_rotation_and_note_empty() {
    // 2. Empty reply below floor moves the ask to the next taller peer, then rewinds.
    {
        let (_dir, mut hub, gen) = hw_hub("header-walk-empty-next-peer");
        let (first, mut first_rx) = slot(0);
        let (second, mut second_rx) = slot(1);
        let mut st = IbdWorkState::new(vec![first, second], Some(gen), Some(0));
        assert!(send_getheaders(&mut st, &hub).unwrap());
        assert_eq!(st.header_walk.reserved, Some(0));
        let h1 = mine(gen, 1);
        apply(&mut st, &hub, 0, vec![h1]);
        assert_eq!(
            (st.header_walk.tip_hash(), drain_getheaders(&mut first_rx)),
            (Some(h1.block_hash()), 1)
        );
        set_min_work(&mut hub, [0xff; 32]);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        assert_eq!(
            drain_getheaders(&mut first_rx),
            1,
            "the reserved peer gets the ask"
        );
        apply(&mut st, &hub, 0, vec![]);
        assert_eq!(
            st.header_walk.reserved,
            Some(1),
            "an empty reply moves the ask off its peer"
        );
        assert_eq!(
            drain_getheaders(&mut first_rx),
            0,
            "the peer that just answered empty is not asked again"
        );
        assert_eq!(
            drain_getheaders(&mut second_rx),
            1,
            "the other taller peer gets the ask"
        );
        apply(&mut st, &hub, 1, vec![]);
        assert_eq!(
            st.header_walk.tip_hash(),
            Some(gen),
            "every taller peer empty rewinds to the base"
        );
        assert!(
            st.header_walk.dead_ends.contains(&h1.block_hash()),
            "the abandoned candidate is a dead end"
        );
    }

    // 3. note_empty peer selection and rewind matrix.
    {
        let (_dir, hub, mut st, _gen) =
            unproved_note_empty_state("header-walk-empty-taller", &[10, 10, 1], 1);
        st.slots[2].first_data_ms = 10;
        assert!(note_empty(&mut st, &hub, 0, Some(byte_hash(4))));
        assert_eq!(st.header_walk.reserved, Some(1));
        let (_dir, hub, mut st, _gen) =
            unproved_note_empty_state("header-walk-empty-path-ahead", &[10, 2], 1);
        let ahead = byte_hash(99);
        st.ordered.push_back(ahead);
        st.ordered_set.insert(ahead);
        st.hash_height.insert(ahead, 5);
        assert!(note_empty(&mut st, &hub, 0, Some(byte_hash(4))));
        assert_eq!(st.header_walk.reserved, Some(1));
        let (_dir, hub, mut st, gen) =
            unproved_note_empty_state("header-walk-empty-quiet", &[10, 10], 1);
        st.header_walk.walk_quiet.insert(1);
        assert!(note_empty(&mut st, &hub, 0, Some(byte_hash(4))));
        assert_eq!(st.header_walk.tip_hash(), Some(gen));
        assert!(st.header_walk.dead_ends.contains(&byte_hash(4)));
        let (_dir, hub, mut st, gen) = unproved_note_empty_state("hdr-empty-pin", &[10, 3], 3);
        st.header_walk.reserved = None;
        assert!(note_empty(&mut st, &hub, 0, Some(byte_hash(4))));
        assert_eq!(st.header_walk.tip_hash(), Some(gen));
    }
}

/// With no checkpoint the walk tip is its base. Every peer answering empty
/// there does not mark it dead, so a later batch on it extends the walk.
#[test]
fn empty_replies_at_the_base_leave_it_live() {
    let (_dir, mut hub, gen) = hw_hub("header-walk-empty-base");
    let g1 = mine(gen, 1);
    let (mut st, _rx0) = single_slot_state(gen);
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(st.header_walk.base_hash, Some(gen));
    let child = mine(gen, 2).block_hash();
    plant_on_queue(&mut st, child, 1);
    set_min_work(&mut hub, [0xff; 32]);
    apply(&mut st, &hub, 0, vec![]);
    assert!(!st.header_walk.dead_ends.contains(&gen));
    assert!(
        !st.hash_height.contains_key(&child),
        "the rewind at the base still clears the path above it"
    );
    set_min_work(&mut hub, [0; 32]);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![g1]);
    assert_eq!(st.header_walk.tip_hash(), Some(g1.block_hash()));
}

/// Equal work is a challenger, not a new tip. One more header promotes
/// it and drops checkpoints above the fork.
#[test]
fn a_tied_challenger_stays_off_the_tip_until_it_is_heavier() {
    let (_dir, hub, gen) = hw_hub("header-walk-tie");
    let a1 = mine(gen, 1);
    let a2 = mine(a1.block_hash(), 2);
    let a3 = mine(a2.block_hash(), 3);
    let s2 = mine(a1.block_hash(), 12);
    let s3 = mine(s2.block_hash(), 13);
    let s4 = mine(s3.block_hash(), 14);
    let weak = mine(a1.block_hash(), 21);
    let (s0, _rx0) = slot(0);
    let (s1, _rx1) = slot(1);
    let mut st = IbdWorkState::new(vec![s0, s1], Some(gen), Some(0));
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a1]);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a2]);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a3]);
    assert_eq!(st.header_walk.tip_hash(), Some(a3.block_hash()));
    assert!(
        st.header_walk
            .checkpoints()
            .iter()
            .any(|c| c.hash == a1.block_hash()),
        "the first lookahead is a checkpoint below the tip"
    );

    let replay = hub.query.store().header_count();
    apply(&mut st, &hub, 0, vec![a1]);
    assert_eq!(
        hub.query.store().header_count(),
        replay + 1,
        "replaying an unstored checkpoint writes the header without moving the tip"
    );
    assert_eq!(st.header_walk.tip_hash(), Some(a3.block_hash()));
    assert!(
        st.header_walk.challenger.is_none(),
        "replaying a checkpoint does not open a challenger"
    );
    assert!(st.slots[0].alive);

    apply(&mut st, &hub, 0, vec![s2]);
    assert_eq!(
        st.header_walk.challenger.as_ref().and_then(|c| c.tip.hash),
        Some(s2.block_hash()),
        "a lighter fork is remembered"
    );
    assert_eq!(st.header_walk.tip_hash(), Some(a3.block_hash()));
    apply(&mut st, &hub, 0, vec![weak]);
    assert_eq!(
        st.header_walk.challenger.as_ref().and_then(|c| c.tip.hash),
        Some(s2.block_hash()),
        "a lighter fork does not replace the challenger"
    );
    apply(&mut st, &hub, 0, vec![s3]);
    assert_eq!(
        st.header_walk.tip_hash(),
        Some(a3.block_hash()),
        "matching work does not promote the challenger"
    );
    assert_eq!(
        st.header_walk.challenger.as_ref().and_then(|c| c.tip.hash),
        Some(s3.block_hash()),
        "the tied extension is still the challenger"
    );

    apply(&mut st, &hub, 0, vec![s4]);
    assert_eq!(
        st.header_walk.tip_hash(),
        Some(s4.block_hash()),
        "one header past the tie replaces the candidate"
    );
    assert!(
        st.header_walk
            .checkpoints()
            .iter()
            .any(|c| c.hash == a1.block_hash()),
        "checkpoints at or below the fork stay"
    );
    assert!(
        st.header_walk
            .checkpoints()
            .iter()
            .all(|c| c.hash != a3.block_hash()),
        "checkpoints above the fork are dropped"
    );
}

/// A rewind to the fork height keeps that checkpoint and the challenger.
/// Dropping every checkpoint above the base drops the challenger too.
#[test]
fn rewind_keeps_a_challenger_forked_at_a_live_checkpoint() {
    let (_dir, hub, gen) = hw_hub("header-walk-retain");
    let a1 = mine(gen, 1);
    let a2 = mine(a1.block_hash(), 2);
    let side = mine(a1.block_hash(), 12);
    let (mut st, _rx0) = single_slot_state(gen);
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a1]);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a2]);
    apply(&mut st, &hub, 0, vec![side]);
    assert_eq!(
        st.header_walk.challenger.as_ref().map(|c| c.fork_hash),
        Some(a1.block_hash()),
        "the side header forks at the first checkpoint"
    );
    rewind_above(&mut st, &hub, 1);
    assert!(
        st.header_walk
            .checkpoints()
            .iter()
            .any(|c| c.hash == a1.block_hash()),
        "the checkpoint at the rewind height stays"
    );
    assert!(
        st.header_walk
            .checkpoints()
            .iter()
            .all(|c| c.hash != a2.block_hash()),
        "a checkpoint above the rewind is popped"
    );
    assert!(
        st.header_walk
            .challenger
            .as_ref()
            .is_some_and(|c| c.fork_hash == a1.block_hash()),
        "the challenger stays while its fork checkpoint is on the walk"
    );
    rewind_above(&mut st, &hub, 0);
    assert!(
        st.header_walk.challenger.is_none(),
        "rewinding under the fork drops the challenger"
    );
}

/// `rewind_above` clears `emptied` at the old tip and keeps a challenger only
/// while its fork remains at the base or a surviving checkpoint.
#[test]
fn rewind_above_clears_emptied_and_retains_or_drops_challenger() {
    // 1. Rewind clears emptied answers from the old tip.
    let (_dir, hub, gen) = hw_hub("header-walk-rewind-emptied");
    let a1 = mine(gen, 1);
    let (mut st, _rx0) = single_slot_state(gen);
    st.header_walk.origin = true;
    st.header_walk.base_hash = Some(gen);
    st.header_walk.base_height = 0;
    st.header_walk.tip.hash = Some(a1.block_hash());
    st.header_walk.tip.height = 1;
    st.header_walk
        .checkpoints
        .push(mark_checkpoint(a1.block_hash(), 1));
    st.header_walk.emptied.insert(0);
    rewind_above(&mut st, &hub, 0);
    assert_eq!(st.header_walk.tip_hash(), Some(gen));
    assert!(st.header_walk.emptied.is_empty());

    // 2. Rewind keeps a challenger forked at the walk base.
    let (_dir, hub, gen) = hw_hub("header-walk-retain-base");
    let a1 = mine(gen, 1);
    let side = mine(gen, 12);
    let (mut st, _rx0) = single_slot_state(gen);
    fill_queue(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a1]);
    apply(&mut st, &hub, 0, vec![side]);
    assert_eq!(
        st.header_walk.challenger.as_ref().map(|c| c.fork_hash),
        Some(gen)
    );
    rewind_above(&mut st, &hub, 1);
    assert_eq!(st.header_walk.tip_hash(), Some(a1.block_hash()));
    assert!(st
        .header_walk
        .challenger
        .as_ref()
        .is_some_and(|c| c.fork_hash == gen));

    // 3. Rewind drops a challenger once its fork checkpoint is popped.
    let (_dir, hub, gen) = hw_hub("header-walk-retain-drop");
    let a1 = mine(gen, 1);
    let a2 = mine(a1.block_hash(), 2);
    let a3 = mine(a2.block_hash(), 3);
    let side = mine(a2.block_hash(), 12);
    let (mut st, _rx0) = single_slot_state(gen);
    fill_queue(&mut st);
    for hdr in [a1, a2, a3] {
        assert!(send_getheaders(&mut st, &hub).unwrap());
        apply(&mut st, &hub, 0, vec![hdr]);
    }
    apply(&mut st, &hub, 0, vec![side]);
    assert_eq!(
        st.header_walk.challenger.as_ref().map(|c| c.fork_hash),
        Some(a2.block_hash())
    );
    rewind_above(&mut st, &hub, 1);
    assert!(st
        .header_walk
        .checkpoints()
        .iter()
        .any(|c| c.hash == a1.block_hash()));
    assert!(st
        .header_walk
        .checkpoints()
        .iter()
        .all(|c| c.hash != a2.block_hash()));
    assert!(st.header_walk.challenger.is_none());

    // 4. Direct `retain_challenger` checks base, checkpoint, and off-candidate drop.
    let (fork, other) = (byte_hash(1), byte_hash(2));
    let mut st = fresh_walk();
    st.header_walk.base_hash = Some(fork);
    plant_challenger(&mut st, fork);
    retain_challenger(&mut st);
    assert!(st.header_walk.challenger.is_some());
    st.header_walk.base_hash = Some(other);
    st.header_walk.checkpoints.push(mark_checkpoint(fork, 4));
    retain_challenger(&mut st);
    assert!(st.header_walk.challenger.is_some());
    st.header_walk.checkpoints.clear();
    retain_challenger(&mut st);
    assert!(st.header_walk.challenger.is_none());
}

/// An unlinked divergent refill is not recorded as a challenger, and
/// `stored_path_state` falls back to the confirmed tip when the base does not link.
#[test]
fn unlinked_divergent_refill_and_stored_work_confirmed_tip_fallback() {
    let (_dir, mut hub, gen) = hw_hub("header-walk-unlinked");
    let a1 = mine(gen, 1);
    let a2 = mine(a1.block_hash(), 2);
    let sibling = mine(a1.block_hash(), 9);
    let broken = mine(gen, 11);
    let mut floor = [0u8; 32];
    floor[31] = 1;
    hub.milestone = milestone(2, a2.block_hash(), floor);
    let (mut st, _rx0) = single_slot_state(gen);
    queue_at_cap_ending_on(&mut st, &hub, a1);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, vec![a2]);
    assert!(st.header_walk.proven);
    let _ = pop_ordered_front(&mut st);
    let before = hub.query.store().header_count();
    apply(&mut st, &hub, 0, vec![sibling, broken]);
    assert_eq!(hub.query.store().header_count(), before);
    assert_eq!(st.header_walk.tip_hash(), Some(a2.block_hash()));
    assert!(st.header_walk.challenger.is_none() && st.slots[0].alive);

    let (_dir, hub) = super::tiny_genesis_hub("header-walk-stored-tip");
    let hub = Arc::new(hub);
    let gen = hub.tip_hash().unwrap();
    let gen_work = hub.chain_work().unwrap();
    hub.mine(2, bitcoin::ScriptBuf::from_bytes(vec![0x51]), Vec::new())
        .unwrap();
    let tip = hub.tip_hash().unwrap();
    let tip_h = hub.tip_height().unwrap();
    let mut next = mine(tip, 40);
    next.time = hub.tip_header().unwrap().time.saturating_add(60);
    rbitcoin_consensus::grind_regtest_pow(&mut next);
    hub.ensure_header(&next).unwrap();
    let (mut st, _rx0) = single_slot_state(gen);
    st.header_walk.base_hash = Some(gen);
    st.header_walk.base_height = 0;
    st.header_walk.base_work = gen_work.to_be_bytes();
    st.header_walk.checkpoints.push(mark_checkpoint(
        BlockHash::from_byte_array([0xab; 32]),
        tip_h + 10,
    ));
    st.record_height(next.block_hash(), tip_h + 1);
    let (work, _) = stored_path_state(&st, &hub, next.block_hash())
        .expect("the confirmed tip prices a header the base cannot reach");
    assert_eq!(work, hub.chain_work().unwrap() + next.work());
}

fn byte_hash(n: u8) -> BlockHash {
    let mut raw = [0u8; 32];
    raw[31] = n;
    BlockHash::from_byte_array(raw)
}

fn mark_checkpoint(hash: BlockHash, height: u32) -> Checkpoint {
    Checkpoint {
        hash,
        height,
        height_wide: u64::from(height),
        work: [0; 32],
        header: None,
        times: Vec::new(),
        diff: DiffSnap::default(),
        supplied_by: None,
    }
}

fn fresh_walk() -> IbdWorkState {
    let (peer, _rx) = slot(0);
    IbdWorkState::new(vec![peer], None, None)
}

fn plant_challenger(st: &mut IbdWorkState, fork: BlockHash) {
    st.header_walk.challenger = Some(Challenger {
        fork_hash: fork,
        fork_height: 1,
        tip: WalkTip::default(),
        checkpoints: Vec::new(),
    });
}

/// Pins for `adopt_heavier`, `walk_ahead_of_stored`, `classify`, `headers late`
/// logging, `ignore_below_floor`, and `reject_refill_miss`.
#[test]
fn walk_adopt_classify_late_log_and_floor_refill_pins() {
    let (_dir, mut hub, gen) = hw_hub("hdr-adopt-floor-pins");

    // 1. adopt_heavier milestone preservation & walk_ahead_of_stored strictness.
    let prev = byte_hash(3);
    let header = Header {
        version: bitcoin::block::Version::from_consensus(4),
        prev_blockhash: prev,
        merkle_root: TxMerkleNode::from_byte_array([4; 32]),
        time: 1_600_000_100,
        bits: CompactTarget::from_consensus(0x207fffff),
        nonce: 1,
    };
    let (peer, _rx) = slot(0);
    let mut st = IbdWorkState::new(vec![peer], Some(gen), Some(0));
    st.hash_height.insert(prev, 5);
    hub.milestone.height = 5;
    let marker = byte_hash(9);
    st.header_walk.tip.milestone_hash = Some(marker);
    let mut raw = [0u8; 32];
    raw[31] = 9;
    let passed = Work::from_be_bytes(raw);
    adopt_heavier(&mut st, &hub, prev, &[header], passed, None);
    assert_eq!(
        (st.header_walk.tip.milestone_hash, st.header_walk.tip.work),
        (Some(marker), passed)
    );

    let mut ahead = fresh_walk();
    ahead.header_walk.origin = true;
    ahead.header_walk.tip.height = 4;
    ahead.max_ordered_height = 4;
    assert!(!walk_ahead_of_stored(&ahead));
    ahead.header_walk.tip.height = 5;
    assert!(walk_ahead_of_stored(&ahead));

    // 2. classify (Fork, Refill, WalkAbsorb) and headers-late logging.
    hub.milestone = rbitcoin_consensus::Milestone::NONE;
    let good = mine(gen, 1);
    let mut broken = mine(good.block_hash(), 2);
    broken.prev_blockhash = byte_hash(8);
    let (p2, _rx2) = slot(0);
    let mut st_c = IbdWorkState::new(vec![p2], Some(gen), Some(0));
    assert_eq!(
        classify(&st_c, &hub, HeaderAsk::InWindow, &[good, broken]),
        HeaderClass::Fork
    );
    assert_eq!(
        classify(&st_c, &hub, HeaderAsk::InWindow, &[good]),
        HeaderClass::Refill
    );
    st_c.header_walk.origin = true;
    st_c.header_walk.tip.hash = Some(gen);
    st_c.header_walk.tip.height = 0;
    assert_eq!(
        classify(&st_c, &hub, HeaderAsk::InWindow, &[good]),
        HeaderClass::WalkAbsorb
    );

    st_c.header_walk.tip.header = hub.tip_header();
    let g7 = mine(gen, 7);
    rbitcoin_log::capture_logs(true);
    assert!(absorb_lookahead(
        &mut st_c,
        &hub,
        0,
        HeaderAsk::InWindow,
        &[g7]
    ));
    let on_time = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(on_time
        .iter()
        .all(|(_, line)| !line.contains("ibd: headers late")));
    let g8 = mine(g7.block_hash(), 8);
    rbitcoin_log::capture_logs(true);
    assert!(absorb_lookahead(&mut st_c, &hub, 0, HeaderAsk::Late, &[g8]));
    let late = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(late
        .iter()
        .any(|(_, line)| line.contains("ibd: headers late")));

    // 3. reject_refill_miss return reasons (before mutating hub.milestone to floor_above).
    let g3 = mine(gen, 3);
    let (p3, _rx3) = slot(0);
    let mut st_r = IbdWorkState::new(vec![p3], Some(gen), Some(0));
    heavy_proved(&mut st_r, &hub);
    st_r.header_walk
        .checkpoints
        .push(mark_checkpoint(byte_hash(9), 1));
    st_r.header_walk.origin = false;
    assert!(!reject_refill_miss(&mut st_r, &hub, &[g3]));

    heavy_proved(&mut st_r, &hub);
    st_r.header_walk.checkpoints.clear();
    let queued = byte_hash(8);
    st_r.ordered.push_back(queued);
    st_r.ordered_set.insert(queued);
    st_r.hash_height.insert(queued, 1);
    assert!(!reject_refill_miss(&mut st_r, &hub, &[g3]));
    st_r.ordered.clear();
    st_r.ordered_set.clear();
    st_r.hash_height.remove(&queued);

    heavy_proved(&mut st_r, &hub);
    st_r.header_walk
        .checkpoints
        .push(mark_checkpoint(byte_hash(9), 1));
    fill_queue(&mut st_r);
    plant_on_queue(&mut st_r, gen, 0);
    assert!(!reject_refill_miss(&mut st_r, &hub, &[g3]));

    let stray = mine(byte_hash(7), 4);
    let (p4, _rx4) = slot(1);
    let mut open = IbdWorkState::new(vec![p4], Some(gen), Some(0));
    heavy_proved(&mut open, &hub);
    open.header_walk
        .checkpoints
        .push(mark_checkpoint(byte_hash(9), 1));
    open.header_walk.tip.hash = Some(byte_hash(6));
    assert!(!reject_refill_miss(&mut open, &hub, &[stray]));

    // 4. ignore_below_floor gate and full-queue cap.
    let (p5, _rx5) = slot(0);
    let mut st_f = IbdWorkState::new(vec![p5], Some(gen), Some(0));
    st_f.header_walk.origin = true;
    st_f.header_walk.tip.hash = Some(byte_hash(3));
    st_f.header_walk.tip.work = Work::from_be_bytes([0; 32]);
    st_f.header_walk.dead_ends.insert(gen);
    assert!(!ignore_below_floor(&st_f, &hub, &[good]));
    floor_above(&mut hub);
    st_f.header_walk.origin = false;
    assert!(!ignore_below_floor(&st_f, &hub, &[good]));
    st_f.header_walk.origin = true;
    st_f.header_walk.dead_ends.clear();
    assert!(!ignore_below_floor(&st_f, &hub, &[good]));
    fill_queue(&mut st_f);
    plant_on_queue(&mut st_f, gen, 0);
    assert!(ignore_below_floor(&st_f, &hub, &[good]));
}

fn floor_above(hub: &mut ChainHub) {
    hub.milestone = milestone(100, byte_hash(1), [0xff; 32]);
}

fn heavy_proved(st: &mut IbdWorkState, hub: &ChainHub) {
    st.header_walk.origin = true;
    st.header_walk.proven = true;
    st.header_walk.tip.hash = hub.tip_hash();
    st.header_walk.tip.height = hub.tip_height().unwrap_or(0);
    st.header_walk.tip.work = Work::from_be_bytes([0xff; 32]);
}

/// Pins for `unproved_anchor`, `proved_above_floor`, `candidate_prev`,
/// `proven_header_prefix`, `refill_misses_checkpoint`, and `note_stored_candidate`.
#[test]
fn walk_anchor_predicates_and_dead_end_stored_candidate_pins() {
    let (_dir, mut hub, gen) = hw_hub("hdr-anchor-pred-pins");

    // 1. unproved_anchor checkpoint selection across queue span and duplicate heights.
    let (p0, _rx0) = slot(0);
    let mut st_a = IbdWorkState::new(vec![p0], Some(gen), Some(0));
    let front = byte_hash(5);
    st_a.ordered.push_back(front);
    st_a.ordered_set.insert(front);
    st_a.hash_height.insert(front, 5);
    st_a.header_walk.checkpoints = vec![
        mark_checkpoint(byte_hash(3), 3),
        mark_checkpoint(byte_hash(4), 5),
    ];
    assert!(unproved_anchor(&st_a, &hub).is_none());
    st_a.header_walk.checkpoints.pop();
    assert_eq!(unproved_anchor(&st_a, &hub), Some((byte_hash(3), 3)));
    st_a.header_walk.checkpoints = vec![
        mark_checkpoint(byte_hash(3), 3),
        mark_checkpoint(byte_hash(6), 3),
    ];
    assert_eq!(unproved_anchor(&st_a, &hub), Some((byte_hash(3), 3)));
    for h in 6..=8u32 {
        let hash = byte_hash(h as u8);
        st_a.ordered.push_back(hash);
        st_a.ordered_set.insert(hash);
        st_a.hash_height.insert(hash, h);
    }
    let mut anchor_for = |heights: &[u32]| {
        st_a.header_walk.checkpoints = heights
            .iter()
            .map(|h| mark_checkpoint(byte_hash(*h as u8 + 100), *h))
            .collect();
        unproved_anchor(&st_a, &hub)
    };
    assert_eq!(anchor_for(&[3, 7, 10, 11]), None);
    assert_eq!(anchor_for(&[3, 10, 11, 12, 13]), Some((byte_hash(103), 3)));
    assert_eq!(anchor_for(&[2, 3]), Some((byte_hash(103), 3)));

    // 2. proved_above_floor, candidate_prev, proven_header_prefix, refill_misses_checkpoint.
    let (p1, _rx1) = slot(0);
    let mut st = IbdWorkState::new(vec![p1], Some(gen), Some(0));
    st.header_walk.proven = false;
    st.header_walk.tip.work = Work::from_be_bytes([0xff; 32]);
    assert!(!proved_above_floor(&st, &hub));
    st.header_walk.proven = true;
    assert!(proved_above_floor(&st, &hub));

    let prev = byte_hash(1);
    let mut walk = fresh_walk();
    walk.header_walk.base_hash = Some(prev);
    assert!(candidate_prev(&walk, prev));
    walk.header_walk.base_hash = None;
    walk.header_walk.tip.hash = Some(prev);
    assert!(candidate_prev(&walk, prev));
    walk.header_walk.tip.hash = None;
    walk.header_walk.checkpoints.push(mark_checkpoint(prev, 2));
    assert!(candidate_prev(&walk, prev));
    walk.header_walk.checkpoints.clear();
    assert!(!candidate_prev(&walk, prev));

    let pprev = byte_hash(4);
    st.header_walk.origin = true;
    st.header_walk.base_hash = Some(pprev);
    st.header_walk
        .checkpoints
        .push(mark_checkpoint(byte_hash(9), 50));
    let headers = vec![mine(pprev, 11)];
    st.header_walk.proven = false;
    assert_eq!(proven_header_prefix(&st, &hub, &headers), headers.len());
    st.header_walk.proven = true;
    st.header_walk.origin = false;
    assert_eq!(proven_header_prefix(&st, &hub, &headers), headers.len());
    st.header_walk.origin = true;
    floor_above(&mut hub);
    st.header_walk.tip.work = Work::from_be_bytes([0; 32]);
    assert_eq!(proven_header_prefix(&st, &hub, &headers), headers.len());
    hub.milestone.anchor = None;
    st.header_walk.tip.work = Work::from_be_bytes([0xff; 32]);
    assert_eq!(proven_header_prefix(&st, &hub, &headers), 0);

    let tail = byte_hash(1);
    let first = mine(tail, 21);
    let second = mine(first.block_hash(), 22);
    let mut st_rm = fresh_walk();
    st_rm.header_walk.checkpoints = vec![
        mark_checkpoint(tail, 5),
        mark_checkpoint(first.block_hash(), 6),
        mark_checkpoint(byte_hash(8), 7),
    ];
    assert!(refill_misses_checkpoint(&st_rm, 5, &[first, second]));
    st_rm.header_walk.checkpoints = vec![mark_checkpoint(tail, 5)];
    assert!(!refill_misses_checkpoint(&st_rm, 5, &[first]));

    // 3. note_stored_candidate ignores dead-end tip and invalid-target header.
    hub.milestone = rbitcoin_consensus::Milestone::NONE;
    let (p2, _rx2) = slot(0);
    let mut st_d = IbdWorkState::new(vec![p2], Some(gen), Some(0));
    st_d.header_walk.origin = true;
    st_d.header_walk.tip.hash = Some(gen);
    st_d.header_walk.tip.height = 0;
    st_d.header_walk.dead_ends.insert(gen);
    note_stored_candidate(&mut st_d, &hub, 0, &[mine(gen, 30)], 1);
    assert_eq!(st_d.header_walk.tip_hash(), Some(gen));
    assert!(st_d.header_walk.checkpoints.is_empty());
    st_d.header_walk.dead_ends.clear();
    let mut broken = mine(gen, 31);
    broken.bits = CompactTarget::from_consensus(0x1d00ffff);
    note_stored_candidate(&mut st_d, &hub, 0, &[broken], 1);
    assert_eq!(st_d.header_walk.tip_hash(), Some(gen));
    assert!(st_d.header_walk.checkpoints.is_empty());
}

const LOCATOR_FIXTURE_TIP: u32 = 30;

/// A confirmed chain with a candidate above it whose bodies nobody serves.
/// Blocks have confirmed past the checkpoints at 10 and 20, and the walk's
/// exponential stepping names them. `confirmed` is indexed by height.
struct WithheldCandidate {
    _dir: rbitcoin_query::testutil::TempDir,
    hub: Arc<ChainHub>,
    st: IbdWorkState,
    rx: mpsc::UnboundedReceiver<PeerCmd>,
    confirmed: Vec<Header>,
    candidate: Vec<Header>,
}

impl WithheldCandidate {
    fn new(label: &str) -> Self {
        let (dir, hub) = super::tiny_genesis_hub(label);
        let hub = Arc::new(hub);
        let gen = hub.tip_hash().unwrap();
        let mined = hub
            .mine(
                LOCATOR_FIXTURE_TIP,
                bitcoin::ScriptBuf::from_bytes(vec![0x51]),
                vec![],
            )
            .unwrap();
        let confirmed: Vec<Header> = std::iter::once(gen)
            .chain(mined)
            .map(|hash| hub.header_of(&hash).expect("a mined header"))
            .collect();
        let tip = *confirmed.last().unwrap();
        let candidate = headers_on(tip, 1..=3);
        // A queued header is always a stored one.
        assert_eq!(hub.ensure_headers_batch(&candidate).unwrap().len(), 3);
        let (s0, rx) = slot(0);
        let mut st = IbdWorkState::new(vec![s0], Some(tip.block_hash()), Some(LOCATOR_FIXTURE_TIP));
        ensure_origin(&mut st, &hub);
        let mut work = hub.chain_work().unwrap();
        for hdr in &candidate {
            work = work + hdr.work();
        }
        let top = WalkTip {
            hash: Some(candidate[2].block_hash()),
            height: LOCATOR_FIXTURE_TIP + 3,
            work,
            header: Some(candidate[2]),
            ..WalkTip::default()
        };
        let below = |height: u32| {
            checkpoint_at(&WalkTip {
                hash: Some(confirmed[height as usize].block_hash()),
                height,
                work: hub.work_through_height(height).unwrap(),
                header: Some(confirmed[height as usize]),
                ..WalkTip::default()
            })
        };
        st.header_walk.checkpoints = vec![below(10), below(20), below(28), checkpoint_at(&top)];
        st.header_walk.tip = top;
        st.header_walk.proven = true;
        let mut built = Self {
            _dir: dir,
            hub,
            st,
            rx,
            confirmed,
            candidate,
        };
        built.queue_candidate(3);
        built
    }

    fn queue_candidate(&mut self, through: usize) {
        for (at, hdr) in self.candidate[..through].iter().enumerate() {
            let hash = hdr.block_hash();
            let height = LOCATOR_FIXTURE_TIP + 1 + at as u32;
            self.st.ordered.push_back(hash);
            self.st.ordered_set.insert(hash);
            self.st.hash_height.insert(hash, height);
            self.st.height_to_hash.insert(height, hash);
        }
    }

    fn ask(&mut self) -> Vec<BlockHash> {
        assert!(send_getheaders(&mut self.st, &self.hub).unwrap());
        take_locator(&mut self.rx)
    }

    fn at(&self, height: u32) -> BlockHash {
        self.confirmed[height as usize].block_hash()
    }

    /// Confirmed heights, the candidate above them, in locator order.
    fn heights(&self, locator: &[BlockHash]) -> Vec<u32> {
        let known: std::collections::HashMap<BlockHash, u32> = self
            .confirmed
            .iter()
            .chain(self.candidate.iter())
            .enumerate()
            .map(|(height, hdr)| (hdr.block_hash(), height as u32))
            .collect();
        locator.iter().map(|hash| known[hash]).collect()
    }
}

fn headers_on(parent: Header, salts: std::ops::RangeInclusive<u32>) -> Vec<Header> {
    let mut prev = parent.block_hash();
    let mut out = Vec::new();
    for n in salts {
        let hdr = mine_at(prev, n, parent.time + n);
        prev = hdr.block_hash();
        out.push(hdr);
    }
    out
}

fn chain_hashes(chain: &[Header]) -> Vec<BlockHash> {
    chain.iter().map(Header::block_hash).collect()
}

/// [`core_reply`] with the chain's block hashes already computed.
fn core_reply_hashed(
    chain: &[Header],
    hashes: &[BlockHash],
    locator: &[BlockHash],
    window: usize,
) -> Vec<Header> {
    let from = locator
        .iter()
        .find_map(|hash| hashes.iter().position(|h| h == hash))
        .map_or(1, |at| at + 1);
    chain[from..].iter().take(window).copied().collect()
}

/// What Bitcoin Core sends: the headers after the first locator hash on its
/// chain (`FindForkInGlobalIndex`), up to a reply window. With no match it
/// sends the headers after genesis, which is `chain[0]` here.
fn core_reply(chain: &[Header], locator: &[BlockHash], window: usize) -> Vec<Header> {
    let hashes = chain_hashes(chain);
    core_reply_hashed(chain, &hashes, locator, window)
}

/// A lighter fork still being weighed is named ahead of the confirmed tip
/// when it is taller, so the peer that sent it continues it with the next
/// window. Named after the confirmed tip, that peer would resend the window
/// that did not beat the candidate.
#[test]
fn a_lighter_fork_still_weighed_is_named_before_the_confirmed_tip() {
    let mut f = WithheldCandidate::new("locator-challenger-first");
    let stored = f.candidate[0].block_hash();
    let tip = f.at(LOCATOR_FIXTURE_TIP);
    f.st.ordered.clear();
    f.st.ordered_set.clear();
    f.st.hash_height.clear();
    f.st.height_to_hash.clear();
    f.queue_candidate(1);
    // Equal work to the candidate: kept as a lighter fork, not adopted.
    let fork = headers_on(*f.confirmed.last().unwrap(), 11..=13);
    let fork_tip = fork[2].block_hash();
    apply(&mut f.st, &f.hub, 0, fork);
    assert_eq!(
        f.st.header_walk
            .challenger
            .as_ref()
            .and_then(|ch| ch.tip.hash),
        Some(fork_tip),
        "an equal-work fork is kept as a lighter fork"
    );
    let locator = f.ask();
    assert_eq!(
        locator[..3],
        [stored, fork_tip, tip],
        "the stored tip, the lighter fork, then the confirmed tip, got heights {:?}",
        f.heights(&locator)
    );
}

/// A heavier chain forked at the confirmed tip needs another headers reply
/// before it beats the candidate. A short first reply retires the peer.
/// A full [`rbitcoin_net::codec::MAX_HEADERS_RESULTS`] window does not: that
/// length is what [`settle_walk_peer`] reads, together with the fork's work
/// having grown. The next locator names the fork ahead of the confirmed tip,
/// so Core's first match continues it, and the rest of the chain becomes
/// the candidate.
#[test]
fn a_heavier_fork_that_needs_a_second_window_continues_from_the_challenger() {
    let mut f = WithheldCandidate::new("locator-second-window");
    let tip = *f.confirmed.last().unwrap();
    let candidate_tip = f.candidate[2].block_hash();
    // The candidate stays the walk tip. The queue holds one unproved guess.
    f.st.ordered.clear();
    f.st.ordered_set.clear();
    for (at, hdr) in f.candidate.iter().enumerate() {
        let height = LOCATOR_FIXTURE_TIP + 1 + at as u32;
        f.st.hash_height.remove(&hdr.block_hash());
        f.st.height_to_hash.remove(&height);
    }
    let guess = mine_at(tip.block_hash(), 9999, tip.time + 40);
    apply(&mut f.st, &f.hub, 0, vec![guess]);
    assert!(f.st.ordered_set.contains(&guess.block_hash()));
    assert_eq!(f.st.header_walk.tip_hash(), Some(candidate_tip));
    while f.rx.try_recv().is_ok() {}
    release_lane(&mut f.st.header_walk.walk);

    // Two headers have less work than the three-header candidate.
    let fork = headers_on(tip, 11..=12);
    let fork_tip = fork[1].block_hash();
    let work_before = f.st.header_walk.challenger.as_ref().map(|ch| ch.tip.work);
    apply(&mut f.st, &f.hub, 0, fork.clone());
    assert_eq!(
        f.st.header_walk.tip_hash(),
        Some(candidate_tip),
        "the first reply is lighter"
    );
    assert_eq!(
        f.st.header_walk
            .challenger
            .as_ref()
            .and_then(|ch| ch.tip.hash),
        Some(fork_tip),
        "the first reply is kept as a lighter fork"
    );
    assert!(
        f.st.header_walk.walk_quiet.contains(&0),
        "a short reply retires the peer"
    );
    while f.rx.try_recv().is_ok() {}

    let tip_before = Some(candidate_tip);
    let queued = f.st.ordered.len();
    settle_walk_peer(&mut f.st, &f.hub, 0, tip_before, queued, work_before, 2);
    assert!(
        f.st.header_walk.walk_quiet.contains(&0),
        "a short length still retires the peer"
    );
    settle_walk_peer(
        &mut f.st,
        &f.hub,
        0,
        tip_before,
        queued,
        work_before,
        rbitcoin_net::codec::MAX_HEADERS_RESULTS,
    );
    assert!(
        !f.st.header_walk.walk_quiet.contains(&0),
        "a full window keeps the peer"
    );

    release_lane(&mut f.st.header_walk.walk);
    assert!(send_getheaders(&mut f.st, &f.hub).unwrap());
    let locator = take_locator(&mut f.rx);
    assert_eq!(
        locator[..2],
        [guess.block_hash(), fork_tip],
        "the next ask continues the fork from its tip, ahead of the confirmed tip"
    );
    // Two more headers give the fork more work than the candidate.
    let rest = headers_on(fork[1], 13..=14);
    let heavier_tip = rest[1].block_hash();
    let peer_chain: Vec<Header> = f
        .confirmed
        .iter()
        .chain(fork.iter())
        .chain(rest.iter())
        .copied()
        .collect();
    let second = core_reply(&peer_chain, &locator, rest.len());
    assert_eq!(
        second.first().map(|hdr| hdr.prev_blockhash),
        Some(fork_tip),
        "Core answers after the fork tip, not from the confirmed tip again"
    );
    apply(&mut f.st, &f.hub, 0, second);
    assert_eq!(
        f.st.header_walk.tip_hash(),
        Some(heavier_tip),
        "the second reply makes the fork the candidate"
    );
    assert!(!f.st.header_walk.walk_quiet.contains(&0));
}

/// Locator ordering on a withheld candidate descends by height after the
/// candidate, and heavier forks answered from the confirmed tip or below the
/// fork replace the candidate.
#[test]
fn withheld_candidate_locator_ordering_and_heavier_fork_replies() {
    // 1. Locator descends by height after the candidate.
    let mut f = WithheldCandidate::new("locator-descends");
    let locator = f.ask();
    assert_eq!(
        f.heights(&locator),
        [33, 30, 29, 28, 27, 26, 25, 24, 23, 22, 21, 20, 19, 15, 10, 7, 0]
    );

    // 2. Peer on a heavier fork answers from the confirmed tip and replaces the candidate.
    let mut f = WithheldCandidate::new("locator-heavier-fork");
    let tip = f.at(LOCATOR_FIXTURE_TIP);
    let fork = headers_on(*f.confirmed.last().unwrap(), 11..=14);
    let fork_tip = fork[3].block_hash();
    let peer_chain: Vec<Header> = f.confirmed.iter().chain(fork.iter()).copied().collect();
    let locator = f.ask();
    let reply = core_reply(&peer_chain, &locator, 5);
    assert_eq!(reply.first().map(|hdr| hdr.prev_blockhash), Some(tip));
    apply(&mut f.st, &f.hub, 0, reply);
    assert_eq!(f.st.header_walk.tip_hash(), Some(fork_tip));
    assert!(!f.st.header_walk.walk_quiet.contains(&0));

    // 3. Reply starting below the fork (sharing one candidate header) is adopted.
    let mut f = WithheldCandidate::new("locator-below-fork");
    let tip = f.at(LOCATOR_FIXTURE_TIP);
    let shared = f.candidate[0];
    let fork = headers_on(shared, 11..=14);
    let fork_tip = fork[3].block_hash();
    let peer_chain: Vec<Header> = f
        .confirmed
        .iter()
        .chain(std::iter::once(&shared))
        .chain(fork.iter())
        .copied()
        .collect();
    let locator = f.ask();
    let reply = core_reply(&peer_chain, &locator, 5);
    assert_eq!((reply[0], reply[0].prev_blockhash), (shared, tip));
    apply(&mut f.st, &f.hub, 0, reply);
    assert_eq!(f.st.header_walk.tip_hash(), Some(fork_tip));
    assert!(!f.st.header_walk.walk_quiet.contains(&0));
}

/// A full queue merges a lighter challenger fork by height, while a refill
/// names `[stored, confirmed_tip, checkpoint, walk_tip]` so an unproved anchor
/// does not preempt a heavier fork at the confirmed tip.
#[test]
fn withheld_candidate_full_queue_refill_and_anchor_ranking() {
    // 1. Full queue merges a lighter challenger fork by height.
    let mut f = WithheldCandidate::new("locator-full-queue");
    let fork = headers_on(f.confirmed[15], 21..=22);
    let lighter = fork[1].block_hash();
    f.st.header_walk.challenger = Some(Challenger {
        fork_hash: f.at(15),
        fork_height: 15,
        tip: WalkTip {
            hash: Some(lighter),
            height: 17,
            ..WalkTip::default()
        },
        checkpoints: Vec::new(),
    });
    while f.st.ordered.len() < ORDERED_HEADERS_SOFT_CAP {
        let mut b = [0x77; 32];
        b[..8].copy_from_slice(&(f.st.ordered.len() as u64).to_le_bytes());
        let filler = BlockHash::from_byte_array(b);
        f.st.ordered.push_front(filler);
        f.st.ordered_set.insert(filler);
    }
    let locator = f.ask();
    let lighter_at = locator.iter().position(|hash| *hash == lighter).unwrap();
    assert_eq!(
        (locator[lighter_at - 1], locator[lighter_at + 1]),
        (f.at(19), f.at(15))
    );
    let on_fork: Vec<Header> = f.confirmed[..=15]
        .iter()
        .chain(fork.iter())
        .copied()
        .collect();
    assert!(core_reply(&on_fork, &locator, 5).is_empty());

    // 2. Refill asks after stored tip, then confirmed tip, checkpoint, walk tip.
    let mut f = WithheldCandidate::new("locator-refill-first");
    let (stored, walk_tip) = (f.candidate[0].block_hash(), f.candidate[2].block_hash());
    let (tip, checkpoint) = (f.at(LOCATOR_FIXTURE_TIP), f.at(28));
    f.st.ordered.clear();
    f.st.ordered_set.clear();
    f.st.hash_height.clear();
    f.st.height_to_hash.clear();
    f.queue_candidate(1);
    let locator = f.ask();
    assert_eq!(locator[..4], [stored, tip, checkpoint, walk_tip]);
    let rest = f.heights(&locator[4..]);
    assert!(
        rest.windows(2).all(|pair| pair[0] > pair[1]),
        "got {rest:?}"
    );
    let on_candidate: Vec<Header> = f
        .confirmed
        .iter()
        .chain(f.candidate.iter())
        .copied()
        .collect();
    assert_eq!(
        core_reply(&on_candidate, &locator, 5)[0].prev_blockhash,
        stored
    );

    // 3. Confirmed tip precedes unproved anchor so a heavier fork wins on the first reply.
    let fork = headers_on(*f.confirmed.last().unwrap(), 11..=15);
    let fork_tip = fork[4].block_hash();
    let peer_chain: Vec<Header> = f.confirmed.iter().chain(fork.iter()).copied().collect();
    let reply = core_reply(&peer_chain, &locator, 5);
    assert_eq!(reply.first().map(|hdr| hdr.prev_blockhash), Some(tip));
    apply(&mut f.st, &f.hub, 0, reply);
    assert_eq!(f.st.header_walk.tip_hash(), Some(fork_tip));
    assert!(!f.st.header_walk.walk_quiet.contains(&0));
}

/// BIP 94 and BIP 54 period-edge timewarp lookahead checks on a 4-block period.
#[test]
fn bip94_and_bip54_lookahead_reject_period_edge_time_faults() {
    let child = |parent: &Header, time: u32, salt: u8| {
        let mut h = *parent;
        h.version = bitcoin::block::Version::from_consensus(4);
        h.prev_blockhash = parent.block_hash();
        h.time = time;
        h.merkle_root = TxMerkleNode::from_byte_array([salt; 32]);
        rbitcoin_consensus::grind_regtest_pow(&mut h);
        h
    };
    let fresh = DiffSnap::default();

    // BIP 94: height-4 header >600 s before parent fails, 600 s passes.
    let (_d94, q94) = rbitcoin_query::testutil::tiny_query_labeled("header-walk-bip94");
    let mut p94 = rbitcoin_consensus::ChainParams::regtest();
    p94.enforce_bip94 = true;
    p94.btc.pow_target_timespan = 4 * p94.btc.pow_target_spacing;
    let hub94 = ChainHub::new(q94, p94, rbitcoin_consensus::Milestone::NONE);
    hub94.ensure_genesis().unwrap();
    let gen94 = hub94.tip_hash().unwrap();
    let mut c94 = vec![hub94.header_of(&gen94).unwrap()];
    for salt in 1..=3u8 {
        let parent = *c94.last().unwrap();
        c94.push(child(&parent, parent.time + 2000, salt));
    }
    let (s0, _rx0) = slot(0);
    let st94 = IbdWorkState::new(vec![s0], Some(gen94), Some(0));
    assert!(!batch_context_ok(
        &st94,
        &hub94,
        &[
            c94[1],
            c94[2],
            c94[3],
            child(&c94[3], c94[3].time - 601, 0x41)
        ],
        &fresh
    ));
    assert!(batch_context_ok(
        &st94,
        &hub94,
        &[
            c94[1],
            c94[2],
            c94[3],
            child(&c94[3], c94[3].time - 600, 0x42)
        ],
        &fresh
    ));

    // BIP 54: height-4 >7200 s before parent fails, height-7 before height-4 fails.
    let (_d54, q54) = rbitcoin_query::testutil::tiny_query_labeled("header-walk-bip54");
    let mut p54 = rbitcoin_consensus::ChainParams::regtest();
    p54.enforce_bip54 = true;
    p54.btc.pow_target_timespan = 4 * p54.btc.pow_target_spacing;
    let hub54 = ChainHub::new(q54, p54, rbitcoin_consensus::Milestone::NONE);
    hub54.ensure_genesis().unwrap();
    let gen54 = hub54.tip_hash().unwrap();
    let t0 = 1_700_000_000u32;
    hub54.clock.set_mock(i64::from(t0 + 100_000));
    let mut c54 = vec![hub54.header_of(&gen54).unwrap()];
    for salt in 1..=3u8 {
        let parent = *c54.last().unwrap();
        c54.push(child(&parent, t0 + 10_000 * u32::from(salt), salt));
    }
    let h3 = c54[3];
    let (s1, _rx1) = slot(0);
    let st54 = IbdWorkState::new(vec![s1], Some(gen54), Some(0));
    assert!(!batch_context_ok(
        &st54,
        &hub54,
        &[c54[1], c54[2], h3, child(&h3, h3.time - 7201, 0x41)],
        &fresh
    ));
    assert!(batch_context_ok(
        &st54,
        &hub54,
        &[c54[1], c54[2], h3, child(&h3, h3.time - 7200, 0x42)],
        &fresh
    ));
    let first = child(&h3, t0 + 100_000, 0x43);
    let h5 = child(&first, t0 + 40_000, 0x51);
    let h6 = child(&h5, t0 + 50_000, 0x61);
    assert!(!batch_context_ok(
        &st54,
        &hub54,
        &[
            c54[1],
            c54[2],
            h3,
            first,
            h5,
            h6,
            child(&h6, first.time - 1, 0x71)
        ],
        &fresh
    ));
    assert!(batch_context_ok(
        &st54,
        &hub54,
        &[
            c54[1],
            c54[2],
            h3,
            first,
            h5,
            h6,
            child(&h6, first.time, 0x72)
        ],
        &fresh
    ));
}

/// A stored chain left the limit at a retarget the batch's own chain did not
/// have. The walk back from the batch's headers reads its own difficulty, and
/// reads each stored header once per batch.
#[test]
fn a_competing_easy_batch_is_judged_by_its_own_difficulty() {
    let (_dir, query) = rbitcoin_query::testutil::tiny_query_labeled("header-walk-own-diff");
    let mut params = rbitcoin_consensus::ChainParams::regtest();
    params.apply_regtest_retarget(4, 10).unwrap();
    params.btc.allow_min_difficulty_blocks = true;
    let ceiling = params.regtest_retarget.unwrap().ceiling;
    let limit = ceiling.to_compact_lossy();
    let mut hub = ChainHub::new(query, params, rbitcoin_consensus::Milestone::NONE);
    hub.ensure_genesis().unwrap();
    // The walk back stops at the limit, so a retarget must be able to reach
    // it. Genesis is easier than that.
    hub.params.pow_limit = ceiling;
    let gen = hub.tip_header().unwrap();
    hub.clock.set_mock(i64::from(gen.time) + 1_000_000);
    let chain = |step: u32, retargeted: CompactTarget, salt: u8| -> Vec<Header> {
        let mut out: Vec<Header> = Vec::new();
        for height in 1..=22u32 {
            let parent = *out.last().unwrap_or(&gen);
            let mut hdr = parent;
            hdr.version = bitcoin::block::Version::from_consensus(4);
            hdr.prev_blockhash = parent.block_hash();
            hdr.time += step;
            hdr.merkle_root = TxMerkleNode::from_byte_array([salt; 32]);
            hdr.bits = if height < 20 { limit } else { retargeted };
            rbitcoin_consensus::grind_regtest_pow(&mut hdr);
            out.push(hdr);
        }
        out
    };
    // Height 20 retargets on the 9 steps from height 10: 18 s of a 40 s period
    // for the stored chain, 54 s for the competing one.
    let harder = CompactTarget::from_next_work_required(limit, 9 * 2, &hub.params.btc);
    assert_ne!(harder, limit);
    let stored = chain(2, harder, 1);
    let easy = chain(6, limit, 2);
    hub.ensure_headers_batch(&stored).unwrap();
    let (s0, _rx0) = slot(0);
    let mut st = IbdWorkState::new(vec![s0], hub.tip_hash(), Some(0));
    for (hdr, height) in stored.iter().zip(1u32..) {
        st.record_height(hdr.block_hash(), height);
    }
    assert!(batch_context_ok(&st, &hub, &stored, &DiffSnap::default()));
    assert!(
        batch_context_ok(&st, &hub, &easy, &DiffSnap::default()),
        "height 22 walks back to its own chain's height 20"
    );
    // Height 21 is at the limit after a gap. Height 22 has no gap, so it walks
    // back past 21 to the retarget at 20.
    let mut too_easy = stored;
    too_easy[20].time += 100;
    too_easy[20].bits = limit;
    rbitcoin_consensus::grind_regtest_pow(&mut too_easy[20]);
    too_easy[21].prev_blockhash = too_easy[20].block_hash();
    too_easy[21].time = too_easy[20].time + 2;
    too_easy[21].bits = limit;
    rbitcoin_consensus::grind_regtest_pow(&mut too_easy[21]);
    assert!(batch_context_ok(
        &st,
        &hub,
        &too_easy[..21],
        &DiffSnap::default()
    ));
    assert!(!batch_context_ok(
        &st,
        &hub,
        &too_easy,
        &DiffSnap::default()
    ));
}

fn floor_milestone(height: u32) -> rbitcoin_consensus::Milestone {
    rbitcoin_consensus::Milestone {
        height,
        anchor: Some(rbitcoin_consensus::MilestoneAnchor {
            hash: BlockHash::from_byte_array([0xab; 32]),
            min_work_be: [0xff; 32],
        }),
    }
}

fn headers_after(parent: Header, n: u32, salt: u32) -> Vec<Header> {
    let mut prev = parent;
    let mut out = Vec::with_capacity(n as usize);
    for i in 1..=n {
        let hdr = Header {
            version: bitcoin::block::Version::from_consensus(4),
            prev_blockhash: prev.block_hash(),
            merkle_root: TxMerkleNode::from_byte_array([(salt + i) as u8; 32]),
            time: parent.time.saturating_add(i).saturating_add(salt),
            bits: CompactTarget::from_consensus(0x207fffff),
            nonce: salt + i,
        };
        let mut hdr = hdr;
        rbitcoin_consensus::grind_regtest_pow(&mut hdr);
        out.push(hdr);
        prev = hdr;
    }
    out
}

/// A full window whose second header proves an easier target than the
/// chain expects. The proof is valid. The difficulty is not. Later headers
/// follow the new hash so the batch still links.
fn full_reply_with_easy_second(parent: Header, salt: u32) -> Vec<Header> {
    let n = rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32;
    let mut batch = headers_after(parent, n, salt);
    let mut easy = batch[1];
    easy.bits = CompactTarget::from_consensus(0x210fffff);
    easy.nonce = 0;
    rbitcoin_consensus::grind_regtest_pow(&mut easy);
    batch[1] = easy;
    let mut prev = easy;
    for (i, slot) in batch.iter_mut().enumerate().skip(2) {
        let mut hdr = Header {
            version: bitcoin::block::Version::from_consensus(4),
            prev_blockhash: prev.block_hash(),
            merkle_root: TxMerkleNode::from_byte_array([(salt + i as u32) as u8; 32]),
            time: parent
                .time
                .saturating_add(i as u32 + 1)
                .saturating_add(salt),
            bits: CompactTarget::from_consensus(0x207fffff),
            nonce: salt + i as u32,
        };
        rbitcoin_consensus::grind_regtest_pow(&mut hdr);
        prev = hdr;
        *slot = hdr;
    }
    batch
}

fn opened(
    label: &str,
    floor: bool,
) -> (
    rbitcoin_query::testutil::TempDir,
    ChainHub,
    IbdWorkState,
    Header,
) {
    let (_dir, mut hub) = super::tiny_genesis_hub(label);
    if floor {
        hub.milestone = floor_milestone(1_000_000);
    }
    let gen = hub.tip_hash().unwrap();
    let gen_hdr = hub.header_of(&gen).unwrap();
    let (s0, rx0) = slot(0);
    let (s1, rx1) = slot(1);
    // Getheaders is a send on the slot channel. The receiver has to stay open.
    std::mem::forget(rx0);
    std::mem::forget(rx1);
    let mut st = IbdWorkState::new(vec![s0, s1], Some(gen), Some(0));
    ensure_origin(&mut st, &hub);
    (_dir, hub, st, gen_hdr)
}

/// Confirmed tip 0 and 2,000 stored headers, with no witness. A fresh state
/// reseeded from the store may resume the walk at those headers. The lead
/// is still measured from the confirmed tip.
#[test]
fn a_restart_measures_the_lead_from_the_confirmed_tip() {
    let (_dir, mut hub) = super::tiny_genesis_hub("unproven-restart-lead");
    hub.milestone = floor_milestone(1_000_000);
    let gen = hub.tip_hash().unwrap();
    let gen_hdr = hub.header_of(&gen).unwrap();
    let full = headers_after(gen_hdr, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 3);
    hub.ensure_headers_batch(&full).unwrap();
    let (s0, rx0) = slot(0);
    std::mem::forget(rx0);
    let mut st = IbdWorkState::new(vec![s0], Some(gen), Some(0));
    rbitcoin_ibd::ibd::path::seed_work_path_from_store(&mut st, &hub);
    assert!(
        st.max_ordered_height >= rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32,
        "the stored headers are back on the work path"
    );
    ensure_origin(&mut st, &hub);
    assert_eq!(st.header_walk.tip_height(), 2_000);
    assert_eq!(st.header_walk.base_height, 0);
    assert!(st.header_walk.witness_height.is_none());
    assert!(!st.header_walk.proven);
    assert_eq!(
        unproven_confirm_limit(&st),
        Some(UNPROVEN_LEAD_BLOCKS),
        "unwitnessed stored headers are not a match"
    );
}

/// Short batch reaching the floor, missed `header.adopt` save retry,
/// unlinked short reply below the floor, and wide unproven height past `u32::MAX`.
#[test]
fn unproven_short_floor_adopt_retry_unlinked_and_wide_height() {
    assert_short_floor_and_adopt_retry();
    assert_unlinked_short_and_wide_height();
}

fn assert_short_floor_and_adopt_retry() {
    // 1. Short batch that reaches the floor is kept; one still under adds nothing.
    {
        let (_dir, mut hub, mut st, gen) = opened("unproven-cross-floor", false);
        let mut min_work_be = st.header_walk.tip_work();
        for byte in min_work_be.iter_mut().rev() {
            let (next, wrapped) = byte.overflowing_add(1);
            *byte = next;
            if !wrapped {
                break;
            }
        }
        hub.milestone = rbitcoin_consensus::Milestone {
            height: 1_000_000,
            anchor: Some(rbitcoin_consensus::MilestoneAnchor {
                hash: BlockHash::from_byte_array([0xcd; 32]),
                min_work_be,
            }),
        };
        assert!(send_getheaders(&mut st, &hub).unwrap());
        let one = headers_after(gen, 1, 1);
        let tip = one[0].block_hash();
        apply(&mut st, &hub, 0, one);
        assert_eq!(st.header_walk.tip_hash(), Some(tip));
        assert!(st.header_walk.proven && !st.header_walk.walk_quiet.contains(&0));

        let (_dir, hub, mut st, gen) = opened("unproven-still-under", true);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        let before = hub.query.store().header_count();
        apply(&mut st, &hub, 0, headers_after(gen, 1, 2));
        assert!(st.header_walk.checkpoints.is_empty());
        assert_eq!(hub.query.store().header_count(), before);
        assert_ne!(st.header_walk.reserved, Some(0));
        assert!(!st.header_walk.proven);
    }

    // 2. Missed header.adopt save is retried by the next short proved batch.
    {
        let (dir, hub, mut st, gen) = opened("adopt-retry", false);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        let first = headers_after(gen, 1, 1);
        let saved_tip = first[0];
        apply(&mut st, &hub, 0, first);
        assert!(st.header_walk.proven && st.header_walk.tip_height() == 1);
        let path = adopt_path(&hub);
        assert!(path.exists());
        hub.invalidated.pending.store(true, Ordering::Release);
        rewind_to(&mut st, &hub, 1, None);
        assert_eq!(st.header_walk.tip_height(), 1);
        assert!(st.header_walk.proven);
        assert!(
            !path.exists(),
            "a save that cannot stick removes the stale file"
        );
        assert_eq!(
            st.header_walk.last_adopt_height, None,
            "the missed save does not keep the old height"
        );
        hub.invalidated.pending.store(false, Ordering::Release);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        let next = headers_after(saved_tip, 1, 2);
        let tip = next[0].block_hash();
        apply(&mut st, &hub, 0, next);
        assert_eq!(st.header_walk.tip_hash(), Some(tip));
        assert!(path.exists(), "the next short proved batch writes the file");
        let mut restarted = IbdWorkState::new(Vec::new(), hub.tip_hash(), Some(0));
        assert!(restore_adopt(&mut restarted, &hub));
        assert_eq!(restarted.header_walk.tip_hash(), Some(tip));
        let _ = std::fs::remove_dir_all(dir.path());
    }
}

fn assert_unlinked_short_and_wide_height() {
    // 3. Unlinked short reply below the floor does not walk or keep the peer.
    {
        let (_dir, hub, mut st, gen) = opened("unproven-unlinked-short", true);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        assert_eq!(st.header_walk.reserved, Some(0));
        let (tip, height) = (st.header_walk.tip_hash(), st.header_walk.tip_height());
        let mut batch = headers_after(gen, 2, 40);
        batch[1].prev_blockhash = BlockHash::from_byte_array([0x5a; 32]);
        batch[1].nonce = 0;
        rbitcoin_consensus::grind_regtest_pow(&mut batch[1]);
        apply(&mut st, &hub, 0, batch);
        assert_eq!(
            (st.header_walk.tip_hash(), st.header_walk.tip_height()),
            (tip, height)
        );
        assert!(st.header_walk.checkpoints.is_empty());
        assert!(
            st.header_walk.walk_quiet.contains(&0),
            "a short unlinked reply does not keep the peer"
        );
        assert_ne!(st.header_walk.reserved, Some(0));
        let stored = headers_after(gen, 1, 40).pop().unwrap();
        let mut again = headers_after(stored, 2, 41);
        again[1].prev_blockhash = BlockHash::from_byte_array([0x5b; 32]);
        again[1].nonce = 0;
        rbitcoin_consensus::grind_regtest_pow(&mut again[1]);
        apply(&mut st, &hub, 0, again);
        assert_eq!(
            st.header_walk.tip_hash(),
            tip,
            "a second short unlinked reply does not walk one header"
        );
        assert_eq!(st.header_walk.tip_height(), height);
    }

    // 4. Unproven height past u32::MAX keeps its own checkpoint across rewind.
    {
        let (_dir, hub, mut st, gen) = opened("unproven-wide", false);
        let parent = headers_after(gen, 1, 6).pop().unwrap();
        st.header_walk.tip.hash = Some(parent.block_hash());
        st.header_walk.tip.height = u32::MAX;
        st.header_walk.tip.height_wide = u64::from(u32::MAX);
        st.header_walk.max_headers = Some(u64::MAX);
        let next = headers_after(parent, 1, 7).pop().unwrap();
        assert!(extend_tip(&mut st, &hub, &[next], None));
        let ckpt = st.header_walk.checkpoints.last().unwrap();
        assert_eq!(
            (ckpt.height_wide, ckpt.height),
            (u64::from(u32::MAX) + 1, u32::MAX)
        );
        assert!(!st.hash_height.contains_key(&next.block_hash()));
        let (wide, at) = (st.header_walk.tip.height_wide, st.header_walk.tip.height);
        rewind_to(&mut st, &hub, at, None);
        assert_eq!(
            st.header_walk.tip.height_wide, wide,
            "a rewind keeps the wide height on the checkpoint"
        );
        st.header_walk.max_headers = Some(wide);
        let extra = headers_after(next, 1, 8).pop().unwrap();
        assert!(
            !extend_tip(&mut st, &hub, &[extra], None),
            "the length cap still sees the wide height after a rewind"
        );
        assert!(st.header_walk.length_exceeded && st.header_walk.tip.height_wide == wide);
    }
}

/// After the walk has proved the floor, two short batches move the in-memory
/// tip and leave `header.adopt` byte-for-byte. The file is rewritten when
/// the tip is 2,000 headers past the last checkpoint.
#[test]
fn proved_short_batches_do_not_rewrite_header_adopt() {
    let (dir, hub, mut st, gen) = opened("adopt-gap", false);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let first = headers_after(gen, 1, 1);
    apply(&mut st, &hub, 0, first.clone());
    assert!(st.header_walk.proven);
    assert_eq!(st.header_walk.tip_height(), 1);
    assert_eq!(st.header_walk.checkpoints.len(), 1);
    let path = adopt_path(&hub);
    assert!(
        path.exists(),
        "the batch that first proves the floor persists header.adopt"
    );
    let saved = std::fs::read(&path).expect("proved adopt file");

    let mut parent = first[0];
    for salt in [2u32, 3] {
        assert!(send_getheaders(&mut st, &hub).unwrap());
        let batch = headers_after(parent, 1, salt);
        let tip = batch[0].block_hash();
        apply(&mut st, &hub, 0, batch.clone());
        assert_eq!(st.header_walk.tip_hash(), Some(tip));
        parent = batch[0];
    }
    assert_eq!(st.header_walk.tip_height(), 3);
    assert_eq!(
        st.header_walk.checkpoints.len(),
        3,
        "short proved batches still checkpoint in memory so a fork can be seen"
    );
    assert_eq!(
        std::fs::read(&path).expect("adopt file after short batches"),
        saved,
        "two short proved batches do not rewrite header.adopt"
    );

    assert!(send_getheaders(&mut st, &hub).unwrap());
    let rest = headers_after(parent, 1_998, 4);
    let end = rest.last().unwrap().block_hash();
    apply(&mut st, &hub, 0, rest);
    assert_eq!(st.header_walk.tip_height(), 2_001);
    assert_eq!(st.header_walk.tip_hash(), Some(end));
    assert!(
        st.header_walk.checkpoints.len() > 1,
        "a tip 2,000 headers past the last checkpoint is recorded"
    );
    assert_ne!(std::fs::read(&path).expect("rewritten adopt file"), saved);
    let mut restarted = IbdWorkState::new(Vec::new(), hub.tip_hash(), Some(0));
    assert!(restore_adopt(&mut restarted, &hub));
    assert_eq!(restarted.header_walk.tip_hash(), Some(end));
    let _ = std::fs::remove_dir_all(dir.path());
}

/// Below the floor a one-header reply adds no checkpoint and drops the
/// reservation. A full window that passes context extends, including a
/// lighter challenger. Above the floor a short reply that does not extend
/// still retires the peer.
#[test]
fn short_batch_below_the_floor_does_not_extend_or_keep_the_peer() {
    let (_dir, hub, mut st, gen) = opened("unproven-short", true);
    assert!(st.header_walk.origin);
    assert!(!st.header_walk.proven);
    let before = hub.query.store().header_count();
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(st.header_walk.reserved, Some(0));
    let one = headers_after(gen, 1, 1);
    apply(&mut st, &hub, 0, one);
    assert!(st.header_walk.checkpoints.is_empty());
    assert_eq!(hub.query.store().header_count(), before);
    assert_ne!(st.header_walk.reserved, Some(0));
    assert!(st.header_walk.walk_quiet.contains(&0));

    // At the soft cap the full window is a checkpoint, so the later challenger
    // is not checked against thousands of stored header rows.
    st.header_walk.walk_quiet.clear();
    fill_to_cap(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let full = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 10);
    let tip = full.last().unwrap().block_hash();
    apply(&mut st, &hub, 0, full);
    assert_eq!(st.header_walk.tip_hash(), Some(tip));
    assert_eq!(st.header_walk.checkpoints.len(), 1);
    assert_eq!(hub.query.store().header_count(), before);
    assert!(!st.header_walk.proven);
    assert!(!st.header_walk.walk_quiet.contains(&0));

    // A short fork must not become a challenger. A full window of less work does.
    st.header_walk.tip.work = Work::from_be_bytes([0x0f; 32]);
    let short_fork = headers_after(gen, 2, 80);
    apply(&mut st, &hub, 1, short_fork);
    assert!(st.header_walk.challenger.is_none());
    assert!(st.header_walk.walk_quiet.contains(&1));
    st.header_walk.walk_quiet.remove(&1);
    let light = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 90);
    let light_tip = light.last().unwrap().block_hash();
    apply(&mut st, &hub, 1, light);
    assert_eq!(
        st.header_walk
            .challenger
            .as_ref()
            .and_then(|ch| ch.tip.hash),
        Some(light_tip)
    );

    // Above the floor, a short stray reply still retires the peer.
    let (_dir, hub, mut st, _gen) = opened("unproven-above-short", false);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let stray = mine(BlockHash::from_byte_array([0x11; 32]), 7);
    apply(&mut st, &hub, 0, vec![stray]);
    assert!(st.header_walk.walk_quiet.contains(&0));
    assert_ne!(st.header_walk.reserved, Some(0));
}

/// A full reply below the floor stores the headers that pass context. The
/// walk follows that prefix. A later header with the wrong difficulty does
/// not leave the walk behind the header that was stored.
#[test]
fn a_full_reply_prefix_does_not_leave_an_unproved_stall() {
    let (_dir, hub, mut st, gen) = opened("unproven-stored-prefix", true);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let first = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 11);
    let parent = *first.last().unwrap();
    apply(&mut st, &hub, 0, first);
    assert_eq!(st.header_walk.tip_height(), 2_000);
    assert!(st.slots[0].alive);
    let before = hub.query.store().header_count();
    let second = full_reply_with_easy_second(parent, 12);
    let kept = second[0].block_hash();
    apply(&mut st, &hub, 0, second);
    assert!(
        st.slots[0].alive,
        "wrong difficulty on a later header does not drop the peer"
    );
    assert_eq!(
        hub.query.store().header_count(),
        before + 1,
        "the store keeps the one header that passed context"
    );
    assert_eq!(
        st.header_walk.tip_hash(),
        Some(kept),
        "the stored prefix moves the walk"
    );
    assert_eq!(st.header_walk.tip_height(), 2_001);
    assert!(
        send_getheaders(&mut st, &hub).unwrap(),
        "the next header is not already stored, so the walk can ask"
    );
}

/// Core peers on `chains`, one per slot, answer every ask this node sends, and
/// the main loop looks for a rewind, until `done`.
fn serve_headers(
    st: IbdWorkState,
    hub: &ChainHub,
    rxs: &mut [mpsc::UnboundedReceiver<PeerCmd>],
    chains: &[Vec<Header>],
    done: impl Fn(&IbdWorkState) -> bool,
) -> IbdWorkState {
    let hashes: Vec<Vec<BlockHash>> = chains.iter().map(|c| chain_hashes(c)).collect();
    let shared = Mutex::new(st);
    for _ in 0..48 {
        let _ = send_getheaders(&mut shared.lock().unwrap(), hub).unwrap();
        for (peer, rx) in rxs.iter_mut().enumerate() {
            while let Ok(cmd) = rx.try_recv() {
                let mut st = shared.lock().unwrap();
                if let PeerCmd::GetHeaders { locator } = cmd {
                    let window = rbitcoin_net::codec::MAX_HEADERS_RESULTS;
                    let reply = core_reply_hashed(&chains[peer], &hashes[peer], &locator, window);
                    apply(&mut st, hub, peer, reply);
                }
                if done(&st) {
                    drop(st);
                    return shared.into_inner().unwrap();
                }
            }
        }
        rbitcoin_ibd::ibd::reorg::consider_disconnected_heavier(&shared, hub).unwrap();
        if done(&shared.lock().unwrap()) {
            break;
        }
    }
    shared.into_inner().unwrap()
}

/// The first header peer's chain has blocks confirmed and headers above them.
/// A heavier chain forks at genesis, under the confirmed tip, and its first
/// window has less work, so that window is weighed and not written. Once a
/// later window wins, the skipped headers are asked for from the fork, written,
/// and the confirmed tip rewinds to the fork. The losing peer refilling the
/// queue in between does not stop that.
#[test]
fn a_chain_that_wins_in_a_later_window_has_its_first_headers_fetched() {
    let (_dir, hub, gen) = hw_hub("challenger-refetch");
    let gen_hdr = hub.header_of(&gen).unwrap();
    let shared = Arc::new(hub);
    let mined = shared
        .mine(3, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let mut hub = Arc::into_inner(shared).expect("mine released the hub");
    set_min_work(&mut hub, [0xff; 32]);
    let confirmed: Vec<Header> = mined.iter().map(|h| hub.header_of(h).unwrap()).collect();
    let tip = *confirmed.last().unwrap();
    hub.clock.set_mock(i64::from(tip.time) + 100_000);
    let losing: Vec<Header> = std::iter::once(gen_hdr)
        .chain(confirmed)
        .chain(headers_after(tip, 2_000, 10))
        .collect();
    let refill = losing[4..].to_vec();
    let winning: Vec<Header> = std::iter::once(gen_hdr)
        .chain(headers_after(gen_hdr, 4_000, 90))
        .collect();
    let chains = [losing, winning.clone()];
    let won = |st: &IbdWorkState| st.header_walk.tip_hash() == Some(winning[4_000].block_hash());

    let (s0, rx0) = slot(0);
    let (s1, rx1) = slot(1);
    let mut rxs = [rx0, rx1];
    let st = IbdWorkState::new(vec![s0, s1], hub.tip_hash(), hub.tip_height());
    let mut st = serve_headers(st, &hub, &mut rxs, &chains, won);
    assert!(won(&st), "the second window wins");
    let asked_from = |st: &IbdWorkState, fork: BlockHash, queue: &str| {
        let AskTips {
            mut refill,
            mut walk,
        } = header_ask_locator(st, &hub);
        walk.sort_by_key(|(height, _)| std::cmp::Reverse(*height));
        refill.extend(walk.into_iter().map(|(_, hash)| hash));
        let reply = core_reply(&chains[1], &refill, 2_000);
        assert_eq!(
            reply[0].prev_blockhash, fork,
            "{queue}: asked from the fork"
        );
    };
    let after_fork = |st: &IbdWorkState, queue: &str| asked_from(st, gen, queue);
    assert!(st.ordered.is_empty());
    after_fork(&st, "empty queue");
    apply(&mut st, &hub, 0, refill);
    assert!(!st.ordered.is_empty(), "the losing peer refills the queue");
    after_fork(&st, "losing queue");
    // A queue that ends short of the next checkpoint, over one not stored.
    let queued = st.ordered.split_off(100);
    let at = checkpoint_at(&WalkTip {
        hash: Some(winning[2].block_hash()),
        height: 2,
        header: Some(winning[2]),
        ..WalkTip::default()
    });
    st.header_walk.checkpoints.insert(1, at);
    after_fork(&st, "short losing queue");
    st.header_walk.checkpoints.remove(1);
    // A checkpoint one header above the fork, and the next one past a full
    // reply. The first proves its header, not another chain sent on top of it.
    let at = checkpoint_at(&WalkTip {
        hash: Some(winning[1].block_hash()),
        height: 1,
        header: Some(winning[1]),
        ..WalkTip::default()
    });
    let next = std::mem::replace(&mut st.header_walk.checkpoints[1], at);
    assert_eq!(next.height, 2_000);
    let suffix = headers_after(winning[1], 1_999, 70);
    let mut mixed = vec![winning[1]];
    mixed.extend(&suffix);
    apply(&mut st, &hub, 0, mixed);
    let stored = |h: &Header| hub.header_of(&h.block_hash()).is_some();
    assert!(stored(&winning[1]), "the proved header is written");
    assert!(
        !stored(&suffix[0]) && !stored(&suffix[1_998]),
        "headers past the checkpoint are not"
    );
    st.header_walk.checkpoints[1] = next;
    st.ordered.extend(queued);
    // The rival's first headers are stored through a height, from an earlier
    // try: the confirmed tip's own height, then one above it.
    let queued = std::mem::take(&mut st.ordered);
    for height in [3usize, 4] {
        hub.ensure_headers_batch(&winning[1..=height]).unwrap();
        let stored = winning[height];
        let at = checkpoint_at(&WalkTip {
            hash: Some(stored.block_hash()),
            height: height as u32,
            header: Some(stored),
            ..WalkTip::default()
        });
        st.header_walk.checkpoints.insert(1, at);
        asked_from(&st, stored.block_hash(), "stored sibling");
        st.header_walk.checkpoints.remove(1);
    }
    st.ordered = queued;

    // The peer has used up its budget of headers off the download path.
    let spent = (0..OFF_PATH_HEADER_BUDGET)
        .map(|n| {
            let mut hash = [0xee; 32];
            hash[..4].copy_from_slice(&n.to_le_bytes());
            BlockHash::from_byte_array(hash)
        })
        .collect();
    st.header_walk.off_path.insert(1, spent);
    release_lane(&mut st.header_walk.walk);
    let refetched = |_: &IbdWorkState| hub.header_of(&winning[2_000].block_hash()).is_some();
    let st = serve_headers(st, &hub, &mut rxs, &chains, refetched);
    assert!(refetched(&st), "the skipped headers are written");
    assert!(
        !st.header_walk.walk_quiet.contains(&1),
        "a peer that filled in headers is still asked for more"
    );
    let st = serve_headers(st, &hub, &mut rxs, &chains, |_| hub.tip_height() == Some(0));
    assert_eq!(
        hub.tip_height(),
        Some(0),
        "the confirmed tip rewinds to the fork, walk at {}",
        st.header_walk.tip_height()
    );
    for (height, hdr) in winning.iter().enumerate().take(2_001) {
        assert!(
            hub.header_of(&hdr.block_hash()).is_some(),
            "header {height} is stored"
        );
    }
    assert!(
        st.slots.iter().any(|s| s.id == 1 && s.alive),
        "the peer that filled in the headers is kept"
    );
    assert_a_fork_at_a_checkpoint_keeps_that_checkpoint();
    // One window outweighs the walk at once, or only the second one does, or
    // one that builds on a checkpoint of the rival and not on its tip. Such a
    // window can also come while the walk still leads.
    assert_a_fork_off_the_walk_drops_its_checkpoints(2_000, &[2_002]);
    assert_a_fork_off_the_walk_drops_its_checkpoints(4_000, &[2_002, 4_002]);
    assert_a_fork_off_the_walk_drops_its_checkpoints(5_000, &[2_002, 4_002, 4_500, 6_002]);
    assert_a_fork_off_the_walk_drops_its_checkpoints(5_000, &[2_002, 4_002, 4_100, 4_500, 6_002]);
}

/// The walk is on a chain that left the confirmed one at genesis. The rival
/// forks from a confirmed block, so the walk's lower checkpoints, one of them
/// at the fork's own height, are not under it. When the rival wins they go,
/// and its headers are asked for from the fork.
fn assert_a_fork_off_the_walk_drops_its_checkpoints(walk_len: u32, windows: &[usize]) {
    let (_dir, hub, gen) = hw_hub("challenger-off-walk");
    let gen_hdr = hub.header_of(&gen).unwrap();
    let shared = Arc::new(hub);
    let mined = shared
        .mine(3, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let mut hub = Arc::into_inner(shared).expect("mine released the hub");
    // A short window is only looked at above the work floor.
    let full = walk_len.is_multiple_of(2_000);
    set_min_work(&mut hub, [if full { 0xff } else { 0 }; 32]);
    let confirmed: Vec<Header> = mined.iter().map(|h| hub.header_of(h).unwrap()).collect();
    let fork = confirmed[1];
    hub.clock.set_mock(i64::from(fork.time) + 100_000);
    let losing: Vec<Header> = std::iter::once(gen_hdr)
        .chain(headers_after(gen_hdr, walk_len, 10))
        .collect();
    let winning: Vec<Header> = std::iter::once(gen_hdr)
        .chain(confirmed[..2].iter().copied())
        .chain(headers_after(fork, 6_000, 90))
        .collect();
    let (s0, rx0) = slot(0);
    let (s1, rx1) = slot(1);
    let mut rxs = [rx0, rx1];
    let mut st = IbdWorkState::new(vec![s0, s1], hub.tip_hash(), hub.tip_height());
    ensure_origin(&mut st, &hub);
    for window in losing[1..].chunks(2_000) {
        apply(&mut st, &hub, 0, window.to_vec());
    }
    assert_eq!(st.header_walk.tip_height(), walk_len);
    for height in [2usize, 1] {
        let at = checkpoint_at(&WalkTip {
            hash: Some(losing[height].block_hash()),
            height: height as u32,
            header: Some(losing[height]),
            ..WalkTip::default()
        });
        st.header_walk.checkpoints.insert(0, at);
    }
    let on_rival = |st: &IbdWorkState| {
        let height = st.header_walk.tip_height() as usize;
        st.header_walk.tip_hash() == winning.get(height).map(Header::block_hash)
    };
    for &end in windows {
        assert!(!on_rival(&st), "the walk of {walk_len} still leads");
        // Every window starts a full one apart, whatever the last one held.
        let start = 3 + (end - 3) / 2_000 * 2_000;
        apply(&mut st, &hub, 1, winning[start..=end].to_vec());
    }
    assert!(on_rival(&st), "the rival wins over {walk_len} headers");
    for c in &st.header_walk.checkpoints {
        assert_eq!(
            c.hash,
            winning[c.height as usize].block_hash(),
            "checkpoint {} is on the rival, walk of {walk_len}",
            c.height
        );
    }
    if walk_len > 2_000 {
        use rbitcoin_ibd::ibd::events::{finish_mark, on_headers_batch};
        use rbitcoin_ibd::ibd::events::{plan_header_batch, HeaderPlan};
        // No slot above the confirmed tip names the refetched headers, and
        // another chain can hold those. The rewind is offered their top one.
        let window = winning[3..=2_002].to_vec();
        let (mark, plan) = plan_header_batch(&mut st, &hub, 1, window);
        let HeaderPlan::Store { headers, .. } = plan else {
            panic!("the refetched window is stored");
        };
        let fks = hub.ensure_headers_batch(&headers).unwrap();
        on_headers_batch(&mut st, &hub, 1, headers, &fks);
        let rewind_to = rbitcoin_ibd::ibd::reorg::rewind_candidate_hashes(&st, &hub).unwrap();
        assert_eq!(rewind_to, [winning[2_002].block_hash()]);
        finish_mark(&mut st, &hub, 1, &mark);
        assert!(!st.header_walk.walk_quiet.contains(&1), "that was progress");
        // A short queue on the confirmed tip, with work enough to keep that
        // tip, is above the fork and below what is stored of the rival.
        for (n, hdr) in headers_after(confirmed[2], 100, 40).iter().enumerate() {
            let hash = hdr.block_hash();
            st.record_height(hash, 4 + n as u32);
            st.ordered.push_back(hash);
        }
        let AskTips { mut refill, walk } = header_ask_locator(&st, &hub);
        refill.extend(walk.into_iter().map(|(_, hash)| hash));
        let reply = core_reply(&winning, &refill, 2_000);
        assert_eq!(reply[0].prev_blockhash, winning[2_002].block_hash());
        st.ordered.clear();
    }
    let chains = [losing, winning.clone()];
    let stored = |_: &IbdWorkState| hub.header_of(&winning[2_002].block_hash()).is_some();
    let st = serve_headers(st, &hub, &mut rxs, &chains, stored);
    assert!(stored(&st), "the rival's first headers are written");
}

/// The rival leaves the walk at one of its checkpoints. When it wins, that
/// checkpoint is there once and still names the peer that supplied it.
fn assert_a_fork_at_a_checkpoint_keeps_that_checkpoint() {
    let (_dir, mut hub, gen) = hw_hub("challenger-at-checkpoint");
    let gen_hdr = hub.header_of(&gen).unwrap();
    set_min_work(&mut hub, [0xff; 32]);
    hub.clock.set_mock(i64::from(gen_hdr.time) + 100_000);
    let losing: Vec<Header> = std::iter::once(gen_hdr)
        .chain(headers_after(gen_hdr, 4_000, 10))
        .collect();
    let fork = losing[2_000];
    let winning: Vec<Header> = losing[..=2_000]
        .iter()
        .copied()
        .chain(headers_after(fork, 4_000, 90))
        .collect();
    let (s0, rx0) = slot(0);
    let (s1, rx1) = slot(1);
    let first = s0.net;
    let end = winning[6_000].block_hash();
    let st = IbdWorkState::new(vec![s0, s1], hub.tip_hash(), hub.tip_height());
    let mut rxs = [rx0, rx1];
    let st = serve_headers(st, &hub, &mut rxs, &[losing, winning], |st| {
        st.header_walk.tip_hash() == Some(end)
    });
    assert_eq!(st.header_walk.tip_hash(), Some(end), "the rival wins");
    let checkpoints = &st.header_walk.checkpoints;
    let heights: Vec<u32> = checkpoints.iter().map(|c| c.height).collect();
    assert_eq!(heights, [2_000, 4_000, 6_000]);
    assert_eq!(checkpoints[0].hash, fork.block_hash());
    assert_eq!(checkpoints[0].supplied_by, Some(first));
}

#[test]
fn lookahead_at_the_soft_cap_is_a_checkpoint_and_a_refill_is_stored() {
    let (_dir, hub, mut st, gen) = opened("unproven-cap", false);
    let before = hub.query.store().header_count();
    fill_to_cap(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let full = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 3);
    let tip = full.last().unwrap().block_hash();
    apply(&mut st, &hub, 0, full);
    assert_eq!(st.header_walk.tip_hash(), Some(tip));
    assert_eq!(
        hub.query.store().header_count(),
        before,
        "a checkpoint past the confirm window is not a header row"
    );
    assert!(!st.ordered_set.contains(&tip));

    let (_dir, hub, mut st, gen) = opened("unproven-refill", false);
    let before = hub.query.store().header_count();
    assert!(st.ordered.len() < ORDERED_HEADERS_SOFT_CAP);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let full = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 4);
    let tip = full.last().unwrap().block_hash();
    apply(&mut st, &hub, 0, full);
    assert_eq!(st.header_walk.tip_hash(), Some(tip));
    assert!(hub.query.store().header_count() > before);
    assert!(st.ordered_set.contains(&tip));
}

/// Header-rate length cap rejects overlong initial walks, stored continuations,
/// and heavier forks, while still measuring from genesis for a recent confirmed tip.
#[test]
fn header_rate_cap_rejects_overlong_continuations_and_forks() {
    let full_n = rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32;

    // 1. Initial walk longer than 6 headers/sec does not extend (single peer).
    let (_dir, hub, gen) = hw_hub("unproven-len");
    let gen_hdr = hub.header_of(&gen).unwrap();
    hub.clock.set_mock((u64::from(gen_hdr.time) + 10) as i64);
    let (mut st, _rx0) = single_slot_state(gen);
    ensure_origin(&mut st, &hub);
    assert_eq!(st.header_walk.max_headers, Some(10 * HEADER_RATE_PER_SEC));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, headers_after(gen_hdr, full_n, 5));
    assert!(st.header_walk.checkpoints.is_empty());
    assert_eq!(st.header_walk.tip_hash(), Some(gen));
    assert!(st.header_walk.length_exceeded || st.header_walk.walk_quiet.contains(&0));
    assert_ne!(st.header_walk.reserved, Some(0));

    // 2. Heavier fork past the header rate does not replace a valid short tip.
    let (_dir, hub, gen) = hw_hub("unproven-len-fork");
    let gen_hdr = hub.header_of(&gen).unwrap();
    hub.clock.set_mock((u64::from(gen_hdr.time) + 10) as i64);
    let (s0, _rx0) = slot(0);
    let (s1, _rx1) = slot(1);
    let mut st = IbdWorkState::new(vec![s0, s1], Some(gen), Some(0));
    ensure_origin(&mut st, &hub);
    assert_eq!(st.header_walk.max_headers, Some(10 * HEADER_RATE_PER_SEC));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let short = headers_after(gen_hdr, 2, 1);
    let short_tip = short.last().unwrap().block_hash();
    apply(&mut st, &hub, 0, short);
    assert_eq!(st.header_walk.tip_hash(), Some(short_tip));
    apply(&mut st, &hub, 1, headers_after(gen_hdr, full_n, 2));
    assert_eq!(st.header_walk.tip_hash(), Some(short_tip));
    assert!(st.header_walk.length_exceeded);
    assert!(st.header_walk.walk_quiet.contains(&1));

    // 3. Overlong stored continuation past a cap of 60 is not written.
    let (_dir, hub, mut st, gen) = opened("unproven-store-len", false);
    st.header_walk.max_headers = Some(60);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let two = headers_after(gen, 2, 1);
    let tip = *two.last().unwrap();
    apply(&mut st, &hub, 0, two);
    assert_eq!(st.header_walk.tip_hash(), Some(tip.block_hash()));
    assert!(!st.header_walk.length_exceeded);
    let before = hub.query.store().header_count();
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, headers_after(tip, full_n, 2));
    assert_eq!(hub.query.store().header_count(), before);
    assert!(st.header_walk.length_exceeded);
    assert_ne!(st.header_walk.reserved, Some(0));
    assert_eq!(st.header_walk.tip_hash(), Some(tip.block_hash()));

    // 4. Recent confirmed tip still measures the rate cap from genesis.
    let (_dir, hub) = super::tiny_genesis_hub("unproven-recent-tip");
    let hub = Arc::new(hub);
    let op_true = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(2, op_true.clone(), vec![]).unwrap();
    let tip = hub.tip_height().unwrap();
    let tip_hash = hub.tip_hash().unwrap();
    let time = hub.tip_header().unwrap().time + 1;
    let next = rbitcoin_consensus::mine_regtest_paying(tip_hash, time, tip + 1, op_true, vec![]);
    let (peer, rx) = slot(0);
    std::mem::forget(rx);
    let mut st = IbdWorkState::new(vec![peer], Some(tip_hash), Some(tip));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let cap = st.header_walk.max_headers.expect("length cap armed");
    assert!(cap > u64::from(tip) + 1);
    apply(&mut st, &hub, 0, vec![next.header]);
    assert_eq!(st.header_walk.tip_height(), tip + 1);
    assert!(!st.header_walk.length_exceeded);
}

/// Refused clock lifecycle: behind median logs once, refuses storing headers,
/// does not count answers as misses, respects the floor for rewind depth, and
/// starts/stores/proves once the clock catches up.
#[test]
fn a_refused_clock_holds_until_catch_up() {
    let (_dir, mut hub) = super::tiny_genesis_hub("unproven-clock-journey");
    hub.milestone = floor_milestone(1_000_000);
    let gen = hub.tip_hash().unwrap();
    let gen_hdr = hub.header_of(&gen).unwrap();
    let behind = u64::from(gen_hdr.time).saturating_sub(WALK_CLOCK_SKEW + 1);
    hub.clock.set_mock(behind as i64);
    let (s0, rx0) = slot(0);
    std::mem::forget(rx0);
    let mut st = IbdWorkState::new(vec![s0], Some(gen), Some(0));

    // Refusal is logged once; headers are neither stored nor counted as misses.
    rbitcoin_log::capture_logs(true);
    ensure_origin(&mut st, &hub);
    ensure_origin(&mut st, &hub);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(st.header_walk.origin && st.header_walk.clock_refused);
    assert_eq!(
        logs.iter()
            .filter(|(_, line)| line.contains("ibd: header walk refused"))
            .count(),
        1
    );
    assert_eq!(unproven_confirm_limit(&st), Some(UNPROVEN_LEAD_BLOCKS));
    assert_eq!(rewind_depth_cap(&st, &hub), UNPROVEN_LEAD_BLOCKS);

    note_lane(&mut st, 0);
    let before = hub.query.store().header_count();
    apply(&mut st, &hub, 0, headers_after(gen_hdr, 5, 1));
    assert_eq!(hub.query.store().header_count(), before);
    assert!(st.header_walk.clock_refused);
    assert!(!st.header_walk.header_misses.contains_key(&0));
    assert!(st.header_walk.walk.peer.is_none());
    assert!(!st.header_walk.walk_quiet.contains(&0));

    // When the confirmed tip already meets the floor, a refused clock does not
    // widen rewind; once the clock catches up, the tip is proved immediately.
    hub.milestone = milestone(1_000_000, BlockHash::from_byte_array([0xab; 32]), [0; 32]);
    assert!(!st.header_walk.proven);
    assert_eq!(
        rewind_depth_cap(&st, &hub),
        rbitcoin_ibd::ibd::reorg::REWIND_MAX_DEPTH
    );

    hub.milestone.height = 0;
    hub.clock
        .set_mock(u64::from(gen_hdr.time).saturating_add(1) as i64);
    ensure_origin(&mut st, &hub);
    assert!(st.header_walk.origin && !st.header_walk.clock_refused);
    assert!(st.header_walk.proven);
    assert_eq!(unproven_confirm_limit(&st), None);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, headers_after(gen_hdr, 5, 1));
    assert!(hub.query.store().header_count() > before);
}

/// Checkpoints cannot be witnessed by the peer that supplied them or by an
/// unasked batch; a solicited second peer records the witness, and once the
/// walk is proved, further witness calls leave `witness_height` unset and
/// confirm uncapped.
#[test]
fn witness_rejects_supplier_unasked_and_proved_walk() {
    let (_dir, hub, mut st, gen) = opened("unproven-self-witness", true);
    let (s2, rx2) = slot(2);
    std::mem::forget(rx2);
    st.slots.push(s2);
    fill_to_cap(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let full = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 8);
    let end = *full.last().unwrap();
    apply(&mut st, &hub, 0, full.clone());
    assert_eq!(st.header_walk.reserved, Some(0));
    assert!(st.header_walk.witness_height.is_none());
    apply(&mut st, &hub, 0, headers_after(end, 1, 9));
    assert_ne!(st.header_walk.reserved, Some(0));
    note_lane(&mut st, 0);
    apply(&mut st, &hub, 0, full.clone());
    assert!(st.header_walk.witness_height.is_none());
    apply(&mut st, &hub, 1, full.clone());
    assert!(st.header_walk.witness_height.is_none());
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(st.header_walk.walk.peer, Some(2));
    apply(&mut st, &hub, 2, full.clone());
    let matched = st.header_walk.checkpoints.last().unwrap().height;
    assert_eq!(st.header_walk.witness_height, Some(matched));

    // Once proved, witness updates are ignored and confirm stays uncapped.
    st.header_walk.proven = true;
    st.header_walk.witness_height = None;
    note_header_witness(&mut st, &hub, 2, HeaderAsk::InWindow, &full, true);
    assert!(st.header_walk.witness_height.is_none());
    assert_eq!(unproven_confirm_limit(&st), None);
}

/// Two full batches from peer 0, and peer 2 free to replay the second one.
fn two_batches(
    label: &str,
) -> (
    rbitcoin_query::testutil::TempDir,
    ChainHub,
    IbdWorkState,
    mpsc::UnboundedReceiver<PeerCmd>,
    Vec<Header>,
    BlockHash,
) {
    let (_dir, mut hub) = super::tiny_genesis_hub(label);
    hub.milestone = floor_milestone(1_000_000);
    let gen = hub.header_of(&hub.tip_hash().unwrap()).unwrap();
    let (s0, rx0) = slot(0);
    let (s2, rx2) = slot(2);
    std::mem::forget(rx0);
    let mut st = IbdWorkState::new(vec![s0, s2], Some(gen.block_hash()), Some(0));
    ensure_origin(&mut st, &hub);
    fill_to_cap(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let first = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 8);
    let end = *first.last().unwrap();
    apply(&mut st, &hub, 0, first);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let second = headers_after(end, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 9);
    apply(&mut st, &hub, 0, second.clone());
    let tip = second.last().unwrap().block_hash();
    assert_eq!(st.header_walk.tip_hash(), Some(tip));
    assert!(st.header_walk.witness_height.is_none());
    assert!(st.header_walk.checkpoints.len() >= 2);
    (_dir, hub, st, rx2, second, end.block_hash())
}

fn three_quarters() -> u32 {
    UNPROVEN_LEAD_BLOCKS / 4 * 3
}

#[test]
fn witness_ask_threshold_busy_gap_and_byte_cap() {
    // 1. Waits until 3/4 of the lead, defers while walk ask is in flight, sends locator once free.
    let (_dir, hub, mut st, mut rx2, _second, locator) = two_batches("unproven-witness-ask");
    let tip = st.header_walk.tip_hash();
    queue_witness_extension(&mut st, three_quarters() - 1, false);
    assert!(st.header_walk.witness_lead.owed.is_none());
    queue_witness_extension(&mut st, three_quarters(), false);
    assert_eq!(st.header_walk.witness_lead.owed, Some(2));
    note_lane(&mut st, 0);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(rx2.try_recv().is_err());
    assert_eq!(st.header_walk.witness_lead.owed, Some(2));
    st.header_walk.walk.peer = None;
    st.header_walk.walk.at = None;
    assert!(send_getheaders(&mut st, &hub).unwrap());
    match rx2.try_recv().expect("the free peer is asked") {
        PeerCmd::GetHeaders { locator: asked } => assert_eq!(asked, vec![locator]),
        _ => panic!("witness ask was not getheaders"),
    }
    assert_eq!(st.header_walk.tip_hash(), tip);
    assert_eq!(st.header_walk.reserved, Some(0));
    assert_eq!(st.header_walk.witness_lead.open, Some(2));

    // 2. Busy witness peer is asked once its probe ends.
    let (_dir, hub, mut st, mut rx2, _second, locator) = two_batches("unproven-witness-busy");
    st.header_walk.probe_open = Some(2);
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(st.header_walk.witness_lead.owed.is_none());
    st.header_walk.probe_open = None;
    queue_witness_extension(&mut st, three_quarters(), false);
    assert_eq!(st.header_walk.witness_lead.owed, Some(2));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    match rx2.try_recv().expect("peer asked after probe") {
        PeerCmd::GetHeaders { locator: asked } => assert_eq!(asked, vec![locator]),
        _ => panic!("witness ask was not getheaders"),
    }
    assert_eq!(st.header_walk.witness_lead.open, Some(2));
    assert_eq!(st.header_walk.reserved, Some(0));
}

#[test]
fn witness_ask_gap_and_byte_cap_gates() {
    // 1. Short checkpoint gap is not a witness ask until a full 2,000-header gap exists.
    let (_dir, _hub, mut st, _rx2, _second, _locator) = two_batches("unproven-witness-gap");
    for (i, checkpoint) in st.header_walk.checkpoints.iter_mut().enumerate() {
        checkpoint.height = 50 + i as u32;
    }
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(st.header_walk.witness_lead.owed.is_none());
    let prev = st.header_walk.checkpoints.len() - 2;
    let prev_h = st.header_walk.checkpoints[prev].height;
    st.header_walk.checkpoints.last_mut().unwrap().height =
        prev_h + rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32;
    queue_witness_extension(&mut st, three_quarters(), false);
    assert_eq!(st.header_walk.witness_lead.owed, Some(2));

    // 4. Byte cap asks before 3/4 of the lead, but not when tip is still on the match.
    let (_dir, _hub, mut st, _rx2, _second, locator) = two_batches("unproven-witness-bytes");
    let below = three_quarters() - 1;
    queue_witness_extension(&mut st, below, false);
    assert!(st.header_walk.witness_lead.owed.is_none());
    queue_witness_extension(&mut st, below, true);
    assert_eq!(st.header_walk.witness_lead.owed, Some(2));
    assert_eq!(st.header_walk.witness_lead.locator, locator);
    st.header_walk.witness_lead = WitnessLead::default();
    queue_witness_extension(&mut st, 0, true);
    assert!(st.header_walk.witness_lead.owed.is_none());
}

#[test]
fn witness_reply_matching_moving_and_retry_on_new_match() {
    // 1. Matching reply extends the lead by one window and clears owed at old 3/4.
    let (_dir, hub, mut st, mut rx2, second, _locator) = two_batches("unproven-witness-match");
    let tip = st.header_walk.tip_hash();
    let target = st.header_walk.checkpoints.last().unwrap().height;
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = rx2.try_recv();
    apply(&mut st, &hub, 2, second);
    assert_eq!(st.header_walk.witness_height, Some(target));
    assert_eq!(
        unproven_confirm_limit(&st),
        Some(target + UNPROVEN_LEAD_BLOCKS)
    );
    assert_eq!(st.header_walk.tip_hash(), tip);
    assert!(st.header_walk.challenger.is_none());
    let peer = st.slots.iter().find(|s| s.id == 2).unwrap();
    assert!(!peer.chain.probed() && !peer.chain.probe_from_tip());
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(st.header_walk.witness_lead.owed.is_none());

    // 2. Open witness reply still counts after witness_height advances mid-flight.
    let (_dir, hub, mut st, mut rx2, second, locator) = two_batches("unproven-witness-match-moves");
    let tip = st.header_walk.tip_hash();
    let target = st.header_walk.checkpoints.last().unwrap().height;
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = rx2.try_recv();
    assert_eq!(st.header_walk.witness_lead.open, Some(2));
    st.header_walk.witness_height = Some(1);
    queue_witness_extension(&mut st, three_quarters(), false);
    assert_eq!(st.header_walk.witness_lead.matched, Some(1));
    assert_eq!(st.header_walk.witness_lead.open, Some(2));
    assert_eq!(st.header_walk.witness_lead.locator, locator);
    assert_eq!(st.header_walk.witness_lead.target, target);
    apply(&mut st, &hub, 2, second);
    assert_eq!(st.header_walk.witness_height, Some(target));
    assert_eq!(st.header_walk.tip_hash(), tip);
    assert!(st.header_walk.challenger.is_none());
    assert!(st.header_walk.witness_lead.open.is_none());

    // 3. New match retries a peer that missed the old match.
    let (_dir, _hub, mut st, _rx2, _second, locator) = two_batches("unproven-witness-retry-match");
    queue_witness_extension(&mut st, three_quarters(), false);
    st.header_walk.witness_lead.owed = None;
    st.header_walk.witness_lead.tried.insert(2);
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(st.header_walk.witness_lead.owed.is_none());
    assert!(st.header_walk.witness_lead.tried.contains(&2));
    st.header_walk.witness_height = Some(1);
    queue_witness_extension(&mut st, 1 + three_quarters(), false);
    assert_eq!(st.header_walk.witness_lead.owed, Some(2));
    assert_eq!(st.header_walk.witness_lead.locator, locator);
    assert!(!st.header_walk.witness_lead.tried.contains(&2));
}

#[test]
fn witness_divergent_and_wrong_checkpoint_replies_do_not_move_lead() {
    // 1. Divergent witness reply stays off the walk.
    let (_dir, hub, mut st, mut rx2, _second, locator_parent) =
        two_batches("unproven-witness-diverge");
    let tip = st.header_walk.tip_hash();
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = rx2.try_recv();
    let parent = st
        .header_walk
        .checkpoints
        .iter()
        .find(|c| c.hash == locator_parent)
        .and_then(|c| c.header)
        .expect("the locator checkpoint keeps its header");
    let other = headers_after(parent, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 90);
    apply(&mut st, &hub, 2, other);
    assert!(st.header_walk.witness_height.is_none());
    assert_eq!(st.header_walk.tip_hash(), tip);
    assert!(st.header_walk.challenger.is_none());
    assert_eq!(st.header_walk.reserved, Some(0));

    // 2. Reply from an earlier checkpoint does not move the lead and marks peer tried.
    let (_dir, hub, mut st, mut rx2, _second, _locator) = two_batches("unproven-witness-other");
    let tip = st.header_walk.tip_hash();
    let gen = hub.header_of(&hub.tip_hash().unwrap()).unwrap();
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = rx2.try_recv();
    let earlier = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 8);
    apply(&mut st, &hub, 2, earlier);
    assert!(st.header_walk.witness_height.is_none());
    assert_eq!(st.header_walk.tip_hash(), tip);
    assert!(st.header_walk.witness_lead.tried.contains(&2));
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(st.header_walk.witness_lead.owed.is_none());
}

/// The stored queue has no checkpoint under the cap. The next one the walk
/// adds is above it. The ask uses the header 2,000 below that checkpoint
/// when that height is still inside the lead.
#[test]
fn a_restart_above_the_cap_asks_for_the_header_inside_the_lead() {
    let (_dir, _hub, mut st, _rx2, _second, _locator) = two_batches("unproven-witness-restart");
    let full = rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32;
    let cap = UNPROVEN_LEAD_BLOCKS;
    let target = cap + 1_500;
    let locator_height = target - full;
    assert!(locator_height <= cap);
    let locator_hash = st.header_walk.tip_hash().expect("the walk has a tip");
    let checkpoint_hash = st.header_walk.checkpoints.last().unwrap().hash;
    let supplier = st.header_walk.checkpoints.last().unwrap().supplied_by;
    st.header_walk.checkpoints.clear();
    st.header_walk.checkpoints.push(Checkpoint {
        hash: checkpoint_hash,
        height: target,
        height_wide: u64::from(target),
        work: st.header_walk.tip_work(),
        header: None,
        times: Vec::new(),
        diff: DiffSnap::default(),
        supplied_by: supplier,
    });
    st.header_walk.tip.height = target;
    st.header_walk.tip.hash = Some(checkpoint_hash);
    for slot in &mut st.slots {
        slot.peer_height = u32::MAX;
    }
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(
        st.header_walk.witness_lead.owed.is_none(),
        "a locator the reply cannot resolve is not an ask"
    );
    st.record_height(locator_hash, locator_height);
    queue_witness_extension(&mut st, three_quarters(), false);
    assert_eq!(st.header_walk.witness_lead.owed, Some(2));
    assert_eq!(st.header_walk.witness_lead.target, target);
    assert_eq!(st.header_walk.witness_lead.locator, locator_hash);

    st.hash_height.remove(&locator_hash);
    st.header_walk.witness_lead = WitnessLead::default();
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(
        st.header_walk.witness_lead.owed.is_none(),
        "height_to_hash alone is not a height the reply can read"
    );

    st.header_walk.tip.height = locator_height;
    st.header_walk.tip.hash = Some(locator_hash);
    queue_witness_extension(&mut st, three_quarters(), false);
    assert_eq!(st.header_walk.witness_lead.locator, locator_hash);
    assert_eq!(st.header_walk.witness_lead.owed, Some(2));

    st.header_walk.witness_lead = WitnessLead::default();
    let above = cap + full + 10;
    st.header_walk.checkpoints[0].height = above;
    st.header_walk.checkpoints[0].height_wide = u64::from(above);
    st.header_walk.tip.height = above - full;
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(
        st.header_walk.witness_lead.owed.is_none(),
        "a locator above the cap is not a window"
    );
}

/// A restart seeds the stored headers with no checkpoint. The reply that
/// starts at one of those headers and passes through the checkpoint above
/// the cap moves the witness.
#[test]
fn a_restart_reply_from_the_stored_header_extends_the_lead() {
    let (_dir, mut hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("unproven-witness-restart-reply");
    hub.ensure_genesis().unwrap();
    hub.milestone = floor_milestone(1_000_000);
    let gen = hub.tip_hash().unwrap();
    let gen_hdr = hub.header_of(&gen).unwrap();
    let stored = headers_after(gen_hdr, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 4);
    hub.ensure_headers_batch(&stored).unwrap();
    let (s0, rx0) = slot(0);
    let (s2, mut rx2) = slot(2);
    std::mem::forget(rx0);
    let mut st = IbdWorkState::new(vec![s0, s2], Some(gen), Some(0));
    rbitcoin_ibd::ibd::path::seed_work_path_from_store(&mut st, &hub);
    ensure_origin(&mut st, &hub);
    assert!(st.header_walk.checkpoints.is_empty());
    assert_eq!(st.header_walk.base_height, 0);
    let locator_header = *stored.last().unwrap();
    let locator_hash = locator_header.block_hash();
    let reply = headers_after(
        locator_header,
        rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32,
        5,
    );
    let full = rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32;
    let cap = UNPROVEN_LEAD_BLOCKS;
    let locator_height = cap - 500;
    let target = locator_height + full;
    assert!(target > cap);
    let supplier = st.slots.iter().find(|s| s.id == 0).unwrap().net;
    let checkpoint_hash = reply.last().unwrap().block_hash();
    st.header_walk.checkpoints.push(Checkpoint {
        hash: checkpoint_hash,
        height: target,
        height_wide: u64::from(target),
        work: st.header_walk.tip_work(),
        header: Some(*reply.last().unwrap()),
        times: Vec::new(),
        diff: DiffSnap::default(),
        supplied_by: Some(supplier),
    });
    st.header_walk.tip.height = target;
    st.header_walk.tip.hash = Some(checkpoint_hash);
    st.record_height(locator_hash, locator_height);
    for slot in &mut st.slots {
        slot.peer_height = u32::MAX;
    }
    let tip = st.header_walk.tip_hash();
    let reserved = st.header_walk.reserved;
    queue_witness_extension(&mut st, three_quarters(), false);
    assert_eq!(st.header_walk.witness_lead.owed, Some(2));
    assert_eq!(st.header_walk.witness_lead.locator, locator_hash);
    assert_eq!(st.header_walk.witness_lead.target, target);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    match rx2.try_recv().expect("the second peer is asked") {
        PeerCmd::GetHeaders { locator: asked } => assert_eq!(asked, vec![locator_hash]),
        _ => panic!("witness ask was not getheaders"),
    }
    apply(&mut st, &hub, 2, reply);
    assert_eq!(st.header_walk.witness_height, Some(target));
    assert_eq!(
        unproven_confirm_limit(&st),
        Some(target + UNPROVEN_LEAD_BLOCKS)
    );
    assert_eq!(st.header_walk.tip_hash(), tip);
    assert_eq!(st.header_walk.reserved, reserved);
    let peer = st.slots.iter().find(|s| s.id == 2).unwrap();
    assert!(!peer.chain.probed());
    assert!(!peer.chain.probe_from_tip());
}

#[test]
fn witness_failure_expiry_disconnect_and_refused_send() {
    // 1. Expired witness ask marks peer tried and keeps reserved walker.
    let (_dir, hub, mut st, mut rx2, _second, _locator) = two_batches("unproven-witness-expire");
    let tip = st.header_walk.tip_hash();
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = rx2.try_recv();
    assert_eq!(st.header_walk.witness_lead.open, Some(2));
    st.header_walk.walk.at = Instant::now().checked_sub(LOOKAHEAD_ASK + Duration::from_secs(1));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(st.header_walk.witness_lead.open.is_none());
    assert!(st.header_walk.witness_lead.tried.contains(&2));
    assert_eq!(st.header_walk.reserved, Some(0));
    assert_eq!(st.header_walk.tip_hash(), tip);
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(st.header_walk.witness_lead.owed.is_none());

    // 2. Disconnected witness peer (whether owed or open) is not retried this lead.
    let (_dir, hub, mut st, mut rx2, _second, _locator) = two_batches("unproven-witness-forget");
    queue_witness_extension(&mut st, three_quarters(), false);
    forget_walk_peer(&mut st, 2);
    assert!(st.header_walk.witness_lead.owed.is_none());
    assert!(st.header_walk.witness_lead.tried.contains(&2));
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(st.header_walk.witness_lead.owed.is_none());

    st.header_walk.witness_lead = WitnessLead::default();
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let _ = rx2.try_recv();
    assert_eq!(st.header_walk.witness_lead.open, Some(2));
    forget_walk_peer(&mut st, 2);
    assert!(st.header_walk.witness_lead.open.is_none());
    assert!(st.header_walk.witness_lead.tried.contains(&2));
    assert_eq!(st.header_walk.reserved, Some(0));

    // 3. Refused witness send (closed channel) is not retried this lead.
    let (_dir, hub, mut st, rx2, _second, _locator) = two_batches("unproven-witness-refused");
    let tip = st.header_walk.tip_hash();
    queue_witness_extension(&mut st, three_quarters(), false);
    drop(rx2);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert!(st.header_walk.witness_lead.open.is_none());
    assert!(st.header_walk.witness_lead.owed.is_none());
    assert!(st.header_walk.witness_lead.tried.contains(&2));
    assert_eq!(st.header_walk.reserved, Some(0));
    assert_eq!(st.header_walk.tip_hash(), tip);
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(st.header_walk.witness_lead.owed.is_none());
}

#[test]
fn a_spent_byte_lead_is_published_before_the_height_cap() {
    use rbitcoin_ibd::ibd::progress::{StatusBoard, UnprovenHoldWhy};
    use rbitcoin_ibd::ibd::publish_status_snap;

    let (_dir, hub, mut st, _gen) = opened("unproven-byte-status", true);
    let hub = Arc::new(hub);
    let op_true = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(3, op_true, vec![]).unwrap();
    st.header_walk.tip.height = 10;
    let board = StatusBoard::new();
    publish_status_snap(&st, &hub, &board, false);
    assert!(board.snap.lock().unwrap().confirm_hold.is_none());
    publish_status_snap(&st, &hub, &board, true);
    let hold = board
        .snap
        .lock()
        .unwrap()
        .confirm_hold
        .expect("a spent byte lead is a hold");
    assert!(hold.bytes);
    assert_eq!(hold.matched, 0);
    assert!(hold.cap > 3);
    assert!(matches!(hold.why, UnprovenHoldWhy::Work(_)));
    st.header_walk.clock_refused = true;
    publish_status_snap(&st, &hub, &board, true);
    let clock = board.snap.lock().unwrap().confirm_hold.expect("clock");
    assert_eq!(clock.why, UnprovenHoldWhy::Clock);
}

#[test]
fn a_new_header_chain_drops_the_old_match() {
    let (_dir, hub, mut st, gen) = opened("unproven-fork-witness", true);
    let (s2, rx2) = slot(2);
    std::mem::forget(rx2);
    st.slots.push(s2);
    fill_to_cap(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let chain_a = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 8);
    apply(&mut st, &hub, 0, chain_a.clone());
    note_lane(&mut st, 2);
    apply(&mut st, &hub, 2, chain_a);
    let matched = st
        .header_walk
        .witness_height
        .expect("a different peer matched chain A");
    st.header_walk.lead_class_a.insert(0, 5);
    st.header_walk.lead_class_a.insert(matched + 1, 9);

    let chain_b = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 80);
    apply(&mut st, &hub, 1, chain_b.clone());
    assert!(
        st.header_walk.challenger.is_some(),
        "the same amount of work stays a challenger"
    );
    let more = headers_after(
        *chain_b.last().unwrap(),
        rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32,
        81,
    );
    apply(&mut st, &hub, 1, more);
    assert_eq!(st.header_walk.tip_height(), matched.saturating_mul(2));
    assert!(
        st.header_walk.witness_height.is_none(),
        "chain B has not been matched"
    );
    assert_eq!(
        unproven_confirm_limit(&st),
        Some(UNPROVEN_LEAD_BLOCKS),
        "the confirm cap is the confirmed tip plus the lead"
    );
    assert!(
        !st.header_walk.lead_class_a.contains_key(&0),
        "bytes at the matched height are not the lead"
    );
    assert_eq!(st.header_walk.lead_class_a.get(&(matched + 1)), Some(&9));
}

#[test]
fn confirm_follows_the_matched_height_plus_the_lead() {
    use rbitcoin_ibd::ibd::body::BodyPresence;
    use rbitcoin_ibd::ibd::confirm::{offer_confirm_ready, ConfirmFeed};
    use std::collections::HashMap;

    let (_dir, hub, mut st, gen) = opened("unproven-lead", true);
    fill_to_cap(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let full = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 8);
    let tip = full.last().unwrap().block_hash();
    apply(&mut st, &hub, 0, full.clone());
    assert!(!st.header_walk.proven);
    assert_eq!(st.header_walk.tip_hash(), Some(tip));
    assert_eq!(
        unproven_confirm_limit(&st),
        Some(UNPROVEN_LEAD_BLOCKS),
        "with no witness the lead is the whole unproven tip from the adoption height"
    );
    assert!(st.header_walk.witness_height.is_none());

    let mut body = BodyPresence::new();
    let child = mine(hub.tip_hash().unwrap(), 9);
    hub.ensure_header(&child).unwrap();
    let mut h2h = HashMap::new();
    h2h.insert(1u32, child.block_hash());
    let mut prev = HashMap::new();
    prev.insert(child.block_hash(), hub.tip_hash().unwrap());
    hub.query.set_lookup_taken_hi(Some(1));
    let mut max_ready = 0u32;
    let shared = AtomicU32::new(0);
    let moving = ConfirmFeed::new();
    moving.set_unproven_bounds(unproven_confirm_limit(&st), 0, None);
    let noted = offer_confirm_ready(
        &moving,
        &h2h,
        &prev,
        &mut body,
        &hub,
        &mut max_ready,
        &shared,
    );
    assert_eq!(
        noted, 1,
        "the tip still moves while work is below the floor"
    );

    // No second peer has matched yet. A full gibibyte above the adoption
    // height fills the byte lead. The height cap stays the lead.
    note_unproven_class_a(&mut st, 1, UNPROVEN_LEAD_BYTES);
    let exhausted = unproven_offer_bounds(&st);
    assert_eq!(exhausted.bytes_left, Some(0));
    assert_eq!(
        exhausted.height_limit,
        Some(
            st.header_walk
                .base_height
                .saturating_add(UNPROVEN_LEAD_BLOCKS)
        ),
        "a full gibibyte does not freeze confirm at the confirmed tip"
    );
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(
        exhausted.height_limit,
        exhausted.lead_from,
        exhausted.bytes_left,
    );

    note_lane(&mut st, 1);
    apply(&mut st, &hub, 1, full);
    let matched = st.header_walk.witness_height.unwrap();
    assert!(matched > hub.tip_height().unwrap_or(0));
    let restored = unproven_offer_bounds(&st);
    assert_eq!(
        restored.height_limit,
        Some(matched + UNPROVEN_LEAD_BLOCKS),
        "a later match through M still opens M plus the lead"
    );
    assert_eq!(
        restored.bytes_left,
        Some(UNPROVEN_LEAD_BYTES),
        "class A at or below the new match is not the lead"
    );
    feed.set_unproven_bounds(
        restored.height_limit,
        restored.lead_from,
        restored.bytes_left,
    );
    assert_eq!(
        feed.inner.lock().unwrap().lead_bytes_left,
        Some(UNPROVEN_LEAD_BYTES),
        "a higher match restores the byte remainder"
    );
    let noted = offer_confirm_ready(&feed, &h2h, &prev, &mut body, &hub, &mut max_ready, &shared);
    assert_eq!(
        noted, 1,
        "height 1 is on the matched chain and is still offered"
    );

    st.header_walk.proven = true;
    assert_eq!(unproven_confirm_limit(&st), None);
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(unproven_confirm_limit(&st), 0, None);
    let noted = offer_confirm_ready(&feed, &h2h, &prev, &mut body, &hub, &mut max_ready, &shared);
    assert_eq!(noted, 1, "the lead lifts once the walk is proved");
    assert_eq!(rbitcoin_ibd::ibd::reorg::REWIND_MAX_DEPTH, 1_024);
    assert_eq!(UNPROVEN_LEAD_BLOCKS, 65_536);
    assert_eq!(UNPROVEN_LEAD_BYTES, 1024 * 1024 * 1024);
}

#[test]
fn class_a_lead_height_stale_accept_and_promoted_fork_charge() {
    use rbitcoin_ibd::ibd::confirm::{ConfirmEvent, ConfirmFeed};
    use std::time::Instant;

    let drain_accepts = |st: &mut IbdWorkState,
                         hub: &ChainHub,
                         events: Vec<ConfirmEvent>,
                         feed: Option<&ConfirmFeed>| {
        let (tx, rx) = std::sync::mpsc::channel();
        for ev in events {
            tx.send(ev).unwrap();
        }
        drop(tx);
        let _ = take_confirm_events(
            st,
            hub,
            &rx,
            &AtomicU32::new(0),
            &AtomicU32::new(0),
            &mut Instant::now(),
            feed,
        );
    };

    // 1. Only blocks above matched height spend the lead; stale accept under Plan does not.
    let (_dir, hub, mut st, gen) = opened("unproven-byte-height", true);
    let hub = Arc::new(hub);
    let gen_hash = gen.block_hash();
    assert!(!st.header_walk.proven);
    st.header_walk.witness_height = Some(10);
    let above = mine(hub.tip_hash().unwrap(), 4);
    let at_match = mine(hub.tip_hash().unwrap(), 5);
    st.record_height(at_match.block_hash(), 10);
    st.record_height(above.block_hash(), 11);
    drain_accepts(
        &mut st,
        &hub,
        vec![
            ConfirmEvent::Accepted {
                hash: at_match.block_hash(),
                height: 10,
                wire_bytes: 40,
            },
            ConfirmEvent::Accepted {
                hash: above.block_hash(),
                height: 11,
                wire_bytes: 60,
            },
        ],
        None,
    );
    assert_eq!(
        unproven_offer_bounds(&st).bytes_left,
        Some(UNPROVEN_LEAD_BYTES - 60)
    );

    let mut st_stale = fresh_walk_state(&hub, hub.tip_hash().unwrap());
    st_stale.header_walk.proven = false;
    st_stale.header_walk.witness_height = Some(10);
    st_stale.confirm_quiesce = rbitcoin_ibd::ibd::state::ConfirmQuiesce::Plan;
    drain_accepts(
        &mut st_stale,
        &hub,
        vec![ConfirmEvent::Accepted {
            hash: above.block_hash(),
            height: 11,
            wire_bytes: 60,
        }],
        None,
    );
    assert!(st_stale.header_walk.lead_class_a.is_empty());

    // 2. Promoted fork drops hash_height, yet still charges a confirmed block and skips refund on clear.
    let mut st_p = fresh_walk_state(&hub, gen_hash);
    st_p.header_walk.proven = false;
    hub.mine(11, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let tip = hub.tip_height().unwrap();
    let hash = hub.tip_hash().unwrap();
    assert!(tip > 10);
    st_p.header_walk.witness_height = Some(10);
    assert!(!st_p.hash_height.contains_key(&hash));
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(
        Some(tip + UNPROVEN_LEAD_BLOCKS),
        10,
        Some(UNPROVEN_LEAD_BYTES),
    );
    {
        let mut g = feed.inner.lock().unwrap();
        g.lead_bytes_left = Some(UNPROVEN_LEAD_BYTES - 144);
        g.lead_reserved.insert(tip, 144);
    }
    drain_accepts(
        &mut st_p,
        &hub,
        vec![ConfirmEvent::Accepted {
            hash,
            height: tip,
            wire_bytes: 144,
        }],
        Some(&feed),
    );
    feed.clear(tip);
    assert_eq!(st_p.header_walk.lead_class_a.get(&tip), Some(&144));
    assert_eq!(
        feed.inner.lock().unwrap().lead_bytes_left,
        Some(UNPROVEN_LEAD_BYTES - 144)
    );
}

/// Confirm-feed lead accounting across header rewinds, confirmed rewinds,
/// bounds refreshes, witness advances, and dropped stale plans.
#[test]
fn confirm_feed_lead_refresh_rewind_and_dropped_stale_plan() {
    use rbitcoin_ibd::ibd::confirm::{take_unproven_lead, ConfirmFeed};
    use rbitcoin_ibd::ibd::state::ConfirmQuiesce;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Instant;

    let drain_empty = |st: &mut IbdWorkState, hub: &ChainHub, feed: &ConfirmFeed| {
        let (tx, rx) = std::sync::mpsc::channel();
        drop(tx);
        let _ = take_confirm_events(
            st,
            hub,
            &rx,
            &AtomicU32::new(0),
            &AtomicU32::new(0),
            &mut Instant::now(),
            Some(feed),
        );
    };

    let (_dir, hub, mut st, gen) = opened("unproven-feed-rewind-lead", true);

    // 1. Header rewind drops plan and bumps epoch, keeping reservations above confirmed tip.
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(10_000), 0, Some(100));
    assert_eq!(take_unproven_lead(&feed, Some(&[40]), vec![5]), vec![5]);
    feed.note(5, mine(gen.block_hash(), 9).block_hash());
    let epoch = feed.epoch.load(Ordering::Acquire);
    rewind_to(&mut st, &hub, 0, None);
    drain_empty(&mut st, &hub, &feed);
    {
        let g = feed.inner.lock().unwrap();
        assert!(
            g.lead_reserved.contains_key(&5) && g.lead_bytes_left == Some(60) && g.ready.is_empty()
        );
    }
    assert!(feed.epoch.load(Ordering::Acquire) > epoch);

    // 2. Confirmed rewind refunds reservations above new tip and clears quiesce.
    let mut st2 = fresh_walk_state(&hub, gen.block_hash());
    st2.header_walk.proven = false;
    let feed2 = ConfirmFeed::new();
    feed2.set_unproven_bounds(Some(10_000), 0, Some(100));
    assert_eq!(take_unproven_lead(&feed2, Some(&[40]), vec![5]), vec![5]);
    feed2.note(5, mine(gen.block_hash(), 10).block_hash());
    st2.quiesce_refund();
    drain_empty(&mut st2, &hub, &feed2);
    {
        let g = feed2.inner.lock().unwrap();
        assert!(g.lead_reserved.is_empty() && g.lead_bytes_left == Some(100) && g.ready.is_empty());
    }
    assert_eq!(st2.confirm_quiesce, ConfirmQuiesce::Live);

    // 3. Refreshing same allowance does not double-spend; higher match restores lead while keeping reservations.
    let mut st3 = fresh_walk_state(&hub, gen.block_hash());
    st3.header_walk.proven = false;
    let feed3 = ConfirmFeed::new();
    let bounds = unproven_offer_bounds(&st3);
    feed3.set_unproven_bounds(Some(10_000), bounds.lead_from, Some(100));
    assert_eq!(
        take_unproven_lead(&feed3, Some(&[100, 100]), vec![1, 2]),
        vec![1]
    );
    feed3.set_unproven_bounds(Some(10_000), bounds.lead_from, Some(100));
    assert_eq!(
        take_unproven_lead(&feed3, Some(&[100, 100]), vec![1, 2]),
        vec![1]
    );
    assert_eq!(feed3.inner.lock().unwrap().lead_bytes_left, Some(0));

    let feed4 = ConfirmFeed::new();
    feed4.set_unproven_bounds(Some(10_000), 0, Some(200));
    let wires = [100, 100, 100];
    assert_eq!(
        take_unproven_lead(&feed4, Some(&wires), vec![1, 2, 3]),
        vec![1, 2]
    );
    feed4.set_unproven_bounds(Some(10_000), 1, Some(1_000));
    assert_eq!(feed4.inner.lock().unwrap().lead_bytes_left, Some(900));
    assert_eq!(
        take_unproven_lead(&feed4, Some(&wires), vec![1, 2, 3]),
        vec![1, 2, 3]
    );
    assert_eq!(feed4.inner.lock().unwrap().lead_bytes_left, Some(800));

    // 4. Dropped stale plan returns its bytes while a live finished write keeps its reservation.
    let mut st5 = fresh_walk_state(&hub, gen.block_hash());
    st5.header_walk.proven = false;
    let feed5 = ConfirmFeed::new();
    feed5.set_unproven_bounds(Some(10_000), 0, Some(80));
    assert_eq!(
        take_unproven_lead(&feed5, Some(&[40, 40]), vec![5, 6]),
        vec![5, 6]
    );
    {
        let mut g = feed5.inner.lock().unwrap();
        g.inflight.extend([5, 6]);
        g.claimed_epoch
            .extend([(5, feed5.epoch()), (6, feed5.epoch())]);
    }
    feed5.finish([6]);
    assert!(feed5.inner.lock().unwrap().lead_reserved.contains_key(&6));
    feed5.note(5, mine(gen.block_hash(), 9).block_hash());
    rewind_to(&mut st5, &hub, 0, None);
    drain_empty(&mut st5, &hub, &feed5);
    {
        let g = feed5.inner.lock().unwrap();
        assert!(g.lead_reserved.contains_key(&5) && g.lead_reserved.contains_key(&6));
    }
    feed5.finish_stale_plan([5], None);
    assert!(!feed5.inner.lock().unwrap().lead_reserved.contains_key(&5));
    assert!(feed5.inner.lock().unwrap().lead_reserved.contains_key(&6));
    feed5.install_unproven_bounds(Some(10_000), 0, Some(80));
    assert_eq!(feed5.inner.lock().unwrap().lead_bytes_left, Some(40));
    assert_eq!(take_unproven_lead(&feed5, Some(&[40]), vec![7]), vec![7]);
}

#[test]
fn header_adopt_is_rewritten_only_after_the_walk_is_proved() {
    let (dir, hub, mut st, gen) = opened("unproven-adopt", true);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let full = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 12);
    apply(&mut st, &hub, 0, full);
    assert!(!st.header_walk.proven);
    assert!(!adopt_path(&hub).exists());
    st.header_walk.proven = true;
    save_adopt(&mut st, &hub);
    assert!(adopt_path(&hub).exists());
    let mut restarted = IbdWorkState::new(Vec::new(), hub.tip_hash(), Some(0));
    assert!(restore_adopt(&mut restarted, &hub));
    assert_eq!(restarted.header_walk.checkpoints.len(), 1);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A competing chain checkpoints on the same 2,000-header gap. Promoting it
/// writes a file whose tip is that chain.
#[test]
fn promoting_a_challenger_persists_that_chains_tip() {
    let (dir, hub, mut st, gen) = opened("adopt-promote", false);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let main = headers_after(gen, 3, 11);
    let main_tip = main.last().unwrap().block_hash();
    apply(&mut st, &hub, 0, main);
    assert!(st.header_walk.proven);
    assert_eq!(st.header_walk.tip_hash(), Some(main_tip));
    assert_eq!(st.header_walk.checkpoints.len(), 1);
    let path = adopt_path(&hub);
    let saved = std::fs::read(&path).expect("candidate adopt file");

    let side = headers_after(gen, 2, 50);
    let side_tip = side.last().unwrap().block_hash();
    apply(&mut st, &hub, 0, side);
    assert_eq!(
        st.header_walk
            .challenger
            .as_ref()
            .and_then(|ch| ch.tip.hash),
        Some(side_tip)
    );
    assert_eq!(std::fs::read(&path).unwrap(), saved);

    let tied = headers_after(
        st.header_walk
            .challenger
            .as_ref()
            .unwrap()
            .tip
            .header
            .unwrap(),
        1,
        51,
    );
    apply(&mut st, &hub, 0, tied);
    assert_eq!(st.header_walk.tip_hash(), Some(main_tip));
    assert_eq!(
        std::fs::read(&path).unwrap(),
        saved,
        "a challenger that has not won does not rewrite header.adopt"
    );

    let parent = st
        .header_walk
        .challenger
        .as_ref()
        .unwrap()
        .tip
        .header
        .unwrap();
    let winning = headers_after(parent, 1, 52);
    let fork_tip = winning[0].block_hash();
    apply(&mut st, &hub, 0, winning);
    assert_eq!(st.header_walk.tip_hash(), Some(fork_tip));
    assert!(st.header_walk.challenger.is_none());
    assert_ne!(std::fs::read(&path).unwrap(), saved);
    let mut restarted = IbdWorkState::new(Vec::new(), hub.tip_hash(), Some(0));
    assert!(restore_adopt(&mut restarted, &hub));
    assert_eq!(
        restarted.header_walk.tip_hash(),
        Some(fork_tip),
        "the persisted tip is the promoted chain"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

fn save_legacy_adopt(
    st: &mut IbdWorkState,
    hub: &ChainHub,
    gen: Header,
    base_height: u32,
    tip_height: u32,
) {
    st.header_walk.base_height = base_height;
    st.header_walk.base_hash = Some(gen.block_hash());
    st.header_walk.tip.height = tip_height;
    st.header_walk.tip.hash = Some(gen.block_hash());
    st.header_walk.checkpoints.push(Checkpoint {
        hash: gen.block_hash(),
        height: tip_height,
        height_wide: u64::from(tip_height),
        work: st.header_walk.tip_work(),
        header: Some(gen),
        times: vec![gen.time],
        diff: DiffSnap::default(),
        supplied_by: None,
    });
    st.header_walk.proven = true;
    save_adopt(st, hub);
}

fn plant_match_checkpoint(st: &mut IbdWorkState, gen: Header, height: u32, set_tip: bool) {
    st.header_walk.checkpoints.push(Checkpoint {
        hash: gen.block_hash(),
        height,
        height_wide: u64::from(height),
        work: st.header_walk.tip_work(),
        header: Some(gen),
        times: vec![gen.time],
        diff: DiffSnap::default(),
        supplied_by: Some(st.slots[0].net),
    });
    if set_tip {
        st.header_walk.tip.height = height;
        st.header_walk.tip.hash = Some(gen.block_hash());
    }
    st.header_walk.witness_height = Some(height);
}

/// Legacy unproved `header.adopt` files always measure the lead from the
/// confirmed tip, reject tips at/behind confirmed, and advance past stored headers.
#[test]
fn legacy_unproved_adopt_restore_matrix() {
    // 1. Old queue-tail base (2,000) still measures lead from confirmed tip 0 and arms length cap.
    let (_dir, hub, mut st, gen) = opened("unproven-legacy-adopt", true);
    save_legacy_adopt(&mut st, &hub, gen, 2_000, 2_000);
    let mut restarted = IbdWorkState::new(Vec::new(), hub.tip_hash(), Some(0));
    assert!(restore_adopt(&mut restarted, &hub));
    assert_eq!(restarted.header_walk.base_height, 0);
    assert!(restarted.header_walk.witness_height.is_none());
    assert!(!restarted.header_walk.proven);
    assert!(restarted.header_walk.max_headers.is_some());
    assert_eq!(
        unproven_confirm_limit(&restarted),
        Some(UNPROVEN_LEAD_BLOCKS)
    );

    // 2. Old base below confirmed tip (3) still measures from confirmed tip.
    let (_dir, hub, mut st, gen) = opened("unproven-legacy-base-below", true);
    let hub = Arc::new(hub);
    hub.mine(3, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let confirmed = hub.tip_height().unwrap();
    assert_eq!(confirmed, 3);
    save_legacy_adopt(&mut st, &hub, gen, 0, confirmed + 10);
    let mut restarted = IbdWorkState::new(Vec::new(), hub.tip_hash(), Some(confirmed));
    assert!(restore_adopt(&mut restarted, &hub));
    assert_eq!(restarted.header_walk.base_height, confirmed);
    assert!(restarted.header_walk.witness_height.is_none());
    assert!(!restarted.header_walk.proven);
    assert_eq!(
        unproven_confirm_limit(&restarted),
        Some(confirmed + UNPROVEN_LEAD_BLOCKS)
    );

    // 3. Saved tip at or behind confirmed tip (2 <= 3) is not installed.
    let (_dir, hub, mut st, gen) = opened("unproven-legacy-tip-behind", true);
    let hub = Arc::new(hub);
    hub.mine(3, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let confirmed = hub.tip_height().unwrap();
    save_legacy_adopt(&mut st, &hub, gen, 0, 2);
    let mut restarted = IbdWorkState::new(Vec::new(), hub.tip_hash(), Some(confirmed));
    assert!(!restore_adopt(&mut restarted, &hub));
    assert!(!restarted.header_walk.origin);
    ensure_origin(&mut restarted, &hub);
    assert_eq!(restarted.header_walk.tip_height(), confirmed);
    assert_eq!(restarted.header_walk.base_height, confirmed);

    // 4. Saved tip behind headers already on disk advances to the store tip and asks past it.
    let (_dir, hub, mut st, gen) = opened("unproven-legacy-behind-store", true);
    let stored = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 15);
    hub.ensure_headers_batch(&stored).unwrap();
    let stored_tip = stored.len() as u32;
    save_legacy_adopt(&mut st, &hub, gen, 0, 2);
    let (s0, rx0) = slot(0);
    std::mem::forget(rx0);
    let mut restarted = IbdWorkState::new(vec![s0], hub.tip_hash(), Some(0));
    assert!(restore_adopt(&mut restarted, &hub));
    rbitcoin_ibd::ibd::path::seed_work_path_from_store(&mut restarted, &hub);
    let asked = send_getheaders(&mut restarted, &hub).unwrap();
    assert_eq!(restarted.header_walk.tip_height(), stored_tip);
    assert!(asked);
    assert!(!restarted.header_walk.proven);
}

/// Walk rewinds, empty rewinds, confirmed rewinds, and invalid-candidate
/// retirement clear stale witness matches and prune unconfirmed lead bytes.
#[test]
fn rewind_and_retire_clear_unproven_match_and_lead_bytes() {
    // 1. Explicit rewind drops match and lead bytes above new tip and sets ConfirmQuiesce::Plan.
    let (_dir, hub, mut st, gen) = opened("unproven-rewind-match", true);
    plant_match_checkpoint(&mut st, gen, 4, true);
    st.header_walk.lead_class_a.insert(5, 50);
    rewind_to(&mut st, &hub, 0, None);
    assert!(st.header_walk.witness_height.is_none());
    assert!(st.header_walk.lead_class_a.is_empty());
    assert_eq!(
        st.confirm_quiesce,
        rbitcoin_ibd::ibd::state::ConfirmQuiesce::Plan
    );

    // 2. Empty rewind keeps Class A bytes at confirmed tip while dropping bytes above it.
    let (_dir, hub, mut st, gen) = opened("unproven-empty-rewind-bytes", true);
    let hub = Arc::new(hub);
    hub.mine(4, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let confirmed = hub.tip_height().unwrap();
    assert!(confirmed >= 4);
    plant_match_checkpoint(&mut st, gen, 8, true);
    st.header_walk.lead_class_a.insert(confirmed, 40);
    st.header_walk.lead_class_a.insert(confirmed + 2, 70);
    rewind(&mut st, &hub);
    assert!(st.header_walk.witness_height.is_none());
    assert_eq!(st.header_walk.lead_class_a.get(&confirmed), Some(&40));
    assert!(!st.header_walk.lead_class_a.contains_key(&(confirmed + 2)));
    assert_eq!(
        unproven_offer_bounds(&st).bytes_left,
        Some(UNPROVEN_LEAD_BYTES - 40)
    );

    // 3. Confirmed rewind onto another chain drops the old match and its lead bytes.
    let (_dir, hub, mut st, gen) = opened("unproven-rewind-other-chain", true);
    plant_match_checkpoint(&mut st, gen, 2_000, false);
    st.header_walk.lead_class_a.insert(1_500, 144);
    on_confirmed_rewind(&mut st, &hub, 0);
    assert!(st.header_walk.witness_height.is_none());
    assert!(!st.header_walk.lead_class_a.contains_key(&1_500));

    // 4. Retiring an invalid candidate under the floor clears proved latch and match.
    let (_dir, mut hub, mut st, gen) = opened("unproven-retire-cap", false);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 0, headers_after(gen, 3, 4));
    let tip = st.header_walk.tip_hash().unwrap();
    let height = st.header_walk.tip_height();
    assert!(st.header_walk.proven && height > 0);
    hub.milestone = floor_milestone(1_000_000);
    st.header_walk.witness_height = Some(height);
    retire_invalid(&mut st, &hub, tip, height);
    assert!(!st.header_walk.proven);
    assert!(st.header_walk.witness_height.is_none());
    assert!(unproven_confirm_limit(&st).is_some());
}

/// The same address on a new connection is still the peer that supplied the batch.
#[test]
fn a_reconnect_of_the_same_address_cannot_witness_itself() {
    let (_dir, hub, mut st, gen) = opened("unproven-reconnect-witness", true);
    fill_to_cap(&mut st);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let full = headers_after(gen, rbitcoin_net::codec::MAX_HEADERS_RESULTS as u32, 8);
    apply(&mut st, &hub, 0, full.clone());
    let addr = st.slots[0].addr;
    let net = st.slots[0].net;
    st.slots.retain(|s| s.id != 0);
    let (mut again, rx) = slot(7);
    std::mem::forget(rx);
    again.addr = addr;
    again.net = net;
    st.slots.push(again);
    note_lane(&mut st, 7);
    apply(&mut st, &hub, 7, full.clone());
    assert!(
        st.header_walk.witness_height.is_none(),
        "a reconnect of the supplying address is not a second peer"
    );
    note_lane(&mut st, 1);
    apply(&mut st, &hub, 1, full);
    assert!(st.header_walk.witness_height.is_some());
}

/// Header time can sit on the node clock while the wall clock is behind it.
#[test]
fn the_walk_clock_follows_the_node_clock() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let wall = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let future = wall + 3 * 3600;
    let (_dir, mut hub) = super::tiny_genesis_hub("unproven-node-clock");
    hub.milestone = floor_milestone(1_000_000);
    hub.clock.set_mock(future as i64);
    let gen = hub.tip_hash().unwrap();
    let gen_hdr = hub.header_of(&gen).unwrap();
    let mut hdr = Header {
        version: bitcoin::block::Version::from_consensus(4),
        prev_blockhash: gen,
        merkle_root: TxMerkleNode::from_byte_array([9u8; 32]),
        time: future as u32,
        bits: CompactTarget::from_consensus(0x207fffff),
        nonce: 1,
    };
    rbitcoin_consensus::grind_regtest_pow(&mut hdr);
    hub.clock.with_frozen(|| {
        hub.ensure_headers_batch(&[hdr]).unwrap();
    });
    let (s0, rx0) = slot(0);
    std::mem::forget(rx0);
    let mut st = IbdWorkState::new(vec![s0], Some(gen), Some(0));
    rbitcoin_ibd::ibd::path::seed_work_path_from_store(&mut st, &hub);
    ensure_origin(&mut st, &hub);
    assert!(
        st.header_walk.origin,
        "a node clock at the header time starts the walk"
    );
    assert!(!st.header_walk.clock_refused);
    let _ = gen_hdr;
}

fn hw_supplier() -> rbitcoin_net::NetAddr {
    rbitcoin_net::NetAddr::from_socket(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::new(203, 0, 113, 9)),
        8333,
    ))
}

fn fresh_walk_state(hub: &ChainHub, gen: BlockHash) -> IbdWorkState {
    let (s0, rx0) = slot(0);
    let (s1, rx1) = slot(1);
    std::mem::forget(rx0);
    std::mem::forget(rx1);
    let mut s = IbdWorkState::new(vec![s0, s1], Some(gen), Some(0));
    ensure_origin(&mut s, hub);
    s
}

/// Checkpoint refill, milestone/lane/peer selection, cut-back context bounds,
/// unproven gating, sibling walk-past, adopt retirement, and unproved resume.
#[test]
fn hw_checkpoint_context_bounds_and_adopt_retire() {
    assert_hw_checkpoint_lane_peers();
    assert_hw_context_bounds();
    assert_hw_adopt_retire_and_resume();
}

fn assert_hw_checkpoint_lane_peers() {
    let (_dir, mut hub, mut st, gen) = opened("hw-lane-peers", false);
    let gen_hash = gen.block_hash();
    let hdr = mine(gen_hash, 1);

    st.header_walk
        .checkpoints
        .push(mark_checkpoint(byte_hash(0x11), 10));
    st.header_walk.proven = false;
    assert!(!judge_refill(&mut st, &hub, 0, &[hdr]) && st.header_walk.checkpoints.len() == 1);
    st.header_walk.checkpoints = vec![mark_checkpoint(byte_hash(0x22), 1)];
    assert!(refill_misses_checkpoint(&st, 0, &[hdr]));

    hub.milestone = rbitcoin_consensus::Milestone::height(1);
    st.header_walk.tip.height = 1;
    st.header_walk.tip.hash = Some(gen_hash);
    remember_milestone(&mut st.header_walk.tip, &hub);
    assert_eq!(st.header_walk.milestone_hash(), Some(gen_hash));
    hub.milestone = rbitcoin_consensus::Milestone::height(10);
    st.header_walk.tip.milestone_hash = Some(byte_hash(0x55));
    forget_milestone_below(&mut st, &hub, 10);
    assert_eq!(st.header_walk.milestone_hash(), Some(byte_hash(0x55)));
    hub.milestone = rbitcoin_consensus::Milestone::NONE;

    let start = Instant::now();
    let paused = Duration::from_secs(2);
    let mut lane = Lane {
        peer: Some(1),
        at: Some(start),
        prev_peer: None,
    };
    assert_eq!(fresh_mark(&lane).map(|m| m.0), Some(1));
    hold_mark(&mut lane, Some((1, start)), paused);
    assert_eq!(lane.at, start.checked_add(paused));
    let mut other_at = Lane {
        peer: Some(1),
        at: Some(start + paused),
        prev_peer: None,
    };
    hold_mark(&mut other_at, Some((1, start)), paused);
    assert_eq!(other_at.at, Some(start + paused));
    let mut other_peer = Lane {
        peer: Some(2),
        at: Some(start),
        prev_peer: None,
    };
    hold_mark(&mut other_peer, Some((1, start)), paused);
    assert_eq!(other_peer.at, Some(start));

    st.header_walk.walk.peer = Some(1);
    st.header_walk.walk.at = Some(start);
    clear_peer_ask(&mut st, 1);
    assert!(st.header_walk.walk.peer.is_none());
    st.header_walk.walk.peer = Some(0);
    st.header_walk.reserved = Some(0);
    assert_eq!(expire_header_ask(&mut st), Some(0));
    assert!(st.header_walk.reserved.is_none());
    st.header_walk.walk.peer = Some(0);
    note_lane(&mut st, 1);
    assert_eq!(
        (st.header_walk.walk.prev_peer, st.header_walk.walk.peer),
        (Some(0), Some(1))
    );
    check_hw_peer_selection_and_probe(&hub, gen_hash);
}

fn check_hw_peer_selection_and_probe(hub: &ChainHub, gen_hash: BlockHash) {
    // Dead/quiet peer selection, reservation handoff, and probe/challenge picking.
    let mut st = fresh_walk_state(hub, gen_hash);
    st.slots[0].alive = false;
    st.slots[0].first_data_ms = 10;
    st.slots[1].first_data_ms = 0;
    assert_eq!(pick_any_header_peer(&st, None), Some(1));

    let mut st = fresh_walk_state(hub, gen_hash);
    st.slots[0].first_data_ms = 10;
    st.header_walk.walk_quiet.insert(0);
    st.slots[1].first_data_ms = 0;
    assert_eq!(pick_any_header_peer(&st, None), Some(1));
    st.header_walk.walk_quiet.insert(1);
    assert_eq!(pick_any_header_peer(&st, Some(0)), Some(1));
    st.slots.pop();
    assert_eq!(pick_any_header_peer(&st, Some(0)), Some(0));

    let mut st = fresh_walk_state(hub, gen_hash);
    st.slots.pop();
    assert_eq!(pick_any_header_peer(&st, Some(0)), Some(0));
    st.slots[0].alive = false;
    assert_eq!(pick_any_header_peer(&st, Some(0)), None);

    let mut st = fresh_walk_state(hub, gen_hash);
    st.slots[0].peer_height = 0;
    st.slots[0].first_data_ms = 10;
    st.slots[1].first_data_ms = 50;
    st.header_walk.reserved = Some(0);
    ensure_reserved(&mut st, 1, None);
    assert_eq!(st.header_walk.reserved, Some(1));
    st.slots[0].peer_height = 50_000;
    st.slots[0].first_data_ms = 100;
    st.slots[1].first_data_ms = 20;
    st.header_walk.reserved = Some(0);
    ensure_reserved(&mut st, 1, Some(0));
    assert_eq!(st.header_walk.reserved, Some(1));

    let mut st = fresh_walk_state(hub, gen_hash);
    st.header_walk.emptied.insert(0);
    st.header_walk.reserved = Some(0);
    st.header_walk.walk_quiet.insert(1);
    ensure_reserved(&mut st, 0, None);
    assert_eq!(st.header_walk.reserved, Some(0));
    note_block_inv(&mut st, 1);
    ensure_reserved(&mut st, 0, None);
    assert_eq!(st.header_walk.reserved, Some(1));

    let mut st = fresh_walk_state(hub, gen_hash);
    st.header_walk.probe = Some(0);
    assert_eq!(take_probe(&mut st), Some(0));
    st.header_walk.probe = Some(0);
    st.slots[0].alive = false;
    assert_eq!(take_probe(&mut st), None);
    st.slots[0].alive = true;
    st.header_walk.challenge = Some(0);
    assert_eq!(take_challenge(&mut st), Some(0));
    st.header_walk.challenge = Some(0);
    st.slots[0].alive = false;
    assert_eq!(take_challenge(&mut st), None);
    st.slots[0].alive = true;
    st.header_walk.walk_quiet.insert(0);
    st.header_walk.challenge = Some(0);
    assert_eq!(take_challenge(&mut st), None);

    let mut st = fresh_walk_state(hub, gen_hash);
    st.header_walk.probe = Some(0);
    assert!(arm_header_ask(&mut st, hub).unwrap() && st.header_walk.probe_after.is_none());
    let mut st = fresh_walk_state(hub, gen_hash);
    st.height_to_hash.insert(1, byte_hash(0x44));
    st.header_walk.probe = Some(0);
    assert!(send_getheaders(&mut st, hub).unwrap() && st.header_walk.probe_open.is_some());
}

fn assert_hw_context_bounds() {
    let (_dir, mut hub, mut st, gen) = opened("hw-context-bounds", false);
    let gen_hash = gen.block_hash();

    let prev = byte_hash(3);
    let mut mark = mark_checkpoint(prev, 5);
    let mut raw = [0u8; 32];
    raw[31] = 7;
    mark.work = raw;
    mark.header = Some(gen);
    mark.times = vec![4, 5, 6];
    mark.diff.full_diff_bits = Some(CompactTarget::from_consensus(0x1d00ffff));
    mark.diff.full_diff_height = 3;
    st.header_walk.checkpoints.push(mark);
    st.hash_height.insert(prev, 5);
    hub.milestone.height = 5;
    st.header_walk.tip.milestone_hash = Some(byte_hash(8));
    adopt_heavier(&mut st, &hub, prev, &[], Work::from_be_bytes([0; 32]), None);
    let tip = &st.header_walk.tip;
    assert_eq!(
        (tip.work, tip.header, tip.milestone_hash),
        (Work::from_be_bytes(raw), Some(gen), Some(byte_hash(8)))
    );
    assert_eq!(tip.times, vec![4, 5, 6]);
    assert_eq!(
        tip.diff.full_diff_bits,
        Some(CompactTarget::from_consensus(0x1d00ffff))
    );

    let mut st = fresh_walk_state(&hub, gen_hash);
    st.header_walk.tip.times = vec![100, 10, 10, 10, 10, 10, 10, 100, 100, 100, 100];
    let first = mine_at(gen_hash, 1, 20);
    let second = mine_at(first.block_hash(), 2, 15);
    assert!(batch_context_ok(
        &st,
        &hub,
        &[first, second],
        &DiffSnap::default()
    ));

    let limit = hub.params.pow_limit.to_compact_lossy();
    let harder = CompactTarget::from_consensus(0x1d00ffff);
    assert_ne!(harder, limit);
    for (bits, h) in [(limit, 3), (harder, 10)] {
        let snap = DiffSnap {
            full_diff_bits: Some(bits),
            full_diff_height: h,
            ..DiffSnap::default()
        };
        assert_eq!(lookahead_bits_at(&snap, &st, &hub, 4), None);
    }

    let side = mine_at(gen_hash, 3, gen.time.saturating_add(1));
    st.header_walk.tip.header = Some(side);
    st.header_walk.tip.height = 0;
    assert_eq!(
        header_on_store(&st, &hub, 0).unwrap().block_hash(),
        side.block_hash()
    );
    st.header_walk.tip.height = 5;
    st.header_walk.tip.header = None;
    st.header_walk.base_height = 0;
    st.header_walk.base_hash = Some(side.block_hash());
    hub.ensure_header(&side).unwrap();
    assert_eq!(
        header_on_store(&st, &hub, 0).unwrap().block_hash(),
        side.block_hash()
    );
    let mut walk = HeaderWalk::default();
    let other = byte_hash(0x22);
    st.height_to_hash.insert(0, other);
    walk.base_height = 0;
    walk.base_hash = Some(other);
    assert!(base_conflicts(&st, &hub, &walk));

    hub.milestone.height = 0;
    let mut st = fresh_walk_state(&hub, gen_hash);
    st.header_walk.base_height = 0;
    st.header_walk.witness_height = Some(5);
    let mut cp4 = mark_checkpoint(byte_hash(1), 4);
    cp4.supplied_by = Some(hw_supplier());
    st.header_walk.checkpoints.push(cp4);
    on_confirmed_rewind(&mut st, &hub, 5);
    assert_eq!(st.header_walk.witness_height, Some(5));
    st.header_walk.witness_height = Some(6);
    on_confirmed_rewind(&mut st, &hub, 5);
    assert_eq!(st.header_walk.witness_height, Some(4));
    st.header_walk.checkpoints.clear();
    st.header_walk.base_height = 3;
    st.header_walk.witness_height = Some(6);
    let mut cp3 = mark_checkpoint(byte_hash(2), 3);
    cp3.supplied_by = Some(hw_supplier());
    st.header_walk.checkpoints.push(cp3);
    on_confirmed_rewind(&mut st, &hub, 5);
    assert_eq!(st.header_walk.witness_height, None);

    hub.milestone.height = 10;
    let latched = byte_hash(4);
    st.header_walk.origin = false;
    st.header_walk.base_hash = None;
    st.header_walk.tip.milestone_hash = Some(latched);
    on_confirmed_rewind(&mut st, &hub, 5);
    assert_eq!(st.header_walk.tip.milestone_hash, Some(latched));
    st.header_walk.origin = true;
    st.header_walk.tip.milestone_hash = Some(latched);
    assert!(!hub.query.has_milestone_path());
    on_confirmed_rewind(&mut st, &hub, 10);
    assert!(!hub.query.has_milestone_path());
    check_hw_unproven_bounds_and_sibling_walk_past();
}

fn check_hw_unproven_bounds_and_sibling_walk_past() {
    use rbitcoin_ibd::ibd::header_walk::{extend_tip, forget_tip_siblings};

    // Unproven class-A gating, short batch witness, walk-past sibling, off-path budget, and renote.
    let (_dir, mut hub, mut st_s, gen) = opened("hw-unproven-bounds", false);
    let gen_hash = gen.block_hash();
    let sibling = BlockHash::from_byte_array([0xb7; 32]);
    st_s.hash_height.insert(sibling, 1);
    st_s.known_headers.insert(sibling);
    st_s.note_path_prev(sibling, gen_hash);
    st_s.tip_siblings.push(sibling);
    let a = mine(gen_hash, 1);
    assert!(extend_tip(&mut st_s, &hub, &[a], None));
    assert_eq!(
        (st_s.header_walk.tip_height(), st_s.tip_siblings.as_slice()),
        (1, &[sibling][..])
    );
    let a2 = mine(a.block_hash(), 2);
    assert!(extend_tip(&mut st_s, &hub, &[a2], None));
    assert_eq!(
        (st_s.header_walk.tip_height(), st_s.tip_siblings.as_slice()),
        (2, &[sibling][..])
    );
    forget_tip_siblings(&mut st_s, 1);
    assert!(st_s.tip_siblings.is_empty() && !st_s.hash_height.contains_key(&sibling));

    let mut st_u = fresh_walk_state(&hub, gen_hash);
    st_u.header_walk.origin = true;
    st_u.header_walk.proven = true;
    st_u.header_walk.base_height = 0;
    note_unproven_class_a(&mut st_u, 1, 9);
    assert!(st_u.header_walk.lead_class_a.is_empty());
    st_u.header_walk.proven = false;
    st_u.header_walk.base_height = 4;
    note_unproven_class_a(&mut st_u, 4, 9);
    assert!(st_u.header_walk.lead_class_a.is_empty());

    let hdr = mine(gen_hash, 81);
    let mut wmark = mark_checkpoint(hdr.block_hash(), 1);
    wmark.supplied_by = Some(hw_supplier());
    st_u.header_walk.checkpoints.push(wmark);
    note_header_witness(&mut st_u, &hub, 0, HeaderAsk::InWindow, &[hdr], true);
    assert!(st_u.header_walk.witness_height.is_none());

    hub.milestone = floor_milestone(1_000_000);
    for n in 0..OFF_PATH_HEADER_BUDGET - 1 {
        let mut raw = [0u8; 32];
        raw[..4].copy_from_slice(&n.to_le_bytes());
        assert!(!note_off_path(
            &mut st_u,
            &hub,
            0,
            BlockHash::from_byte_array(raw)
        ));
    }
    let (mut at_b, mut over_b) = ([0u8; 32], [0u8; 32]);
    at_b[4] = 1;
    over_b[4] = 2;
    let (at_budget, over) = (
        BlockHash::from_byte_array(at_b),
        BlockHash::from_byte_array(over_b),
    );
    assert!(
        !note_off_path(&mut st_u, &hub, 0, at_budget)
            && st_u.header_walk.off_path[&0].contains(&at_budget)
    );
    assert!(
        note_off_path(&mut st_u, &hub, 0, over) && st_u.header_walk.off_path[&0].contains(&over)
    );

    let child = mine(gen_hash, 91);
    hub.ensure_header(&child).unwrap();
    st_u.height_to_hash.insert(1, child.block_hash());
    renote_stored_path(&st_u, &hub);
    assert_eq!(
        hub.query.milestone_header_at(1),
        None,
        "unrelated checkpoint must not prove stored child"
    );
    st_u.header_walk
        .checkpoints
        .push(mark_checkpoint(child.block_hash(), 1));
    renote_stored_path(&st_u, &hub);
    assert_eq!(
        hub.query.milestone_header_at(1),
        Some(child.block_hash().to_byte_array())
    );
}

fn hw_retire_at(label: &str, blocks: u32, milestone: u32, min_work: Option<[u8; 32]>) -> bool {
    let (_dir, mut hub) = super::tiny_genesis_hub(label);
    hub.confirm_empty_regtest(blocks).unwrap();
    let min_work = min_work.unwrap_or_else(|| hub.chain_work().unwrap().to_be_bytes());
    let rec = hub
        .query
        .header_at_height(rbitcoin_primitives::Height(milestone))
        .unwrap()
        .unwrap()
        .1;
    hub.milestone = self::milestone(milestone, BlockHash::from_byte_array(rec.hash), min_work);
    let (peer, _rx) = slot(0);
    let mut st = IbdWorkState::new(vec![peer], hub.tip_hash(), hub.tip_height());
    retire_adopt_if_confirmed(&mut st, &hub);
    st.header_walk.adopt_retired
}

fn assert_hw_adopt_retire_and_resume() {
    assert!(hw_retire_at("hw-retire-equal", 1, 1, None));
    assert!(hw_retire_at("hw-retire-later", 2, 1, Some([0u8; 32])));

    let (_dir, hub, gen) = hw_hub("hw-fail-at-base");
    let b1 = mine_block(gen, 1);
    hub.accept_block(b1.clone()).unwrap();
    let b2 = mine_block(b1.block_hash(), 2);
    hub.accept_block(b2.clone()).unwrap();
    let side = mine(b1.block_hash(), 64);
    hub.ensure_header(&side).unwrap();
    let (peer, _rx) = slot(3);
    let mut st = IbdWorkState::new(vec![peer], hub.tip_hash(), hub.tip_height());
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let q3 = mine(b2.block_hash(), 65);
    let q4 = mine(q3.block_hash(), 66);
    apply(&mut st, &hub, 3, vec![q3, q4]);
    save_adopt(&mut st, &hub);
    assert!(hub.note_failed_connect(side.block_hash()));
    st.header_walk = HeaderWalk::default();
    assert!(restore_adopt(&mut st, &hub));

    let (_dir, mut hub, gen) = hw_hub("hw-unproved-resume");
    let (peer, _rx) = slot(4);
    let mut st = IbdWorkState::new(vec![peer], Some(gen), Some(0));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let h1 = mine(gen, 71);
    let h2 = mine(h1.block_hash(), 72);
    apply(&mut st, &hub, 4, vec![h1, h2]);
    save_adopt(&mut st, &hub);
    assert!(st.header_walk.tip_height() > 0);
    hub.milestone = floor_milestone(1_000_000);
    st.header_walk = HeaderWalk::default();
    assert!(restore_adopt(&mut st, &hub));
    assert!(!st.header_walk.proven);
    let next = st.header_walk.tip_height().saturating_add(1);
    st.height_to_hash.insert(next, byte_hash(0x61));
    assert!(rbitcoin_ibd::ibd::path::walk_successor_indexed(&st, &hub));
    assert!(send_getheaders(&mut st, &hub).is_ok());
    assert!(
        st.header_walk.checkpoints.is_empty(),
        "a stored successor drops the unproved candidate"
    );
}

/// Header A (height 1) abandoned for three mutated copies from kept peer 0,
/// then a sibling B made the candidate by peer 1. Peer 2 sent no copy.
fn abandoned_a_under_b(
    label: &str,
) -> (
    rbitcoin_query::testutil::TempDir,
    ChainHub,
    IbdWorkState,
    Header,
    Vec<mpsc::UnboundedReceiver<PeerCmd>>,
) {
    use rbitcoin_ibd::ibd::events::{
        finish_deferred_archived_clear, BadPrevParent, DeferredArchivedClear,
        MUTATED_COPIES_BEFORE_ABANDON,
    };

    let (dir, hub, gen) = hw_hub(label);
    let (mut s0, rx0) = slot(0);
    s0.conn_type = rbitcoin_net::peers::PeerConnType::Manual;
    let (s1, rx1) = slot(1);
    let (s2, rx2) = slot(2);
    let mut st = IbdWorkState::new(vec![s0, s1, s2], Some(gen), Some(0));
    ensure_origin(&mut st, &hub);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let a = mine(gen, 1);
    let hash = a.block_hash();
    apply(&mut st, &hub, 0, vec![a]);
    for _ in 0..MUTATED_COPIES_BEFORE_ABANDON {
        let copy = DeferredArchivedClear {
            height: 1,
            hash,
            err: "bad-txnmrklroot".into(),
            sender: Some(0),
            parent: BadPrevParent::Tip,
            retry_tip_child: false,
            soft_kind: rbitcoin_ibd::ibd::SoftWireKind::Mutated,
            was_occupant: true,
        };
        finish_deferred_archived_clear(&mut st, &hub, &copy);
    }
    assert!(st.unservable.contains(&hash), "peer 0's copies abandon A");
    let b = mine(gen, 2);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    apply(&mut st, &hub, 1, vec![b]);
    assert_eq!(
        candidate_tip(&st),
        Some(b.block_hash()),
        "B is the candidate"
    );
    (dir, hub, st, a, vec![rx0, rx1, rx2])
}

/// Reopening an abandoned header requires a heavier chain (both below and at
/// the soft cap); refused non-heavier batches neither reopen it nor spend reopens (#1992).
#[test]
fn abandoned_header_reopen_on_heavier_fork_and_refused_batch() {
    // 1. Heavier fork through abandoned A reopens A and queues/serves it from peer 2.
    let (_dir, hub, mut st, a, _rx) = abandoned_a_under_b("reopen-fork");
    let hash = a.block_hash();
    let a2 = mine(hash, 3);
    apply(&mut st, &hub, 2, vec![a, a2]);
    assert!(!st.unservable.contains(&hash));
    assert_eq!(candidate_tip(&st), Some(a2.block_hash()));
    assert!(st.ordered_set.contains(&hash));
    assert!(may_serve(&st, 2, &hash));

    // 2. At the soft cap, adopting the heavier fork through A keeps A reopened.
    let (_dir, hub, mut st, a, _rx) = abandoned_a_under_b("reopen-fork-cap");
    let hash = a.block_hash();
    let mut n = 0u32;
    while st.ordered.len() < ORDERED_HEADERS_SOFT_CAP {
        push_dummy(&mut st, n);
        n += 1;
    }
    let a2 = mine(hash, 3);
    apply(&mut st, &hub, 2, vec![a, a2]);
    assert_eq!(candidate_tip(&st), Some(a2.block_hash()));
    assert!(!st.unservable.contains(&hash));

    // 3. Repeated refused non-heavier batches do not reopen A or consume its reopen budget.
    let (_dir, hub, mut st, a, _rx) = abandoned_a_under_b("reopen-refused");
    let hash = a.block_hash();
    for _ in 0..4 {
        apply(&mut st, &hub, 2, vec![a]);
        assert!(!st.ordered_set.contains(&hash));
        assert!(st.unservable.contains(&hash));
        assert!(!st.tip_siblings.contains(&hash));
        assert!(st
            .header_walk
            .challenger
            .as_ref()
            .is_none_or(|c| c.tip.hash != Some(hash)));
    }
    let a2 = mine(hash, 3);
    apply(&mut st, &hub, 2, vec![a, a2]);
    assert!(!st.unservable.contains(&hash));
    assert!(st.ordered_set.contains(&hash));
}

/// At the soft cap, absorbing a lookahead continuation keeps a reopened first
/// header reopened, unless a later header stays abandoned for the sender (#1992).
#[test]
fn abandoned_header_lookahead_absorb_reopen_rules() {
    let mark_abandoned = |st: &mut IbdWorkState, hash: BlockHash, sender: rbitcoin_net::NetAddr| {
        let mut copies = MutatedCopies::default();
        for _ in 0..3 {
            copies.note(Some(sender));
        }
        st.mutated_copies.insert(hash, copies);
        st.unservable.insert(hash);
    };

    for later_abandoned_by_me in [false, true] {
        let (_dir, mut hub) = super::tiny_genesis_hub("reopen-absorb-cap");
        floor_unreachable(&mut hub);
        let gen = hub.tip_hash().unwrap();
        let h1 = mine(gen, 1);
        let h2 = mine(h1.block_hash(), 2);
        let h3 = mine(h2.block_hash(), 3);
        let (mut st, _rx0) = single_slot_state(gen);
        queue_at_cap_ending_on(&mut st, &hub, h1);
        assert!(send_getheaders(&mut st, &hub).unwrap());
        let other = rbitcoin_net::NetAddr::from_socket(([10, 9, 9, 9], 0).into());
        mark_abandoned(&mut st, h2.block_hash(), other);
        if later_abandoned_by_me {
            let me = st.slots[0].copy_sender();
            mark_abandoned(&mut st, h3.block_hash(), me);
        }
        let h2_record = st.mutated_copies[&h2.block_hash()];
        apply(&mut st, &hub, 0, vec![h2, h3]);

        if !later_abandoned_by_me {
            assert_eq!(st.header_walk.tip_hash(), Some(h3.block_hash()));
            assert!(!st.unservable.contains(&h2.block_hash()));
        } else {
            assert_ne!(st.header_walk.tip_hash(), Some(h3.block_hash()));
            assert!(st.unservable.contains(&h3.block_hash()));
            assert!(!st.ordered_set.contains(&h3.block_hash()));
            let kept = !st.unservable.contains(&h2.block_hash());
            assert_eq!(kept, st.ordered_set.contains(&h2.block_hash()));
            assert_eq!(kept, st.mutated_copies[&h2.block_hash()] != h2_record);
        }
    }
}

/// Two block peers beside a header peer on a path of `blocks` above genesis,
/// with the first block peer's probe sent. The receivers keep the peers'
/// command channels open.
fn probed_path(
    label: &str,
    blocks: usize,
) -> (
    rbitcoin_query::testutil::TempDir,
    ChainHub,
    IbdWorkState,
    Vec<Header>,
    Vec<mpsc::UnboundedReceiver<PeerCmd>>,
) {
    let (dir, hub, gen) = hw_hub(label);
    let (mut head, head_rx) = slot(13);
    let (mut caught, caught_rx) = slot(14);
    let (mut forked, forked_rx) = slot(15);
    head.first_data_ms = 50;
    caught.first_data_ms = 5_000;
    forked.first_data_ms = 6_000;
    let mut st = IbdWorkState::new(vec![head, caught, forked], Some(gen), Some(0));
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let mut path = Vec::new();
    let mut prev = gen;
    for n in 0..blocks {
        let hdr = mine(prev, 51 + n as u32);
        prev = hdr.block_hash();
        path.push(hdr);
    }
    apply(&mut st, &hub, 13, path.clone());
    let _ = take_header_ask(&mut st, 13);
    probe_unprobed_peer(&mut st, &hub);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(st.header_walk.probe_open, Some(14));
    (dir, hub, st, path, vec![head_rx, caught_rx, forked_rx])
}

/// With only the tip's child queued, the block below the top is the
/// confirmed tip, so the probe asks from the tip and an empty reply is a
/// chain that ends there.
#[test]
fn a_probe_with_one_block_queued_asks_from_the_tip() {
    let (_dir, hub, mut st, _path, mut rx) = probed_path("probe-one-queued", 1);
    assert!(st.header_walk.probe_after.is_none());
    let locator = getheaders_locator(&mut rx[1]).expect("the probe was sent");
    assert_eq!(locator.first(), hub.tip_hash().as_ref());
    apply(&mut st, &hub, 14, Vec::new());
    assert!(
        !st.slots[1].chain.probe_from_tip(),
        "one empty reply is the answer"
    );
    assert!(st.slots[1].chain.left_path_by(&st.height_to_hash, 1));
    // An inv for a block this node has not seen: the chain no longer ends
    // there. Only one such inv becomes the walk's challenge.
    blocks_inv(
        &mut st,
        &hub,
        14,
        vec![BlockHash::from_byte_array([0x66; 32])],
    );
    assert!(!st.slots[1].chain.left_path_by(&st.height_to_hash, 1));
}

/// A peer one block behind the path top has nothing after the block below
/// it. The empty reply is asked again from the confirmed tip, and that reply
/// shows what it holds.
#[test]
fn an_empty_probe_reply_is_asked_again_from_the_tip() {
    let (_dir, hub, mut st, path, mut rx) = probed_path("probe-empty-reply", 2);
    let gen = hub.tip_hash().unwrap();
    assert_eq!(
        getheaders_locator(&mut rx[1]),
        Some(vec![path[0].block_hash()])
    );
    apply(&mut st, &hub, 14, Vec::new());
    assert_eq!(st.header_walk.probe_open, None);
    assert!(st.slots[1].chain.probe_from_tip());
    probe_unprobed_peer(&mut st, &hub);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let locator = getheaders_locator(&mut rx[1]).expect("the peer is asked again");
    assert_eq!(locator.first(), Some(&gen));
    assert!(!st.slots[1].chain.probe_from_tip());
    apply(&mut st, &hub, 14, vec![path[0]]);
    assert!(st.slots[1].chain.shows(&st.height_to_hash, 1));
    assert!(st.slots[1].chain.left_path_by(&st.height_to_hash, 2));
}

/// A probe or a checkpoint replay that is answered after its window counts one
/// miss, and the late reply takes it back. A slow peer is not disconnected for
/// its second late reply.
#[test]
fn a_late_probe_or_replay_answer_clears_its_miss() {
    for empty in [true, false] {
        let (_dir, hub, mut st, path, _rx) = probed_path("probe-late-reply", 2);
        let reply = if empty { vec![] } else { vec![path[1]] };
        for _ in 0..2 {
            assert_eq!(expire_header_ask(&mut st), None);
            assert_eq!(st.header_walk.header_misses.get(&14), Some(&1));
            // The lane has moved on to another peer by the time 14 answers.
            note_lane(&mut st, 13);
            note_lane(&mut st, 15);
            apply(&mut st, &hub, 14, reply.clone());
            assert!(
                !st.header_walk.header_misses.contains_key(&14),
                "empty={empty}"
            );
            st.header_walk.walk = Default::default();
            st.header_walk.challenge = None;
            st.header_walk.probe = Some(14);
            assert!(send_getheaders(&mut st, &hub).unwrap());
            assert_eq!(st.header_walk.probe_open, Some(14));
        }
        assert!(st.slots[1].alive);
    }

    let (_dir, hub, mut st, _rx2, second, _locator) = two_batches("replay-late-reply");
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(st.header_walk.witness_lead.open, Some(2));
    assert_eq!(expire_header_ask(&mut st), None);
    assert_eq!(st.header_walk.header_misses.get(&2), Some(&1));
    apply(&mut st, &hub, 2, second);
    assert!(!st.header_walk.header_misses.contains_key(&2));

    // Replies come in the order of the asks. The late empty answer to the
    // replay is not taken for the answer to a walk ask sent after it.
    let (_dir, hub, mut st, _rx2, _second, _locator) = two_batches("replay-late-empty");
    queue_witness_extension(&mut st, three_quarters(), false);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(expire_header_ask(&mut st), None);
    note_lane(&mut st, 2);
    note_asked_tip(&mut st, 2);
    apply(&mut st, &hub, 2, vec![]);
    assert!(!st.header_walk.emptied.contains(&2));
    assert_eq!(st.header_walk.walk.peer, Some(2), "still waiting");
    apply(&mut st, &hub, 2, vec![]);
    assert!(st.header_walk.emptied.contains(&2));
}

/// A peer whose chain ended at the path top announces the next path block
/// after another peer's header put it on the path. Its chain no longer ends
/// below that block, so the record is open to a probe again. A peer on a
/// sibling of the top shows the path below it and not the top.
#[test]
fn a_known_block_inv_above_a_chain_end_reopens_the_record() {
    let (_dir, hub, mut st, path, _rx) = probed_path("probe-end-inv", 2);
    apply(&mut st, &hub, 14, vec![path[1]]);
    assert!(may_serve(&st, 14, &path[1].block_hash()));

    probe_unprobed_peer(&mut st, &hub);
    assert!(send_getheaders(&mut st, &hub).unwrap());
    assert_eq!(st.header_walk.probe_open, Some(15));
    apply(&mut st, &hub, 15, vec![mine(path[0].block_hash(), 99)]);
    assert_eq!(st.header_walk.probe_open, None);
    assert!(st.slots[2].chain.shows(&st.height_to_hash, 1));
    assert!(st.slots[2].chain.left_path_by(&st.height_to_hash, 2));
    assert!(!may_serve(&st, 15, &path[1].block_hash()));
    st.header_walk.challenge = None;

    let next = mine(path[1].block_hash(), 60).block_hash();
    st.hash_height.insert(next, 3);
    st.height_to_hash.insert(3, next);
    assert!(
        st.slots[1].chain.left_path_by(&st.height_to_hash, 3),
        "the reply ended at the top"
    );
    // A known block off the path says nothing about where the chain ends.
    let stale = BlockHash::from_byte_array([0x66; 32]);
    st.hash_height.insert(stale, 3);
    blocks_inv(&mut st, &hub, 14, vec![stale]);
    assert!(st.slots[1].chain.left_path_by(&st.height_to_hash, 3));
    // Neither does the path block the chain ended on.
    blocks_inv(&mut st, &hub, 14, vec![path[1].block_hash()]);
    assert!(st.slots[1].chain.left_path_by(&st.height_to_hash, 3));
    blocks_inv(&mut st, &hub, 14, vec![next]);
    assert!(!st.slots[1].chain.left_path_by(&st.height_to_hash, 3));
    assert!(st.slots[1].chain.needs_refresh(
        &st.height_to_hash,
        3,
        Instant::now() + Duration::from_secs(10)
    ));
}

/// Two of six ready blocks are confirmed when a heavier chain that forks at 1
/// and ends at 3 takes over. The rewind drops the ready bodies, so catch-up
/// ends at 3 and does not wait for height 6.
#[test]
fn catch_up_ends_on_a_heavier_chain_that_ends_below_the_ready_bodies() {
    use rbitcoin_ibd::ibd::confirm::{offer_confirm_ready, ConfirmEvent, ConfirmFeed};
    // One block at the overlay bits has the work of sixteen at the pow limit.
    const LIMIT: u32 = 0x207f_ffff;
    const OVERLAY: u32 = 0x2007_ffff;
    let extend = |chain: &mut Vec<bitcoin::Block>, gap: u32, bits: u32| {
        let prev = chain.last().unwrap().header;
        chain.push(rbitcoin_consensus::mine_regtest_paying_bits(
            prev.block_hash(),
            prev.time + gap,
            chain.len() as u32,
            bitcoin::ScriptBuf::from_bytes(vec![rbitcoin_primitives::OP_TRUE]),
            vec![],
            CompactTarget::from_consensus(bits),
        ));
    };
    let (_dir, mut hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("ready-above-winner");
    hub.params.apply_regtest_pow_bits(OVERLAY).unwrap();
    hub.ensure_genesis().unwrap();
    // A block more than 20 minutes after its parent may use the pow limit.
    let mut light = vec![rbitcoin_consensus::testutil::regtest_genesis()];
    for _ in 1..=6 {
        extend(&mut light, 2_000, LIMIT);
    }
    let mut heavy = light[..=1].to_vec();
    extend(&mut heavy, 2_001, LIMIT);
    extend(&mut heavy, 600, OVERLAY);

    let slots = (0..2)
        .map(|id| {
            let (mut s, rx) = slot(id);
            std::mem::forget(rx);
            s.peer_height = 3;
            s
        })
        .collect();
    let mut st = IbdWorkState::new(slots, hub.tip_hash(), hub.tip_height());
    assert!(send_getheaders(&mut st, &hub).unwrap());
    let headers = |chain: &[bitcoin::Block]| chain.iter().map(|b| b.header).collect();
    apply(&mut st, &hub, 0, headers(&light[1..]));
    for (b, height) in light.iter().zip(0u32..).skip(1) {
        let hash = b.block_hash();
        let wire = bitcoin::consensus::serialize(b);
        hub.query
            .block_queue_offer(height, hash.to_byte_array(), 0, &wire)
            .unwrap();
        st.body.mark_pending(hash);
    }
    offer_confirm_ready(
        &ConfirmFeed::new(),
        &st.height_to_hash,
        &st.path_prev,
        &mut st.body,
        &hub,
        &mut st.max_ready_height,
        &AtomicU32::new(0),
    );
    assert_eq!(st.max_ready_height, 6);
    let confirm = |st: &mut IbdWorkState, block: &bitcoin::Block, height: u32| {
        hub.accept_block(block.clone()).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        tx.send(ConfirmEvent::Accepted {
            hash: block.block_hash(),
            height,
            wire_bytes: 200,
        })
        .unwrap();
        let _ = take_confirm_events(
            st,
            &hub,
            &rx,
            &AtomicU32::new(0),
            &AtomicU32::new(0),
            &mut Instant::now(),
            None,
        );
    };
    confirm(&mut st, &light[1], 1);
    confirm(&mut st, &light[2], 2);

    apply(&mut st, &hub, 1, headers(&heavy[2..]));
    drop(hub.query.lock_tip_commit().expect("tip flush"));
    let shared = Mutex::new(st);
    assert!(rbitcoin_ibd::ibd::reorg::consider_disconnected_heavier(&shared, &hub).unwrap());
    assert_eq!(hub.tip_height(), Some(1), "rewound to the fork");
    let mut st = shared.into_inner().unwrap();
    confirm(&mut st, &heavy[2], 2);
    confirm(&mut st, &heavy[3], 3);

    assert_eq!(hub.tip_hash(), Some(heavy[3].block_hash()));
    assert!(
        rbitcoin_ibd::ibd::exit::ibd_caught_up(&st, 3),
        "ready={} ordered={}",
        st.max_ready_height,
        st.max_ordered_height
    );
    assert_eq!(st.max_ordered_height, 3, "the new path ends at 3");
}

#[test]
fn unlinked_and_unproved_refills_do_not_store_or_note_milestone() {
    let (_dir, mut hub, gen) = hw_hub("sec-p01-milestone-unlinked");
    let a1 = mine(gen, 1);
    let a2 = mine(a1.block_hash(), 2);
    let a3 = mine(a2.block_hash(), 3);
    let a4 = mine(a3.block_hash(), 4);
    let evil_h2 = mine(a1.block_hash(), 91);
    let evil_h3 = mine(evil_h2.block_hash(), 92);
    let unlinked = mine(gen, 99);
    let mut floor = [0u8; 32];
    floor[31] = 1;
    hub.milestone = milestone(4, a4.block_hash(), floor);
    let (mut st, _rx0) = single_slot_state(gen);
    hub.ensure_headers_batch(&[a1]).unwrap();
    st.header_walk.origin = true;
    st.header_walk.base_hash = Some(gen);
    st.header_walk.base_height = 0;
    st.header_walk.base_work = hub.chain_work().unwrap().to_be_bytes();
    st.header_walk.tip.hash = Some(a4.block_hash());
    st.header_walk.tip.height = 4;
    st.header_walk.tip.height_wide = 4;
    st.header_walk.tip.work = [a1, a2, a3, a4]
        .iter()
        .fold(hub.chain_work().unwrap(), |w, h| w + h.work());
    st.header_walk.proven = true;
    st.header_walk
        .checkpoints
        .push(mark_checkpoint(a4.block_hash(), 4));
    st.header_walk.tip.milestone_hash = Some(a4.block_hash());
    hub.query
        .note_milestone_header(4, a4.block_hash().to_byte_array());
    st.record_height(a1.block_hash(), 1);
    st.height_to_hash.insert(1, a1.block_hash());
    st.ordered.push_back(a1.block_hash());
    st.ordered_set.insert(a1.block_hash());

    let before = hub.query.store().header_count();
    apply(&mut st, &hub, 0, vec![evil_h2, unlinked]);
    assert_eq!(
        hub.query.store().header_count(),
        before,
        "unlinked batch extending stored top must not be stored"
    );
    assert_eq!(
        hub.query.milestone_header_at(2),
        None,
        "unlinked batch must not populate milestone path"
    );
    assert!(!skips(&hub, 2, evil_h2.block_hash().as_byte_array()));

    let before_fork = hub.query.store().header_count();
    apply(&mut st, &hub, 0, vec![evil_h2, evil_h3, unlinked]);
    assert_eq!(
        hub.query.store().header_count(),
        before_fork,
        "unlinked fork batch must be dropped without storing prefix"
    );

    apply(&mut st, &hub, 0, vec![evil_h2]);
    assert_eq!(
        hub.query.milestone_header_at(2),
        None,
        "unproved short refill must not populate milestone path"
    );
    assert!(!skips(&hub, 2, evil_h2.block_hash().as_byte_array()));

    let (_dir2, mut hub2, gen2) = hw_hub("sec-p01-checkpoint-proves");
    let g1 = mine(gen2, 11);
    let g2 = mine(g1.block_hash(), 12);
    let g3 = mine(g2.block_hash(), 13);
    hub2.milestone = milestone(3, g3.block_hash(), floor);
    let (mut st2, _rx2) = single_slot_state(gen2);
    hub2.ensure_headers_batch(&[g1]).unwrap();
    st2.header_walk.origin = true;
    st2.header_walk.base_hash = Some(gen2);
    st2.header_walk.base_height = 0;
    st2.header_walk.base_work = hub2.chain_work().unwrap().to_be_bytes();
    st2.header_walk.tip.hash = Some(g3.block_hash());
    st2.header_walk.tip.height = 3;
    st2.header_walk.tip.height_wide = 3;
    st2.header_walk.tip.work = [g1, g2, g3]
        .iter()
        .fold(hub2.chain_work().unwrap(), |w, h| w + h.work());
    st2.header_walk.proven = true;
    st2.header_walk
        .checkpoints
        .push(mark_checkpoint(g3.block_hash(), 3));
    st2.header_walk.tip.milestone_hash = Some(g3.block_hash());
    hub2.query
        .note_milestone_header(3, g3.block_hash().to_byte_array());
    st2.record_height(g1.block_hash(), 1);
    st2.height_to_hash.insert(1, g1.block_hash());
    st2.ordered.push_back(g1.block_hash());
    st2.ordered_set.insert(g1.block_hash());

    apply(&mut st2, &hub2, 0, vec![g2, g3]);
    assert_eq!(
        hub2.query.milestone_header_at(2),
        Some(g2.block_hash().to_byte_array()),
        "checkpoint-proven refill must note milestone path"
    );
    assert!(skips(&hub2, 2, g2.block_hash().as_byte_array()));
}

#[test]
fn pre_proven_refill_restart_and_solicited_unlinked_stay_unproved() {
    let mut high_floor = [0u8; 32];
    high_floor[31] = 1;
    // Pre-proven short refill must not poison milestone path once the walk hits anchor.
    let (_dir3, mut hub3, gen3) = hw_hub("sec-p01-pre-proven-refill");
    let p1 = mine(gen3, 21);
    let p2 = mine(p1.block_hash(), 22);
    let p3 = mine(p2.block_hash(), 23);
    let p4 = mine(p3.block_hash(), 24);
    let p5 = mine(p4.block_hash(), 25);
    let evil2 = mine(p1.block_hash(), 97);
    hub3.milestone = milestone(5, p5.block_hash(), high_floor);
    let (mut st3, _rx3) = single_slot_state(gen3);
    apply(&mut st3, &hub3, 0, vec![p1]);
    fill_to_cap(&mut st3);
    assert!(send_getheaders(&mut st3, &hub3).unwrap());
    apply(&mut st3, &hub3, 0, vec![p2, p3]);
    st3.ordered.clear();
    st3.ordered_set.clear();
    st3.ordered.push_back(p1.block_hash());
    st3.ordered_set.insert(p1.block_hash());
    apply(&mut st3, &hub3, 0, vec![evil2]);
    assert_eq!(
        hub3.query.milestone_header_at(2),
        None,
        "pre-proven short refill must not note milestone path"
    );
    fill_to_cap(&mut st3);
    assert!(send_getheaders(&mut st3, &hub3).unwrap());
    apply(&mut st3, &hub3, 0, vec![p4, p5]);
    assert_eq!(
        hub3.query.milestone_header_at(2),
        None,
        "reaching anchor later must not validate an unproven short refill"
    );
    assert!(!skips(&hub3, 2, evil2.block_hash().as_byte_array()));
    assert!(
        skips(&hub3, 1, p1.block_hash().as_byte_array()),
        "proved ancestor below the lookahead must skip scripts"
    );

    // Restart / reseed with evil2 stored must not poison milestone path (both
    // when header.adopt already latched anchor and when saved before anchor).
    save_adopt(&mut st3, &hub3);
    let mut st3_re = IbdWorkState::new(Vec::new(), hub3.tip_hash(), hub3.tip_height());
    hub3.query.clear_milestone_path_above(0);
    assert!(restore_adopt(&mut st3_re, &hub3));
    rbitcoin_ibd::ibd::path::seed_work_path_from_store(&mut st3_re, &hub3);
    assert_eq!(
        hub3.query.milestone_header_at(2),
        None,
        "restart/reseed with latched anchor must not note unproven evil2"
    );
    assert!(!skips(&hub3, 2, evil2.block_hash().as_byte_array()));

    // Pre-anchor save: renote_stored_path with milestone_hash == None, then anchor reached.
    let (_dir4, mut hub4, gen4) = hw_hub("sec-p01-pre-anchor-restart");
    let q1 = mine(gen4, 31);
    let q2 = mine(q1.block_hash(), 32);
    let q3 = mine(q2.block_hash(), 33);
    let q4 = mine(q3.block_hash(), 34);
    let q_evil2 = mine(q1.block_hash(), 98);
    hub4.milestone = milestone(4, q4.block_hash(), high_floor);
    let (mut st4, _rx4) = single_slot_state(gen4);
    assert!(send_getheaders(&mut st4, &hub4).unwrap());
    apply(&mut st4, &hub4, 0, vec![q1]);
    fill_to_cap(&mut st4);
    assert!(send_getheaders(&mut st4, &hub4).unwrap());
    apply(&mut st4, &hub4, 0, vec![q2, q3]);
    st4.ordered.clear();
    st4.ordered_set.clear();
    st4.ordered.push_back(q1.block_hash());
    st4.ordered_set.insert(q1.block_hash());
    apply(&mut st4, &hub4, 0, vec![q_evil2]);
    save_adopt(&mut st4, &hub4);
    let mut st4_re = IbdWorkState::new(Vec::new(), hub4.tip_hash(), hub4.tip_height());
    hub4.query.clear_milestone_path_above(0);
    assert!(restore_adopt(&mut st4_re, &hub4));
    assert!(st4_re.header_walk.milestone_hash().is_none());
    rbitcoin_ibd::ibd::path::seed_work_path_from_store(&mut st4_re, &hub4);
    let (slot4, _rx4_re) = slot(0);
    st4_re.slots.push(slot4);
    fill_to_cap(&mut st4_re);
    assert!(send_getheaders(&mut st4_re, &hub4).unwrap());
    apply(&mut st4_re, &hub4, 0, vec![q4]);
    assert_eq!(
        hub4.query.milestone_header_at(2),
        None,
        "pre-anchor restart/reseed followed by anchor must not validate q_evil2"
    );
    assert!(!skips(&hub4, 2, q_evil2.block_hash().as_byte_array()));

    // Solicited unlinked reply retires the peer from the walk and clears reserved.
    let (_dir5, mut hub5, gen5) = hw_hub("sec-p01-solicited-unlinked");
    hub5.milestone = milestone(4, q4.block_hash(), high_floor);
    let (mut st5, _rx5) = single_slot_state(gen5);
    assert!(send_getheaders(&mut st5, &hub5).unwrap());
    st5.header_walk.reserved = Some(0);
    apply(&mut st5, &hub5, 0, vec![q1, q4]);
    assert!(
        st5.header_walk.walk_quiet.contains(&0),
        "solicited unlinked reply must quiet the peer"
    );
    assert_eq!(
        st5.header_walk.reserved, None,
        "solicited unlinked reply must clear reservation"
    );
}

#[test]
fn renote_far_anchor_notes_stored_chain_ascending() {
    let (_dir, mut hub, gen) = hw_hub("sec-p01-far-anchor-renote");
    let anchor_h = 300_000u32;
    let anchor = BlockHash::from_byte_array([0xab; 32]);
    let mut floor = [0u8; 32];
    floor[31] = 1;
    hub.milestone = milestone(anchor_h, anchor, floor);
    hub.query
        .note_milestone_header(anchor_h, anchor.to_byte_array());

    let (mut st, _rx) = single_slot_state(gen);
    let mut prev = gen;
    let mut headers = Vec::with_capacity(200);
    for h in 1u32..=200 {
        let hdr = mine(prev, h);
        prev = hdr.block_hash();
        st.record_height(prev, h);
        st.note_path_prev(prev, hdr.prev_blockhash);
        headers.push(hdr);
    }
    hub.ensure_headers_batch(&headers).unwrap();
    st.header_walk.checkpoints.push(mark_checkpoint(prev, 200));

    renote_stored_path(&st, &hub);
    assert_eq!(
        hub.query.milestone_header_at(1),
        Some(headers[0].block_hash().to_byte_array())
    );
    assert_eq!(
        hub.query.milestone_header_at(200),
        Some(prev.to_byte_array())
    );
    assert_eq!(
        hub.query.milestone_header_at(anchor_h),
        Some(anchor.to_byte_array())
    );
}

#[test]
fn blocks_inv_skips_header_store_when_height_index_lags() {
    let (_dir, hub, gen) = hw_hub("sec-p16-blocks-inv-ram");
    let (mut st, _rx) = single_slot_state(gen);
    st.hash_height.remove(&gen);
    hub.query.invalidate_height_by_hash_index();
    let before = rbitcoin_query::header_lookup_count();
    blocks_inv(&mut st, &hub, 0, vec![gen]);
    assert_eq!(
        rbitcoin_query::header_lookup_count(),
        before,
        "BlocksInv must not touch the header store when the RAM height index lags"
    );
}
