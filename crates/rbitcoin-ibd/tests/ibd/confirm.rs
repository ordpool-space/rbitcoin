//! `ibd::confirm` tests.
use bitcoin::hashes::Hash;
use bitcoin::BlockHash;
use std::sync::Arc;

use rbitcoin_ibd::ibd::confirm::{
    format_conf_q, format_queue_depth, format_stamp_reject_missing_prevout, inflight_prune_height,
    stamp_reject_operator_msg, write_drain_max_parts, write_queue_cap, AccountedHeap, ConfirmFeed,
    ConfirmPipelineSizes, ConfirmQueueDepths, ConfirmRejectClass, InflightRetain, RejectParent,
    CONFIRM_RUN_MAX_BLOCKS, INFLIGHT_PIN_FLOOR_BYTES, INFLIGHT_RETAIN_OWNED_LIMIT,
    INFLIGHT_RETAIN_STEP,
};

#[test]
fn confirm_row_is_ready_needs_every_arm() {
    use rbitcoin_ibd::ibd::confirm::confirm_row_is_ready;
    assert!(confirm_row_is_ready(5, true, 5, false));
    assert!(!confirm_row_is_ready(4, true, 5, false));
    assert!(!confirm_row_is_ready(5, true, 5, true));
    assert!(!confirm_row_is_ready(5, false, 5, false));
}

#[test]
fn missing_reject_parent_is_not_consensus_invalid() {
    use bitcoin::hashes::Hash;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("missing-reject-parent");
    hub.ensure_genesis().unwrap();
    let hash = bitcoin::BlockHash::from_byte_array([0x9e; 32]);
    let parent = RejectParent::from_lookup(&hub, hash);
    assert!(parent.hash.is_none());
    assert!(!parent.unreadable);
    let class = ConfirmRejectClass::ConsensusInvalid.trust_consensus(parent, hub.tip_hash());
    assert_eq!(class, ConfirmRejectClass::EngineFault);
    let io = RejectParent {
        hash: None,
        unreadable: true,
    };
    assert_eq!(
        ConfirmRejectClass::ConsensusInvalid.trust_consensus(io, hub.tip_hash()),
        ConfirmRejectClass::Cascade
    );
}

#[test]
fn index_startup_gap_matches_one_write_drain() {
    assert_eq!(
        rbitcoin_query::INDEX_STARTUP_GAP_HEIGHTS as usize,
        write_drain_max_parts(write_queue_cap()) * CONFIRM_RUN_MAX_BLOCKS
    );
}

use rbitcoin_primitives::Fk;
use rbitcoin_query::InFlight;
use rbitcoin_store::{OutputRecord, TxRecord};

fn test_pin(id: u64) -> rbitcoin_query::CreatePin {
    let mut txid = [0u8; 32];
    txid[..8].copy_from_slice(&id.to_le_bytes());
    rbitcoin_query::CreatePinInner::records(
        TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 0,
            output_count: 0,
        },
        vec![OutputRecord::unspent(1, vec![0x51])],
    )
}

/// Pins already above the 50 MiB floor: under 1 GiB, grow one step only when
/// the current prune would drop packs. Over 1 GiB, shrink one step. Exactly
/// 1 GiB holds. The floor does not add another 50 MiB on top of that room.
#[test]
fn owned_heap_steps_inflight_around_one_gib_only_when_a_prune_would_drop() {
    let mut retain = InflightRetain::default();
    let pins = INFLIGHT_PIN_FLOOR_BYTES + 1;
    let under = INFLIGHT_RETAIN_OWNED_LIMIT - 1;
    let over = INFLIGHT_RETAIN_OWNED_LIMIT + 1;
    assert_eq!(
        retain.observe(under, pins, false),
        0,
        "nothing to save does not extend the window"
    );
    assert_eq!(INFLIGHT_RETAIN_OWNED_LIMIT, 1_073_741_824);
    assert_eq!(INFLIGHT_PIN_FLOOR_BYTES, 50 * 1024 * 1024);
    assert_eq!(retain.observe(under, pins, true), INFLIGHT_RETAIN_STEP);
    assert_eq!(retain.extra(), INFLIGHT_RETAIN_STEP);
    assert_eq!(retain.observe(under, pins, true), INFLIGHT_RETAIN_STEP * 2);
    assert_eq!(retain.extra(), INFLIGHT_RETAIN_STEP * 2);
    assert_eq!(
        retain.observe(under, pins, false),
        INFLIGHT_RETAIN_STEP * 2,
        "a prune that already keeps every pack does not extend"
    );
    assert_eq!(
        retain.observe(INFLIGHT_RETAIN_OWNED_LIMIT, pins, true),
        INFLIGHT_RETAIN_STEP * 2,
        "exactly 1 GiB holds the window when pins already fill their room"
    );
    assert_eq!(retain.observe(over, pins, false), INFLIGHT_RETAIN_STEP);
    assert_eq!(retain.observe(over, pins, true), 0);
    assert_eq!(
        retain.observe(over, pins, true),
        0,
        "the window does not go negative"
    );
    assert_eq!(
        inflight_prune_height(Some(1_000), INFLIGHT_RETAIN_STEP * 2),
        Some(1_000 - INFLIGHT_RETAIN_STEP * 2)
    );

    let mut flight = InFlight::new();
    let pin = test_pin(1);
    flight.note_pins([(Fk(1), &pin)], Some(900));
    let at = inflight_prune_height(Some(1_000), 0);
    assert!(
        flight.has_tagged_below(at),
        "the default prune would drop the pack at 900"
    );
    let kept = inflight_prune_height(Some(1_000), INFLIGHT_RETAIN_STEP * 2);
    assert!(
        !flight.has_tagged_below(kept),
        "128 blocks of extra already covers height 900"
    );
    assert!(!flight.has_tagged_below(None));

    let heap = AccountedHeap {
        bq_bytes: 100,
        inflight_bytes: 200,
        wloc_bytes: 300,
        h2h_keys: 2,
        fence_runs: 3,
        wire_bytes: 400,
        fuse8_bytes: 5,
        mphf_g_bytes: 6,
        mphf_occ_bytes: 7,
        class_c_l2_bytes: 8,
        undrained_bytes: 9,
    };
    assert_eq!(
        heap.bytes(),
        100 + 200 + 300 + 2 * 48 + 3 * 16 + 400 + 5 + 6 + 7 + 8 + 9
    );
}

/// A full body queue still leaves 50 MiB for pins. A queue under 1 GiB lets
/// pins grow into the leftover, and stops at 1 GiB when that leftover is
/// already larger than 50 MiB.
#[test]
fn pin_cache_keeps_fifty_mib_when_the_queue_fills_the_line() {
    let floor = INFLIGHT_PIN_FLOOR_BYTES;
    let limit = INFLIGHT_RETAIN_OWNED_LIMIT;

    let mut full = InflightRetain::default();
    let low = floor - 1;
    assert_eq!(
        full.observe(limit + low, low, true),
        INFLIGHT_RETAIN_STEP,
        "pins under 50 MiB grow while the rest of the heap is already at 1 GiB"
    );
    assert_eq!(full.observe(limit + low, low, false), INFLIGHT_RETAIN_STEP);

    let mut at_floor = InflightRetain {
        extra: INFLIGHT_RETAIN_STEP,
    };
    assert_eq!(
        at_floor.observe(limit + floor, floor, true),
        INFLIGHT_RETAIN_STEP,
        "50 MiB of pins holds when the queue fills the line"
    );

    let mut over_floor = InflightRetain {
        extra: INFLIGHT_RETAIN_STEP * 2,
    };
    let high = floor + 1;
    assert_eq!(
        over_floor.observe(limit + high, high, false),
        INFLIGHT_RETAIN_STEP,
        "pins over 50 MiB shrink back toward the floor"
    );

    let mut tight = InflightRetain::default();
    let room = 10 * 1024 * 1024;
    let non_pin = limit - room;
    assert!(room < floor);
    assert_eq!(
        tight.observe(non_pin + room, room, true),
        INFLIGHT_RETAIN_STEP,
        "a leftover under 50 MiB still grows pins toward the floor"
    );
    tight.extra = INFLIGHT_RETAIN_STEP;
    assert_eq!(
        tight.observe(non_pin + floor, floor, true),
        INFLIGHT_RETAIN_STEP,
        "pins stop at 50 MiB when the leftover is smaller"
    );

    let mut open = InflightRetain::default();
    let queue = 100 * 1024 * 1024;
    let pin_fill = limit - queue;
    assert!(pin_fill > floor);
    open.extra = INFLIGHT_RETAIN_STEP;
    assert_eq!(
        open.observe(limit, pin_fill, true),
        INFLIGHT_RETAIN_STEP,
        "a small queue does not add 50 MiB on top of the 1 GiB line"
    );
    assert_eq!(
        open.observe(limit + 1, pin_fill + 1, true),
        0,
        "pins over the leftover shrink, the same as a heap over 1 GiB"
    );
    let mut growing = InflightRetain::default();
    assert_eq!(
        growing.observe(queue + 1024, 1024, true),
        INFLIGHT_RETAIN_STEP,
        "under 1 GiB, a prune that would drop packs still extends the window"
    );
    assert_eq!(
        growing.observe(queue + 1024, 1024, false),
        INFLIGHT_RETAIN_STEP
    );
}

/// Pack stays until a later wave snapshots drain+fence past its height (not pack height alone).
#[test]
fn prune_inflight_drops_below_wave_drain_fence_keeps_equal() {
    let mut log = InFlight::new();
    let pins: Vec<_> = (85u64..=100).map(|id| (Fk(id), test_pin(id))).collect();
    log.note_pins(pins.iter().map(|(f, p)| (*f, p)), Some(10));
    log.prune_below_height(Some(9));
    assert_eq!(log.entry_count(), 16, "noted 9: height 10 is not below");
    log.prune_below_height(Some(10));
    assert_eq!(
        log.entry_count(),
        16,
        "equality keeps (drop is strictly below)"
    );
    log.prune_below_height(Some(11));
    assert_eq!(log.pack_count(), 0);
}

#[test]
fn note_archived_creates_from_pairs_does_not_need_store() {
    use rbitcoin_ibd::ibd::confirm::LoadAheadState;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("note-archived-pairs");
    hub.ensure_genesis().unwrap();
    let mut st = LoadAheadState::new(&hub);
    let tid = [7u8; 32];
    let last = [3u8; 32];
    st.note_archived_creates(vec![(tid, Fk(9))], Some((4, last)));
    assert_eq!(st.in_flight.get_create_fk(&tid), Some(Fk(9)));
    assert_eq!(st.last_loaded, Some((4, last)));
    assert_eq!(st.next_tx_start, 10);

    let start = st.next_tx_start;
    st.note_archived_creates(Vec::new(), Some((5, [8u8; 32])));
    assert_eq!(
        st.in_flight.get_create_fk(&tid),
        Some(Fk(9)),
        "empty pairs must not invent or drop identity"
    );
    assert_eq!(st.next_tx_start, start);
    assert_eq!(
        st.last_loaded,
        Some((4, last)),
        "header_txs hole (no pairs) must not advance last_loaded"
    );
}

/// Load publishes the in-flight pins for the perf line after a prune and
/// after a clear: the estimate and the maps' heap past it.
#[test]
fn load_publishes_the_pins_after_a_prune_and_a_clear() {
    use rbitcoin_ibd::ibd::confirm::{ConfirmQueueDepths, LoadAheadState};
    use rbitcoin_query::process_mem_stats::PinMeter;
    static METER: PinMeter = PinMeter::new();

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("publish-pins");
    hub.ensure_genesis().unwrap();
    let mut st = LoadAheadState::new(&hub);
    st.pins = &METER;
    let p = test_pin(42);
    st.in_flight.note_pins([(Fk(42), &p)], Some(1));
    st.drop_inflight_below(Some(100), Some(100), &hub, &ConfirmQueueDepths::new());
    let published = (
        st.in_flight.size_snapshot().2,
        st.in_flight.map_bytes_past_estimate(),
    );
    assert_eq!(METER.load(), published);
    assert!(published.1 > 0, "the maps keep their buckets after a prune");

    st.in_flight.note_pins([(Fk(43), &test_pin(43))], Some(2));
    st.clear_all(&hub);
    assert_eq!(METER.load(), (0, 0));
}

/// Load keeps packs inside a newly grown retain window (`<= hi`), never prunes
/// above the lookup wave's floor when `InflightRetain` shrinks, and publishes
/// the updated retain window for subsequent lookup waves.
#[test]
fn drop_inflight_below_prunes_at_wave_floor_and_publishes_next_retain_extra() {
    use rbitcoin_ibd::ibd::confirm::{ConfirmQueueDepths, LoadAheadState};
    use std::sync::atomic::Ordering;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("retain-publish");
    hub.ensure_genesis().unwrap();
    let mut st = LoadAheadState::new(&hub);
    for (id, h) in [(10u64, 10u32), (50, 50), (90, 90), (120, 120)] {
        let p = test_pin(id);
        st.in_flight.note_pins([(Fk(id), &p)], Some(h));
    }

    // Retain grows 0 -> 64 at drain/floor 100, so packs >= 36 stay instead of
    // being evicted prematurely while height 10 (< 36) is pruned.
    st.drop_inflight_below(Some(100), Some(100), &hub, &ConfirmQueueDepths::new());
    assert!(st.in_flight.get_out(10).is_none());
    assert!(st.in_flight.get_out(50).is_some());
    assert!(st.in_flight.get_out(90).is_some());
    assert!(st.in_flight.get_out(120).is_some());
    assert_eq!(
        st.retain_extra.load(Ordering::Acquire),
        INFLIGHT_RETAIN_STEP,
        "load publishes the stepped retain window for subsequent waves"
    );

    // Even when the governor shrinks `extra` (128 -> 64, desired = 208 - 64 = 144),
    // a wave already carrying floor 80 keeps every pack >= 80 (`min(144, 80) = 80`)
    // so queued waves stay matched to in-flight.
    st.retain.extra = INFLIGHT_RETAIN_STEP * 2;
    st.retain_extra
        .store(INFLIGHT_RETAIN_STEP * 2, Ordering::Release);
    st.in_flight.approx_bytes = INFLIGHT_RETAIN_OWNED_LIMIT + 1;
    st.drop_inflight_below(Some(208), Some(80), &hub, &ConfirmQueueDepths::new());
    assert!(st.in_flight.get_out(50).is_none());
    assert!(st.in_flight.get_out(90).is_some());
    assert!(st.in_flight.get_out(120).is_some());
    assert_eq!(
        st.retain_extra.load(Ordering::Acquire),
        INFLIGHT_RETAIN_STEP,
        "governor steps down for later waves without breaking queued waves"
    );
}

/// Wave 1 with drain 1000 grows `extra` to one step (64) and prunes at 936,
/// leaving pack 950 resident. A second under-allowance drop while drain stays
/// at 1000 must leave `extra` at 64 (not ratchet to 128), and a later higher
/// drain must slide the prune height up.
#[test]
fn second_under_allowance_drop_at_same_floor_does_not_ratchet_retain() {
    use rbitcoin_ibd::ibd::confirm::{ConfirmQueueDepths, LoadAheadState};
    use std::sync::atomic::Ordering;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("retain-no-ratchet");
    hub.ensure_genesis().unwrap();
    let mut st = LoadAheadState::new(&hub);
    for (id, h) in [(900u64, 900u32), (950, 950), (1020, 1020), (1100, 1100)] {
        let p = test_pin(id);
        st.in_flight.note_pins([(Fk(id), &p)], Some(h));
    }

    st.drop_inflight_below(Some(1000), Some(1000), &hub, &ConfirmQueueDepths::new());
    assert!(st.in_flight.get_out(900).is_none());
    assert!(st.in_flight.get_out(950).is_some());
    assert_eq!(
        st.retain_extra.load(Ordering::Acquire),
        INFLIGHT_RETAIN_STEP
    );

    // Lookup clamps `max(1000, 1000 - 64) = 1000` while drain has not moved.
    // `would_drop` checks `1000 - 64 = 936`, so pack 950 does not ratchet `extra`.
    st.drop_inflight_below(Some(1000), Some(1000), &hub, &ConfirmQueueDepths::new());
    assert_eq!(
        st.retain_extra.load(Ordering::Acquire),
        INFLIGHT_RETAIN_STEP,
        "second drop at unchanged drain/floor must not ratchet extra"
    );
    assert!(st.in_flight.get_out(950).is_some());

    // Once drain advances to 1150 (floor = 1086) at the allowance, prune slides
    // up to 1086 and drops packs 950 and 1020 while keeping 1100.
    st.in_flight.approx_bytes = INFLIGHT_RETAIN_OWNED_LIMIT;
    let queues = ConfirmQueueDepths::new();
    let room = INFLIGHT_RETAIN_OWNED_LIMIT
        .saturating_sub(rbitcoin_ibd::ibd::confirm::AccountedHeap::from_hub(&hub, 0, 0, 0).bytes());
    st.in_flight.approx_bytes = room;
    st.drop_inflight_below(Some(1150), Some(1086), &hub, &queues);
    assert_eq!(
        st.retain_extra.load(Ordering::Acquire),
        INFLIGHT_RETAIN_STEP
    );
    assert!(st.in_flight.get_out(950).is_none());
    assert!(st.in_flight.get_out(1020).is_none());
    assert!(st.in_flight.get_out(1100).is_some());
}

/// Drain can lead fence; tip prune must still keep the unconfirmed height.
#[test]
fn prune_inflight_keeps_unconfirmed_after_occupied_jumps() {
    let mut log = InFlight::new();
    let p = test_pin(42);
    log.note_pins([(Fk(42), &p)], Some(1));
    log.prune_below_height(Some(0));
    assert!(
        log.get_create_fk(&p.tx().txid).is_some(),
        "occupied/fence lag must not drop height > tip"
    );
}

fn bh(b: u8) -> BlockHash {
    BlockHash::from_byte_array([b; 32])
}

/// Contiguous feed claim from `expect`, optional skip of already-confirmed.
fn claim_feed_run(
    expect: u32,
    max: usize,
    claim_hi: u32,
    feed_has: impl Fn(u32) -> bool,
    already_confirmed: impl Fn(u32) -> bool,
) -> Vec<u32> {
    let mut run = Vec::with_capacity(max.min(32));
    let mut h = expect;
    while run.len() < max && h <= claim_hi {
        if !feed_has(h) {
            break;
        }
        if already_confirmed(h) {
            h = h.saturating_add(1);
            continue;
        }
        run.push(h);
        h = h.saturating_add(1);
    }
    run
}

/// Offline mirror of online pack: prefix length under soft inputs + hard blocks.
fn pack_confirm_run_len(
    input_counts: &[u32],
    soft_max_inputs: u32,
    hard_max_blocks: usize,
) -> usize {
    if input_counts.is_empty() || hard_max_blocks == 0 {
        return 0;
    }
    let mut sum = 0u32;
    let mut n = 0usize;
    for &c in input_counts {
        sum = sum.saturating_add(c);
        n += 1;
        if rbitcoin_ibd::ibd::confirm::pack_stop_after(sum, n, soft_max_inputs, hard_max_blocks) {
            break;
        }
    }
    n.max(1).min(input_counts.len())
}

#[test]
fn pack_confirm_run_len_policy() {
    use rbitcoin_ibd::ibd::confirm::{CONFIRM_BATCH_INPUTS_DEFAULT, CONFIRM_RUN_MAX_BLOCKS};
    assert_eq!(pack_confirm_run_len(&[10, 10, 10], 8000, 144), 3);
    // Soft overshoot: include crossing block then stop.
    // 7990 + 100 = 8090 > 8000 → n=2
    assert_eq!(pack_confirm_run_len(&[7990, 100, 50], 8000, 144), 2);
    assert_eq!(pack_confirm_run_len(&[50_000, 10], 8000, 144), 1);
    let ones = vec![1u32; 200];
    assert_eq!(
        pack_confirm_run_len(&ones, CONFIRM_BATCH_INPUTS_DEFAULT, CONFIRM_RUN_MAX_BLOCKS),
        CONFIRM_RUN_MAX_BLOCKS
    );
    assert_eq!(pack_confirm_run_len(&[], 8000, 144), 0);
    // Exactly at soft: sum==soft continues? policy is sum > soft stop after take.
    // 4000+4000=8000 not > 8000 → can take more if present
    assert_eq!(pack_confirm_run_len(&[4000, 4000, 1], 8000, 144), 3);
    assert_eq!(pack_confirm_run_len(&[4000, 4000, 1, 1], 8000, 144), 3);
}

#[test]
fn split_wave_into_load_batches_is_eight_by_8000() {
    use rbitcoin_ibd::ibd::confirm::{
        split_wave_into_load_batches_kind, CONFIRM_BATCH_INPUTS_DEFAULT, CONFIRM_RUN_MAX_BLOCKS,
        LOAD_QUEUE_CAP_DEFAULT,
    };
    assert_eq!(LOAD_QUEUE_CAP_DEFAULT, 14);
    assert_eq!(
        rbitcoin_ibd::ibd::confirm::confirm_queue_caps().load,
        LOAD_QUEUE_CAP_DEFAULT
    );
    assert_eq!(
        rbitcoin_ibd::ibd::confirm::load_queue_cap(),
        LOAD_QUEUE_CAP_DEFAULT
    );
    assert!(rbitcoin_ibd::ibd::confirm::LoadBatch {
        items: vec![],
        parent_ids: None,
        drop_inflight_below: None,
        drop_inflight_floor: None,
        epoch: 0,
        gen: 0,
    }
    .items
    .is_empty());
    // 8 × 8001 inputs (each block overshoots 8000) → 8 batches of one.
    let wave: Vec<u32> = vec![8001; 8];
    let parts = split_wave_into_load_batches_kind(
        &wave,
        &[],
        CONFIRM_BATCH_INPUTS_DEFAULT,
        CONFIRM_RUN_MAX_BLOCKS,
    );
    assert_eq!(parts, vec![1, 1, 1, 1, 1, 1, 1, 1]);
    // Exactly 8000 does not stop; two 8000-input blocks are one batch.
    assert_eq!(
        split_wave_into_load_batches_kind(&[8000, 8000], &[], 8000, 144),
        vec![2]
    );
    // Empty / single megablock.
    assert!(split_wave_into_load_batches_kind(&[], &[], 8000, 144).is_empty());
    assert_eq!(
        split_wave_into_load_batches_kind(&[50_000], &[], 8000, 144),
        vec![1]
    );
    // 144 thin blocks then 144 more → two hard-cap batches.
    let thin = vec![1u32; 288];
    assert_eq!(
        split_wave_into_load_batches_kind(&thin, &[], 8000, 144),
        vec![144, 144]
    );
}

#[test]
fn split_wave_into_load_batches_stops_at_has_body_change() {
    use rbitcoin_ibd::ibd::confirm::split_wave_into_load_batches_kind;
    // Crash prefix already-bodied, suffix need-body: two batches.
    let counts = [1u32, 1, 1, 1, 1];
    let has_body = [true, true, false, false, false];
    assert_eq!(
        split_wave_into_load_batches_kind(&counts, &has_body, 8000, 144),
        vec![2, 3]
    );
    // Kind flip inside an 8000-input pack still splits (do not glue kinds).
    assert_eq!(
        split_wave_into_load_batches_kind(&[4000, 4000], &[true, false], 8000, 144),
        vec![1, 1]
    );
    // Homogeneous still packs on input cap only.
    assert_eq!(
        split_wave_into_load_batches_kind(&[8000, 8000], &[false, false], 8000, 144),
        vec![2]
    );
    assert!(split_wave_into_load_batches_kind(&[], &[], 8000, 144).is_empty());
    assert_eq!(
        split_wave_into_load_batches_kind(&[50_000], &[true], 8000, 144),
        vec![1]
    );
}

#[test]
fn last_sent_load_batch_carries_wave_drain_fence() {
    use rbitcoin_ibd::ibd::confirm::{load_batches_from_wave, split_wave_into_load_batches_kind};
    use rbitcoin_query::{BatchParentIds, ResolvedWire, TxPrecompute};
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let pres: Arc<[TxPrecompute]> = genesis
        .txdata
        .iter()
        .map(TxPrecompute::from_tx)
        .collect::<Vec<_>>()
        .into();
    let mk = |h: u32| {
        (
            h,
            [h as u8; 32],
            ResolvedWire::new(Arc::new(genesis.clone()), Arc::clone(&pres)),
        )
    };
    let items: Vec<_> = (1..=5).map(mk).collect();
    let parts = split_wave_into_load_batches_kind(&[1, 1, 1, 1, 1], &[], 2, 2);
    assert_eq!(parts, vec![2, 2, 1]);
    let empty_ids = BatchParentIds::default();
    let batches = load_batches_from_wave(&items, &parts, 14, &empty_ids, Some(40), Some(30));
    assert_eq!(batches.len(), 3);
    assert!(batches[0].drop_inflight_below.is_none());
    assert!(batches[0].drop_inflight_floor.is_none());
    assert!(batches[1].drop_inflight_below.is_none());
    assert!(batches[1].drop_inflight_floor.is_none());
    assert_eq!(batches[2].drop_inflight_below, Some(40));
    assert_eq!(batches[2].drop_inflight_floor, Some(30));
    assert_eq!(batches[0].items.len(), 2);
    assert_eq!(batches[2].items.len(), 1);
    assert!(batches.iter().all(|b| b.parent_ids.is_some()));

    let truncated = load_batches_from_wave(&items, &parts, 2, &empty_ids, Some(7), Some(5));
    assert_eq!(truncated.len(), 2, "remaining loadq slots cap sent batches");
    assert!(truncated[0].drop_inflight_below.is_none());
    assert!(truncated[0].drop_inflight_floor.is_none());
    assert_eq!(
        truncated[1].drop_inflight_below,
        Some(7),
        "last sent batch of a truncated wave still carries the snapshot"
    );
    assert_eq!(truncated[1].drop_inflight_floor, Some(5));

    let unmarked = load_batches_from_wave(&items, &parts, 14, &empty_ids, None, None);
    assert!(unmarked.last().unwrap().drop_inflight_below.is_none());
    assert!(unmarked.last().unwrap().drop_inflight_floor.is_none());
}

#[test]
fn marked_load_batch_drops_inflight_below_after_read() {
    let mut log = InFlight::new();
    let a = test_pin(10);
    let b = test_pin(50);
    log.note_pins([(Fk(10), &a)], Some(5));
    log.note_pins([(Fk(50), &b)], Some(20));
    log.prune_below_height(None);
    assert_eq!(log.pack_count(), 2, "unmarked batch does not drop");
    log.prune_below_height(Some(10));
    assert!(
        log.get_create_fk(&a.tx().txid).is_none(),
        "height 5 is below noted 10 after last-batch in-flight read"
    );
    assert!(
        log.get_create_fk(&b.tx().txid).is_some(),
        "height 20 stays until a later wave snapshots past it"
    );
}

#[test]
fn load_recv_is_lookup_order() {
    use rbitcoin_ibd::ibd::confirm::LoadBatch;
    use rbitcoin_query::{ResolvedWire, TxPrecompute};
    use std::sync::mpsc;
    use std::sync::Arc;
    let (tx, rx) = mpsc::sync_channel::<LoadBatch>(8);
    let mk = |h: u32| {
        let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
        let pres: Arc<[TxPrecompute]> = genesis
            .txdata
            .iter()
            .map(TxPrecompute::from_tx)
            .collect::<Vec<_>>()
            .into();
        (h, [h as u8; 32], ResolvedWire::new(Arc::new(genesis), pres))
    };
    tx.send(LoadBatch {
        items: vec![mk(1), mk(2)],
        parent_ids: None,
        drop_inflight_below: None,
        drop_inflight_floor: None,
        epoch: 0,
        gen: 0,
    })
    .unwrap();
    tx.send(LoadBatch {
        items: vec![mk(3)],
        parent_ids: None,
        drop_inflight_below: Some(7),
        drop_inflight_floor: None,
        epoch: 0,
        gen: 0,
    })
    .unwrap();
    let a = rx.recv().unwrap();
    let b = rx.recv().unwrap();
    assert_eq!(a.items[0].0, 1);
    assert_eq!(a.items[1].0, 2);
    assert!(a.drop_inflight_below.is_none());
    assert_eq!(b.items[0].0, 3);
    assert_eq!(b.drop_inflight_below, Some(7));
}

#[test]
fn load_stamp_items_keep_pres() {
    use rbitcoin_ibd::ibd::confirm::{load_stamp_items, LoadBatch};
    use rbitcoin_query::{ResolvedWire, TxPrecompute};
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let pres: Arc<[TxPrecompute]> = genesis
        .txdata
        .iter()
        .map(TxPrecompute::from_tx)
        .collect::<Vec<_>>()
        .into();
    let lb = LoadBatch {
        items: vec![(
            1,
            [1u8; 32],
            ResolvedWire::new(Arc::new(genesis), Arc::clone(&pres)),
        )],
        parent_ids: None,
        drop_inflight_below: None,
        drop_inflight_floor: None,
        epoch: 0,
        gen: 0,
    };
    let items = load_stamp_items(lb.items.into_iter().map(|(h, _, w)| (h, w.block, w.pres)));
    assert_eq!(items.len(), 1);
    let got = items[0].2.as_ref().expect("load must pass lookup pres");
    assert!(
        Arc::ptr_eq(got, &pres),
        "stamp input must keep the LoadBatch pres Arc"
    );
}

#[test]
fn lookup_blocks_when_loadq_full() {
    use rbitcoin_ibd::ibd::confirm::{LoadBatch, LOAD_QUEUE_CAP_DEFAULT};
    use std::sync::mpsc;
    let (tx, rx) = mpsc::sync_channel::<LoadBatch>(LOAD_QUEUE_CAP_DEFAULT);
    for _ in 0..LOAD_QUEUE_CAP_DEFAULT {
        tx.send(LoadBatch {
            items: vec![],
            parent_ids: None,
            drop_inflight_below: None,
            drop_inflight_floor: None,
            epoch: 0,
            gen: 0,
        })
        .unwrap();
    }
    assert!(
        tx.try_send(LoadBatch {
            items: vec![],
            parent_ids: None,
            drop_inflight_below: None,
            drop_inflight_floor: None,
            epoch: 0,
            gen: 0,
        })
        .is_err(),
        "9th send must wait / fail while loadq is full"
    );
    let _ = rx.recv().unwrap();
    tx.send(LoadBatch {
        items: vec![],
        parent_ids: None,
        drop_inflight_below: None,
        drop_inflight_floor: None,
        epoch: 0,
        gen: 0,
    })
    .unwrap();
}

/// The lookup set's bytes are a gauge on the pipeline snapshot, which is
/// where the load thread reads them for the accounted heap.
#[test]
fn pipeline_snapshot_carries_the_lookup_set_bytes() {
    let q = ConfirmQueueDepths::new();
    assert_eq!(q.content_snap().undrained_bytes, 0);
    q.note_undrained_bytes(4_096);
    assert_eq!(q.content_snap().undrained_bytes, 4_096);
    q.note_undrained_bytes(1_024);
    assert_eq!(
        q.content_snap().undrained_bytes,
        1_024,
        "the last wave replaces the figure"
    );
}

/// One block through the confirm engine. The lookup thread reports the heap
/// of its undrained-creates set by the time the block has connected.
#[test]
fn the_engine_reports_the_lookup_set_heap() {
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::confirm::{spawn_confirm_engine, ConfirmEvent};
    use rbitcoin_ibd::ibd::status::LoopStats;
    use std::sync::atomic::AtomicU32;
    use std::sync::mpsc::{channel, RecvTimeoutError};
    use std::time::{Duration, Instant};

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("lookup-set-heap");
    hub.query.enter_direct_index_mode().unwrap();
    let hub = Arc::new(hub);
    hub.ensure_genesis().unwrap();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let b1 = mine_empty_regtest(genesis.block_hash(), genesis.header.time + 600, 1);

    let feed = Arc::new(ConfirmFeed::new());
    let (ev_tx, ev_rx) = channel();
    let (engine, queues) = spawn_confirm_engine(
        Arc::clone(&hub),
        Arc::clone(&feed),
        ev_tx,
        Arc::new(AtomicU32::new(0)),
        Arc::new(LoopStats::default()),
    );
    assert_eq!(queues.content_snap().undrained_bytes, 0);
    hub.query
        .block_queue_enqueue(
            1,
            b1.block_hash().to_byte_array(),
            1,
            &bitcoin::consensus::serialize(&b1),
        )
        .unwrap();
    feed.note(1, b1.block_hash());
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match ev_rx.recv_timeout(Duration::from_millis(5)) {
            Ok(ConfirmEvent::Accepted { hash, .. }) => {
                assert_eq!(hash, b1.block_hash());
                break;
            }
            Ok(ConfirmEvent::Reject { height, err, .. }) => {
                panic!("confirm reject @{height}: {err}")
            }
            Err(RecvTimeoutError::Timeout) => {
                assert!(Instant::now() < deadline, "block 1 did not connect")
            }
            Err(RecvTimeoutError::Disconnected) => panic!("confirm engine exited"),
        }
    }
    let reported = queues.content_snap().undrained_bytes;
    feed.request_stop();
    feed.notify();
    let _ = engine.join();

    assert!(reported > 0, "lookup decoded block 1 and reported its set");
}

/// Parent entry meters accumulate and drain with send/recv (no budget gate).
#[test]
fn pipeline_parents_meter_prep_and_write() {
    let q = ConfirmQueueDepths::new();
    q.send_script(2, 1_000, 50, || Ok::<(), ()>(())).unwrap();
    q.send_write(3, 2_000, 80, || Ok::<(), ()>(())).unwrap();
    let c = q.content_snap();
    assert_eq!(c.script_parents, 50);
    assert_eq!(c.write_parents, 80);
    assert_eq!(c.parents_total(), 130);
    q.note_script_recv(2, 1_000, 50);
    q.note_write_recv(3, 2_000, 80);
    let c2 = q.content_snap();
    assert_eq!(c2.parents_total(), 0);
    q.note_write_recv(1, 1, 99);
    assert_eq!(q.content_snap().write_parents, 0);
}

/// Contiguous claim + skip already-confirmed (pure claim helper).
#[test]
fn claim_feed_wave_and_skip_confirmed() {
    let run = claim_feed_run(101, 32, 200, |h| (101..101 + 40).contains(&h), |_| false);
    assert_eq!(run.len(), 32);
    assert_eq!(run[0], 101);
    assert_eq!(*run.last().unwrap(), 132);
    let run = claim_feed_run(
        10,
        32,
        200,
        |h| (10..=50).contains(&h),
        |h| h == 10 || h == 11,
    );
    assert_eq!(run.first().copied(), Some(12));
    assert_eq!(run.len(), 32);
}

/// requeue_wire after empty load must clear inflight (Ok(None) leak regression).
#[test]
fn requeue_clears_inflight_so_tip_can_retry() {
    let feed = ConfirmFeed::new();
    feed.note(87, bh(1));
    feed.note(88, bh(2));
    {
        let mut g = feed.inner.lock().unwrap();
        g.ready.remove(&87);
        g.ready.remove(&88);
        g.inflight.insert(87);
        g.inflight.insert(88);
    }
    feed.requeue_wire(&[(87, bh(1)), (88, bh(2))]);
    let g = feed.inner.lock().unwrap();
    assert!(!g.inflight.contains(&87));
    assert!(!g.inflight.contains(&88));
    assert!(g.ready.contains_key(&87));
    assert!(g.ready.contains_key(&88));
}

/// The receiving stage can take a batch and count it out before the sender's
/// `send` returns. Each `send` closure here plays that receiver. Every depth
/// and size must come back to zero, not keep the lost decrement as a +1.
#[test]
fn queue_depth_counts_a_batch_before_the_receiver_can_take_it() {
    let empty = format!("{:?}", ConfirmPipelineSizes::default());
    let q = ConfirmQueueDepths::new();
    q.send_load(3, 300, || {
        q.note_load_recv(3, 300);
        Ok::<(), ()>(())
    })
    .unwrap();
    q.send_script(2, 200, 20, || {
        q.note_script_recv(2, 200, 20);
        Ok::<(), ()>(())
    })
    .unwrap();
    q.send_write(1, 100, 10, || {
        q.note_write_recv(1, 100, 10);
        Ok::<(), ()>(())
    })
    .unwrap();
    assert_eq!(format!("{:?}", q.content_snap()), empty);

    // A failed send leaves nothing counted.
    assert_eq!(q.send_load(3, 300, || Err(())), Err(()));
    assert_eq!(q.send_script(2, 200, 20, || Err(())), Err(()));
    assert_eq!(q.send_write(1, 100, 10, || Err(())), Err(()));
    assert_eq!(format!("{:?}", q.content_snap()), empty);
}

#[test]
fn queue_hwm_tracks_max_depth() {
    let q = ConfirmQueueDepths::new();
    q.send_script(32, 1, 0, || Ok::<(), ()>(())).unwrap();
    q.send_script(32, 1, 0, || Ok::<(), ()>(())).unwrap();
    assert_eq!(q.snap().1, 2);
    q.note_script_recv(32, 1, 0);
    assert_eq!(q.snap().1, 1);
    let (sh, wh) = q.sample_hwm_and_reset();
    assert_eq!(sh, 2, "hwm keeps max even after recv");
    assert_eq!(wh, 0);
    let (sh2, _) = q.sample_hwm_and_reset();
    assert_eq!(sh2, 0, "hwm resets each sample window");
}

/// A snapshot taken while another thread counts batches in and out shows
/// each queue's batches, blocks, bytes and parents from one event. Every
/// batch here is 1 block of `WIRE` bytes with `PARENTS` parents, so each
/// field is a fixed multiple of that queue's batch count. The writer runs
/// until the reader has taken `RACED` snapshots during which the writer
/// finished a round, so a run where the two never overlap fails.
#[test]
fn queue_depth_snapshot_is_one_event_per_queue() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};
    const WIRE: usize = 1_000;
    const PARENTS: usize = 7;
    const RACED: usize = 20_000;
    let q = ConfirmQueueDepths::new();
    let done = AtomicBool::new(false);
    let rounds = AtomicUsize::new(0);
    let deadline = Instant::now() + Duration::from_secs(30);
    let (torn, raced) = std::thread::scope(|s| {
        s.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                q.send_load(1, WIRE, || Ok::<(), ()>(())).unwrap();
                q.send_script(1, WIRE, PARENTS, || Ok::<(), ()>(()))
                    .unwrap();
                q.send_write(1, WIRE, PARENTS, || Ok::<(), ()>(())).unwrap();
                q.note_load_recv(1, WIRE);
                q.note_script_recv(1, WIRE, PARENTS);
                q.note_write_recv(1, WIRE, PARENTS);
                rounds.fetch_add(1, Ordering::Relaxed);
            }
        });
        let consistent = |c: &ConfirmPipelineSizes| {
            c.load_blocks == c.load_batches
                && c.load_wire_bytes == c.load_batches * WIRE
                && c.script_blocks == c.script_batches
                && c.script_wire_bytes == c.script_batches * WIRE
                && c.script_parents == c.script_batches * PARENTS
                && c.write_blocks == c.write_batches
                && c.write_wire_bytes == c.write_batches * WIRE
                && c.write_parents == c.write_batches * PARENTS
        };
        let mut raced = 0usize;
        let mut torn = None;
        while raced < RACED && Instant::now() < deadline {
            let before = rounds.load(Ordering::Relaxed);
            let c = q.content_snap();
            if !consistent(&c) {
                torn = Some(c);
                break;
            }
            if rounds.load(Ordering::Relaxed) != before {
                raced += 1;
            }
        }
        done.store(true, Ordering::Relaxed);
        (torn, raced)
    });
    assert!(torn.is_none(), "snapshot mixed two events: {torn:?}");
    assert_eq!(raced, RACED, "the writer and the reader did not overlap");
}

#[test]
fn thr_stats_add_is_local() {
    use rbitcoin_ibd::ibd::confirm::confirm_thr_stats;
    use std::time::Duration;
    let stats = rbitcoin_query::ConfirmStats::default();
    confirm_thr_stats::add_write_work(&stats, Duration::from_millis(5));
    confirm_thr_stats::add_write_work(&stats, Duration::from_millis(20));
    let w = stats.take_window();
    assert!(w.thr_write_work_ns >= 25_000_000);
    confirm_thr_stats::add_write_work(&stats, Duration::ZERO);
    assert_eq!(
        stats.take_window().thr_write_work_ns,
        0,
        "zero duration is a no-op"
    );
    assert_eq!(
        confirm_thr_stats::script_work_from_verify_ns(2_000),
        Duration::from_nanos(2_000)
    );
    assert_eq!(confirm_thr_stats::stage_wall_ns(100, 180), 180);
    assert_eq!(confirm_thr_stats::stage_wall_ns(180, 100), 180);
    assert_ne!(
        confirm_thr_stats::stage_wall_ns(100, 180),
        100u64.saturating_add(180),
        "stage wall is the later completion, not the sum"
    );
}

#[test]
fn stamp_reject_names_leftover_unresolved() {
    let msg =
        stamp_reject_operator_msg("missing prevout", &rbitcoin_query::ConfirmStats::default());
    assert!(msg.contains("missing prevout"), "{msg}");
    assert!(
        !msg.contains("corrupt"),
        "a missing prevout must not tell the operator to wipe the store: {msg}"
    );
    assert_eq!(
        stamp_reject_operator_msg(
            "unexpected previous header",
            &rbitcoin_query::ConfirmStats::default(),
        ),
        "unexpected previous header"
    );
}

/// A stamp miss names the missing prevout so the operator can look it up.
/// `corrupt` is the store-wipe wording and must not appear.
#[test]
fn stamp_reject_names_union_miss_txid() {
    let mut raw = [0u8; 32];
    raw[0] = 0xab;
    raw[31] = 0xcd;
    let msg =
        format_stamp_reject_missing_prevout(1914, 1913, 1, Some(raw), true, Some("head"), 0, false);
    assert!(msg.contains("missing prevout"), "{msg}");
    assert!(!msg.contains("corrupt"), "{msg}");
    let disp = rbitcoin_primitives::display_hash_hex(raw);
    assert!(
        msg.contains(&disp),
        "operator line must name display txid {disp}: {msg}"
    );
}

/// note / requeue / finish lifecycle (duplicate scripts bug + re-queue).
#[test]
fn feed_note_requeue_finish_surface() {
    let feed = ConfirmFeed::new();
    feed.note(100, bh(1));
    {
        let mut g = feed.inner.lock().unwrap();
        let hash = g.ready.remove(&100).unwrap();
        g.inflight.insert(100);
        assert_eq!(hash, bh(1));
    }
    // Main loop offer would re-note tip+1 every tick — must be ignored.
    feed.note(100, bh(1));
    {
        let g = feed.inner.lock().unwrap();
        assert!(
            g.ready.is_empty(),
            "inflight height must not re-enter ready"
        );
        assert!(g.inflight.contains(&100));
    }

    {
        let mut g = feed.inner.lock().unwrap();
        g.inflight.insert(50);
        g.inflight.insert(51);
    }
    feed.requeue_wire(&[(50, bh(5)), (51, bh(6))]);
    {
        let g = feed.inner.lock().unwrap();
        assert!(!g.inflight.contains(&50));
        assert_eq!(g.ready.get(&50).copied(), Some(bh(5)));
        assert_eq!(g.ready.get(&51).copied(), Some(bh(6)));
    }

    {
        let mut g = feed.inner.lock().unwrap();
        g.inflight.insert(10);
        g.inflight.insert(11);
    }
    feed.finish([10, 11]);
    let g = feed.inner.lock().unwrap();
    assert!(!g.inflight.contains(&10));
    assert!(!g.inflight.contains(&11));
}

/// Log tokens + live caps (scriptq/writeq; ready= is not capped).
#[test]
fn queue_depth_log_and_caps_surface() {
    assert_eq!(format_queue_depth("write", 0, 2), "write<0/2");
    assert_eq!(format_queue_depth("script", 1, 2), "script=1/2");
    assert_eq!(format_queue_depth("write", 2, 2), "write=2/2");
    assert_eq!(
        format_conf_q(0, 0, 1, 8, 2, 2),
        "loadq<0/8 scriptq<0/2 writeq=1/2"
    );
    assert_eq!(
        format_conf_q(3, 1, 0, 8, 2, 2),
        "loadq=3/8 scriptq=1/2 writeq<0/2"
    );
    assert_eq!(
        format_conf_q(0, 0, 0, 8, 2, 2),
        "loadq<0/8 scriptq<0/2 writeq<0/2"
    );

    let caps = rbitcoin_ibd::ibd::confirm::confirm_queue_caps();
    assert_eq!(
        caps.script,
        rbitcoin_ibd::ibd::confirm::SCRIPT_QUEUE_CAP_DEFAULT
    );
    assert_eq!(
        caps.write,
        rbitcoin_ibd::ibd::confirm::WRITE_QUEUE_CAP_DEFAULT
    );
    assert_eq!(rbitcoin_ibd::ibd::confirm::script_queue_cap(), caps.script);
    assert_eq!(rbitcoin_ibd::ibd::confirm::write_queue_cap(), caps.write);
    for c in [caps.script, caps.write] {
        assert!(c >= 1, "queue cap must be positive: {c}");
    }
    assert_eq!(
        format_conf_q(0, 0, 0, caps.load, caps.script, caps.write),
        format!(
            "loadq<0/{} scriptq<0/{} writeq<0/{}",
            caps.load, caps.script, caps.write
        )
    );
    assert_eq!(
        format_conf_q(
            caps.load,
            caps.script,
            caps.write,
            caps.load,
            caps.script,
            caps.write
        ),
        format!(
            "loadq={0}/{0} scriptq={1}/{1} writeq={2}/{2}",
            caps.load, caps.script, caps.write
        )
    );
}

#[test]
fn feed_stop_size_snap_and_empty_requeue() {
    let feed = ConfirmFeed::new();
    assert!(!feed.stopped());
    assert_eq!(feed.size_snap(), (0, 0));
    feed.note(1, bh(1));
    feed.note(2, bh(2));
    {
        let mut g = feed.inner.lock().unwrap();
        g.inflight.insert(3);
    }
    assert_eq!(feed.size_snap(), (2, 1));
    feed.requeue_wire(&[]);
    assert_eq!(feed.size_snap(), (2, 1));
    feed.request_stop();
    assert!(feed.stopped());
}

#[test]
fn claim_feed_stops_at_gap() {
    let run = claim_feed_run(5, 10, 100, |h| h == 5 || h == 6 || h == 8, |_| false);
    // Contiguous only — gap at 7 stops.
    assert_eq!(run, vec![5, 6]);
    let empty = claim_feed_run(1, 8, 100, |_| false, |_| false);
    assert!(empty.is_empty());
}

#[test]
fn confirm_queue_depths_content_snap_and_notes() {
    use rbitcoin_ibd::ibd::confirm::ConfirmQueueDepths;
    let q = ConfirmQueueDepths::new();
    assert_eq!(q.snap(), (0, 0, 0));
    let c0 = q.content_snap();
    assert_eq!(c0.script_batches, 0);
    assert_eq!(c0.write_batches, 0);
    assert_eq!(c0.feed_ready, 0);
    assert_eq!(c0.feed_inflight, 0);

    q.send_script(3, 1000, 2, || Ok::<(), ()>(())).unwrap();
    q.send_write(2, 500, 7, || Ok::<(), ()>(())).unwrap();
    let c1 = q.content_snap();
    assert_eq!(c1.script_batches, 1);
    assert_eq!(c1.script_blocks, 3);
    assert_eq!(c1.script_wire_bytes, 1000);
    assert_eq!(c1.script_parents, 2);
    assert_eq!(c1.write_batches, 1);
    assert_eq!(c1.write_blocks, 2);
    assert_eq!(c1.write_wire_bytes, 500);
    assert_eq!(c1.write_parents, 7);
    assert_eq!(c1.parents_total(), 9);
    assert_eq!(q.snap(), (0, 1, 1));

    q.note_script_recv(3, 1000, 2);
    q.note_write_recv(2, 500, 7);
    let c2 = q.content_snap();
    assert_eq!(c2.script_batches, 0);
    assert_eq!(c2.write_batches, 0);
    assert_eq!(c2.script_blocks, 0);
    assert_eq!(c2.write_blocks, 0);
    // saturating sub: over-recv is safe
    q.note_script_recv(99, 99, 99);
    assert_eq!(q.content_snap().script_blocks, 0);
}

#[test]
fn offer_confirm_ready_walks_height_map() {
    use rbitcoin_ibd::ibd::body::BodyPresence;
    use rbitcoin_ibd::ibd::confirm::offer_confirm_ready;

    use std::collections::HashMap;
    use std::sync::atomic::AtomicU32;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("offer");
    hub.ensure_genesis().unwrap();

    let feed = ConfirmFeed::new();
    let mut body = BodyPresence::new();
    let prev_of = HashMap::new();
    let mut h2h = HashMap::new();
    // Tip is 0; expect tip+1 = 1. Zombie pending without BQ is not claim-ready.
    let h1 = bh(0x11);
    h2h.insert(1u32, h1);
    body.mark_pending(h1);
    let mut max_arch = 0u32;
    let shared = AtomicU32::new(0);
    let n = offer_confirm_ready(
        &feed,
        &h2h,
        &prev_of,
        &mut body,
        &hub,
        &mut max_arch,
        &shared,
    );
    assert_eq!(n, 0, "pending without body queue must not note");
    assert_eq!(feed.size_snap().0, 0);

    body.mark_rejected(h1);
    let n2 = offer_confirm_ready(
        &feed,
        &h2h,
        &prev_of,
        &mut body,
        &hub,
        &mut max_arch,
        &shared,
    );
    assert_eq!(n2, 0);

    // Gap in height map stops.
    let h2h2 = HashMap::new();
    let n3 = offer_confirm_ready(
        &feed,
        &h2h2,
        &prev_of,
        &mut body,
        &hub,
        &mut max_arch,
        &shared,
    );
    assert_eq!(n3, 0);

    // h1 has no recorded parent, so the walk stops at tip+1 even with an
    // inflight claim and an empty ready map.
    let h2 = bh(0x22);
    feed.note(1, h1); // note is idempotent while not inflight
    {
        let mut g = feed.inner.lock().unwrap();
        g.inflight.insert(1);
        g.ready.remove(&1);
    }
    let n4 = offer_confirm_ready(
        &feed,
        &h2h,
        &prev_of,
        &mut body,
        &hub,
        &mut max_arch,
        &shared,
    );
    assert_eq!(n4, 0);

    body = BodyPresence::new();
    let mut h2h3 = HashMap::new();
    h2h3.insert(1u32, h1);
    h2h3.insert(2u32, h2);
    body.mark_archived(h1);
    feed.finish([1]);
    max_arch = 0;
    let n5 = offer_confirm_ready(
        &feed,
        &h2h3,
        &prev_of,
        &mut body,
        &hub,
        &mut max_arch,
        &shared,
    );
    assert_eq!(
        n5, 0,
        "Class A without body queue must not note confirm feed"
    );

    body.mark_pending(h1);
    let n6 = offer_confirm_ready(
        &feed,
        &h2h3,
        &prev_of,
        &mut body,
        &hub,
        &mut max_arch,
        &shared,
    );
    assert_eq!(n6, 0, "pending alone must not note without body queue");
}

#[test]
fn offer_confirm_ready_requires_a_recorded_parent() {
    use rbitcoin_ibd::ibd::body::BodyPresence;
    use rbitcoin_ibd::ibd::confirm::offer_confirm_ready;

    use std::collections::HashMap;
    use std::sync::atomic::AtomicU32;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("offer-prev");
    hub.ensure_genesis().unwrap();
    let tip = hub.tip_hash().unwrap();
    hub.query.set_lookup_taken_hi(Some(1));

    let feed = ConfirmFeed::new();
    let mut body = BodyPresence::new();
    let h1 = bh(0x41);
    let mut h2h = HashMap::new();
    h2h.insert(1u32, h1);
    let mut max_arch = 0u32;
    let shared = AtomicU32::new(0);

    let n = offer_confirm_ready(
        &feed,
        &h2h,
        &HashMap::new(),
        &mut body,
        &hub,
        &mut max_arch,
        &shared,
    );
    assert_eq!(n, 0, "tip+1 with no recorded parent is not offered");
    assert_eq!(feed.size_snap().0, 0);

    let mut prev_of = HashMap::new();
    prev_of.insert(h1, bh(0x42));
    let n_other = offer_confirm_ready(
        &feed,
        &h2h,
        &prev_of,
        &mut body,
        &hub,
        &mut max_arch,
        &shared,
    );
    assert_eq!(n_other, 0, "a parent other than the tip is not offered");

    prev_of.insert(h1, tip);
    let n_child = offer_confirm_ready(
        &feed,
        &h2h,
        &prev_of,
        &mut body,
        &hub,
        &mut max_arch,
        &shared,
    );
    assert_eq!(n_child, 1, "the recorded child of the tip is offered");

    // Height cap: below tip+1 offers nothing; tip+1 equal to the cap still offers.
    let capped = ConfirmFeed::new();
    capped.set_unproven_bounds(Some(0), 0, None);
    let n_below = offer_confirm_ready(
        &capped,
        &h2h,
        &prev_of,
        &mut body,
        &hub,
        &mut max_arch,
        &shared,
    );
    assert_eq!(n_below, 0, "a height cap below tip+1 offers nothing");
    capped.set_unproven_bounds(Some(1), 0, None);
    let n_at_cap = offer_confirm_ready(
        &capped,
        &h2h,
        &prev_of,
        &mut body,
        &hub,
        &mut max_arch,
        &shared,
    );
    assert_eq!(n_at_cap, 1, "tip+1 equal to the height cap is offered");
}

#[test]
fn claim_feed_skips_inflight_and_confirmed_in_helper() {
    // Pure claim helper: inflight-like skip is modeled by already_confirmed.
    // Heights 1..=10 present; skip 1,2,5 → claim 3,4,6,7,8,9,10 (7).
    let run = claim_feed_run(
        1,
        8,
        100,
        |h| (1..=10).contains(&h),
        |h| h == 1 || h == 2 || h == 5,
    );
    assert_eq!(run.first().copied(), Some(3));
    assert!(!run.contains(&5));
    assert_eq!(run, vec![3, 4, 6, 7, 8, 9, 10]);
    // Max 0 → empty.
    assert!(claim_feed_run(1, 0, 100, |_| true, |_| false).is_empty());
}

/// note_wire stores the hash only and does not replace one already noted.
#[test]
fn thr_stats_all_stages_and_note_wire_prefer() {
    let feed = ConfirmFeed::new();
    feed.note(10, bh(1));
    {
        let g = feed.inner.lock().unwrap();
        assert_eq!(g.ready.get(&10).copied(), Some(bh(1)));
    }
    feed.note_wire(10, bh(2));
    {
        let g = feed.inner.lock().unwrap();
        assert_eq!(g.ready.get(&10).copied(), Some(bh(1)), "first hash stays");
    }
    {
        let mut g = feed.inner.lock().unwrap();
        g.inflight.insert(11);
    }
    feed.note_wire(11, bh(2));
    {
        let g = feed.inner.lock().unwrap();
        assert!(!g.ready.contains_key(&11));
    }
    feed.requeue_wire(&[(10, bh(4))]);
    {
        let g = feed.inner.lock().unwrap();
        assert_eq!(g.ready.get(&10).copied(), Some(bh(1)));
        assert!(!g.inflight.contains(&10));
    }
    feed.note(12, bh(3));
    feed.requeue_wire(&[(12, bh(9))]);
    {
        let g = feed.inner.lock().unwrap();
        assert_eq!(g.ready.get(&12).copied(), Some(bh(3)));
    }
    feed.clear(0);
    {
        let g = feed.inner.lock().unwrap();
        assert!(g.ready.is_empty());
        assert!(g.inflight.is_empty());
    }

    assert!(!rbitcoin_ibd::ibd::confirm::pack_stop_after(
        0, 0, 8000, 144
    ));
    assert!(rbitcoin_ibd::ibd::confirm::pack_stop_after(
        0, 144, 8000, 144
    ));
    assert!(rbitcoin_ibd::ibd::confirm::pack_stop_after(
        8001, 1, 8000, 144
    ));
    assert!(!rbitcoin_ibd::ibd::confirm::pack_stop_after(
        8000, 1, 8000, 144
    ));
    assert_eq!(
        rbitcoin_ibd::ibd::confirm::confirm_batch_max_inputs(),
        rbitcoin_ibd::ibd::confirm::CONFIRM_BATCH_INPUTS_DEFAULT
    );
    assert_eq!(rbitcoin_ibd::ibd::confirm::write_drain_max_parts(20), 20);
    assert_eq!(rbitcoin_ibd::ibd::confirm::write_drain_max_parts(4), 4);
    assert_eq!(rbitcoin_ibd::ibd::confirm::write_drain_max_parts(3), 3);
    assert_eq!(rbitcoin_ibd::ibd::confirm::write_drain_max_parts(0), 1);
}

/// A released reservation stays spent. Clear refunds only heights above the tip.
#[test]
fn clear_keeps_a_released_reservation_spent() {
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(None, 0, Some(1_000));
    {
        let mut g = feed.inner.lock().unwrap();
        g.lead_reserved.insert(4, 50);
        g.lead_reserved.insert(5, 100);
        g.lead_reserved.insert(6, 200);
        g.lead_bytes_left = Some(650);
    }
    feed.release_lead_reserve(4);
    feed.clear(5);
    let g = feed.inner.lock().unwrap();
    assert!(g.lead_reserved.contains_key(&5));
    assert!(!g.lead_reserved.contains_key(&6));
    assert_eq!(g.lead_bytes_left, Some(850));
}

/// A plan queued before rewind must be dropped so it cannot commit as fk mismatch.
#[test]
fn confirm_feed_clear_drops_queued_plans() {
    let feed = ConfirmFeed::new();
    feed.note(10, bh(1));
    feed.note(11, bh(2));
    {
        let mut g = feed.inner.lock().unwrap();
        g.inflight.insert(12);
        assert_eq!(g.ready.len(), 2);
        assert_eq!(g.inflight.len(), 1);
    }
    feed.clear(0);
    let (ready, inflight) = feed.size_snap();
    assert_eq!(ready, 0, "rewind must drop ready confirm plans");
    assert_eq!(inflight, 0, "rewind must drop inflight confirm plans");
    assert_eq!(feed.epoch(), 1, "clear bumps the rewind epoch");
}

/// Parent is tip → blacklist. Parent stored but not tip → cascade.
/// No header row → engine fault (not a block verdict). Other classes pass through.
#[test]
fn trust_consensus_arms() {
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::confirm::ConfirmRejectClass;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("trust-consensus");
    hub.ensure_genesis().unwrap();
    let dummy = BlockHash::from_byte_array([9u8; 32]);
    let missing = RejectParent::from_lookup(&hub, dummy);
    assert_eq!(
        ConfirmRejectClass::ConsensusInvalid.trust_consensus(missing, hub.tip_hash()),
        ConfirmRejectClass::EngineFault,
        "missing header row is not a block verdict"
    );
    assert_eq!(
        ConfirmRejectClass::SoftWire.trust_consensus(missing, hub.tip_hash()),
        ConfirmRejectClass::SoftWire,
        "only a consensus class is reclassified"
    );

    let time = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest)
        .header
        .time;
    let on_tip = mine_empty_regtest(hub.tip_hash().unwrap(), time + 600, 1);
    hub.ensure_header(&on_tip.header).unwrap();
    assert_eq!(
        ConfirmRejectClass::ConsensusInvalid.trust_consensus(
            RejectParent::from_lookup(&hub, on_tip.block_hash()),
            hub.tip_hash()
        ),
        ConfirmRejectClass::ConsensusInvalid,
        "parent is the tip"
    );

    let off = mine_empty_regtest(hub.tip_hash().unwrap(), time + 1200, 1);
    hub.accept_block(on_tip).unwrap();
    hub.ensure_header(&off.header).unwrap();
    assert_ne!(hub.tip_hash(), Some(off.header.prev_blockhash));
    assert_eq!(
        ConfirmRejectClass::ConsensusInvalid.trust_consensus(
            RejectParent::from_lookup(&hub, off.block_hash()),
            hub.tip_hash()
        ),
        ConfirmRejectClass::Cascade,
        "parent exists but is not the tip"
    );
}

#[test]
fn isolate_if_batched_downgrades_multi_block_consensus_and_wire() {
    use rbitcoin_ibd::ibd::confirm::ConfirmRejectClass;
    assert_eq!(
        ConfirmRejectClass::ConsensusInvalid.isolate_if_batched(1),
        ConfirmRejectClass::ConsensusInvalid
    );
    assert_eq!(
        ConfirmRejectClass::ConsensusInvalid.isolate_if_batched(8),
        ConfirmRejectClass::Cascade
    );
    assert_eq!(
        ConfirmRejectClass::SoftWire.isolate_if_batched(1),
        ConfirmRejectClass::SoftWire
    );
    assert_eq!(
        ConfirmRejectClass::SoftWire.isolate_if_batched(8),
        ConfirmRejectClass::Cascade
    );
    assert_eq!(
        ConfirmRejectClass::EngineFault.isolate_if_batched(8),
        ConfirmRejectClass::EngineFault
    );
}

#[test]
fn emit_confirm_reject_isolates_batched_consensus_and_requests_single() {
    use rbitcoin_ibd::ibd::confirm::{
        emit_confirm_reject, ConfirmEvent, ConfirmFeed, ConfirmRejectClass,
    };

    let feed = ConfirmFeed::new();
    let (tx, rx) = std::sync::mpsc::channel();
    let hash = BlockHash::from_byte_array([9u8; 32]);
    emit_confirm_reject(
        &tx,
        &feed,
        11,
        hash,
        ConfirmRejectClass::ConsensusInvalid,
        "script failed".into(),
        8,
        None,
        rbitcoin_ibd::ibd::confirm::RejectParent::default(),
    )
    .unwrap();
    assert_eq!(
        feed.isolate_until(),
        18,
        "batched consensus must isolate through last height of the wave"
    );
    match rx.try_recv() {
        Ok(ConfirmEvent::Reject {
            height: 11,
            class: ConfirmRejectClass::Cascade,
            batch_len: 8,
            ..
        }) => {}
        _ => panic!("expected Cascade isolate"),
    }

    let feed_one = ConfirmFeed::new();
    let (tx, rx) = std::sync::mpsc::channel();
    emit_confirm_reject(
        &tx,
        &feed_one,
        12,
        hash,
        ConfirmRejectClass::ConsensusInvalid,
        "script failed".into(),
        1,
        None,
        rbitcoin_ibd::ibd::confirm::RejectParent::default(),
    )
    .unwrap();
    assert_eq!(
        feed_one.isolate_until(),
        u32::MAX,
        "single-block consensus stays blacklistable"
    );
    match rx.try_recv() {
        Ok(ConfirmEvent::Reject {
            class: ConfirmRejectClass::ConsensusInvalid,
            batch_len: 1,
            ..
        }) => {}
        _ => panic!("expected ConsensusInvalid"),
    }

    let feed_fault = ConfirmFeed::new();
    let (tx, _rx) = std::sync::mpsc::channel();
    emit_confirm_reject(
        &tx,
        &feed_fault,
        13,
        hash,
        ConfirmRejectClass::EngineFault,
        "io_uring leftover cqe".into(),
        8,
        None,
        rbitcoin_ibd::ibd::confirm::RejectParent::default(),
    )
    .unwrap();
    assert_eq!(
        feed_fault.isolate_until(),
        u32::MAX,
        "engine fault is not a cascade isolate"
    );

    let feed_cascade = ConfirmFeed::new();
    let (tx, _rx) = std::sync::mpsc::channel();
    emit_confirm_reject(
        &tx,
        &feed_cascade,
        14,
        hash,
        ConfirmRejectClass::Cascade,
        "connect height not tip+1".into(),
        1,
        None,
        rbitcoin_ibd::ibd::confirm::RejectParent::default(),
    )
    .unwrap();
    assert_eq!(
        feed_cascade.isolate_until(),
        u32::MAX,
        "one cascade block is already alone"
    );
}

#[test]
fn isolate_clears_only_after_original_batch_last_height() {
    use rbitcoin_ibd::ibd::confirm::{emit_confirm_reject, ConfirmFeed, ConfirmRejectClass};

    let feed = ConfirmFeed::new();
    let (tx, _rx) = std::sync::mpsc::channel();
    let hash = BlockHash::from_byte_array([0x0a; 32]);
    emit_confirm_reject(
        &tx,
        &feed,
        100,
        hash,
        ConfirmRejectClass::ConsensusInvalid,
        "script failed".into(),
        8,
        None,
        rbitcoin_ibd::ibd::confirm::RejectParent::default(),
    )
    .unwrap();
    assert_eq!(feed.isolate_until(), 107);
    feed.release_isolate_if_tip(100);
    assert_eq!(
        feed.isolate_until(),
        107,
        "first n=1 accept must not re-pack the rest of the failed wave"
    );
    feed.release_isolate_if_tip(106);
    assert_eq!(
        feed.isolate_until(),
        107,
        "tip still below last height of the wave"
    );
    feed.release_isolate_if_tip(107);
    assert_eq!(
        feed.isolate_until(),
        u32::MAX,
        "tip through the original batch last height clears isolate"
    );
    feed.request_single_block(120);
    feed.release_isolate_if_tip(107);
    assert_eq!(
        feed.isolate_until(),
        120,
        "a newer request survives a release at the old last height"
    );

    let feed_n1 = ConfirmFeed::new();
    emit_confirm_reject(
        &tx,
        &feed_n1,
        100,
        hash,
        ConfirmRejectClass::ConsensusInvalid,
        "script failed".into(),
        8,
        None,
        rbitcoin_ibd::ibd::confirm::RejectParent::default(),
    )
    .unwrap();
    assert_eq!(feed_n1.isolate_until(), 107);
    emit_confirm_reject(
        &tx,
        &feed_n1,
        100,
        hash,
        ConfirmRejectClass::ConsensusInvalid,
        "script failed".into(),
        1,
        None,
        rbitcoin_ibd::ibd::confirm::RejectParent::default(),
    )
    .unwrap();
    assert_eq!(
        feed_n1.isolate_until(),
        107,
        "n=1 consensus reject must not clear isolate"
    );
    feed_n1.clear(0);
    assert_eq!(
        feed_n1.isolate_until(),
        u32::MAX,
        "rewind clear drops isolate"
    );
}

#[test]
fn plan_epoch_stale_after_clear() {
    let feed = ConfirmFeed::new();
    {
        let mut g = feed.inner.lock().unwrap();
        g.claimed_epoch.insert(1, feed.epoch());
    }
    assert!(!feed.plan_epoch_stale(1), "claimed at live epoch");
    feed.clear(0);
    assert!(
        feed.plan_epoch_stale(1),
        "in-channel plan claimed before rewind is stale"
    );
    assert!(!feed.plan_epoch_stale(99), "unknown height is not stale");
}

#[test]
fn write_session_fault_is_engine_fault() {
    use rbitcoin_store::StoreError;

    let undrained =
        rbitcoin_query::ConfirmError::Store(StoreError::Corrupt("invariant: io_uring undrained"));
    assert_eq!(
        rbitcoin_ibd::ibd::confirm::ConfirmRejectClass::from_confirm(&undrained),
        rbitcoin_ibd::ibd::confirm::ConfirmRejectClass::EngineFault
    );
    let leftover = rbitcoin_query::ConfirmError::Store(StoreError::Corrupt(
        "invariant: io_uring leftover cqe",
    ));
    assert_eq!(
        rbitcoin_ibd::ibd::confirm::ConfirmRejectClass::from_confirm(&leftover),
        rbitcoin_ibd::ibd::confirm::ConfirmRejectClass::EngineFault
    );
    let io = rbitcoin_query::ConfirmError::Store(StoreError::io(
        "/tmp/x",
        std::io::Error::other("disk"),
    ));
    assert_eq!(
        rbitcoin_ibd::ibd::confirm::ConfirmRejectClass::from_confirm(&io),
        rbitcoin_ibd::ibd::confirm::ConfirmRejectClass::EngineFault
    );
}

#[test]
fn from_net_maps_wire_and_string_classes() {
    use rbitcoin_ibd::ibd::confirm::ConfirmRejectClass;
    use rbitcoin_net::error::NetError;

    assert_eq!(
        ConfirmRejectClass::from_net(&NetError::Cancelled),
        ConfirmRejectClass::Cancelled
    );
    assert_eq!(
        ConfirmRejectClass::from_net(&NetError::Mutated("x".into())),
        ConfirmRejectClass::SoftWire
    );
    assert_eq!(
        ConfirmRejectClass::from_net(&NetError::BadPrev),
        ConfirmRejectClass::SoftWire
    );
    assert_eq!(
        ConfirmRejectClass::from_net(&NetError::ConnectFailed {
            hash: [0u8; 32],
            msg: "script verification failed".into(),
            rules: None,
        }),
        ConfirmRejectClass::ConsensusInvalid
    );
    assert_eq!(
        ConfirmRejectClass::from_net(&NetError::Consensus("fk mismatch".into())),
        ConfirmRejectClass::Cascade
    );
    assert_eq!(
        ConfirmRejectClass::from_net(&NetError::Timeout),
        ConfirmRejectClass::Cascade
    );
    assert_eq!(
        ConfirmRejectClass::from_net(&NetError::Rules(
            rbitcoin_consensus::ConsensusError::BadHeader("timestamp <= median-time-past"),
        )),
        ConfirmRejectClass::ConsensusInvalid
    );
    assert_eq!(
        ConfirmRejectClass::from_net(&NetError::Rules(
            rbitcoin_consensus::ConsensusError::BadHeader("timestamp too far in future"),
        )),
        ConfirmRejectClass::Cascade
    );
    assert_eq!(
        ConfirmRejectClass::from_net(&NetError::ConnectFailed {
            hash: [0u8; 32],
            msg: "time-too-old".into(),
            rules: Some(rbitcoin_consensus::ConsensusError::BadHeader(
                "timestamp <= median-time-past",
            )),
        }),
        ConfirmRejectClass::ConsensusInvalid
    );
}

/// A scripts or write session fault takes recover credit, re-arms lookup
/// at the tip, and offers the wave back to the body queue: lookup took
/// those bodies, so a hash on feed.ready alone is never confirmed again.
#[test]
fn requeue_on_uring_recover_rearms_lookup_and_offers_the_wave_back() {
    use rbitcoin_consensus::mine_empty_regtest;
    use std::collections::HashSet;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("requeue-uring");
    hub.ensure_genesis().unwrap();
    let time = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest)
        .header
        .time;
    let b1 = mine_empty_regtest(hub.tip_hash().unwrap(), time + 600, 1);
    let b2 = mine_empty_regtest(b1.block_hash(), time + 1200, 2);
    let wave = [(1, b1.block_hash(), &b1), (2, b2.block_hash(), &b2)];
    let feed = ConfirmFeed::new();
    {
        let mut g = feed.inner.lock().unwrap();
        g.inflight.insert(1);
        g.inflight.insert(2);
    }
    hub.query.set_lookup_taken_hi(Some(2));
    let gen = hub.query.lookup_taken_gen();
    rbitcoin_ibd::ibd::confirm::requeue_on_uring_recover(&hub, &feed, "test", &wave);
    assert_ne!(hub.query.lookup_taken_gen(), gen, "load resets");
    assert_eq!(hub.query.lookup_taken_hi(), Some(0));
    assert!(!feed.single_block());
    assert_eq!(feed.size_snap(), (0, 0), "not feed.ready, not inflight");
    assert_eq!(
        hub.query
            .block_queue_unresolved_heights(1, &HashSet::new(), 4, None),
        vec![1, 2],
        "lookup takes the wave again"
    );
    assert_eq!(
        hub.query.uring_recover("again"),
        rbitcoin_query::UringRecover::Exhausted
    );
}

#[test]
fn lookup_fault_policy_io_halt() {
    use rbitcoin_ibd::ibd::confirm::{LookupFaultAction, LookupFaultPolicy};
    use rbitcoin_store::StoreError;

    let mut p = LookupFaultPolicy::default();
    let bp = rbitcoin_query::ConfirmError::Store(StoreError::BudgetFull("io_uring SQ"));
    assert_eq!(p.on_err(&bp), LookupFaultAction::Ignore);
    let io = rbitcoin_query::ConfirmError::Store(StoreError::io(
        "/tmp/x",
        std::io::Error::other("disk"),
    ));
    for _ in 0..7 {
        assert_eq!(p.on_err(&io), LookupFaultAction::Warn);
    }
    assert_eq!(p.on_err(&io), LookupFaultAction::RejectEngineFault);
    p.on_success();
    assert_eq!(p.on_err(&io), LookupFaultAction::Warn);
}

/// A wave cut short by the confirm cancel (IBD teardown) is not a fault: the
/// lookup thread stops, and repeats never add up to a halt that would emit a
/// reject on the way out.
#[test]
fn lookup_fault_policy_stops_on_cancel() {
    use rbitcoin_ibd::ibd::confirm::{
        LookupFaultAction, LookupFaultPolicy, LOOKUP_FAULT_HALT_AFTER,
    };
    use rbitcoin_store::StoreError;

    let mut p = LookupFaultPolicy::default();
    let cancelled = rbitcoin_query::ConfirmError::Store(StoreError::Cancelled("txid batch"));
    for _ in 0..=LOOKUP_FAULT_HALT_AFTER {
        assert_eq!(p.on_err(&cancelled), LookupFaultAction::Stop);
    }
    assert_eq!(p.consecutive, 0);
}

#[test]
fn lookup_ready_hash_none_when_missing() {
    let feed = ConfirmFeed::new();
    assert!(rbitcoin_ibd::ibd::confirm::lookup_ready_hash(&feed, 10).is_none());
    let h = bitcoin::BlockHash::from_byte_array([2u8; 32]);
    {
        let mut g = feed.inner.lock().unwrap();
        g.ready.insert(10, h);
    }
    assert_eq!(
        rbitcoin_ibd::ibd::confirm::lookup_ready_hash(&feed, 10),
        Some(h)
    );
}

/// First `ConfirmEvent::Reject` within 15 s; other events are skipped.
fn next_reject(
    rx: &std::sync::mpsc::Receiver<rbitcoin_ibd::ibd::confirm::ConfirmEvent>,
) -> (
    u32,
    BlockHash,
    rbitcoin_ibd::ibd::confirm::ConfirmRejectClass,
) {
    use std::sync::mpsc::RecvTimeoutError;
    use std::time::{Duration, Instant};
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match rx.recv_timeout(Duration::from_millis(5)) {
            Ok(rbitcoin_ibd::ibd::confirm::ConfirmEvent::Reject {
                height,
                hash,
                class,
                ..
            }) => return (height, hash, class),
            Ok(_) => {}
            Err(RecvTimeoutError::Timeout) => {
                assert!(Instant::now() < deadline, "no confirm reject")
            }
            Err(RecvTimeoutError::Disconnected) => {
                panic!("confirm engine exited before a reject")
            }
        }
    }
}

/// One direct-index regtest chain through the confirm engine. Four spends of
/// a freshly written parent, each in a mainnet ordering of lookup and write,
/// must confirm (187, 905, 133433, and 496 under single-block isolate). Then,
/// at that tip, the fault paths: a stale write batch, a write fault after
/// Class C, a failed load wave, a stale load queue, and a load session fault.
#[test]
fn ibd_confirm_pin_fault() {
    use bitcoin::absolute::LockTime;
    use bitcoin::consensus::encode::serialize;
    use bitcoin::script::ScriptBuf;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{Amount, OutPoint, Sequence, Transaction, TxIn, TxOut, Txid, Witness};
    use rbitcoin_consensus::{mine_empty_regtest, mine_regtest_paying, ChainParams};
    use rbitcoin_ibd::ibd::confirm::{
        finish_connected_write_after_session_fault, load_fail_rewind_wave,
        reoffer_blocks_to_body_queue, spawn_confirm_engine, write_batch_is_stale, ConfirmEvent,
        ConfirmRejectClass, LoadAheadState,
    };
    use rbitcoin_ibd::ibd::status::LoopStats;
    use rbitcoin_primitives::Height;
    use rbitcoin_query::pad_empty_from;
    use rbitcoin_query::testutil::FixtureChain as _;
    use rbitcoin_query::{ArchiveWritePlan, TxApply};
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};
    use std::sync::atomic::AtomicU32;
    use std::time::{Duration, Instant};

    let (_dir, hub0) = rbitcoin_net::chain::tiny_regtest_hub_labeled("confirm-pin-fault");
    hub0.query.enter_direct_index_mode().unwrap();
    let params = ChainParams::regtest();
    let hub = Arc::new(hub0);
    hub.ensure_genesis().unwrap();
    let genesis = hub.tip_hash().expect("genesis");
    let gen_time = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest)
        .header
        .time;
    let maturity = params.coinbase_maturity();
    let (mut tip, mut tip_time, cbs) =
        pad_empty_from(&hub.query, &params, genesis, gen_time, 1, maturity + 4, 5);
    let spend = |prev: Txid, val: Amount| Transaction {
        version: TxVersion::ONE,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: prev,
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: val,
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    // Parent spends a matured coinbase, `gap` empty blocks follow, and the
    // child spends the parent's spend.
    let mut story = |cb: Txid, gap: u32| {
        let mut h = hub.tip_height().unwrap() + 1;
        let parent = mine_regtest_paying(
            tip,
            tip_time + 600,
            h,
            ScriptBuf::from_bytes(vec![0x51]),
            vec![spend(cb, Amount::from_sat(49_0000_0000))],
        );
        let mut blocks = vec![(h, parent.clone())];
        for _ in 0..gap {
            let (_, prev) = blocks.last().unwrap();
            let b = mine_empty_regtest(prev.block_hash(), prev.header.time + 600, h + 1);
            h += 1;
            blocks.push((h, b));
        }
        let (_, prev) = blocks.last().unwrap();
        let child = mine_regtest_paying(
            prev.block_hash(),
            prev.header.time + 600,
            h + 1,
            ScriptBuf::from_bytes(vec![0x51]),
            vec![spend(
                parent.txdata[1].compute_txid(),
                Amount::from_sat(48_0000_0000),
            )],
        );
        blocks.push((h + 1, child.clone()));
        tip = child.block_hash();
        tip_time = child.header.time;
        blocks
    };

    let feed = Arc::new(ConfirmFeed::new());
    let (ev_tx, ev_rx) = std::sync::mpsc::channel();
    let (engine, _queues) = spawn_confirm_engine(
        Arc::clone(&hub),
        Arc::clone(&feed),
        ev_tx,
        Arc::new(AtomicU32::new(0)),
        Arc::new(LoopStats::default()),
    );
    let wait = |what: &str, done: &dyn Fn() -> bool| {
        let deadline = Instant::now() + Duration::from_secs(15);
        while !done() {
            match ev_rx.recv_timeout(Duration::from_millis(5)) {
                Ok(ConfirmEvent::Reject { height, err, .. }) => {
                    panic!("confirm reject @{height}: {err}");
                }
                Ok(_) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => assert!(
                    Instant::now() < deadline,
                    "timeout waiting for {what} (tip {:?})",
                    hub.tip_height()
                ),
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    panic!("confirm engine exited before {what}")
                }
            }
        }
    };
    let wait_tip = |want: u32| wait(&format!("tip={want}"), &|| hub.tip_height() == Some(want));
    let enqueue = |(h, b): &(u32, bitcoin::Block)| {
        hub.query
            .block_queue_enqueue(*h, b.block_hash().to_byte_array(), 1, &serialize(b))
            .unwrap();
        feed.note(*h, b.block_hash());
    };

    // 187: the parent's pack writes before the child is even offered.
    let blocks = story(cbs[0], 0);
    enqueue(&blocks[0]);
    wait_tip(blocks[0].0);
    enqueue(&blocks[1]);
    wait_tip(blocks[1].0);

    // 905: parent writes, an empty height writes (RAM loc prune), then a
    // later lookup wave spends the parent.
    let blocks = story(cbs[1], 1);
    for b in &blocks {
        enqueue(b);
        wait_tip(b.0);
    }

    // 133433: the child's lookup starts once the parent is taken, before
    // the parent is in the tx head.
    let blocks = story(cbs[2], 1);
    enqueue(&blocks[0]);
    wait(&format!("lookup_taken_hi>={}", blocks[0].0), &|| {
        hub.query.lookup_taken_hi() >= Some(blocks[0].0)
    });
    enqueue(&blocks[1]);
    enqueue(&blocks[2]);
    wait_tip(blocks[2].0);

    // 496: one lookup wave, one write per height under single-block
    // isolate. Loc must survive the intervening prunes.
    feed.request_single_block(u32::MAX - 1);
    let blocks = story(cbs[3], 2);
    for b in &blocks {
        enqueue(b);
    }
    wait_tip(blocks.last().unwrap().0);

    // A peer answers getdata with the real header and a body that does not
    // decode. Lookup drops the row and reports a soft wire reject, so the
    // hash stays fetchable. The honest body for the same hash then connects.
    let t = hub.tip_height().unwrap();
    let next = mine_empty_regtest(tip, tip_time + 600, t + 1);
    let mut junk = serialize(&next.header);
    junk.extend_from_slice(&[0x01, 0x01, 0x00]);
    hub.query
        .block_queue_enqueue(t + 1, next.block_hash().to_byte_array(), 1, &junk)
        .unwrap();
    feed.note(t + 1, next.block_hash());
    let reject = next_reject(&ev_rx);
    assert_eq!(
        (reject, hub.query.block_queue_has_height(t + 1)),
        (
            (t + 1, next.block_hash(), ConfirmRejectClass::SoftWire),
            false
        ),
        "the undecodable row leaves the body queue before the reject"
    );
    enqueue(&(t + 1, next.clone()));
    wait_tip(t + 1);
    tip = next.block_hash();
    tip_time = next.header.time;

    feed.request_stop();
    feed.notify();
    let _ = engine.join();

    // Only tip+1 is the live write batch.
    let t = hub.tip_height().unwrap();
    assert!(!write_batch_is_stale(&hub, t + 1), "tip+1 is live");
    assert!(write_batch_is_stale(&hub, t), "a confirmed height is stale");
    assert!(
        write_batch_is_stale(&hub, t + 2),
        "past tip+1 is not the live batch"
    );

    load_fail_rewind_requeues_the_wave(&hub, tip, tip_time);
    let tail = mine_empty_regtest(tip, tip_time + 600, t + 1);

    // A stale load queue only restores the body queue; lookup stays taken.
    hub.query.set_lookup_taken_hi(Some(t + 3));
    reoffer_blocks_to_body_queue(
        &hub,
        std::iter::once((t + 3, tail.block_hash(), &tail, None)),
    );
    assert_eq!(
        hub.query.block_queue_payload(t + 3).unwrap().as_deref(),
        Some(serialize(&tail).as_slice())
    );
    assert_eq!(hub.query.lookup_taken_hi(), Some(t + 3));
    hub.query.block_queue_dequeue_height(t + 3).unwrap();
    hub.query.set_lookup_taken_hi(None);

    // A load session fault rewinds as an engine fault. After lookup noted
    // speculative fks, the next fk is the one after the durable bodies.
    let mut st = LoadAheadState::new(&hub);
    let durable = hub.query.tx_body_count() + 1;
    let mut plan = ArchiveWritePlan::empty();
    plan.planned_fks = vec![Fk(durable + 10)];
    st.note_lookup_ok(&plan, t + 1, [1u8; 32]);
    let pin = test_pin(durable + 10);
    st.in_flight
        .note_pins(std::iter::once((plan.planned_fks[0], &pin)), Some(t + 1));
    assert!(st.next_tx_start > durable && st.in_flight.entry_count() > 0);
    load_fail_rewind_wave(
        &ConfirmFeed::new(),
        &hub,
        &mut st,
        t + 1,
        ConfirmRejectClass::EngineFault,
        &[],
    );
    assert_eq!(st.next_tx_start, durable);
    assert_eq!(st.in_flight.entry_count(), 0);

    // A write session fault after Class C connected tip+1 with the spend
    // index off: the write thread finishes the spend annotate in place,
    // then the body leaves the queue as on Ok.
    let (tip_fk, _) = hub
        .query
        .get_header_by_hash(&tip.to_byte_array())
        .unwrap()
        .unwrap();
    let cb_fk = hub.query.block_tx_fks(Height(5)).unwrap()[0];
    let cb_txid = cbs[4].to_byte_array();
    let hash1 = rbitcoin_store::block_header_hash(
        1,
        &tip.to_byte_array(),
        &[0x11; 32],
        tip_time + 600,
        0x207fffff,
        1,
    );
    let h1 = HeaderRecord {
        prev_fk: tip_fk,
        version: 1,
        timestamp: tip_time + 600,
        bits: 0x207fffff,
        nonce: 1,
        merkle_root: [0x11; 32],
        hash: hash1,
        size: 0,
        weight: 0,
    };
    let mut spend_txid = [0u8; 32];
    spend_txid[0] = 0x11;
    let coinbase = TxApply {
        tx: TxRecord {
            txid: [0x22; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord::coinbase(u32::MAX, vec![0x01], vec![])],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    };
    let ta1 = TxApply {
        tx: TxRecord {
            txid: spend_txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: cb_txid,
            parent: rbitcoin_store::InputParent::Prevout {
                create_fk: cb_fk,
                vout: 0,
            },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(49_0000_0000, vec![0x51])],
    };
    hub.query.set_spend_index(false);
    hub.query
        .connect_block(Height(t + 1), &h1, &[coinbase, ta1])
        .unwrap();
    let spend_fk = hub.query.block_tx_fks(Height(t + 1)).unwrap()[1];
    let (multi, field, _) = hub
        .query
        .store()
        .txs
        .get_output_spender_meta(cb_fk, 0)
        .unwrap();
    assert!(!multi && field.is_null());
    hub.query.set_spend_index(true);
    assert!(write_batch_is_stale(&hub, t + 1), "tip is already t+1");
    assert!(hub.is_connected(&BlockHash::from_byte_array(hash1)));
    let hfk1 = hub.query.get_header_by_hash(&hash1).unwrap().unwrap().0;
    hub.query
        .block_queue_offer(t + 1, hash1, hfk1.0, &[0u8; 81])
        .unwrap();
    finish_connected_write_after_session_fault(&hub.query, &[(t + 1, hash1)])
        .expect("in-place finish");
    let (multi, field, _) = hub
        .query
        .store()
        .txs
        .get_output_spender_meta(cb_fk, 0)
        .unwrap();
    assert!(!multi);
    assert_eq!(field, spend_fk);
    assert_eq!(hub.query.block_queue_dequeue_height(t + 1).unwrap(), 1);
}

/// A two-block load wave fails, named by tip+1: pins clear, the epoch drops
/// same-wave loads, lookup rewinds to the tip, the retry is one block at a
/// time, and both bodies go back on the body queue, not feed.ready. A
/// one-block verdict drops the block that failed; a one-block cascade or
/// engine fault goes back for a retry. An engine fault is not isolated.
fn load_fail_rewind_requeues_the_wave(
    hub: &rbitcoin_net::chain::ChainHub,
    tip: BlockHash,
    tip_time: u32,
) {
    use bitcoin::consensus::encode::serialize;
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::confirm::{load_fail_rewind_wave, ConfirmRejectClass, LoadAheadState};
    use rbitcoin_query::ArchiveWritePlan;
    use std::collections::HashSet;

    let t = hub.tip_height().unwrap();
    let fail_feed = ConfirmFeed::new();
    let mut st = LoadAheadState::new(hub);
    let body0 = hub.query.tx_body_count();
    let mut plan = ArchiveWritePlan::empty();
    plan.planned_fks = vec![Fk(body0 + 10)];
    st.note_lookup_ok(&plan, t + 1, [1u8; 32]);
    let pin = test_pin(body0 + 10);
    st.in_flight
        .note_pins(std::iter::once((plan.planned_fks[0], &pin)), Some(t + 1));
    assert!(st.in_flight.entry_count() > 0);
    {
        let mut g = fail_feed.inner.lock().unwrap();
        g.inflight.insert(t + 1);
        g.inflight.insert(t + 2);
    }
    let head = mine_empty_regtest(tip, tip_time + 600, t + 1);
    let tail = mine_empty_regtest(head.block_hash(), tip_time + 1200, t + 2);
    hub.query.set_lookup_taken_hi(Some(t + 2));
    load_fail_rewind_wave(
        &fail_feed,
        hub,
        &mut st,
        t + 1,
        ConfirmRejectClass::Cascade,
        &[
            (t + 1, head.block_hash(), &head, None),
            (t + 2, tail.block_hash(), &tail, None),
        ],
    );
    assert_eq!(st.in_flight.entry_count(), 0, "pin/stamp fail clears all");
    assert_eq!(fail_feed.epoch(), 1);
    assert_eq!(hub.query.lookup_taken_hi(), Some(t));
    assert_eq!(
        fail_feed.isolate_until(),
        t + 2,
        "retry one block at a time"
    );
    for (ht, b) in [(t + 1, &head), (t + 2, &tail)] {
        assert_eq!(
            hub.query.block_queue_payload(ht).unwrap().as_deref(),
            Some(serialize(b).as_slice())
        );
    }
    assert_eq!(
        hub.query
            .block_queue_unresolved_heights(t + 1, &HashSet::new(), 4, None),
        vec![t + 1, t + 2],
        "the wave is claimable again"
    );
    {
        let g = fail_feed.inner.lock().unwrap();
        assert!(!g.ready.contains_key(&(t + 1)) && !g.ready.contains_key(&(t + 2)));
    }
    hub.query.block_queue_dequeue_height(t + 1).unwrap();
    hub.query.block_queue_dequeue_height(t + 2).unwrap();

    for (class, kept) in [
        (ConfirmRejectClass::ConsensusInvalid, false),
        (ConfirmRejectClass::SoftWire, false),
        (ConfirmRejectClass::EngineFault, true),
        (ConfirmRejectClass::Cascade, true),
    ] {
        let solo = ConfirmFeed::new();
        load_fail_rewind_wave(
            &solo,
            hub,
            &mut st,
            t + 1,
            class,
            &[(t + 1, head.block_hash(), &head, None)],
        );
        assert!(!solo.single_block(), "{class:?}");
        assert_eq!(hub.query.block_queue_has_height(t + 1), kept, "{class:?}");
        assert_eq!(
            solo.dropped_body(&head.block_hash()),
            class == ConfirmRejectClass::ConsensusInvalid,
            "{class:?}: only a lone consensus reject is held off getdata"
        );
        if kept {
            hub.query.block_queue_dequeue_height(t + 1).unwrap();
        }
    }

    let fault = ConfirmFeed::new();
    hub.query.set_lookup_taken_hi(Some(t + 2));
    load_fail_rewind_wave(
        &fault,
        hub,
        &mut st,
        t + 1,
        ConfirmRejectClass::EngineFault,
        &[
            (t + 1, head.block_hash(), &head, None),
            (t + 2, tail.block_hash(), &tail, None),
        ],
    );
    assert_eq!(hub.query.lookup_taken_hi(), Some(t));
    assert!(!fault.single_block(), "an engine fault is not isolated");
    assert_eq!(
        hub.query
            .block_queue_unresolved_heights(t + 1, &HashSet::new(), 4, None),
        vec![t + 1, t + 2],
        "the faulted wave is claimable again"
    );
    hub.query.block_queue_dequeue_height(t + 1).unwrap();
    hub.query.block_queue_dequeue_height(t + 2).unwrap();
}

/// A write or scripts reject re-arms lookup at the tip. A retried batched
/// wave turns on isolation and goes back on the body queue; a one-block
/// consensus reject does not. An engine fault's wave goes back without
/// isolation. A torn store file faults lookup or load before write, so
/// this is a unit check.
#[test]
fn reject_rearms_lookup_and_requeues_a_retried_wave() {
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::confirm::{rearm_after_reject, ConfirmRejectClass};

    let (_dir, hub0) = rbitcoin_net::chain::tiny_regtest_hub_labeled("rearm-reject");
    let hub = Arc::new(hub0);
    hub.ensure_genesis().unwrap();
    let tip = hub.tip_hash().unwrap();
    let time = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest)
        .header
        .time;
    let b1 = mine_empty_regtest(tip, time + 600, 1);
    let b2 = mine_empty_regtest(b1.block_hash(), time + 1200, 2);
    let wave = [(1, b1.block_hash(), &b1), (2, b2.block_hash(), &b2)];

    let feed = ConfirmFeed::new();
    hub.query.set_lookup_taken_hi(Some(2));
    assert!(rearm_after_reject(
        &hub,
        &feed,
        ConfirmRejectClass::ConsensusInvalid,
        &wave[..1],
    ));
    assert_eq!(hub.query.lookup_taken_hi(), Some(0));
    assert!(
        !hub.query.block_queue_has_height(1),
        "invalid block dropped"
    );
    assert!(
        feed.dropped_body(&b1.block_hash()),
        "a one-block consensus reject is not fetched again"
    );
    assert!(!feed.single_block());

    let feed = ConfirmFeed::new();
    hub.query.set_lookup_taken_hi(Some(2));
    assert!(rearm_after_reject(
        &hub,
        &feed,
        ConfirmRejectClass::Cascade,
        &wave[..1],
    ));
    assert!(
        !feed.dropped_body(&b1.block_hash()),
        "a one-block cascade is retried, not dropped"
    );
    assert!(
        !feed.single_block(),
        "a one-block retry is already one block"
    );
    if hub.query.block_queue_has_height(1) {
        hub.query.block_queue_dequeue_height(1).unwrap();
    }

    for class in [
        ConfirmRejectClass::Cascade,
        ConfirmRejectClass::ConsensusInvalid,
    ] {
        let feed = ConfirmFeed::new();
        hub.query.set_lookup_taken_hi(Some(2));
        let gen = hub.query.lookup_taken_gen();
        assert!(rearm_after_reject(&hub, &feed, class, &wave));
        assert!(
            !feed.dropped_body(&b1.block_hash()),
            "{class:?}: a retried wave is not a dropped verdict"
        );
        assert_ne!(hub.query.lookup_taken_gen(), gen, "{class:?}: load resets");
        assert_eq!(hub.query.lookup_taken_hi(), Some(0), "{class:?}");
        assert_eq!(feed.isolate_until(), 2, "{class:?}: isolated");
        assert!(
            hub.query.block_queue_has_height(1) && hub.query.block_queue_has_height(2),
            "{class:?}: retried wave is back on the queue"
        );
        for ht in [1, 2] {
            hub.query.block_queue_dequeue_height(ht).unwrap();
        }
    }

    let feed = ConfirmFeed::new();
    hub.query.set_lookup_taken_hi(Some(2));
    let gen = hub.query.lookup_taken_gen();
    assert!(rearm_after_reject(
        &hub,
        &feed,
        ConfirmRejectClass::EngineFault,
        &wave
    ));
    assert_ne!(
        hub.query.lookup_taken_gen(),
        gen,
        "engine fault: load resets"
    );
    assert_eq!(hub.query.lookup_taken_hi(), Some(0), "engine fault");
    assert!(!feed.single_block(), "an engine fault is not isolated");
    assert!(
        hub.query.block_queue_has_height(1) && hub.query.block_queue_has_height(2),
        "engine fault: the wave is back on the queue"
    );
}

/// Lookup has taken a lone block, then load drops it as consensus-invalid
/// and re-arms at the tip. The body is gone and the verdict is not applied
/// yet. Assign must not getdata that hash.
#[test]
fn dropped_lone_stamp_reject_is_not_a_fetch_hole() {
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::assign::{contiguous_tip_holes, need_hash_at};
    use rbitcoin_ibd::ibd::confirm::{load_fail_rewind_wave, LoadAheadState};
    use rbitcoin_ibd::ibd::state::IbdWorkState;

    let (_dir, hub0) = rbitcoin_net::chain::tiny_regtest_hub_labeled("stamp-drop-nofetch");
    let hub = Arc::new(hub0);
    hub.ensure_genesis().unwrap();
    let tip = hub.tip_hash().unwrap();
    let time = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest)
        .header
        .time;
    let bad = mine_empty_regtest(tip, time + 600, 1);
    let hash = bad.block_hash();
    let mut st = IbdWorkState::new(Vec::new(), Some(tip), Some(0));
    st.record_height(hash, 1);
    st.max_ordered_height = 1;
    let feed = Arc::new(ConfirmFeed::new());
    st.confirm_feed = Some(Arc::clone(&feed));
    hub.query.set_lookup_taken_hi(Some(1));
    let mut ahead = LoadAheadState::new(&hub);
    load_fail_rewind_wave(
        &feed,
        &hub,
        &mut ahead,
        1,
        ConfirmRejectClass::ConsensusInvalid,
        &[(1, hash, &bad, None)],
    );
    assert_eq!(hub.query.lookup_taken_hi(), Some(0));
    assert!(
        need_hash_at(&mut st, &hub, 1, 1).is_none(),
        "densify must not ask for the dropped body"
    );
    assert!(
        contiguous_tip_holes(&mut st, &hub, 4).is_empty(),
        "the dropped body is not a tip hole"
    );
    assert!(feed.dropped_body(&hash));
    rbitcoin_ibd::ibd::events::apply_confirm_reject(
        &mut st,
        1,
        hash,
        ConfirmRejectClass::ConsensusInvalid,
        "bad block: bad-cb-length",
        Some(hub.query.as_ref()),
        Some(&hub),
        1,
        Some(feed.as_ref()),
        None,
        RejectParent {
            hash: Some(tip),
            unreadable: false,
        },
    );
    assert!(!feed.dropped_body(&hash), "apply releases the hold");
    assert!(st.body.is_rejected(&hash));
    assert!(need_hash_at(&mut st, &hub, 1, 1).is_none());
}

/// Scripts drops the failing block and every batch still in flight behind
/// it. The hold is the event hash. The tail was not judged, so densify
/// still asks for it after the verdict is applied.
#[test]
fn script_reject_hold_leaves_the_inflight_tail() {
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::assign::{contiguous_tip_holes, need_hash_at};
    use rbitcoin_ibd::ibd::confirm::rearm_script_reject;
    use rbitcoin_ibd::ibd::state::IbdWorkState;

    let (_dir, hub0) = rbitcoin_net::chain::tiny_regtest_hub_labeled("script-drop-tail");
    let hub = Arc::new(hub0);
    hub.ensure_genesis().unwrap();
    let tip = hub.tip_hash().unwrap();
    let time = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest)
        .header
        .time;
    let head_blk = mine_empty_regtest(tip, time + 600, 1);
    let tail_blk = mine_empty_regtest(head_blk.block_hash(), time + 1200, 2);
    let head = head_blk.block_hash();
    let tail = tail_blk.block_hash();
    let wave = [(1, head, &head_blk), (2, tail, &tail_blk)];
    let mut st = IbdWorkState::new(Vec::new(), Some(tip), Some(0));
    st.record_height(head, 1);
    st.record_height(tail, 2);
    st.max_ordered_height = 2;
    let feed = Arc::new(ConfirmFeed::new());
    st.confirm_feed = Some(Arc::clone(&feed));
    hub.query.set_lookup_taken_hi(Some(2));
    rearm_script_reject(
        &hub,
        &feed,
        false,
        false,
        ConfirmRejectClass::ConsensusInvalid,
        &wave,
    );
    assert!(feed.dropped_body(&head), "the event hash stays unfetched");
    assert!(
        !feed.dropped_body(&tail),
        "the inflight tail is not a dropped verdict"
    );
    assert!(need_hash_at(&mut st, &hub, 1, 1).is_none());
    assert_eq!(
        need_hash_at(&mut st, &hub, 2, 1),
        Some(tail),
        "densify still asks for the tail"
    );
    rbitcoin_ibd::ibd::events::apply_confirm_reject(
        &mut st,
        1,
        head,
        ConfirmRejectClass::ConsensusInvalid,
        "mandatory-script-verify-flag-failed",
        Some(hub.query.as_ref()),
        Some(&hub),
        1,
        Some(feed.as_ref()),
        None,
        RejectParent {
            hash: Some(tail),
            unreadable: false,
        },
    );
    assert!(!feed.dropped_body(&head), "apply releases the event hash");
    assert!(!feed.dropped_body(&tail));
    assert_eq!(need_hash_at(&mut st, &hub, 1, 1), Some(head));
    assert_eq!(need_hash_at(&mut st, &hub, 2, 1), Some(tail));
    let holes = contiguous_tip_holes(&mut st, &hub, 4);
    assert!(
        holes.contains(&tail),
        "the tip walk stops on a held tail: {holes:?}"
    );
}

/// A cancelled write drops the load plan. A retried or engine-fault script
/// wave goes back on the body queue. A peer's invalid block is a one-block
/// consensus reject and does not take these arms. The confirm thread does.
#[test]
fn write_cancel_and_script_reject_requeue() {
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::confirm::{apply_write_reject, rearm_script_reject};
    use std::sync::atomic::{AtomicBool, Ordering};

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("script-reject-requeue");
    hub.ensure_genesis().unwrap();
    let tip = hub.tip_hash().unwrap();
    let time = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest)
        .header
        .time;
    let b1 = mine_empty_regtest(tip, time + 600, 1);
    let b2 = mine_empty_regtest(b1.block_hash(), time + 1200, 2);
    let wave = [(1, b1.block_hash(), &b1), (2, b2.block_hash(), &b2)];

    let reset = AtomicBool::new(false);
    let feed = ConfirmFeed::new();
    apply_write_reject(&hub, &feed, ConfirmRejectClass::Cancelled, &[], &reset);
    assert!(
        reset.load(Ordering::Acquire),
        "a cancelled write drops the load plan"
    );
    let reset = AtomicBool::new(false);
    apply_write_reject(
        &hub,
        &feed,
        ConfirmRejectClass::ConsensusInvalid,
        &wave[..1],
        &reset,
    );
    assert!(
        !reset.load(Ordering::Acquire),
        "a consensus write re-arms and keeps the load plan"
    );

    let feed = ConfirmFeed::new();
    rearm_script_reject(
        &hub,
        &feed,
        true,
        false,
        ConfirmRejectClass::ConsensusInvalid,
        &wave,
    );
    assert!(
        hub.query.block_queue_has_height(1) && hub.query.block_queue_has_height(2),
        "a retried script wave is back on the queue"
    );
    for ht in [1, 2] {
        hub.query.block_queue_dequeue_height(ht).unwrap();
    }
    let feed = ConfirmFeed::new();
    rearm_script_reject(
        &hub,
        &feed,
        false,
        false,
        ConfirmRejectClass::EngineFault,
        &wave,
    );
    assert!(
        hub.query.block_queue_has_height(1) && hub.query.block_queue_has_height(2),
        "an engine-fault script wave is back on the queue"
    );
    assert!(!feed.single_block());
    for ht in [1, 2] {
        hub.query.block_queue_dequeue_height(ht).unwrap();
    }

    let feed = ConfirmFeed::new();
    rearm_script_reject(
        &hub,
        &feed,
        false,
        true,
        ConfirmRejectClass::ConsensusInvalid,
        &wave,
    );
    assert!(
        hub.query.block_queue_has_height(1),
        "a session fault keeps the consensus wave"
    );
    assert!(
        !feed.dropped_body(&b1.block_hash()),
        "a session fault does not hold the hash off getdata"
    );
    for ht in [1, 2] {
        hub.query.block_queue_dequeue_height(ht).unwrap();
    }

    let feed = ConfirmFeed::new();
    rearm_script_reject(
        &hub,
        &feed,
        false,
        false,
        ConfirmRejectClass::Cascade,
        &wave[..1],
    );
    assert!(
        !feed.dropped_body(&b1.block_hash()),
        "a one-block cascade is not a dropped consensus verdict"
    );
}

/// The 5s cut is the gap between two publishes on the confirm thread.
/// A wall-clock journey would sleep to tell `<` from `<=`. The operator
/// sees the progress line; this passes the timestamp the thread would.
/// A fresh thread owns the clock, so a later publish cannot sit in the future.
#[test]
fn confirm_progress_publishes_on_a_five_second_boundary() {
    use rbitcoin_ibd::ibd::confirm::publish_confirm_progress_at;
    use std::time::{Duration, Instant};

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("confirm-progress");
    hub.ensure_genesis().unwrap();
    let published = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let query = &hub.query;
                let t0 = Instant::now();
                publish_confirm_progress_at(query, t0);
                let first = query.published_owned_sizes().h2h_keys;
                assert_eq!(first, query.process_owned_size_snapshot().h2h_keys);
                hub.confirm_empty_regtest(1).unwrap();
                let live = query.process_owned_size_snapshot().h2h_keys;
                assert_ne!(live, first, "a confirmed block grows the live height map");
                publish_confirm_progress_at(query, t0 + Duration::from_secs(4));
                assert_eq!(
                    query.published_owned_sizes().h2h_keys,
                    first,
                    "four seconds does not publish again"
                );
                publish_confirm_progress_at(query, t0 + Duration::from_secs(5));
                assert_eq!(
                    query.published_owned_sizes().h2h_keys,
                    live,
                    "five seconds publishes again"
                );
            })
            .join()
    });
    assert!(published.is_ok(), "progress clock panicked");
}

fn cover_parent_fence(hub: &rbitcoin_net::chain::ChainHub) {
    let max = hub.query.store().fence_max_connected_fk();
    if max > 0 {
        hub.query.note_head_drain_fk(max);
    }
    assert!(
        hub.query.head_covers_fence(),
        "drain {} fence {}",
        hub.query.head_drain_fk(),
        hub.query.store().fence_max_connected_fk()
    );
}

fn uncover_parent_fence(hub: &rbitcoin_net::chain::ChainHub) {
    if !hub.query.head_covers_fence() {
        return;
    }
    let store = hub.query.store();
    let first = store.fence_max_connected_fk().saturating_add(10).max(1);
    let header_fk = rbitcoin_primitives::Fk(first);
    store
        .header_txs
        .put_range(
            &rbitcoin_store::ClassCWrite::for_test(),
            header_fk,
            rbitcoin_primitives::Fk(first),
            1,
        )
        .unwrap();
    store
        .height_fence_extend(rbitcoin_primitives::Height(50), header_fk)
        .unwrap();
    assert!(
        !hub.query.head_covers_fence(),
        "a fence run past the drain is not covered"
    );
}

struct ParentClockGuard;
impl Drop for ParentClockGuard {
    fn drop(&mut self) {
        rbitcoin_ibd::ibd::confirm::set_parent_check_clock(None);
    }
}

/// Parent stamp: off-tip waits out the deadline, a stop does not, an uncovered
/// fence on the tip is an engine miss, and a disconnect during the read retries.
/// The clock is injected so the test does not sleep 10s. A peer block on a
/// stopped node, or a reorg during the parent read, is what a session runs.
#[test]
fn parent_check_reads_the_tip() {
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::confirm::{
        check_missing_parent, parent_now, set_parent_check_clock, ParentCheck,
    };
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let _guard = ParentClockGuard;
    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("parent-check-read");
    hub.ensure_genesis().unwrap();
    cover_parent_fence(&hub);
    let tip = hub.tip_hash().unwrap();
    let time = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest)
        .header
        .time;
    let on_tip = mine_empty_regtest(tip, time + 600, 1);
    let off = mine_empty_regtest(
        bitcoin::BlockHash::from_byte_array([0x44; 32]),
        time + 600,
        1,
    );

    let feed = ConfirmFeed::new();
    feed.request_stop();
    let start = Instant::now() + Duration::from_secs(3_600);
    set_parent_check_clock(Some(start));
    assert_eq!(check_missing_parent(&hub, &feed, &off), ParentCheck::OffTip);
    assert!(
        parent_now().saturating_duration_since(start) < Duration::from_secs(1),
        "a stopped feed does not wait out the parent deadline"
    );
    set_parent_check_clock(Some(start));
    assert_eq!(
        check_missing_parent(&hub, &feed, &on_tip),
        ParentCheck::OffTip,
        "confirm is stopping, so a tip parent is a retry"
    );
    assert!(parent_now().saturating_duration_since(start) < Duration::from_secs(1));

    let feed = ConfirmFeed::new();
    set_parent_check_clock(Some(start));
    assert_eq!(
        check_missing_parent(&hub, &feed, &off),
        ParentCheck::OffTip,
        "an off-tip parent retries after the deadline"
    );
    assert!(
        parent_now().saturating_duration_since(start) >= Duration::from_secs(9),
        "the off-tip wait runs to the deadline"
    );

    uncover_parent_fence(&hub);
    set_parent_check_clock(Some(start));
    assert_eq!(
        check_missing_parent(&hub, &feed, &on_tip),
        ParentCheck::Engine,
        "the tip's parent is missing from tx.head after the deadline"
    );
    assert!(
        parent_now().saturating_duration_since(start) >= Duration::from_secs(9),
        "an uncovered fence waits out the deadline"
    );

    cover_parent_fence(&hub);
    set_parent_check_clock(Some(start));
    // The parent read waits on the HDD spindle, after it has sampled the
    // disconnect generation. A reorg noted while that read is parked is a retry.
    hub.query.store().set_datadir_hdd(true);
    let (tx, rx) = mpsc::channel();
    std::thread::scope(|scope| {
        let hold = hub.query.store().spindle_hold();
        scope.spawn(|| {
            let _ = tx.send(check_missing_parent(&hub, &feed, &on_tip));
        });
        std::thread::sleep(Duration::from_millis(200));
        assert!(
            rx.try_recv().is_err(),
            "the parent read did not wait for the spindle"
        );
        hub.query.note_disconnect_height(1);
        drop(hold);
        let saw = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("parent read did not finish after the spindle");
        assert_eq!(
            saw,
            ParentCheck::OffTip,
            "a disconnect during the parent read retries the block"
        );
    });
}

/// A stale load offers a body the node has not connected and skips one it has.
/// The confirm thread does this when its load epoch is no longer current.
/// A peer does not send that epoch.
#[test]
fn unconnected_stale_body_returns_to_the_queue() {
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::confirm::reoffer_blocks_to_body_queue;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("stale-body");
    hub.ensure_genesis().unwrap();
    let tip = hub.tip_hash().unwrap();
    let time = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest)
        .header
        .time;
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let fresh = mine_empty_regtest(tip, time + 600, 1);
    assert!(hub.has_block(&genesis.block_hash()));
    assert!(!hub.has_block(&fresh.block_hash()));
    reoffer_blocks_to_body_queue(
        &hub,
        [
            (1, genesis.block_hash(), &genesis, None),
            (2, fresh.block_hash(), &fresh, None),
        ],
    );
    assert!(
        !hub.query.block_queue_has_height(1),
        "a connected body stays off the queue"
    );
    assert!(
        hub.query.block_queue_has_height(2),
        "an unconnected body is offered back"
    );
}

/// A lone consensus load reject drops the block. `&&` becoming `||` treats
/// that reject as a cascade and puts the body back. The confirm thread
/// classifies the load error. A peer sees the block stay off the tip, which
/// a cascade that immediately retries can also produce.
#[test]
fn load_consensus_rewind_drops_the_block() {
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::confirm::{
        rewind_after_load_reject, ConfirmRejectClass, LoadAheadState,
    };

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("load-rewind");
    hub.ensure_genesis().unwrap();
    let tip = hub.tip_hash().unwrap();
    let time = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest)
        .header
        .time;
    let head = mine_empty_regtest(tip, time + 600, 1);
    let feed = ConfirmFeed::new();
    let mut st = LoadAheadState::new(&hub);
    rewind_after_load_reject(
        &feed,
        &hub,
        &mut st,
        1,
        ConfirmRejectClass::ConsensusInvalid,
        false,
        &[(1, head.block_hash(), &head, None)],
    );
    assert!(
        !hub.query.block_queue_has_height(1),
        "a one-block consensus reject drops the body"
    );
    assert!(!feed.single_block());
}

/// A stopped confirm does not wait out the parent deadline. Off-tip and
/// on-tip both retry. Same stop arm as `parent_check_reads_the_tip`, on the
/// real clock, bounded so a passing run stays under two seconds.
#[test]
fn stopped_parent_check_is_off_tip() {
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::confirm::{check_missing_parent, ParentCheck};
    use std::time::{Duration, Instant};

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("parent-check-stop");
    hub.ensure_genesis().unwrap();
    let tip = hub.tip_hash().unwrap();
    let time = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest)
        .header
        .time;
    let on_tip = mine_empty_regtest(tip, time + 600, 1);
    let off = mine_empty_regtest(
        bitcoin::BlockHash::from_byte_array([0x44; 32]),
        time + 600,
        1,
    );
    let feed = ConfirmFeed::new();
    feed.request_stop();
    let t0 = Instant::now();
    assert_eq!(check_missing_parent(&hub, &feed, &off), ParentCheck::OffTip);
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "a stopped feed does not wait out the parent deadline"
    );
    assert_eq!(
        check_missing_parent(&hub, &feed, &on_tip),
        ParentCheck::OffTip,
        "confirm is stopping, so a tip parent is a retry"
    );
}

#[test]
fn accepted_block_wire_keeps_each_blocks_size() {
    use rbitcoin_ibd::ibd::confirm::accepted_block_wire;
    assert_eq!(accepted_block_wire(&[144, 10_145], 0), 144);
    assert_eq!(accepted_block_wire(&[144, 10_145], 1), 10_145);
}

#[test]
fn a_lower_match_installs_the_new_byte_remainder() {
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(80_000), 4_000, Some(0));
    feed.set_unproven_bounds(Some(80_000), 2_000, Some(1_000));
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(1_000));
}

/// Lookup stops before the remainder reaches zero when the next body is larger.
#[test]
fn a_body_larger_than_the_remainder_holds_the_byte_lead() {
    use rbitcoin_ibd::ibd::confirm::take_unproven_lead;
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(80_000), 0, Some(1_000));
    assert!(!feed.byte_lead_holds());
    assert_eq!(
        take_unproven_lead(&feed, Some(&[2_000]), vec![1]),
        Vec::<u32>::new()
    );
    assert_eq!(feed.unproven_bytes_left(), Some(1_000));
    assert!(feed.byte_lead_holds());
    assert_eq!(
        take_unproven_lead(&feed, None, vec![1]),
        Vec::<u32>::new(),
        "a missing size does not clear the short lead"
    );
    assert!(feed.byte_lead_holds());
    feed.set_unproven_bounds(Some(80_000), 0, Some(100));
    assert_eq!(take_unproven_lead(&feed, Some(&[100]), vec![1]), vec![1]);
    assert_eq!(feed.unproven_bytes_left(), Some(0));
    assert!(
        feed.byte_lead_holds(),
        "a remainder of zero still holds the lead"
    );
}

/// Offer installs the same height cap, match, and byte allowance on later
/// turns. That repeat leaves a remainder lookup already set.
#[test]
fn an_unchanged_lead_install_leaves_the_remainder() {
    let feed = ConfirmFeed::new();
    feed.install_unproven_bounds(Some(10_000), 0, Some(1_000));
    feed.inner.lock().unwrap().lead_bytes_left = Some(1);
    feed.install_unproven_bounds(Some(10_000), 0, Some(1_000));
    assert_eq!(
        feed.inner.lock().unwrap().lead_bytes_left,
        Some(1),
        "the same allowance does not lock and rewrite the remainder"
    );
    feed.inner.lock().unwrap().lead_bytes_left = Some(1);
    feed.install_unproven_bounds(Some(10_000), 0, Some(0));
    assert_eq!(
        feed.inner.lock().unwrap().lead_bytes_left,
        Some(0),
        "a zero allowance is still a cap"
    );
    feed.install_unproven_bounds(Some(10_000), 4, Some(0));
    assert_eq!(feed.inner.lock().unwrap().lead_from, 4);
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(0));
}

/// Releasing a height does not put the bytes back. The next install of the
/// same allowance subtracts only what is still reserved.
#[test]
fn the_same_allowance_install_refreshes_after_release() {
    use rbitcoin_ibd::ibd::confirm::take_unproven_lead;
    let feed = ConfirmFeed::new();
    feed.install_unproven_bounds(Some(10_000), 0, Some(1_000));
    assert_eq!(take_unproven_lead(&feed, Some(&[40]), vec![1]), vec![1]);
    feed.release_lead_reserve(1);
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(960));
    feed.install_unproven_bounds(Some(10_000), 0, Some(1_000));
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(1_000));
}

/// The match did not move. A rewind dropped the spent bytes, so the walk
/// reports a fresh allowance and confirm may use it.
#[test]
fn the_same_match_installs_a_fresh_allowance() {
    use rbitcoin_ibd::ibd::confirm::take_unproven_lead;
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(10_000), 0, Some(100));
    assert_eq!(take_unproven_lead(&feed, Some(&[40]), vec![1]), vec![1]);
    feed.set_unproven_bounds(Some(10_000), 0, Some(1_000));
    assert_eq!(
        feed.inner.lock().unwrap().lead_bytes_left,
        Some(960),
        "bytes still reserved come out of the fresh allowance"
    );
    feed.release_lead_reserve(1);
    feed.set_unproven_bounds(Some(10_000), 0, Some(1_000));
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(1_000));
    assert_eq!(
        take_unproven_lead(&feed, Some(&[100]), vec![2]),
        vec![2],
        "the fresh allowance pays for the next block"
    );
}

#[test]
fn clear_returns_bytes_reserved_and_not_yet_accepted() {
    use rbitcoin_ibd::ibd::confirm::take_unproven_lead;
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(10), 0, Some(100));
    let claimed = take_unproven_lead(&feed, Some(&[40]), vec![1]);
    assert_eq!(claimed, vec![1]);
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(60));
    feed.clear(0);
    assert!(feed.inner.lock().unwrap().lead_reserved.is_empty());
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(100));
}

/// Load can drop a stale batch before it records a claim. Lookup already
/// reserved those heights and no Accepted follows, so dropping that batch
/// must give the reservation back too.
#[test]
fn a_stale_load_batch_releases_its_lead_reservation() {
    use rbitcoin_ibd::ibd::confirm::{take_unproven_lead, ConfirmFeed};
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(10), 0, Some(40));
    assert_eq!(take_unproven_lead(&feed, Some(&[40]), vec![1]), vec![1]);
    let claim_epoch = feed.epoch();
    feed.drop_plan();
    assert!(
        feed.inner.lock().unwrap().lead_reserved.contains_key(&1),
        "the rewind itself keeps the reservation"
    );
    // Load drops the stale batch before claiming it, then reoffers the body.
    feed.finish_stale_plan([1], Some(claim_epoch));
    assert!(
        !feed.inner.lock().unwrap().lead_reserved.contains_key(&1),
        "a stale load batch gives its bytes back"
    );
    feed.install_unproven_bounds(Some(10), 0, Some(40));
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(40));
}

/// A plan rewind clears inflight, so a new lookup can take the same height
/// and share its reservation. The old claim dropping must not take the charge
/// the new claim still owns.
#[test]
fn a_stale_drop_keeps_a_reservation_a_new_claim_still_owns() {
    use rbitcoin_ibd::ibd::confirm::take_unproven_lead;
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(10), 0, Some(40));
    assert_eq!(take_unproven_lead(&feed, Some(&[40]), vec![1]), vec![1]);
    let first_epoch = feed.epoch();
    {
        let mut g = feed.inner.lock().unwrap();
        g.inflight.insert(1);
        g.claimed_epoch.insert(1, first_epoch);
    }
    feed.drop_plan();
    assert_eq!(
        take_unproven_lead(&feed, Some(&[40]), vec![1]),
        vec![1],
        "the new claim reuses the reservation without a second charge"
    );
    let second_epoch = feed.epoch();
    feed.finish_stale_plan([1], Some(first_epoch));
    assert!(
        feed.inner.lock().unwrap().lead_reserved.contains_key(&1),
        "the new claim still owns the charge"
    );
    feed.finish_stale_plan([1], Some(second_epoch));
    assert!(!feed.inner.lock().unwrap().lead_reserved.contains_key(&1));
    feed.install_unproven_bounds(Some(10), 0, Some(40));
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(40));
}

/// An old writer can finish after a rewind while a new load has already
/// claimed the same height. The old finish must leave the new claim in flight
/// and keep its reservation.
#[test]
fn an_old_writer_leaves_a_newer_load_claim_in_flight() {
    use rbitcoin_ibd::ibd::confirm::take_unproven_lead;
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(10), 0, Some(40));
    assert_eq!(take_unproven_lead(&feed, Some(&[40]), vec![1]), vec![1]);
    let old_epoch = feed.epoch();
    {
        let mut g = feed.inner.lock().unwrap();
        g.inflight.insert(1);
        g.claimed_epoch.insert(1, old_epoch);
    }
    feed.drop_plan();
    assert_eq!(take_unproven_lead(&feed, Some(&[40]), vec![1]), vec![1]);
    let new_epoch = feed.epoch();
    {
        let mut g = feed.inner.lock().unwrap();
        g.inflight.insert(1);
        g.claimed_epoch.insert(1, new_epoch);
    }
    feed.finish_claim([1], old_epoch);
    {
        let g = feed.inner.lock().unwrap();
        assert!(
            g.inflight.contains(&1),
            "the new load claim stays in flight"
        );
        assert_eq!(
            g.claimed_epoch.get(&1),
            Some(&new_epoch),
            "the old writer does not replace the new load epoch"
        );
        assert!(
            g.lead_reserved.contains_key(&1),
            "the new claim keeps its reservation"
        );
    }
    feed.finish_stale_plan([1], Some(new_epoch));
    assert!(!feed.holds(1));
    assert!(!feed.inner.lock().unwrap().lead_reserved.contains_key(&1));
}

/// A pre-write stale batch did not commit. A connected height belongs to
/// another batch whose Accepted is still pending, so its reservation stays;
/// an unconnected height has no event coming and returns its bytes now.
#[test]
fn a_pre_write_stale_batch_keeps_a_connected_heights_reservation() {
    use crate::Mine;
    use rbitcoin_ibd::ibd::confirm::{finish_pre_write_stale, take_unproven_lead};
    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("pre-write-stale-claim");
    let hub = std::sync::Arc::new(hub);
    hub.ensure_genesis().unwrap();
    hub.mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x51]), Vec::new())
        .unwrap();
    let missing = BlockHash::from_byte_array([0x55; 32]);

    let connected = ConfirmFeed::new();
    connected.set_unproven_bounds(Some(10), 0, Some(40));
    assert_eq!(
        take_unproven_lead(&connected, Some(&[40]), vec![1]),
        vec![1]
    );
    let first = connected.epoch();
    connected.drop_plan();
    assert_eq!(
        take_unproven_lead(&connected, Some(&[40]), vec![1]),
        vec![1]
    );
    let second = connected.epoch();
    connected.finish_claim([1], first);
    finish_pre_write_stale(&hub, &connected, &[(1, missing.to_byte_array())], second);
    assert!(
        connected
            .inner
            .lock()
            .unwrap()
            .lead_reserved
            .contains_key(&1),
        "a different hash at the connected height still waits for Accepted"
    );
    connected.release_lead_reserve(1);
    assert!(!connected
        .inner
        .lock()
        .unwrap()
        .lead_reserved
        .contains_key(&1));

    let unconnected = ConfirmFeed::new();
    unconnected.set_unproven_bounds(Some(10), 0, Some(40));
    assert_eq!(
        take_unproven_lead(&unconnected, Some(&[40]), vec![2]),
        vec![2]
    );
    let first = unconnected.epoch();
    unconnected.drop_plan();
    assert_eq!(
        take_unproven_lead(&unconnected, Some(&[40]), vec![2]),
        vec![2]
    );
    let second = unconnected.epoch();
    unconnected.finish_claim([2], first);
    finish_pre_write_stale(&hub, &unconnected, &[(2, missing.to_byte_array())], second);
    assert!(
        !unconnected
            .inner
            .lock()
            .unwrap()
            .lead_reserved
            .contains_key(&2),
        "an unconnected height returns its bytes at once"
    );
}

/// A replacement body at a height that still holds a reservation may be
/// larger. The claim charges the increase so the reservation covers it.
#[test]
fn a_larger_replacement_body_charges_the_difference() {
    use rbitcoin_ibd::ibd::confirm::take_unproven_lead;
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(10), 0, Some(100));
    assert_eq!(take_unproven_lead(&feed, Some(&[40]), vec![1]), vec![1]);
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(60));
    assert_eq!(feed.inner.lock().unwrap().lead_reserved[&1], 40);
    assert_eq!(take_unproven_lead(&feed, Some(&[60]), vec![1]), vec![1]);
    assert_eq!(
        feed.inner.lock().unwrap().lead_bytes_left,
        Some(40),
        "the larger replacement charges 20 more"
    );
    assert_eq!(feed.inner.lock().unwrap().lead_reserved[&1], 60);
    assert_eq!(take_unproven_lead(&feed, Some(&[30]), vec![1]), vec![1]);
    assert_eq!(
        feed.inner.lock().unwrap().lead_bytes_left,
        Some(40),
        "a smaller replacement does not refund"
    );
    assert_eq!(
        take_unproven_lead(&feed, Some(&[110]), vec![1]),
        Vec::<u32>::new(),
        "an increase past the remainder stops the run"
    );
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(40));
}

/// A failed write can leave a connected height in the batch. That height
/// still sends Accepted and keeps its reservation; only the unwritten ones
/// are released.
#[test]
fn a_failed_write_sends_accepted_for_committed_heights_only() {
    use rbitcoin_ibd::ibd::confirm::{settle_failed_write, take_unproven_lead, ConfirmEvent};
    use rbitcoin_ibd::ibd::status::LoopStats;
    use std::sync::atomic::AtomicU32;
    use std::sync::mpsc;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("failed-write-settle");
    hub.ensure_genesis().unwrap();
    let genesis = hub.tip_hash().unwrap();
    let missing = BlockHash::from_byte_array([0x55; 32]);
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(10), 0, Some(80));
    assert_eq!(
        take_unproven_lead(&feed, Some(&[40, 40]), vec![2, 3]),
        vec![2, 3]
    );
    {
        let mut g = feed.inner.lock().unwrap();
        g.inflight.insert(2);
        g.inflight.insert(3);
        g.claimed_epoch.insert(2, feed.epoch());
        g.claimed_epoch.insert(3, feed.epoch());
    }
    let (tx, rx) = mpsc::channel();
    let stats = LoopStats::default();
    let accepted = AtomicU32::new(0);
    settle_failed_write(
        &hub,
        &feed,
        &tx,
        &[(2, missing.to_byte_array()), (3, genesis.to_byte_array())],
        &[12, 34],
        feed.epoch(),
        &stats,
        &accepted,
    );
    match rx.try_recv() {
        Ok(ConfirmEvent::Accepted {
            hash,
            height,
            wire_bytes,
        }) => {
            assert_eq!(hash, genesis);
            assert_eq!(height, 3);
            assert_eq!(wire_bytes, 34);
        }
        _ => panic!("expected Accepted for the committed height"),
    }
    assert!(rx.try_recv().is_err(), "the unwritten height has no event");
    assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 1);
    let g = feed.inner.lock().unwrap();
    assert!(
        !g.lead_reserved.contains_key(&2),
        "the unwritten height gives its bytes back"
    );
    assert!(
        g.lead_reserved.contains_key(&3),
        "the committed height keeps its reservation for Accepted"
    );
}

/// A body in the RAM cache can be a side branch. A failed write must not call
/// it accepted or keep its reservation just because `has_block` sees it.
#[test]
fn a_failed_write_does_not_accept_a_cache_only_body() {
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::confirm::{settle_failed_write, take_unproven_lead};
    use rbitcoin_ibd::ibd::status::LoopStats;
    use std::sync::atomic::AtomicU32;
    use std::sync::mpsc;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("failed-write-cache-only");
    hub.ensure_genesis().unwrap();
    let tip = hub.tip_hash().unwrap();
    let time = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest)
        .header
        .time;
    let block = mine_empty_regtest(tip, time + 600, 1);
    let hash = block.block_hash();
    hub.cache.inner.write().unwrap().by_hash.insert(hash, block);
    assert!(hub.has_block(&hash));
    assert!(!hub.is_connected(&hash));
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(10), 0, Some(40));
    assert_eq!(take_unproven_lead(&feed, Some(&[40]), vec![1]), vec![1]);
    let (tx, rx) = mpsc::channel();
    let stats = LoopStats::default();
    let accepted = AtomicU32::new(0);
    settle_failed_write(
        &hub,
        &feed,
        &tx,
        &[(1, hash.to_byte_array())],
        &[40],
        feed.epoch(),
        &stats,
        &accepted,
    );
    assert!(rx.try_recv().is_err(), "a cache-only body is not Accepted");
    assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(
        !feed.inner.lock().unwrap().lead_reserved.contains_key(&1),
        "an unconfirmed height gives its bytes back"
    );
}

/// A load failure can clear the feed before Accepted is drained. Bytes for a
/// block already at the tip stay reserved. Bytes above the tip come back.
#[test]
fn clear_refunds_only_heights_above_the_confirmed_tip() {
    use rbitcoin_ibd::ibd::confirm::take_unproven_lead;
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(10), 0, Some(100));
    assert_eq!(
        take_unproven_lead(&feed, Some(&[30, 30, 30]), vec![2, 3, 5]),
        vec![2, 3, 5]
    );
    feed.clear(3);
    let g = feed.inner.lock().unwrap();
    assert!(g.lead_reserved.contains_key(&2));
    assert!(
        g.lead_reserved.contains_key(&3),
        "a reservation at the confirmed tip stays reserved"
    );
    assert!(!g.lead_reserved.contains_key(&5));
    assert_eq!(g.lead_bytes_left, Some(40));
}

/// A refund after a clamped remainder stays inside the installed allowance.
/// Reservations still held come out before the next lookup, with no install
/// in between.
#[test]
fn clear_after_a_clamped_allowance_does_not_overspend() {
    use rbitcoin_ibd::ibd::confirm::take_unproven_lead;
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(10), 0, Some(100));
    assert_eq!(
        take_unproven_lead(&feed, Some(&[30, 30, 30]), vec![2, 3, 5]),
        vec![2, 3, 5]
    );
    feed.install_unproven_bounds(Some(10), 0, Some(50));
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(0));
    feed.clear(3);
    assert_eq!(
        feed.inner.lock().unwrap().lead_bytes_left,
        Some(0),
        "the remainder is the allowance minus reservations still held"
    );
    assert_eq!(
        take_unproven_lead(&feed, Some(&[30]), vec![4]),
        Vec::<u32>::new(),
        "lookup cannot spend the refund before the next install"
    );
}

#[test]
fn an_uncapped_lookup_keeps_the_wave() {
    use rbitcoin_ibd::ibd::confirm::take_unproven_lead;
    let feed = ConfirmFeed::new();
    let wave = vec![1, 2, 3];
    assert_eq!(take_unproven_lead(&feed, None, wave.clone()), wave);
    feed.set_unproven_bounds(Some(1), 0, None);
    assert_eq!(take_unproven_lead(&feed, None, vec![1, 2, 3]), vec![1]);
    feed.install_unproven_bounds(None, 0, None);
    assert_eq!(take_unproven_lead(&feed, None, vec![4, 5]), vec![4, 5]);

    let bytes = ConfirmFeed::new();
    bytes.set_unproven_bounds(None, 0, Some(1));
    assert_eq!(
        take_unproven_lead(&bytes, Some(&[5]), vec![4]),
        Vec::<u32>::new()
    );
    bytes.install_unproven_bounds(None, 0, None);
    assert_eq!(
        take_unproven_lead(&bytes, Some(&[5]), vec![4]),
        vec![4],
        "lifting the byte cap keeps the wave"
    );
}

#[test]
fn a_byte_cap_stops_when_the_wave_has_no_size() {
    use rbitcoin_ibd::ibd::confirm::take_unproven_lead;
    let feed = ConfirmFeed::new();
    feed.set_unproven_bounds(Some(10), 0, Some(100));
    assert_eq!(
        take_unproven_lead(&feed, Some(&[40]), vec![1, 2]),
        vec![1],
        "a height with no copied size does not pass the byte cap"
    );
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(60));
}

#[test]
fn a_lifted_lead_is_not_rewritten() {
    use rbitcoin_ibd::ibd::confirm::take_unproven_lead;
    let feed = ConfirmFeed::new();
    feed.install_unproven_bounds(Some(10), 0, Some(100));
    assert_eq!(take_unproven_lead(&feed, Some(&[40]), vec![1]), vec![1]);
    feed.release_lead_reserve(1);
    assert!(feed.inner.lock().unwrap().lead_reserved.is_empty());
    assert_eq!(feed.inner.lock().unwrap().lead_bytes_left, Some(60));
    feed.install_unproven_bounds(None, 0, None);
    {
        let g = feed.inner.lock().unwrap();
        assert!(g.lead_reserved.is_empty());
        assert_eq!(g.lead_bytes_left, None);
        assert_eq!(g.height_limit, None);
        assert_eq!(g.lead_from, 0);
    }
    {
        let mut g = feed.inner.lock().unwrap();
        g.lead_from = 7;
    }
    feed.install_unproven_bounds(None, 0, None);
    assert_eq!(feed.inner.lock().unwrap().lead_from, 7);
    feed.release_lead_reserve(1);
    assert_eq!(feed.inner.lock().unwrap().lead_from, 7);
}

/// The confirm engine, not the offer list, is what spends the lead.
struct LeadEngine {
    dir: rbitcoin_query::testutil::TempDir,
    hub: Arc<rbitcoin_net::chain::ChainHub>,
    feed: Arc<ConfirmFeed>,
    engine: std::thread::JoinHandle<()>,
    wires: Vec<u64>,
    rx: std::sync::mpsc::Receiver<rbitcoin_ibd::ibd::confirm::ConfirmEvent>,
}

fn engine_with_blocks(
    label: &str,
    n: u32,
    bounds: impl FnOnce(&[u64]) -> (Option<u32>, u32, Option<u64>),
) -> LeadEngine {
    use bitcoin::consensus::encode::serialize;
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::confirm::spawn_confirm_engine;
    use rbitcoin_ibd::ibd::status::LoopStats;
    use std::sync::atomic::AtomicU32;
    use std::sync::mpsc;

    let (dir, hub0) = rbitcoin_net::chain::tiny_regtest_hub_labeled(label);
    hub0.query.enter_direct_index_mode().unwrap();
    let hub = Arc::new(hub0);
    hub.ensure_genesis().unwrap();
    let time = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest)
        .header
        .time;
    let mut prev = hub.tip_hash().unwrap();
    let mut prev_time = time;
    let mut wires = Vec::new();
    for i in 1..=n {
        let block = mine_empty_regtest(prev, prev_time + 600, i);
        hub.ensure_header(&block.header).unwrap();
        let wire = serialize(&block);
        hub.query
            .block_queue_enqueue(i, block.block_hash().to_byte_array(), 1, &wire)
            .unwrap();
        wires.push(wire.len() as u64);
        prev = block.block_hash();
        prev_time = block.header.time;
    }
    let feed = Arc::new(ConfirmFeed::new());
    let bounds = bounds(&wires);
    feed.set_unproven_bounds(bounds.0, bounds.1, bounds.2);
    // One block per write, so a merged extra cannot hide a missing first part.
    feed.request_single_block(u32::MAX - 1);
    let (tx, rx) = mpsc::channel();
    let (engine, _queues) = spawn_confirm_engine(
        Arc::clone(&hub),
        Arc::clone(&feed),
        tx,
        Arc::new(AtomicU32::new(0)),
        Arc::new(LoopStats::default()),
    );
    LeadEngine {
        dir,
        hub,
        feed,
        engine,
        wires,
        rx,
    }
}

#[test]
fn rpc_tip_read_fails_when_a_writer_cannot_extract_its_headers() {
    use rbitcoin_ibd::ibd::{received_tip_idle, state::IbdWorkState};
    use std::time::{Duration, Instant};

    let e = engine_with_blocks("tip-read-writer", 0, |_| (None, 0, None));
    let mut st = IbdWorkState::new(vec![], e.hub.tip_hash(), e.hub.tip_height());
    st.confirm_feed = Some(Arc::clone(&e.feed));
    let hash = BlockHash::from_byte_array([1; 32]);
    st.record_height(hash, 1);
    e.feed.inner.lock().unwrap().inflight.insert(1);
    crate::send_incomplete_batch(&e.hub.query, hash, e.feed.epoch());
    let deadline = Instant::now() + Duration::from_secs(5);
    while e.hub.query.confirm_write_attached() {
        assert!(Instant::now() < deadline, "writer did not detach");
        std::thread::yield_now();
    }
    let live = received_tip_idle(&st, &e.hub);
    stop_confirm_engine(&e.feed, e.engine);
    assert!(!e.feed.holds(1));
    assert_eq!(e.hub.tip_height(), Some(0));
    assert!(!live, "writer failed before the coordinator stopped");
    assert!(!received_tip_idle(&st, &e.hub), "writer failed before join");
    drop(e.hub);
}

#[test]
fn rpc_tip_read_stays_busy_between_rewind_and_reoffer_after_pending_expires() {
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::confirm::{load_fail_rewind_wave, LoadAheadState};
    use rbitcoin_ibd::ibd::{received_tip_idle, state::IbdWorkState};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("tip-read-retry");
    hub.ensure_genesis().unwrap();
    let mut st = IbdWorkState::new(vec![], hub.tip_hash(), hub.tip_height());
    let feed = Arc::new(ConfirmFeed::new());
    st.confirm_feed = Some(Arc::clone(&feed));
    let first = mine_empty_regtest(hub.tip_hash().unwrap(), 1_600_000_000, 1);
    let second = mine_empty_regtest(first.block_hash(), 1_600_000_600, 2);
    let wave = [
        (1, first.block_hash(), &first, None),
        (2, second.block_hash(), &second, None),
    ];
    for &(h, hash, _, _) in &wave {
        st.record_height(hash, h);
        st.body.mark_pending(hash);
        feed.inner.lock().unwrap().inflight.insert(h);
    }
    assert_eq!(
        st.body
            .expire_stale_pending_if(Duration::ZERO, |_| true)
            .len(),
        2
    );
    hub.query.set_lookup_taken_hi(Some(2));
    assert!(!received_tip_idle(&st, &hub));
    // Pause the actual retry at its queue insert, after the lookup mark fell.
    let idle = std::thread::scope(|scope| {
        let queue = hub.query.block_queue.lock().unwrap();
        scope.spawn(|| {
            load_fail_rewind_wave(
                &feed,
                &hub,
                &mut LoadAheadState::new(&hub),
                1,
                ConfirmRejectClass::Cascade,
                &wave,
            );
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while hub.query.lookup_taken_hi() != Some(0) {
            assert!(Instant::now() < deadline, "lookup did not rewind");
            std::thread::yield_now();
        }
        assert_eq!(feed.size_snap().1, 0);
        let (tx, rx) = mpsc::channel();
        let (st, hub) = (&st, &hub);
        scope.spawn(move || tx.send(received_tip_idle(st, hub)).ok());
        let idle = rx.recv_timeout(Duration::from_secs(2));
        drop(queue);
        idle
    });
    assert_eq!(idle, Ok(false), "a retry owns the bodies outside the queue");
    assert!(!received_tip_idle(&st, &hub), "both bodies requeued");
}

#[test]
fn rpc_tip_read_rechecks_a_reoffer_that_completed_during_the_queue_scan() {
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::confirm::rearm_after_reject;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("tip-read-scan");
    hub.ensure_genesis().unwrap();
    let feed = ConfirmFeed::new();
    let block = mine_empty_regtest(hub.tip_hash().unwrap(), 1_600_000_000, 1);
    hub.query.set_lookup_taken_hi(Some(1));
    // An empty scan and a later empty claim set can straddle a full retry.
    let idle = feed.tip_read_idle(|| {
        assert!(!hub.query.block_queue_has_height(1));
        assert!(rearm_after_reject(
            &hub,
            &feed,
            ConfirmRejectClass::Cascade,
            &[(1, block.block_hash(), &block)],
        ));
        assert!(!hub.query.lookup_already_taken(1));
        assert_eq!(feed.size_snap().1, 0);
        true
    });
    assert!(hub.query.block_queue_has_height(1));
    assert!(!idle, "the scan missed the newly queued body");
    assert!(feed.tip_read_idle(|| true), "a fresh scan can proceed");
}

fn stop_confirm_engine(feed: &ConfirmFeed, engine: std::thread::JoinHandle<()>) {
    feed.request_stop();
    feed.notify();
    let _ = engine.join();
}

fn tip_within(
    hub: &rbitcoin_net::chain::ChainHub,
    want: impl Fn(Option<u32>) -> bool,
    for_: std::time::Duration,
) -> Option<u32> {
    let deadline = std::time::Instant::now() + for_;
    loop {
        let tip = hub.tip_height();
        if want(tip) || std::time::Instant::now() >= deadline {
            return tip;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// Let the confirm lookup thread finish at least `n` more selection passes.
/// Each pass adds its time to `thr_lookup_other_ns`, a counter the perf log
/// publishes, and a pass that takes a wave advances `lookup_taken_hi` on the
/// same thread before the next pass adds to the counter.
fn after_lookup_passes(hub: &rbitcoin_net::chain::ChainHub, n: u32) {
    use std::sync::atomic::Ordering;
    let ns = || {
        hub.query
            .confirm_stats()
            .thr_lookup_other_ns
            .load(Ordering::Relaxed)
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut last = ns();
    let mut seen = 0;
    while seen < n {
        assert!(
            std::time::Instant::now() < deadline,
            "the lookup ran {seen} of {n} passes"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
        let now = ns();
        if now != last {
            seen += 1;
            last = now;
        }
    }
}

#[test]
fn confirm_engine_stops_when_the_lead_is_exhausted() {
    let LeadEngine {
        dir,
        hub,
        feed,
        engine,
        ..
    } = engine_with_blocks("lead-engine-height", 1, |_| (Some(0), 0, Some(u64::MAX)));
    // Three passes: whatever the first took has been marked by the third.
    after_lookup_passes(&hub, 3);
    let (taken, tip) = (hub.query.lookup_taken_hi(), hub.tip_height());
    stop_confirm_engine(&feed, engine);
    assert!(
        taken.is_none_or(|h| h == 0),
        "a zero height cap lets the lookup take no block, took {taken:?}"
    );
    assert_eq!(
        tip,
        Some(0),
        "a zero height cap does not confirm the next block"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

#[test]
fn confirm_engine_spends_the_byte_lead_once() {
    let LeadEngine {
        dir,
        hub,
        feed,
        engine,
        ..
    } = engine_with_blocks("lead-engine-bytes", 2, |wires| {
        (Some(10_000), 0, Some(wires[0]))
    });
    let tip = tip_within(
        &hub,
        |t| t.is_some_and(|h| h >= 1),
        std::time::Duration::from_secs(8),
    );
    assert_eq!(tip, Some(1), "the first block fits in the byte lead");
    // The IBD loop refreshes from accepted bytes. Those are still the full
    // budget here, and the match has not moved.
    feed.set_unproven_bounds(Some(10_000), 0, Some(1024 * 1024 * 1024));
    let tip = tip_within(
        &hub,
        |t| t.is_some_and(|h| h >= 2),
        std::time::Duration::from_secs(2),
    );
    stop_confirm_engine(&feed, engine);
    assert_eq!(
        tip,
        Some(1),
        "a refresh does not confirm the next block on the same lead"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// The confirm writer seals the tip its last batches left unsealed once no
/// batch arrives: after its receive times out, and also while a stream of
/// control messages keeps that timeout from running out.
#[test]
fn confirm_writer_seals_the_tip_when_batches_stop() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};
    for control_messages in [false, true] {
        let LeadEngine {
            dir,
            hub,
            feed,
            engine,
            rx: _events,
            ..
        } = engine_with_blocks("writer-idle-seal", 4, |_| (None, 0, None));
        let tip = tip_within(&hub, |t| t == Some(4), Duration::from_secs(8));
        assert_eq!(tip, Some(4));
        let disk_seal = || {
            rbitcoin_store::integrity::TipSeal::load(hub.query.store.path())
                .ok()
                .flatten()
                .map(|seal| seal.tip_height)
        };
        let done = AtomicBool::new(!control_messages);
        let sealed = std::thread::scope(|s| {
            s.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    let _ = hub.query.request_seqsigwit_unpin(u32::MAX);
                    std::thread::sleep(Duration::from_millis(20));
                }
            });
            let deadline = Instant::now() + Duration::from_secs(5);
            while disk_seal() != Some(4) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
            done.store(true, Ordering::Relaxed);
            disk_seal()
        });
        stop_confirm_engine(&feed, engine);
        assert_eq!(
            sealed,
            Some(4),
            "the idle writer sealed the last batches (control messages: {control_messages})"
        );
        let _ = std::fs::remove_dir_all(dir.path());
    }
}

#[test]
fn a_solo_confirm_counts_its_wire_toward_the_lead() {
    use bitcoin::consensus::encode::serialize;
    use rbitcoin_consensus::mine_empty_regtest;
    use rbitcoin_ibd::ibd::header_walk::{
        note_unproven_class_a, unproven_offer_bounds, UNPROVEN_LEAD_BYTES,
    };
    use rbitcoin_ibd::ibd::state::IbdWorkState;

    let LeadEngine {
        dir,
        hub,
        feed,
        engine,
        wires,
        rx,
    } = engine_with_blocks("lead-solo-wire", 1, |_| (None, 0, None));
    let first = next_accepted(&rx);
    assert_eq!(
        first.1, wires[0],
        "a block written by itself reports its wire size"
    );
    let prev = hub.tip_hash().unwrap();
    let prev_time = hub.header_of(&prev).unwrap().time;
    let block = mine_empty_regtest(prev, prev_time + 600, 2);
    hub.ensure_header(&block.header).unwrap();
    let wire = serialize(&block);
    hub.query
        .block_queue_enqueue(2, block.block_hash().to_byte_array(), 1, &wire)
        .unwrap();
    feed.notify();
    let second = next_accepted(&rx);
    assert_eq!(
        second.1,
        wire.len() as u64,
        "the next block, written by itself, reports its wire size"
    );
    stop_confirm_engine(&feed, engine);

    let mut st = IbdWorkState::new(Vec::new(), Some(first.0), Some(0));
    st.header_walk.origin = true;
    note_unproven_class_a(&mut st, 1, first.1);
    note_unproven_class_a(&mut st, 2, second.1);
    st.header_walk.witness_height = Some(1);
    assert_eq!(
        unproven_offer_bounds(&st).bytes_left,
        Some(UNPROVEN_LEAD_BYTES - second.1),
        "a later match keeps the bytes of a block that is still above it"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

fn next_accepted(
    rx: &std::sync::mpsc::Receiver<rbitcoin_ibd::ibd::confirm::ConfirmEvent>,
) -> (bitcoin::BlockHash, u64) {
    use rbitcoin_ibd::ibd::confirm::ConfirmEvent;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(8);
    loop {
        match rx.recv_timeout(std::time::Duration::from_millis(50)) {
            Ok(ConfirmEvent::Accepted {
                hash, wire_bytes, ..
            }) => return (hash, wire_bytes),
            Ok(ConfirmEvent::Reject { height, err, .. }) => {
                panic!("confirm reject @{height}: {err}")
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "timed out waiting for an accepted block"
                );
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                panic!("confirm engine exited before an accepted block")
            }
        }
    }
}

#[test]
fn hold_ends_at_the_stamped_millisecond() {
    // The stamped millisecond is over. Lookup's hold uses this cut.
    use rbitcoin_ibd::ibd::confirm::hold_active;
    assert!(hold_active(4, 5));
    assert!(!hold_active(5, 5));
    assert!(!hold_active(6, 5));
}

#[test]
fn unproven_lead_is_either_cap() {
    // Neither cap, height only, byte only. Lookup charges on either one.
    let feed = ConfirmFeed::new();
    assert!(!feed.unproven_lead_active());
    assert!(!feed.lead_charged_or_now(false));
    assert!(feed.lead_charged_or_now(true));
    feed.set_unproven_bounds(Some(1), 0, None);
    assert!(feed.unproven_lead_active());
    assert!(feed.lead_charged_or_now(false));
    feed.set_unproven_bounds(None, 0, Some(8));
    assert!(feed.unproven_lead_active());
    assert!(feed.lead_charged_or_now(false));
    feed.set_unproven_bounds(None, 0, None);
    assert!(!feed.unproven_lead_active());
}

#[test]
fn confirm_stage_stops_on_either_flag() {
    // Stopped or cancelled ends the stage. Scripts publish while this is false.
    use rbitcoin_ibd::ibd::confirm::confirm_stage_stopping;
    assert!(confirm_stage_stopping(true, false));
    assert!(confirm_stage_stopping(false, true));
    assert!(!confirm_stage_stopping(false, false));
}

#[test]
fn a_stale_write_drops_unless_the_session_already_counted_it() {
    // Skip-stale, a stale plan, the tip hash, and a spent batch already connected.
    use rbitcoin_ibd::ibd::confirm::{drop_stale_write, write_already_committed};
    assert!(drop_stale_write(false, true));
    assert!(!drop_stale_write(true, true));
    assert!(!drop_stale_write(false, false));
    assert!(write_already_committed(false, true, false));
    assert!(write_already_committed(false, false, true));
    assert!(!write_already_committed(false, false, false));
    assert!(!write_already_committed(true, true, true));
}

#[test]
fn lookup_waits_only_when_the_wave_did_nothing() {
    use rbitcoin_ibd::ibd::confirm::lookup_should_wait;
    assert!(lookup_should_wait(false));
    assert!(!lookup_should_wait(true));
}

#[test]
fn write_batch_is_stale_on_height_or_epoch() {
    // Behind tip+1, or claimed before clear. Either one drops the batch.
    use rbitcoin_ibd::ibd::confirm::write_batch_is_stale_plan;
    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("stale-plan");
    hub.ensure_genesis().unwrap();
    let feed = ConfirmFeed::new();
    assert!(
        write_batch_is_stale_plan(&hub, &feed, 0),
        "height 0 is behind tip+1"
    );
    assert!(
        !write_batch_is_stale_plan(&hub, &feed, 1),
        "tip+1 with no claim is live"
    );
    {
        let mut g = feed.inner.lock().unwrap();
        g.claimed_epoch.insert(1, feed.epoch());
    }
    feed.clear(0);
    assert!(
        write_batch_is_stale_plan(&hub, &feed, 1),
        "tip+1 claimed before clear is stale"
    );
}

/// The confirm write hands a finished batch to [`DropThread`] and moves on.
/// Every value is freed on the other thread, and all of them are gone once
/// the handle is dropped. One value waits behind the one being freed, and
/// the hand-off of a third does not return until the first is freed.
#[test]
fn a_handed_over_value_is_freed_on_the_drop_thread() {
    use rbitcoin_ibd::ibd::confirm::DropThread;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::thread::{self, ThreadId};
    use std::time::{Duration, Instant};

    struct Tell {
        first: bool,
        handed: Arc<AtomicUsize>,
        seen: mpsc::Sender<(ThreadId, usize)>,
    }
    impl Drop for Tell {
        fn drop(&mut self) {
            // The first value holds the drop thread until the second
            // hand-over returns, which the slot allows. Then it gives the
            // sender time to hand over a third. A blocked sender cannot be
            // seen, so that part waits for the return that must not come.
            for (nth, wait) in [
                (2, Duration::from_secs(10)),
                (3, Duration::from_millis(100)),
            ] {
                let until = Instant::now() + wait;
                while self.first
                    && self.handed.load(Ordering::SeqCst) < nth
                    && Instant::now() < until
                {
                    thread::sleep(Duration::from_millis(1));
                }
            }
            let handed = self.handed.load(Ordering::SeqCst);
            let _ = self.seen.send((thread::current().id(), handed));
        }
    }
    let (seen, rx) = mpsc::channel();
    let handed = Arc::new(AtomicUsize::new(0));
    let freed = DropThread::spawn();
    for nth in 1..=3 {
        freed.free(Tell {
            first: nth == 1,
            handed: handed.clone(),
            seen: seen.clone(),
        });
        handed.store(nth, Ordering::SeqCst);
    }
    drop(freed);
    let got: Vec<(ThreadId, usize)> = rx.try_iter().collect();
    assert_eq!(got.len(), 3);
    assert!(got.iter().all(|(id, _)| *id != thread::current().id()));
    assert_eq!(
        got[0].1, 2,
        "while the first was being freed, the second hand-over returned and the third did not"
    );
}
