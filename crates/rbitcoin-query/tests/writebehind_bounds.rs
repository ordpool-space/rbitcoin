//! Neighborhood of index write-behind and scripthash release bounds.
//!
//! `tip_entry_spawns_only_while_a_watermark_is_behind` and
//! `startup_repair_reports_only_the_indexes_it_seals` already reach the
//! query. These units split the cells those journeys do not separate.
//! Net disconnect reaches `drop_sh_pending_from`.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::index_writebehind::*;
use rbitcoin_query::testutil::FixtureChain;
use rbitcoin_query::{connect, scripthash, ConfirmPrepared, Query};
use rbitcoin_store::{InputRecord, OutputRecord};
use std::sync::atomic::Ordering;

fn job(height: u32) -> connect::ShPendingJob {
    connect::ShPendingJob {
        height: Height(height),
        header_fk: Fk::NULL,
        records: Vec::new(),
    }
}

#[test]
fn watermark_behind_includes_the_tip_and_caught_starts_past_it() {
    assert!(!watermark_behind(None, Some(5)));
    assert!(!watermark_behind(Some(5), None));
    assert!(watermark_behind(Some(4), Some(5)), "strictly below");
    assert!(
        watermark_behind(Some(5), Some(5)),
        "the tip height is still owed"
    );
    assert!(!watermark_behind(Some(6), Some(5)));

    assert!(!watermark_caught(None, Some(5)));
    assert!(!watermark_caught(Some(5), None));
    assert!(!watermark_caught(Some(5), Some(5)));
    assert!(watermark_caught(Some(6), Some(5)));
}

#[test]
fn spawn_needs_a_dark_index_and_one_watermark_behind() {
    assert!(!should_spawn_index(true, true, true));
    assert!(!should_spawn_index(true, true, false));
    assert!(!should_spawn_index(true, false, true));
    assert!(should_spawn_index(false, true, false));
    assert!(should_spawn_index(false, false, true));
    assert!(!should_spawn_index(false, false, false));
}

#[test]
fn live_indexes_need_every_enabled_watermark_caught_up() {
    assert!(!indexes_ready(false, true, true));
    assert!(!indexes_ready(true, false, true));
    assert!(!indexes_ready(true, true, false));
    assert!(indexes_ready(true, true, true));
    assert!(!index_caught_up(Some(5), Some(5)));
    assert!(index_caught_up(Some(6), Some(5)));
    assert!(index_caught_up(None, Some(5)));
}

#[test]
fn repair_gap_fits_one_under_the_cap_and_on_the_cap() {
    assert!(gap_fits(3, 4));
    assert!(gap_fits(4, 4));
    assert!(!gap_fits(5, 4));
    assert_eq!(repair_from(None, 10, 4), None);
    assert_eq!(repair_from(Some(11), 10, 4), None, "next past the tip");
    assert_eq!(
        repair_from(Some(10), 10, 1),
        Some(10),
        "gap of one at the tip"
    );
    assert_eq!(repair_from(Some(7), 10, 4), Some(7), "gap equals the cap");
    assert_eq!(
        repair_from(Some(8), 10, 4),
        Some(8),
        "gap one under the cap"
    );
    assert_eq!(repair_from(Some(6), 10, 4), None, "gap one past the cap");
}

#[test]
fn tx_count_fits_the_exact_window_and_refuses_one_more() {
    assert!(tx_count_fits(0, WINDOW_TXS));
    assert!(!tx_count_fits(0, WINDOW_TXS + 1));
    assert!(tx_count_fits(WINDOW_TXS, 0));
    assert!(!tx_count_fits(WINDOW_TXS, 1));
    assert!(tx_count_fits(1, WINDOW_TXS - 1));
    assert!(!tx_count_fits(2, WINDOW_TXS - 1));
}

#[test]
fn stage_stays_open_when_next_equals_the_target_and_a_wider_gap_begins() {
    rbitcoin_log::progress::capture_finished(true);
    let mut slot = None;
    track_index(
        &mut slot,
        "blockfilter build",
        Some(0),
        0,
        Some(WINDOW_HEIGHTS),
    );
    assert!(slot.is_some(), "a gap of one window begins");
    track_index(
        &mut slot,
        "blockfilter build",
        Some(WINDOW_HEIGHTS),
        0,
        Some(WINDOW_HEIGHTS),
    );
    assert!(slot.is_some(), "next equal to the target is still open");

    let mut wide = None;
    track_index(
        &mut wide,
        "blockfilter build",
        Some(0),
        0,
        Some(WINDOW_HEIGHTS + 1),
    );
    assert!(wide.is_some(), "a gap past one window begins");
    rbitcoin_log::progress::capture_finished(false);
}

/// A zero `next` makes `target - next` and `target + next` the same gap.
/// Ten into the window stays under it.
#[test]
fn track_index_gap_uses_target_minus_next() {
    let mut slot = None;
    track_index(
        &mut slot,
        "blockfilter build",
        Some(10),
        0,
        Some(WINDOW_HEIGHTS),
    );
    assert!(slot.is_none(), "ten into one window does not begin");
}

fn header_rec(h: u32, prev_fk: Fk, prev_hash: Option<[u8; 32]>) -> rbitcoin_store::HeaderRecord {
    let mut merkle = [0u8; 32];
    merkle[0..4].copy_from_slice(&h.to_le_bytes());
    merkle[5] = 0xec;
    let hash = match prev_hash {
        None => merkle,
        Some(ph) => rbitcoin_store::block_header_hash(1, &ph, &merkle, h + 1, 0x207f_ffff, h),
    };
    rbitcoin_store::HeaderRecord {
        prev_fk,
        version: 1,
        timestamp: h + 1,
        bits: 0x207f_ffff,
        nonce: h,
        merkle_root: merkle,
        hash,
        size: 0,
        weight: 0,
    }
}

fn coinbase(height: u32) -> rbitcoin_query::TxApply {
    let mut txid = [0u8; 32];
    txid[..4].copy_from_slice(&height.to_le_bytes());
    txid[31] = 0xcb;
    rbitcoin_query::TxApply {
        tx: rbitcoin_store::TxRecord {
            txid,
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord::coinbase(u32::MAX, vec![0x01], vec![])],
        outputs: vec![OutputRecord::unspent(1, vec![0x51])],
    }
}

fn connect_coinbases(q: &Query, through: u32) {
    let (mut prev_fk, mut prev_hash) = (Fk::NULL, None);
    for height in 0..=through {
        let header = header_rec(height, prev_fk, prev_hash);
        prev_fk = q
            .connect_block(Height(height), &header, &[coinbase(height)])
            .unwrap();
        prev_hash = Some(header.hash);
    }
}

#[test]
fn plan_window_stops_at_the_target_and_at_one_window() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("idx-plan-window");
    connect_coinbases(&q, WINDOW_HEIGHTS);
    assert_eq!(plan_window(&q, 5, 5).unwrap(), 5);
    assert_eq!(plan_window(&q, 6, 5).unwrap(), 6, "start past the target");
    assert_eq!(
        plan_window(&q, 0, 10_000).unwrap(),
        WINDOW_HEIGHTS - 1,
        "one window of heights, then stop"
    );
    drop(q);
    drop(dir);
}

#[test]
fn clamp_leaves_a_lower_release_and_cuts_a_higher_one() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-clamp");
    q.index_released_through.store(4, Ordering::Relaxed);
    q.clamp_index_released_before(Height(4));
    assert_eq!(q.index_released_through.load(Ordering::Relaxed), 4);
    q.index_released_through.store(3, Ordering::Relaxed);
    q.clamp_index_released_before(Height(4));
    assert_eq!(q.index_released_through.load(Ordering::Relaxed), 3);
    q.index_released_through.store(6, Ordering::Relaxed);
    q.clamp_index_released_before(Height(4));
    assert_eq!(q.index_released_through.load(Ordering::Relaxed), 4);
}

#[test]
fn release_is_the_height_below_the_watermark_and_the_watermark() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-released");
    q.index_released_through.store(0, Ordering::Relaxed);
    assert!(!q.sh_job_released(&job(0)));
    q.index_released_through.store(5, Ordering::Relaxed);
    assert!(q.sh_job_released(&job(3)), "next height is still under");
    assert!(q.sh_job_released(&job(4)), "next height is the watermark");
    assert!(!q.sh_job_released(&job(5)), "next height is past it");
}

#[test]
fn reorg_drops_the_fork_height_and_everything_above() {
    assert!(!connect::sh_pending_height_dropped(0, 1));
    assert!(connect::sh_pending_height_dropped(1, 1));
    assert!(connect::sh_pending_height_dropped(2, 1));

    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-drop-pending");
    for h in 0..3 {
        q.enqueue_sh_pending(
            &[ConfirmPrepared {
                height: Height(h),
                header_fk: Fk(u64::from(h) + 1),
                tx_fks: Vec::new(),
                hash: [h as u8; 32],
            }],
            None,
        )
        .unwrap();
    }
    assert_eq!(q.sh_pending_max_height(), Some(2));
    q.drop_sh_pending_from(Height(1));
    assert_eq!(q.sh_pending_max_height(), Some(0));
}

#[test]
fn spend_index_off_hides_a_range_that_is_already_stored() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-spend-off");
    let header0 = header_rec(0, Fk::NULL, None);
    let cb = coinbase(0);
    let h0 = q.connect_block(Height(0), &header0, &[cb]).unwrap();
    let (create_fk, n) = q.store().header_txs.get_range(h0).unwrap().unwrap();
    assert_eq!(n, 1);
    let mut spend_id = [0u8; 32];
    spend_id[0] = 9;
    let parent_txid = {
        let mut txid = [0u8; 32];
        txid[31] = 0xcb;
        txid
    };
    let spend = rbitcoin_query::TxApply {
        tx: rbitcoin_store::TxRecord {
            txid: spend_id,
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord::prevout(
            parent_txid,
            create_fk,
            0,
            u32::MAX,
            vec![],
            vec![],
        )],
        outputs: vec![OutputRecord::unspent(1, vec![0x51])],
    };
    let header1 = header_rec(1, h0, Some(header0.hash));
    q.connect_block(Height(1), &header1, &[coinbase(1), spend])
        .unwrap();
    let out = scripthash::ScriptHashOutpoint {
        scripthash: [0; 32],
        create_tx_fk: create_fk,
        vout: 0,
        txid: parent_txid,
        value: 1,
        create_height: 0,
        unspendable: false,
    };
    let on = q.spend_abs_offs(std::slice::from_ref(&out)).unwrap();
    assert!(on[0].is_some(), "the spend range is stored, got {on:?}");
    q.set_spend_index(false);
    let off = q.spend_abs_offs(&[out]).unwrap();
    assert_eq!(off, vec![None]);
    let view = q.pin_chain_view().unwrap().unwrap();
    assert!(q
        .spends_of_retained_creates(
            &rbitcoin_store::script_hash(&[0x51]),
            &[(0, create_fk)],
            1,
            &view,
        )
        .unwrap()
        .is_empty());
    drop(q);
    drop(dir);
}
