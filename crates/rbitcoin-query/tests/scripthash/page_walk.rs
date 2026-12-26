//! Cells inside the scripthash page walk.
//!
//! `history_window_wider_than_eight_weeks_is_refused` and
//! `newest_page_wide_gap_uses_spend_slots` already enter this walk. They do
//! not sit on an empty tail, a newest-first tail, a window of exactly
//! [`MAX_HISTORY_WINDOW`], or a create on each edge.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::scripthash::{HistoryFilter, HistoryOrder, ShJoinNeed, MAX_HISTORY_WINDOW};
use rbitcoin_query::testutil::FixtureChain;
use rbitcoin_query::{ChainView, TxApply};
use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

fn coinbase(h: u32, prev: Fk, parent_hash: Option<[u8; 32]>) -> (HeaderRecord, TxApply) {
    let version = 1;
    let timestamp = h + 1;
    let bits = 0x207fffff;
    let nonce = h;
    let mut merkle = [0u8; 32];
    merkle[0..4].copy_from_slice(&h.to_le_bytes());
    merkle[4] = 0xab;
    let hash = match parent_hash {
        None => merkle,
        Some(ph) => {
            rbitcoin_store::block_header_hash(version, &ph, &merkle, timestamp, bits, nonce)
        }
    };
    let header = HeaderRecord {
        prev_fk: prev,
        version,
        timestamp,
        bits,
        nonce,
        merkle_root: merkle,
        hash,
        size: 0,
        weight: 0,
    };
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&h.to_le_bytes());
    txid[31] = 0xcb;
    let ta = TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![h as u8],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    };
    (header, ta)
}

fn chain(
    n: u32,
) -> (
    rbitcoin_query::testutil::TempDir,
    rbitcoin_query::Query,
    Vec<Fk>,
    Vec<[u8; 32]>,
) {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-page-walk");
    q.set_spend_index(true);
    let mut prev = Fk::NULL;
    let mut parent = None;
    let mut fks = Vec::new();
    let mut txids = Vec::new();
    for h in 0..n {
        let (header, ta) = coinbase(h, prev, parent);
        txids.push(ta.tx.txid);
        parent = Some(header.hash);
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
        fks.push(q.block_tx_fks(Height(h)).unwrap()[0]);
    }
    (dir, q, fks, txids)
}

fn sh() -> [u8; 32] {
    rbitcoin_store::script_hash(&[0x51])
}

/// An empty tail is zero. A newest-first tail is its length, not the
/// height-ascending count under a page edge of zero.
#[test]
fn history_tail_keep_splits_empty_from_order() {
    let (dir, q, fks, _) = chain(2);
    let asc = HistoryFilter::open();
    let mut newest = asc.clone();
    newest.order = HistoryOrder::NewestFirst;
    assert_eq!(q.history_tail_keep(&[], &asc, &[]).unwrap(), 0);
    assert_eq!(q.history_tail_keep(&[], &newest, &[]).unwrap(), 0);
    let rest = [fks[1]];
    assert_eq!(q.history_tail_keep(&[], &newest, &rest).unwrap(), 1);
    assert_eq!(q.history_tail_keep(&[], &asc, &rest).unwrap(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// One row fills a height-ascending page, so later creates stay off the join.
/// The filtered history list would hide that: its limit truncates after the
/// join. `history_window_wider_than_eight_weeks_is_refused` does not limit
/// the page. Spend slots are off, so each create closes the peek group.
#[test]
fn height_asc_page_stops_when_the_first_row_fills_it() {
    let (dir, q, fks, _) = chain(3);
    q.set_spend_index(false);
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let mut filter = HistoryFilter::open();
    filter.limit = Some(1);
    filter.order = HistoryOrder::HeightAsc;
    let (out, _, _) = q
        .join_page_waves(&sh(), &fks, ShJoinNeed::HISTORY, &view, &filter)
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].out.create_height, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A block between the create count and the list read makes the list longer
/// than the page. The read is refused at the cap like any longer list, not
/// answered from part of it.
#[test]
fn a_list_that_grows_past_the_page_after_its_count_takes_the_cap() {
    let (dir, q, _, _) = chain(2);
    q.set_max_sh_creates(2);
    let mut filter = HistoryFilter::open();
    filter.limit = Some(2);
    filter.order = HistoryOrder::HeightAsc;
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let page = q
        .scripthash_history_filtered_in(&sh(), &filter, &view)
        .unwrap();
    assert_eq!(page.rows.len(), 2, "the counted list fits the page");
    let tip = q.header_at_height(Height(1)).unwrap().expect("tip");
    let (header, cb) = coinbase(2, tip.0, Some(tip.1.hash));
    q.connect_block(Height(2), &header, &[cb]).unwrap();
    q.apply_sh_pending().unwrap();
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let grown = q.sh_join_limited(&sh(), ShJoinNeed::HISTORY, None, &view, Some(&filter));
    assert!(matches!(
        grown,
        Err(rbitcoin_store::StoreError::ShCreatesCap { creates: 3, cap: 2 })
    ));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A height-ascending page at an offset holds the rows after it: 100
/// creates, each its own wave with spend slots off, and the walk stops once
/// `offset + limit` rows are settled.
#[test]
fn height_asc_page_at_an_offset_stops_past_its_rows() {
    let (dir, q, fks, _) = chain(100);
    q.set_spend_index(false);
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let mut filter = HistoryFilter::open();
    filter.limit = Some(10);
    filter.offset = 80;
    filter.order = HistoryOrder::HeightAsc;
    let (out, _, _) = q
        .join_page_waves(&sh(), &fks, ShJoinNeed::HISTORY, &view, &filter)
        .unwrap();
    assert_eq!(out.len(), 90);
    let page = rbitcoin_query::scripthash::history_items_from_joined(&out, &filter).rows;
    assert_eq!(
        page.iter().map(|i| i.height).collect::<Vec<_>>(),
        (80..90).collect::<Vec<i64>>()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Cap 0 never skips the join. A cap below the create count does. Deleting
/// either `if` would skip an uncapped script or fill a capped one.
#[test]
fn page_without_full_slot_follows_the_create_cap() {
    let (dir, q, _, _) = chain(3);
    q.apply_sh_pending().unwrap();
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let mut filter = HistoryFilter::open();
    filter.limit = Some(1);
    q.set_max_sh_creates(0);
    assert!(
        !q.page_without_full_slot(&sh(), &filter, &None, &view)
            .unwrap(),
        "cap 0 uses the full join"
    );
    q.set_max_sh_creates(1);
    assert!(
        q.page_without_full_slot(&sh(), &filter, &None, &view)
            .unwrap(),
        "three creates over cap 1 skip the join"
    );
    q.set_max_sh_creates(3);
    assert!(
        !q.page_without_full_slot(&sh(), &filter, &None, &view)
            .unwrap(),
        "a create count equal to the cap still joins"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A cursor on another scripthash still bounds this page to older rows.
/// The same-height create of this script is dropped only when `after_height`
/// is filled. Deleting the inner `if` would keep it.
#[test]
fn newest_page_keeps_older_rows_when_the_cursor_is_absent() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-after-absent-and");
    q.set_spend_index(true);
    let (h0, ta0) = coinbase(0, Fk::NULL, None);
    let prev = q.connect_block(Height(0), &h0, &[ta0]).unwrap();
    let (h1, _) = coinbase(1, prev, Some(h0.hash));
    let mut cursor = coinbase(1, prev, Some(h0.hash)).1;
    cursor.tx.txid = [0x01; 32];
    cursor.outputs[0] = OutputRecord::unspent(50_0000_0000, vec![0x52]);
    let mut sibling = coinbase(1, prev, Some(h0.hash)).1;
    sibling.tx.txid = [0xff; 32];
    q.connect_block(Height(1), &h1, &[cursor, sibling]).unwrap();
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let mut filter = HistoryFilter::esplora_chain_page(Some([0x01; 32]));
    filter.after_absent_keeps_older = true;
    let got = q
        .scripthash_history_filtered_in(&sh(), &filter, &view)
        .unwrap();
    assert!(got.cursor_missing);
    assert_eq!(
        got.rows.iter().map(|r| r.height).collect::<Vec<_>>(),
        vec![0],
        "strict after_height must drop the same-height create"
    );
}

/// A window of [`MAX_HISTORY_WINDOW`] blocks is served. One more is refused.
/// The wide-window journey sits past that bound.
#[test]
fn history_window_of_exactly_eight_weeks_is_served() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-page-span");
    let script = [9u8; 32];
    let ok_view = ChainView {
        height: Height(MAX_HISTORY_WINDOW - 1),
        hash: [0; 32],
        header_fk: Fk::NULL,
    };
    let filter = HistoryFilter::height_window(0, None);
    let rows = q.height_window_history(&script, &filter, &ok_view).unwrap();
    assert!(rows.rows.is_empty());
    let wide_view = ChainView {
        height: Height(MAX_HISTORY_WINDOW),
        hash: [0; 32],
        header_fk: Fk::NULL,
    };
    let err = q
        .height_window_history(&script, &filter, &wide_view)
        .unwrap_err();
    assert!(
        matches!(
            err,
            rbitcoin_store::StoreError::Rejected("history window too wide")
        ),
        "{err}"
    );
}

/// Heights on `from` and on `high` stay. The height under `from` does not.
#[test]
fn history_window_keeps_both_edges() {
    let (dir, q, _, _) = chain(3);
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let filter = HistoryFilter::height_window(1, Some(3));
    let rows = q.height_window_history(&sh(), &filter, &view).unwrap();
    let heights: Vec<i64> = rows.rows.iter().map(|row| row.height).collect();
    assert_eq!(heights, vec![1, 2]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A cursor at the pinned height is the next page. A cursor above the pin,
/// or on the exclusive `to_height`, is absent.
#[test]
fn newest_page_scan_splits_the_pin_from_the_upper_bound() {
    let (dir, q, _, txids) = chain(2);
    let mut view = q.pin_sh_chain_view().unwrap().expect("view");
    view.height = Height(0);
    let mut at_pin = HistoryFilter::esplora_chain_page(Some(txids[0]));
    let scan = q.newest_page_scan(&at_pin, &view).unwrap().expect("at pin");
    assert!(scan.strict);
    assert_eq!(scan.high, 0);
    let above = HistoryFilter::esplora_chain_page(Some(txids[1]));
    assert!(q.newest_page_scan(&above, &view).unwrap().is_none());
    view.height = Height(1);
    at_pin.to_height = Some(1);
    at_pin.after_txid = Some(txids[1]);
    assert!(q.newest_page_scan(&at_pin, &view).unwrap().is_none());
    at_pin.to_height = Some(2);
    let scan = q
        .newest_page_scan(&at_pin, &view)
        .unwrap()
        .expect("below to");
    assert_eq!(scan.high, 1);
    at_pin.to_height = Some(0);
    assert!(q.newest_page_scan(&at_pin, &view).unwrap().is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Strict mode does not count the cursor height. Open mode does.
#[test]
fn newest_create_window_counts_the_high_only_when_open() {
    let (dir, q, fks, _) = chain(2);
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let strict = q.newest_create_window(&fks, 1, 1, true, &view).unwrap();
    assert_eq!(strict.bound, Some(0));
    let open = q.newest_create_window(&fks, 1, 1, false, &view).unwrap();
    assert_eq!(open.bound, Some(1));
    let dropped = q.newest_create_window(&fks, 1, 0, true, &view).unwrap();
    let heights: Vec<u32> = dropped.creates.iter().map(|(h, _)| *h).collect();
    assert_eq!(heights, vec![0], "a create above high is not a candidate");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Three spent outputs of one script stay one peek group, so a full page
/// does not stop between them. Closing on a group that still accepts would
/// drop the later spends.
#[test]
fn height_asc_page_keeps_a_spend_group_that_still_accepts() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-spend-page");
    q.set_spend_index(true);
    let (h0, ta0) = coinbase(0, Fk::NULL, None);
    let mut prev = q
        .connect_block(Height(0), &h0, std::slice::from_ref(&ta0))
        .unwrap();
    let mut parent_hash = h0.hash;
    let mut prev_tx = ta0;
    let mut prev_fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let mut fks = vec![prev_fk];
    for h in 1..3u32 {
        let (header, cb) = coinbase(h, prev, Some(parent_hash));
        let mut cb = cb;
        cb.outputs = vec![OutputRecord::unspent(50_0000_0000, vec![0x52])];
        let mut spend = cb.clone();
        spend.tx.txid[31] = 0x5e;
        spend.outputs = vec![OutputRecord::unspent(1, vec![0x51])];
        spend.inputs = vec![InputRecord {
            prev_txid: prev_tx.tx.txid,
            parent: rbitcoin_store::InputParent::Prevout {
                create_fk: prev_fk,
                vout: 0,
            },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }];
        prev = q
            .connect_block(Height(h), &header, &[cb, spend.clone()])
            .unwrap();
        parent_hash = header.hash;
        let block_fks = q.block_tx_fks(Height(h)).unwrap();
        prev_fk = block_fks[1];
        fks.push(prev_fk);
        prev_tx = spend;
    }
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let mut filter = HistoryFilter::open();
    filter.limit = Some(1);
    filter.order = HistoryOrder::HeightAsc;
    let (out, _, _) = q
        .join_page_waves(&sh(), &fks, ShJoinNeed::HISTORY, &view, &filter)
        .unwrap();
    assert_eq!(out.len(), 3, "an open spend group is one page wave");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Both caps at zero skip the create-count admit. A positive cap with the
/// heavy gate off still refuses a list past the cap.
#[test]
fn unpaged_history_refuses_past_the_cap_when_heavy_is_off() {
    let (dir, q, _, _) = chain(3);
    q.set_max_sh_creates(0);
    q.set_heavy_sh_creates(0);
    assert!(q.scripthash_history(&sh()).unwrap().len() >= 3);
    q.set_max_sh_creates(1);
    let err = q.scripthash_history(&sh()).unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::ShCreatesCap { .. }),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// `to_height` 0 is an empty newest page. A list as long as the limit, under
/// a lower create cap, is still served: the cap applies only past the limit.
#[test]
fn newest_summary_empty_at_zero_and_served_when_the_list_matches_the_limit() {
    let (dir, q, _, _) = chain(2);
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let mut filter = HistoryFilter::open();
    filter.limit = Some(2);
    filter.order = HistoryOrder::NewestFirst;
    filter.to_height = Some(0);
    let empty = q
        .scripthash_history_summary_filtered_in(&sh(), &filter, &view)
        .unwrap();
    assert!(empty.rows.is_empty());
    filter.to_height = None;
    q.set_max_sh_creates(1);
    let rows = q
        .scripthash_history_summary_filtered_in(&sh(), &filter, &view)
        .unwrap();
    assert_eq!(rows.rows.len(), 2);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `ShWaveScan` owns the admit permit for its entire lifetime (not dropped
/// before decode finishes), and mid-scan escalation past `--heavy-sh-creates`
/// acquires the heavy turn and holds it until the scan drops.
#[test]
fn sh_wave_scan_holds_admit_and_escalates_heavy_turn() {
    use rbitcoin_query::scripthash::ShWaveScan;

    let (dir, q, fks, _) = chain(3);
    let view = q.pin_sh_chain_view().unwrap().expect("view");

    // 1. Upfront heavy admit holds the semaphore permit until scan drops.
    q.set_max_sh_creates(0);
    q.set_heavy_sh_creates(1);
    assert_eq!(q.heavy_sh_join.available_permits(), 1);
    let mut scan = ShWaveScan::admit(&q, &sh(), &view).unwrap();
    assert!(scan.has_admit());
    assert!(scan.heavy_held());
    assert_eq!(q.heavy_sh_join.available_permits(), 0);
    let _ = scan.decode_outputs(&fks[..1], ShJoinNeed::HISTORY).unwrap();
    assert_eq!(
        q.heavy_sh_join.available_permits(),
        0,
        "permit stays held across decode"
    );
    let _ = scan.join_creates(&fks[..1], ShJoinNeed::HISTORY).unwrap();
    assert_eq!(
        q.heavy_sh_join.available_permits(),
        0,
        "permit stays held across spend join"
    );
    drop(scan);
    assert_eq!(
        q.heavy_sh_join.available_permits(),
        1,
        "permit releases when scan drops"
    );

    // 2. Light admit escalates to heavy when expanded outputs exceed the gate.
    let (dir2, q2) = rbitcoin_query::testutil::tiny_query_labeled("sh-wave-escalate");
    q2.set_max_sh_creates(0);
    q2.set_heavy_sh_creates(3);
    let (h0, mut cb0) = coinbase(0, Fk::NULL, None);
    cb0.tx.output_count = 2;
    cb0.outputs.push(OutputRecord::unspent(1, vec![0x51]));
    let h0fk = q2.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let (h1, mut cb1) = coinbase(1, h0fk, Some(h0.hash));
    cb1.tx.output_count = 2;
    cb1.outputs.push(OutputRecord::unspent(1, vec![0x51]));
    q2.connect_block(Height(1), &h1, &[cb1]).unwrap();
    let mut all_fks = q2.block_tx_fks(Height(0)).unwrap();
    all_fks.extend(q2.block_tx_fks(Height(1)).unwrap());
    let view2 = q2.pin_sh_chain_view().unwrap().expect("view2");

    let mut light = ShWaveScan::admit(&q2, &sh(), &view2).unwrap();
    assert!(
        !light.heavy_held(),
        "2 creates <= heavy_sh_creates(3) starts light"
    );
    assert_eq!(q2.heavy_sh_join.available_permits(), 1);
    let outs = light.decode_outputs(&all_fks, ShJoinNeed::HISTORY).unwrap();
    assert_eq!(outs.len(), 4);
    assert!(
        light.heavy_held(),
        "4 outputs > heavy_sh_creates(3) escalates to heavy"
    );
    assert_eq!(
        q2.heavy_sh_join.available_permits(),
        0,
        "escalated heavy permit stays held until scan drops"
    );
    drop(light);
    assert_eq!(q2.heavy_sh_join.available_permits(), 1);
    drop(q2);
    drop(q);
    let _ = std::fs::remove_dir_all(&dir2);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A connection keeps the join of its last script until the tip moves. A
/// join read between the publish of a block and the write of its spend
/// slots lacks the block's spends, so the next read at the same tip joins
/// again. After the write the join is kept.
#[test]
fn a_join_read_before_the_spend_slots_is_not_kept() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-join-slot-pending");
    q.set_spend_index(true);
    let (h0, mut coin) = coinbase(0, Fk::NULL, None);
    coin.outputs = [50, 60]
        .map(|v| OutputRecord::unspent(v, vec![0x51]))
        .to_vec();
    coin.tx.output_count = 2;
    let prev = q
        .connect_block(Height(0), &h0, std::slice::from_ref(&coin))
        .unwrap();
    let create_fk = q.block_tx_fks(Height(0)).unwrap()[0];

    // Block 1 spends the 50 and is published without its spend slots.
    let (h1, mut cb) = coinbase(1, prev, Some(h0.hash));
    cb.outputs = vec![OutputRecord::unspent(1, vec![0x52])];
    let mut spend = cb.clone();
    spend.tx.txid[31] = 0x5e;
    spend.inputs[0].prev_txid = coin.tx.txid;
    spend.inputs[0].parent = rbitcoin_store::InputParent::Prevout { create_fk, vout: 0 };
    q.commit_class_a_only(&h1, &[cb, spend]).unwrap();
    let (header_fk, _) = q.get_header_by_hash(&h1.hash).unwrap().unwrap();
    let block = rbitcoin_query::ConfirmPrepared {
        height: Height(1),
        header_fk,
        tx_fks: q.header_tx_fks(header_fk, None).unwrap().unwrap(),
        hash: h1.hash,
    };
    let token = q.store().note_spend_annotate_pending(1);
    q.confirm_blocks_run(std::slice::from_ref(&block)).unwrap();
    q.apply_sh_pending().unwrap();
    let mut slot = None;
    q.scripthash_balance_slot(&sh(), &mut slot).unwrap();

    q.annotate_spends_for_confirmed(&[block]).unwrap();
    q.store().clear_spend_annotate_pending(token);
    let kept = q.scripthash_balance_slot(&sh(), &mut slot).unwrap();
    assert_eq!(kept.confirmed, 60, "the block's spend counts");
    let joined = slot.clone().expect("kept");
    q.scripthash_balance_slot(&sh(), &mut slot).unwrap();
    assert!(
        std::sync::Arc::ptr_eq(&joined, slot.as_ref().unwrap()),
        "one join per tip"
    );
}

/// A join read while its block is off the chain lacks the block's outputs.
/// The block can come back, with the same hash, so that join is not kept.
#[test]
fn a_join_read_while_its_block_is_disconnected_is_not_kept() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-join-moved-view");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let (h1, cb1) = coinbase(1, prev, Some(h0.hash));
    let block = [cb1];
    q.connect_block(Height(1), &h1, &block).unwrap();
    let view = q.pin_chain_view().unwrap().expect("tip");
    let want = q.scripthash_balance(&sh()).unwrap().confirmed;

    q.disconnect_tip().unwrap();
    let mut slot = None;
    q.ensure_sh_join_slot_in(&sh(), &mut slot, &view).unwrap();
    q.connect_block(Height(1), &h1, &block).unwrap();
    let got = q.scripthash_balance_slot(&sh(), &mut slot).unwrap();
    assert_eq!(got.confirmed, want, "the block is back");

    // The block leaves in the middle of a read, comes back in the middle of
    // one, or does both.
    let view = q.pin_chain_view().unwrap().expect("tip");
    let key = |during: &dyn Fn()| {
        let read = || {
            during();
            Ok(())
        };
        q.read_for_join_slot(&view, read).unwrap().0
    };
    let leave = || q.disconnect_tip().unwrap();
    let come_back = || {
        q.connect_block(Height(1), &h1, &block).unwrap();
    };
    assert_eq!(key(&|| ()), view.hash, "nothing moved");
    let both = || {
        leave();
        come_back();
    };
    assert_eq!(key(&both), [0; 32]);
    leave();
    assert_eq!(key(&come_back), [0; 32]);
    // The block comes back right before the read, and its spend slots are
    // not written yet.
    leave();
    let (header, txs) = (h1.clone(), block.to_vec());
    rbitcoin_query::chain_view::before_next_still_live(move |q| {
        q.connect_block(Height(1), &header, &txs).unwrap();
        q.store().note_spend_annotate_pending(1);
    });
    assert_eq!(key(&|| ()), [0; 32]);
    let token = q.store().spend_annotate_token();
    q.store().clear_spend_annotate_pending(token);
    assert_eq!(key(&|| ()), view.hash, "the spend slots are written");
    // A disconnect moves the tip first and the generation after it.
    let tip_only = || {
        let write = rbitcoin_store::ClassCWrite::new();
        q.store()
            .confirmed
            .disconnect_tip(&write, Height(1))
            .unwrap();
    };
    assert_eq!(key(&tip_only), [0; 32]);
}

/// `outs[h]` outputs paying [`sh`] in the coinbase of block `h`.
fn wide_chain(
    label: &str,
    outs: &[usize],
) -> (rbitcoin_query::testutil::TempDir, rbitcoin_query::Query) {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    let mut prev = Fk::NULL;
    let mut parent = None;
    for (h, n) in outs.iter().enumerate() {
        let (header, mut ta) = coinbase(h as u32, prev, parent);
        ta.outputs = vec![ta.outputs[0].clone(); *n];
        ta.tx.output_count = *n as u32;
        parent = Some(header.hash);
        prev = q.connect_block(Height(h as u32), &header, &[ta]).unwrap();
    }
    q.apply_sh_pending().unwrap();
    (dir, q)
}

fn esplora_page(order: HistoryOrder, limit: usize, after_txid: Option<[u8; 32]>) -> HistoryFilter {
    HistoryFilter {
        limit: Some(limit),
        order,
        ..HistoryFilter::esplora_chain_page(after_txid)
    }
}

/// The rows of a page read as a request with an open join slot reads it,
/// and as an `asof` request does.
fn both_reads(
    q: &rbitcoin_query::Query,
    filter: &HistoryFilter,
) -> [Result<Vec<[u8; 32]>, rbitcoin_store::StoreError>; 2] {
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let txids = |page: rbitcoin_query::scripthash::FilteredHistory<
        rbitcoin_query::ScriptHashHistoryItem,
    >| page.rows.iter().map(|r| r.txid).collect();
    [
        q.scripthash_history_filtered_slot_in(&sh(), filter, &mut None, &view)
            .map(txids),
        q.scripthash_history_filtered_in(&sh(), filter, &view)
            .map(txids),
    ]
}

/// A list no longer than a page is bounded alike in either order, live and
/// at an `asof` view: the outputs beyond the first of each transaction
/// count against the outputs bound of the cap, and no transaction past it
/// is decoded.
#[test]
fn a_short_page_has_one_output_bound_in_both_orders() {
    use HistoryOrder::{HeightAsc, NewestFirst};
    // Nine outputs, seven beyond the first of each transaction: within the
    // bound of a cap of 4 (9), past that of a cap of 3 (6).
    let (_dir, q) = wide_chain("sh-page-short-bound", &[4, 5]);
    q.set_max_sh_creates(4);
    for limit in [2, 25, 1000] {
        let [a, b] = both_reads(&q, &esplora_page(NewestFirst, limit, None));
        let mut newest = a.unwrap();
        assert_eq!(b.unwrap(), newest);
        newest.reverse();
        for asc in both_reads(&q, &esplora_page(HeightAsc, limit, None)) {
            assert_eq!(asc.unwrap(), newest, "limit={limit}");
        }
        for rest in both_reads(&q, &esplora_page(HeightAsc, limit, Some(newest[0]))) {
            assert_eq!(rest.unwrap(), newest[1..], "limit={limit}");
        }
    }
    q.set_max_sh_creates(3);
    let (_dir, wide) = wide_chain("sh-page-wide-tx", &[1, 9]);
    wide.set_max_sh_creates(3);
    for order in [NewestFirst, HeightAsc] {
        for r in both_reads(&q, &esplora_page(order, 25, None)) {
            let err = r.unwrap_err();
            assert!(
                matches!(err, rbitcoin_store::StoreError::ShOutputsCap { .. }),
                "{order:?}: {err}"
            );
        }
        for r in both_reads(&wide, &esplora_page(order, 25, None)) {
            let err = r.unwrap_err();
            assert!(
                matches!(err, rbitcoin_store::StoreError::ShTxOutputsCap { .. }),
                "{order:?}: {err}"
            );
        }
    }
}

/// An oldest-first page orders the whole list by height, so with more
/// creates than `--heavy-sh-creates` it holds the heavy turn, live and at
/// an `asof` view.
#[test]
fn an_oldest_first_page_of_a_long_list_takes_the_heavy_turn() {
    let (_dir, q) = wide_chain("sh-page-asc-turn", &[1; 6]);
    q.set_max_sh_creates(0);
    q.set_heavy_sh_creates(3);
    let page = esplora_page(HistoryOrder::HeightAsc, 1, None);
    let held = std::sync::Arc::clone(&q.heavy_sh_join)
        .try_acquire_owned()
        .expect("turn free");
    for r in both_reads(&q, &page) {
        assert_eq!(r.unwrap_err().to_string(), "heavy turn busy");
    }
    drop(held);
    for r in both_reads(&q, &page) {
        assert_eq!(r.unwrap().len(), 1);
    }
}

/// A txid confirmed twice (BIP30) is a row per instance. Oldest first the
/// cursor is the last of them: a walk with any limit ends and repeats no
/// row. Newest first it is the instance a txid resolves to.
#[test]
fn a_txid_confirmed_twice_is_paged_from_its_cursor() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-page-dup");
    let mut prev = Fk::NULL;
    let mut parent = None;
    let mut ids = Vec::new();
    // Block 5 confirms the coinbase of block 1 again.
    for h in 0..7u32 {
        let (header, mut ta) = coinbase(h, prev, parent);
        if h == 5 {
            ta = coinbase(1, Fk::NULL, None).1;
        }
        ids.push(ta.tx.txid);
        parent = Some(header.hash);
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
    }
    q.apply_sh_pending().unwrap();
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let desc = esplora_page(HistoryOrder::NewestFirst, 25, Some(ids[1]));
    let scan = q
        .newest_page_scan(&desc, &view)
        .unwrap()
        .expect("confirmed");
    assert_eq!(scan.high, 5, "rows from the newest instance down");
    let asc = HistoryOrder::HeightAsc;
    for rows in both_reads(&q, &esplora_page(asc, 25, None)) {
        assert_eq!(rows.unwrap(), ids);
    }
    for limit in 1..=7 {
        for read in 0..2 {
            let mut walked = Vec::new();
            let mut after = None;
            loop {
                let page = both_reads(&q, &esplora_page(asc, limit, after))
                    .into_iter()
                    .nth(read)
                    .unwrap()
                    .unwrap();
                let Some(last) = page.last() else { break };
                after = Some(*last);
                walked.extend(page);
                assert!(walked.len() <= ids.len(), "limit={limit}: {walked:?}");
            }
            // What a page that ends at the first instance skips.
            assert!(ids.len() - walked.len() <= 4, "limit={limit}");
            let mut left = ids.iter();
            assert!(
                walked.iter().all(|w| left.any(|x| x == w)),
                "limit={limit}: in order, none twice"
            );
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every page of an oldest-first walk has the same bound, live and at an
/// `asof` view: the first is refused when a later one is.
#[test]
fn an_oldest_first_walk_has_one_bound() {
    let (_dir, q) = wide_chain("sh-page-asc-bound", &[1, 1, 4, 4]);
    // Ten outputs, one past the outputs bound.
    q.set_max_sh_creates(4);
    let first = both_reads(&q, &esplora_page(HistoryOrder::HeightAsc, 1, None));
    let id = coinbase(0, Fk::NULL, None).1.tx.txid;
    let second = both_reads(&q, &esplora_page(HistoryOrder::HeightAsc, 1, Some(id)));
    for r in first.into_iter().chain(second) {
        let err = r.unwrap_err();
        assert!(
            matches!(err, rbitcoin_store::StoreError::ShOutputsCap { .. }),
            "{err}"
        );
    }
}

/// An oldest-first page of a list that is longer than the page and above
/// `--max-sh-creates` is refused by the page read itself, live and at an
/// `asof` view.
#[test]
fn an_oldest_first_page_past_the_cap_is_refused() {
    let (_dir, q, _, _) = chain(4);
    q.set_max_sh_creates(3);
    for r in both_reads(&q, &esplora_page(HistoryOrder::HeightAsc, 1, None)) {
        let err = r.unwrap_err();
        assert!(
            matches!(err, rbitcoin_store::StoreError::ShCreatesCap { .. }),
            "{err}"
        );
    }
}

/// A height-ascending page after a duplicated txid (BIP30) starts at its
/// last instance, also when the rows after the first fill a page before
/// the last is joined: its spend slots are in a later peek group than
/// those of the creates below it.
#[test]
fn an_oldest_first_walk_over_a_late_second_instance_ends() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-page-dup-late");
    q.set_spend_index(true);
    let mut prev = Fk::NULL;
    let mut parent = None;
    let mut want = Vec::new();
    let mut ids = Vec::new();
    // Creates at 1, 2 and 3, spends of 2 and 3 at 4 and 5, wide coinbases
    // paying another script, and the coinbase of block 1 again at 9.
    for h in 0..10u32 {
        let (header, mut cb) = coinbase(h, prev, parent);
        match h {
            1..=3 => {}
            9 => cb = coinbase(1, Fk::NULL, None).1,
            _ => {
                let n = if h >= 6 { 2000 } else { 1 };
                cb.outputs = vec![OutputRecord::unspent(1, vec![0x52]); n];
                cb.tx.output_count = n as u32;
            }
        }
        let mut txs = vec![cb];
        if h == 4 || h == 5 {
            let mut spend = txs[0].clone();
            spend.tx.txid[31] = 0x5e;
            let create_fk = q.block_tx_fks(Height(h - 2)).unwrap()[0];
            spend.inputs[0].prev_txid = ids[h as usize - 2];
            spend.inputs[0].parent = rbitcoin_store::InputParent::Prevout { create_fk, vout: 0 };
            txs.push(spend);
        }
        if (1..=5).contains(&h) || h == 9 {
            want.push(txs.last().unwrap().tx.txid);
        }
        ids.push(txs[0].tx.txid);
        parent = Some(header.hash);
        prev = q.connect_block(Height(h), &header, &txs).unwrap();
    }
    q.apply_sh_pending().unwrap();
    assert_eq!(want[0], want[5], "one txid, two instances");
    for read in 0..2 {
        let page = |limit, after| {
            both_reads(&q, &esplora_page(HistoryOrder::HeightAsc, limit, after))
                .into_iter()
                .nth(read)
                .unwrap()
                .unwrap()
        };
        assert_eq!(page(25, None), want);
        let mut walked = Vec::new();
        let mut after = None;
        while let Some(last) = page(4, after).last().copied() {
            walked.extend(page(4, after));
            after = Some(last);
            assert!(walked.len() <= want.len(), "{walked:?}");
        }
        assert_eq!(walked, want);
    }
    let _ = std::fs::remove_dir_all(&dir);
}
