use bitcoin::hashes::Hash;
use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::archive::{ArchiveWritePlan, CreatePinInner};
use rbitcoin_query::batch_parents::BatchParents;
use rbitcoin_query::catchup::IndexMode;
use rbitcoin_query::chain_view::{ChainView, ChainViewKind};
use rbitcoin_query::connect::ConfirmPrepared;
use rbitcoin_query::testutil::FixtureChain;
use rbitcoin_query::Query;
use rbitcoin_query::*;
use rbitcoin_store::file::RawWrites as _;
use rbitcoin_store::TxStatRow;
use rbitcoin_store::{script_hash, HeaderRecord, InputRecord, OutputRecord, StoreError, TxRecord};

fn check_open_clears_strong_above_tip_and_restores_in_window() {
    let (dir, q) = temp_query("open-repair-above-tip");
    let (mut h0, _) = coinbase_block(0, Fk::NULL, None);
    rehash_header(&mut h0, &[0u8; 32]);
    let hfk = q.put_header(&h0).unwrap();
    let w = rbitcoin_store::ClassCWrite::new();
    q.store().confirmed.set(&w, Height(0), hfk).unwrap();
    q.store().rebuild_height_fence().unwrap();
    let leftover = Fk(99);
    q.store().strong_tx.set_strong(&w, leftover, hfk).unwrap();
    q.store().flush_class_c_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(0)));
    assert!(q.store().strong_tx.is_strong(leftover).unwrap());
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(
        q.tip_height(),
        Some(Height(0)),
        "repair must not shrink tip"
    );
    assert!(
        !q.store().strong_tx.is_strong(leftover).unwrap(),
        "open must clear leftover strong above the fence"
    );

    let (dir2, q2) = temp_query("strong-open-order");
    let mut prev = Fk::NULL;
    let mut hash: Option<[u8; 32]> = None;
    for h in 0u32..8 {
        let (mut header, tx) = coinbase_block(h, prev, hash);
        header.merkle_root = tx.tx.txid;
        rehash_header(&mut header, &hash.unwrap_or([0u8; 32]));
        hash = Some(header.hash);
        prev = q2.connect_block(Height(h), &header, &[tx]).unwrap();
    }
    let tip_tx = q2.block_tx_fks(Height(7)).unwrap()[0];
    q2.store().strong_tx.set_unstrong(&w, tip_tx).unwrap();
    q2.store().strong_tx.flush().unwrap();
    assert!(!q2.store().is_confirmed_strong(tip_tx).unwrap());
    drop(q2);
    let q2 = Query::open_or_create_tiny(&dir2).unwrap();
    assert_eq!(
        q2.tip_height(),
        Some(Height(7)),
        "a torn in-window strong bit must not shrink the tip"
    );
    assert!(
        q2.store().is_confirmed_strong(tip_tx).unwrap(),
        "open must restore the fence bit before revalidation"
    );
}

#[test]
fn query_open_strong_repair_and_spill_skip() {
    check_open_clears_strong_above_tip_and_restores_in_window();

    let (_dir, q) = temp_query("spill-or");
    assert!(q.read_spill_rows(0, &[]).unwrap().is_empty());
    let (h0, ta) = coinbase_block(0, Fk::NULL, None);
    let _ = q.connect_block(Height(0), &h0, &[ta]).unwrap();
    let fk = q.block_tx_fks(Height(0)).unwrap()[0];
    q.set_prune_seqsigwit(true).unwrap();
    q.set_pruneheight(Some(Height(0))).unwrap();
    #[cfg(debug_assertions)]
    rbitcoin_query::arm_spill_read_trace();
    assert!(q.read_spill_rows(0, &[(fk, 1)]).unwrap().is_empty());
    #[cfg(debug_assertions)]
    assert_eq!(rbitcoin_query::take_spill_reads(), 0);
}

#[test]
fn uring_recover_credit_window_cas_and_fault_neighborhood() {
    for (last, tip, want) in [
        (None, 0, true),
        (Some(0), 0, false),
        (Some(0), 144, false),
        (Some(0), 999, false),
        (Some(0), 1000, true),
        (Some(100), 1100, true),
    ] {
        assert_eq!(
            uring_recover_credit(last, tip),
            want,
            "last={last:?} tip={tip}"
        );
    }

    assert!(
        StoreError::Corrupt("invariant: io_uring held pread failed").is_uring_session_fault(),
        "if loc still emitted this, lookup would recover then abort"
    );

    // Recover takes the one credit in the window without mutating Class C.
    let (_d1, q1) = temp_query("uring-recover");
    let leftover = Fk(99);
    q1.store()
        .strong_tx
        .set_strong(&rbitcoin_store::ClassCWrite::new(), leftover, Fk(1))
        .unwrap();
    q1.store().flush_class_c_tip().unwrap();
    assert!(q1.store().strong_tx.is_strong(leftover).unwrap());
    assert_eq!(q1.uring_recover("test"), UringRecover::Recovered);
    assert!(
        q1.store().strong_tx.is_strong(leftover).unwrap(),
        "in-process recover must not mutate Class C; leftover strong waits for open repair"
    );
    q1.store()
        .strong_tx
        .set_strong(&rbitcoin_store::ClassCWrite::new(), leftover, Fk(1))
        .unwrap();
    q1.store().flush_class_c_tip().unwrap();
    assert_eq!(q1.uring_recover("again"), UringRecover::Exhausted);

    // Second claim at the same tip exhausts CAS (both `uring_recover` and `uring_recover_or_abort`).
    let (_d2, q2) = temp_query("uring-recover-cas");
    assert_eq!(
        q2.uring_recover("ibd-confirm-lookup"),
        UringRecover::Recovered
    );
    assert_eq!(
        q2.uring_recover("ibd-confirm-lookup"),
        UringRecover::Exhausted,
        "second fault in the same 1000-height window aborts IBD"
    );

    let (_d3, q3) = temp_query("uring-recover-or-abort");
    q3.uring_recover_or_abort("test");
    assert_eq!(q3.uring_recover("again"), UringRecover::Exhausted);
}

#[test]
fn published_tip_height_index_and_seed_neighborhood() {
    // A published tip with no stored header is served from the height index,
    // while `extend_height_index` refuses heights the store already left.
    let (_dir1, q1) = temp_query("pub-tip-index");
    q1.store()
        .confirmed
        .arr
        .set(&rbitcoin_store::ClassCWrite::new(), 0, 1)
        .unwrap();
    let hash = [0xab; 32];
    q1.publish_confirmed_tip(0, hash);
    assert_eq!(
        q1.height_of_hash(&hash).unwrap(),
        Some(Height(0)),
        "a published tip with no stored header is served from the height index"
    );
    let stale = [0x22; 32];
    let gen = || q1.disconnect_gen.load(std::sync::atomic::Ordering::Acquire);
    assert!(
        !q1.extend_height_index(&[(stale, 1)], 1, Some(0), false, gen()),
        "a reader must not index a height the store has already left"
    );
    assert_eq!(q1.height_of_hash(&stale).unwrap(), None);
    q1.store()
        .confirmed
        .arr
        .set(&rbitcoin_store::ClassCWrite::new(), 1, 2)
        .unwrap();
    // The block at height 1 is replaced after a reader read its header. The
    // tip is at that height again, so the height alone does not show it.
    let read_at = gen();
    q1.note_disconnect_height(1);
    assert!(!q1.extend_height_index(&[(stale, 1)], 1, Some(0), false, read_at));
    assert_eq!(q1.height_of_hash(&stale).unwrap(), None);
    assert!(q1.extend_height_index(&[(stale, 1)], 1, Some(0), false, gen()));
    assert_eq!(q1.height_of_hash(&stale).unwrap(), Some(Height(1)));

    // `seed_published_tip` refuses a confirmed tip whose header row is missing.
    let (_dir2, q2) = temp_query("seed-no-header");
    q2.store()
        .confirmed
        .arr
        .set(&rbitcoin_store::ClassCWrite::new(), 0, 0)
        .unwrap();
    assert_eq!(q2.tip_height(), Some(Height(0)));
    let err = q2.seed_published_tip().unwrap_err();
    assert!(
        err.to_string().contains("confirmed tip has no header"),
        "{err}"
    );
    assert!(q2.published_tip().is_none());
}

fn check_height_index_lag_catchup_and_log() {
    let (_dir, q) = temp_query("pub-h-index");
    let hashes = h2h_pad_0_4(&q);
    assert_eq!(q.published_height_of_hash(&hashes[4]), Some(Height(4)));
    assert!(q.shrink_height_index(1, 4));
    assert_eq!(q.published_height_of_hash(&hashes[1]), Some(Height(1)));
    assert_eq!(q.published_height_of_hash(&hashes[4]), None);
    rbitcoin_query::chain_view::reset_index_io_under_lock();
    q.ensure_height_by_hash_index(q.tip_height().unwrap())
        .unwrap();
    assert_eq!(rbitcoin_query::chain_view::index_io_under_lock(), 0);
    assert_height(&q, &hashes[4], 4);
    q.store()
        .confirmed
        .disconnect_tip(&rbitcoin_store::ClassCWrite::new(), Height(4))
        .unwrap();
    assert_eq!(q.tip_height(), Some(Height(3)));
    assert_eq!(q.published_height_of_hash(&hashes[1]), Some(Height(1)));
    assert_eq!(q.published_height_of_hash(&hashes[4]), None);

    let (_dir_log, q_log) = temp_query("h2h-log");
    let hashes_log = h2h_pad_0_4(&q_log);
    q_log.invalidate_height_by_hash_index();
    rbitcoin_log::capture_logs(true);
    q_log
        .ensure_height_by_hash_index(q_log.tip_height().unwrap())
        .unwrap();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let text = logs
        .iter()
        .map(|(_, line)| line.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        text.contains("query: height index 0..=4 (5 headers)"),
        "{text}"
    );
    assert!(
        text.contains("query: height index done headers=5"),
        "{text}"
    );
    assert_height(&q_log, &hashes_log[4], 4);
}

#[test]
fn height_index_full_log_and_stale_snapshot_shrink() {
    check_height_index_lag_catchup_and_log();

    let (_dir, q) = temp_query("h2h-stale");
    let hashes = h2h_pad_0_4(&q);
    q.invalidate_height_by_hash_index();
    let w = rbitcoin_store::ClassCWrite::new();
    q.store
        .confirmed
        .disconnect_tip(&w, Height(4))
        .expect("shrink confirmed without map ensure");
    q.store.height_fence_pop_tip(Height(4));
    assert_eq!(q.tip_height(), Some(Height(3)));
    q.ensure_height_by_hash_index(Height(4))
        .expect("stale snapshot of old tip retries live tip");
    assert!(q.height_of_hash(&hashes[4]).unwrap().is_none());
    assert_height(&q, &hashes[3], 3);

    while let Some(h) = q.tip_height() {
        q.store.confirmed.disconnect_tip(&w, h).unwrap();
        q.store.height_fence_pop_tip(h);
    }
    q.ensure_height_by_hash_index(Height(5))
        .expect("unpublished height with no tip clears the map");
    assert!(q.height_of_hash(&hashes[0]).unwrap().is_none());
    let empty_fill = q
        .ensure_height_by_hash_index(Height(0))
        .expect_err("empty confirmed[]");
    assert!(
        empty_fill.to_string().contains("height_by_hash"),
        "{empty_fill}"
    );
}

#[test]
fn disconnect_clears_published_tip_on_missing_or_unreadable_header() {
    // Replacement header missing in `confirmed`.
    let (_dir1, q1) = temp_query("disconnect-missing-header");
    let hashes1 = h2h_pad_0_4(&q1);
    assert_eq!(q1.published_tip().unwrap().hash, hashes1[4]);
    q1.store()
        .confirmed
        .arr
        .set(&rbitcoin_store::ClassCWrite::new(), 3, 0)
        .unwrap();
    assert!(matches!(
        q1.disconnect_tip().unwrap_err(),
        StoreError::Corrupt("disconnect left a tip with no header")
    ));
    assert_eq!(q1.tip_height(), Some(Height(3)));
    assert!(q1.published_tip().is_none(), "removed tip still published");

    // Replacement header read fails with an I/O error.
    let (_dir2, q2) = temp_query("disconnect-header-io");
    let hashes2 = h2h_pad_0_4(&q2);
    q2.disconnect_tip().unwrap();
    let tip = q2.published_tip().unwrap();
    assert_eq!((tip.height, tip.hash), (3, hashes2[3]));
    Query::fail_header_reads_at_height(Some(2));
    let result = q2.disconnect_tip();
    Query::fail_header_reads_at_height(None);
    let err = result.unwrap_err();
    assert!(
        matches!(
            &err,
            StoreError::Io { path, source }
                if path == &q2.store().path().join("header.body") && source.to_string() == "header read"
        ),
        "{err}"
    );
    assert_eq!(q2.tip_height(), Some(Height(2)));
    assert!(q2.published_tip().is_none(), "removed tip still published");
}

fn temp_query(label: &str) -> (rbitcoin_query::testutil::TempDir, Query) {
    rbitcoin_query::testutil::tiny_query_labeled(label)
}

#[test]
fn lookup_taken_and_started_hi_generation_neighborhood() {
    assert_eq!(lookup_taken_word(1, 7), (1u64 << 32) + 7);
    assert_eq!(lookup_taken_word(0, u32::MAX), u64::from(u32::MAX));

    let (_dir, q) = temp_query("lookup-hi-gen");
    assert!(q.lookup_started_hi().is_none());
    assert!(q.class_a_hi().is_none());
    q.set_lookup_started_hi(q.lookup_taken_gen(), Some(4));
    q.set_class_a_hi(Some(2));
    assert_eq!(q.lookup_started_hi(), Some(4));
    assert_eq!(q.class_a_hi(), Some(2));
    q.set_lookup_started_hi(q.lookup_taken_gen(), None);
    assert!(q.lookup_started_hi().is_none());
    q.note_lookup_tiponly_start(q.lookup_taken_gen(), 12);
    assert_eq!(q.lookup_started_hi(), Some(12));
    q.note_lookup_tiponly_start(q.lookup_taken_gen(), 7);
    assert_eq!(
        q.lookup_started_hi(),
        Some(12),
        "TipOnly start must never rewind"
    );
    q.note_lookup_tiponly_start(q.lookup_taken_gen(), 40);
    assert_eq!(q.lookup_started_hi(), Some(40));

    // Generation-guarded taken advance and stale rearm rejection.
    let older = q.set_lookup_taken_hi(Some(7));
    assert_ne!(older, 0);
    assert_eq!(q.lookup_taken_hi(), Some(7));
    assert!(q.advance_lookup_taken_hi(older, 9));
    assert_eq!(q.lookup_taken_hi(), Some(9));
    assert_eq!(q.lookup_taken_gen(), older);
    assert!(!q.advance_lookup_taken_hi(older.wrapping_sub(1), 3));
    assert_eq!(q.lookup_taken_hi(), Some(9));

    let newer = q.set_lookup_taken_hi(Some(3));
    q.set_lookup_started_hi(newer, Some(3));
    q.set_lookup_started_hi(older, Some(8));
    assert_eq!(q.lookup_started_hi(), Some(3));
    q.note_lookup_tiponly_start(older, 9);
    assert_eq!(q.lookup_started_hi(), Some(3));
}

/// Write-gate-safe: non-null `prev` requires `parent_hash` committed in header hash.
fn coinbase_block(h: u32, prev: Fk, parent_hash: Option<[u8; 32]>) -> (HeaderRecord, TxApply) {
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
    let ta = rbitcoin_query::testutil::fixture_coinbase_tx(
        txid,
        1,
        vec![h as u8],
        50_0000_0000,
        vec![0x51],
    );
    (header, ta)
}

fn rehash_header(h: &mut HeaderRecord, parent_hash: &[u8; 32]) {
    h.hash = rbitcoin_store::block_header_hash(
        h.version,
        parent_hash,
        &h.merkle_root,
        h.timestamp,
        h.bits,
        h.nonce,
    );
}

fn funded_op_true_coinbase(
    h: u32,
    prev: Fk,
    parent_hash: Option<[u8; 32]>,
) -> (HeaderRecord, TxApply) {
    let (hdr, mut ta) = coinbase_block(h, prev, parent_hash);
    ta.outputs = vec![OutputRecord::unspent(10_0000_0000, vec![0x51])];
    (hdr, ta)
}

fn spend_op_true(
    hfk0: Fk,
    hash0: [u8; 32],
    create_fk: Fk,
    create_txid: [u8; 32],
) -> (HeaderRecord, TxApply, [u8; 32]) {
    let mut spend_txid = [0u8; 32];
    spend_txid[0] = 0x11;
    spend_txid[31] = 0xcd;
    let hash1 = rbitcoin_store::block_header_hash(1, &hash0, &[0x11; 32], 2, 0x207fffff, 1);
    let h1 = HeaderRecord {
        prev_fk: hfk0,
        version: 1,
        timestamp: 2,
        bits: 0x207fffff,
        nonce: 1,
        merkle_root: [0x11; 32],
        hash: hash1,
        size: 0,
        weight: 0,
    };
    let spend = TxApply {
        tx: TxRecord {
            txid: spend_txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: create_txid,
            parent: rbitcoin_store::InputParent::Prevout { create_fk, vout: 0 },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(9_0000_0000, vec![0x00])],
    };
    (h1, spend, spend_txid)
}

/// A one-block catch-up still returns the spend. A clipped window above
/// eight weeks is refused before its spend-slot read.
#[test]
fn history_window_wider_than_eight_weeks_is_refused() {
    let (_dir, q) = temp_query("history-window-width");
    q.set_spend_index(true);
    let (h0, ta0) = funded_op_true_coinbase(0, Fk::NULL, None);
    let create_txid = ta0.tx.txid;
    let hfk0 = q.connect_block(Height(0), &h0, &[ta0]).unwrap();
    let create_fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let (h1, spend, spend_txid) = spend_op_true(hfk0, h0.hash, create_fk, create_txid);
    q.connect_block(Height(1), &h1, &[spend]).unwrap();
    let sh = rbitcoin_store::script_hash(&[0x51]);

    let narrow = rbitcoin_query::scripthash::HistoryFilter::height_window(1, Some(2));
    let rows = q.scripthash_history_filtered(&sh, &narrow).unwrap();
    assert_eq!(
        rows.rows.iter().map(|row| row.txid).collect::<Vec<_>>(),
        vec![spend_txid]
    );

    let mut wide_view = q.pin_sh_chain_view().unwrap().expect("sh view");
    wide_view.height = Height(1 + 8_064);
    let wide = rbitcoin_query::scripthash::HistoryFilter::height_window(1, None);
    let err = q
        .scripthash_history_filtered_in(&sh, &wide, &wide_view)
        .unwrap_err();
    assert!(
        matches!(err, StoreError::Rejected("history window too wide")),
        "{err}"
    );
}

/// A newest page whose creates sit more than eight weeks under the tip reads
/// spend slots. It does not walk `input.body` across the gap.
///
/// One chain fills the page, checks that dormant page, then spends the
/// create that falls below the page.
#[test]
fn newest_page_wide_gap_uses_spend_slots() {
    let sh = rbitcoin_store::script_hash(&[0x51]);
    let page = rbitcoin_query::HistoryFilter::esplora_chain_page(None);
    let (_dir, q) = temp_query("newest-page-wide");
    q.set_spend_index(true);
    let mut prev = Fk::NULL;
    let mut parent = None;
    let mut txids = Vec::new();
    for h in 0..25u32 {
        let (header, ta) = coinbase_block(h, prev, parent);
        txids.push(ta.tx.txid);
        parent = Some(header.hash);
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
    }
    let mut view = q.pin_sh_chain_view().unwrap().expect("sh view");
    view.height = Height(view.height.0.saturating_add(8_065));
    let rows = q
        .scripthash_history_summary_filtered_in(&sh, &page, &view)
        .expect("dormant page")
        .rows;
    let got: Vec<[u8; 32]> = rows.iter().map(|row| row.txid).collect();
    assert_eq!(got.len(), txids.len());
    for txid in &txids {
        assert!(got.contains(txid), "page drops a create inside the limit");
    }

    let (header, ta) = coinbase_block(25, prev, parent);
    txids.push(ta.tx.txid);
    parent = Some(header.hash);
    prev = q.connect_block(Height(25), &header, &[ta]).unwrap();
    let older = txids[0];
    let page_creates = txids[1..].to_vec();
    let create_fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let (header, mut spend) = coinbase_block(26, prev, parent);
    spend.tx.txid[30] = 0x5e;
    spend.outputs = vec![OutputRecord::unspent(49_0000_0000, vec![0x00])];
    spend.inputs = vec![InputRecord {
        prev_txid: older,
        parent: rbitcoin_store::InputParent::Prevout { create_fk, vout: 0 },
        sequence: u32::MAX,
        script_sig: vec![],
        witness: vec![],
    }];
    let spend_txid = spend.tx.txid;
    q.connect_block(Height(26), &header, &[spend]).unwrap();
    let mut view = q.pin_sh_chain_view().unwrap().expect("sh view");
    view.height = Height(view.height.0.saturating_add(8_065));
    let rows = q
        .scripthash_history_summary_filtered_in(&sh, &page, &view)
        .expect("page with an in-window spend")
        .rows;
    let got: Vec<[u8; 32]> = rows.iter().map(|row| row.txid).collect();
    assert!(
        got.contains(&spend_txid),
        "a spend of an older coin inside the page window must be on the page"
    );
    assert!(
        !got.contains(&older),
        "the older create itself is below the page"
    );
    assert_eq!(got.len(), 25, "the spend takes one slot on the page");
    for txid in &page_creates[1..] {
        assert!(
            got.contains(txid),
            "page drops a create newer than the spend's slot"
        );
    }
}

/// Disconnect of one block that holds a whole scripthash extent ends with an
/// empty head and no tip. The empty head is published only after the tip shrink.
#[test]
fn disconnect_one_block_megakey_clears_the_head() {
    let (_dir, q) = temp_query("disconnect-megakey");
    let sh = rbitcoin_store::script_hash(&[0x51]);
    let (header, base) = coinbase_block(0, Fk::NULL, None);
    let mut txs = Vec::with_capacity(257);
    for i in 0..257u32 {
        let mut ta = base.clone();
        ta.tx.txid[0..4].copy_from_slice(&i.to_le_bytes());
        ta.inputs[0].script_sig = vec![(i & 0xff) as u8];
        txs.push(ta);
    }
    q.connect_block(Height(0), &header, &txs).unwrap();
    assert!(
        matches!(
            q.store().scripthash.head_value(&sh).unwrap().unwrap(),
            rbitcoin_store::ShHeadValue::Extent { .. }
        ),
        "257 creates of one script are a page chain"
    );
    assert_eq!(q.tip_height().map(|h| h.0), Some(0));
    q.disconnect_tip().unwrap();
    assert!(q.tip_height().is_none());
    let head = q.store().scripthash.head_value(&sh).unwrap();
    assert!(head
        .as_ref()
        .map(rbitcoin_store::ShHeadValue::is_empty)
        .unwrap_or(true));
    assert!(!q.store().scripthash.deferred_empty(&sh));
}

fn prepared_at(q: &Query, height: Height, header_fk: Fk) -> ConfirmPrepared {
    ConfirmPrepared {
        height,
        header_fk,
        tx_fks: q
            .header_tx_fks(header_fk, None)
            .unwrap()
            .expect("archived body"),
        hash: q.get_header(header_fk).unwrap().hash,
    }
}

fn assert_height(q: &Query, hash: &[u8; 32], height: u32) {
    assert_eq!(
        q.height_of_hash(hash).unwrap(),
        Some(Height(height)),
        "hash at {height}"
    );
}

fn h2h_pad_0_4(q: &Query) -> Vec<[u8; 32]> {
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let mut hashes = vec![h0.hash];
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let prev0 = q.tip_header_fk().unwrap().unwrap();
    let (h1, t1) = coinbase_block(1, prev0, Some(hashes[0]));
    hashes.push(h1.hash);
    q.connect_block(Height(1), &h1, &[t1]).unwrap();
    let mut prev = q.tip_header_fk().unwrap().unwrap();
    let mut parent = hashes[1];
    let mut run = Vec::new();
    for h in 2u32..=4 {
        let (header, ta) = coinbase_block(h, prev, Some(parent));
        let fk = q
            .commit_class_a_only(&header, std::slice::from_ref(&ta))
            .unwrap();
        hashes.push(header.hash);
        run.push(prepared_at(q, Height(h), fk));
        prev = fk;
        parent = header.hash;
    }
    q.confirm_blocks_run(&run).unwrap();
    hashes
}

fn check_sh_wb_release_and_sync_before_hwm() {
    let (_dir, q) = temp_query("sh-no-seed-until-release");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    q.commit_class_a_only(&h0, &[t0]).unwrap();
    q.confirm_block(Height(0), &h0.hash).unwrap();
    assert_eq!(q.sh_indexed_through_height(), None);
    assert!(
        q.take_sh_job_for_apply().is_none(),
        "durable apply must not take an unreleased job"
    );
    let sh = script_hash(&[0x51]);
    assert_eq!(q.scripthash_history(&sh).unwrap().len(), 1);
    let written0 = q
        .confirm_stats()
        .sh_written_n
        .load(std::sync::atomic::Ordering::Relaxed);
    q.release_index_writebehind(Height(0));
    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(0));
    assert_eq!(q.scripthash_history(&sh).unwrap().len(), 1);
    assert!(
        q.confirm_stats()
            .sh_written_n
            .load(std::sync::atomic::Ordering::Relaxed)
            >= written0
    );

    let (_dir2, q2) = temp_query("sh-sync-before-hwm");
    let mut prev = Fk::NULL;
    let mut parent = None;
    let mut connect = |h: u32| {
        let (header, ta) = coinbase_block(h, prev, parent);
        q2.commit_class_a_only(&header, &[ta]).unwrap();
        prev = q2.confirm_block(Height(h), &header.hash).unwrap();
        parent = Some(header.hash);
    };
    for h in 0..=2 {
        connect(h);
    }
    *q2.sh.last_durable.lock().unwrap() =
        std::time::Instant::now() + std::time::Duration::from_secs(3600);
    let _ = q2.confirm_stats().take_window();
    q2.apply_sh_pending().unwrap();
    let burst = q2.confirm_stats().take_window();
    assert_eq!(q2.sh_indexed_through_height(), Some(2));
    let hwm_burst = q2.store().scripthash.include_hwm();
    assert!(hwm_burst > 0);
    assert_eq!(burst.sh_sync_n, 1, "a queued burst syncs once");

    connect(3);
    q2.release_index_writebehind(Height(3));
    q2.apply_sh_pending().unwrap();
    let tip = q2.confirm_stats().take_window();
    assert!(q2.store().scripthash.include_hwm() > hwm_burst);
    assert_eq!(tip.sh_sync_n, 1, "a released tip job syncs before its HWM");
}

fn check_sh_wb_ram_head_apply_and_halt() {
    let (_dir, q) = temp_query("ram-sh-head");
    let (h0, mut t0) = coinbase_block(0, Fk::NULL, None);
    t0.tx.output_count = 2;
    t0.outputs = vec![
        OutputRecord::unspent(25_0000_0000, vec![0x51]),
        OutputRecord::unspent(25_0000_0000, vec![0x52]),
    ];
    q.commit_class_a_only(&h0, &[t0]).unwrap();
    q.confirm_block(Height(0), &h0.hash).unwrap();
    let (sha, shb) = (script_hash(&[0x51]), script_hash(&[0x52]));
    let (fa, fb) = (q.pending_sh_create_fks(&sha), q.pending_sh_create_fks(&shb));
    assert_eq!((fa.len(), fb.len()), (1, 1));
    assert_eq!(fa, fb);
    assert!(q.pending_sh_create_fks(&[0u8; 32]).is_empty());
    // The worker takes the job of a block that has just left the chain. It
    // appends nothing, and the disconnect then finds no job to drop.
    q.release_index_writebehind(Height(0));
    let gone = q.take_sh_job_for_apply().unwrap();
    let commit = q.lock_tip_commit().unwrap();
    q.disconnect_tip_keep_pending_in_commit().unwrap();
    drop(commit);
    q.apply_sh_job(&gone).unwrap();
    q.finish_sh_job(&gone);
    assert!(q.pending_sh_create_fks(&sha).is_empty(), "RAM rows leaked");
    q.confirm_block(Height(0), &h0.hash).unwrap();
    assert_eq!(q.pending_sh_create_fks(&sha), fa);
    q.apply_sh_pending().unwrap();
    assert!(q.pending_sh_create_fks(&sha).is_empty());
    assert_eq!(q.scripthash_history(&sha).unwrap().len(), 1);
    assert_eq!(q.scripthash_history(&shb).unwrap().len(), 1);

    let (_dir2, q2) = temp_query("apply-sh-pending");
    assert!(q2.index_mode().expect("index mode cell").is_tip());
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    q2.commit_class_a_only(&h0, &[t0]).unwrap();
    q2.confirm_block(Height(0), &h0.hash).unwrap();
    assert_eq!(
        (q2.tip_height(), q2.sh_indexed_through_height()),
        (Some(Height(0)), None)
    );
    q2.apply_sh_pending().unwrap();
    assert_eq!(q2.sh_indexed_through_height(), Some(0));
    let hist = q2.scripthash_history(&sha).unwrap();
    assert_eq!((hist.len(), hist[0].height), (1, 0));

    let stop = std::sync::atomic::AtomicBool::new(false);
    rbitcoin_query::connect::request_sh_writebehind_halt(&stop, 7, &"apply failed");
    assert!(stop.load(std::sync::atomic::Ordering::SeqCst));
}

#[test]
fn sh_writebehind_release_sync_ram_head_and_apply() {
    check_sh_wb_release_and_sync_before_hwm();
    check_sh_wb_ram_head_apply_and_halt();
}

/// Tip mode: the seal after block 1 became the tip cannot be written, so its
/// scripthash rows are not queued. Block 2 connects without a restart. Block
/// 1's rows go in below block 2's, and no reader sees the gap.
#[test]
fn a_block_whose_tip_flush_failed_is_indexed_with_the_next_one() {
    let (_dir, q) = temp_query("sh-wb-lost-job");
    assert!(q.index_mode().expect("index mode cell").is_tip());
    let pay = |h: u32, prev, parent| {
        let (header, mut tx) = coinbase_block(h, prev, parent);
        tx.outputs = vec![OutputRecord::unspent(25_0000_0000, vec![0x51 + h as u8])];
        (header, tx)
    };
    let sh = |h: u32| script_hash(&[0x51 + h as u8]);
    let (h0, t0) = pay(0, Fk::NULL, None);
    let fk0 = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    q.apply_sh_pending().unwrap();
    let (h1, t1) = pay(1, fk0, Some(h0.hash));
    q.commit_class_a_only(&h1, &[t1]).unwrap();
    let block = q.store().path().join("tip_seal.tmp");
    std::fs::create_dir(&block).unwrap();
    q.confirm_block(Height(1), &h1.hash)
        .expect_err("the tip seal cannot be written");
    std::fs::remove_dir(&block).unwrap();
    assert_eq!(q.tip_height(), Some(Height(1)), "block 1 is the tip");
    let (fk1, _) = q.get_header_by_hash(&h1.hash).unwrap().unwrap();
    let (h2, t2) = pay(2, fk1, Some(h1.hash));
    q.commit_class_a_only(&h2, &[t2]).unwrap();
    // Block 1 cannot be read back when block 2 connects. That does not fail
    // block 2. The index stays behind, and block 3 fills in both.
    let row = |fk| {
        let writer = rbitcoin_store::ClassCWrite::new();
        q.store().confirmed.arr.set(&writer, 1, fk).unwrap();
    };
    row(0);
    q.confirm_block(Height(2), &h2.hash).unwrap();
    row(fk1.0);
    assert_eq!(q.tip_height(), Some(Height(2)));
    assert_eq!(q.sh_visible_through_height(), Some(0));
    let (fk2, _) = q.get_header_by_hash(&h2.hash).unwrap().unwrap();
    let (h3, t3) = pay(3, fk2, Some(h2.hash));
    q.connect_block(Height(3), &h3, &[t3]).unwrap();
    for stage in ["queued", "applied"] {
        assert_eq!(q.sh_visible_through_height(), Some(3), "{stage}");
        for h in 0..=3 {
            let heights: Vec<i64> = q
                .scripthash_history(&sh(h))
                .unwrap()
                .iter()
                .map(|e| e.height)
                .collect();
            assert_eq!(heights, vec![i64::from(h)], "{stage}: block {h}");
        }
        q.apply_sh_pending().unwrap();
    }
    assert_eq!(q.store().scripthash.include_hwm(), q.store().txs.count());

    // The first block of all: nothing is indexed to go on from, so the index
    // is rebuilt.
    let (_dir, q) = temp_query("sh-wb-lost-genesis");
    let (h0, t0) = pay(0, Fk::NULL, None);
    q.commit_class_a_only(&h0, &[t0]).unwrap();
    let block = q.store().path().join("tip_seal.tmp");
    std::fs::create_dir(&block).unwrap();
    q.confirm_block(Height(0), &h0.hash)
        .expect_err("the tip seal cannot be written");
    std::fs::remove_dir(&block).unwrap();
    let (fk0, _) = q.get_header_by_hash(&h0.hash).unwrap().unwrap();
    let (h1, t1) = pay(1, fk0, Some(h0.hash));
    q.connect_block(Height(1), &h1, &[t1]).unwrap();
    q.rebuild_sh_if_degraded(None).unwrap();
    for h in 0..=1 {
        let history = q.scripthash_history(&sh(h)).unwrap();
        assert_eq!(history.len(), 1, "block {h} after a lost first block");
    }
}

/// Tip mode: block 1's locator header write fails. The append fails and
/// latches, so the inline barrier never seals block 1 and the write-behind
/// never names its create in `include_hwm`: a power cut would cut it.
#[cfg(debug_assertions)]
#[test]
fn write_behind_does_not_name_a_create_whose_header_write_failed() {
    let (_dir, q) = temp_query("sh-wb-failed-header");
    assert!(q.index_mode().expect("index mode cell").is_tip());
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let fk0 = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    q.apply_sh_pending().unwrap();
    let include = q.store().scripthash.include_hwm();
    assert_eq!(include, q.store().txs.count());

    let loc = q.store().txs.create_loc.loc.read_fd();
    rbitcoin_store::io_handle::arm_fail_hwm_pwrites(loc, 8);
    let (h1, t1) = coinbase_block(1, fk0, Some(h0.hash));
    let connected = q.connect_block(Height(1), &h1, &[t1]);
    rbitcoin_store::io_handle::disarm_handle(loc);
    let _ = q.apply_sh_pending();
    let _ = q.advance_sh_include_hwm();
    assert_eq!(
        q.store().scripthash.include_hwm(),
        include,
        "the write-behind named a create whose header write failed"
    );
    assert!(
        connected.is_err(),
        "block 1 connected after its append failed"
    );
}

/// `apply_sh_pending` must wait out an in-flight job (worker vs generate drain).
#[test]
fn apply_sh_pending_waits_for_in_flight_job() {
    use std::sync::Arc;
    let (_dir, q) = temp_query("apply-sh-wait-inflight");
    let q = Arc::new(q);
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    q.commit_class_a_only(&h0, &[t0]).unwrap();
    q.confirm_block(Height(0), &h0.hash).unwrap();
    assert_eq!(q.sh_indexed_through_height(), None);
    q.release_index_writebehind(Height(0));

    let stolen = q.take_sh_job_for_apply().expect("enqueued genesis");
    let q_apply = Arc::clone(&q);
    let done = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(20));
        q_apply.apply_sh_job(&stolen).unwrap();
        q_apply.finish_sh_job(&stolen);
    });
    q.apply_sh_pending().unwrap();
    assert_eq!(
        q.sh_indexed_through_height(),
        Some(0),
        "drain must wait until the in-flight job is watermarked"
    );
    done.join().unwrap();
    let sh = script_hash(&[0x51]);
    assert_eq!(q.scripthash_history(&sh).unwrap().len(), 1);
}

#[test]
fn apply_sh_pending_two_drainers_cover_both_heights() {
    use std::sync::Arc;
    let (_dir, q) = temp_query("apply-sh-two-drainers");
    let q = Arc::new(q);
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash0 = h0.hash;
    q.commit_class_a_only(&h0, &[t0]).unwrap();
    q.confirm_block(Height(0), &h0.hash).unwrap();
    let prev = q.tip_header_fk().unwrap().unwrap();
    let (h1, t1) = coinbase_block(1, prev, Some(hash0));
    q.commit_class_a_only(&h1, &[t1]).unwrap();
    q.confirm_block(Height(1), &h1.hash).unwrap();

    let a = {
        let q = Arc::clone(&q);
        std::thread::spawn(move || q.apply_sh_pending())
    };
    let b = {
        let q = Arc::clone(&q);
        std::thread::spawn(move || q.apply_sh_pending())
    };
    a.join().unwrap().unwrap();
    b.join().unwrap().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(1));
    let sh = script_hash(&[0x51]);
    assert_eq!(q.scripthash_history(&sh).unwrap().len(), 2);
}

fn check_sh_wb_recover_requeue_and_holes() {
    let (dir, q) = temp_query("sh-wb-recover");
    let (mut h0, t0) = coinbase_block(0, Fk::NULL, None);
    h0.merkle_root = t0.tx.txid;
    rehash_header(&mut h0, &[0u8; 32]);
    let hash0 = h0.hash;
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    q.finalize_sh_runs().unwrap();
    assert!(q.store().scripthash.has_durable_index());
    let prev_fk = q.tip_header_fk().unwrap().unwrap();
    let (mut h1, t1) = coinbase_block(1, prev_fk, Some(hash0));
    h1.merkle_root = t1.tx.txid;
    rehash_header(&mut h1, &hash0);
    q.commit_class_a_only(&h1, &[t1]).unwrap();
    q.confirm_block(Height(1), &h1.hash).unwrap();
    q.store().flush_class_c_tip().unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(0));
    let sh = script_hash(&[0x51]);
    assert_eq!(q.scripthash_history(&sh).unwrap().len(), 2);
    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(1));
    assert_eq!(q.scripthash_history(&sh).unwrap().len(), 2);

    let (_dir2, q2) = temp_query("sh-wb-recover-corrupt");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash0 = h0.hash;
    q2.connect_block(Height(0), &h0, &[t0]).unwrap();
    let prev0 = q2.tip_header_fk().unwrap().unwrap();
    let (h1, t1) = coinbase_block(1, prev0, Some(hash0));
    let hash1 = h1.hash;
    q2.commit_class_a_only(&h1, &[t1]).unwrap();
    let hfk1 = q2.confirm_block(Height(1), &hash1).unwrap();
    let (h2, t2) = coinbase_block(2, hfk1, Some(hash1));
    q2.commit_class_a_only(&h2, &[t2]).unwrap();
    q2.confirm_block(Height(2), &h2.hash).unwrap();
    assert!(q2
        .store()
        .header_txs
        .clear_body(&rbitcoin_store::ClassCWrite::new(), hfk1)
        .unwrap());
    let msg = q2
        .recover_sh_writebehind()
        .expect_err("interior hole")
        .to_string();
    assert!(
        msg.contains("invariant:") || msg.contains("missing"),
        "{msg}"
    );

    let (_dir3, q3) = temp_query("sh-wb-recover-tip-nobody");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash0 = h0.hash;
    q3.connect_block(Height(0), &h0, &[t0]).unwrap();
    let prev0 = q3.tip_header_fk().unwrap().unwrap();
    let (h1, t1) = coinbase_block(1, prev0, Some(hash0));
    q3.commit_class_a_only(&h1, &[t1]).unwrap();
    let hfk1 = q3.confirm_block(Height(1), &h1.hash).unwrap();
    q3.release_index_writebehind(Height(1));
    let stolen = q3.take_sh_job_for_apply().expect("height-1 job");
    q3.finish_sh_job(&stolen);
    assert_eq!(q3.tip_height(), Some(Height(1)));
    assert!(q3
        .store()
        .header_txs
        .clear_body(&rbitcoin_store::ClassCWrite::new(), hfk1)
        .unwrap());
    q3.recover_sh_writebehind()
        .expect("body-less structural tip must not fail open");
    assert_eq!(q3.sh_indexed_through_height(), Some(0));
    assert!(q3.sh_pending_max_height().is_none_or(|h| h < 1));
}

fn check_clear_archived_body_sync_and_write_channel() {
    let (_dir, q) = temp_query("clear-syncs-class-a");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash0 = h0.hash;
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let prev0 = q.tip_header_fk().unwrap().unwrap();
    let (h1, t1) = coinbase_block(1, prev0, Some(hash0));
    q.commit_class_a_only(&h1, &[t1]).unwrap();
    let body = q.store().txs.body.body.io_handle();
    rbitcoin_store::io_handle::arm_fail_sync(body, 1);
    let cleared = q.clear_archived_body_here(&hash0);
    rbitcoin_store::io_handle::disarm_handle(body);
    assert!(cleared.is_err());

    let (_dir2, q2) = temp_query("clear-on-write-channel");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash = h0.hash;
    q2.connect_block(Height(0), &h0, &[t0]).unwrap();
    let hfk = q2.tip_header_fk().unwrap().unwrap();
    assert!(q2.store().header_txs.has_body(hfk).unwrap());
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    q2.attach_confirm_write(tx);
    let cleared = std::thread::scope(|scope| {
        let worker = scope.spawn(|| q2.clear_archived_body(&hash).unwrap());
        let msg = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("write-channel item");
        assert!(q2.store().header_txs.has_body(hfk).unwrap());
        let rbitcoin_query::ConfirmWriteMsg::ClearArchived { hash: got, reply } = msg else {
            panic!("clear must not arrive as a script batch");
        };
        assert_eq!(got, hash);
        let result = {
            let _commit = q2.lock_tip_commit().unwrap();
            q2.clear_archived_body_here(&got).unwrap()
        };
        reply.send(Ok(result)).unwrap();
        worker.join().unwrap()
    });
    assert!(cleared);
    assert!(!q2.store().header_txs.has_body(hfk).unwrap());
    q2.detach_confirm_write();
}

#[test]
fn sh_writebehind_recover_requeue_holes_and_clear_archived_body() {
    check_sh_wb_recover_requeue_and_holes();
    check_clear_archived_body_sync_and_write_channel();
}

/// Clearing one archived body drops every later header chaining from it while
/// leaving its parent intact.
#[test]
fn clear_archived_body_drops_the_later_suffix() {
    let (_dir, q) = temp_query("clear-archived-suffix");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash0 = h0.hash;
    let fk0 = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let (h1, t1) = coinbase_block(1, fk0, Some(hash0));
    let hash1 = h1.hash;
    let fk1 = q.commit_class_a_only(&h1, &[t1]).unwrap();
    let (h2, t2) = coinbase_block(2, fk1, Some(hash1));
    let fk2 = q.commit_class_a_only(&h2, &[t2]).unwrap();
    assert!(q.store().header_txs.has_body(fk0).unwrap());
    assert!(q.store().header_txs.has_body(fk1).unwrap());
    assert!(q.store().header_txs.has_body(fk2).unwrap());

    assert!(q.clear_archived_body(&hash1).unwrap());
    assert!(q.store().header_txs.has_body(fk0).unwrap());
    assert!(!q.store().header_txs.has_body(fk1).unwrap());
    assert!(!q.store().header_txs.has_body(fk2).unwrap());
    assert!(!q.clear_archived_body(&hash1).unwrap());

    // A bodiless named header still clears any surviving descendant body.
    let (h3, t3) = coinbase_block(3, fk2, Some(h2.hash));
    let fk3 = q.commit_class_a_only(&h3, &[t3]).unwrap();
    assert!(!q.store().header_txs.has_body(fk2).unwrap());
    assert!(q.store().header_txs.has_body(fk3).unwrap());
    assert!(q.clear_archived_body(&h2.hash).unwrap());
    assert!(!q.store().header_txs.has_body(fk3).unwrap());
}

/// A child archived before its parent keeps a lower create fk. Planning that
/// pair clears the child before confirm. The parent body stays.
#[test]
fn stale_child_body_clears_before_confirm() {
    let (_dir, q) = temp_query("stale-child-body");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash0 = h0.hash;
    let fk0 = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let (h1, t1) = coinbase_block(1, fk0, Some(hash0));
    let hash1 = h1.hash;
    let fk1 = q.commit_class_a_only(&h1, &[]).unwrap();
    let (h2, t2) = coinbase_block(2, fk1, Some(hash1));
    let fk2 = q.commit_class_a_only(&h2, &[t2]).unwrap();
    let early = q.store().header_txs.get_range(fk2).unwrap().unwrap().0;
    q.connect_block(Height(1), &h1, &[t1]).unwrap();
    let (parent_first, parent_n) = q.store().header_txs.get_range(fk1).unwrap().unwrap();
    let parent_last = parent_first.0 + u64::from(parent_n) - 1;
    assert!(
        early.0 <= parent_last,
        "the child was archived below the parent"
    );
    assert!(q.store().header_txs.has_body(fk2).unwrap());
    // Stale first item whose parent is outside the batch clears too.
    assert!(q.clear_stale_archived_bodies(&[fk2]).unwrap());
    assert!(
        q.store().header_txs.has_body(fk1).unwrap(),
        "the parent body is the one confirm keeps"
    );
    assert!(
        !q.store().header_txs.has_body(fk2).unwrap(),
        "the stale child is cleared before it is planned"
    );
    // Duplicate header_fk in one batch is the same block, not a child.
    assert!(!q.clear_stale_archived_bodies(&[fk1, fk1]).unwrap());
    assert!(q.store().header_txs.has_body(fk1).unwrap());
}

/// A parent with no stored body cannot prove the next archive. That child
/// is cleared before confirm plans the pair.
#[test]
fn missing_parent_body_clears_the_following_child() {
    let (_dir, q) = temp_query("missing-parent-body");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash0 = h0.hash;
    let fk0 = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let (h1, _) = coinbase_block(1, fk0, Some(hash0));
    let hash1 = h1.hash;
    let fk1 = q.commit_class_a_only(&h1, &[]).unwrap();
    let (h2, t2) = coinbase_block(2, fk1, Some(hash1));
    let fk2 = q.commit_class_a_only(&h2, &[t2]).unwrap();
    assert!(
        q.store().header_txs.get_range(fk1).unwrap().is_none(),
        "the parent has no archived body"
    );
    let (child_first, _) = q.store().header_txs.get_range(fk2).unwrap().unwrap();
    let (parent0, n0) = q.store().header_txs.get_range(fk0).unwrap().unwrap();
    assert!(
        child_first.0 > parent0.0 + u64::from(n0) - 1,
        "the child sits above the grandparent, so only the missing parent makes it stale"
    );
    assert!(q.clear_stale_archived_bodies(&[fk1, fk2]).unwrap());
    assert!(!q.store().header_txs.has_body(fk2).unwrap());
    assert!(q.store().header_txs.has_body(fk0).unwrap());
}

/// Confirm rejects a block whose first create fk is not strictly above its
/// parent's last create fk, leaving tip and strong_tx untouched.
#[test]
fn confirm_rejects_block_fk_not_above_parent() {
    let (_dir, q) = temp_query("confirm-fk-monotonic");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash0 = h0.hash;
    let fk0 = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let (h1, t1) = coinbase_block(1, fk0, Some(hash0));
    let fk1 = q.commit_class_a_only(&h1, &[]).unwrap();
    let (h2, t2) = coinbase_block(2, fk1, Some(h1.hash));
    let fk2 = q.commit_class_a_only(&h2, &[t2]).unwrap();
    let (child_first, child_n) = q.store().header_txs.get_range(fk2).unwrap().unwrap();
    q.connect_block(Height(1), &h1, &[t1]).unwrap();
    let item = rbitcoin_query::ConfirmPrepared {
        height: Height(2),
        header_fk: fk2,
        hash: h2.hash,
        tx_fks: (0..child_n)
            .map(|i| Fk(child_first.0 + u64::from(i)))
            .collect(),
    };
    let err = q
        .confirm_blocks_run_with_create_pins(&[item], None, &[])
        .unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::Corrupt(m) if m.contains("not above parent")),
        "expected non-monotonic reject, got {err:?}"
    );
    assert_eq!(q.tip_height(), Some(Height(1)));
    assert_eq!(q.store().confirmed.get(Height(2)).unwrap(), None);
    assert!(
        !q.store().strong_tx.is_strong(child_first).unwrap(),
        "strong_tx must stay untouched on reject"
    );

    // Pending `header_ranges` inside the same run also trigger the gate
    // without mutating tip or strong_tx.
    let (h3, t3) = coinbase_block(3, fk2, Some(h2.hash));
    let fk3 = q.commit_class_a_only(&h3, &[t3]).unwrap();
    let (h3_first, h3_n) = q.store().header_txs.get_range(fk3).unwrap().unwrap();
    let err = q
        .confirm_blocks_run_with_create_pins(
            &[
                rbitcoin_query::ConfirmPrepared {
                    height: Height(2),
                    header_fk: fk2,
                    hash: h2.hash,
                    tx_fks: (0..h3_n).map(|i| Fk(h3_first.0 + u64::from(i))).collect(),
                },
                rbitcoin_query::ConfirmPrepared {
                    height: Height(3),
                    header_fk: fk3,
                    hash: h3.hash,
                    tx_fks: (0..child_n)
                        .map(|i| Fk(child_first.0 + u64::from(i)))
                        .collect(),
                },
            ],
            None,
            &[(fk2, h3_first, h3_n), (fk3, child_first, child_n)],
        )
        .unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::Corrupt(m) if m.contains("not above parent")),
        "expected in-batch non-monotonic reject, got {err:?}"
    );
    assert_eq!(q.tip_height(), Some(Height(1)));
    assert!(!q.store().strong_tx.is_strong(h3_first).unwrap());

    // Equality edge (`first.0 == prev_last`) must also reject.
    let (p_first, p_n) = q.store().header_txs.get_range(fk1).unwrap().unwrap();
    let p_last = Fk(p_first.0 + u64::from(p_n - 1));
    let err = q
        .confirm_blocks_run_with_create_pins(
            &[rbitcoin_query::ConfirmPrepared {
                height: Height(2),
                header_fk: fk2,
                hash: h2.hash,
                tx_fks: vec![p_last],
            }],
            None,
            &[(fk2, p_last, 1)],
        )
        .unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::Corrupt(m) if m.contains("not above parent")),
        "expected equality-edge reject, got {err:?}"
    );
    assert_eq!(q.tip_height(), Some(Height(1)));

    // Missing header_txs range keeps "header_txs" in the error string.
    let (h_empty, _) = coinbase_block(99, fk1, Some(h1.hash));
    let fk_empty = q.commit_class_a_only(&h_empty, &[]).unwrap();
    let err = q
        .confirm_blocks_run_with_create_pins(
            &[rbitcoin_query::ConfirmPrepared {
                height: Height(2),
                header_fk: fk_empty,
                hash: h_empty.hash,
                tx_fks: vec![],
            }],
            None,
            &[],
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("header_txs"),
        "expected header_txs message, got {err}"
    );
}

/// A head with no include mark and no SEAL proves nothing. Recovery must
/// not walk the chain from height 0. Tip entry deletes that head and
/// materializes from Class A. A mark written with the head still names the
/// height it covers.
#[test]
fn unproven_scripthash_head_is_deleted_and_materialized() {
    let (dir, q) = temp_query("sh-zero-include");
    let (mut h0, t0) = coinbase_block(0, Fk::NULL, None);
    h0.merkle_root = t0.tx.txid;
    h0.hash = rbitcoin_store::block_header_hash(
        h0.version,
        &[0u8; 32],
        &h0.merkle_root,
        h0.timestamp,
        h0.bits,
        h0.nonce,
    );
    let hash0 = h0.hash;
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    q.finalize_sh_runs().unwrap();
    assert!(q.store().scripthash.has_durable_index());
    assert!(
        q.store().scripthash.include_hwm() > 0,
        "creating the head persists the include mark"
    );
    assert_eq!(
        q.recover_sh_indexed_through().unwrap(),
        Some(0),
        "a mark that covers the head is that height, not a rebuild"
    );

    let seal = rbitcoin_query::sh_builder::seal_path(&dir.path().join("scripthash.runs"));
    assert!(seal.is_file(), "materialize publishes SEAL");
    std::fs::remove_file(&seal).unwrap();
    std::fs::remove_file(dir.path().join(rbitcoin_store::INCLUDE_HWM_NAME)).unwrap();
    assert_eq!(q.store().scripthash.include_hwm(), 0);
    let prev_fk = q.tip_header_fk().unwrap().unwrap();
    let (mut h1, t1) = coinbase_block(1, prev_fk, Some(hash0));
    h1.merkle_root = t1.tx.txid;
    rehash_header(&mut h1, &hash0);
    q.commit_class_a_only(&h1, &[t1]).unwrap();
    q.confirm_block(Height(1), &h1.hash).unwrap();
    q.store().flush_class_c_tip().unwrap();
    drop(q);

    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(
        q.sh.pending.lock().unwrap().is_empty(),
        "an unproven head is not re-queued from height 0"
    );
    assert_ne!(
        q.sh_indexed_through_height(),
        Some(1),
        "a missing include mark must not report the tip as indexed"
    );
    assert!(
        !q.sh_is_tip_ready(),
        "wallet servers stay down until materialize covers the tip"
    );
    assert!(q.store().scripthash.has_durable_index());
    q.set_sh_index_enabled(false);
    q.discard_unproven_scripthash_head().unwrap();
    assert!(
        q.store().scripthash.has_durable_index(),
        "shindex off leaves the head on disk"
    );
    q.set_sh_index_enabled(true);
    let n = q.finalize_sh_runs().unwrap();
    assert!(
        n > 0,
        "tip entry materializes Class A after deleting the head"
    );
    let sh = script_hash(&[0x51]);
    assert_eq!(q.scripthash_history(&sh).unwrap().len(), 2);
    assert_eq!(q.sh_indexed_through_height(), Some(1));
    assert!(q.sh_is_tip_ready());
    assert!(q.store().scripthash.include_hwm() > 0);
}

fn check_sh_pending_join_at_live_tip() {
    let (_dir, q) = temp_query("sh-pin-watermark");
    let (h0, ta0) = funded_op_true_coinbase(0, Fk::NULL, None);
    let create_txid = ta0.tx.txid;
    let hash0 = h0.hash;
    let hfk0 = q.connect_block(Height(0), &h0, &[ta0]).unwrap();
    let create_fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let sh = script_hash(&[0x51]);
    assert_eq!(q.scripthash_listunspent(&sh).unwrap().len(), 1);
    assert_eq!(q.scripthash_balance(&sh).unwrap().confirmed, 10_0000_0000);

    let (h1, spend, spend_txid) = spend_op_true(hfk0, hash0, create_fk, create_txid);
    let hash1 = h1.hash;
    q.commit_class_a_only(&h1, &[spend]).unwrap();
    q.confirm_block(Height(1), &hash1).unwrap();
    assert_eq!(
        (q.tip_height(), q.sh_indexed_through_height()),
        (Some(Height(1)), Some(0))
    );
    assert!(q.is_outpoint_spent(&create_txid, 0).unwrap());

    let sh_view = q
        .pin_sh_chain_view()
        .unwrap()
        .expect("SH view follows pending");
    assert_eq!((sh_view.height, sh_view.hash), (Height(1), hash1));
    assert_eq!(
        q.pin_chain_view().unwrap().expect("live tip").height,
        Height(1)
    );
    assert!(q.scripthash_listunspent(&sh).unwrap().is_empty());
    assert_eq!(q.scripthash_balance(&sh).unwrap().confirmed, 0);
    let hist = q.scripthash_history(&sh).unwrap();
    assert_eq!(hist.len(), 2);
    assert!(
        hist.iter().any(|i| i.txid == create_txid) && hist.iter().any(|i| i.txid == spend_txid)
    );

    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(1));
    let sh_view = q.pin_sh_chain_view().unwrap().expect("SH caught up");
    assert_eq!((sh_view.height, sh_view.hash), (Height(1), hash1));
    assert!(q.scripthash_listunspent(&sh).unwrap().is_empty());
    assert_eq!(q.scripthash_balance(&sh).unwrap().confirmed, 0);
    assert_eq!(q.scripthash_history(&sh).unwrap().len(), 2);
}

#[test]
fn sh_pending_records_join_live_tip_and_in_flight() {
    check_sh_pending_join_at_live_tip();

    let (_dir, q) = temp_query("sh-pending-inflight");
    let (h0, ta0) = funded_op_true_coinbase(0, Fk::NULL, None);
    let create_txid = ta0.tx.txid;
    let hash0 = h0.hash;
    let hfk0 = q.connect_block(Height(0), &h0, &[ta0]).unwrap();
    let create_fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let sh = script_hash(&[0x51]);
    let (h1, spend, _) = spend_op_true(hfk0, hash0, create_fk, create_txid);
    q.commit_class_a_only(&h1, &[spend]).unwrap();
    q.confirm_block(Height(1), &h1.hash).unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(0));
    assert!(q.scripthash_listunspent(&sh).unwrap().is_empty());
    q.release_index_writebehind(Height(1));

    let stolen = q.take_sh_job_for_apply().expect("enqueued");
    assert!(q.scripthash_listunspent(&sh).unwrap().is_empty());
    assert_eq!(
        q.pin_sh_chain_view().unwrap().map(|v| v.height),
        Some(Height(1))
    );
    q.apply_sh_job(&stolen).unwrap();
    q.finish_sh_job(&stolen);
    assert_eq!(q.sh_indexed_through_height(), Some(1));
    assert!(q.scripthash_listunspent(&sh).unwrap().is_empty());
}

fn spend_apply(tag: u8, prev_txid: [u8; 32], keep_sat: i64) -> TxApply {
    let mut txid = [tag; 32];
    txid[31] = 0x5e;
    TxApply {
        tx: TxRecord {
            txid,
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid,
            parent: rbitcoin_store::InputParent::Unstamped,
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(keep_sat as u64, vec![0x51])],
    }
}

fn check_block_txstat_rows_and_overflow() {
    let (_dir, q) = temp_query("fee-rows");
    let (h0, cb0) = coinbase_block(0, Fk::NULL, None);
    let cb0_txid = cb0.tx.txid;
    let hfk0 = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let (h1, cb1) = coinbase_block(1, hfk0, Some(h0.hash));
    let parent = spend_apply(0x11, cb0_txid, 50_0000_0000 - 10_000);
    let child = spend_apply(0x22, parent.tx.txid, 50_0000_0000 - 60_000);
    q.connect_block(Height(1), &h1, &[cb1, parent, child])
        .unwrap();

    let b1 = q.block_txstat_rows(Height(1)).unwrap().expect("stamped");
    assert_eq!((b1.hash, b1.txstat_bytes), (h1.hash, 3 * 8));
    let rows = b1.rows.expect("every row stamped");
    assert_eq!(
        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
        vec![10_000, 50_000]
    );
    assert!(rows.iter().all(|r| r.1 > 0), "{rows:?}");
    let b0 = q
        .block_txstat_rows(Height(0))
        .unwrap()
        .expect("coinbase only");
    assert_eq!((b0.rows, b0.txstat_bytes), (Some(vec![]), 8));
    assert!(q.block_txstat_rows(Height(2)).unwrap().is_none());

    let (_dir2, q2) = temp_query("txstat-row-ovf");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hfk = q2.connect_block(Height(0), &h0, &[t0]).unwrap();
    let fk = q2.block_tx_fks(Height(0)).unwrap()[0];
    assert!(q2.store().txstat_row(fk).unwrap().is_some());
    let fat = TxStatRow {
        fee_sat: u64::from(u32::MAX),
        base: 4_000_000,
        wit_extra: 4_000_000,
    };
    q2.store()
        .write_txstat_block(hfk, fk.get().unwrap(), &[fat])
        .unwrap();
    assert_eq!(q2.store().txstat_row(fk).unwrap(), Some(fat));
    unstamp_txstat(&q2, fk);
    assert_eq!(q2.store().txstat_row(fk).unwrap(), None);
}

fn check_block_tx_summary_wire_and_replaced_header() {
    let (_dir, q) = temp_query("blk-summary");
    let (h0, cb0) = coinbase_block(0, Fk::NULL, None);
    let cb0_txid = cb0.tx.txid;
    let hfk0 = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let (h1, cb1) = coinbase_block(1, hfk0, Some(h0.hash));
    let mut parent = spend_apply(0x11, cb0_txid, 30_0000_0000);
    parent.inputs[0].witness = vec![vec![0x30; 72], vec![0x02; 33]];
    parent
        .outputs
        .extend([0, 19_9990_0000].map(|v| OutputRecord::unspent(v, vec![0x6a])));
    parent.tx.output_count = 3;
    let child = spend_apply(0x22, parent.tx.txid, 30_0000_0000 - 5_000);
    let applies = [cb1, parent, child];
    q.connect_block(Height(1), &h1, &applies).unwrap();

    let want: Vec<([u8; 32], u64, u64, u64)> = applies
        .iter()
        .zip([0, 10_0000, 5_000])
        .map(|(ta, fee)| {
            let tx = rbitcoin_query::testutil::tx_apply_to_tx(ta);
            let value = tx.output.iter().map(|o| o.value.to_sat()).sum();
            (ta.tx.txid, fee, tx.weight().to_wu(), value)
        })
        .collect();
    let witness_tx = rbitcoin_query::testutil::tx_apply_to_tx(&applies[1]);
    assert!(want[1].2 < 4 * witness_tx.total_size() as u64);
    let rows = |q: &Query| -> Vec<([u8; 32], u64, u64, u64)> {
        q.block_tx_summary(&h1.hash)
            .unwrap()
            .expect("best chain")
            .iter()
            .map(|r| (r.txid, r.fee_sat, r.weight, r.value_sat))
            .collect()
    };
    assert_eq!(rows(&q), want);
    assert!(q.block_tx_summary(&[0xee; 32]).unwrap().is_none());
    for fk in q.block_tx_fks(Height(1)).unwrap() {
        unstamp_txstat(&q, fk);
    }
    assert!(q.stamped_txstat_block(Height(1)).unwrap().is_none());
    assert_eq!(rows(&q), want);
    assert!(q.stamped_txstat_block(Height(1)).unwrap().is_some());
    assert_eq!(rows(&q), want);

    let (_dir2, q2) = temp_query("blk-summary-wire");
    let (h0, cb0) = coinbase_block(0, Fk::NULL, None);
    let hfk0 = q2.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let (ha, cba) = coinbase_block(1, hfk0, Some(h0.hash));
    q2.connect_block(Height(1), &ha, std::slice::from_ref(&cba))
        .unwrap();
    let a_value: u64 = cba.outputs.iter().map(|o| o.value).sum();
    q2.disconnect_tip().unwrap();
    let (mut hb, mut cbb) = coinbase_block(1, hfk0, Some(h0.hash));
    hb.nonce = hb.nonce.wrapping_add(1);
    rehash_header(&mut hb, &h0.hash);
    cbb.tx.txid[30] = 0xbb;
    cbb.outputs[0].value -= 1;
    q2.connect_block(Height(1), &hb, std::slice::from_ref(&cbb))
        .unwrap();
    let a = q2
        .block_tx_summary_from_wire(&ha.hash)
        .unwrap()
        .expect("replaced header");
    assert_eq!(
        a.iter().map(|r| (r.txid, r.value_sat)).collect::<Vec<_>>(),
        vec![(cba.tx.txid, a_value)]
    );
    assert_eq!(q2.block_tx_summary(&ha.hash).unwrap().unwrap(), a);
    let b = q2.block_tx_summary(&hb.hash).unwrap().expect("best chain");
    assert_eq!(
        b.iter().map(|r| (r.txid, r.value_sat)).collect::<Vec<_>>(),
        vec![(cbb.tx.txid, a_value - 1)]
    );
}

#[test]
fn block_txstat_rows_summary_and_overflow_merge() {
    check_block_txstat_rows_and_overflow();
    check_block_tx_summary_wire_and_replaced_header();
}

#[test]
fn milestone_path_prefix_rewind_holes_and_below_base_neighborhood() {
    let (_dir, q) = temp_query("ms-path-ops");
    // Rewind above high/equal/low heights.
    let (h9, h10) = ([0x66u8; 32], [0x33u8; 32]);
    q.note_milestone_header(9, h9);
    q.note_milestone_header(10, h10);
    q.clear_milestone_path_above(10);
    assert_eq!(q.milestone_header_at(10), Some(h10));
    q.clear_milestone_path_above(12);
    assert_eq!(q.milestone_header_at(10), Some(h10));
    q.clear_milestone_path_above(9);
    assert_eq!(
        (q.milestone_header_at(9), q.milestone_header_at(10)),
        (Some(h9), None)
    );
    q.drop_milestone_path_through(9);

    // Queued body off the header path is not an ancestor until noted.
    let (anchor, block) = ([0x11u8; 32], [0x22u8; 32]);
    q.note_milestone_header(100, anchor);
    q.block_queue_enqueue(50, block, 0, &[0u8; 80]).unwrap();
    assert_eq!(q.milestone_header_at(100), Some(anchor));
    assert_eq!(q.milestone_header_at(50), None);
    q.note_milestone_header(50, block);
    assert_eq!(q.milestone_header_at(50), Some(block));
    q.drop_milestone_path_through(100);

    // Dropping through confirmed heights, holes, and noting below base.
    let at_ten = [0x33u8; 32];
    q.note_milestone_header(5, [0x11; 32]);
    q.note_milestone_header(9, [0x22; 32]);
    q.note_milestone_header(10, at_ten);
    q.drop_milestone_path_through(9);
    assert_eq!(
        (
            q.milestone_header_at(5),
            q.milestone_header_at(8),
            q.milestone_header_at(9)
        ),
        (None, None, None)
    );
    assert_eq!(q.milestone_header_at(10), Some(at_ten));
    assert!(q.has_milestone_path());
    q.note_milestone_header(4, [0x44; 32]);
    assert_eq!(q.milestone_header_at(4), Some([0x44; 32]));
    assert_eq!(q.milestone_header_at(5), None);
    assert_eq!(q.milestone_header_at(10), Some(at_ten));
    q.drop_milestone_path_through(4);
    assert_eq!(q.milestone_header_at(4), None);
    assert_eq!(q.milestone_header_at(10), Some(at_ten));
    q.drop_milestone_path_through(10);
    assert!(!q.has_milestone_path());
    assert_eq!(q.milestone_header_at(10), None);
}

#[test]
fn milestone_path_confirmed_fallback_and_load_pack_drop() {
    // Direct prefix compaction: short prefix stays in place, equal prefix compacts.
    let mut p = rbitcoin_query::MilestonePath::default();
    for (h, b) in [(0, 1u8), (1, 2), (2, 3), (3, 4)] {
        p.note(h, [b; 32]);
    }
    p.drop_through(0);
    assert_eq!(p.live_start(), 1, "a short prefix is not copied");
    p.drop_through(1);
    assert_eq!(p.live_start(), 0, "an equal prefix is copied");
    assert_eq!((p.hash_at(0), p.hash_at(1)), (None, None));
    assert_eq!((p.hash_at(2), p.hash_at(3)), (Some([3; 32]), Some([4; 32])));

    // Dropping the last live hash clears the path and falls back to the confirmed
    // header; reopening a dropped prefix leaves skipped heights above it as holes.
    let (_dir1, q1) = temp_query("ms-forget-last");
    let mut hashes = Vec::new();
    connect_range(&q1, Fk::NULL, None, 1, b"ms-forget", &mut hashes);
    q1.note_milestone_header(0, [0x11; 32]);
    q1.note_milestone_header(2, [0x22; 32]);
    q1.drop_milestone_path_through(0);
    assert_eq!(q1.milestone_header_at(2), Some([0x22; 32]));
    q1.clear_milestone_path_above(1);
    assert_eq!(
        q1.milestone_header_at(0),
        Some(hashes[0]),
        "an empty path reads the confirmed header"
    );
    for height in 5..=12 {
        q1.note_milestone_header(height, [height as u8; 32]);
    }
    q1.drop_milestone_path_through(7);
    assert_eq!(q1.milestone_header_at(6), None);
    assert_eq!(q1.milestone_header_at(8), Some([8; 32]));
    q1.note_milestone_header(5, [0x15; 32]);
    assert_eq!(q1.milestone_header_at(5), Some([0x15; 32]));
    assert_eq!(
        (q1.milestone_header_at(6), q1.milestone_header_at(7)),
        (None, None)
    );
    assert_eq!(q1.milestone_header_at(8), Some([8; 32]));

    // `on_load_pack` drops milestone hashes already passed by the store tip.
    let (_dir2, q2) = temp_query("ms-load-pack");
    let (mut h0, _) = coinbase_block(0, Fk::NULL, None);
    rehash_header(&mut h0, &[0u8; 32]);
    let hfk = q2.put_header(&h0).unwrap();
    q2.store()
        .confirmed
        .set(&rbitcoin_store::ClassCWrite::new(), Height(0), hfk)
        .unwrap();
    q2.store().rebuild_height_fence().unwrap();
    assert_eq!(q2.tip_height(), Some(Height(0)));
    q2.note_milestone_header(0, [0x11; 32]);
    q2.note_milestone_header(1, [0x22; 32]);
    q2.on_load_pack().unwrap();
    assert_eq!(q2.milestone_header_at(0), None);
    assert_eq!(q2.milestone_header_at(1), Some([0x22; 32]));
    assert!(q2.has_milestone_path());
}

#[allow(clippy::cognitive_complexity)] // one fixture, many helper arms
#[test]
fn index_mode_helpers_and_batch_helpers() {
    assert_eq!(
        Query::DEFAULT_SEQSIGWIT_RAM_THRESHOLD_BYTES,
        256 * 1024 * 1024
    );
    assert!(IndexMode::Direct.is_direct());
    assert!(!IndexMode::Direct.is_tip());
    assert!(IndexMode::Tip.is_tip());
    assert!(!IndexMode::Direct.enqueues_sh_writebehind(true));
    assert!(IndexMode::Tip.enqueues_sh_writebehind(true));
    assert!(!IndexMode::Tip.enqueues_sh_writebehind(false));

    let mut bp = BatchParents::new();
    assert!(bp.is_empty());
    bp.put_resolved(
        Fk(1),
        TxRecord {
            txid: [1; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        &[(0, OutputRecord::unspent(1, vec![0x51]))],
        &[0],
        Some(true),
    );
    assert!(!bp.is_empty());
    assert!(bp.pin_covered(Fk(1), &[]));
    assert!(bp.pin_covered(Fk(1), &[0]));
    assert!(!bp.pin_covered(Fk::NULL, &[0]));
    assert!(!bp.pin_covered(Fk(99), &[0]));
    assert!(bp.get_parent_outs_needed(Fk(1), &[0]).is_some());
    assert!(bp.get_parent_tx(Fk(1)).is_some());
    assert_eq!(bp.get_parent_coinbase(Fk(1)), Some(true));
    assert!(bp.get_body_range(Fk(1)).is_none());
    assert!(bp.get_spender_abs(Fk(1), 0).is_none());
    assert!(!bp.has_parent_out(Fk::NULL, 0));
    bp.insert_owned(
        Fk::NULL,
        bp.get_parent_tx(Fk(1)).unwrap(),
        vec![],
        vec![],
        None,
        None,
        vec![],
    );
    let rels = batch_parents::sparse_spender_rels(&[10, 20, 30], &[0, 2]);
    assert_eq!(rels, vec![(0, 10), (2, 30)]);
    // Partial covered outs path (not fully pin_covered but all live present).
    let mut bp2 = BatchParents::new();
    bp2.insert_owned(
        Fk(2),
        TxRecord {
            txid: [2; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 2,
        },
        vec![
            (0, OutputRecord::unspent(1, vec![0x51])),
            (1, OutputRecord::unspent(2, vec![0x51])),
        ],
        vec![], // empty checked → pin_covered false
        Some(false),
        Some((100, 50)),
        vec![(0, 1), (1, 10)],
    );
    assert!(!bp2.pin_covered(Fk(2), &[0, 1]));
    let got = bp2.get_parent_outs_needed(Fk(2), &[0, 1]).unwrap();
    assert!(!got.2);
    assert_eq!(got.1.len(), 2);
    bp2.set_spent_range_only(Fk(2), (100, 24));
    assert_eq!(bp2.get_spender_abs(Fk(2), 1), Some(108));
    assert!(bp2.get_parent_outs_needed(Fk(2), &[9]).is_none());
}
fn unstamp_txstat(q: &Query, fk: Fk) {
    q.store()
        .write_txstat_row(
            fk,
            &TxStatRow {
                fee_sat: 0,
                base: 0,
                wit_extra: 0,
            },
        )
        .unwrap();
}

#[test]
fn confirm_txstat_miss_is_corrupt() {
    use bitcoin::block::{Header as BlockHeader, Version as BlockVersion};

    use bitcoin::Block;

    let (_dir, q) = temp_query("txstat-miss-pinned");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let parent_txid = t0.tx.txid;
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let parent_fk = q.block_tx_fks(Height(0)).unwrap()[0];

    let spend = rbitcoin_consensus::testutil::tx_v1(
        vec![rbitcoin_consensus::testutil::tx_in_max(
            bitcoin::Txid::from_byte_array(parent_txid),
            0,
        )],
        vec![rbitcoin_consensus::testutil::op_true_out(1)],
    );
    let txid = spend.compute_txid().to_byte_array();
    let block = std::sync::Arc::new(Block {
        header: BlockHeader {
            version: BlockVersion::ONE,
            prev_blockhash: bitcoin::BlockHash::from_byte_array([0; 32]),
            merkle_root: bitcoin::TxMerkleNode::from_byte_array([0; 32]),
            time: 2,
            bits: bitcoin::CompactTarget::from_consensus(0x207fffff),
            nonce: 0,
        },
        txdata: vec![spend],
    });
    let txrec = TxRecord {
        txid,
        version: 1,
        locktime: 0,
        input_count: 1,
        output_count: 1,
    };
    let pin = CreatePinInner::wire(std::sync::Arc::clone(&block), 0, txrec);
    let child_fk = Fk(parent_fk.get().unwrap() + 1);
    let mut plan = ArchiveWritePlan::empty();
    plan.packed = vec![(
        pin,
        vec![InputRecord {
            prev_txid: parent_txid,
            parent: rbitcoin_store::InputParent::Prevout {
                create_fk: parent_fk,
                vout: 0,
            },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
    )];
    plan.planned_fks = vec![child_fk];
    plan.edges.insert(
        child_fk.get().unwrap(),
        vec![rbitcoin_query::SpendEdge {
            prev_txid: parent_txid,
            vout: 0,
            spend_fk: child_fk,
            create_fk: Fk(999_999),
            vin: 0,
        }],
    );
    plan.body_est = 256;
    let err = q.archive_commit_plan_defer_head_parents(plan).unwrap_err();
    assert!(
        matches!(err, StoreError::Corrupt("invariant: txstat fee length")),
        "empty fee rows are corrupt; commit does not walk prevouts: {err}"
    );
    assert!(q.store().get_tx_meta_and_outputs(parent_fk).is_ok());
}

/// A plan whose fee rows do not line up with its packed txs, and an append
/// of a plan without fee rows, are plan shapes the load stage never emits.
/// The invariant and the append rule stay a unit.
#[test]
fn archive_plan_fee_rows_follow_packed_txs() {
    use bitcoin::block::{Header as BlockHeader, Version as BlockVersion};

    use bitcoin::Block;

    let (_dir, q) = temp_query("txstat-fee-rows");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let parent_txid = t0.tx.txid;
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let parent_fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let spend = rbitcoin_consensus::testutil::tx_v1(
        vec![rbitcoin_consensus::testutil::tx_in_max(
            bitcoin::Txid::from_byte_array(parent_txid),
            0,
        )],
        vec![rbitcoin_consensus::testutil::op_true_out(1)],
    );
    let txid = spend.compute_txid().to_byte_array();
    let block = std::sync::Arc::new(Block {
        header: BlockHeader {
            version: BlockVersion::ONE,
            prev_blockhash: bitcoin::BlockHash::from_byte_array([0; 32]),
            merkle_root: bitcoin::TxMerkleNode::from_byte_array([0; 32]),
            time: 2,
            bits: bitcoin::CompactTarget::from_consensus(0x207fffff),
            nonce: 0,
        },
        txdata: vec![spend],
    });
    let txrec = TxRecord {
        txid,
        version: 1,
        locktime: 0,
        input_count: 1,
        output_count: 1,
    };
    let mut bad = ArchiveWritePlan::empty();
    assert!(bad.is_empty());
    bad.packed = vec![(
        CreatePinInner::wire(std::sync::Arc::clone(&block), 0, txrec),
        vec![InputRecord {
            prev_txid: parent_txid,
            parent: rbitcoin_store::InputParent::Prevout {
                create_fk: parent_fk,
                vout: 0,
            },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
    )];
    let child_fk = Fk(parent_fk.get().unwrap() + 1);
    bad.planned_fks = vec![child_fk];
    bad.edges.insert(
        child_fk.get().unwrap(),
        vec![rbitcoin_query::SpendEdge {
            prev_txid: parent_txid,
            vout: 0,
            spend_fk: child_fk,
            create_fk: parent_fk,
            vin: 0,
        }],
    );
    bad.body_est = 256;
    bad.tx_fees = vec![1, 2];
    let err = q.archive_commit_plan_defer_head_parents(bad).unwrap_err();
    assert!(
        matches!(err, StoreError::Corrupt("invariant: txstat fee length")),
        "{err}"
    );

    let aligned = |fee: u64| {
        let mut plan = ArchiveWritePlan::empty();
        plan.packed = vec![(
            CreatePinInner::records(
                TxRecord {
                    txid: [fee as u8; 32],
                    version: 1,
                    locktime: 0,
                    input_count: 0,
                    output_count: 1,
                },
                vec![OutputRecord::unspent(1, vec![0x51])],
            ),
            Vec::new(),
        )];
        plan.tx_fees = vec![fee];
        plan
    };
    let mut joined = aligned(7);
    joined.append(aligned(9));
    assert_eq!(joined.tx_fees, vec![7, 9]);
    let mut partial = aligned(7);
    let mut bare = aligned(9);
    bare.tx_fees.clear();
    partial.append(bare);
    assert_eq!(partial.tx_fees, vec![7]);
    assert_ne!(partial.tx_fees.len(), partial.packed.len());
}

include!("query_prune_journey.rs");
include!("query_pin_journey.rs");
include!("query_chain_view_journey.rs");
include!("query_resume_journey.rs");
include!("query_sh_caps_journey.rs");

fn check_sh_collect_and_unspendable_views() {
    let (_dir, q) = temp_query("sh-collect-pin");
    let script = vec![0x51, 0xaa, 0xbb];
    let fk = Fk(9_876_543);
    let pin = CreatePinInner::records(
        TxRecord {
            txid: [0xce; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![OutputRecord::unspent(42, script.clone())],
    );
    let mut recs = Vec::new();
    q.collect_scripthash_creates(fk, &mut recs, Some(&pin))
        .expect("pin path");
    assert_eq!(
        (recs.len(), recs[0].create_tx_fk, recs[0].scripthash),
        (1, fk, script_hash(&script))
    );
    let mut recs2 = Vec::new();
    assert!(q.collect_scripthash_creates(fk, &mut recs2, None).is_err());
    assert!(recs2.is_empty());

    let (_dir_c, q_c) = temp_query("sh-collect-outs-only");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    q_c.connect_block(Height(0), &h0, &[t0]).unwrap();
    let fks = q_c.block_tx_fks(Height(0)).unwrap();
    let mut cold = Vec::new();
    q_c.collect_scripthash_creates(fks[0], &mut cold, None)
        .expect("cold collect");
    assert_eq!((cold.len(), cold[0].create_tx_fk), (1, fks[0]));
    q_c.disconnect_tip().unwrap();
    assert_eq!(q_c.tip_height(), None);

    let (_dir_u, q_u) = temp_query("sh-unspendable");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hfk0 = q_u.connect_block(Height(0), &h0, &[t0]).unwrap();
    let op_return = vec![0x6a, 0x01, 0x02];
    let mut commitment = vec![0x6a, 0x24, 0xaa, 0x21, 0xa9, 0xed];
    commitment.extend([0x5a; 32]);
    let reserved = vec![0x50, 0x51];
    let verif = vec![0x65, 0x51];
    let (h1, mut t1) = coinbase_block(1, hfk0, Some(h0.hash));
    t1.outputs = vec![
        OutputRecord::unspent(49_0000_0000, vec![0x51]),
        OutputRecord::unspent(1_0000, op_return.clone()),
        OutputRecord::unspent(0, commitment.clone()),
        OutputRecord::unspent(3_0000, reserved.clone()),
        OutputRecord::unspent(4_0000, verif.clone()),
    ];
    t1.tx.output_count = 5;
    q_u.connect_block(Height(1), &h1, &[t1]).unwrap();
    let view = q_u.pin_sh_chain_view().unwrap().expect("SH view");
    for s in [&op_return, &commitment, &reserved, &verif] {
        let sh = script_hash(s);
        assert!(q_u.scripthash_listunspent(&sh).unwrap().is_empty());
        assert_eq!(q_u.scripthash_balance(&sh).unwrap().confirmed, 0);
        let st = q_u.scripthash_chain_stats(&sh).unwrap();
        assert_eq!(
            (
                st.tx_count,
                st.funded_txo_count,
                st.funded_txo_sum,
                st.spent_txo_count,
                st.spent_txo_sum
            ),
            (0, 0, 0, 0, 0)
        );
        assert!(q_u.scripthash_history(&sh).unwrap().is_empty());
        assert_eq!(q_u.scripthash_create_count(&sh).unwrap(), 0);
        for f in [
            HistoryFilter::open(),
            HistoryFilter::esplora_chain_page(None),
        ] {
            assert!(q_u
                .scripthash_history_summary_filtered_in(&sh, &f, &view)
                .unwrap()
                .rows
                .is_empty());
        }
    }
    let sh51 = script_hash(&[0x51]);
    assert_eq!(q_u.scripthash_listunspent(&sh51).unwrap().len(), 2);
    assert_eq!(
        q_u.scripthash_balance(&sh51).unwrap().confirmed,
        99_0000_0000
    );
}

fn check_sh_views_oversize_and_genesis_coinbase() {
    let (_dir, q) = temp_query("sh-oversize");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hfk0 = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let (oversize, at_limit) = (vec![0x51; 10_001], vec![0x51; 10_000]);
    let (h1, mut t1) = coinbase_block(1, hfk0, Some(h0.hash));
    t1.outputs = vec![
        OutputRecord::unspent(49_0000_0000, vec![0x52]),
        OutputRecord::unspent(2_0000, oversize.clone()),
        OutputRecord::unspent(3_0000, at_limit.clone()),
    ];
    t1.tx.output_count = 3;
    let txid1 = t1.tx.txid;
    q.connect_block(Height(1), &h1, &[t1]).unwrap();
    let view = q.pin_sh_chain_view().unwrap().expect("SH view");
    let summary = |sh: &[u8; 32]| -> Vec<([u8; 32], i64)> {
        q.scripthash_history_summary_filtered_in(sh, &HistoryFilter::open(), &view)
            .unwrap()
            .rows
            .iter()
            .map(|r| (r.txid, r.value))
            .collect()
    };
    let sh_over = script_hash(&oversize);
    let st_over = q.scripthash_chain_stats(&sh_over).unwrap();
    assert_eq!(
        (
            st_over.tx_count,
            st_over.funded_txo_count,
            st_over.funded_txo_sum
        ),
        (1, 0, 0)
    );
    assert_eq!(
        q.scripthash_history(&sh_over)
            .unwrap()
            .iter()
            .map(|r| r.txid)
            .collect::<Vec<_>>(),
        vec![txid1]
    );
    assert_eq!(q.scripthash_create_count(&sh_over).unwrap(), 1);
    assert!(q.scripthash_listunspent(&sh_over).unwrap().is_empty());
    assert_eq!(q.scripthash_balance(&sh_over).unwrap().confirmed, 0);
    assert_eq!(summary(&sh_over), vec![(txid1, 0)]);

    let sh_lim = script_hash(&at_limit);
    let st_lim = q.scripthash_chain_stats(&sh_lim).unwrap();
    assert_eq!(
        (
            st_lim.tx_count,
            st_lim.funded_txo_count,
            st_lim.funded_txo_sum
        ),
        (1, 1, 3_0000)
    );
    assert_eq!(q.scripthash_listunspent(&sh_lim).unwrap().len(), 1);
    assert_eq!(q.scripthash_balance(&sh_lim).unwrap().confirmed, 3_0000);
    assert_eq!(summary(&sh_lim), vec![(txid1, 3_0000)]);

    let (_dir_g, q_g) = temp_query("sh-genesis-coinbase");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let genesis_txid = t0.tx.txid;
    let hash0 = h0.hash;
    q_g.commit_class_a_only(&h0, &[t0]).unwrap();
    let hfk0 = q_g.confirm_block(Height(0), &hash0).unwrap();
    let (h1, t1) = coinbase_block(1, hfk0, Some(hash0));
    let txid1 = t1.tx.txid;
    q_g.commit_class_a_only(&h1, &[t1]).unwrap();
    q_g.confirm_block(Height(1), &h1.hash).unwrap();
    let sh = script_hash(&[0x51]);
    assert!(!q_g.pending_sh_create_fks(&sh).is_empty());
    assert_eq!(q_g.scripthash_history(&sh).unwrap().len(), 2);
    q_g.set_genesis_coinbase_txid(genesis_txid);
    let check_gen = |state: &str| {
        for filter in [
            HistoryFilter::open(),
            HistoryFilter::esplora_chain_page(None),
            HistoryFilter::height_window(0, Some(2)),
        ] {
            let rows: Vec<_> = q_g
                .scripthash_history_filtered(&sh, &filter)
                .unwrap()
                .rows
                .iter()
                .map(|r| (r.txid, r.height))
                .collect();
            assert_eq!(rows, vec![(txid1, 1)], "{state}");
        }
        let utxos = q_g.scripthash_listunspent(&sh).unwrap();
        assert_eq!(
            (utxos.len(), utxos[0].tx_hash, utxos[0].height),
            (1, txid1, 1),
            "{state}"
        );
        assert_eq!(q_g.scripthash_balance(&sh).unwrap().confirmed, 50_0000_0000);
        let st = q_g.scripthash_chain_stats(&sh).unwrap();
        assert_eq!(
            (st.tx_count, st.funded_txo_count, st.funded_txo_sum),
            (1, 1, 50_0000_0000),
            "{state}"
        );
    };
    check_gen("pending");
    q_g.release_index_writebehind(Height(1));
    q_g.apply_sh_pending().unwrap();
    assert_eq!(q_g.sh_indexed_through_height(), Some(1));
    assert!(q_g.pending_sh_create_fks(&sh).is_empty());
    check_gen("durable");
}

#[test]
fn sh_collect_and_views_unspendable_oversize_and_genesis() {
    check_sh_collect_and_unspendable_views();
    check_sh_views_oversize_and_genesis_coinbase();
}

/// A skipped script is read from one create before its posting list: a
/// pending create, or the newest durable one from the last page. The views
/// then stay empty without loading the durable list, however long it is. A
/// script that is indexed loads its list as before.
#[cfg(debug_assertions)]
#[test]
fn sh_views_of_a_skipped_script_load_no_posting_list() {
    let (_dir, q) = temp_query("sh-skipped-no-list");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let mut hash = h0.hash;
    let mut hfk = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let reserved = vec![0x50];
    let indexed = vec![0x51];
    let verif = vec![0x65];
    let mut connect = |h: u32, also: Option<&Vec<u8>>| {
        let (hdr, mut t) = coinbase_block(h, hfk, Some(hash));
        t.outputs = vec![
            OutputRecord::unspent(48_0000_0000, indexed.clone()),
            OutputRecord::unspent(1_0000_0000, reserved.clone()),
        ];
        if let Some(script) = also {
            t.outputs
                .push(OutputRecord::unspent(1_0000_0000, script.clone()));
        }
        t.tx.output_count = t.outputs.len() as u32;
        hash = hdr.hash;
        // A block with a second script stays pending: no `apply_sh_pending`.
        hfk = match also {
            None => q.connect_block(Height(h), &hdr, &[t]).unwrap(),
            Some(_) => {
                q.commit_class_a_only(&hdr, &[t]).unwrap();
                q.confirm_block(Height(h), &hdr.hash).unwrap()
            }
        };
    };
    for h in 1..=4 {
        connect(h, None);
    }
    q.apply_sh_pending().unwrap();
    let skipped = script_hash(&reserved);
    let kept = script_hash(&indexed);
    let reads = |sh: &[u8; 32]| {
        let view = q.pin_sh_chain_view().unwrap().expect("SH view");
        let _ = q.sample_reset_sh_posting_loads();
        let history = q.scripthash_history(sh).unwrap().len();
        let stats = q.scripthash_chain_stats(sh).unwrap().tx_count;
        let page = q
            .scripthash_history_summary_filtered_in(
                sh,
                &HistoryFilter::esplora_chain_page(None),
                &view,
            )
            .unwrap()
            .rows
            .len();
        let utxos = q.scripthash_listunspent(sh).unwrap().len();
        (
            (history, stats, page, utxos),
            q.sample_reset_sh_posting_loads(),
        )
    };
    let (sizes, loads) = reads(&skipped);
    assert_eq!(sizes, (0, 0, 0, 0), "durable: no history");
    assert_eq!(loads, 0, "durable: the skipped script loads no list");
    let (sizes, loads) = reads(&kept);
    // Block 0's coinbase pays it too.
    assert_eq!(sizes.0, 5, "the indexed script keeps its history");
    assert!(loads > 0, "the indexed script loads its list");

    // A create still pending is the one read first; a script with only a
    // pending create has no durable one to read.
    connect(5, Some(&verif));
    assert_eq!(q.pending_sh_create_fks(&script_hash(&verif)).len(), 1);
    assert_eq!(q.pending_sh_create_fks(&skipped).len(), 1);
    for (script, beat) in [(&reserved, "durable and pending"), (&verif, "pending only")] {
        let (sizes, loads) = reads(&script_hash(script));
        assert_eq!(sizes, (0, 0, 0, 0), "{beat}: no history");
        assert_eq!(loads, 0, "{beat}: the skipped script loads no list");
    }

    // One read of a create says which kind the script is, for every step of
    // the request.
    q.set_max_sh_creates(100);
    let _ = q.sample_reset_sh_script_probes();
    assert_eq!(reads(&kept).0 .0, 6);
    assert_eq!(q.sample_reset_sh_script_probes(), 1);

    // Block 5's coinbase has 3 outputs. Past the outputs bound (2 at a cap
    // of 1) it is not decoded, for a
    // skipped script either, also on a thread that has just judged it: the
    // read is refused.
    assert_eq!(reads(&script_hash(&verif)).0, (0, 0, 0, 0));
    q.set_max_sh_creates(1);
    let refused = q.scripthash_history(&script_hash(&verif)).map(|h| h.len());
    assert!(
        matches!(
            refused,
            Err(StoreError::ShTxOutputsCap { outputs: 3, cap: 1 })
        ),
        "{refused:?}"
    );
}

fn apply_sh_pending_in_posting_gap(q: &Query) -> Result<(), rbitcoin_query::QueryError> {
    q.apply_sh_pending()?;
    Ok(())
}

fn torn_posting_read(q: &Query) -> Result<(), rbitcoin_query::QueryError> {
    q.sh.publish_seq
        .fetch_add(2, std::sync::atomic::Ordering::Release);
    Err(StoreError::Corrupt(
        "invariant: scripthash slab used != decoded fk count",
    ))
}

fn sh_two_blocks(
    label: &str,
) -> (
    rbitcoin_query::testutil::TempDir,
    Query,
    [u8; 32],
    [u8; 32],
    [u8; 32],
) {
    let (dir, q) = temp_query(label);
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let txid0 = t0.tx.txid;
    let hash0 = h0.hash;
    q.commit_class_a_only(&h0, &[t0]).unwrap();
    let hfk0 = q.confirm_block(Height(0), &hash0).unwrap();
    q.release_index_writebehind(Height(0));
    q.apply_sh_pending().unwrap();
    let (h1, t1) = coinbase_block(1, hfk0, Some(hash0));
    let txid1 = t1.tx.txid;
    q.commit_class_a_only(&h1, &[t1]).unwrap();
    q.confirm_block(Height(1), &h1.hash).unwrap();
    let sh = script_hash(&[0x51]);
    (dir, q, sh, txid0, txid1)
}

fn check_sh_posting_gap_and_torn_read() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    // 1. Durable-before-pending commit gap: apply_sh_pending bumps publish_seq,
    //    so read_stable_sh_publish retries and returns the consistent snapshot.
    {
        let (_dir, q, sh, txid0, txid1) = sh_two_blocks("sh-posting-gap");
        assert_eq!(q.store.scripthash.create_fks(&sh).unwrap().len(), 1);
        assert_eq!(q.pending_sh_create_fks(&sh).len(), 1);
        let attempts = AtomicUsize::new(0);
        let (durable, pending) = q
            .read_stable_sh_publish(|query| {
                let n = attempts.fetch_add(1, Ordering::Relaxed);
                let pending = query.pending_sh_create_fks(&sh);
                let durable = query.store.scripthash.create_fks(&sh)?;
                if n == 0 {
                    apply_sh_pending_in_posting_gap(query)?;
                }
                Ok((durable, pending))
            })
            .expect("retries across publish_seq bump");
        assert!(attempts.load(Ordering::Relaxed) >= 2);
        assert_eq!(durable.len(), 2);
        assert!(pending.is_empty());
        let mut want = vec![txid0, txid1];
        want.sort();
        let mut got: Vec<[u8; 32]> = q
            .scripthash_history(&sh)
            .unwrap()
            .into_iter()
            .map(|r| r.txid)
            .collect();
        got.sort();
        assert_eq!(got, want);
    }

    // 2. Torn read accompanied by publish_seq bump retries and succeeds.
    {
        let (_dir, q) = temp_query("sh-torn-posting");
        let (h0, t0) = coinbase_block(0, Fk::NULL, None);
        let txid0 = t0.tx.txid;
        q.commit_class_a_only(&h0, &[t0]).unwrap();
        q.confirm_block(Height(0), &h0.hash).unwrap();
        q.release_index_writebehind(Height(0));
        q.apply_sh_pending().unwrap();
        let sh = script_hash(&[0x51]);
        let attempts = AtomicUsize::new(0);
        let rows = q
            .read_stable_sh_publish(|query| {
                if attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                    torn_posting_read(query)?;
                }
                query.store.scripthash.create_fks(&sh)
            })
            .expect("retries once sequence moves");
        assert_eq!(attempts.load(Ordering::Relaxed), 2);
        assert_eq!(rows.len(), 1);
        assert_eq!(q.scripthash_history(&sh).unwrap()[0].txid, txid0);
    }

    // 3. Error with unchanged publish_seq propagates immediately without retry.
    {
        let (_dir, q) = temp_query("sh-stable-err");
        let attempts = AtomicUsize::new(0);
        let err = q
            .read_stable_sh_publish::<()>(|_| {
                attempts.fetch_add(1, Ordering::Relaxed);
                Err(StoreError::Corrupt("unchanged seq error"))
            })
            .unwrap_err();
        assert!(matches!(err, StoreError::Corrupt("unchanged seq error")));
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
    }

    // 4. Odd publish_seq waits until a concurrent writer finishes (even seq).
    {
        let (_dir, q) = temp_query("sh-odd-seq");
        let q = std::sync::Arc::new(q);
        q.sh.publish_seq.store(1, Ordering::Release);
        let writer_q = std::sync::Arc::clone(&q);
        let writer = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(20));
            writer_q.sh.publish_seq.store(2, Ordering::Release);
        });
        let seen = q
            .read_stable_sh_publish(|query| Ok(query.sh.publish_seq.load(Ordering::Acquire)))
            .unwrap();
        writer.join().unwrap();
        assert_eq!(seen, 2);
    }
}

fn check_sh_torn_slab_and_hwm_fail() {
    let (_dir, q) = temp_query("sh-torn-slab-marks-rebuild");
    let mut prev = Fk::NULL;
    let mut parent = None;
    for h in 0..8u32 {
        let (hdr, tx) = coinbase_block(h, prev, parent);
        q.commit_class_a_only(&hdr, &[tx]).unwrap();
        prev = q.confirm_block(Height(h), &hdr.hash).unwrap();
        parent = Some(hdr.hash);
    }
    q.apply_sh_pending().unwrap();
    assert!(!q.sh_force_rebuild());
    q.store
        .scripthash
        .ovf_file()
        .set_logical_len(rbitcoin_store::file::FILE_HEADER_LEN as u64)
        .unwrap();
    let (hdr, tx) = coinbase_block(8, prev, parent);
    q.commit_class_a_only(&hdr, &[tx]).unwrap();
    q.confirm_block(Height(8), &hdr.hash).unwrap();
    q.apply_sh_pending().expect("torn slab degrades");
    assert!(q.sh_degraded() && q.sh_degraded_marker_present());

    let (_dir2, q2, sh, _, _) = sh_two_blocks("sh-hwm-fail");
    assert_eq!(q2.pending_sh_create_fks(&sh).len(), 1);
    let hwm_tmp = rbitcoin_store::file::tmp_sidecar_path(
        &q2.store().path().join(rbitcoin_store::INCLUDE_HWM_NAME),
    );
    std::fs::create_dir(&hwm_tmp).unwrap();
    q2.apply_sh_pending()
        .expect("failed include_hwm advance degrades");
    assert!(q2.sh_degraded() && q2.pending_sh_create_fks(&sh).is_empty());
}

#[test]
fn sh_posting_gap_torn_read_slab_and_hwm_fail() {
    check_sh_posting_gap_and_torn_read();
    check_sh_torn_slab_and_hwm_fail();
}

fn valid_coinbase_paying(
    h: u32,
    prev: Fk,
    parent_hash: Option<[u8; 32]>,
    tag: u8,
    scripts: &[&[u8]],
) -> (HeaderRecord, TxApply) {
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&h.to_le_bytes());
    txid[4] = tag;
    txid[31] = 0xcb;
    let mut header = HeaderRecord {
        prev_fk: prev,
        version: 1,
        timestamp: h + 1,
        bits: 0x207fffff,
        nonce: h.wrapping_mul(17).wrapping_add(u32::from(tag)),
        merkle_root: txid,
        hash: [0u8; 32],
        size: 0,
        weight: 0,
    };
    rehash_header(&mut header, &parent_hash.unwrap_or([0u8; 32]));
    assert!(
        !scripts.is_empty(),
        "valid_coinbase_paying requires at least one output script"
    );
    let mut ta = rbitcoin_query::testutil::fixture_coinbase_tx(
        txid,
        1,
        vec![h as u8, tag],
        50_0000_0000,
        scripts[0].to_vec(),
    );
    if scripts.len() > 1 {
        ta.outputs = scripts
            .iter()
            .map(|s| OutputRecord::unspent(50_0000_0000, s.to_vec()))
            .collect();
        ta.tx.output_count = ta.outputs.len() as u32;
    }
    (header, ta)
}

fn reopen_after_shutdown(dir: &std::path::Path, q: Query) -> Query {
    q.flush_for_shutdown().unwrap();
    drop(q);
    Query::open_or_create_tiny(dir).unwrap()
}

fn commit_confirm(q: &Query, height: u32, h: &HeaderRecord, t: TxApply, apply: bool) -> Fk {
    q.commit_class_a_only(h, &[t]).unwrap();
    let hfk = q.confirm_block(Height(height), &h.hash).unwrap();
    if apply {
        q.apply_sh_pending().unwrap();
    }
    hfk
}

struct ShReorgFixture {
    dir: rbitcoin_query::testutil::TempDir,
    q: Query,
    h_a: HeaderRecord,
    hfk_a: Fk,
    fk_a: Fk,
    fk_b: Fk,
    txid_0: [u8; 32],
    txid_a: [u8; 32],
    sh_shared: [u8; 32],
    sh_a: [u8; 32],
    sh_b: [u8; 32],
}

fn setup_sh_reorg_a_b_disconnected(label: &str, disconnect_b: bool) -> ShReorgFixture {
    let (dir, q) = temp_query(label);
    let shared_spk = [0x51u8, 0x00];
    let spk_a = [0x51u8, 0xaa];
    let spk_b = [0x51u8, 0xbb];
    let sh_shared = script_hash(&shared_spk);
    let sh_a = script_hash(&spk_a);
    let sh_b = script_hash(&spk_b);

    let (h0, t0) = valid_coinbase_paying(0, Fk::NULL, None, 0, &[&shared_spk]);
    let txid_0 = t0.tx.txid;
    let hfk0 = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    q.finalize_sh_runs().unwrap();
    q.enter_tip_index_mode();

    let (h_a, t_a) = valid_coinbase_paying(1, hfk0, Some(h0.hash), 1, &[&spk_a, &shared_spk]);
    let txid_a = t_a.tx.txid;
    let hfk_a = commit_confirm(&q, 1, &h_a, t_a, true);
    let fk_a = q.block_tx_fks(Height(1)).unwrap()[0];

    q.disconnect_tip().unwrap();
    let (h_b, t_b) = valid_coinbase_paying(1, hfk0, Some(h0.hash), 2, &[&spk_b, &shared_spk]);
    commit_confirm(&q, 1, &h_b, t_b, true);
    let fk_b = q.block_tx_fks(Height(1)).unwrap()[0];
    assert!(fk_b.0 > fk_a.0);
    assert!(q.store().scripthash.include_hwm() >= fk_b.0);

    if disconnect_b {
        q.disconnect_tip().unwrap();
    }
    ShReorgFixture {
        dir,
        q,
        h_a,
        hfk_a,
        fk_a,
        fk_b,
        txid_0,
        txid_a,
        sh_shared,
        sh_a,
        sh_b,
    }
}

fn assert_sh_single_tx(q: &Query, sh: &[u8; 32], txid: [u8; 32]) {
    let hist = q.scripthash_history(sh).unwrap();
    assert_eq!(hist.len(), 1);
    assert_eq!(hist[0].txid, txid);
    assert_eq!(q.scripthash_listunspent(sh).unwrap().len(), 1);
}

fn assert_sh_aba_graceful_shutdown() {
    use std::sync::{atomic::AtomicBool, Arc};

    let f = setup_sh_reorg_a_b_disconnected("sh-aba-graceful", true);
    f.q.confirm_block(Height(1), &f.h_a.hash).unwrap();
    assert_eq!(f.q.block_tx_fks(Height(1)).unwrap()[0], f.fk_a);
    assert!(!f.q.pending_sh_create_fks(&f.sh_a).is_empty());

    let q = Arc::new(f.q);
    let stop = Arc::new(AtomicBool::new(true));
    spawn_sh_writebehind(Arc::clone(&q), stop, || {})
        .join()
        .unwrap();
    q.flush_for_shutdown().unwrap();
    assert!(!rbitcoin_store::scripthash::sh_dirty_marked(f.dir.path()));
    drop(q);

    let q = Query::open_or_create_tiny(f.dir.path()).unwrap();
    assert_eq!(q.sh_dirty_refusal(true), None);
    assert_eq!(q.sh_indexed_through_height(), Some(0));
    assert!(!q.sh_is_tip_ready());
    assert_sh_single_tx(&q, &f.sh_a, f.txid_a);
    assert!(q.scripthash_history(&f.sh_b).unwrap().is_empty());
    assert_eq!(q.scripthash_history(&f.sh_shared).unwrap().len(), 2);

    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(1));
    assert!(q.sh_is_tip_ready());
    assert_sh_single_tx(&q, &f.sh_a, f.txid_a);

    let q = reopen_after_shutdown(f.dir.path(), q);
    assert_eq!(q.sh_indexed_through_height(), Some(1));
    assert!(q.sh_is_tip_ready());
    assert!(q.sh.pending.lock().unwrap().is_empty());
    assert_sh_single_tx(&q, &f.sh_a, f.txid_a);
    assert_eq!(q.scripthash_history(&f.sh_shared).unwrap().len(), 2);
}

fn assert_sh_aba_crash_and_extension() {
    let f = setup_sh_reorg_a_b_disconnected("sh-aba-crash", true);
    let sh_c = script_hash(&[0x51, 0xcc]);
    let sh_d = script_hash(&[0x51, 0xdd]);

    f.q.flush_for_shutdown().unwrap();
    assert!(!rbitcoin_store::scripthash::sh_dirty_marked(f.dir.path()));
    drop(f.q);

    let q = Query::open_or_create_tiny(f.dir.path()).unwrap();
    assert_eq!(q.sh_dirty_refusal(true), None);
    q.confirm_block(Height(1), &f.h_a.hash).unwrap();
    let (h_c, t_c) = valid_coinbase_paying(
        2,
        f.hfk_a,
        Some(f.h_a.hash),
        3,
        &[&[0x51, 0xcc], &[0x51, 0x00]],
    );
    let txid_c = t_c.tx.txid;
    let hfk_c = commit_confirm(&q, 2, &h_c, t_c, false);
    q.store().flush_class_c_tip().unwrap();
    assert!(!rbitcoin_store::scripthash::sh_dirty_marked(f.dir.path()));
    drop(q);

    let q = Query::open_or_create_tiny(f.dir.path()).unwrap();
    assert_eq!(q.sh_dirty_refusal(true), None);
    assert_eq!(q.sh_indexed_through_height(), Some(0));
    assert_sh_single_tx(&q, &f.sh_a, f.txid_a);
    assert_sh_single_tx(&q, &sh_c, txid_c);
    assert!(q.scripthash_history(&f.sh_b).unwrap().is_empty());

    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(2));
    assert!(q.sh_is_tip_ready());
    let hwm_at_c = q.store().scripthash.include_hwm();

    let (h_d, t_d) = valid_coinbase_paying(3, hfk_c, Some(h_c.hash), 4, &[&[0x51, 0xdd]]);
    let txid_d = t_d.tx.txid;
    let hfk_d = commit_confirm(&q, 3, &h_d, t_d, false);
    let (h_e, t_e) = valid_coinbase_paying(4, hfk_d, Some(h_d.hash), 5, &[&[0x51, 0xee]]);
    commit_confirm(&q, 4, &h_e, t_e, false);
    q.disconnect_tip().unwrap();
    assert_eq!(q.store().scripthash.include_hwm(), hwm_at_c);

    let q = reopen_after_shutdown(f.dir.path(), q);
    assert!(q.store().scripthash.has_durable_index());
    assert_eq!(q.sh_indexed_through_height(), Some(2));
    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(3));
    assert!(q.sh_is_tip_ready());
    assert_sh_single_tx(&q, &f.sh_a, f.txid_a);
    assert_sh_single_tx(&q, &sh_c, txid_c);
    assert_sh_single_tx(&q, &sh_d, txid_d);
    assert_eq!(q.scripthash_history(&f.sh_shared).unwrap().len(), 3);
}

fn assert_sh_reconnect_below_orphan() {
    let f = setup_sh_reorg_a_b_disconnected("sh-orphan-tail", true);
    f.q.confirm_block(Height(1), &f.h_a.hash).unwrap();
    f.q.set_sh_force_rebuild(true);
    f.q.finalize_sh_runs().unwrap();
    f.q.set_sh_force_rebuild(false);
    f.q.enter_tip_index_mode();

    f.q.disconnect_tip().unwrap();
    let raw_shared = f.q.store().scripthash.create_fks(&f.sh_shared).unwrap();
    assert!(
        raw_shared.contains(&f.fk_b) && !raw_shared.contains(&f.fk_a),
        "durable posting list must keep orphan B above unlinked A: {raw_shared:?}"
    );
    let hfk_0 = f.q.tip_header_fk().unwrap().unwrap();
    let hash_0 = f.q.header_at_height(Height(0)).unwrap().unwrap().1.hash;
    let (h_c, t_c) = valid_coinbase_paying(1, hfk_0, Some(hash_0), 3, &[&[0x51, 0xcc]]);
    commit_confirm(&f.q, 1, &h_c, t_c, true);

    f.q.disconnect_tip().unwrap();
    f.q.confirm_block(Height(1), &f.h_a.hash).unwrap();
    f.q.apply_sh_pending().unwrap();

    let q = reopen_after_shutdown(f.dir.path(), f.q);
    assert!(q.sh_is_tip_ready());
    assert_sh_single_tx(&q, &f.sh_a, f.txid_a);
    let shared_txids: Vec<[u8; 32]> = q
        .scripthash_history(&f.sh_shared)
        .unwrap()
        .into_iter()
        .map(|item| item.txid)
        .collect();
    assert_eq!(
        shared_txids,
        vec![f.txid_0, f.txid_a],
        "reconnected A below materialized orphan B must remain on shared script"
    );
}

/// A -> B -> A reorg recovery journey: graceful shutdown before write-behind,
/// crash before apply with descendant C and extension/disconnect, and
/// reconnecting lower-FK A below a materialized orphan B on a shared script.
#[test]
fn sh_reorg_a_b_a_recovery_journey() {
    assert_sh_aba_graceful_shutdown();
    assert_sh_aba_crash_and_extension();
    assert_sh_reconnect_below_orphan();
}

/// If clamping the SH inclusion watermark fails on disconnect — whether on a
/// write failure after `SEAL` already clamped, or on an unreadable `include_hwm`
/// or `SEAL` — the disconnect still commits, `scripthash.dirty` stays held
/// across shutdown, SH marks itself degraded, and a subsequent startup rebuild
/// restores queries.
#[test]
fn sh_disconnect_watermark_clamp_error_holds_dirty_and_degrades() {
    let (dir, mut q) = temp_query("sh-clamp-err");
    let spk_0 = [0x51u8, 0x00];
    let sh_0 = script_hash(&spk_0);
    let (h0, t0) = valid_coinbase_paying(0, Fk::NULL, None, 0, &[&spk_0]);
    let txid_0 = t0.tx.txid;
    let hfk0 = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let fk_0 = q.block_tx_fks(Height(0)).unwrap()[0];
    q.finalize_sh_runs().unwrap();
    q.enter_tip_index_mode();

    let hwm_path = dir.path().join(rbitcoin_store::INCLUDE_HWM_NAME);
    let hwm_tmp = dir.path().join("scripthash.include_hwm.tmp");
    let seal_path = rbitcoin_query::sh_builder::seal_path(&dir.path().join("scripthash.runs"));

    let cases: &[(u8, u8, bool, &std::path::Path, bool, &str)] = &[
        (
            1,
            0xa1,
            false,
            &hwm_tmp,
            true,
            "include_hwm clamp write failure",
        ),
        (
            2,
            0xa2,
            true,
            &hwm_path,
            false,
            "include_hwm clamp read error",
        ),
        (3, 0xa3, true, &seal_path, false, "SEAL clamp read error"),
    ];
    for &(tag, spk_byte, remove_first, path, check_seal, label) in cases {
        let (h1, t1) = valid_coinbase_paying(1, hfk0, Some(h0.hash), tag, &[&[0x51, spk_byte]]);
        commit_confirm(&q, 1, &h1, t1, true);
        if remove_first {
            std::fs::remove_file(path).unwrap();
        }
        std::fs::create_dir(path).unwrap();
        q.disconnect_tip()
            .unwrap_or_else(|e| panic!("{label} must not fail chain disconnect: {e}"));
        assert_eq!(q.tip_height(), Some(Height(0)));
        if check_seal {
            assert_eq!(q.sh_run.sealed_max_create_fk(), fk_0.0);
        }
        assert!(q.sh_degraded(), "{label} must degrade SH");
        std::fs::remove_dir(path).unwrap();
        q = reopen_and_rebuild_after_clamp_error(dir.path(), q, &sh_0, txid_0);
    }
}

fn reopen_and_rebuild_after_clamp_error(
    dir: &std::path::Path,
    q: Query,
    sh_0: &[u8; 32],
    txid_0: [u8; 32],
) -> Query {
    q.flush_for_shutdown().unwrap();
    assert!(
        rbitcoin_store::scripthash::sh_dirty_marked(dir),
        "held dirty mark must survive clean shutdown until rebuild"
    );
    drop(q);
    let q = Query::open_or_create_tiny(dir).unwrap();
    assert!(q.startup_sh_rebuild(true).unwrap());
    q.finalize_sh_runs().unwrap();
    q.enter_tip_index_mode();
    assert!(q.sh_is_tip_ready());
    assert!(!rbitcoin_store::scripthash::sh_dirty_marked(dir));
    assert_sh_single_tx(&q, sh_0, txid_0);
    q
}

/// Open-time clamping repairs stale watermarks above the confirmed fence (crash
/// before/between clamp writes or pre-fix binary), multi-block fork switches
/// `[A1, A2] -> [B1, B2] -> [A1, C]` recover archived heights, and disconnecting
/// genesis (`cap == 0`) zeroes both watermarks so finalize rebuilds cleanly.
#[test]
fn sh_open_clamps_stale_watermark_and_recovers_multiblock_and_genesis() {
    let f = setup_sh_reorg_a_b_disconnected("sh-open-clamp", true);
    let fk_0 = f.q.block_tx_fks(Height(0)).unwrap()[0];
    let stale = f.q.store().txs.count();
    assert!(stale > fk_0.0);

    // Plant stale watermarks above the fence, flush clean, and reopen.
    f.q.store().scripthash.note_include_hwm(stale).unwrap();
    f.q.sh_run.publish_seal_watermark(stale).unwrap();
    let q = reopen_after_shutdown(f.dir.path(), f.q);
    assert_eq!(q.store().scripthash.include_hwm(), fk_0.0);
    assert_eq!(q.sh_run.sealed_max_create_fk(), fk_0.0);

    // Reconnect A1 + new A2, then switch to [B1, B2] and back to [A1, C] with
    // a clean stop before write-behind applies [A1, C].
    let sh_c = script_hash(&[0x51, 0xc2]);
    q.confirm_block(Height(1), &f.h_a.hash).unwrap();
    let (h_a2, t_a2) = valid_coinbase_paying(2, f.hfk_a, Some(f.h_a.hash), 10, &[&[0x51, 0xa2]]);
    commit_confirm(&q, 2, &h_a2, t_a2, true);

    q.disconnect_tip().unwrap();
    q.disconnect_tip().unwrap();
    let hfk_0 = q.tip_header_fk().unwrap().unwrap();
    let hash_0 = q.header_at_height(Height(0)).unwrap().unwrap().1.hash;
    let (h_b1, t_b1) = valid_coinbase_paying(1, hfk_0, Some(hash_0), 11, &[&[0x51, 0xb1]]);
    let hfk_b1 = commit_confirm(&q, 1, &h_b1, t_b1, false);
    let (h_b2, t_b2) = valid_coinbase_paying(2, hfk_b1, Some(h_b1.hash), 12, &[&[0x51, 0xb2]]);
    commit_confirm(&q, 2, &h_b2, t_b2, true);

    q.disconnect_tip().unwrap();
    q.disconnect_tip().unwrap();
    q.confirm_block(Height(1), &f.h_a.hash).unwrap();
    let (h_c, t_c) = valid_coinbase_paying(2, f.hfk_a, Some(f.h_a.hash), 13, &[&[0x51, 0xc2]]);
    let txid_c = t_c.tx.txid;
    commit_confirm(&q, 2, &h_c, t_c, false);

    let q = reopen_after_shutdown(f.dir.path(), q);
    assert_eq!(q.sh_indexed_through_height(), Some(0));
    assert_sh_single_tx(&q, &f.sh_a, f.txid_a);
    assert_sh_single_tx(&q, &sh_c, txid_c);
    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(2));
    assert!(q.sh_is_tip_ready());

    // Disconnecting all the way through genesis (`cap == 0`) zeroes both SEAL
    // and include_hwm so reopen + finalize wipes and rebuilds cleanly.
    q.disconnect_tip().unwrap();
    q.disconnect_tip().unwrap();
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), None);
    assert_eq!(q.store().scripthash.include_hwm(), 0);
    assert_eq!(q.sh_run.sealed_max_create_fk(), 0);
    q.confirm_block(Height(0), &hash_0).unwrap();

    let q = reopen_after_shutdown(f.dir.path(), q);
    assert!(!q.sh_is_tip_ready());
    q.finalize_sh_runs().unwrap();
    assert!(q.sh_is_tip_ready());
    assert_eq!(q.scripthash_history(&f.sh_shared).unwrap().len(), 1);

    // If SEAL sits past `txs.count()` while `include_hwm` stays within Class A,
    // open must not trust the head and discard must wipe it for recollect.
    let past_archive = q.store().txs.count() + 50;
    q.sh_run.publish_seal_watermark(past_archive).unwrap();

    let q = reopen_after_shutdown(f.dir.path(), q);
    assert!(!q.sh_is_tip_ready());
    q.discard_unproven_scripthash_head().unwrap();
    assert!(!q.store().scripthash.has_durable_index());
    q.finalize_sh_runs().unwrap();
    assert!(q.sh_is_tip_ready());
    assert!(q.sh_run.sealed_max_create_fk() <= q.store().txs.count());
    assert_eq!(q.scripthash_history(&f.sh_shared).unwrap().len(), 1);
}

/// Disconnecting a confirmed tip while `--sh-index` is off with a durable SH
/// head on disk must mark the head for rebuild so re-enabling `--sh-index`
/// rebuilds from Class A instead of trusting stale postings and watermarks.
#[test]
fn sh_index_off_disconnect_marks_rebuild_on_reenable() {
    let f = setup_sh_reorg_a_b_disconnected("sh-off-disconnect", false);
    let hash_b = f.q.header_at_height(Height(1)).unwrap().unwrap().1.hash;

    // Restart with `--sh-index` OFF. First block `scripthash.degraded.tmp` so
    // the marker write fails: disconnect still commits, falls back to holding
    // `scripthash.dirty`, and a later disconnect retries persisting the marker.
    let q = reopen_after_shutdown(f.dir.path(), f.q);
    q.enter_direct_index_mode_sh(false).unwrap();
    let deg_tmp = f.dir.path().join("scripthash.degraded.tmp");
    std::fs::create_dir(&deg_tmp).unwrap();
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(0)));
    assert!(!q.sh_degraded_marker_present());
    assert!(
        rbitcoin_store::scripthash::sh_dirty_marked(f.dir.path()),
        "failed degraded-marker write must fall back to holding scripthash.dirty"
    );
    std::fs::remove_dir(&deg_tmp).unwrap();
    q.confirm_block(Height(1), &hash_b).unwrap();
    q.disconnect_tip().unwrap();
    assert!(
        q.sh_degraded_marker_present(),
        "subsequent disconnect with shindex off must retry persisting degraded marker"
    );
    q.confirm_block(Height(1), &f.h_a.hash).unwrap();
    assert!(!q.sh_is_tip_ready());

    // A chain-only restart keeping `--sh-index` OFF leaves SH files untouched.
    let q = reopen_after_shutdown(f.dir.path(), q);
    assert!(q.store().scripthash.has_durable_index());
    assert!(q.sh_degraded_marker_present());
    assert!(!q.startup_sh_rebuild(false).unwrap());
    assert!(q.store().scripthash.has_durable_index());
    drop(q);

    // Re-enable `--sh-index`: startup wipes the stale head and finalize rebuilds.
    let q = Query::open_or_create_tiny(f.dir.path()).unwrap();
    assert!(!q.sh_is_tip_ready());
    assert_eq!(q.sh_dirty_refusal(true), None);
    assert!(q.startup_sh_rebuild(true).unwrap());
    q.finalize_sh_runs().unwrap();
    assert!(!q.sh_degraded_marker_present());
    assert!(q.sh_is_tip_ready());
    assert_sh_single_tx(&q, &f.sh_a, f.txid_a);
    assert!(q.scripthash_history(&f.sh_b).unwrap().is_empty());
    assert_eq!(q.scripthash_history(&f.sh_shared).unwrap().len(), 2);
}

/// A concurrent disconnect during Class A tail backfill must not have its
/// clamped watermark overwritten by backfill, and a block confirmed right as
/// finalize finishes must not be marked indexed past the durable floor.
#[cfg(debug_assertions)]
#[test]
fn sh_backfill_does_not_undo_disconnect_clamp_or_skip_new_confirm() {
    let (_dir, q) = temp_query("sh-backfill-race-f33");
    let spk_0 = [0x51u8, 0x00];
    let spk_1 = [0x51u8, 0x11];
    let spk_2 = [0x51u8, 0x22];
    let sh_2 = script_hash(&spk_2);
    let (h0, t0) = valid_coinbase_paying(0, Fk::NULL, None, 0, &[&spk_0]);
    let hfk0 = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    q.finalize_sh_runs().unwrap();
    let fk_0 = q.block_tx_fks(Height(0)).unwrap()[0];

    q.enter_direct_index_mode().unwrap();
    let (h1, t1) = valid_coinbase_paying(1, hfk0, Some(h0.hash), 1, &[&spk_1]);
    q.connect_block(Height(1), &h1, &[t1]).unwrap();
    let sample = q.sample_sh_backfill_tail().unwrap();
    q.disconnect_tip().unwrap();
    assert!(matches!(
        q.apply_sh_backfill_sample(sample).unwrap(),
        rbitcoin_query::catchup::ShBackfillStep::Done(0)
    ));
    assert_eq!(
        q.store().scripthash.include_hwm(),
        fk_0.0,
        "backfill must not raise include_hwm over a concurrent disconnect"
    );
    assert_eq!(q.sh_run.sealed_max_create_fk(), fk_0.0);

    q.confirm_block(Height(1), &h1.hash).unwrap();
    let (h2, t2) = valid_coinbase_paying(
        2,
        q.tip_header_fk().unwrap().unwrap(),
        Some(h1.hash),
        2,
        &[&spk_2],
    );
    let txid_2 = t2.tx.txid;
    let mut late = Some((h2, t2));
    q.finalize_sh_runs_observed(None, |q| {
        if let Some((h2, t2)) = late.take() {
            q.enter_tip_index_mode();
            commit_confirm(q, 2, &h2, t2, false);
        }
    })
    .unwrap();
    assert!(late.is_none(), "finalize ready observer did not fire");

    assert_eq!(
        q.sh_indexed_through_height(),
        Some(1),
        "finalize must not mark an unindexed height confirmed after sh_covers_tip"
    );
    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(2));
    assert!(q.sh_is_tip_ready());
    assert_sh_single_tx(&q, &sh_2, txid_2);
}

/// Out-of-order Class A archiving (as in parallel IBD, where a child block
/// receives a lower `create_fk` than its parent) must still recover across SH
/// disconnect, open-time requeue, and write-behind watermark publication.
#[test]
fn sh_disconnect_and_recovery_handle_out_of_order_archived_blocks() {
    let (dir, q) = temp_query("sh-ooo-archive");
    let spk_0 = [0x51u8, 0x00];
    let spk_p = [0x51u8, 0x10];
    let spk_a = [0x51u8, 0x20];
    let sh_0 = script_hash(&spk_0);
    let sh_p = script_hash(&spk_p);
    let sh_a = script_hash(&spk_a);

    let (h0, t0) = valid_coinbase_paying(0, Fk::NULL, None, 0, &[&spk_0]);
    let hfk0 = q.connect_block(Height(0), &h0, &[t0]).unwrap();

    // Archive height 2 (A) before height 1 (P) so fk_a < fk_p.
    let (h_p, t_p) = valid_coinbase_paying(1, hfk0, Some(h0.hash), 1, &[&spk_p, &spk_0]);
    let txid_p = t_p.tx.txid;
    let hfk_p = q.ensure_header(&h_p).unwrap();
    let (h_a, t_a) = valid_coinbase_paying(2, hfk_p, Some(h_p.hash), 2, &[&spk_a, &spk_0]);
    let txid_a = t_a.tx.txid;
    q.commit_class_a_only(&h_a, &[t_a]).unwrap();
    q.commit_class_a_only(&h_p, &[t_p]).unwrap();
    q.confirm_block(Height(1), &h_p.hash).unwrap();
    // Live confirm rejects a child whose create fk is not above its parent.
    let err = q.confirm_block(Height(2), &h_a.hash).unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::Corrupt(m) if m.contains("not above parent")),
        "expected non-monotonic reject, got {err:?}"
    );
    // Seed a pre-upgrade legacy inversion directly into Class C and reopen so
    // the fence loads the on-disk out-of-order block.
    let (hfk_a, _) = q.get_header_by_hash(&h_a.hash).unwrap().unwrap();
    let seed_legacy_h2 = |q: &Query| {
        let (first, n) = q.store().header_txs.get_range(hfk_a).unwrap().unwrap();
        let write = rbitcoin_store::ClassCWrite::new();
        q.store()
            .strong_tx
            .set_strong_range(&write, first, n, hfk_a)
            .unwrap();
        q.store().confirmed.set(&write, Height(2), hfk_a).unwrap();
        q.store().flush_class_c_tip().unwrap();
    };
    seed_legacy_h2(&q);
    let q = reopen_after_shutdown(dir.path(), q);
    let fk_p = q.block_tx_fks(Height(1)).unwrap()[0];
    let fk_a = q.block_tx_fks(Height(2)).unwrap()[0];
    assert!(
        fk_a.0 < fk_p.0,
        "child A must hold a lower create_fk than parent P: fk_a={} fk_p={}",
        fk_a.0,
        fk_p.0
    );

    q.finalize_sh_runs().unwrap();
    q.enter_tip_index_mode();
    assert_eq!(q.store().scripthash.include_hwm(), fk_p.0);

    // Part A: disconnecting A (fk_a < fk_p) must clamp below fk_a, not fk_p.
    q.disconnect_tip().unwrap();
    assert!(
        q.store().scripthash.include_hwm() < fk_a.0,
        "disconnect must clamp include_hwm below unlinked fk_a={} (got {})",
        fk_a.0,
        q.store().scripthash.include_hwm()
    );
    assert!(
        q.sh_run.sealed_max_create_fk() < fk_a.0,
        "disconnect must clamp SEAL below unlinked fk_a={} (got {})",
        fk_a.0,
        q.sh_run.sealed_max_create_fk()
    );

    // Re-seed the legacy out-of-order block and shut down before write-behind
    // applies it.
    seed_legacy_h2(&q);

    // Part B + C: reopen must requeue P and A; applying P alone while A is
    // queued must not advance include_hwm past fk_a-1.
    let q = reopen_after_shutdown(dir.path(), q);
    assert_eq!(
        q.sh_indexed_through_height(),
        Some(0),
        "open must recover before height 1 when both P and A exceed the floor"
    );
    q.release_index_writebehind(Height(2));
    if let Some(aged) = std::time::Instant::now().checked_sub(std::time::Duration::from_secs(10)) {
        *q.sh.last_durable.lock().unwrap() = aged;
    }
    let job_p = q
        .take_sh_job_for_apply()
        .expect("height 1 (P) must be queued");
    assert_eq!(job_p.height, Height(1));
    q.apply_sh_job(&job_p).unwrap();
    q.finish_sh_job(&job_p);
    assert!(
        q.store().scripthash.include_hwm() < fk_a.0,
        "include_hwm must not jump past queued lower-fk A (fk_a={}) while A is still pending (got {})",
        fk_a.0,
        q.store().scripthash.include_hwm()
    );

    // Simulate a crash after P applied and before A applied.
    let q = reopen_after_shutdown(dir.path(), q);
    assert_eq!(q.sh_indexed_through_height(), Some(0));
    assert_sh_single_tx(&q, &sh_a, txid_a);
    assert_sh_single_tx(&q, &sh_p, txid_p);
    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(2));
    assert!(q.sh_is_tip_ready());
    assert_sh_single_tx(&q, &sh_a, txid_a);
    assert_sh_single_tx(&q, &sh_p, txid_p);
    assert_eq!(q.scripthash_history(&sh_0).unwrap().len(), 3);

    // Part B standalone: floor in [fk_a, fk_p) must look past height 2.
    rbitcoin_query::sh_builder::store_seal(&q.sh_run.runs_dir, fk_a.0).unwrap();
    q.store().scripthash.clamp_include_hwm(fk_a.0).unwrap();
    assert_eq!(
        q.recover_sh_indexed_through().unwrap(),
        Some(0),
        "recover must look past height 2 (fk_a <= floor) to find uncovered height 1 (fk_p > floor)"
    );

    let q = reopen_after_shutdown(dir.path(), q);
    assert_eq!(q.sh_indexed_through_height(), Some(0));
    q.apply_sh_pending().unwrap();
    assert!(q.sh_is_tip_ready());
    assert_eq!(q.store().scripthash.include_hwm(), fk_p.0);
    assert_sh_single_tx(&q, &sh_a, txid_a);
    assert_sh_single_tx(&q, &sh_p, txid_p);
}
