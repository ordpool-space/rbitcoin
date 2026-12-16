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
use rbitcoin_store::TxStatRow;
use rbitcoin_store::{script_hash, HeaderRecord, InputRecord, OutputRecord, StoreError, TxRecord};

#[test]
fn query_open_clears_strong_above_tip() {
    let (dir, q) = temp_query("open-repair-above-tip");
    let (mut h0, _) = coinbase_block(0, Fk::NULL, None);
    h0.hash = rbitcoin_store::block_header_hash(
        h0.version,
        &[0u8; 32],
        &h0.merkle_root,
        h0.timestamp,
        h0.bits,
        h0.nonce,
    );
    let hfk = q.put_header(&h0).unwrap();
    q.store()
        .confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), hfk)
        .unwrap();
    q.store().rebuild_height_fence().unwrap();
    let leftover = Fk(99);
    q.store()
        .strong_tx
        .set_strong(&rbitcoin_store::ClassCWrite::for_test(), leftover, hfk)
        .unwrap();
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
}

#[test]
fn uring_recover_credit_gap() {
    assert!(uring_recover_credit(None, 0));
    assert!(!uring_recover_credit(Some(0), 0));
    assert!(!uring_recover_credit(Some(0), 144));
    assert!(!uring_recover_credit(Some(0), 999));
    assert!(uring_recover_credit(Some(0), 1000));
    assert!(uring_recover_credit(Some(100), 1100));
}

#[test]
fn uring_recover_credit_once_per_window_does_not_repair() {
    let (_d, q) = temp_query("uring-recover");
    let leftover = Fk(99);
    q.store()
        .strong_tx
        .set_strong(&rbitcoin_store::ClassCWrite::for_test(), leftover, Fk(1))
        .unwrap();
    q.store().flush_class_c_tip().unwrap();
    assert!(q.store().strong_tx.is_strong(leftover).unwrap());
    assert_eq!(q.uring_recover("test"), UringRecover::Recovered);
    assert!(
        q.store().strong_tx.is_strong(leftover).unwrap(),
        "in-process recover must not mutate Class C; leftover strong waits for open repair"
    );
    q.store()
        .strong_tx
        .set_strong(&rbitcoin_store::ClassCWrite::for_test(), leftover, Fk(1))
        .unwrap();
    q.store().flush_class_c_tip().unwrap();
    assert_eq!(q.uring_recover("again"), UringRecover::Exhausted);
}

#[test]
fn uring_recover_cas_second_claim_at_same_tip_is_exhausted() {
    let (_d, q) = temp_query("uring-recover-cas");
    assert_eq!(q.uring_recover("a"), UringRecover::Recovered);
    assert_eq!(q.uring_recover("b"), UringRecover::Exhausted);
}

#[test]
fn uring_recover_or_abort_takes_credit() {
    let (_d, q) = temp_query("uring-recover-or-abort");
    q.uring_recover_or_abort("test");
    assert_eq!(q.uring_recover("again"), UringRecover::Exhausted);
}

#[test]
fn held_pread_fault_string_exhausts_lookup_recover_at_same_tip() {
    assert!(
        StoreError::Corrupt("invariant: io_uring held pread failed").is_uring_session_fault(),
        "if loc still emitted this, lookup would recover then abort"
    );
    let (_d, q) = temp_query("held-pread-lookup-abort");
    assert_eq!(
        q.uring_recover("ibd-confirm-lookup"),
        UringRecover::Recovered
    );
    assert_eq!(
        q.uring_recover("ibd-confirm-lookup"),
        UringRecover::Exhausted,
        "second fault in the same 1000-height window aborts IBD"
    );
}

#[test]
fn published_tip_is_in_the_height_index() {
    let (_dir, q) = temp_query("pub-tip-index");
    q.store()
        .confirmed
        .set_raw_for_test(&rbitcoin_store::ClassCWrite::for_test(), Height(0), 1)
        .unwrap();
    let hash = [0xab; 32];
    q.publish_confirmed_tip(0, hash);
    assert_eq!(
        q.height_of_hash(&hash).unwrap(),
        Some(Height(0)),
        "a published tip with no stored header is served from the height index"
    );
}

/// An empty index only absorbs a single height-0 row. Two rows, or height 1,
/// wait for catch-up.
#[test]
fn genesis_publish_indexes_only_a_single_height_zero_row() {
    let (_dir, q) = temp_query("pub-genesis-and");
    q.store()
        .confirmed
        .set_raw_for_test(&rbitcoin_store::ClassCWrite::for_test(), Height(0), 1)
        .unwrap();
    q.publish_confirmed_rows(&[([0x11; 32], 0), ([0x22; 32], 0)]);
    q.read_height_index(|index| {
        assert!(index.tip.is_none());
        assert!(index.map.is_empty());
    });
    q.publish_confirmed_rows(&[([0x33; 32], 1)]);
    q.read_height_index(|index| {
        assert!(index.tip.is_none());
        assert!(!index.map.contains_key(&[0x33; 32]));
    });
    q.publish_confirmed_tip(0, [0xab; 32]);
    assert_eq!(q.height_of_hash(&[0xab; 32]).unwrap(), Some(Height(0)));
}

/// Compact copies the tail only when the dropped prefix is at least as long.
/// A short prefix stays in place.
#[test]
fn milestone_path_compact_skips_a_short_prefix() {
    let mut p = rbitcoin_query::MilestonePath::default();
    p.compact();
    assert_eq!(p.live_start(), 0);
    p.note(0, [1; 32]);
    p.note(1, [2; 32]);
    p.note(2, [3; 32]);
    p.drop_through(0);
    let start = p.live_start();
    assert!(start > 0);
    assert!(start < p.logical_len());
    p.compact();
    assert_eq!(p.live_start(), start, "a short prefix is not copied");
    assert_eq!(p.hash_at(1), Some([2; 32]));
    assert_eq!(p.hash_at(2), Some([3; 32]));
}

/// A dropped prefix as long as the live tail is copied to the front.
#[test]
fn milestone_path_copies_an_equal_prefix() {
    let mut p = rbitcoin_query::MilestonePath::default();
    p.note(0, [1; 32]);
    p.note(1, [2; 32]);
    p.note(2, [3; 32]);
    p.note(3, [4; 32]);
    p.drop_through(1);
    assert_eq!(p.live_start(), 0, "an equal prefix is copied");
    assert_eq!(p.hash_at(2), Some([3; 32]));
    assert_eq!(p.hash_at(3), Some([4; 32]));
    assert_eq!(p.hash_at(0), None);
    assert_eq!(p.hash_at(1), None);
}

/// Empty wants do not read a missing height. An unretained height does not
/// open the keep file.
#[test]
fn read_spill_rows_skips_empty_or_unretained() {
    let (_dir, q) = temp_query("spill-or");
    assert!(
        q.read_spill_rows(0, &[]).unwrap().is_empty(),
        "empty wants must not require a block at that height"
    );
    let (h0, ta) = coinbase_block(0, Fk::NULL, None);
    let _ = q.connect_block(Height(0), &h0, &[ta]).unwrap();
    let fk = q.block_tx_fks(Height(0)).unwrap()[0];
    q.set_prune_seqsigwit(true).unwrap();
    q.set_pruneheight(Some(Height(0))).unwrap();
    // No keep file exists: a missing file also yields an empty map. The
    // trace is what shows the retention guard never opened it.
    #[cfg(debug_assertions)]
    rbitcoin_query::arm_spill_read_trace();
    assert!(
        q.read_spill_rows(0, &[(fk, 1)]).unwrap().is_empty(),
        "a pruned unpinned height is not read"
    );
    #[cfg(debug_assertions)]
    assert_eq!(
        rbitcoin_query::take_spill_reads(),
        0,
        "a pruned unpinned height must not open the keep file"
    );
}

/// Prune off, or an empty fk list, does not stage RAM. Deleting either
/// return would look up a missing block or write a keep file.
#[cfg(debug_assertions)]
#[test]
fn note_seqsigwit_ram_at_skips_when_prune_off_or_empty() {
    let (_dir, q) = temp_query("ssw-ram-or");
    q.note_seqsigwit_ram_at(Height(0), [0; 32], &[Fk(1)])
        .unwrap();
    assert_eq!(q.seqsigwit_ram_window_stats().0, 0);
    q.set_prune_seqsigwit(true).unwrap();
    q.note_seqsigwit_ram_at(Height(0), [0; 32], &[]).unwrap();
    assert_eq!(q.seqsigwit_ram_window_stats().0, 0);
    assert!(!q.store().path().join("seqsigwit.keep/0.ssw").is_file());
}

#[test]
fn extend_refuses_a_height_the_store_already_left() {
    let (_dir, q) = temp_query("idx-left-height");
    q.store()
        .confirmed
        .set_raw_for_test(&rbitcoin_store::ClassCWrite::for_test(), Height(0), 1)
        .unwrap();
    q.publish_confirmed_tip(0, [0x11; 32]);
    let stale = [0x22; 32];
    assert!(
        !q.extend_height_index(&[(stale, 1)], 1, Some(0), false),
        "a reader must not index a height the store has already left"
    );
    assert_eq!(q.height_of_hash(&stale).unwrap(), None);
    q.store()
        .confirmed
        .set_raw_for_test(&rbitcoin_store::ClassCWrite::for_test(), Height(1), 2)
        .unwrap();
    assert!(q.extend_height_index(&[(stale, 1)], 1, Some(0), false));
    assert_eq!(q.height_of_hash(&stale).unwrap(), Some(Height(1)));
}

#[test]
fn published_height_answers_below_the_store_tip_before_the_index_shrinks() {
    let (_dir, q) = temp_query("pub-h-shrink");
    let hashes = h2h_pad_0_4(&q);
    assert_eq!(q.published_height_of_hash(&hashes[4]), Some(Height(4)));
    // A disconnect lowers the store tip before it shrinks the index.
    q.store()
        .confirmed
        .disconnect_tip(&rbitcoin_store::ClassCWrite::for_test(), Height(4))
        .unwrap();
    assert_eq!(q.tip_height(), Some(Height(3)));
    assert_eq!(
        q.published_height_of_hash(&hashes[1]),
        Some(Height(1)),
        "a hash below the live tip is still connected"
    );
    assert_eq!(
        q.published_height_of_hash(&hashes[4]),
        None,
        "the height the store left is not connected"
    );
}

#[test]
fn published_height_does_not_fill_a_lagging_index() {
    let (dir, q) = temp_query("pub-h-lag");
    let hashes = h2h_pad_0_4(&q);
    q.leave_height_index_gap_for_test(1);
    assert_eq!(
        q.published_height_of_hash(&hashes[1]),
        Some(Height(1)),
        "a hash at or below the indexed tip is still that height"
    );
    assert_eq!(
        q.published_height_of_hash(&hashes[4]),
        None,
        "a lagging index is not filled from this lookup"
    );
    let _ = dir;
}

#[test]
fn height_index_catchup_does_not_hold_the_lock_across_header_reads() {
    let (_dir, q) = temp_query("h2h-lock");
    let hashes = h2h_pad_0_4(&q);
    q.leave_height_index_gap_for_test(1);
    rbitcoin_query::chain_view::reset_index_io_under_lock();
    q.ensure_height_by_hash_index(q.tip_height().unwrap())
        .unwrap();
    assert_eq!(
        rbitcoin_query::chain_view::index_io_under_lock(),
        0,
        "catch-up reads headers before taking height_by_hash"
    );
    assert_height(&q, &hashes[4], 4);
}

#[test]
fn disconnect_clears_published_tip_when_the_replacement_header_is_missing() {
    let (_dir, q) = temp_query("disconnect-missing-header");
    let hashes = h2h_pad_0_4(&q);
    assert_eq!(q.published_tip().unwrap().hash, hashes[4]);
    q.store()
        .confirmed
        .set_raw_for_test(&rbitcoin_store::ClassCWrite::for_test(), Height(3), 0)
        .unwrap();

    let err = q.disconnect_tip().unwrap_err();
    assert!(matches!(
        err,
        StoreError::Corrupt("disconnect left a tip with no header")
    ));
    assert_eq!(q.tip_height(), Some(Height(3)));
    assert!(q.published_tip().is_none(), "removed tip still published");
}

#[test]
fn disconnect_clears_published_tip_when_the_replacement_header_read_fails() {
    let (_dir, q) = temp_query("disconnect-header-io");
    let hashes = h2h_pad_0_4(&q);
    q.disconnect_tip().unwrap();
    let tip = q.published_tip().unwrap();
    assert_eq!((tip.height, tip.hash), (3, hashes[3]));

    Query::fail_header_reads_at_height(Some(2));
    let result = q.disconnect_tip();
    Query::fail_header_reads_at_height(None);
    let err = result.unwrap_err();
    assert!(
        matches!(
            &err,
            StoreError::Io { path, source }
                if path == &q.store().path().join("header.body") && source.to_string() == "header read"
        ),
        "{err}"
    );
    assert_eq!(q.tip_height(), Some(Height(2)));
    assert!(q.published_tip().is_none(), "removed tip still published");
}

#[test]
fn seed_published_tip_refuses_a_tip_with_no_header() {
    let (_dir, q) = temp_query("seed-no-header");
    q.store()
        .confirmed
        .set_raw_for_test(&rbitcoin_store::ClassCWrite::for_test(), Height(0), 0)
        .unwrap();
    assert_eq!(q.tip_height(), Some(Height(0)));
    let err = q.seed_published_tip().unwrap_err();
    assert!(
        err.to_string().contains("confirmed tip has no header"),
        "{err}"
    );
    assert!(q.published_tip().is_none());
}

fn temp_query(label: &str) -> (rbitcoin_query::testutil::TempDir, Query) {
    rbitcoin_query::testutil::tiny_query_labeled(label)
}

#[test]
fn lookup_started_hi_none_until_set() {
    let (_dir, q) = temp_query("started-hi");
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
}

#[test]
fn an_older_rearm_does_not_replace_a_newer_started_rewind() {
    let (_dir, q) = temp_query("started-rearm-order");
    let older = q.set_lookup_taken_hi(Some(8));
    let newer = q.set_lookup_taken_hi(Some(3));
    q.set_lookup_started_hi(newer, Some(3));
    q.set_lookup_started_hi(older, Some(8));
    assert_eq!(q.lookup_started_hi(), Some(3));
    q.note_lookup_tiponly_start(older, 9);
    assert_eq!(q.lookup_started_hi(), Some(3));
}

#[test]
fn lookup_taken_word_keeps_generation_above_height() {
    assert_eq!(lookup_taken_word(1, 7), (1u64 << 32) + 7);
    assert_eq!(lookup_taken_word(0, u32::MAX), u64::from(u32::MAX));
    let (_dir, q) = temp_query("lookup-taken-word");
    q.set_lookup_taken_hi(Some(7));
    let gen = q.lookup_taken_gen();
    assert_ne!(gen, 0);
    assert_eq!(q.lookup_taken_hi(), Some(7));
    assert!(q.advance_lookup_taken_hi(gen, 9));
    assert_eq!(q.lookup_taken_hi(), Some(9));
    assert_eq!(q.lookup_taken_gen(), gen);
    assert!(!q.advance_lookup_taken_hi(gen.wrapping_sub(1), 3));
    assert_eq!(q.lookup_taken_hi(), Some(9));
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

fn replace_tip_same_height(
    q: &Query,
    height: u32,
    prev_fk: Fk,
    parent_hash: [u8; 32],
    nonce_delta: u32,
) -> (HeaderRecord, TxApply) {
    q.disconnect_tip().unwrap();
    let (mut h, t) = coinbase_block(height, prev_fk, Some(parent_hash));
    h.nonce = h.nonce.wrapping_add(nonce_delta);
    rehash_header(&mut h, &parent_hash);
    q.connect_block(Height(height), &h, std::slice::from_ref(&t))
        .unwrap();
    (h, t)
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

/// Open rebuilds the confirmed hash map from height 0. The walk names its
/// window so a multi-minute restart is not a silent gap before spend replay.
#[test]
fn full_height_index_logs_the_walk() {
    let (_dir, q) = temp_query("h2h-log");
    let hashes = h2h_pad_0_4(&q);
    q.invalidate_height_by_hash_index();
    rbitcoin_log::capture_logs(true);
    q.ensure_height_by_hash_index(q.tip_height().unwrap())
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
    assert_height(&q, &hashes[4], 4);
}

/// A concurrent disconnect can shrink `confirmed[]` between a reader's tip
/// snapshot and its height-index walk. No single session interleaves that,
/// so the stale-snapshot retry and the empty-chain arms stay a unit.
#[test]
fn height_of_hash_stale_snapshot_after_confirmed_shrink_is_none() {
    let (_dir, q) = temp_query("h2h-stale");
    let hashes = h2h_pad_0_4(&q);
    q.invalidate_height_by_hash_index();
    q.store
        .confirmed
        .disconnect_tip(&rbitcoin_store::ClassCWrite::for_test(), Height(4))
        .expect("shrink confirmed without map ensure");
    q.store.height_fence_pop_tip(Height(4));
    assert_eq!(q.tip_height(), Some(Height(3)));
    q.ensure_height_by_hash_index(Height(4))
        .expect("stale snapshot of old tip retries live tip");
    assert!(
        q.height_of_hash(&hashes[4]).unwrap().is_none(),
        "disconnected tip hash is not confirmed"
    );
    assert_height(&q, &hashes[3], 3);

    while let Some(h) = q.tip_height() {
        q.store
            .confirmed
            .disconnect_tip(&rbitcoin_store::ClassCWrite::for_test(), h)
            .unwrap();
        q.store.height_fence_pop_tip(h);
    }
    q.ensure_height_by_hash_index(Height(5))
        .expect("unpublished height with no tip clears the map");
    assert!(q.height_of_hash(&hashes[0]).unwrap().is_none());
    let empty_fill = q
        .ensure_height_by_hash_index(Height(0))
        .expect_err("empty confirmed[] is not a tip-0 map");
    assert!(
        empty_fill.to_string().contains("height_by_hash"),
        "{empty_fill}"
    );
}

#[test]
fn sh_writebehind_does_not_seed_until_release() {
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
    assert_eq!(
        q.scripthash_history(&sh).unwrap().len(),
        1,
        "pending records must still be visible before release"
    );
    let written0 = q
        .confirm_stats()
        .sh_written_n
        .load(std::sync::atomic::Ordering::Relaxed);

    q.release_index_writebehind(Height(0));
    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(0));
    assert_eq!(q.scripthash_history(&sh).unwrap().len(), 1);
    let written1 = q
        .confirm_stats()
        .sh_written_n
        .load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        written1 >= written0,
        "release+apply must be allowed to write durable SH"
    );
}

/// Write-behind syncs the scripthash tables before `include_hwm` claims their
/// creates (a power cut must not leave the HWM ahead of body/head bytes):
/// once for a burst of queued catch-up jobs, once for a released tip job.
#[test]
fn sh_writebehind_syncs_tables_before_include_hwm() {
    let (_dir, q) = temp_query("sh-sync-before-hwm");
    let mut prev = Fk::NULL;
    let mut parent = None;
    let mut connect = |h: u32| {
        let (header, ta) = coinbase_block(h, prev, parent);
        q.commit_class_a_only(&header, &[ta]).unwrap();
        prev = q.confirm_block(Height(h), &header.hash).unwrap();
        parent = Some(header.hash);
    };
    for h in 0..=2 {
        connect(h);
    }
    // A queued job also syncs once a second has passed since the last
    // advance, and a loaded machine can take that long from the open to the
    // first apply. Date the last advance an hour ahead: `elapsed` is zero
    // until then, so only the end of the burst syncs.
    *q.sh.last_durable.lock().unwrap() =
        std::time::Instant::now() + std::time::Duration::from_secs(3600);
    let _ = q.confirm_stats().take_window();
    q.apply_sh_pending().unwrap();
    let burst = q.confirm_stats().take_window();
    assert_eq!(q.sh_indexed_through_height(), Some(2));
    let hwm_burst = q.store().scripthash.include_hwm();
    assert!(hwm_burst > 0, "burst advanced the durable HWM");
    assert_eq!(burst.sh_sync_n, 1, "a queued burst syncs once");

    connect(3);
    q.release_index_writebehind(Height(3));
    q.apply_sh_pending().unwrap();
    let tip = q.confirm_stats().take_window();
    assert!(q.store().scripthash.include_hwm() > hwm_burst);
    assert_eq!(tip.sh_sync_n, 1, "a released tip job syncs before its HWM");
}

#[test]
fn ram_sh_head_lookup_is_per_scripthash() {
    let (_dir, q) = temp_query("ram-sh-head");
    let (h0, mut t0) = coinbase_block(0, Fk::NULL, None);
    t0.tx.output_count = 2;
    t0.outputs = vec![
        OutputRecord::unspent(25_0000_0000, vec![0x51]),
        OutputRecord::unspent(25_0000_0000, vec![0x52]),
    ];
    q.commit_class_a_only(&h0, &[t0]).unwrap();
    q.confirm_block(Height(0), &h0.hash).unwrap();
    let sha = script_hash(&[0x51]);
    let shb = script_hash(&[0x52]);
    let fa = q.pending_sh_create_fks(&sha);
    let fb = q.pending_sh_create_fks(&shb);
    assert_eq!(fa.len(), 1, "script A must hit only its pending fks");
    assert_eq!(fb.len(), 1, "script B must hit only its pending fks");
    assert_eq!(fa, fb, "same create tx funds both scripts");
    assert!(q.pending_sh_create_fks(&[0u8; 32]).is_empty());
    q.apply_sh_pending().unwrap();
    assert!(
        q.pending_sh_create_fks(&sha).is_empty(),
        "apply must drop RAM-head keys"
    );
    assert_eq!(q.scripthash_history(&sha).unwrap().len(), 1);
    assert_eq!(q.scripthash_history(&shb).unwrap().len(), 1);
}

#[test]
fn apply_sh_pending_writes_creates_and_advances_watermark() {
    let (_dir, q) = temp_query("apply-sh-pending");
    assert!(q.index_mode().expect("index mode cell").is_tip());

    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    q.commit_class_a_only(&h0, &[t0]).unwrap();
    q.confirm_block(Height(0), &h0.hash).unwrap();
    assert_eq!(q.tip_height(), Some(Height(0)));
    assert_eq!(q.sh_indexed_through_height(), None);

    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(0));
    let sh = script_hash(&[0x51]);
    let hist = q.scripthash_history(&sh).unwrap();
    assert_eq!(hist.len(), 1);
    assert_eq!(hist[0].height, 0);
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
    rbitcoin_store::io_handle::disarm_pwrite(loc);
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
    let height = Height(0);
    let q_apply = Arc::clone(&q);
    let done = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(20));
        q_apply.apply_sh_job(stolen).unwrap();
        q_apply.finish_sh_job(height);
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

#[test]
fn sh_writebehind_recover_requeues_unapplied_heights() {
    let (dir, q) = temp_query("sh-wb-recover");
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
    assert!(
        q.store().scripthash.has_durable_index(),
        "write-behind recover requires a pack-complete head"
    );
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
    assert_eq!(
        q.scripthash_history(&sh).unwrap().len(),
        2,
        "requeued pending records must be visible before durable apply"
    );
    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(1));
    assert_eq!(q.scripthash_history(&sh).unwrap().len(), 2);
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

#[test]
fn recover_sh_writebehind_fails_open_on_interior_missing_header_txs() {
    let (_dir, q) = temp_query("sh-wb-recover-corrupt");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash0 = h0.hash;
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let prev0 = q.tip_header_fk().unwrap().unwrap();
    let (h1, t1) = coinbase_block(1, prev0, Some(hash0));
    let hash1 = h1.hash;
    q.commit_class_a_only(&h1, &[t1]).unwrap();
    let hfk1 = q.confirm_block(Height(1), &hash1).unwrap();
    let (h2, t2) = coinbase_block(2, hfk1, Some(hash1));
    q.commit_class_a_only(&h2, &[t2]).unwrap();
    q.confirm_block(Height(2), &h2.hash).unwrap();
    assert!(q
        .store()
        .header_txs
        .clear_body(&rbitcoin_store::ClassCWrite::for_test(), hfk1)
        .unwrap());
    let err = q.recover_sh_writebehind().expect_err("interior hole");
    let msg = format!("{err}");
    assert!(
        msg.contains("invariant:") || msg.contains("missing"),
        "expected invariant/missing body, got {msg}"
    );
}

/// The clear flushes every dirty `header_txs` row, including another
/// block's range whose creates are not synced yet. It runs the Class A sync
/// first, like every other `header_txs` flush.
#[test]
fn clear_archived_body_syncs_class_a_before_header_txs() {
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
    rbitcoin_store::io_handle::disarm_sync(body);
    assert!(
        cleared.is_err(),
        "header_txs reached disk without the Class A sync"
    );
}

#[test]
fn clear_archived_body_waits_for_the_confirm_write_channel() {
    let (_dir, q) = temp_query("clear-on-write-channel");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash = h0.hash;
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let hfk = q.tip_header_fk().unwrap().unwrap();
    assert!(q.store().header_txs.has_body(hfk).unwrap());
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    q.attach_confirm_write(tx);
    let cleared = std::thread::scope(|scope| {
        let worker = scope.spawn(|| q.clear_archived_body(&hash).unwrap());
        let msg = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("clear is a write-channel item");
        assert!(
            q.store().header_txs.has_body(hfk).unwrap(),
            "orchestration must not store Class C while the write thread has the channel"
        );
        let rbitcoin_query::ConfirmWriteMsg::ClearArchived { hash: got, reply } = msg else {
            panic!("clear must not arrive as a script batch");
        };
        assert_eq!(got, hash);
        let result = {
            let _commit = q.lock_tip_commit().unwrap();
            q.clear_archived_body_here(&got).unwrap()
        };
        reply.send(Ok(result)).unwrap();
        worker.join().unwrap()
    });
    assert!(cleared);
    assert!(!q.store().header_txs.has_body(hfk).unwrap());
    q.detach_confirm_write();
}

#[test]
fn recover_sh_writebehind_skips_bodyless_structural_tip() {
    let (_dir, q) = temp_query("sh-wb-recover-tip-nobody");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash0 = h0.hash;
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let prev0 = q.tip_header_fk().unwrap().unwrap();
    let (h1, t1) = coinbase_block(1, prev0, Some(hash0));
    q.commit_class_a_only(&h1, &[t1]).unwrap();
    let hfk1 = q.confirm_block(Height(1), &h1.hash).unwrap();
    q.release_index_writebehind(Height(1));
    let _stolen = q.take_sh_job_for_apply().expect("height-1 job");
    q.finish_sh_job(Height(1));
    assert_eq!(q.tip_height(), Some(Height(1)));
    assert!(q
        .store()
        .header_txs
        .clear_body(&rbitcoin_store::ClassCWrite::for_test(), hfk1)
        .unwrap());
    q.recover_sh_writebehind()
        .expect("body-less structural tip must not fail open");
    assert_eq!(q.sh_indexed_through_height(), Some(0));
    assert!(
        q.sh_pending_max_height().is_none() || q.sh_pending_max_height().unwrap() < 1,
        "body-less tip must not be re-queued"
    );
}

#[test]
fn request_sh_writebehind_halt_sets_stop() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let stop = AtomicBool::new(false);
    rbitcoin_query::connect::request_sh_writebehind_halt(&stop, 7, &"apply failed");
    assert!(
        stop.load(Ordering::SeqCst),
        "apply error must request process stop so the node exits"
    );
}

/// Pending write-behind records join at live tip so a confirmed spend is
/// visible even though durable SH (and mempool) have already moved on.
#[test]
fn sh_pending_records_join_at_live_tip_before_apply() {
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

    assert_eq!(q.tip_height(), Some(Height(1)));
    assert_eq!(q.sh_indexed_through_height(), Some(0));
    assert!(q.is_outpoint_spent(&create_txid, 0).unwrap());

    let sh_view = q
        .pin_sh_chain_view()
        .unwrap()
        .expect("SH view follows pending");
    assert_eq!(sh_view.height, Height(1));
    assert_eq!(sh_view.hash, hash1);
    let live = q.pin_chain_view().unwrap().expect("live tip");
    assert_eq!(live.height, Height(1));

    assert!(
        q.scripthash_listunspent(&sh).unwrap().is_empty(),
        "pending join at live tip must show the spend (mempool already dropped it)"
    );
    assert_eq!(q.scripthash_balance(&sh).unwrap().confirmed, 0);
    let hist = q.scripthash_history(&sh).unwrap();
    assert_eq!(hist.len(), 2);
    assert!(hist.iter().any(|i| i.txid == create_txid));
    assert!(hist.iter().any(|i| i.txid == spend_txid));

    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(1));
    let sh_view = q.pin_sh_chain_view().unwrap().expect("SH caught up");
    assert_eq!(sh_view.height, Height(1));
    assert_eq!(sh_view.hash, hash1);
    assert!(q.scripthash_listunspent(&sh).unwrap().is_empty());
    assert_eq!(q.scripthash_balance(&sh).unwrap().confirmed, 0);
    assert_eq!(q.scripthash_history(&sh).unwrap().len(), 2);
}

/// Worker / drain must not hide pending creates between pop and watermark.
///
/// Stealing the job (pop without apply) is the in-flight window today's
/// `rbtc-sh-wb` opens: generate's drain sees an empty queue while apply is
/// still running, a scripthash read pins the pre-tip watermark, and
/// a spent coin looks live while Class C already spent it (orphaned).
#[test]
fn sh_pending_join_holds_while_job_is_in_flight() {
    let (_dir, q) = temp_query("sh-pending-inflight");
    let (h0, mut ta0) = coinbase_block(0, Fk::NULL, None);
    ta0.outputs = vec![OutputRecord::unspent(10_0000_0000, vec![0x51])];
    let create_txid = ta0.tx.txid;
    let hash0 = h0.hash;
    let hfk0 = q.connect_block(Height(0), &h0, &[ta0]).unwrap();
    let create_fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let sh = script_hash(&[0x51]);

    let mut spend_txid = [0u8; 32];
    spend_txid[0] = 0x22;
    spend_txid[31] = 0xef;
    let hash1 = rbitcoin_store::block_header_hash(1, &hash0, &[0x22; 32], 2, 0x207fffff, 1);
    let h1 = HeaderRecord {
        prev_fk: hfk0,
        version: 1,
        timestamp: 2,
        bits: 0x207fffff,
        nonce: 1,
        merkle_root: [0x22; 32],
        hash: hash1,
        size: 0,
        weight: 0,
    };
    q.commit_class_a_only(
        &h1,
        &[TxApply {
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
        }],
    )
    .unwrap();
    q.confirm_block(Height(1), &hash1).unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(0));
    assert!(q.scripthash_listunspent(&sh).unwrap().is_empty());
    q.release_index_writebehind(Height(1));

    // Same transition as rbtc-sh-wb / apply_sh_pending: queue → applying,
    // durable watermark not advanced yet.
    let stolen = q.take_sh_job_for_apply();
    assert!(stolen.is_some(), "confirm must enqueue the spend height");
    assert!(
        q.scripthash_listunspent(&sh).unwrap().is_empty(),
        "in-flight apply window must still join pending at live tip"
    );
    assert_eq!(
        q.pin_sh_chain_view().unwrap().map(|v| v.height),
        Some(Height(1)),
        "visible SH height must stay at tip while the job is in flight"
    );

    let job = stolen.expect("enqueued");
    q.apply_sh_job(job).unwrap();
    q.finish_sh_job(Height(1));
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

/// Fee history rows from `txstat` alone: stamped (fee, weight) per
/// non-coinbase tx, the block hash, and cell bytes including the coinbase.
#[test]
fn block_txstat_rows_have_fees_hash_and_cell_bytes() {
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
    assert_eq!(b1.hash, h1.hash);
    assert_eq!(b1.txstat_bytes, 3 * 8);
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
    assert!(
        q.block_txstat_rows(Height(2)).unwrap().is_none(),
        "above the tip"
    );
}

/// Block summary rows: stored txid order, stamped fee and weight, and the
/// output value sum per tx, coinbase first with fee 0. Unstamped rows give
/// the same rows from the reconstructed block, and the read writes nothing.
#[test]
fn block_tx_summary_rows_match_the_wire_block() {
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
    assert!(
        want[1].2 < 4 * witness_tx.total_size() as u64,
        "witness discount"
    );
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
    assert_eq!(rows(&q), want, "unstamped rows come from the wire block");
    assert!(
        q.stamped_txstat_block(Height(1)).unwrap().is_some(),
        "the rebuild stamps the rows, so the next summary is a txstat read"
    );
    assert_eq!(rows(&q), want, "the stamped rows match the wire block");
}

/// The unstamped fallback reads the requested header's own transactions.
/// After a same-height replace it still gives the first block's rows, never
/// the replacement's.
#[test]
fn block_tx_summary_from_wire_reads_the_requested_header() {
    let (_dir, q) = temp_query("blk-summary-wire");
    let (h0, cb0) = coinbase_block(0, Fk::NULL, None);
    let hfk0 = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let (ha, cba) = coinbase_block(1, hfk0, Some(h0.hash));
    q.connect_block(Height(1), &ha, std::slice::from_ref(&cba))
        .unwrap();
    let a_value: u64 = cba.outputs.iter().map(|o| o.value).sum();

    q.disconnect_tip().unwrap();
    let (mut hb, mut cbb) = coinbase_block(1, hfk0, Some(h0.hash));
    hb.nonce = hb.nonce.wrapping_add(1);
    rehash_header(&mut hb, &h0.hash);
    cbb.tx.txid[30] = 0xbb;
    cbb.outputs[0].value -= 1;
    q.connect_block(Height(1), &hb, std::slice::from_ref(&cbb))
        .unwrap();

    let a = q
        .block_tx_summary_from_wire(&ha.hash)
        .unwrap()
        .expect("the replaced block's header is still stored");
    assert_eq!(
        a.iter().map(|r| (r.txid, r.value_sat)).collect::<Vec<_>>(),
        vec![(cba.tx.txid, a_value)],
    );
    assert_eq!(q.block_tx_summary(&ha.hash).unwrap().unwrap(), a);
    let b = q.block_tx_summary(&hb.hash).unwrap().expect("best chain");
    assert_eq!(
        b.iter().map(|r| (r.txid, r.value_sat)).collect::<Vec<_>>(),
        vec![(cbb.tx.txid, a_value - 1)],
    );
}

#[test]
fn a_rewind_drops_milestone_hashes_above_it() {
    let (dir, q) = temp_query("ms-rewind");
    let h9 = [0x66u8; 32];
    let h10 = [0x33u8; 32];
    q.note_milestone_header(9, h9);
    q.note_milestone_header(10, h10);

    q.clear_milestone_path_above(10);
    assert_eq!(q.milestone_header_at(10), Some(h10));
    q.clear_milestone_path_above(12);
    assert_eq!(q.milestone_header_at(10), Some(h10));
    q.clear_milestone_path_above(9);
    assert_eq!(q.milestone_header_at(9), Some(h9));
    assert_eq!(q.milestone_header_at(10), None);
    let _ = dir;
}

#[test]
fn a_queued_body_off_the_header_path_is_not_the_milestone_chain() {
    let (dir, q) = temp_query("ms-queue-mix");
    let anchor = [0x11u8; 32];
    let block = [0x22u8; 32];
    q.note_milestone_header(100, anchor);
    q.block_queue_enqueue(50, block, 0, &[0u8; 80]).unwrap();
    assert_eq!(
        q.milestone_header_at(100),
        Some(anchor),
        "the walk still has the milestone hash"
    );
    assert_eq!(
        q.milestone_header_at(50),
        None,
        "a queued body that was never on this header path is not an ancestor of the milestone"
    );
    q.note_milestone_header(50, block);
    assert_eq!(q.milestone_header_at(50), Some(block));
    let _ = dir;
}

#[test]
fn a_confirmed_tip_drops_milestone_hashes_it_passed() {
    let (dir, q) = temp_query("ms-drop-tip");
    let at_five = [0x11u8; 32];
    let at_nine = [0x22u8; 32];
    let at_ten = [0x33u8; 32];
    q.note_milestone_header(5, at_five);
    q.note_milestone_header(9, at_nine);
    q.note_milestone_header(10, at_ten);

    q.drop_milestone_path_through(9);
    assert_eq!(
        q.milestone_header_at(5),
        None,
        "a height the tip passed is not kept on the path"
    );
    assert_eq!(q.milestone_header_at(9), None);
    assert_eq!(
        q.milestone_header_at(8),
        None,
        "a hole in the range still held is not an ancestor"
    );
    assert_eq!(q.milestone_header_at(10), Some(at_ten));
    assert!(q.has_milestone_path());

    q.note_milestone_header(4, [0x44; 32]);
    assert_eq!(q.milestone_header_at(4), Some([0x44; 32]));
    assert_eq!(
        q.milestone_header_at(5),
        None,
        "a height between the new low and the retained tip stays a hole"
    );
    assert_eq!(q.milestone_header_at(10), Some(at_ten));

    q.drop_milestone_path_through(10);
    assert!(!q.has_milestone_path());
    assert_eq!(q.milestone_header_at(10), None);
    let _ = dir;
}

#[test]
fn a_note_into_a_dropped_prefix_leaves_the_rest_a_hole() {
    let (dir, q) = temp_query("ms-prefix-reuse");
    for height in 5..=12 {
        q.note_milestone_header(height, [height as u8; 32]);
    }
    q.drop_milestone_path_through(7);
    assert_eq!(q.milestone_header_at(6), None);
    assert_eq!(q.milestone_header_at(8), Some([8; 32]));
    q.note_milestone_header(5, [0x15; 32]);
    assert_eq!(
        q.milestone_header_at(6),
        None,
        "reopening the dropped prefix leaves the heights above it a hole"
    );
    assert_eq!(q.milestone_header_at(7), None);
    assert_eq!(q.milestone_header_at(5), Some([0x15; 32]));
    assert_eq!(q.milestone_header_at(8), Some([8; 32]));
    let _ = dir;
}

#[test]
fn a_load_pack_drops_milestone_hashes_the_store_tip_passed() {
    let (dir, q) = temp_query("ms-load-pack");
    let (mut h0, _) = coinbase_block(0, Fk::NULL, None);
    h0.hash = rbitcoin_store::block_header_hash(
        h0.version,
        &[0u8; 32],
        &h0.merkle_root,
        h0.timestamp,
        h0.bits,
        h0.nonce,
    );
    let hfk = q.put_header(&h0).unwrap();
    q.store()
        .confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), hfk)
        .unwrap();
    q.store().rebuild_height_fence().unwrap();
    assert_eq!(q.tip_height(), Some(Height(0)));
    q.note_milestone_header(0, [0x11; 32]);
    q.note_milestone_header(1, [0x22; 32]);
    q.on_load_pack().unwrap();
    assert_eq!(q.milestone_header_at(0), None);
    assert_eq!(q.milestone_header_at(1), Some([0x22; 32]));
    assert!(q.has_milestone_path());
    let _ = dir;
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
    use bitcoin::absolute::LockTime;
    use bitcoin::block::{Header as BlockHeader, Version as BlockVersion};
    use bitcoin::transaction::Version;
    use bitcoin::{
        Amount, Block, OutPoint, ScriptBuf, Sequence, Transaction, TxIn, TxOut, Witness,
    };

    let (_dir, q) = temp_query("txstat-miss-pinned");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let parent_txid = t0.tx.txid;
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let parent_fk = q.block_tx_fks(Height(0)).unwrap()[0];

    let spend = Transaction {
        version: Version::ONE,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: bitcoin::Txid::from_byte_array(parent_txid),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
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
    use bitcoin::absolute::LockTime;
    use bitcoin::block::{Header as BlockHeader, Version as BlockVersion};
    use bitcoin::transaction::Version;
    use bitcoin::{
        Amount, Block, OutPoint, ScriptBuf, Sequence, Transaction, TxIn, TxOut, Witness,
    };

    let (_dir, q) = temp_query("txstat-fee-rows");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let parent_txid = t0.tx.txid;
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let parent_fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let spend = Transaction {
        version: Version::ONE,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: bitcoin::Txid::from_byte_array(parent_txid),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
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

#[test]
fn txstat_row_merges_overflow_via_header_blob() {
    let (_dir, q) = temp_query("txstat-row-ovf");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hfk = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let fk = q.block_tx_fks(Height(0)).unwrap()[0];
    assert!(q.store().txstat_row(fk).unwrap().is_some());
    let fat = TxStatRow {
        fee_sat: u64::from(u32::MAX),
        base: 4_000_000,
        wit_extra: 4_000_000,
    };
    q.store()
        .write_txstat_block(hfk, fk.get().unwrap(), &[fat])
        .unwrap();
    assert_eq!(q.store().txstat_row(fk).unwrap(), Some(fat));
    unstamp_txstat(&q, fk);
    assert_eq!(q.store().txstat_row(fk).unwrap(), None);
}
include!("query_prune_journey.rs");
include!("query_pin_journey.rs");
include!("query_chain_view_journey.rs");
include!("query_resume_journey.rs");
include!("query_sh_caps_journey.rs");

/// W-SH.A: write-batch CreatePin supplies outs for SH collect without Class A
/// body re-read (missing store row still succeeds via pin).
#[test]
fn sh_collect_write_pin_skips_store() {
    let (_dir, q) = temp_query("sh-collect-pin");

    let script = vec![0x51, 0xaa, 0xbb];
    let expected_sh = script_hash(&script);
    let fk = Fk(9_876_543);
    let pin = CreatePinInner::records(
        TxRecord {
            txid: [0xce; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![OutputRecord::unspent(42, script)],
    );

    let mut recs = Vec::new();
    q.collect_scripthash_creates(fk, &mut recs, Some(&pin))
        .expect("pin path must not touch store");
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].create_tx_fk, fk);
    assert_eq!(recs[0].scripthash, expected_sh);

    // Without pin and without store row → cold path errors (NotFound).
    let mut recs2 = Vec::new();
    assert!(
        q.collect_scripthash_creates(fk, &mut recs2, None).is_err(),
        "no pin + no store must not invent records"
    );
    assert!(recs2.is_empty());
}

#[test]
fn sh_collect_cold_then_disconnect_clears_tip() {
    let (_dir, q) = temp_query("sh-collect-outs-only");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let fks = q.block_tx_fks(Height(0)).unwrap();
    let mut recs = Vec::new();
    q.collect_scripthash_creates(fks[0], &mut recs, None)
        .expect("cold collect");
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].create_tx_fk, fks[0]);
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), None, "disconnect removes the only block");
}

/// Scripthash views follow mempool/electrs run without
/// `--index-unspendables`. It writes a history row for an output only when
/// `is_spendable` holds (`src/new_index/schema.rs:1547` at `e55bd2a4`,
/// `schema.rs:1578` in the ordpool-electrs fork, `add_transaction`;
/// `is_spendable` in `src/util/transaction.rs` calls
/// `is_provably_unspendable_` in `src/util/script.rs`): the script's first
/// opcode is not of class `ReturnOp` or `IllegalOp` in the legacy context.
/// A script that starts with `OP_RETURN` (the witness commitment too),
/// `OP_RESERVED` or `OP_VERIF` has no history, no `tx_count` and no
/// stats. A script over 10,000 bytes is
/// [`sh_views_keep_history_of_an_oversize_script_without_a_coin`].
#[test]
fn sh_views_skip_unspendable_outputs() {
    let (_dir, q) = temp_query("sh-unspendable");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash0 = h0.hash;
    let hfk0 = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let op_return = vec![0x6a, 0x01, 0x02];
    let mut commitment = vec![0x6a, 0x24, 0xaa, 0x21, 0xa9, 0xed];
    commitment.extend([0x5a; 32]);
    let reserved = vec![0x50, 0x51];
    let verif = vec![0x65, 0x51];
    let (h1, mut t1) = coinbase_block(1, hfk0, Some(hash0));
    t1.outputs = vec![
        OutputRecord::unspent(49_0000_0000, vec![0x51]),
        OutputRecord::unspent(1_0000, op_return.clone()),
        OutputRecord::unspent(0, commitment.clone()),
        OutputRecord::unspent(3_0000, reserved.clone()),
        OutputRecord::unspent(4_0000, verif.clone()),
    ];
    t1.tx.output_count = 5;
    q.connect_block(Height(1), &h1, &[t1]).unwrap();
    let view = q.pin_sh_chain_view().unwrap().expect("SH view");
    let summary = |sh: &[u8; 32]| -> Vec<Vec<([u8; 32], i64)>> {
        [
            HistoryFilter::open(),
            HistoryFilter::esplora_chain_page(None),
        ]
        .iter()
        .map(|filter| {
            q.scripthash_history_summary_filtered_in(sh, filter, &view)
                .unwrap()
                .rows
                .iter()
                .map(|row| (row.txid, row.value))
                .collect()
        })
        .collect()
    };

    for script in [&op_return, &commitment, &reserved, &verif] {
        let sh = script_hash(script);
        assert!(q.scripthash_listunspent(&sh).unwrap().is_empty());
        assert_eq!(q.scripthash_balance(&sh).unwrap().confirmed, 0);
        let stats = q.scripthash_chain_stats(&sh).unwrap();
        assert_eq!(stats.tx_count, 0, "electrs indexes no row for it");
        assert_eq!((stats.funded_txo_count, stats.funded_txo_sum), (0, 0));
        assert_eq!((stats.spent_txo_count, stats.spent_txo_sum), (0, 0));
        assert!(q.scripthash_history(&sh).unwrap().is_empty());
        assert_eq!(q.scripthash_create_count(&sh).unwrap(), 0);
        assert_eq!(summary(&sh), vec![Vec::new(), Vec::new()]);
    }

    let sh = script_hash(&[0x51]);
    assert_eq!(q.scripthash_listunspent(&sh).unwrap().len(), 2);
    assert_eq!(q.scripthash_balance(&sh).unwrap().confirmed, 99_0000_0000);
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
    assert_eq!(reads(&kept).0 .0, 6);
}

/// A script longer than 10,000 bytes (`MAX_SCRIPT_SIZE`) whose first opcode
/// electrs indexes keeps the paying transaction in its history and
/// `tx_count`, as in electrs. Unlike electrs, which has no size rule in
/// `is_spendable`, it funds no coin: Core's coins view never holds it
/// (`IsUnspendable`), so no transaction can ever spend it, and a balance or
/// UTXO for it would be wrong. Listunspent, balance, funded stats and the
/// summary value are empty or zero.
#[test]
fn sh_views_keep_history_of_an_oversize_script_without_a_coin() {
    let (_dir, q) = temp_query("sh-oversize");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let hash0 = h0.hash;
    let hfk0 = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let oversize = vec![0x51; 10_001];
    let at_limit = vec![0x51; 10_000];
    let (h1, mut t1) = coinbase_block(1, hfk0, Some(hash0));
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
            .map(|row| (row.txid, row.value))
            .collect()
    };
    let history = |sh: &[u8; 32]| -> Vec<[u8; 32]> {
        q.scripthash_history(sh)
            .unwrap()
            .iter()
            .map(|row| row.txid)
            .collect()
    };

    let sh = script_hash(&oversize);
    let stats = q.scripthash_chain_stats(&sh).unwrap();
    assert_eq!(stats.tx_count, 1, "electrs indexes the paying tx");
    assert_eq!(history(&sh), vec![txid1]);
    assert_eq!(q.scripthash_create_count(&sh).unwrap(), 1);
    assert_eq!(
        (stats.funded_txo_count, stats.funded_txo_sum),
        (0, 0),
        "not a coin: electrs would count 1 / 20000"
    );
    assert!(q.scripthash_listunspent(&sh).unwrap().is_empty());
    assert_eq!(q.scripthash_balance(&sh).unwrap().confirmed, 0);
    assert_eq!(summary(&sh), vec![(txid1, 0)]);

    let sh = script_hash(&at_limit);
    let stats = q.scripthash_chain_stats(&sh).unwrap();
    assert_eq!(stats.tx_count, 1);
    assert_eq!((stats.funded_txo_count, stats.funded_txo_sum), (1, 3_0000));
    assert_eq!(q.scripthash_listunspent(&sh).unwrap().len(), 1);
    assert_eq!(q.scripthash_balance(&sh).unwrap().confirmed, 3_0000);
    assert_eq!(summary(&sh), vec![(txid1, 3_0000)]);
}

/// The genesis coinbase is not a coin and not an ordinary transaction.
/// Every scripthash view leaves it out, so Electrum never reports a
/// confirmed height-0 row (height 0 there means mempool). That holds while
/// its create is pending write-behind and after apply.
#[test]
fn sh_views_skip_the_genesis_coinbase() {
    let (_dir, q) = temp_query("sh-genesis-coinbase");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let genesis_txid = t0.tx.txid;
    let hash0 = h0.hash;
    q.commit_class_a_only(&h0, &[t0]).unwrap();
    let hfk0 = q.confirm_block(Height(0), &hash0).unwrap();
    let (h1, t1) = coinbase_block(1, hfk0, Some(hash0));
    let txid1 = t1.tx.txid;
    q.commit_class_a_only(&h1, &[t1]).unwrap();
    q.confirm_block(Height(1), &h1.hash).unwrap();
    let sh = script_hash(&[0x51]);
    assert!(!q.pending_sh_create_fks(&sh).is_empty(), "creates pending");
    assert_eq!(q.scripthash_history(&sh).unwrap().len(), 2, "unset: listed");

    q.set_genesis_coinbase_txid(genesis_txid);
    let check = |state: &str| {
        let rows = |filter: &HistoryFilter| -> Vec<([u8; 32], i64)> {
            q.scripthash_history_filtered(&sh, filter)
                .unwrap()
                .rows
                .iter()
                .map(|row| (row.txid, row.height))
                .collect()
        };
        let want = vec![(txid1, 1)];
        assert_eq!(rows(&HistoryFilter::open()), want, "{state}");
        assert_eq!(
            rows(&HistoryFilter::esplora_chain_page(None)),
            want,
            "{state}"
        );
        assert_eq!(
            rows(&HistoryFilter::height_window(0, Some(2))),
            want,
            "{state}"
        );
        let utxos = q.scripthash_listunspent(&sh).unwrap();
        assert_eq!(utxos.len(), 1, "{state}");
        assert_eq!((utxos[0].tx_hash, utxos[0].height), (txid1, 1), "{state}");
        assert_eq!(q.scripthash_balance(&sh).unwrap().confirmed, 50_0000_0000);
        let stats = q.scripthash_chain_stats(&sh).unwrap();
        assert_eq!(
            (stats.tx_count, stats.funded_txo_count, stats.funded_txo_sum),
            (1, 1, 50_0000_0000),
            "{state}"
        );
    };
    check("pending");
    q.release_index_writebehind(Height(1));
    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_indexed_through_height(), Some(1));
    assert!(q.pending_sh_create_fks(&sh).is_empty(), "creates durable");
    check("durable");
}

/// A torn scripthash slab found by the write-behind apply schedules a full
/// rebuild for the next start instead of a crash loop.
///
/// The apply is the single writer under `sh.appender`, so a framing fault it
/// reads is on disk, not a reader racing an append. The replay after a power
/// cut re-applies the jobs above `include_hwm`, which are the ones that tore.
#[test]
fn torn_scripthash_slab_on_apply_marks_a_rebuild() {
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
    let body = q.store.scripthash.ovf_file();
    body.set_logical_len(rbitcoin_store::file::FILE_HEADER_LEN as u64)
        .unwrap();
    let (hdr, tx) = coinbase_block(8, prev, parent);
    q.commit_class_a_only(&hdr, &[tx]).unwrap();
    q.confirm_block(Height(8), &hdr.hash).unwrap();
    q.apply_sh_pending()
        .expect("a torn slab degrades the index; it does not stop the appender");
    assert!(q.sh_degraded(), "the torn slab degrades the index");
    assert!(
        q.sh_degraded_marker_present(),
        "the next start wipes and rebuilds the index"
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

/// History reads the durable posting list, then a commit drops the RAM copy,
/// then history reads the pending list. That commit's creates stay in the
/// result once. A later read of the same script does not repeat them.
#[test]
fn sh_history_keeps_a_create_committed_between_the_lists() {
    let (_dir, q) = temp_query("sh-posting-gap");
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
    assert_eq!(
        q.store.scripthash.create_fks(&sh).unwrap().len(),
        1,
        "only the first create is durable"
    );
    assert_eq!(
        q.pending_sh_create_fks(&sh).len(),
        1,
        "the second create is still only in RAM"
    );

    struct ClearGap;
    impl Drop for ClearGap {
        fn drop(&mut self) {
            rbitcoin_query::scripthash::set_sh_posting_gap_for_test(None);
        }
    }
    let _clear = ClearGap;
    rbitcoin_query::scripthash::set_sh_posting_gap_for_test(Some(apply_sh_pending_in_posting_gap));

    let first = q.scripthash_history(&sh).unwrap();
    assert!(
        q.pending_sh_create_fks(&sh).is_empty(),
        "the gap commit dropped the RAM copy"
    );
    assert_eq!(
        q.store.scripthash.create_fks(&sh).unwrap().len(),
        2,
        "the gap commit appended the second create"
    );
    let mut want = vec![txid0, txid1];
    want.sort();
    let txids = |rows: &[rbitcoin_query::ScriptHashHistoryItem]| {
        let mut got: Vec<[u8; 32]> = rows.iter().map(|row| row.txid).collect();
        got.sort();
        got
    };
    assert_eq!(
        txids(&first),
        want,
        "creates committed between the two lists stay in that read"
    );
    let again = q.scripthash_history(&sh).unwrap();
    assert_eq!(txids(&again), want, "a later read does not duplicate them");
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

/// A flush error after the durable append must not leave that create in RAM.
/// The count is the durable list plus the pending list, so a leftover RAM
/// copy makes `scripthash_create_count` one high.
#[test]
fn sh_create_count_stays_single_when_include_hwm_advance_fails() {
    let (dir, q, sh, txid0, txid1) = sh_two_blocks("sh-hwm-fail");
    assert_eq!(q.pending_sh_create_fks(&sh).len(), 1);
    struct ClearFail;
    impl Drop for ClearFail {
        fn drop(&mut self) {
            rbitcoin_query::connect::set_sh_include_hwm_fail_for_test(false);
        }
    }
    let _clear = ClearFail;
    rbitcoin_query::connect::set_sh_include_hwm_fail_for_test(true);
    q.apply_sh_pending()
        .expect("a failed include_hwm advance degrades the index, it does not stop the appender");
    assert!(q.sh_degraded(), "the failed advance degrades the index");
    assert!(
        q.pending_sh_create_fks(&sh).is_empty(),
        "a failed include_hwm advance still drops the RAM copy"
    );
    let _ = (txid0, txid1);
    drop(dir);
}

/// A posting read that errors while the publish sequence moves tries again.
/// The second pass returns the creates. A stable sequence still returns the error.
#[test]
fn sh_history_retries_when_a_torn_posting_read_errors() {
    let (dir, q) = temp_query("sh-torn-posting");
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let txid0 = t0.tx.txid;
    let hash0 = h0.hash;
    q.commit_class_a_only(&h0, &[t0]).unwrap();
    q.confirm_block(Height(0), &hash0).unwrap();
    q.release_index_writebehind(Height(0));
    q.apply_sh_pending().unwrap();
    let sh = script_hash(&[0x51]);

    struct ClearGap;
    impl Drop for ClearGap {
        fn drop(&mut self) {
            rbitcoin_query::scripthash::set_sh_posting_gap_for_test(None);
        }
    }
    let _clear = ClearGap;
    rbitcoin_query::scripthash::set_sh_posting_gap_for_test(Some(torn_posting_read));
    let rows = q
        .scripthash_history(&sh)
        .expect("a torn posting read retries once the sequence moves");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].txid, txid0);
    drop(dir);
}

/// A torn strong bit inside the revalidation window must not shrink a good
/// tip. Restore runs against the pre-revalidation fence.
#[test]
fn open_restores_in_window_strong_before_revalidate() {
    let (dir, q) = temp_query("strong-open-order");
    let mut prev = Fk::NULL;
    let mut hash: Option<[u8; 32]> = None;
    for h in 0u32..8 {
        let (mut header, tx) = coinbase_block(h, prev, hash);
        // A real merkle root and genesis hash, so a reopen revalidates.
        header.merkle_root = tx.tx.txid;
        header.hash = rbitcoin_store::block_header_hash(
            header.version,
            &hash.unwrap_or([0u8; 32]),
            &header.merkle_root,
            header.timestamp,
            header.bits,
            header.nonce,
        );
        hash = Some(header.hash);
        prev = q.connect_block(Height(h), &header, &[tx]).unwrap();
    }
    let tip_tx = q.block_tx_fks(Height(7)).unwrap()[0];
    let write = rbitcoin_store::ClassCWrite::for_test();
    q.store().strong_tx.set_unstrong(&write, tip_tx).unwrap();
    q.store().strong_tx.flush().unwrap();
    assert!(!q.store().is_confirmed_strong(tip_tx).unwrap());
    drop(q);

    let q = Query::open_or_create_tiny(&dir).unwrap();
    assert_eq!(
        q.tip_height(),
        Some(Height(7)),
        "a torn in-window strong bit must not shrink the tip"
    );
    assert!(
        q.store().is_confirmed_strong(tip_tx).unwrap(),
        "open must restore the fence bit before revalidation"
    );
    drop(dir);
}
