//! Spend annotations lost after the tip seal must not make that output spendable.
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::OnceLock;

use bitcoin::hashes::Hash;
use bitcoin::{Amount, Block, BlockHash, Transaction, TxOut, Txid};
use rbitcoin_consensus::{ChainParams, ConsensusError, Milestone};
use rbitcoin_primitives::Height;
use rbitcoin_query::{accept_and_connect_block, ConfirmError, Query};
use rbitcoin_store::file::RawWrites as _;
use rbitcoin_store::spent_abs;

use super::{mine, spend_one};

struct MatureSpendSeed {
    _dir: rbitcoin_query::testutil::TempDir,
    params: ChainParams,
    ms: Milestone,
    maturity: u32,
    c1: Txid,
    c2: Txid,
    tip: BlockHash,
    tip_time: u32,
}

fn connect_next(
    q: &Query,
    params: &ChainParams,
    ms: Milestone,
    h: u32,
    tip: &mut BlockHash,
    tip_time: &mut u32,
    txs: Vec<Transaction>,
) -> Block {
    let b = mine(*tip, *tip_time + 600, h, txs);
    accept_and_connect_block(q, params, Height(h), &b, ms).unwrap();
    *tip = b.block_hash();
    *tip_time = b.header.time;
    b
}

fn connect_until(
    q: &Query,
    params: &ChainParams,
    ms: Milestone,
    tip: &mut BlockHash,
    tip_time: &mut u32,
    end_height: u32,
) {
    let start = q.tip_height().map(|h| h.0).unwrap_or(0);
    for h in (start + 1)..=end_height {
        connect_next(q, params, ms, h, tip, tip_time, Vec::new());
    }
}

fn mature_chain(
    label: &str,
    spend_index: bool,
    end_height: u32,
) -> (
    rbitcoin_query::testutil::TempDir,
    Query,
    ChainParams,
    Milestone,
    u32,
    Txid,
    Txid,
    BlockHash,
    u32,
) {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    if spend_index {
        q.set_spend_index(true);
    }
    let params = ChainParams::regtest();
    let ms = Milestone::NONE;
    let maturity = params.coinbase_maturity();
    let genesis = rbitcoin_consensus::testutil::regtest_genesis();
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, ms).unwrap();
    let mut tip = genesis.block_hash();
    let mut tip_time = genesis.header.time;
    let b1 = connect_next(&q, &params, ms, 1, &mut tip, &mut tip_time, Vec::new());
    let b2 = connect_next(&q, &params, ms, 2, &mut tip, &mut tip_time, Vec::new());
    let c1 = b1.txdata[0].compute_txid();
    let c2 = b2.txdata[0].compute_txid();
    connect_until(&q, &params, ms, &mut tip, &mut tip_time, end_height);
    (dir, q, params, ms, maturity, c1, c2, tip, tip_time)
}

fn mature_spend_seed() -> &'static MatureSpendSeed {
    static SEED: OnceLock<MatureSpendSeed> = OnceLock::new();
    SEED.get_or_init(|| {
        let params = ChainParams::regtest();
        let end_h = params.coinbase_maturity() + 2;
        let (dir, q, params, ms, maturity, c1, c2, tip, tip_time) =
            mature_chain("spend-durable-seed", true, end_h);
        drop(q);
        MatureSpendSeed {
            _dir: dir,
            params,
            ms,
            maturity,
            c1,
            c2,
            tip,
            tip_time,
        }
    })
}

fn open_mature_spend(
    label: &str,
) -> (
    rbitcoin_query::testutil::TempDir,
    Query,
    ChainParams,
    Milestone,
    u32,
    Txid,
    Txid,
    BlockHash,
    u32,
) {
    open_mature_chain(label, true)
}

fn open_mature_chain(
    label: &str,
    spend_index: bool,
) -> (
    rbitcoin_query::testutil::TempDir,
    Query,
    ChainParams,
    Milestone,
    u32,
    Txid,
    Txid,
    BlockHash,
    u32,
) {
    let seed = mature_spend_seed();
    let dir = rbitcoin_query::testutil::TempDir::labeled(label).unwrap();
    rbitcoin_store::testutil::copy_store_tree(seed._dir.path(), dir.path());
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    if spend_index {
        q.set_spend_index(true);
    }
    (
        dir,
        q,
        seed.params.clone(),
        seed.ms,
        seed.maturity,
        seed.c1,
        seed.c2,
        seed.tip,
        seed.tip_time,
    )
}

fn sealed_spend_chain() -> (
    rbitcoin_query::testutil::TempDir,
    Query,
    ChainParams,
    Milestone,
    u32,
    Txid,
    Block,
    u32,
) {
    let (dir, q, params, ms, maturity, c1, _c2, mut tip, tip_time) =
        open_mature_spend("spend-edge-loss");
    let h_spend = maturity + 3;
    let tx = spend_one(c1, Amount::from_sat(49_0000_0000));
    let mut next_time = tip_time;
    let block = connect_next(&q, &params, ms, h_spend, &mut tip, &mut next_time, vec![tx]);
    (dir, q, params, ms, h_spend, c1, block, tip_time)
}

fn reopen_spend_query(store: &Path) -> Query {
    let q = Query::open_or_create_tiny(store).unwrap();
    q.set_spend_index(true);
    q
}

fn write_store_bytes(store: &Path, rel: &str, off: u64, bytes: &[u8]) {
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .open(store.join(rel))
        .unwrap();
    f.seek(SeekFrom::Start(off)).unwrap();
    f.write_all(bytes).unwrap();
}

fn spend_slot_off(q: &Query, txid: Txid) -> u64 {
    let fk = q.tx_fk_by_txid(txid.as_byte_array()).unwrap().unwrap();
    q.store().tx_spent_range(fk).unwrap().0
}

fn spend_slot_abs(q: &Query, txid: Txid) -> u64 {
    spent_abs(spend_slot_off(q, txid), 0)
}

fn assert_prevout_spent<T>(res: Result<T, ConfirmError>, msg: &str) {
    let err = res.err().expect(msg);
    assert!(
        matches!(err, ConfirmError::Rules(ConsensusError::PrevoutSpent)),
        "{msg}: got {err}"
    );
}

fn assert_post_tip_fault(err: ConfirmError) {
    assert!(
        matches!(
            err,
            ConfirmError::Store(rbitcoin_store::StoreError::Corrupt(
                "injected fault after the tip commit"
            ))
        ),
        "{err}"
    );
}

fn assert_respend_rejected(
    q: &Query,
    params: &ChainParams,
    ms: Milestone,
    time: u32,
    txid: Txid,
    val_sat: u64,
    msg: &str,
) {
    let tip_h = q.tip_height().unwrap();
    let tip_hash = q.header_at_height(tip_h).unwrap().unwrap().1.hash;
    let respend = mine(
        BlockHash::from_byte_array(tip_hash),
        time,
        tip_h.0 + 1,
        vec![spend_one(txid, Amount::from_sat(val_sat))],
    );
    assert_prevout_spent(
        accept_and_connect_block(q, params, Height(tip_h.0 + 1), &respend, ms),
        msg,
    );
}

#[test]
fn zeroed_spend_slot_after_tip_seal_rejects_respend() {
    let (_dir, q, params, ms, _h_spend, c1, _block, tip_time) = sealed_spend_chain();
    assert!(q.is_outpoint_spent(c1.as_byte_array(), 0).unwrap());
    let abs = spend_slot_abs(&q, c1);
    let store = q.store().path().to_path_buf();
    drop(q);

    write_store_bytes(&store, "spent.body", abs, &[0u8; 8]);
    let _ = std::fs::remove_file(store.join(rbitcoin_store::SPEND_DURABLE_NAME));

    let q = reopen_spend_query(&store);
    let tip_h = q.tip_height().unwrap();
    let replayed = rbitcoin_query::replay_spend_annotations(&q).unwrap();
    assert_eq!(
        replayed, tip_h.0,
        "a missing marker replays every height above genesis"
    );
    assert_respend_rejected(
        &q,
        &params,
        ms,
        tip_time + 1_200,
        c1,
        48_0000_0000,
        "a sealed spend must stay spent after its slot is zeroed",
    );
}

/// [`sealed_spend_chain`] plus a block that spends its last coin, with the
/// block that creates that coin stored again under it: the stored input still
/// names the coin's first row. Returns the store, the consensus inputs, the
/// creating height and block, the coin and the tip's time.
fn coin_of_a_block_stored_again() -> (
    rbitcoin_query::testutil::TempDir,
    Query,
    ChainParams,
    Milestone,
    u32,
    Block,
    Txid,
    u32,
) {
    let (dir, q, params, ms, h_create, _c1, create, tip_time) = sealed_spend_chain();
    let coin = create.txdata[1].compute_txid();
    let (mut tip, mut time) = (create.block_hash(), tip_time + 600);
    let tx = spend_one(coin, Amount::from_sat(48_0000_0000));
    let spend = connect_next(&q, &params, ms, h_create + 1, &mut tip, &mut time, vec![tx]);
    let first = q.tx_fk_by_txid(coin.as_byte_array()).unwrap();
    for _ in 0..2 {
        q.disconnect_tip().unwrap();
    }
    let hash = create.block_hash().to_byte_array();
    assert!(q.clear_archived_body(&hash).unwrap());
    for (h, block) in [(h_create, &create), (h_create + 1, &spend)] {
        accept_and_connect_block(&q, &params, Height(h), block, ms).unwrap();
    }
    assert_ne!(q.tx_fk_by_txid(coin.as_byte_array()).unwrap(), first);
    (dir, q, params, ms, h_create, create, coin, time)
}

/// The replay marks the coin spent at the row the chain holds.
#[test]
fn replay_marks_a_coin_of_a_block_stored_again() {
    let (_dir, q, params, ms, _h, _create, coin, time) = coin_of_a_block_stored_again();
    let store = q.store().path().to_path_buf();
    drop(q);

    let q = reopen_spend_query(&store);
    assert!(rbitcoin_query::replay_spend_annotations(&q).unwrap() >= 2);
    assert_eq!(q.spenders(coin.as_byte_array(), 0).unwrap().len(), 1);
    let again = "a coin of a block stored again must stay spent after the replay";
    assert_respend_rejected(&q, &params, ms, time + 600, coin, 47_0000_0000, again);
}

/// Disconnecting the spending block frees the coin for another block, with
/// and without a restart and replay in between.
#[test]
fn disconnect_frees_a_coin_of_a_block_stored_again() {
    for restart in [false, true] {
        let (_dir, mut q, params, ms, h, create, coin, mut time) = coin_of_a_block_stored_again();
        if restart {
            let store = q.store().path().to_path_buf();
            drop(q);
            q = reopen_spend_query(&store);
            rbitcoin_query::replay_spend_annotations(&q).unwrap();
        }
        assert!(q.is_outpoint_spent(coin.as_byte_array(), 0).unwrap());
        q.disconnect_tip().unwrap();
        assert!(!q.is_outpoint_spent(coin.as_byte_array(), 0).unwrap());
        let mut tip = create.block_hash();
        let other = spend_one(coin, Amount::from_sat(47_0000_0000));
        connect_next(&q, &params, ms, h + 1, &mut tip, &mut time, vec![other]);
        let spenders = q.spenders(coin.as_byte_array(), 0).unwrap();
        assert_eq!(spenders.len(), 1, "restart {restart}");
    }
}

/// A matching last-6 window does not prove spends below it. With no marker
/// those spends were never device-flushed.
#[test]
fn missing_marker_replays_a_spend_below_the_tip_window() {
    let (_dir, q, params, ms, h_spend, c1, block, _tip_time) = sealed_spend_chain();
    let mut tip = block.block_hash();
    let mut tip_time = block.header.time;
    connect_until(
        &q,
        &params,
        ms,
        &mut tip,
        &mut tip_time,
        h_spend + rbitcoin_store::VERIFY_TIP_BLOCKS,
    );
    let abs = spend_slot_abs(&q, c1);
    let store = q.store().path().to_path_buf();
    drop(q);
    write_store_bytes(&store, "spent.body", abs, &[0u8; 8]);
    let _ = std::fs::remove_file(store.join(rbitcoin_store::SPEND_DURABLE_NAME));
    let q = reopen_spend_query(&store);
    let replayed = rbitcoin_query::replay_spend_annotations(&q).unwrap();
    assert!(
        replayed >= h_spend,
        "a missing marker must rewrite the spend below the tip window, replayed {replayed}"
    );
    assert_respend_rejected(
        &q,
        &params,
        ms,
        tip_time + 1_200,
        c1,
        48_0000_0000,
        "a spend below the tip window must stay spent when the marker is missing",
    );
}

/// No valid chain has a confirmed spender below its create's height. A
/// spend slot that names one is a store fault, not an unspent output.
#[test]
fn spender_below_its_create_height_is_corrupt() {
    let (_dir, q, params, ms, maturity, c1, c2, mut tip, mut tip_time) =
        open_mature_chain("spend-below-create", false);
    let early_spender = spend_one(c1, Amount::from_sat(49_0000_0000));
    let later_create = spend_one(c2, Amount::from_sat(49_0000_0000));
    let later_txid = later_create.compute_txid();
    for (h, tx) in [(maturity + 3, early_spender), (maturity + 4, later_create)] {
        connect_next(&q, &params, ms, h, &mut tip, &mut tip_time, vec![tx]);
    }
    let early_fk = q.tx_fk_by_txid(c1.as_byte_array()).unwrap().unwrap();
    let (multi, field, vin) = q.store().txs.get_output_spender_meta(early_fk, 0).unwrap();
    assert!(
        !field.is_null(),
        "the early spend is in the spend delta until a checkpoint folds it"
    );
    let flags = if multi {
        rbitcoin_store::output_flags::MULTI_SPENDER
    } else {
        0
    };
    let slot = rbitcoin_store::tx_table::encode_spent_slot(flags, field, vin).unwrap();
    assert_ne!(slot, [0u8; 8]);
    let to = spend_slot_abs(&q, later_txid);
    q.store().note_open_spend_slots(&[(to, slot)]).unwrap();
    q.store().checkpoint_spend_through(maturity + 4).unwrap();
    let store = q.store().path().to_path_buf();
    drop(q);

    let q = Query::open_or_create_tiny(&store).unwrap();
    let tip_h = q.tip_height().unwrap();
    let spend = mine(
        tip,
        tip_time + 600,
        tip_h.0 + 1,
        vec![spend_one(later_txid, Amount::from_sat(48_0000_0000))],
    );
    let err = accept_and_connect_block(&q, &params, Height(tip_h.0 + 1), &spend, ms)
        .expect_err("a slot naming a spender below the create must not read as unspent");
    assert!(
        matches!(
            &err,
            ConfirmError::Store(rbitcoin_store::StoreError::Corrupt(m))
                if m.starts_with("invariant:")
        ),
        "got {err}"
    );
    assert_eq!(q.tip_height(), Some(tip_h));
}

#[test]
fn confirms_past_eight_batches_wait_for_an_explicit_checkpoint() {
    let (_dir, q) = chain_at_height("spend-checkpoint", 9);
    let tip_h = q.header_at_height(Height(9)).unwrap().unwrap().1;
    let mut tip = BlockHash::from_byte_array(tip_h.hash);
    let mut tip_time = tip_h.timestamp;
    let params = ChainParams::regtest();
    let ms = Milestone::NONE;
    assert!(
        !q.store()
            .path()
            .join(rbitcoin_store::SPEND_DURABLE_NAME)
            .is_file(),
        "confirm must not publish the marker"
    );
    let h = q.store().spend_snapshot_height().unwrap();
    assert_eq!(h, 9);
    connect_next(&q, &params, ms, 10, &mut tip, &mut tip_time, Vec::new());
    assert_eq!(q.store().spend_snapshot_height(), Some(10));
    q.store().checkpoint_spend_through(h).unwrap();
    let raw = std::fs::read(q.store().path().join(rbitcoin_store::SPEND_DURABLE_NAME)).unwrap();
    assert_eq!(u32::from_le_bytes(raw[8..12].try_into().unwrap()), h);
    assert_eq!(u32::from_le_bytes(raw[12..16].try_into().unwrap()), h);
}

/// Y is archived in a rejected batch, so its spend of X's output is never
/// annotated and X's archive wave had no overlay for it. After X is
/// disconnected, the run `[X, Y]` has no archive plan. It must still write
/// the spend, or a later block can spend the same output again.
#[test]
fn rerun_without_archive_plan_annotates_a_spend_of_a_run_create() {
    let maturity = ChainParams::regtest().coinbase_maturity();
    let (_dir, q, params, ms, maturity, c1, _c2, mut tip, mut tip_time) =
        mature_chain("spend-rerun", false, maturity + 1);
    let hx = maturity + 2;
    let t = spend_one(c1, Amount::from_sat(49_0000_0000));
    let tid = t.compute_txid();
    let x = connect_next(&q, &params, ms, hx, &mut tip, &mut tip_time, vec![t]);

    let y = mine(
        x.block_hash(),
        x.header.time + 600,
        hx + 1,
        vec![spend_one(tid, Amount::from_sat(48_0000_0000))],
    );
    let z_bad = mine(
        y.block_hash(),
        y.header.time + 600,
        hx + 2,
        vec![spend_one(
            x.txdata[0].compute_txid(),
            Amount::from_sat(1_0000_0000),
        )],
    );
    let err = rbitcoin_query::confirm_wire_run(
        &q,
        &params,
        ms,
        &[(Height(hx + 1), y.clone()), (Height(hx + 2), z_bad)],
    )
    .expect_err("an immature coinbase spend must reject the batch");
    assert!(
        matches!(
            err,
            ConfirmError::Rules(ConsensusError::BadTx("coinbase immature"))
        ),
        "{err}"
    );
    assert_eq!(q.tip_height(), Some(Height(hx)));
    assert!(
        q.tx_fk_by_txid(y.txdata[1].compute_txid().as_byte_array())
            .unwrap()
            .is_some(),
        "Class A commits Y before structural rejects the batch"
    );

    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(hx - 1)));
    rbitcoin_query::confirm_wire_run(
        &q,
        &params,
        ms,
        &[(Height(hx), x), (Height(hx + 1), y.clone())],
    )
    .unwrap();
    assert_eq!(q.tip_height(), Some(Height(hx + 1)));
    assert!(
        q.is_outpoint_spent(tid.as_byte_array(), 0).unwrap(),
        "Y's spend of X's output must be on disk"
    );

    let respend = mine(
        y.block_hash(),
        y.header.time + 600,
        hx + 2,
        vec![spend_one(tid, Amount::from_sat(46_0000_0000))],
    );
    assert_prevout_spent(
        accept_and_connect_block(&q, &params, Height(hx + 2), &respend, ms),
        "an output spent at the tip must not be spent again",
    );
}

/// A stage after the tip commit fails, so Y is connected without its spend
/// annotation. The next block must not validate against that state.
#[test]
fn failed_post_tip_stage_does_not_let_the_next_block_respend() {
    let _gate = rbitcoin_consensus::script_pool::steal_test_gate();
    let maturity = ChainParams::regtest().coinbase_maturity();
    let (_dir, q, params, ms, maturity, c1, _c2, tip, tip_time) =
        mature_chain("spend-post-tip", false, maturity + 1);
    let hy = maturity + 2;
    let y = mine(
        tip,
        tip_time + 600,
        hy,
        vec![spend_one(c1, Amount::from_sat(49_0000_0000))],
    );
    q.fail_next_write_after_tip();
    assert_post_tip_fault(
        accept_and_connect_block(&q, &params, Height(hy), &y, ms)
            .expect_err("a stage after the tip commit fails"),
    );
    assert_eq!(q.tip_height(), Some(Height(hy)), "Class C committed Y");

    let respend = mine(
        y.block_hash(),
        y.header.time + 600,
        hy + 1,
        vec![spend_one(c1, Amount::from_sat(48_0000_0000))],
    );
    let err = accept_and_connect_block(&q, &params, Height(hy + 1), &respend, ms)
        .expect_err("an output Y spent must not be spent again");
    assert_eq!(q.tip_height(), Some(Height(hy)), "{err}");
    assert_prevout_spent::<()>(Err(err), "an output Y spent must not be spent again");
    assert!(q.is_outpoint_spent(c1.as_byte_array(), 0).unwrap());
    assert!(
        q.confirm_stats().take_window().spend_replay_ns > 0,
        "the replay is timed"
    );
}

/// A reorg drops the tip below the spend snapshot, and the reconnect fails
/// after its tip commit. The checkpoint must not publish the old snapshot
/// over the reconnected height, or the next open does not replay its spends.
#[test]
fn checkpoint_after_reorg_does_not_skip_the_reconnected_spends() {
    let _gate = rbitcoin_consensus::script_pool::steal_test_gate();
    let maturity = ChainParams::regtest().coinbase_maturity();
    let (_dir, q, params, ms, maturity, c1, _c2, mut tip, mut tip_time) =
        mature_chain("spend-reorg-snapshot", false, maturity + 1);
    let hy = maturity + 2;
    let orig_tip = tip;
    let orig_time = tip_time;
    connect_next(&q, &params, ms, hy, &mut tip, &mut tip_time, Vec::new());
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(hy - 1)));

    let y = mine(
        orig_tip,
        orig_time + 1_200,
        hy,
        vec![spend_one(c1, Amount::from_sat(49_0000_0000))],
    );
    q.fail_next_write_after_tip();
    assert_post_tip_fault(
        accept_and_connect_block(&q, &params, Height(hy), &y, ms)
            .expect_err("a stage after the tip commit fails"),
    );
    assert_eq!(q.tip_height(), Some(Height(hy)), "Class C committed Y");

    let q = std::sync::Arc::new(q);
    rbitcoin_query::SpendSync::spawn(std::sync::Arc::clone(&q)).shutdown();
    let store = q.store().path().to_path_buf();
    drop(q);

    let q = Query::open_or_create_tiny(&store).unwrap();
    rbitcoin_query::replay_spend_annotations(&q).unwrap();
    assert!(
        q.is_outpoint_spent(c1.as_byte_array(), 0).unwrap(),
        "open must replay Y's spend"
    );
    let respend = mine(
        y.block_hash(),
        y.header.time + 600,
        hy + 1,
        vec![spend_one(c1, Amount::from_sat(48_0000_0000))],
    );
    let err = accept_and_connect_block(&q, &params, Height(hy + 1), &respend, ms)
        .expect_err("an output Y spent must not be spent again");
    assert_eq!(q.tip_height(), Some(Height(hy)), "{err}");
    assert_prevout_spent::<()>(Err(err), "an output Y spent must not be spent again");
}

fn marker_heights(store: &Path) -> Option<(u32, u32)> {
    let buf = std::fs::read(store.join(rbitcoin_store::SPEND_DURABLE_NAME)).ok()?;
    if buf.len() != 16 {
        return None;
    }
    Some((
        u32::from_le_bytes(buf[8..12].try_into().unwrap()),
        u32::from_le_bytes(buf[12..16].try_into().unwrap()),
    ))
}

fn pay_many(prev: Txid, n: u32, each: Amount) -> Transaction {
    let outputs = (0..n)
        .map(|_| TxOut {
            value: each,
            script_pubkey: rbitcoin_consensus::testutil::op_true_script(),
        })
        .collect();
    rbitcoin_consensus::testutil::tx_v2(
        vec![rbitcoin_consensus::testutil::tx_in_max(prev, 0)],
        outputs,
    )
}

fn spend_vout(prev: Txid, vout: u32, val: Amount) -> Transaction {
    let mut tx = super::spend_one(prev, val);
    tx.input[0].previous_output.vout = vout;
    tx
}

/// The `spent.body` bytes at `abs`. The file is sparse: past its end it
/// holds zeroes.
fn read_slot(store: &Path, abs: u64) -> [u8; 8] {
    let mut f = std::fs::File::open(store.join("spent.body")).unwrap();
    if f.metadata().unwrap().len() < abs + 8 {
        return [0u8; 8];
    }
    f.seek(SeekFrom::Start(abs)).unwrap();
    let mut slot = [0u8; 8];
    f.read_exact(&mut slot).unwrap();
    slot
}

/// Two later blocks spend outputs on a full historical page. Readers see both
/// spends and the unspent neighbor before any checkpoint, and the page bytes
/// on `spent.body` stay the pre-spend image while the spends are in the delta.
/// A store this small never folds, so this does not pin the fold.
#[test]
fn historical_page_stays_unwritten_while_in_the_delta() {
    let (_dir, q, params, ms, maturity, c1, _c2, mut tip, mut tip_time) =
        open_mature_spend("spend-delta");
    let created = pay_many(c1, 512, Amount::from_sat(1_000));
    let created_id = created.compute_txid();
    connect_next(
        &q,
        &params,
        ms,
        maturity + 3,
        &mut tip,
        &mut tip_time,
        vec![created],
    );

    let off = spend_slot_off(&q, created_id);
    let abs0 = spent_abs(off, 0);
    let abs1 = spent_abs(off, 1);
    let abs_neighbor = spent_abs(off, 2);
    assert!(
        abs0 < 4096 && abs1 < 4096 && abs_neighbor < 4096,
        "the spent outputs must sit on the first full page, abs {abs0} {abs1}"
    );
    let store = q.store().path().to_path_buf();
    let before0 = read_slot(&store, abs0);
    let before1 = read_slot(&store, abs1);
    let before_n = read_slot(&store, abs_neighbor);
    assert_eq!(before0, [0u8; 8]);
    assert_eq!(before1, [0u8; 8]);

    let h0 = maturity + 4;
    let h1 = h0 + 1;
    connect_next(
        &q,
        &params,
        ms,
        h0,
        &mut tip,
        &mut tip_time,
        vec![spend_vout(created_id, 0, Amount::from_sat(900))],
    );
    connect_next(
        &q,
        &params,
        ms,
        h1,
        &mut tip,
        &mut tip_time,
        vec![spend_vout(created_id, 1, Amount::from_sat(900))],
    );

    assert!(q.is_outpoint_spent(created_id.as_byte_array(), 0).unwrap());
    assert!(q.is_outpoint_spent(created_id.as_byte_array(), 1).unwrap());
    assert!(!q.is_outpoint_spent(created_id.as_byte_array(), 2).unwrap());
    assert_eq!(
        read_slot(&store, abs0),
        before0,
        "a historical spend must not rewrite spent.body before the checkpoint"
    );
    assert_eq!(read_slot(&store, abs1), before1);
    assert_eq!(read_slot(&store, abs_neighbor), before_n);

    q.store().checkpoint_observed_spend().unwrap();
    assert_eq!(
        read_slot(&store, abs0),
        before0,
        "the publishing checkpoint leaves the body page for the next one"
    );
    assert_eq!(read_slot(&store, abs1), before1);
    assert!(q.is_outpoint_spent(created_id.as_byte_array(), 0).unwrap());
    connect_until(&q, &params, ms, &mut tip, &mut tip_time, h1 + 1);
    let mut header = [0u8; 16];
    std::fs::File::open(store.join("spent.body"))
        .unwrap()
        .read_exact(&mut header)
        .unwrap();
    for abs in [abs0, abs1] {
        write_store_bytes(&store, "spent.body", abs, &[0u8; 8]);
    }
    drop(q);
    let q = reopen_spend_query(&store);
    assert!(
        q.is_outpoint_spent(created_id.as_byte_array(), 0).unwrap(),
        "a zeroed body slot stays spent after reopen while the spend delta holds it"
    );
    assert!(q.is_outpoint_spent(created_id.as_byte_array(), 1).unwrap());
    assert!(!q.is_outpoint_spent(created_id.as_byte_array(), 2).unwrap());
    q.store().checkpoint_observed_spend().unwrap();
    let mut after = [0u8; 16];
    std::fs::File::open(store.join("spent.body"))
        .unwrap()
        .read_exact(&mut after)
        .unwrap();
    assert_eq!(
        after, header,
        "folding page 0 must not rewrite the spent.body file header"
    );
    assert_eq!(read_slot(&store, abs_neighbor), before_n);
    assert!(q.is_outpoint_spent(created_id.as_byte_array(), 0).unwrap());
    assert!(q.is_outpoint_spent(created_id.as_byte_array(), 1).unwrap());
}

/// A spend that does not survive disconnect does not reach `spent.body`. A
/// store this small never folds, so this pins the delta write path only.
#[test]
fn disconnected_historical_spend_is_not_folded() {
    let (_dir, q, params, ms, maturity, c1, _c2, mut tip, mut tip_time) =
        open_mature_spend("spend-page-hold");
    let created = pay_many(c1, 512, Amount::from_sat(1_000));
    let created_id = created.compute_txid();
    connect_next(
        &q,
        &params,
        ms,
        maturity + 3,
        &mut tip,
        &mut tip_time,
        vec![created],
    );

    let abs0 = spend_slot_abs(&q, created_id);
    assert!(abs0 < 4096);
    let store = q.store().path().to_path_buf();
    let before = read_slot(&store, abs0);

    connect_next(
        &q,
        &params,
        ms,
        maturity + 4,
        &mut tip,
        &mut tip_time,
        vec![spend_vout(created_id, 0, Amount::from_sat(900))],
    );
    assert!(q.is_outpoint_spent(created_id.as_byte_array(), 0).unwrap());
    q.disconnect_tip().unwrap();
    assert!(!q.is_outpoint_spent(created_id.as_byte_array(), 0).unwrap());
    q.store().checkpoint_observed_spend().unwrap();
    assert_eq!(
        read_slot(&store, abs0),
        before,
        "a disconnected historical spend must not be folded onto spent.body"
    );
}

/// Shrink `input.loc` so `keep` creates remain. Simulates a power loss that
/// published the Class A tail without the input high-water mark.
fn shrink_input_loc_hwm(store: &Path, keep: u64) {
    let logical = 16u64 + keep * 2;
    write_store_bytes(store, "input.loc", 8, &logical.to_le_bytes());
}

fn input_body_off(q: &Query, spend_fk: rbitcoin_primitives::Fk) -> u64 {
    let mut before = 0u64;
    for id in 1..spend_fk.0 {
        let (_, ins, _) = q.store().get_tx_full(rbitcoin_primitives::Fk(id)).unwrap();
        before += ins.len() as u64;
    }
    16 + before * 8
}

/// The input locator fell back below the sealed spend block. The barrier
/// syncs it before the seal, so only an older binary leaves this image:
/// open refuses and asks for a reindex rather than free the spend's number.
#[test]
fn short_input_hwm_below_the_sealed_tip_refuses() {
    let (_dir, q, _params, _ms, h_spend, _c1, _block, _tip_time) = sealed_spend_chain();
    assert_eq!(q.tip_height(), Some(Height(h_spend)));
    let store = q.store().path().to_path_buf();
    drop(q);
    shrink_input_loc_hwm(&store, u64::from(h_spend));
    match Query::open_or_create_tiny(&store) {
        Err(e) => assert!(e.to_string().contains("reindex"), "open returned {e}"),
        Ok(q) => panic!("open cut committed creates: tip {:?}", q.tip_height()),
    }
}

#[test]
fn zeroed_input_body_shrinks_and_is_not_a_coinbase() {
    let (_dir, q, _params, _ms, h_spend, c1, block, _tip_time) = sealed_spend_chain();
    let spend_fk = q
        .tx_fk_by_txid(block.txdata[1].compute_txid().as_byte_array())
        .unwrap()
        .unwrap();
    let off = input_body_off(&q, spend_fk);
    let store = q.store().path().to_path_buf();
    drop(q);
    write_store_bytes(&store, "input.body", off, &[0u8; 8]);

    let q = reopen_spend_query(&store);
    let tip_h = q.tip_height().unwrap();
    assert!(
        tip_h.0 < h_spend,
        "a coinbase-shaped edge on a non-coinbase shrinks the tip, got {}",
        tip_h.0
    );
    rbitcoin_query::replay_spend_annotations(&q).unwrap();
    assert_ne!(q.store().spend_annotated_through().unwrap(), Some(h_spend));
    assert!(
        !q.is_outpoint_spent(c1.as_byte_array(), 0).unwrap(),
        "the rolled-back spend must not leave the parent spent"
    );
}

#[test]
fn replay_rejects_coinbase_edge_on_a_non_coinbase() {
    let (_dir, q, _params, _ms, h_spend, _c1, block, _tip_time) = sealed_spend_chain();
    q.store().checkpoint_spend_through(h_spend - 1).unwrap();
    assert_eq!(
        q.store().spend_annotated_through().unwrap(),
        Some(h_spend - 1)
    );
    let spend_fk = q
        .tx_fk_by_txid(block.txdata[1].compute_txid().as_byte_array())
        .unwrap()
        .unwrap();
    let off = input_body_off(&q, spend_fk);
    let store = q.store().path().to_path_buf();
    write_store_bytes(&store, "input.body", off, &[0u8; 8]);
    let err = rbitcoin_query::replay_spend_annotations(&q).expect_err("replay must fail closed");
    assert!(
        matches!(
            err,
            ConfirmError::Store(rbitcoin_store::StoreError::Corrupt(_))
        ),
        "{err}"
    );
    assert_eq!(marker_heights(&store), Some((h_spend - 1, h_spend - 1)));
}

fn chain_at_height(label: &str, height: u32) -> (rbitcoin_query::testutil::TempDir, Query) {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    let params = ChainParams::regtest();
    let ms = Milestone::NONE;
    let genesis = rbitcoin_consensus::testutil::regtest_genesis();
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, ms).unwrap();
    let mut tip = genesis.block_hash();
    let mut tip_time = genesis.header.time;
    connect_until(&q, &params, ms, &mut tip, &mut tip_time, height);
    (dir, q)
}

#[test]
fn checkpoint_disconnect_before_gen_sample_does_not_publish() {
    let (_dir, q) = chain_at_height("spend-gen-gap", 2);
    q.store().checkpoint_spend_through(1).unwrap();
    let parent = q.header_at_height(Height(1)).unwrap().unwrap().1;
    let replacement = mine(
        BlockHash::from_byte_array(parent.hash),
        parent.timestamp + 600,
        2,
        Vec::new(),
    );
    let q = std::sync::Arc::new(q);
    let on_disconnect = std::sync::Arc::clone(&q);
    let on_sync = std::sync::Arc::clone(&q);
    rbitcoin_store::testutil::checkpoint_observed_spend_gap(
        q.store(),
        move |_store| {
            on_disconnect.disconnect_tip().unwrap();
        },
        move |_store| {
            accept_and_connect_block(
                &on_sync,
                &ChainParams::regtest(),
                Height(2),
                &replacement,
                Milestone::NONE,
            )
            .unwrap();
        },
    )
    .unwrap();
    assert_eq!(
        marker_heights(q.store().path()),
        Some((1, 1)),
        "a disconnect before the generation sample must not publish the replacement"
    );
}

#[test]
fn checkpoint_disconnect_inside_sync_does_not_publish() {
    let (_dir, q) = chain_at_height("spend-gen-reorg", 2);
    q.store().checkpoint_spend_through(1).unwrap();
    let parent = q.header_at_height(Height(1)).unwrap().unwrap().1;
    let replacement = mine(
        BlockHash::from_byte_array(parent.hash),
        parent.timestamp + 600,
        2,
        Vec::new(),
    );
    let q = std::sync::Arc::new(q);
    let during = std::sync::Arc::clone(&q);
    rbitcoin_store::testutil::checkpoint_spend_through_between(q.store(), 2, move |_store| {
        during.disconnect_tip().unwrap();
        accept_and_connect_block(
            &during,
            &ChainParams::regtest(),
            Height(2),
            &replacement,
            Milestone::NONE,
        )
        .unwrap();
    })
    .unwrap();
    assert_eq!(
        marker_heights(q.store().path()),
        Some((1, 1)),
        "a reorg inside the sync window must not publish 2"
    );
    assert_eq!(q.tip_height(), Some(Height(2)));
}

#[test]
fn checkpoint_append_above_snapshot_still_publishes() {
    let (_dir, q) = chain_at_height("spend-gen-append", 2);
    let h2 = q.header_at_height(Height(2)).unwrap().unwrap().1;
    let next = mine(
        BlockHash::from_byte_array(h2.hash),
        h2.timestamp + 600,
        3,
        Vec::new(),
    );
    let q = std::sync::Arc::new(q);
    let during = std::sync::Arc::clone(&q);
    rbitcoin_store::testutil::checkpoint_spend_through_between(q.store(), 2, move |_store| {
        accept_and_connect_block(
            &during,
            &ChainParams::regtest(),
            Height(3),
            &next,
            Milestone::NONE,
        )
        .unwrap();
    })
    .unwrap();
    assert_eq!(marker_heights(q.store().path()), Some((2, 2)));
    assert_eq!(q.tip_height(), Some(Height(3)));
}

#[test]
fn replay_keeps_a_full_open_directory_in_delta() {
    let (_dir, q) = chain_at_height("spend-replay-cap", 1);
    let _ = std::fs::remove_file(q.store().path().join(rbitcoin_store::SPEND_DURABLE_NAME));
    // Null spender field, vin 1. `keep` retains a null field, and the body
    // byte is not zero, so a fold is visible.
    let slot = [0u8, 0, 0, 0, 0, 0, 1, 0];
    let cap = rbitcoin_store::spend_delta::OPEN_EDGE_CAP;
    let last_page = 1 + (cap - 1) / 512;
    let end = (last_page + 1) * 4096;
    let count = q.store().txs.spent.count();
    q.store().txs.spent.body.set_logical_len(end).unwrap();
    q.store().txs.spent.truncate_body_to(count, end).unwrap();
    let mut batch = Vec::with_capacity(512);
    for n in 0..cap {
        let page = 1 + n / 512;
        let rel = n % 512;
        batch.push((page * 4096 + rel * 8, slot));
        if batch.len() == 512 {
            q.store().note_open_spend_slots(&batch).unwrap();
            batch.clear();
        }
    }
    if !batch.is_empty() {
        q.store().note_open_spend_slots(&batch).unwrap();
    }
    assert!(q.store().spend_checkpoint_early());
    rbitcoin_query::replay_spend_annotations(&q).unwrap();
    assert_eq!(q.store().txs.spend_log_slot(4096).unwrap(), Some(slot));
}

/// Connect X, whose second tx spends the first tx's output (an in-block
/// spend), optionally checkpoint, disconnect X, optionally checkpoint, then
/// connect the same X again. Returns whether that in-block output reads spent
/// and the error a block re-spending it gets.
fn in_block_spend_after_reconnect(
    label: &str,
    checkpoint_while_active: bool,
    checkpoint_after_disconnect: bool,
) -> (bool, Result<(), ConfirmError>) {
    let (_dir, q, params, ms, maturity, c1, _c2, mut tip, mut tip_time) = open_mature_spend(label);
    let hx = maturity + 3;
    let parent = spend_one(c1, Amount::from_sat(49_0000_0000));
    let pid = parent.compute_txid();
    let child = spend_one(pid, Amount::from_sat(48_0000_0000));
    let x = connect_next(
        &q,
        &params,
        ms,
        hx,
        &mut tip,
        &mut tip_time,
        vec![parent, child],
    );
    assert!(q.is_outpoint_spent(pid.as_byte_array(), 0).unwrap());

    // What a clean shutdown, the open replay, or the 10-minute
    // `rbtc-spend-sync` tick runs.
    if checkpoint_while_active {
        q.store().checkpoint_observed_spend().unwrap();
    }
    q.disconnect_tip().unwrap();
    if checkpoint_after_disconnect {
        q.store().checkpoint_observed_spend().unwrap();
    }
    accept_and_connect_block(&q, &params, Height(hx), &x, ms).unwrap();
    assert_eq!(q.tip_height(), Some(Height(hx)));
    let spent = q.is_outpoint_spent(pid.as_byte_array(), 0).unwrap();

    let respend = mine(
        x.block_hash(),
        x.header.time + 600,
        hx + 1,
        vec![spend_one(pid, Amount::from_sat(47_0000_0000))],
    );
    let res = accept_and_connect_block(&q, &params, Height(hx + 1), &respend, ms).map(|_| ());
    (spent, res)
}

/// A reconnect of an archived block notes its same-block spend again. A
/// checkpoint while X was active sealed that note into the spend delta,
/// and the checkpoint after the disconnect zeroed it. The output must still
/// read spent after X is back.
#[test]
fn reconnected_block_keeps_its_in_block_spend_across_checkpoints() {
    let (spent, res) = in_block_spend_after_reconnect("spend-inblock-reconnect", true, true);
    assert!(
        spent,
        "an output spent inside the reconnected block reads unspent"
    );
    assert_prevout_spent(
        res,
        "a block re-spending an in-block spent output must be rejected",
    );
}

/// The same sequence with either checkpoint left out keeps the spend.
fn assert_in_block_spend_kept(label: &str, before: bool, after: bool) {
    let (spent, res) = in_block_spend_after_reconnect(label, before, after);
    assert!(spent, "{label}: in-block spend lost");
    assert_prevout_spent(res, label);
}

#[test]
fn reconnected_block_in_block_spend_without_checkpoints() {
    assert_in_block_spend_kept("spend-inblock-none", false, false);
}

#[test]
fn reconnected_block_in_block_spend_checkpoint_while_active() {
    assert_in_block_spend_kept("spend-inblock-before", true, false);
}

#[test]
fn reconnected_block_in_block_spend_checkpoint_after_disconnect() {
    assert_in_block_spend_kept("spend-inblock-after", false, true);
}

/// A crash can leave a delta commit naming a spender whose block the
/// recovered tip no longer holds. Open drops that slot before anything is
/// appended, so a create that later takes the spender's fk is not read as
/// spending the output.
#[test]
fn open_drops_a_delta_spend_above_the_recovered_tip() {
    let (_dir, q, _params, _ms, h_spend, c1, _block, _tip_time) = sealed_spend_chain();
    let abs = spend_slot_abs(&q, c1);
    q.store().checkpoint_spend_through(h_spend).unwrap();
    assert!(
        q.store()
            .spend_directory_slot(abs)
            .unwrap()
            .is_some_and(|m| m != [0u8; 8]),
        "the checkpoint commits the spend to the delta"
    );
    q.store()
        .confirmed
        .disconnect_tip(&rbitcoin_store::ClassCWrite::new(), Height(h_spend))
        .unwrap();
    q.store().flush_confirmed_only().unwrap();
    let store = q.store().path().to_path_buf();
    drop(q);
    let q = Query::open_or_create_tiny(&store).unwrap();
    assert_eq!(q.tip_height(), Some(Height(h_spend - 1)));
    rbitcoin_query::replay_spend_annotations(&q).unwrap();
    assert_eq!(
        q.store().spend_directory_slot(abs).unwrap(),
        Some([0u8; 8]),
        "open must zero a delta spend whose spender is above the tip"
    );
    drop(q);
    let q = Query::open_or_create_tiny(&store).unwrap();
    assert_eq!(q.store().spend_directory_slot(abs).unwrap(), Some([0u8; 8]));
}

/// A crash that leaves no confirmed block at all still drops every delta
/// spend: each spender is above the empty tip.
#[test]
fn open_drops_delta_spends_when_no_block_is_left() {
    let (_dir, q, _params, _ms, h_spend, c1, _block, _tip_time) = sealed_spend_chain();
    let abs = spend_slot_abs(&q, c1);
    q.store().checkpoint_spend_through(h_spend).unwrap();
    assert!(q
        .store()
        .spend_directory_slot(abs)
        .unwrap()
        .is_some_and(|m| m != [0u8; 8]));
    for h in (0..=h_spend).rev() {
        q.store()
            .confirmed
            .disconnect_tip(&rbitcoin_store::ClassCWrite::new(), Height(h))
            .unwrap();
    }
    q.store().flush_confirmed_only().unwrap();
    let store = q.store().path().to_path_buf();
    drop(q);
    let q = Query::open_or_create_tiny(&store).unwrap();
    assert_eq!(q.tip_height(), None);
    rbitcoin_query::replay_spend_annotations(&q).unwrap();
    assert_eq!(
        q.store().spend_directory_slot(abs).unwrap(),
        Some([0u8; 8]),
        "open must zero a delta spend when no block is left"
    );
}

/// A dense page folds into the real `spent.body`, which stays sparse: Class
/// A wrote none of its bytes, and only the folded page takes disk. After a
/// reopen its spends read from `spent.body`, and a later spend on it reads
/// from the delta record over that page.
#[cfg(unix)]
#[test]
fn a_dense_page_folds_into_a_sparse_spent_body_and_reopens() {
    use std::os::unix::fs::MetadataExt;
    let (_dir, q, params, ms, maturity, c1, _c2, mut tip, mut tip_time) =
        open_mature_spend("spend-delta-sparse-fold");
    let mut h = maturity + 2;
    let mut connect = |txs: Vec<Transaction>| {
        h += 1;
        connect_next(&q, &params, ms, h, &mut tip, &mut tip_time, txs);
        h
    };
    // 1,200 outputs always cover one whole `spent.body` page.
    let each = Amount::from_sat(1_000_000);
    let a = pay_many(c1, 1_200, each);
    let a_txid = a.compute_txid();
    connect(vec![a]);
    let a_fk = q.tx_fk_by_txid(a_txid.as_byte_array()).unwrap().unwrap();
    let (off, _) = q.store().tx_spent_range(a_fk).unwrap();
    let page = off.div_ceil(4096) * 4096;
    let vout = |k: u64| ((page - off) / 8 + k) as u32;
    let spend_many = |ks: std::ops::Range<u64>| {
        rbitcoin_consensus::testutil::tx_v2(
            ks.clone()
                .map(|k| rbitcoin_consensus::testutil::tx_in_max(a_txid, vout(k)))
                .collect(),
            vec![rbitcoin_consensus::testutil::op_true_out(
                each.to_sat() * (ks.end - ks.start) - 10_000,
            )],
        )
    };
    let b = spend_many(0..300);
    let b_txid = b.compute_txid();
    let hb = connect(vec![b]);
    q.store().checkpoint_spend_through(hb).unwrap();
    let c = spend_many(400..401);
    let c_txid = c.compute_txid();
    let hc = connect(vec![c]);
    q.store().checkpoint_spend_through(hc).unwrap();
    let stats = q.store().txs.spend_delta_stats();
    assert!(stats.fold_records > 0, "{stats:?}");
    let abs = |k: u64| spent_abs(off, vout(k));
    assert_eq!(
        q.store().txs.spend_log_slot(abs(5)).unwrap(),
        None,
        "the folded page reads spent.body"
    );
    let store = q.store().path().to_path_buf();
    let published = q.store().txs.spent.body_published_len();
    let meta = std::fs::metadata(store.join("spent.body")).unwrap();
    assert!(
        meta.blocks() * 512 <= 2 * 4096 + 4096,
        "spent.body takes {} bytes on disk for a {published}-byte end",
        meta.blocks() * 512
    );
    drop(q);
    let q = Query::open_or_create_tiny(&store).unwrap();
    let b_fk = q.tx_fk_by_txid(b_txid.as_byte_array()).unwrap().unwrap();
    let c_fk = q.tx_fk_by_txid(c_txid.as_byte_array()).unwrap().unwrap();
    for k in [0u64, 5, 299] {
        let (_, field, vin) = q
            .store()
            .txs
            .get_output_spender_meta(a_fk, vout(k))
            .unwrap();
        assert_eq!((field, vin), (b_fk, k as u32), "vout at slot {k}");
    }
    let (_, field, _) = q
        .store()
        .txs
        .get_output_spender_meta(a_fk, vout(400))
        .unwrap();
    assert_eq!(field, c_fk);
    let (_, field, _) = q
        .store()
        .txs
        .get_output_spender_meta(a_fk, vout(350))
        .unwrap();
    assert!(field.is_null());
}

/// Spends Class A once wrote into `spent.body` are delta notes until a
/// checkpoint. A crash before one loses them from RAM, and open replay
/// writes them again: an in-block spend and a spend of an output created
/// one block earlier both read spent after reopen.
#[test]
fn replay_restores_in_block_and_recent_spends_after_a_crash() {
    let (_dir, q, params, ms, maturity, c1, c2, mut tip, mut tip_time) =
        open_mature_spend("spend-delta-replay-recent");
    let parent = pay_many(c1, 2, Amount::from_sat(10_0000_0000));
    let parent_txid = parent.compute_txid();
    let h1 = maturity + 3;
    connect_next(&q, &params, ms, h1, &mut tip, &mut tip_time, vec![parent]);
    let child = spend_vout(parent_txid, 0, Amount::from_sat(9_0000_0000));
    let in_block = pay_many(c2, 1, Amount::from_sat(10_0000_0000));
    let in_block_txid = in_block.compute_txid();
    let in_block_child = spend_vout(in_block_txid, 0, Amount::from_sat(9_0000_0000));
    connect_next(
        &q,
        &params,
        ms,
        h1 + 1,
        &mut tip,
        &mut tip_time,
        vec![child, in_block, in_block_child],
    );
    assert!(q.is_outpoint_spent(parent_txid.as_byte_array(), 0).unwrap());
    assert!(q
        .is_outpoint_spent(in_block_txid.as_byte_array(), 0)
        .unwrap());
    let store = q.store().path().to_path_buf();
    drop(q);
    let q = Query::open_or_create_tiny(&store).unwrap();
    assert!(
        q.store()
            .spend_annotated_through()
            .unwrap()
            .is_none_or(|a| a < h1 + 1),
        "no checkpoint covered the spends: replay must write them"
    );
    assert!(q.store().txs.spend_delta_stats().record_bytes == 0);
    rbitcoin_query::replay_spend_annotations(&q).unwrap();
    assert!(q.is_outpoint_spent(parent_txid.as_byte_array(), 0).unwrap());
    assert!(!q.is_outpoint_spent(parent_txid.as_byte_array(), 1).unwrap());
    assert!(q
        .is_outpoint_spent(in_block_txid.as_byte_array(), 0)
        .unwrap());
}

/// Past 50% of `spent.body` and three segments, a checkpoint reclaims a
/// segment once the marker covers it: its records fold into
/// `spent.body`, and those slots then read from the body. This test grows `spent.body` by hand, past what
/// Class A names, so it does not reopen; the log suite pins a fold across
/// one.
#[test]
fn checkpoint_folds_old_delta_segments_into_spent_body() {
    use rbitcoin_primitives::Fk;
    use rbitcoin_query::testutil::{header_with_merkle_marker, TempDir};
    use rbitcoin_store::spend_delta::Policy;
    use rbitcoin_store::ClassCWrite;

    let dir = TempDir::labeled("spend-delta-fold").unwrap();
    let store = rbitcoin_store::testutil::create_tiny_with_spend_policy(
        dir.path(),
        Policy {
            segment_cap: 16 * 1024,
            ..Policy::DEFAULT
        },
    );
    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    for h in 0..=1u32 {
        let hdr = header_with_merkle_marker(h, prev_fk, prev_hash, h as u8);
        prev_hash = Some(hdr.hash);
        prev_fk = store.put_header(&hdr).unwrap();
        store
            .confirmed
            .set(&ClassCWrite::new(), Height(h), prev_fk)
            .unwrap();
    }
    let slot = [0u8, 0, 0, 0, 0, 0, 1, 0];
    // Three 16 KiB segments of full-page records.
    let pages = 8u64;
    let end = (pages + 1) * 4096;
    let count = store.txs.spent.count();
    store.txs.spent.body.set_logical_len(end).unwrap();
    store.txs.spent.truncate_body_to(count, end).unwrap();
    let mut batch = Vec::with_capacity(512);
    for page in 1..=pages {
        for rel in 0..512u64 {
            batch.push((page * 4096 + rel * 8, slot));
        }
        store.note_open_spend_slots(&batch).unwrap();
        batch.clear();
    }
    store.checkpoint_spend_through(1).unwrap();
    assert_eq!(store.txs.spend_delta_stats().fold_records, 0);
    assert!(store.spend_annotated_through().unwrap().is_some());
    store.note_open_spend_slots(&[(4096 + 8, slot)]).unwrap();
    store.checkpoint_spend_through(1).unwrap();
    let stats = store.txs.spend_delta_stats();
    assert!(stats.fold_records > 0, "{stats:?}");
    let folded = (2..=pages)
        .map(|p| p * 4096)
        .find(|&abs| store.txs.spend_log_slot(abs).unwrap().is_none())
        .expect("a folded page reads spent.body");
    let published = store.txs.spent.body_published_len();
    let mut got = [0u8; 8];
    store
        .txs
        .spent
        .read_prefix_at_published(published, folded, 8, &mut got)
        .unwrap();
    assert_eq!(got, slot);
}

/// A same-block spend of a parent this batch's Class A appended knows its
/// slot without reading anything: the append gave its offset and the slot
/// is empty, since the published end only moves back at open. The block's
/// one slot read is its spend of the coinbase.
#[test]
fn a_same_block_spend_of_a_fresh_parent_reads_no_slot() {
    let (_dir, q, params, ms, maturity, c1, _c2, mut tip, mut tip_time) =
        open_mature_spend("spend-same-block-no-read");
    let hx = maturity + 3;
    let parent = pay_many(c1, 3, Amount::from_sat(16_0000_0000));
    let pid = parent.compute_txid();
    let child = spend_vout(pid, 1, Amount::from_sat(15_0000_0000));
    let x = mine(tip, tip_time + 600, hx, vec![parent, child]);
    let _ = q.confirm_stats().take_window();
    accept_and_connect_block(&q, &params, Height(hx), &x, ms).unwrap();
    let reads = q.confirm_stats().take_window().spend_meta_n;
    assert!(q.is_outpoint_spent(pid.as_byte_array(), 1).unwrap());
    assert!(!q.is_outpoint_spent(pid.as_byte_array(), 0).unwrap());
    assert!(!q.is_outpoint_spent(pid.as_byte_array(), 2).unwrap());
    assert_eq!(
        reads, 1,
        "slot reads for one coinbase spend and one in-block spend"
    );

    tip = x.block_hash();
    tip_time = x.header.time;
    let respend = mine(
        tip,
        tip_time + 600,
        hx + 1,
        vec![spend_vout(pid, 1, Amount::from_sat(14_0000_0000))],
    );
    assert_prevout_spent(
        accept_and_connect_block(&q, &params, Height(hx + 1), &respend, ms),
        "an output spent inside its own block must not be spent again",
    );
}

/// A parent created in an earlier block of this write batch has no spend
/// record yet. Its slot is empty, so structural does not read it. A parent
/// from before the batch still is read.
#[test]
fn a_same_batch_spend_of_an_earlier_block_skips_the_slot_read() {
    let (_dir, q, params, ms, maturity, c1, _c2, tip, tip_time) =
        open_mature_spend("spend-same-batch-no-read");
    let h_parent = maturity + 3;
    let parent = pay_many(c1, 1, Amount::from_sat(16_0000_0000));
    let pid = parent.compute_txid();
    let parent_block = mine(tip, tip_time + 600, h_parent, vec![parent]);
    let h_child = h_parent + 1;
    let child_block = mine(
        parent_block.block_hash(),
        parent_block.header.time + 600,
        h_child,
        vec![spend_vout(pid, 0, Amount::from_sat(15_0000_0000))],
    );

    let _ = q.confirm_stats().take_window();
    rbitcoin_query::confirm_wire_run(
        &q,
        &params,
        ms,
        &[
            (Height(h_parent), parent_block),
            (Height(h_child), child_block),
        ],
    )
    .unwrap();
    let reads = q.confirm_stats().take_window().spend_meta_n;
    assert!(q.is_outpoint_spent(c1.as_byte_array(), 0).unwrap());
    assert!(q.is_outpoint_spent(pid.as_byte_array(), 0).unwrap());
    assert_eq!(
        reads, 1,
        "one read for the coinbase; the in-batch parent is not read"
    );
}

/// A parent this batch is connecting again already has a spend slot. Freeze
/// keeps a multi-list there. Structural must read it, or the reconnect
/// writes a sole spender over that list.
#[test]
fn a_reconnected_cross_block_spend_keeps_its_multi_list() {
    let (_dir, q, params, ms, h_parent, _c1, parent_block, _tip_time) = sealed_spend_chain();
    let pid = parent_block.txdata[1].compute_txid();
    let mut tip = parent_block.block_hash();
    let mut tip_time = parent_block.header.time;
    let h_child = h_parent + 1;
    let child = spend_one(pid, Amount::from_sat(48_0000_0000));
    let cid = child.compute_txid();
    let child_block = connect_next(
        &q,
        &params,
        ms,
        h_child,
        &mut tip,
        &mut tip_time,
        vec![child],
    );

    let parent_fk = q.tx_fk_by_txid(pid.as_byte_array()).unwrap().unwrap();
    let child_fk = q.tx_fk_by_txid(cid.as_byte_array()).unwrap().unwrap();
    q.disconnect_tip().unwrap();
    q.disconnect_tip().unwrap();

    let abs = spend_slot_abs(&q, pid);
    let leftover = rbitcoin_primitives::Fk(50_000);
    let older = q
        .store()
        .spenders
        .append(leftover, 0, rbitcoin_primitives::Fk::NULL)
        .unwrap();
    let head = q.store().spenders.append(child_fk, 0, older).unwrap();
    let slot = rbitcoin_store::tx_table::encode_spent_slot(
        rbitcoin_store::output_flags::MULTI_SPENDER,
        head,
        0,
    )
    .unwrap();
    q.store().note_open_spend_slots(&[(abs, slot)]).unwrap();

    let _ = q.confirm_stats().take_window();
    rbitcoin_query::confirm_wire_run(
        &q,
        &params,
        ms,
        &[
            (Height(h_parent), parent_block),
            (Height(h_child), child_block),
        ],
    )
    .unwrap();
    let (multi, field, _) = q.store().txs.get_output_spender_meta(parent_fk, 0).unwrap();
    assert!(multi, "reconnect wrote a sole spender over the multi-list");
    let mut cur = field;
    let mut members = Vec::new();
    while cur.get().is_some() {
        let (sfk, vin, next) = q.store().spenders.get(cur).unwrap();
        members.push((sfk, vin));
        cur = next;
    }
    assert!(
        members.contains(&(child_fk, 0)),
        "multi-list lost the reconnected spender: {members:?}"
    );
    assert!(
        members.contains(&(leftover, 0)),
        "multi-list lost the spender that was not in this reconnect: {members:?}"
    );
    assert_eq!(
        q.confirm_stats().take_window().spend_meta_n,
        2,
        "the coinbase spend and the reconnected parent slot are both read"
    );
}

fn spent_body_slot(store: &Path, abs: u64) -> [u8; 8] {
    let mut f = std::fs::File::open(store.join("spent.body")).unwrap();
    let mut buf = [0u8; 8];
    f.seek(SeekFrom::Start(abs)).unwrap();
    let n = f.read(&mut buf).unwrap();
    if n < 8 {
        buf = [0u8; 8];
    }
    buf
}

fn restore_delta_and_assert_replayed_respend(
    store: &Path,
    snap: &Path,
    kept_txid: Option<Txid>,
    missing_txid: Txid,
    respend: (u32, u64),
    msgs: (&str, &str, &str),
) {
    let params = ChainParams::regtest();
    let ms = Milestone::NONE;
    let delta = store.join(rbitcoin_store::spend_delta::SPEND_DELTA_DIR);
    std::fs::remove_dir_all(&delta).unwrap();
    rbitcoin_store::testutil::copy_store_tree(snap, &delta);
    let q = reopen_spend_query(store);
    let replayed = rbitcoin_query::replay_spend_annotations(&q).unwrap();
    assert!(replayed >= 1, "{}, replayed {replayed}", msgs.0);
    if let Some(kept) = kept_txid {
        assert!(
            q.is_outpoint_spent(kept.as_byte_array(), 0).unwrap(),
            "the spend inside the older delta stays spent"
        );
    }
    assert!(
        q.is_outpoint_spent(missing_txid.as_byte_array(), 0)
            .unwrap(),
        "{}",
        msgs.1
    );
    assert_respend_rejected(&q, &params, ms, respend.0, missing_txid, respend.1, msgs.2);
    drop(q);

    let q = reopen_spend_query(store);
    assert_eq!(
        rbitcoin_query::replay_spend_annotations(&q).unwrap(),
        0,
        "the repaired commit tip covers the marker"
    );
}

/// An older `spent.delta` beside a newer `spend_durable` must not make the
/// spends in between look unspent. The next open rewrites that gap once.
#[test]
fn stale_delta_behind_the_marker_rejects_the_respend() {
    let (dir, q, params, ms, maturity, c1, c2, mut tip, mut tip_time) =
        open_mature_spend("spend-delta-gap");
    let h1 = maturity + 3;
    connect_next(
        &q,
        &params,
        ms,
        h1,
        &mut tip,
        &mut tip_time,
        vec![spend_one(c1, Amount::from_sat(49_0000_0000))],
    );
    q.store().checkpoint_spend_through(h1).unwrap();
    let store = q.store().path().to_path_buf();
    let snap = dir.path().join("delta-h1");
    rbitcoin_store::testutil::copy_store_tree(
        &store.join(rbitcoin_store::spend_delta::SPEND_DELTA_DIR),
        &snap,
    );

    let h2 = h1 + 1;
    connect_next(
        &q,
        &params,
        ms,
        h2,
        &mut tip,
        &mut tip_time,
        vec![spend_one(c2, Amount::from_sat(49_0000_0000))],
    );
    q.store().checkpoint_spend_through(h2).unwrap();
    assert!(q.is_outpoint_spent(c2.as_byte_array(), 0).unwrap());
    assert_eq!(
        spent_body_slot(&store, spend_slot_abs(&q, c2)),
        [0u8; 8],
        "the later spend must live in the delta, not spent.body"
    );
    drop(q);

    restore_delta_and_assert_replayed_respend(
        &store,
        &snap,
        Some(c1),
        c2,
        (tip_time + 1_200, 48_0000_0000),
        (
            "a marker ahead of the delta commit replays the gap",
            "the spend missing from the older delta is rewritten",
            "a spend the stale delta omitted must stay spent",
        ),
    );
}

/// Blocks with no spends still move the marker. The commit records that tip,
/// so the next open does not replay the tail.
#[test]
fn spend_free_tail_does_not_replay_on_open() {
    let (_dir, q, params, ms, h_spend, c1, block, mut tip_time) = sealed_spend_chain();
    q.store().checkpoint_spend_through(h_spend).unwrap();
    let mut tip = block.block_hash();
    let end = h_spend + 3;
    connect_until(&q, &params, ms, &mut tip, &mut tip_time, end);
    q.store().checkpoint_spend_through(end).unwrap();
    let store = q.store().path().to_path_buf();
    drop(q);

    let q = reopen_spend_query(&store);
    assert_eq!(
        rbitcoin_query::replay_spend_annotations(&q).unwrap(),
        0,
        "a spend-free tail is already covered by the commit tip"
    );
    assert_respend_rejected(
        &q,
        &params,
        ms,
        tip_time + 600,
        c1,
        48_0000_0000,
        "the earlier spend stays spent",
    );
}

/// Disconnect, then a copy, then a replacement spend at or below the old
/// ring tip. The copy has to already carry the lowered tip, or open replays
/// only above that tip and accepts the respend.
#[test]
fn reorg_below_the_ring_replays_the_replacement_spend() {
    let (dir, q, params, ms, maturity, _c1, c2, parent, parent_time) =
        open_mature_spend("spend-delta-reorg");
    let h_old = maturity + 3;
    let spent_old = mine(
        parent,
        parent_time + 600,
        h_old,
        vec![spend_one(c2, Amount::from_sat(49_0000_0000))],
    );
    accept_and_connect_block(&q, &params, Height(h_old), &spent_old, ms).unwrap();
    q.store().checkpoint_spend_through(h_old).unwrap();
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(h_old - 1)));

    let store = q.store().path().to_path_buf();
    let snap = dir.path().join("delta-after-disconnect");
    rbitcoin_store::testutil::copy_store_tree(
        &store.join(rbitcoin_store::spend_delta::SPEND_DELTA_DIR),
        &snap,
    );

    let spent_new = mine(
        parent,
        parent_time + 1_200,
        h_old,
        vec![spend_one(c2, Amount::from_sat(48_0000_0000))],
    );
    accept_and_connect_block(&q, &params, Height(h_old), &spent_new, ms).unwrap();
    let h_next = h_old + 1;
    let extra = mine(
        spent_new.block_hash(),
        spent_new.header.time + 600,
        h_next,
        Vec::new(),
    );
    accept_and_connect_block(&q, &params, Height(h_next), &extra, ms).unwrap();
    q.store().checkpoint_spend_through(h_next).unwrap();
    assert!(q.is_outpoint_spent(c2.as_byte_array(), 0).unwrap());
    drop(q);

    restore_delta_and_assert_replayed_respend(
        &store,
        &snap,
        None,
        c2,
        (extra.header.time + 600, 47_0000_0000),
        (
            "the replacement spend is at or below the pre-disconnect ring",
            "the replacement spend missing from the copied delta is rewritten",
            "a replacement spend the copied delta omitted must stay spent",
        ),
    );
}

fn commit_generation_and_tip(store: &Path) -> (u32, Option<u32>) {
    let raw = std::fs::read(
        store
            .join(rbitcoin_store::spend_delta::SPEND_DELTA_DIR)
            .join(rbitcoin_store::spend_delta::SPEND_DELTA_COMMIT_NAME),
    )
    .unwrap();
    let generation = u32::from_le_bytes(raw[8..12].try_into().unwrap());
    let ring_len = u32::from_le_bytes(raw[20..24].try_into().unwrap()) as usize;
    let tip = (ring_len > 0).then(|| {
        let at = 80 + (ring_len - 1) * 8 + 4;
        u32::from_le_bytes(raw[at..at + 4].try_into().unwrap())
    });
    (generation, tip)
}

/// More disconnects than the ring holds must not publish a generation each.
/// That fills the ring and makes every later disconnect read every page.
#[test]
fn a_deep_reorg_does_not_publish_a_spend_generation_per_block() {
    let (_dir, q, _params, _ms, h_spend, c1, _block, _tip_time) = sealed_spend_chain();
    q.store().checkpoint_spend_through(h_spend).unwrap();
    let store = q.store().path().to_path_buf();
    let (before, _) = commit_generation_and_tip(&store);
    let abs = spend_slot_abs(&q, c1);
    // The ring holds eight generations. One past that is the full-page scan.
    let blocks = 9u32;
    for _ in 0..blocks {
        q.disconnect_tip().unwrap();
    }
    let now = q.tip_height().unwrap().0;
    assert_eq!(now, h_spend - blocks);
    let (after, tip_after) = commit_generation_and_tip(&store);
    assert_eq!(
        after, before,
        "each disconnect published a generation ({before} -> {after})"
    );
    assert_eq!(
        tip_after,
        Some(now),
        "the ring tip has to fall with the chain"
    );
    let stale = q.store().spend_directory_slot(abs).unwrap();
    assert!(
        stale.is_some_and(|slot| slot != [0u8; 8]),
        "the disconnected spend stays until the next checkpoint, got {stale:?}"
    );
    q.store().checkpoint_spend_through(now).unwrap();
    let cleared = q.store().spend_directory_slot(abs).unwrap();
    assert_eq!(
        cleared,
        Some([0u8; 8]),
        "the checkpoint drops the spend that left the chain"
    );
}
