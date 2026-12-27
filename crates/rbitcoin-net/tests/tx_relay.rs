use crate::Admit;
use crate::Mine;
use bitcoin::absolute::LockTime;
use bitcoin::hashes::Hash;
use bitcoin::{Amount, OutPoint, ScriptBuf, Transaction, TxOut, Txid, Wtxid};
use rbitcoin_consensus::testutil::{
    op_true_out, op_true_script, regtest_genesis, seal_merkle, tx_in, tx_in_out, tx_in_out_rbf,
    tx_in_rbf, tx_out, tx_v2,
};
use rbitcoin_mempool::{
    fee_at_target_sat_kvb, AcceptError, ChainPrevout, Coin, CoreDatTx, CoreMempoolDat, UtxoProvider,
};
use rbitcoin_net::fee_history::HistoricalFeeBlock;
use rbitcoin_net::fee_history_file;
use rbitcoin_net::send_queue::peer_out_channel;
use rbitcoin_net::tx_relay::parent_req::{InvSource, ParentNote};
use rbitcoin_net::tx_relay::*;
use rbitcoin_net::{joined_read_once, BroadcastReject, HoldWait, ReadRefused};
use rbitcoin_primitives::Height;
use rbitcoin_query::Query;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bitcoin::transaction::Version;
use bitcoin::{Sequence, TxIn, Witness};

pub(super) fn block_on_test<T>(fut: impl std::future::Future<Output = T>) -> T {
    block_on(fut)
}

/// Held by a test that captures the log of `rbtc-off-pool`. The capture is
/// per thread and that thread is shared by every test in the process, so two
/// captures at once would drain each other's lines. A test that does not
/// capture still logs there: look for lines that name the test's own tx.
pub(crate) static OFF_POOL_LOG: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn block_on<T>(fut: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(fut)
}

/// Runs `prepare_admit_only` + script check + `commit_sampled_inner` with
/// a caller-supplied `UtxoProvider`. Used only by white-box coin-recheck tests
/// (`ProbeUtxo`, `ReorgBeforeCommit`) after the sync admission mirror was deleted.
fn accept_with_custom_utxo(
    hub: &MempoolHub,
    tx: &Transaction,
    utxo: &impl UtxoProvider,
    origin: TxOrigin,
) -> Result<rbitcoin_mempool::AcceptResult, AcceptError> {
    let t0 = Instant::now();
    let mut stages = rbitcoin_mempool::AcceptStageUs::default();
    let mut lock_us = 0u64;
    let spec = AdmitSpec {
        report_orphans: true,
        fee_delta: rbitcoin_mempool::IncomingDelta::FromSnapshot,
        time_prepare_lock: false,
        min_relay: None,
        waive: matches!(origin, TxOrigin::Relay(Some(_))),
        sibling_eviction: rbitcoin_mempool::SiblingEviction::On,
        replacement: rbitcoin_mempool::Replacement::Priced,
    };
    let prep = hub.prepare_admit_only(tx, utxo, spec, None, &mut stages, &mut lock_us)?;
    let t_script = Instant::now();
    let verified =
        rbitcoin_consensus::verify_tx_scripts_rules(prep.prevouts.clone(), tx.clone(), prep.rules);
    let script_us = t_script.elapsed().as_micros() as u64;
    let prep = MempoolHub::apply_script_admit(tx, prep, verified, script_us, &spec, &mut stages)?;
    let (committed, us, dirty, _) = hub.commit_sampled_inner(
        tx,
        prep,
        utxo,
        origin,
        rbitcoin_net::tx_relay::AdmitUnbroadcast::Skip,
        rbitcoin_net::tx_relay::CommitTrim::Immediate,
        stages,
        lock_us,
        t0,
    );
    dirty.persist_in(hub);
    match committed.result {
        Ok(r) => Ok(r),
        Err(e) => hub.finish_accept_err(us, e),
    }
}

pub(crate) fn tmp() -> rbitcoin_store::testutil::TempDir {
    rbitcoin_store::testutil::TempDir::labeled("txrelay").unwrap()
}

fn tiny_hub() -> (rbitcoin_query::testutil::TempDir, Arc<MempoolHub>) {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("txrelay");
    let hub = MempoolHub::open(dir.join("mp"), Arc::new(q)).unwrap();
    (dir, hub)
}

/// Recent-reject filtering/rolling cap and pure fee/cluster helper boundaries.
#[test]
fn recent_rejects_and_pure_fee_helper_edges() {
    assert!(is_hard_recent_reject(&AcceptError::Script(
        "mandatory-script-verify-flag".into()
    )));

    // Recent rejects roll oldest out past RECENT_REJECTS_MAX instead of refusing.
    let (_dir, hub) = tiny_hub();
    let w = |i: u32| {
        let mut b = [0x5au8; 32];
        b[..4].copy_from_slice(&i.to_le_bytes());
        Wtxid::from_byte_array(b)
    };
    for i in 0..5_000 {
        hub.note_recent_reject(w(i));
    }
    assert!(hub.try_recent_reject(&w(4_999)));
    assert!(hub.try_recent_reject(&w(0)));
    let cap = rbitcoin_net::tx_relay::RECENT_REJECTS_MAX as u32;
    for i in 5_000..cap + 1 {
        hub.note_recent_reject(w(i));
    }
    assert!(!hub.try_recent_reject(&w(0)));
    assert!(hub.try_recent_reject(&w(1)));
    assert!(hub.try_recent_reject(&w(cap)));

    // Fullness decile, fee-history scan exhaustion, package slot, and default cluster caps.
    for (v, dec) in [(0.0, 0), (0.15, 1), (0.99, 9), (1.0, 10)] {
        assert_eq!(fullness_decile(v), dec);
    }
    assert!(fee_history_scan_exhausted(50, 100, Some(0)));
    assert!(!fee_history_scan_exhausted(100, 100, Some(0)));
    assert!(!fee_history_scan_exhausted(50, 100, Some(3)));
    assert!(package_full_slot(true, true));
    assert!(!package_full_slot(true, false));
    assert!(!package_full_slot(false, true));
    assert_eq!(
        MempoolHub::default_cluster_limits(),
        (
            rbitcoin_mempool::MAX_CLUSTER_COUNT as u32,
            rbitcoin_mempool::MAX_CLUSTER_VSIZE,
        )
    );
}

/// Fee readiness logs once per decile code, history progress waits 10 s,
/// target 2 uses the 2-block curve point, and smart-fee target 1 maps to 2
/// until flow fullness reaches 1.0.
#[test]
fn fee_readiness_progress_logging_and_smart_fee_targets() {
    let (_dir, hub) = tiny_hub();

    // 1. Readiness logs once per code.
    let history = HashMap::from([(2u32, Some(1u64)), (3u32, None)]);
    rbitcoin_log::capture_logs(true);
    hub.log_fee_readiness(3, &history);
    let first = rbitcoin_log::take_logs();
    hub.log_fee_readiness(3, &history);
    let second = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(
        hub.fee_readiness.load(Ordering::Relaxed),
        3 * (1u32 << 16) + 1
    );
    assert!(first.iter().any(|(_, line)| line.contains("fee estimates")));
    assert!(second
        .iter()
        .all(|(_, line)| !line.contains("fee estimates")));

    // 2. Fee history progress is due at >=10 s; sub-10 s backfill logs nothing.
    assert!(!fee_progress_due(Duration::from_secs(9)));
    assert!(fee_progress_due(Duration::from_secs(10)));
    assert!(fee_progress_due(Duration::from_secs(11)));
    let stats = FeeHistoryBackfillStats::default();
    let started = Instant::now();
    let mut last = started;
    rbitcoin_log::capture_logs(true);
    MempoolHub::log_fee_history_progress(&stats, &mut last);
    let lines = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(last, started);
    assert!(lines
        .iter()
        .all(|(_, line)| !line.contains("fee history preload progress")));

    // 3. Target 2 uses the depth-2 curve point; smart-fee target 1 maps to 2 until fullness == 1.0.
    let rates: Vec<Option<u64>> = FEE_SNAPSHOT_DEPTHS
        .iter()
        .enumerate()
        .map(|(i, _)| Some(10_000 - i as u64 * 100))
        .collect();
    let at = |t| fee_at_target_sat_kvb(FEE_SNAPSHOT_DEPTHS, &rates, t);
    let mut snap = FeeSnapshot::empty(Instant::now());
    snap.depth_rates_sat_kvb = rates.clone();
    hub.fee_dirty.store(false, Ordering::Release);
    hub.fee_snapshot.store(Arc::new(snap));
    let one = hub.estimate_fee_btc_per_kb(1);
    let two = hub.estimate_fee_btc_per_kb(2);
    let expect = at(2).unwrap() as f64 / 100_000_000.0;
    assert!((two - expect).abs() < 1e-12, "two={two} expect={expect}");
    assert!((one - two).abs() > 1e-12);

    for (fullness, one_as) in [(0.0, 2), (0.99, 2), (1.0, 1)] {
        let mut snap = FeeSnapshot::empty(Instant::now());
        snap.depth_rates_sat_kvb = rates.clone();
        snap.flow_fullness = fullness;
        hub.fee_dirty.store(false, Ordering::Release);
        hub.fee_snapshot.store(Arc::new(snap));
        assert_eq!(
            hub.estimate_smart_fee_sat_kvb(1),
            (one_as, at(one_as)),
            "fullness {fullness}"
        );
        assert_eq!(hub.estimate_smart_fee_sat_kvb(2), (2, at(2)));
        assert_eq!(hub.estimate_smart_fee_sat_kvb(6), (6, at(6)));
    }
}

/// A mark that lands while a refresh waits on the pool lock is a change the
/// refresh may not read. Each refresh runs against a held write lock. Once it
/// has taken the mark it entered with, a new mark lands, then the lock drops.
/// The new mark must still be set when that refresh returns.
#[test]
fn snapshot_mark_during_refresh_stays_dirty() {
    let (_dir, hub) = tiny_hub();
    let hub: &MempoolHub = &hub;
    type Refresh<'a> = (&'a str, &'a std::sync::atomic::AtomicBool, fn(&MempoolHub));
    let refreshes: [Refresh; 2] = [
        ("fee", &hub.fee_dirty, MempoolHub::refresh_fee_snapshot),
        ("tx", &hub.tx_snap_dirty, MempoolHub::refresh_tx_snapshot),
    ];
    for (name, dirty, refresh) in refreshes {
        hub.mark_fee_dirty();
        std::thread::scope(|s| {
            let pool = hub.lock_write();
            let run = s.spawn(|| refresh(hub));
            let t0 = Instant::now();
            while dirty.load(Ordering::Acquire) && t0.elapsed() < Duration::from_secs(10) {
                std::thread::sleep(Duration::from_millis(1));
            }
            assert!(
                !dirty.load(Ordering::Acquire),
                "{name}: the refresh did not take its mark before reading the pool"
            );
            hub.mark_fee_dirty();
            drop(pool);
            run.join().unwrap();
        });
        assert!(
            dirty.load(Ordering::Acquire),
            "{name}: a mark made during the refresh was erased"
        );
    }
}

/// `expire_stale` drops aged entries without a new accept, preserves original
/// accept times/expiry across reopen (with fresh relay sequence), and
/// `try_expire_stale` skips while `relay_index` is locked.
#[test]
fn expire_stale_reopen_and_relay_index_lock_skip() {
    let (_store, q, cbs) = pad_cbs(3);
    let spk = || op_true_script();

    // 1. Direct expiry without a new accept.
    let (_dir1, hub) = open_relay_hub(Arc::clone(&q));
    let tx = spend_true(cbs[0], 1_000, spk());
    let tid = tx.compute_txid();
    hub.admit(&tx).expect("admit");
    assert_eq!(hub.live_count(), 1);
    hub.set_expiry_hours(1);
    hub.note_mock_now(hub.relay_now_secs() + 3600 + 5);
    assert_eq!(hub.expire_stale(), 1);
    assert_eq!(hub.live_count(), 0);
    assert!(!hub.contains(&tid));

    // 2. Reopen preserves accept_time, sets accept_height to open tip, assigns fresh seq, and expires.
    let dir2 = tmp();
    let hub = MempoolHub::open(&dir2, Arc::clone(&q)).unwrap();
    let t0 = 1_700_000_000;
    hub.note_mock_now(t0);
    let tx = spend_true(cbs[1], 1_000, spk());
    let tid = tx.compute_txid();
    hub.admit(&tx).expect("admit");
    assert_eq!(hub.accept_time_txid(&tid), Some(t0));
    hub.flush().expect("shutdown flush");
    drop(hub);
    let hub2 = MempoolHub::open(&dir2, Arc::clone(&q)).unwrap();
    assert!(hub2.contains(&tid));
    assert_eq!(hub2.accept_time_txid(&tid), Some(t0));
    let tip = q.tip_height().expect("pad tip").0;
    assert!(tip > 0);
    assert_eq!(hub2.accept_height_txid(&tid), Some(tip));
    assert!(!hub2.is_relay_servable(&tx.compute_wtxid(), 1));
    hub2.set_expiry_hours(1);
    hub2.note_mock_now(t0 + 3600 - 5);
    assert_eq!(hub2.expire_stale(), 0);
    hub2.note_mock_now(t0 + 3600 + 5);
    assert_eq!(hub2.expire_stale(), 1);
    assert!(!hub2.contains(&tid));

    // 3. try_expire_stale skips when relay_index is held.
    let (_dir3, hub) = open_relay_hub(Arc::clone(&q));
    hub.note_mock_now(1);
    let tx = spend_true(cbs[2], 1_000, spk());
    let tid = tx.compute_txid();
    hub.admit(&tx).expect("admit");
    hub.set_expiry_hours(0);
    hub.note_mock_now(hub.relay_now_secs() + 5);
    let held = hub.relay_index.lock().unwrap();
    assert_eq!(hub.try_expire_stale(), 0);
    assert!(hub.contains(&tid));
    drop(held);
    assert_eq!(hub.expire_stale(), 1);
    assert!(!hub.contains(&tid));
}

/// One scan visits 256 live txs. With more than that expired, the survivors
/// are the newest accepts, and the next call continues from there.
#[test]
fn expire_stale_drops_oldest_accepts_within_one_scan() {
    const N: u32 = 257;
    let (_store_dir, q, cbs) = pad_cbs(N);
    let (_dir, hub) = open_relay_hub(q);
    let mut ids = Vec::with_capacity(N as usize);
    for (i, cb) in cbs.iter().enumerate() {
        hub.note_mock_now((i as u64) + 1);
        // Regtest halves every 150 blocks, so later coinbases are under 50 BTC.
        let mut tx = spend_true(*cb, 0, op_true_script());
        tx.output[0].value = Amount::from_sat(1_000_000);
        hub.admit(&tx).expect("admit");
        ids.push(tx.compute_txid());
    }
    assert_eq!(hub.live_count(), N as usize);
    hub.set_expiry_hours(0);
    hub.note_mock_now(N as u64 + 1);
    let newest = *ids.last().unwrap();
    let updates = hub.template_updates();
    assert_eq!(hub.expire_stale(), 256);
    assert_eq!(
        hub.template_updates(),
        updates + 1,
        "dropping more than one expired root notes the template once"
    );
    assert_eq!(hub.live_count(), 1);
    assert!(hub.contains(&newest), "newest accept must survive the cap");
    for id in &ids[..ids.len() - 1] {
        assert!(
            !hub.contains(id),
            "older accept must leave in the first scan"
        );
    }
    assert_eq!(hub.expire_stale(), 1);
    assert_eq!(hub.live_count(), 0);
}

/// Ghosts left in accept-time order by an earlier eviction occupy the
/// 256-entry scan. Unindexing them lets the next scan expire a live tx
/// that is already past the horizon.
#[test]
fn expire_stale_reaches_a_live_tx_behind_evicted_ghosts() {
    const GHOSTS: usize = 256;
    let (_store, q, cbs) = pad_cbs(3);
    let (_dir, hub) = open_relay_hub(q);
    hub.set_expiry_hours(1);
    hub.note_mock_now(10_000);
    let live = spend_true(cbs[0], 1_000, op_true_script());
    let live_id = live.compute_txid();
    hub.admit(&live).expect("admit live");
    {
        let mut ix = hub.relay_index.lock().unwrap();
        for i in 0..GHOSTS {
            let mut raw = [0u8; 32];
            raw[0..4].copy_from_slice(&(i as u32 + 1).to_le_bytes());
            let txid = Txid::from_byte_array(raw);
            raw[31] = 1;
            let wtxid = Wtxid::from_byte_array(raw);
            let at = (i as u64) + 1;
            ix.wtxid_by_txid.insert(txid, wtxid);
            ix.accept_at.insert(wtxid, at);
            ix.expiry_order.insert((at, wtxid), txid);
        }
    }
    hub.min_live_accept_at.store(1, Ordering::Relaxed);
    hub.note_mock_now(10_000 + 3600 + 5);
    assert!(
        hub.expire_stale() >= GHOSTS,
        "ghosts in front of the scan must leave the expiry index"
    );
    assert!(
        hub.contains(&live_id),
        "one scan still stops after 256 entries"
    );
    assert_eq!(hub.expire_stale(), 1);
    assert!(!hub.contains(&live_id));
    let ix = hub.relay_index.lock().unwrap();
    assert!(!ix.wtxid_by_txid.contains_key(&live_id));
    assert!(ix.expiry_order.values().all(|id| *id != live_id));
    drop(ix);
}

/// One released-INV read holds the global bucket lock. A session cursor
/// reads a long log a bounded slice at a time, and the cursor resumes until
/// the whole log is covered.
#[tokio::test]
async fn released_inv_log_is_bounded_and_resumes_from_the_cursor() {
    let (_store, q, cbs) = pad_cbs(1);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, q).unwrap();
    let rows = RELEASED_INV_SCAN_MAX * 2 + 5;
    let dirn = rbitcoin_net::inv_bucket::InvDirection::Outbound;
    let spk = op_true_script();
    let live = spend_true(cbs[0], 1_000, spk);
    hub.accept_tx_async(live.clone()).await.expect("accept");
    let (txid, wtxid) = (live.compute_txid(), live.compute_wtxid());
    {
        let mut g = hub.inv_buckets.lock().unwrap();
        for _ in 0..rows {
            g.push_released(dirn, txid, wtxid);
        }
    }
    let mut seen = 0;
    let mut total = 0;
    let mut calls = 0;
    loop {
        let (last, released) = hub.take_released_invs(dirn, seen, RELEASED_INV_SCAN_MAX);
        assert!(
            released.len() <= RELEASED_INV_SCAN_MAX,
            "one read returned {} rows",
            released.len()
        );
        if released.is_empty() {
            assert_eq!(last, seen, "an empty read keeps the cursor");
            break;
        }
        total += released.len();
        seen = last;
        calls += 1;
        assert!(calls <= rows, "the cursor never reached the end");
    }
    assert_eq!(total, rows, "the resumed reads cover the whole log");
    assert_eq!(calls, 3);
}

fn record_fee_sample(hub: &MempoolHub, height: u32, rate_sat_kvb: u64) {
    let block = HistoricalFeeBlock {
        p10_sat_kvb: Some(rate_sat_kvb),
        txstat_bytes: 8,
    };
    hub.block_p10_history
        .lock()
        .unwrap()
        .insert(height, block, None);
}

fn stub_tx(prev_byte: u8, vout: u32, witness: Witness, value_sat: u64) -> Transaction {
    Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([prev_byte; 32]),
                vout,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness,
        }],
        output: vec![op_true_out(value_sat)],
    }
}

fn bad_annex_child(parent_id: Txid, spk: ScriptBuf) -> Transaction {
    let mut child = tx_v2(vec![tx_in_rbf(parent_id, 0)], vec![tx_out(1_000, spk)]);
    child.input[0].witness = Witness::from_slice(&[vec![0x01], vec![0x50, 0x01]]);
    child
}

fn fat_anchor_script() -> ScriptBuf {
    let mut fat = Vec::with_capacity(5_000);
    for _ in 0..9 {
        fat.push(0x4d);
        fat.extend_from_slice(&520u16.to_le_bytes());
        fat.extend(std::iter::repeat_n(0u8, 520));
        fat.push(0x75);
    }
    fat.push(0x51);
    ScriptBuf::from_bytes(fat)
}

fn open_relay_hub(q: Arc<Query>) -> (rbitcoin_store::testutil::TempDir, Arc<MempoolHub>) {
    let dir = tmp();
    let hub = MempoolHub::open(&dir, q).unwrap();
    hub.set_relay_enabled(true);
    (dir, hub)
}

fn tiny_relay_hub() -> (rbitcoin_query::testutil::TempDir, Arc<MempoolHub>) {
    let (dir, hub) = tiny_hub();
    hub.set_relay_enabled(true);
    (dir, hub)
}

/// Bind `_store` and `_dir` first when destructuring so they drop after `hub` and `q`.
fn pad_relay_hub(
    n: u32,
) -> (
    Option<rbitcoin_store::testutil::TempDir>,
    rbitcoin_store::testutil::TempDir,
    Arc<Query>,
    Vec<Txid>,
    Arc<MempoolHub>,
) {
    let (store, q, cbs) = pad_cbs(n);
    let (dir, hub) = open_relay_hub(Arc::clone(&q));
    (store, dir, q, cbs, hub)
}

fn stub_entry(tx: &Transaction) -> rbitcoin_mempool::TxEntry {
    rbitcoin_mempool::TxEntry {
        txid: tx.compute_txid(),
        wtxid: tx.compute_wtxid(),
        fee_sat: 1,
        weight: tx.weight().to_wu(),
        sigop_cost: 0,
        slot: 0,
        seq: 0,
        height: 0,
        checked: Some(rbitcoin_consensus::TxRules::unconfirmed(true, false)),
        parents: BTreeSet::new(),
        children: BTreeSet::new(),
    }
}

#[test]
fn tip_script_pres_matching_wtxid_and_legacy_skip() {
    let dir = tmp();
    let mdir = tmp();
    let q = Arc::new(Query::open_or_create_tiny(&dir).unwrap());
    let hub = MempoolHub::open(&mdir, Arc::clone(&q)).unwrap();
    let mut good = stub_tx(9, 0, Witness::from_slice(&[vec![0x01]]), 1000);
    good.input[0].sequence = Sequence::MAX;
    let txid = good.compute_txid();
    hub.lock_write().graph.insert(stub_entry(&good), &good);
    let id = txid.to_byte_array();
    let (_, skip_good) = hub.tip_script_pres(std::slice::from_ref(&good));
    assert!(skip_good.contains(&id), "same witness is preverified");
    good.input[0].witness = Witness::from_slice(&[vec![0x02]]);
    assert_eq!(good.compute_txid(), txid);
    let (_, skip_bad) = hub.tip_script_pres(std::slice::from_ref(&good));
    assert!(
        !skip_bad.contains(&id),
        "different witness must not skip scripts"
    );

    let dir2 = tmp();
    let mdir2 = tmp();
    let q2 = Query::open_or_create_tiny(&dir2).unwrap();
    let hub2 = MempoolHub::open(&mdir2, Arc::new(q2)).unwrap();
    let mut live = stub_tx(3, 0, Witness::from_slice(&[vec![0x01]]), 1000);
    live.input[0].sequence = Sequence::MAX;
    hub2.lock_write().graph.insert(stub_entry(&live), &live);
    let mut legacy = stub_tx(4, 0, Witness::new(), 500);
    legacy.input[0].sequence = Sequence::MAX;
    legacy.input[0].script_sig = op_true_script();
    let (pres, skip) = hub2.tip_script_pres(std::slice::from_ref(&legacy));
    assert!(skip.is_empty());
    assert!(
        pres[0].sha_prevouts().is_none(),
        "a legacy tx must not start the sighash engines"
    );
}

/// Spend `prev` to one OP_TRUE output of `value`.
pub(super) fn spend_vout(prev: OutPoint, value: u64) -> Transaction {
    let mut tx = spend_true(prev.txid, 0, op_true_script());
    tx.input[0].previous_output = prev;
    tx.output[0].value = Amount::from_sat(value);
    tx
}

/// Sets the static min relay feerate to twice `parent`'s own feerate. The
/// parent then does not clear the floor alone, so a 1p1c with it stays on
/// the pair path, where a child that fails rolls the parent back.
fn keep_on_pair_path(hub: &MempoolHub, parent: &Transaction, parent_fee: u64) {
    hub.set_min_relay_sat_kvb(2 * parent_fee * 1_000 / parent.vsize() as u64);
}

pub(crate) fn spend_true(cb: Txid, fee: u64, spk: ScriptBuf) -> Transaction {
    tx_v2(
        vec![tx_in_rbf(cb, 0)],
        vec![tx_out(50_0000_0000 - fee, spk)],
    )
}

/// `announce_lists_spent_created_and_freed_outpoints` and `recent_confirmed` /
/// `MempoolShIndex` edge invariants in one setup.
#[test]
fn announce_outpoints_recent_confirmed_cap_and_sh_index_edges() {
    let mut r = RecentConfirmed::new();
    let spk = op_true_script();
    let a = spend_true(Txid::from_byte_array([1u8; 32]), 1, spk.clone());
    let b = spend_true(Txid::from_byte_array([2u8; 32]), 1, spk.clone());
    r.note_block_capped(std::slice::from_ref(&a), 1);
    r.note_block_capped(std::slice::from_ref(&b), 1);
    assert!(!r.contains_txid(&a.compute_txid()));
    assert!(!r.contains_wtxid(&a.compute_wtxid()));
    assert!(r.contains_txid(&b.compute_txid()));
    assert!(r.contains_wtxid(&b.compute_wtxid()));

    let mut idx = MempoolShIndex::new();
    let t = Txid::from_byte_array([1u8; 32]);
    let sh = [2u8; 32];
    idx.insert(t, vec![sh]);
    idx.insert(t, vec![sh]);
    assert_eq!(idx.txs_for(&sh).count(), 1);
    idx.remove(&t);
    idx.remove(&t);
    assert_eq!(idx.txs_for(&sh).count(), 0);
    assert!(idx.txs_for(&[3u8; 32]).next().is_none());

    let (_store, q, cbs) = pad_cbs(12);
    let (_mp, hub) = open_relay_hub(q);
    let mut rx = hub.subscribe_announces();
    let kept = OutPoint::new(cbs[4], 0);
    let freed = OutPoint::new(cbs[5], 0);
    let input = |previous_output| tx_in_out_rbf(previous_output);
    let victim = tx_v2(
        vec![input(kept), input(freed)],
        vec![tx_out(100_0000_0000 - 1_000, spk.clone())],
    );
    hub.admit(&victim).expect("accept victim");
    let victim_out = OutPoint::new(victim.compute_txid(), 0);
    let listed: BTreeSet<OutPoint> = rx.try_recv().unwrap().outpoints.iter().copied().collect();
    assert_eq!(listed, BTreeSet::from([kept, freed, victim_out]));

    let replacement = spend_true(cbs[4], 20_000, spk);
    assert_eq!(
        hub.admit(&replacement).unwrap().replaced,
        vec![victim.compute_txid()]
    );
    let created = OutPoint::new(replacement.compute_txid(), 0);
    let listed: BTreeSet<OutPoint> = rx.try_recv().unwrap().outpoints.iter().copied().collect();
    assert_eq!(listed, BTreeSet::from([kept, freed, victim_out, created]));
}

/// `reorg_reaccept` makes txs servable with sigop-adjusted weight, and
/// `remove_for_block` unindexes them from relay maps.
#[test]
fn reorg_reaccept_unindex_drops_relay_and_records_adjusted_weight() {
    let (_store, _mp, _q, cbs, hub) = pad_relay_hub(12);

    let tx = spend_true(cbs[0], 1_000, op_true_script());
    let w = tx.compute_wtxid();
    assert!(!hub.is_reorg_servable(&w));
    assert_eq!(hub.reorg_reaccept(std::slice::from_ref(&tx)), 1);
    assert!(hub.is_reorg_servable(&w));
    assert!(hub.get_tx_by_wtxid(&w).is_some());
    assert!(hub.remove_for_block(&[tx.compute_txid()]) >= 1);
    assert!(hub.get_tx_by_wtxid(&w).is_none());
    assert!(!hub.is_relay_servable(&w, u64::MAX));

    // 100 legacy CHECKSIG ops = 400 sigops = 8,000 WU at 20 bytes/sigop.
    let sigop_tx = spend_true(cbs[1], 10_000, ScriptBuf::from_bytes(vec![0xac; 100]));
    let adjusted = 100 * 4 * 20;
    assert!(sigop_tx.weight().to_wu() < adjusted);
    assert_eq!(hub.reorg_reaccept(std::slice::from_ref(&sigop_tx)), 1);
    assert_eq!(
        hub.get_live_adjusted_weight(&sigop_tx.compute_txid()),
        Some(adjusted)
    );
}

/// A block's tx that comes back in a reorg displaces the pool tx that spent
/// the same coin. The displaced tx leaves the address index and the
/// unbroadcast set with it.
#[test]
fn reorg_reaccept_unindexes_the_tx_it_replaces() {
    let (_store, _mp, _q, cbs, hub) = pad_relay_hub(12);
    let old_spk = ScriptBuf::from_bytes(vec![0x52]);
    let old = spend_true(cbs[0], 1_000, old_spk.clone());
    let old_id = old.compute_txid();
    hub.admit(&old).unwrap();
    hub.note_unbroadcast(old_id);
    let sh = rbitcoin_store::script_hash(old_spk.as_bytes());
    assert!(rbitcoin_net::testutil::script_indexes(&hub, &sh, &old_id));
    assert_eq!(hub.unbroadcast_count(), 1);

    let back = spend_true(cbs[0], 100_000, op_true_script());
    assert_eq!(hub.reorg_reaccept(std::slice::from_ref(&back)), 1);
    assert!(hub.contains(&back.compute_txid()));
    assert!(!hub.contains(&old_id));
    assert!(!rbitcoin_net::testutil::script_indexes(&hub, &sh, &old_id));
    assert!(rbitcoin_net::testutil::script_txs(&hub, &sh).is_empty());
    assert_eq!(hub.unbroadcast_count(), 0);
}

/// A store that cannot take the returning tx puts the pool tx it displaced
/// back. That is an ordinary admit, so it waits for the end of the reorg's
/// template hold: inside, it would wait for `rbtc-off-pool` with the lock a
/// job there can be waiting for.
#[cfg(debug_assertions)]
#[test]
fn reorg_reaccept_restores_a_displaced_tx_after_the_hold() {
    let (_store, _mp, _q, cbs, hub) = pad_relay_hub(12);
    let old = spend_true(cbs[0], 1_000, op_true_script());
    let old_id = old.compute_txid();
    hub.admit(&old).unwrap();
    let back = spend_true(cbs[0], 100_000, op_true_script());

    let hold = hub.template_hold();
    hub.lock_write().store.fail_next_append = true;
    assert_eq!(hub.reorg_reaccept(std::slice::from_ref(&back)), 0);
    assert!(!hub.contains(&old_id), "no admit runs inside the hold");
    drop(hold);
    assert!(hub.contains(&old_id), "restored");
    assert!(!hub.contains(&back.compute_txid()));
}

/// A disconnected block's cheap parent comes back before its paying child.
/// Core `MaybeUpdateMempoolForReorg` bypasses the size limit and trims once,
/// so the pair displaces cheaper residents and the parent is not lost first.
#[test]
fn reorg_reaccept_trims_after_the_whole_block() {
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let wu = spend_true(cbs[0], 0, spk.clone()).weight().to_wu();
    let mp = tmp();
    let hub = MempoolHub::open_with_weight(&mp, Arc::clone(&q), 2 * wu).unwrap();
    hub.set_relay_enabled(true);
    let unit = fee_at_least(wu, hub.lock_read().mempool_min_fee_sat_kvb());
    let residents = [
        spend_true(cbs[0], 10 * unit, spk.clone()),
        spend_true(cbs[1], 20 * unit, spk.clone()),
    ];
    for tx in &residents {
        assert!(hub.admit(tx).is_ok(), "resident fits");
    }
    let parent = spend_true(cbs[2], unit, spk);
    let parent_out = OutPoint::new(parent.compute_txid(), 0);
    let child = spend_vout(parent_out, parent.output[0].value.to_sat() - 100 * unit);
    assert_eq!(hub.reorg_reaccept(&[parent.clone(), child.clone()]), 2);
    assert!(hub.contains(&parent.compute_txid()));
    assert!(hub.contains(&child.compute_txid()));
    for tx in &residents {
        assert!(!hub.contains(&tx.compute_txid()), "cheaper resident leaves");
    }
    assert!(hub.lock_read().graph.total_weight() <= 2 * wu);
}

/// An eviction raised the full pool's fee floor above what a disconnected
/// block's parent pays. Core re-adds it with `bypass_limits`, which skips
/// the fee floor, so its child pays for it before the one trim.
#[test]
fn reorg_reaccept_takes_a_parent_below_the_mempool_min_fee() {
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let wu = spend_true(cbs[0], 0, spk.clone()).weight().to_wu();
    let mp = tmp();
    let hub = MempoolHub::open_with_weight(&mp, Arc::clone(&q), 2 * wu).unwrap();
    hub.set_relay_enabled(true);
    let unit = fee_at_least(wu, hub.lock_read().mempool_min_fee_sat_kvb());
    for (cb, fee) in [
        (cbs[0], 10 * unit),
        (cbs[1], 20 * unit),
        (cbs[3], 30 * unit),
    ] {
        assert!(hub.admit(&spend_true(cb, fee, spk.clone())).is_ok());
    }
    let floor = hub.lock_read().mempool_min_fee_sat_kvb();
    assert!(
        fee_at_least(wu, floor) > unit,
        "the eviction raised the floor"
    );
    let parent = spend_true(cbs[2], unit, spk);
    let parent_out = OutPoint::new(parent.compute_txid(), 0);
    let child = spend_vout(parent_out, parent.output[0].value.to_sat() - 100 * unit);
    assert_eq!(hub.reorg_reaccept(&[parent.clone(), child.clone()]), 2);
    assert!(hub.contains(&parent.compute_txid()));
    assert!(hub.contains(&child.compute_txid()));
}

/// A parked orphan of a returning parent is promoted after the trim. Its
/// ordinary admit trims at once, which would drop the cheap parent before
/// the block child that pays for it is back.
#[test]
fn reorg_reaccept_promotes_orphans_after_the_trim() {
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let wu = spend_true(cbs[0], 0, spk.clone()).weight().to_wu();
    let mut parent = spend_true(cbs[2], 0, spk.clone());
    let half = parent.output[0].value.to_sat() / 2;
    parent.output = vec![pay_true(half), pay_true(half)];
    let mp = tmp();
    let budget = parent.weight().to_wu() + wu;
    let hub = MempoolHub::open_with_weight(&mp, Arc::clone(&q), budget).unwrap();
    hub.set_relay_enabled(true);
    let unit = fee_at_least(wu, hub.lock_read().mempool_min_fee_sat_kvb());
    parent.output[0].value = Amount::from_sat(half - 2 * unit);
    let parent_id = parent.compute_txid();
    let residents = [
        spend_true(cbs[0], 10 * unit, spk.clone()),
        spend_true(cbs[1], 20 * unit, spk),
    ];
    for tx in &residents {
        assert!(hub.admit(tx).is_ok(), "resident fits");
    }
    let orphan = spend_vout(OutPoint::new(parent_id, 1), half - unit);
    let err = hub
        .admit_from(&orphan, TxOrigin::Relay(Some(4)))
        .unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err}");
    let child = spend_vout(OutPoint::new(parent_id, 0), half - 100 * unit);
    assert_eq!(hub.reorg_reaccept(&[parent, child.clone()]), 2);
    assert!(hub.contains(&parent_id));
    assert!(hub.contains(&child.compute_txid()));
    assert!(hub.lock_read().graph.total_weight() <= budget);
}

/// A returning tx the trim drops is not counted and leaves no scripthash or
/// reorg-serve row behind.
#[test]
fn reorg_reaccept_forgets_a_tx_the_trim_drops() {
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let wu = spend_true(cbs[0], 0, spk.clone()).weight().to_wu();
    let mp = tmp();
    let hub = MempoolHub::open_with_weight(&mp, Arc::clone(&q), wu).unwrap();
    hub.set_relay_enabled(true);
    let unit = fee_at_least(wu, hub.lock_read().mempool_min_fee_sat_kvb());
    let resident = spend_true(cbs[0], 10 * unit, spk.clone());
    assert!(hub.admit(&resident).is_ok(), "resident fits");
    let back = spend_true(cbs[1], unit, spk);
    let id = back.compute_txid();
    assert_eq!(hub.reorg_reaccept(std::slice::from_ref(&back)), 0);
    assert!(!hub.contains(&id));
    assert!(hub.contains(&resident.compute_txid()));
    assert!(!hub.sh_index.lock().unwrap().by_tx.contains_key(&id));
    assert!(!hub.is_reorg_servable(&back.compute_wtxid()));
}

/// A promoted orphan can evict a returning tx that survived the trim. That
/// tx was indexed before the promotion, so the eviction clears its rows.
#[test]
fn reorg_reaccept_orphan_promotion_unindexes_what_it_evicts() {
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let wu = spend_true(cbs[0], 0, spk.clone()).weight().to_wu();
    let mp = tmp();
    let hub = MempoolHub::open_with_weight(&mp, Arc::clone(&q), 2 * wu).unwrap();
    hub.set_relay_enabled(true);
    let unit = fee_at_least(wu, hub.lock_read().mempool_min_fee_sat_kvb());
    let first = spend_true(cbs[0], 5 * unit, spk.clone());
    let cheap = spend_true(cbs[1], unit, spk);
    let cheap_id = cheap.compute_txid();
    let orphan = spend_vout(
        OutPoint::new(first.compute_txid(), 0),
        first.output[0].value.to_sat() - 100 * unit,
    );
    let err = hub
        .admit_from(&orphan, TxOrigin::Relay(Some(4)))
        .unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err}");
    assert_eq!(hub.reorg_reaccept(&[first, cheap]), 2);
    assert!(hub.contains(&orphan.compute_txid()), "orphan promoted");
    assert!(!hub.contains(&cheap_id), "the orphan's trim drops it");
    assert!(!hub.sh_index.lock().unwrap().by_tx.contains_key(&cheap_id));
}

/// Core drops what the rewind made immature before it limits the size. A
/// returning tx is not trimmed to make room for a resident that leaves anyway.
#[test]
fn reorg_reaccept_drops_immature_residents_before_the_trim() {
    let (_store, q, cbs) = copy_maturity_pad(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let wu = spend_true(cbs[0], 0, spk.clone()).weight().to_wu();
    let mp = tmp();
    let hub = MempoolHub::open_with_weight(&mp, Arc::clone(&q), wu).unwrap();
    hub.set_relay_enabled(true);
    let unit = fee_at_least(wu, hub.lock_read().mempool_min_fee_sat_kvb());
    let resident = spend_true(cbs[11], 10 * unit, spk.clone());
    assert!(hub.admit(&resident).is_ok(), "resident fits");
    // Two blocks back, the youngest pad coinbase is immature again.
    q.disconnect_tip().unwrap();
    q.disconnect_tip().unwrap();
    let back = spend_true(cbs[0], unit, spk);
    assert_eq!(hub.reorg_reaccept(std::slice::from_ref(&back)), 1);
    assert!(hub.contains(&back.compute_txid()));
    assert!(!hub.contains(&resident.compute_txid()));
}

/// The cheapest tx in a full pool is `mempool full`. It never entered the
/// pool, so the resident stays and the block template does not change.
#[test]
fn full_pool_refuses_the_cheapest_tx_without_a_template_update() {
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let wu = spend_true(cbs[0], 0, spk.clone()).weight().to_wu();
    let mp = tmp();
    let hub = MempoolHub::open_with_weight(&mp, Arc::clone(&q), wu).unwrap();
    hub.set_relay_enabled(true);
    let unit = fee_at_least(wu, hub.lock_read().mempool_min_fee_sat_kvb());
    let resident = spend_true(cbs[0], 10 * unit, spk.clone());
    assert!(hub.admit(&resident).is_ok(), "resident fits");
    let updates = hub.template_updates();
    let err = hub.admit(&spend_true(cbs[1], unit, spk)).unwrap_err();
    assert!(matches!(err, AcceptError::Policy("mempool full")), "{err}");
    assert!(hub.contains(&resident.compute_txid()));
    assert_eq!(hub.template_updates(), updates);
}

/// A full pool ranks what it drops by the `prioritisetransaction` fee, as
/// Core's `TrimToSize` does: a lifted low-fee tx enters and stays, and it
/// goes once the operator takes the delta back.
#[test]
fn full_pool_evicts_by_the_prioritised_fee() {
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let wu = spend_true(cbs[0], 0, spk.clone()).weight().to_wu();
    let mp = tmp();
    let hub = MempoolHub::open_with_weight(&mp, Arc::clone(&q), 2 * wu).unwrap();
    hub.set_relay_enabled(true);
    let unit = fee_at_least(wu, hub.lock_read().mempool_min_fee_sat_kvb());
    let paying = |i: usize, units: u64| spend_true(cbs[i], units * unit, spk.clone());
    let lift = |tx: &Transaction, units: i64| {
        hub.prioritise_tx(tx.compute_txid(), units * unit as i64);
    };
    let pool = |want: [&Transaction; 2]| {
        assert_eq!(hub.live_count(), 2);
        for tx in want {
            assert!(hub.contains(&tx.compute_txid()), "{}", tx.compute_txid());
        }
    };
    let (ten, twenty) = (paying(0, 10), paying(1, 20));
    hub.admit(&ten).unwrap();
    hub.admit(&twenty).unwrap();

    let lifted = paying(2, 1);
    lift(&lifted, 50);
    hub.admit(&lifted).expect("the delta pays for its place");
    pool([&twenty, &lifted]);
    let thirty = paying(3, 30);
    hub.admit(&thirty).unwrap();
    pool([&lifted, &thirty]);

    lift(&lifted, -50);
    let forty = paying(4, 40);
    hub.admit(&forty).unwrap();
    pool([&thirty, &forty]);

    lift(&thirty, 100);
    let fifty = paying(5, 50);
    hub.admit(&fifty).unwrap();
    pool([&thirty, &fifty]);

    // The limit on the number of txs ranks by the same fee.
    rbitcoin_mempool::testutil::pin_live_limit(&mut hub.lock_write().store);
    let late = paying(6, 1);
    lift(&late, 200);
    hub.admit(&late).expect("the delta pays for a slot");
    pool([&thirty, &late]);
}

/// A reorged low-feerate parent is the worst chunk on its own in a full
/// pool. Its own trim spares it, so its child is staged with the parent in,
/// and the one trim after the reorg drops the tx the CPFP pair outbids.
#[test]
fn reorg_reaccept_keeps_a_cpfp_parent_for_its_child() {
    let (_store, q, cbs) = pad_cbs(12);
    let heavy = ScriptBuf::from_bytes(vec![0x51; 9_000]);
    let filler = spend_true(cbs[1], 50_000, heavy);
    let parent = spend_true(cbs[2], 100, ScriptBuf::from_bytes(vec![0x51]));
    let child = spend_vout(
        OutPoint {
            txid: parent.compute_txid(),
            vout: 0,
        },
        parent.output[0].value.to_sat() - 200_000,
    );
    let mp = tmp();
    let hub = MempoolHub::open_with_weight(&mp, Arc::clone(&q), filler.weight().to_wu()).unwrap();
    hub.set_relay_enabled(true);
    hub.admit(&filler).expect("filler");
    {
        let mut g = hub.lock_write();
        g.max_weight = g.graph.total_weight();
    }
    assert_eq!(hub.reorg_reaccept(&[parent.clone(), child.clone()]), 2);
    assert!(hub.try_contains(&parent.compute_txid()), "parent stays");
    assert!(hub.try_contains(&child.compute_txid()), "child stays");
    assert!(
        !hub.try_contains(&filler.compute_txid()),
        "the trim after the reorg drops the outbid filler"
    );
    {
        let g = hub.lock_read();
        assert!(g.graph.total_weight() <= g.max_weight, "within the cap");
    }
    let _ = std::fs::remove_dir_all(&mp);
}

/// Every slot is taken when a block is undone. Its cheap parent waits for the
/// child that pays for it, also while a peer's tx enters between the two, and
/// the one trim after the block drops the residents that pay least. A
/// returned tx that pays less than every resident costs none its slot
/// (#2626).
#[test]
fn a_reorg_with_every_slot_taken_keeps_what_pays_most() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let paying = |i: usize, fee: u64| spend_true(cbs[i], fee * 1_000, op_true_script());
    let residents = [paying(0, 10), paying(1, 20), paying(2, 30)];
    for tx in &residents {
        hub.admit(tx).unwrap();
    }
    rbitcoin_mempool::testutil::pin_live_limit(&mut hub.lock_write().store);
    let in_pool = |txs: &[&Transaction]| {
        let want: BTreeSet<Txid> = txs.iter().map(|tx| tx.compute_txid()).collect();
        let live: BTreeSet<Txid> = hub.list_live().iter().map(|t| t.0).collect();
        assert_eq!(live, want);
    };

    assert_eq!(hub.reorg_reaccept(&[paying(3, 1)]), 0);
    in_pool(&[&residents[0], &residents[1], &residents[2]]);

    let parent = paying(4, 1);
    let left = parent.output[0].value.to_sat();
    let child = spend_vout(OutPoint::new(parent.compute_txid(), 0), left - 100_000);
    let between = paying(5, 25);
    let (peer, tx) = (Arc::clone(&hub), between.clone());
    hub.set_before_scripts(child.compute_txid(), move || {
        peer.admit(&tx).expect("a peer's tx during the reorg");
    });
    assert_eq!(hub.reorg_reaccept(&[parent.clone(), child.clone()]), 2);
    in_pool(&[&parent, &child, &residents[2]]);

    let late = paying(6, 28);
    hub.admit(&late)
        .expect_err("every slot is taken by a better tx");
    in_pool(&[&parent, &child, &residents[2]]);
}

/// The pool is over its limit of txs when a block is undone, as two packages
/// that overlap can leave it. The cheapest tx is the parent of one in the
/// block, and nothing leaves before that child is back (#2626).
#[test]
fn a_reorg_over_the_limit_waits_for_the_child_in_the_block() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let paying = |i: usize, fee: u64| spend_true(cbs[i], fee * 1_000, op_true_script());
    let pool = [paying(0, 1), paying(1, 10), paying(2, 20), paying(3, 30)];
    for tx in &pool {
        hub.admit(tx).unwrap();
    }
    hub.lock_write().store.live_limit = 3;
    let left = pool[0].output[0].value.to_sat();
    let child = spend_vout(OutPoint::new(pool[0].compute_txid(), 0), left - 100_000);
    assert_eq!(hub.reorg_reaccept(std::slice::from_ref(&child)), 1);
    let want = [&pool[0], &child, &pool[3]].map(Transaction::compute_txid);
    let live: BTreeSet<Txid> = hub.list_live().iter().map(|t| t.0).collect();
    assert_eq!(live, BTreeSet::from(want));
}

/// The pool is at its limit of txs. A peer's tx enters between the cheap
/// parent and the child that pays for it, once of a package and once of a
/// 1p1c pair. It takes neither parent's slot, and the trim that ends each of
/// them drops what pays least (#2626).
#[test]
fn a_package_and_a_pair_keep_their_parent_for_a_slot() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let paying = |i: usize, fee: u64| spend_true(cbs[i], fee * 1_000, op_true_script());
    let family = |i: usize| {
        let parent = paying(i, 1);
        let left = parent.output[0].value.to_sat();
        let child = spend_vout(OutPoint::new(parent.compute_txid(), 0), left - 100_000);
        (parent, child)
    };
    let between = |child: &Transaction, tx: Transaction| {
        let peer = Arc::clone(&hub);
        hub.set_before_scripts(child.compute_txid(), move || {
            peer.admit(&tx).expect("a peer's tx between the two");
        });
    };
    let in_pool = |txs: &[&Transaction]| {
        let want: BTreeSet<Txid> = txs.iter().map(|tx| tx.compute_txid()).collect();
        let live: BTreeSet<Txid> = hub.list_live().iter().map(|t| t.0).collect();
        assert_eq!(live, want);
    };
    let residents = [paying(0, 10), paying(1, 20), paying(2, 30)];
    for tx in &residents {
        hub.admit(tx).unwrap();
    }
    rbitcoin_mempool::testutil::pin_live_limit(&mut hub.lock_write().store);

    let (parent, child) = family(3);
    between(&child, paying(4, 25));
    block_on_test(hub.accept_package_async(vec![parent.clone(), child.clone()]))
        .expect("the child pays for both");
    in_pool(&[&parent, &child, &residents[2]]);

    hub.lock_write().store.live_limit = 4;
    let (pair_parent, pair_child) = family(5);
    keep_on_pair_path(&hub, &pair_parent, 1_000);
    peer_tx(&hub, &pair_child, 7).expect_err("its parent is not here yet");
    between(&pair_child, paying(6, 40));
    peer_tx(&hub, &pair_parent, 7).expect("the parked child pays for it");
    in_pool(&[&parent, &child, &pair_parent, &pair_child]);
}

#[tokio::test]
async fn unreturned_isolated_tx_is_sent_again_until_the_cap() {
    let (_store, _mp_dir, _q, cbs, hub) = pad_relay_hub(12);
    hub.set_isolated_broadcast(true);
    let spk = op_true_script();

    hub.note_mock_now(1_000);
    let tx = spend_true(cbs[3], 1_000, spk.clone());
    let txid = tx.compute_txid();
    hub.accept_tx_from_async(tx.clone(), TxOrigin::Local)
        .await
        .expect("accept");
    let (first, behind) = hub.next_isolated().await;
    assert_eq!(first, txid);
    assert_eq!(behind, 0, "one local tx has nobody waiting behind it");
    isolated_sent(&hub, &txid);
    hub.note_mock_now(1_119);
    assert_eq!(hub.requeue_unreturned(), 0, "too soon to send again");
    let mut sends = 1;
    loop {
        hub.note_mock_now(hub.relay_now_secs() + 181);
        if hub.requeue_unreturned() == 0 {
            break;
        }
        assert_eq!(hub.next_isolated().await.0, txid);
        isolated_sent(&hub, &txid);
        sends += 1;
    }
    assert_eq!(sends, ISOLATED_SEND_CAP);
    assert!(
        hub.is_local_origin(&txid),
        "past the cap it waits for a block"
    );

    let a = spend_true(cbs[5], 1_000, spk.clone());
    let b = spend_true(cbs[6], 1_000, spk.clone());
    let id_a = a.compute_txid();
    let id_b = b.compute_txid();
    hub.accept_tx_from_async(a.clone(), TxOrigin::Local)
        .await
        .expect("accept a");
    hub.accept_tx_from_async(b.clone(), TxOrigin::Local)
        .await
        .expect("accept b");
    let (got, behind) = hub.next_isolated().await;
    assert_eq!(got, id_a, "the first submit is taken first");
    assert_eq!(behind, 1, "the later submit still waits");
    isolated_sent(&hub, &id_a);
    assert_eq!(hub.next_isolated().await.0, id_b);
    isolated_sent(&hub, &id_b);
    let queued = hub.isolated_queued();
    let waiter = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { hub.next_isolated().await }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        !waiter.is_finished(),
        "next_isolated waits while nothing is queued"
    );
    hub.note_mock_now(hub.relay_now_secs() + 181);
    assert_eq!(hub.requeue_unreturned(), 2);
    assert_eq!(
        hub.isolated_queued(),
        queued + 2,
        "each unreturned send gets a new place in line"
    );
    let woke = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .expect("requeue must wake next_isolated")
        .expect("join");
    assert!(
        woke.0 == id_a || woke.0 == id_b,
        "requeue wakes one of the unreturned sends, got {}",
        woke.0
    );
    assert_eq!(woke.1, 1, "the other unreturned send is still waiting");
    let rest = hub.next_isolated().await.0;
    assert!(
        rest == id_a || rest == id_b,
        "the other unreturned send is next, got {rest}"
    );
    assert_ne!(rest, woke.0);

    let back = spend_true(cbs[4], 1_000, spk);
    let txid = back.compute_txid();
    hub.accept_tx_from_async(back.clone(), TxOrigin::Local)
        .await
        .expect("accept");
    assert_eq!(hub.next_isolated().await.0, txid);
    isolated_sent(&hub, &txid);
    hub.note_returned(&txid);
    hub.note_mock_now(hub.relay_now_secs() + 181);
    assert_eq!(
        hub.requeue_unreturned(),
        0,
        "a tx that came back is not sent again"
    );
}

#[tokio::test]
async fn returned_tx_waits_for_in_flight_isolated_sends() {
    let (_store, _mp_dir, _q, cbs, hub) = pad_relay_hub(12);
    hub.set_isolated_broadcast(true);
    let spk = op_true_script();

    hub.note_mock_now(1_000);
    let sending = spend_true(cbs[1], 1_000, spk.clone());
    let txid = sending.compute_txid();
    hub.accept_tx_from_async(sending.clone(), TxOrigin::Local)
        .await
        .expect("accept");
    assert_eq!(hub.accept_time_txid(&txid), Some(1_000));
    assert_eq!(hub.next_isolated().await.0, txid);
    hub.note_mock_now(2_000);
    hub.note_returned(&txid);
    assert!(
        hub.is_local_origin(&txid),
        "a tx back mid-send keeps its entry so the other dials still run"
    );
    assert_eq!(
        hub.accept_time_txid(&txid),
        Some(1_000),
        "the relay age stays put until the in-flight sends finish"
    );
    isolated_sent(&hub, &txid);
    assert!(!hub.is_local_origin(&txid));
    assert_eq!(
        hub.accept_time_txid(&txid),
        Some(2_000),
        "the inbound gate starts when the private broadcast ends"
    );
    assert!(
        !hub.any_tx_inv_due(),
        "restamping the only live accept restarts the inbound INV age"
    );

    hub.note_mock_now(3_000);
    let sent = spend_true(cbs[2], 1_000, spk);
    let txid = sent.compute_txid();
    hub.accept_tx_from_async(sent.clone(), TxOrigin::Local)
        .await
        .expect("accept");
    assert_eq!(hub.next_isolated().await.0, txid);
    isolated_sent(&hub, &txid);
    assert!(hub.is_local_origin(&txid), "sent but not back yet");
    hub.note_mock_now(4_000);
    hub.note_returned(&txid);
    assert!(!hub.is_local_origin(&txid));
    assert_eq!(
        hub.accept_time_txid(&txid),
        Some(4_000),
        "an echo after the one-shots restarts the relay age"
    );
}

/// The inbound INV floor is the oldest live accept. Confirming a newer tx
/// keeps it, and confirming the oldest moves it to the next oldest, not the
/// newest. Ending a private broadcast restamps the oldest accept, and the
/// floor moves to the other live tx rather than to the new stamp.
#[tokio::test]
async fn inv_floor_follows_the_oldest_live_accept() {
    let (_store, q, cbs) = pad_cbs(6);
    let spk = op_true_script();
    let (_mp_dir, hub) = open_relay_hub(Arc::clone(&q));
    let admit = |cb: Txid, at: u64| {
        hub.note_mock_now(at);
        let tx = spend_true(cb, 1_000, spk.clone());
        hub.admit(&tx).expect("accept");
        tx.compute_txid()
    };
    let oldest = admit(cbs[1], 1_000);
    admit(cbs[2], 5_000);
    let newest = admit(cbs[3], 5_005);
    hub.note_mock_now(5_010);
    assert_eq!(hub.remove_for_block(&[newest]), 1);
    assert!(
        hub.any_tx_inv_due(),
        "the 1000 accept is still live and due"
    );
    assert_eq!(hub.remove_for_block(&[oldest]), 1);
    assert!(
        !hub.any_tx_inv_due(),
        "the 5000 accept is the floor, 10s old"
    );
    hub.note_mock_now(5_030);
    assert!(hub.any_tx_inv_due(), "the 5000 accept is 30s old");

    let (_mp_dir, hub) = open_relay_hub(Arc::clone(&q));
    hub.set_isolated_broadcast(true);
    hub.note_mock_now(1_000);
    let local = spend_true(cbs[4], 1_000, spk.clone());
    let local_id = local.compute_txid();
    hub.accept_tx_from_async(local.clone(), TxOrigin::Local)
        .await
        .expect("accept");
    assert_eq!(hub.next_isolated().await.0, local_id);
    hub.note_mock_now(5_000);
    hub.admit(&spend_true(cbs[5], 1_000, spk)).expect("accept");
    isolated_sent(&hub, &local_id);
    hub.note_mock_now(5_040);
    hub.note_returned(&local_id);
    assert_eq!(hub.accept_time_txid(&local_id), Some(5_040));
    assert!(
        hub.any_tx_inv_due(),
        "the floor is the 5000 accept, not the 5040 restamp"
    );
}

/// The row is still local origin at the moment the age stamp takes the
/// relay index. Dropping it first lets an inbound inv tick read the submit
/// time. The test holds the index and waits for the worker to park on it.
///
/// Linux only: the park is read from `/proc/<task>/stat`.
#[cfg(target_os = "linux")]
fn row_stays_until_age_stamp(
    hub: &Arc<MempoolHub>,
    txid: Txid,
    now: u64,
    end: impl FnOnce(&MempoolHub, Txid) + Send + 'static,
) {
    let index = hub.relay_index.lock().unwrap();
    let hub_b = Arc::clone(hub);
    let (tx, rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        tx.send(std::fs::read_link("/proc/thread-self").unwrap())
            .unwrap();
        end(&hub_b, txid)
    });
    crate::peers::wait_until_asleep(&rx.recv().unwrap());
    let still = hub.is_local_origin(&txid);
    drop(index);
    worker.join().expect("end");
    assert!(
        still,
        "the local-origin row dropped before the relay age moved"
    );
    assert!(!hub.is_local_origin(&txid));
    assert_eq!(hub.accept_time_txid(&txid), Some(now));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn ending_the_broadcast_keeps_the_row_until_the_age_moves() {
    let (_store, _mp_dir, _q, cbs, hub) = pad_relay_hub(12);
    hub.set_isolated_broadcast(true);
    let spk = op_true_script();

    hub.note_mock_now(1_000);
    let sending = spend_true(cbs[1], 1_000, spk.clone());
    let txid = sending.compute_txid();
    hub.accept_tx_from_async(sending.clone(), TxOrigin::Local)
        .await
        .expect("accept");
    assert_eq!(hub.next_isolated().await.0, txid);
    hub.note_returned(&txid);
    hub.note_mock_now(2_000);
    row_stays_until_age_stamp(&hub, txid, 2_000, |hub, txid| isolated_sent(hub, &txid));

    hub.note_mock_now(3_000);
    let sent = spend_true(cbs[2], 1_000, spk);
    let txid = sent.compute_txid();
    hub.accept_tx_from_async(sent.clone(), TxOrigin::Local)
        .await
        .expect("accept");
    assert_eq!(hub.next_isolated().await.0, txid);
    isolated_sent(&hub, &txid);
    hub.note_mock_now(4_000);
    row_stays_until_age_stamp(&hub, txid, 4_000, |hub, txid| hub.note_returned(&txid));
}

#[test]
fn unbroadcast_survives_reopen_and_logs_confirm_before_broadcast() {
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = pad_cbs(12);
    let spk = op_true_script();
    let sh = script_hash(spk.as_bytes());
    let (mp, hub) = open_relay_hub(Arc::clone(&q));
    let tx = spend_true(cbs[1], 1_000, spk.clone());
    hub.admit_from(&tx, TxOrigin::Local).expect("accept");
    let extra = tx_v2(vec![], vec![]);
    let (pres, skip) = hub.tip_script_pres(&[tx.clone(), extra]);
    let live_id = tx.compute_txid().to_byte_array();
    assert_eq!(skip.len(), 1);
    assert!(skip.contains(&live_id));
    assert!(
        pres[0].sha_prevouts().is_none(),
        "live graph tx must skip sighash midstates"
    );
    assert!(
        pres[1].sha_prevouts().is_some(),
        "non-live must fill midstates after connect ids"
    );
    let wire = spend_true(cbs[8], 1_000, spk.clone());
    hub.admit(&wire).expect("peer tx");
    hub.note_unbroadcast(tx.compute_txid());
    assert_eq!(hub.unbroadcast_count(), 1);
    assert!(hub.is_local_origin(&tx.compute_txid()));
    assert!(!hub.is_local_origin(&wire.compute_txid()));
    assert!(
        !hub.skip_standing_inv(&tx.compute_txid()),
        "without --proxy/--onion, local-origin still uses standing INV"
    );
    hub.set_isolated_broadcast(true);
    assert!(hub.skip_standing_inv(&tx.compute_txid()));
    assert!(!hub.skip_standing_inv(&wire.compute_txid()));
    hub.flush().expect("shutdown flush");
    drop(hub);
    let hub2 = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    let reopen = hub2.sample_reset_perf();
    assert_eq!(
        reopen.get_coin, 0,
        "SH reindex must use stored vin aux, not get_txout"
    );
    assert!(
        !rbitcoin_net::testutil::script_txs(&hub2, &sh).is_empty(),
        "reopen SH index from stored hashes"
    );
    hub2.set_relay_enabled(true);
    assert_eq!(hub2.unbroadcast_count(), 1);
    let mut rx = hub2.subscribe_announces();
    hub2.rebroadcast_unbroadcast();
    let got = rx.try_recv().expect("mockscheduler rebroadcast");
    assert_eq!(got.txid, tx.compute_txid());
    rbitcoin_log::capture_logs(true);
    assert_eq!(hub2.remove_for_block(&[tx.compute_txid()]), 1);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let needle = format!(
        "p2p: local tx {} left the unbroadcast set before a peer fetched it",
        tx.compute_txid()
    );
    assert!(logs.iter().any(|(_, m)| *m == needle), "{logs:?}");
    assert_eq!(hub2.unbroadcast_count(), 0);
}

/// A private broadcast outlives a restart. The local tx that no peer has sent
/// back yet stays hidden from standing peers and is queued again, with or
/// without a clean shutdown. One that came back, one that left the pool and a
/// peer's tx are ordinary after the restart.
#[tokio::test]
async fn private_broadcast_resumes_after_a_restart() {
    let (_store, q, cbs) = pad_cbs(12);
    let (mp, hub) = open_relay_hub(Arc::clone(&q));
    hub.set_isolated_broadcast(true);
    let tx = |n: usize| spend_true(cbs[n], 1_000, op_true_script());
    let (waiting, back, mined, peers) = (tx(1), tx(2), tx(3), tx(4));
    for local in [&back, &mined, &waiting] {
        hub.accept_tx_from_async(local.clone(), TxOrigin::Local)
            .await
            .expect("local tx");
        let id = local.compute_txid();
        assert_eq!(hub.next_isolated().await.0, id);
        isolated_sent(&hub, &id);
    }
    hub.accept_tx_from_async(peers.clone(), TxOrigin::Relay(Some(1)))
        .await
        .expect("peer tx");
    let waiting = waiting.compute_txid();
    let shown = [back.compute_txid(), peers.compute_txid()];
    hub.note_returned(&shown[0]);
    let mined = mined.compute_txid();
    assert_eq!(hub.remove_for_block(&[mined]), 1);
    hub.flush().expect("flush");

    // The second pass stops without a flush.
    let mut hub = hub;
    for pass in ["clean stop", "crash"] {
        drop(hub);
        hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        assert!(!hub.is_local_origin(&mined), "{pass}: gone from the pool");
        hub.set_isolated_broadcast(true);
        assert!(hub.skip_standing_inv(&waiting), "{pass}: still private");
        for id in &shown {
            assert!(hub.contains(id), "{pass}: reloaded");
            assert!(!hub.skip_standing_inv(id), "{pass}: public");
        }
        let (next, behind) = tokio::time::timeout(Duration::from_secs(10), hub.next_isolated())
            .await
            .expect("queued again");
        assert_eq!((next, behind), (waiting, 0), "{pass}");
        isolated_sent(&hub, &waiting);
    }

    // A standing peer sends it back mid-send, and the send ends while a block
    // or an admit holds the pool. It is still queued for the standing peers.
    let (next, _) = {
        hub.requeue_unreturned();
        hub.note_mock_now(u64::from(u32::MAX));
        hub.requeue_unreturned();
        tokio::time::timeout(Duration::from_secs(10), hub.next_isolated())
            .await
            .expect("sent again")
    };
    assert_eq!(next, waiting);
    hub.note_returned(&waiting);
    {
        let _busy = hub.lock_write();
        isolated_sent(&hub, &waiting);
    }
    assert!(!hub.skip_standing_inv(&waiting), "public");
    let outbound = rbitcoin_net::inv_bucket::InvDirection::Outbound;
    hub.set_inv_tokens(outbound, 1_000.0, 1_000_000.0);
    hub.drain_inv_backlog(u64::from(u32::MAX) * 1_000);
    let (_, invs) = hub.take_released_invs(outbound, 0, usize::MAX);
    assert!(
        invs.iter().any(|(_, txid, _)| *txid == waiting),
        "never announced: {} other rows",
        invs.len()
    );

    // The admit itself saves the list: a crash right after the pool reached
    // the disk keeps the tx private.
    let late = tx(5);
    hub.accept_tx_from_async(late.clone(), TxOrigin::Local)
        .await
        .expect("late");
    hub.lock_write().flush().expect("pool only");
    drop(hub);
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_isolated_broadcast(true);
    assert!(hub.contains(&late.compute_txid()));
    assert!(hub.skip_standing_inv(&late.compute_txid()));
}

/// The unbroadcast set is replaced by a synced rename, never truncated in place.
#[test]
fn unbroadcast_set_is_published_through_a_synced_rename() {
    let dir = tmp();
    let mut set = std::collections::HashSet::new();
    set.insert(Txid::from_byte_array([1u8; 32]));
    rbitcoin_store::file::arm_fsync_dir_trace();
    persist_txid_file(&dir, UNBROADCAST_FILE, &set).unwrap();
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    assert!(
        synced.iter().any(|d| d == dir.path()),
        "unbroadcast name not synced: {synced:?}"
    );
    assert_eq!(load_txid_file(&dir, UNBROADCAST_FILE), set);
}

/// `importmempool` logs each Core `LoadMempool` outcome: a fresh admit, a
/// duplicate, an expired entry, and a tx that cannot enter.
#[test]
fn importmempool_counts_each_load_outcome() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    hub.note_mock_now(10_000);
    hub.set_expiry_hours(1);
    let spk = op_true_script();
    let ok = spend_true(cbs[8], 1_000, spk.clone());
    let expired = spend_true(cbs[9], 1_000, spk.clone());
    let mut missing = spend_true(cbs[10], 1_000, spk);
    missing.input[0].previous_output.txid = Txid::from_byte_array([0xcd; 32]);
    let dat = CoreMempoolDat {
        txs: vec![
            CoreDatTx {
                tx: ok.clone(),
                time: 10_000,
                fee_delta: 0,
            },
            CoreDatTx {
                tx: ok.clone(),
                time: 10_000,
                fee_delta: 0,
            },
            CoreDatTx {
                tx: expired.clone(),
                time: 10_000 - 3600 - 5,
                fee_delta: 0,
            },
            CoreDatTx {
                tx: missing,
                time: 10_000,
                fee_delta: 0,
            },
        ],
        deltas: Default::default(),
        unbroadcast: Default::default(),
    };
    rbitcoin_log::capture_logs(true);
    hub.load_core_mempool_dat(
        dat,
        CoreDatImport {
            use_current_time: false,
            apply_fee_delta_priority: false,
            apply_unbroadcast_set: false,
        },
    );
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        logs.iter().any(|(_, line)| line.contains(
            "Imported mempool transactions from file: 1 succeeded, 1 failed, 1 expired, 1 already there, 0 waiting for initial broadcast"
        )),
        "import log must name each outcome, got {logs:?}"
    );
    assert!(hub.contains(&ok.compute_txid()));
    assert!(!hub.contains(&expired.compute_txid()));
}

#[test]
fn scripthash_reopen_drops_parent_then_child() {
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = pad_cbs(12);
    let spk = op_true_script();
    let sh = script_hash(spk.as_bytes());
    let (mp, hub) = open_relay_hub(Arc::clone(&q));
    let mut rx = hub.subscribe_announces();
    let parent = spend_true(cbs[2], 1_000, spk.clone());
    hub.admit(&parent).expect("accept");
    let ann = rx.try_recv().expect("announce");
    assert!(ann.scripthashes.contains(&sh));
    let child = tx_v2(
        vec![tx_in_rbf(parent.compute_txid(), 0)],
        vec![op_true_out(49_9998_0000)],
    );
    hub.admit(&child).expect("child");
    assert!(rbitcoin_net::testutil::script_txs(&hub, &sh).len() >= 2);
    hub.flush().unwrap();
    drop(hub);
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    assert!(rbitcoin_net::testutil::script_txs(&hub, &sh).len() >= 2);
    assert!(hub.remove_for_block(&[parent.compute_txid()]) >= 1);
    assert!(!rbitcoin_net::testutil::script_txs(&hub, &sh).is_empty());
    assert!(hub.remove_for_block(&[child.compute_txid()]) >= 1);
    assert!(rbitcoin_net::testutil::script_txs(&hub, &sh).is_empty());
}

#[allow(clippy::cognitive_complexity)] // one mempool session: later beats see earlier accepts
#[test]
fn live_pool_recent_accepts_and_1p1c_rollback() {
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = pad_cbs(12);
    let spk = op_true_script();
    let sh = script_hash(spk.as_bytes());
    let (_mp, hub) = open_relay_hub(Arc::clone(&q));
    let mut ann_rx = hub.subscribe_announces();
    let provider = QueryUtxoProvider::new(q.as_ref());
    let op0 = OutPoint {
        txid: cbs[3],
        vout: 0,
    };
    assert!(provider.get_txout(&op0).is_some());
    let cheap = spend_true(cbs[9], 1, spk.clone());
    assert!(matches!(
        hub.admit(&cheap),
        Err(AcceptError::Policy("min relay fee"))
    ));
    assert!(
        !hub.try_recent_reject(&cheap.compute_wtxid()),
        "min-relay is reconsiderable; must not skip a later ATMP"
    );
    let coinbase = Transaction {
        version: Version::ONE,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint::null(),
            script_sig: ScriptBuf::from_bytes(vec![0x00, 0x01]),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![tx_out(50, spk.clone())],
    };
    assert!(matches!(hub.admit(&coinbase), Err(AcceptError::Coinbase)));
    assert!(hub.try_recent_reject(&coinbase.compute_wtxid()));
    hub.note_recent_confirmed(&[]);
    assert!(
        !hub.try_recent_reject(&coinbase.compute_wtxid()),
        "tip connect must forget recent_rejects"
    );
    assert!(hub.recent_accepts().is_empty());
    let parent = spend_true(cbs[3], 1_000, spk.clone());
    let pr = hub.admit(&parent).expect("accept parent");
    assert_eq!(pr.txid, parent.compute_txid());
    assert!(ann_rx.try_recv().is_ok());
    let recent = hub.recent_accepts();
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].txid, parent.compute_txid());
    assert_eq!(recent[0].fee_sat, 1_000);
    let child = tx_v2(
        vec![tx_in_rbf(parent.compute_txid(), 0)],
        vec![tx_out(50_0000_0000 - 2_000, spk.clone())],
    );
    let second = spend_true(cbs[4], 5_000, ScriptBuf::from_bytes(vec![0x52]));
    let second_id = second.compute_txid();
    hub.admit(&child).expect("child");
    let pkg = block_on_test(hub.accept_package_async(vec![second])).expect("package");
    assert_eq!(pkg.members.len(), 1);
    assert_eq!(pkg.package_floor_sat_kvb, None, "it met the floor alone");
    assert_eq!(hub.live_count(), 3);
    let newest_first: Vec<Txid> = hub.recent_accepts().iter().map(|r| r.txid).collect();
    assert_eq!(
        newest_first,
        [second_id, child.compute_txid(), parent.compute_txid()]
    );
    assert!(hub.contains(&parent.compute_txid()));
    let wtxid = parent.compute_wtxid();
    assert!(hub.contains_wtxid(&wtxid));
    assert!(hub.get_tx_by_wtxid(&wtxid).is_some());
    assert!(!hub.fee_histogram().is_empty());
    let e1 = hub.estimate_fee_btc_per_kb(1);
    let e5 = hub.estimate_fee_btc_per_kb(5);
    let e144 = hub.estimate_fee_btc_per_kb(144);
    // Flow is cold on a fresh hub and the chain has no fee history:
    // a thin live pool alone does not set a guess.
    assert!(
        e1 < 0.0 && e5 < 0.0 && e144 < 0.0,
        "cold flow without history: e1={e1} e5={e5} e144={e144}"
    );
    let spent = hub.spent_outpoints();
    assert!(spent.contains(&op0));
    let rows = rbitcoin_net::testutil::script_txs(&hub, &sh);
    assert!(rows.len() >= 2);
    assert!(rows.iter().any(|r| r.height == -1));
    let delta = rbitcoin_net::testutil::script_delta(&hub, &sh).unwrap();
    assert_eq!(delta, 50_0000_0000 - 2_000 - 50_0000_0000 - 50_0000_0000);
    assert!(hub.is_relay_servable(&wtxid, hub.next_relay_seq.load(Ordering::Relaxed)));
    assert!(hub.remove_for_block(&[parent.compute_txid()]) >= 1);
    hub.mark_fee_dirty();
    let e1b = hub.estimate_fee_btc_per_kb(1);
    let e144b = hub.estimate_fee_btc_per_kb(144);
    assert!(
        e1b < 0.0 && e144b < 0.0,
        "a confirm does not warm flow or add history: e1={e1b} e144={e144b}"
    );
    assert!(
        !hub.contains_wtxid(&wtxid),
        "wtxid index must drop with the live entry"
    );
    assert!(hub.get_tx_by_wtxid(&wtxid).is_none());
    assert!(
        !hub.is_relay_servable(&wtxid, u64::MAX),
        "unindex must drop relay maps with the live graph entry"
    );
    assert!(hub.list_live().len() < 3);

    let hub = Arc::new(hub);
    hub.set_min_relay_sat_kvb(50_000);
    let lp = Transaction {
        output: vec![
            tx_out(25_0000_0000, spk.clone()),
            tx_out(25_0000_0000 - 200, spk.clone()),
        ],
        ..spend_true(cbs[9], 0, spk.clone())
    };
    let lpid = lp.compute_txid();
    assert!(matches!(
        peer_tx(&hub, &lp, 7),
        Err(AcceptError::Policy("min relay fee"))
    ));
    let one_sat = spend_vout(OutPoint::new(lpid, 0), 25_0000_0000 - 1);
    assert!(matches!(
        peer_tx(&hub, &one_sat, 8),
        Err(AcceptError::Orphaned { .. })
    ));
    let payer = spend_vout(OutPoint::new(lpid, 1), 1_000);
    assert!(matches!(
        peer_tx(&hub, &payer, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert_eq!(hub.orphan_count(), 2);
    peer_tx(&hub, &lp, 7).expect("peer 1p1c must admit parent+child");
    assert!(hub.contains(&lpid));
    assert!(hub.contains(&payer.compute_txid()));
    assert!(!hub.is_local_origin(&lpid));
    assert!(
        !hub.contains(&one_sat.compute_txid()),
        "1-sat sibling must not ride 1p1c promote at floor 0"
    );
    assert_eq!(hub.orphan_count(), 0);
    let sib = spend_vout(OutPoint::new(lpid, 0), 25_0000_0000 - 10_000);
    let (sib_id, sib_w) = (sib.compute_txid(), sib.compute_wtxid());
    hub.admit(&sib).expect("paying sibling of live parent");
    assert!(hub.relay_seq_of(&sib_w).is_some());
    assert!(hub.accept_time_txid(&sib_id).is_some());
    // Local submit does not pair a child with an extra-compact parent (Core parity).
    let lp2 = Transaction {
        output: vec![
            tx_out(25_0000_0000, spk.clone()),
            tx_out(25_0000_0000 - 200, spk.clone()),
        ],
        ..spend_true(cbs[8], 0, spk.clone())
    };
    let lp2_id = lp2.compute_txid();
    assert!(matches!(
        hub.admit(&lp2),
        Err(AcceptError::Policy("min relay fee"))
    ));
    let payer2 = spend_vout(OutPoint::new(lp2_id, 1), 1_000);
    assert!(matches!(
        block_on(hub.accept_tx_from_async(payer2, TxOrigin::Local)),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(!hub.contains(&lp2_id));
}

#[test]
fn accept_stage_meters_then_expiry_drops_stale_child() {
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = pad_cbs(12);
    let spk = op_true_script();
    let sh = script_hash(spk.as_bytes());
    let (_mp, hub) = open_relay_hub(Arc::clone(&q));
    let _ = hub.sample_reset_perf();
    let mut fee_sum = 0i64;
    let mut spends = Vec::new();
    for (i, cbtxid) in cbs[5..8].iter().enumerate() {
        let fee = 1_000u64 + i as u64;
        fee_sum += fee as i64;
        let tx = spend_true(*cbtxid, fee, spk.clone());
        hub.admit(&tx).expect("accept spend");
        spends.push(tx.compute_txid());
    }
    let n = 3u64;
    assert_eq!(hub.accept_totals(), (n, 0));
    let s = hub.sample_reset_perf();
    assert_eq!(s.accepts, n);
    assert_eq!(s.tip_mtp, 1, "same tip must compute MTP once");
    assert_eq!(
        s.expire_full_scans, 0,
        "young pool must not walk accept_at for expiry"
    );
    assert!(s.accept_us > 0);
    assert!(s.accept_lock_us > 0);
    assert!(s.accept_utxo_us > 0);
    assert!(s.accept_script_us > 0);
    assert!(s.accept_durable_us > 0);
    assert!(
        s.accept_lock_us >= s.accept_durable_us,
        "lock_us={} durable_us={}",
        s.accept_lock_us,
        s.accept_durable_us
    );
    assert!(
        s.accept_us >= s.accept_script_us,
        "wall={} script={}",
        s.accept_us,
        s.accept_script_us
    );
    let z = hub.sample_reset_perf();
    assert_eq!(z.accepts, 0);
    let unused = script_hash(&[0x00]);
    assert_eq!(
        rbitcoin_net::testutil::script_delta(&hub, &unused).unwrap(),
        0
    );
    let s = hub.sample_reset_perf();
    assert_eq!(s.delta_prevouts, 0);
    assert_eq!(
        rbitcoin_net::testutil::script_delta(&hub, &sh).unwrap(),
        -fee_sum
    );

    // `mempool_expiry.py`: a new tx past -mempoolexpiry drops every
    // older tx with its child, and keeps prioritisetransaction.
    let child = spend_true(spends[0], 2_000, spk.clone());
    hub.admit(&child).expect("child");
    hub.prioritise_tx(spends[0], 50_000);
    hub.set_expiry_hours(1);
    hub.note_mock_now(hub.relay_now_secs() + 3600 + 5);
    let trigger = spend_true(cbs[10], 3_000, spk.clone());
    hub.admit(&trigger).expect("trigger expires stale");
    assert_eq!(hub.live_count(), 1);
    assert!(hub.contains(&trigger.compute_txid()));
    assert_eq!(hub.fee_delta(&spends[0]), 50_000);
    assert_eq!(hub.sample_reset_perf().expire_full_scans, 1);
}

#[test]
fn missing_vin_aux_batches_class_a_on_open() {
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = pad_cbs(12);
    let spk = op_true_script();
    let sh = script_hash(spk.as_bytes());
    let mp = tmp();
    let tx = spend_true(cbs[0], 1_000, spk.clone());
    let tid = tx.compute_txid();
    let wtxid = tx.compute_wtxid();
    {
        let mut store = rbitcoin_mempool::Mempool::open_or_create(&mp).unwrap();
        store
            .append_live_tx(&tx, &tid, &wtxid, 1_000, 400, 0, 1_700_000_000, &[])
            .unwrap();
        store.flush().unwrap();
    }
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    let s = hub.sample_reset_perf();
    assert_eq!(
        s.get_coin, 0,
        "missing-aux fill must batch Class A, not get_txout"
    );
    assert!(
        !rbitcoin_net::testutil::script_txs(&hub, &sh).is_empty(),
        "batch-fill the vin that lacked aux"
    );
}

/// Open reads a confirmed parent's outputs with one body read, however many
/// pool inputs without a stored prevout hash spend it. Each spend is indexed
/// under the script of the output it spends, and a vout past the parent's
/// outputs adds no hash.
#[cfg(debug_assertions)]
#[test]
fn open_reads_each_confirmed_parent_once_for_its_spent_outputs() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = pad_cbs(2);
    let params = ChainParams::regtest();
    let tip_h = q.tip_height().expect("tip").0;
    let rec = q
        .get_header(q.tip_header_fk().unwrap().expect("tip header"))
        .unwrap();
    // Parent `p` pays `outs[p]` outputs, output `v` to `<p> <v> OP_2DROP OP_TRUE`.
    let outs = [6u8, 5];
    let parents: Vec<Transaction> = outs
        .iter()
        .zip(&cbs)
        .enumerate()
        .map(|(p, (&n, cb))| {
            let mut tx = spend_true(*cb, 0, ScriptBuf::new());
            tx.output = (0..n)
                .map(|v| {
                    tx_out(
                        2_000,
                        ScriptBuf::from_bytes(vec![0x01, p as u8, 0x01, v, 0x6d, 0x51]),
                    )
                })
                .collect();
            tx
        })
        .collect();
    let block = rbitcoin_consensus::mine_regtest_paying(
        bitcoin::BlockHash::from_byte_array(rec.hash),
        rec.timestamp + 600,
        tip_h + 1,
        op_true_script(),
        parents.clone(),
    );
    rbitcoin_query::accept_and_connect_block(
        &q,
        &params,
        Height(tip_h + 1),
        &block,
        Milestone::NONE,
    )
    .unwrap();
    let mut spends: Vec<(Transaction, Option<ScriptBuf>)> = parents
        .iter()
        .flat_map(|parent| {
            let txid = parent.compute_txid();
            parent.output.iter().enumerate().map(move |(v, o)| {
                let prev = OutPoint {
                    txid,
                    vout: v as u32,
                };
                (spend_vout(prev, 1_000), Some(o.script_pubkey.clone()))
            })
        })
        .collect();
    let past_end = OutPoint {
        txid: parents[0].compute_txid(),
        vout: u32::from(outs[0]),
    };
    spends.push((spend_vout(past_end, 1_000), None));
    let mp = tmp();
    {
        let mut pool = rbitcoin_mempool::Mempool::open_or_create(&mp).unwrap();
        for (tx, _) in &spends {
            let (tid, wtxid) = (tx.compute_txid(), tx.compute_wtxid());
            pool.append_live_tx(tx, &tid, &wtxid, 1_000, 400, 0, 1_700_000_000, &[])
                .unwrap();
        }
        pool.flush().unwrap();
    }
    let _ = q.store().txs.sample_reset_body_decodes();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    assert_eq!(
        q.store().txs.sample_reset_body_decodes(),
        parents.len() as u64,
        "one body read per parent"
    );
    for (tx, spent) in &spends {
        assert!(hub.try_contains(&tx.compute_txid()));
        let Some(spent) = spent else { continue };
        let rows: Vec<[u8; 32]> =
            rbitcoin_net::testutil::script_txs(&hub, &script_hash(spent.as_bytes()))
                .iter()
                .map(|r| r.txid)
                .collect();
        assert_eq!(
            rows,
            vec![tx.compute_txid().to_byte_array()],
            "{} indexed under the script it spends",
            tx.input[0].previous_output
        );
    }
    drop(hub);
    drop(q);
}

#[test]
fn open_recomputes_unknown_sigops_and_drops_unresolvable() {
    let (_store, q, cbs) = pad_cbs(12);
    let spk = op_true_script();
    // Unknown sigop cost (schema-2 migrate): open recomputes it from
    // chain coins and drops the entry whose input is not a coin.
    let mp = tmp();
    // OP_CHECKSIG output: one legacy sigop, cost 4.
    let ok = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0xac]));
    let gone = spend_true(Txid::from_byte_array([0xee; 32]), 1_000, spk.clone());
    {
        let mut store = rbitcoin_mempool::Mempool::open_or_create(&mp).unwrap();
        for tx in [&ok, &gone] {
            let (tid, wtxid) = (tx.compute_txid(), tx.compute_wtxid());
            store
                .append_live_tx(tx, &tid, &wtxid, 1_000, 400, u64::MAX, 1_700_000_000, &[])
                .unwrap();
        }
        store.flush().unwrap();
    }
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.recheck_loaded();
    let picked: Vec<_> = hub
        .select_block_template(hub.template_budget(0))
        .into_iter()
        .map(|(_, s)| (s.txid, s.sigop_cost))
        .collect();
    assert_eq!(picked, vec![(ok.compute_txid(), 4)]);
    assert!(
        !hub.contains(&gone.compute_txid()),
        "unresolvable input evicted"
    );
}

/// Open a hub over a pool whose live rows carry `(tx, fee, weight, sigop_cost)`.
fn hub_with_live_rows(
    q: &Arc<Query>,
    rows: &[(&Transaction, u64, u64, u64)],
) -> (rbitcoin_store::testutil::TempDir, Arc<MempoolHub>) {
    let mp = tmp();
    {
        let mut store = rbitcoin_mempool::Mempool::open_or_create(&mp).unwrap();
        for (tx, fee, weight, sigops) in rows {
            let (tid, wtxid) = (tx.compute_txid(), tx.compute_wtxid());
            store
                .append_live_tx(tx, &tid, &wtxid, *fee, *weight, *sigops, 1_700_000_000, &[])
                .unwrap();
        }
        store.flush().unwrap();
    }
    let hub = MempoolHub::open(&mp, Arc::clone(q)).unwrap();
    (mp, hub)
}

#[test]
fn sigop_adjusted_weight_feeds_cluster_and_confirm_memory() {
    let (_store, q, cbs) = pad_cbs(12);
    let spk = op_true_script();
    // Sigop-adjusted weight: max(400, 100 * 20) until bps is 0.
    let tx = spend_true(cbs[0], 1_000, spk.clone());
    let tid = tx.compute_txid();
    let (_mp, hub) = hub_with_live_rows(&q, &[(&tx, 1_000, 400, 100)]);
    assert_eq!(hub.get_live_adjusted_weight(&tid), Some(2_000));
    // Core `getmempoolcluster` `clusterweight` is sigop-adjusted.
    assert_eq!(hub.cluster_rpc(&tid).unwrap().0, 2_000);
    // Feefilter announce gate: Core `txinfo.vsize` is sigop-adjusted.
    assert_eq!(hub.try_get_live_meta(&tid), Some((1_000, 2_000)));
    hub.set_bytes_per_sigop(0);
    assert_eq!(hub.get_live_adjusted_weight(&tid), Some(400));
    assert_eq!(hub.cluster_rpc(&tid).unwrap().0, 400);
    assert_eq!(hub.get_live_adjusted_weight(&Txid::all_zeros()), None);
    hub.set_bytes_per_sigop(20);
    // Confirmed feerate memory: 1_000 sat on 500 adjusted vB (raw 100).
    hub.set_relay_enabled(true);
    assert_eq!(hub.remove_for_block(&[tid]), 1);
    assert_eq!(hub.confirm_memory_floor_sat_per_kvb(), Some(2_000));
}

/// Core `getmempoolfeeratediagram`: `(0, 0)`, then running totals of
/// sigop-adjusted weight and modified fee over every chunk in Core's chunk
/// order. `high` and `low` both truncate to 1980 sat/kvB; the cheaper one
/// (1000 / 2020 WU) is the higher feerate and comes first. A parent and its
/// child at the same feerate stay two chunks and come out in linearization
/// order (equal-feerate prefix weight), the larger parent first. A chunk
/// prioritised below zero is the last point.
#[test]
fn feerate_diagram_is_cumulative_in_core_chunk_order() {
    let (_store, q, cbs) = pad_cbs(12);
    let spk = op_true_script();
    let high = spend_true(cbs[0], 1_000, spk.clone());
    let low = spend_true(cbs[1], 1_089, spk.clone());
    let parent = spend_true(cbs[2], 600, spk.clone());
    let child = spend_vout(
        OutPoint {
            txid: parent.compute_txid(),
            vout: 0,
        },
        parent.output[0].value.to_sat() - 200,
    );
    let neg = spend_true(cbs[3], 100, spk);
    let (_mp, hub) = hub_with_live_rows(
        &q,
        &[
            (&low, 1_089, 2_200, 0),
            (&high, 1_000, 400, 101),
            (&parent, 600, 600, 0),
            (&child, 200, 200, 0),
            (&neg, 100, 400, 0),
        ],
    );
    hub.prioritise_tx(neg.compute_txid(), -300);
    assert_eq!(
        hub.feerate_diagram(),
        vec![
            (0, 0),
            (600, 600),
            (800, 800),
            (2_820, 1_800),
            (5_020, 2_889),
            (5_420, 2_689),
        ]
    );
}

/// Over-standard sigops (still within block limit) fit a block template, and
/// `chain_create_fks` skips unconfirmed mempool parents unless known confirmed.
#[test]
fn over_standard_sigops_and_chain_create_fks_mempool_parent() {
    let (_store, q, cbs) = pad_cbs(12);
    let (_mp, hub) = open_relay_hub(q);
    let spk = op_true_script();

    // 1. 4001 legacy CHECKSIG x 4 = 16004 sigops fits a block template.
    let sigop_tx = spend_true(cbs[11], 100_000, ScriptBuf::from_bytes(vec![0xac; 4_001]));
    hub.admit(&sigop_tx).expect("16004 sigop cost fits a block");
    let picked = hub.select_block_template(hub.template_budget(0));
    assert_eq!(picked.len(), 1);
    assert_eq!(*picked[0].0, sigop_tx);
    assert_eq!(
        (picked[0].1.fee_sat, picked[0].1.sigop_cost),
        (100_000, 16_004)
    );

    // 2. Unconfirmed mempool parent skipped unless resident; confirmed coinbase included.
    let parent = spend_true(cbs[0], 10_000, spk.clone());
    hub.admit(&parent).expect("parent");
    let child = spend_vout(OutPoint::new(parent.compute_txid(), 0), 49_9980_0000);
    hub.admit(&child).expect("child");
    let g = hub.lock_read();
    let empty = HashSet::new();
    let (op_fk, missing) = hub
        .chain_create_fks(&g, &[child.compute_txid()], &empty)
        .expect("create fks");
    let parent_op = child.input[0].previous_output;
    assert!(!op_fk.contains_key(&parent_op) && !missing.contains(&parent_op));
    let mut resident = HashSet::new();
    resident.insert(parent.compute_txid());
    let (_op_fk, missing) = hub
        .chain_create_fks(&g, &[child.compute_txid()], &resident)
        .expect("resident parent");
    assert!(missing.contains(&parent_op));
    drop(g);

    let chain_spend = spend_true(cbs[1], 10_000, spk);
    hub.admit(&chain_spend).expect("chain spend");
    let g = hub.lock_read();
    let (op_fk, missing) = hub
        .chain_create_fks(&g, &[chain_spend.compute_txid()], &empty)
        .expect("chain create");
    assert!(op_fk.contains_key(&chain_spend.input[0].previous_output) && missing.is_empty());
}

/// Class C coinbase read errors, height-0 genesis coinbase handling, and
/// resolved-prevout re-reads after block disconnect and connect.
#[test]
fn coinbase_read_and_resolved_prevout_tip_changes() {
    use rbitcoin_consensus::{mine_regtest_paying, ChainParams, Milestone};
    use rbitcoin_mempool::{ChainPrevout, UtxoProvider};
    use rbitcoin_primitives::Height;
    use rbitcoin_query::accept_and_connect_block;

    // 1. Coinbase table error, height-0 flag=false, unset vs named genesis coinbase.
    let dir = tmp();
    let q = Query::open_or_create_tiny(&dir).unwrap();
    let params = ChainParams::regtest();
    let genesis = regtest_genesis();
    let accept = |q: &Query, height: u32, block: &bitcoin::Block| {
        accept_and_connect_block(q, &params, Height(height), block, Milestone::NONE).unwrap();
    };
    accept(&q, 0, &genesis);
    let op = OutPoint {
        txid: genesis.txdata[0].compute_txid(),
        vout: 0,
    };
    let provider = QueryUtxoProvider::new(&q);
    provider.coinbase_read.store(3, Ordering::Relaxed);
    assert!(matches!(
        provider.chain_prevout(&op),
        ChainPrevout::KnownUnavailable
    ));
    provider.coinbase_read.store(1, Ordering::Relaxed);
    assert!(matches!(
        provider.chain_prevout(&op),
        ChainPrevout::KnownUnavailable
    ));
    provider.coinbase_read.store(0, Ordering::Relaxed);
    match provider.chain_prevout(&op) {
        ChainPrevout::Unspent(coin) => assert!(coin.is_coinbase, "genesis is the coinbase"),
        ChainPrevout::KnownUnavailable => panic!("unset genesis id leaves the height-0 coinbase"),
        ChainPrevout::Unknown => panic!("genesis coinbase is a known create"),
    }
    q.set_genesis_coinbase_txid(genesis.txdata[0].compute_txid().to_byte_array());
    assert!(matches!(
        provider.chain_prevout(&op),
        ChainPrevout::KnownUnavailable
    ));

    // 2. Resolved prevout becomes Unknown after its block disconnects.
    let op_true = op_true_script();
    let b1 = mine_regtest_paying(
        genesis.block_hash(),
        genesis.header.time + 600,
        1,
        op_true.clone(),
        vec![],
    );
    accept(&q, 1, &b1);
    let b1_op = OutPoint::new(b1.txdata[0].compute_txid(), 0);
    let resolved = q
        .connected_tx_outputs_at(&b1_op.txid.to_byte_array(), &[b1_op.vout])
        .unwrap()
        .expect("connected output");
    let tip = q.tip_height().unwrap().0;
    q.disconnect_tip().unwrap();
    let _ = q.store().sample_reset_tip_txid_lookups();
    let result = QueryUtxoProvider::new(&q).chain_prevout_from_resolved(&b1_op, resolved, tip);
    assert!(matches!(result, ChainPrevout::Unknown), "got {result:?}");
    assert_eq!(q.store().sample_reset_tip_txid_lookups(), 1);

    // 3. Resolved prevout stays Unspent after empty connect, KnownUnavailable after spend.
    let (_store, q2, cbs) = copy_maturity_pad(3);
    let op2 = OutPoint::new(cbs[0], 0);
    let provider2 = QueryUtxoProvider::new(&q2);
    let capture = || {
        let res = q2
            .connected_tx_outputs_at(&op2.txid.to_byte_array(), &[op2.vout])
            .unwrap()
            .expect("connected output");
        (res, q2.tip_height().unwrap().0)
    };
    let connect = |txs: Vec<Transaction>| {
        let fk = q2.tip_header_fk().unwrap().expect("tip header");
        let rec = q2.get_header(fk).unwrap();
        let height = q2.tip_height().unwrap().0 + 1;
        let b = mine_regtest_paying(
            bitcoin::BlockHash::from_byte_array(rec.hash),
            rec.timestamp + 600,
            height,
            op_true.clone(),
            txs,
        );
        accept(&q2, height, &b);
    };
    let (resolved, tip) = capture();
    connect(vec![]);
    let _ = q2.store().sample_reset_tip_txid_lookups();
    let ChainPrevout::Unspent(coin) = provider2.chain_prevout_from_resolved(&op2, resolved, tip)
    else {
        panic!("expected unspent coin");
    };
    assert_eq!(coin.create_height, 1);
    assert_eq!(q2.store().sample_reset_tip_txid_lookups(), 1);

    let (resolved, tip) = capture();
    connect(vec![spend_true(op2.txid, 1_000, op_true.clone())]);
    let _ = q2.store().sample_reset_tip_txid_lookups();
    assert!(matches!(
        provider2.chain_prevout_from_resolved(&op2, resolved, tip),
        ChainPrevout::KnownUnavailable
    ));
    assert_eq!(q2.store().sample_reset_tip_txid_lookups(), 1);
}

/// BIP30 repeat: the newer copy of a coinbase txid disconnects after the
/// provider resolved it. The older copy is the connected row again, and a
/// confirmed spend already used its output, so the coin stays unavailable.
#[test]
fn resolved_prevout_rereads_the_older_spent_copy_after_a_disconnect() {
    use rbitcoin_consensus::{grind_regtest_pow, mine_regtest_paying, ChainParams, Milestone};

    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("prevout-bip30");
    let mut params = ChainParams::regtest();
    // BIP34 off lets two blocks carry one coinbase; BIP30 stays on.
    params.btc.bip34_height = u32::MAX;
    let op_true = op_true_script();
    let accept = |height, block: &bitcoin::Block| {
        rbitcoin_query::accept_and_connect_block(
            &q,
            &params,
            Height(height),
            block,
            Milestone::NONE,
        )
        .unwrap();
    };
    let cb = Transaction {
        version: Version::ONE,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint::null(),
            script_sig: ScriptBuf::from_bytes(vec![0x51, 0x51]),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![pay_true(50_0000_0000)],
    };
    let with_cb = |prev, time, height| {
        let mut b = mine_regtest_paying(prev, time, height, op_true.clone(), vec![]);
        b.txdata[0] = cb.clone();
        seal_merkle(&mut b);
        grind_regtest_pow(&mut b.header);
        b
    };
    let genesis = regtest_genesis();
    accept(0, &genesis);
    let first = with_cb(genesis.block_hash(), genesis.header.time + 600, 1);
    accept(1, &first);
    let (tip, time, _) = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        first.block_hash(),
        first.header.time,
        2,
        101,
        0,
    );
    let op = OutPoint::new(cb.compute_txid(), 0);
    let spend = spend_true(op.txid, 1_000, op_true.clone());
    let spent = mine_regtest_paying(tip, time + 600, 102, op_true.clone(), vec![spend]);
    accept(102, &spent);
    let repeat = with_cb(spent.block_hash(), spent.header.time + 600, 103);
    accept(103, &repeat);
    let resolved = q
        .connected_tx_outputs_at(&op.txid.to_byte_array(), &[op.vout])
        .unwrap()
        .expect("connected output");
    assert_eq!(resolved.1, 103, "the newer copy is the connected row");
    let tip = q.tip_height().unwrap().0;

    q.disconnect_tip().unwrap();

    let provider = QueryUtxoProvider::new(&q);
    let _ = q.store().sample_reset_tip_txid_lookups();
    let result = provider.chain_prevout_from_resolved(&op, resolved, tip);
    assert!(
        matches!(result, ChainPrevout::KnownUnavailable),
        "got {result:?}"
    );
    assert_eq!(q.store().sample_reset_tip_txid_lookups(), 1);
    let fresh = provider.chain_prevout(&op);
    assert!(
        matches!(fresh, ChainPrevout::KnownUnavailable),
        "got {fresh:?}"
    );
}

/// A relative time lock is measured from the coin's median time. A failed read
/// of it is no coin, not a coin from time zero whose lock is long over.
fn a_time_locked_coin_needs_its_median_time(q: &Query, timed: &Transaction) {
    let coins = rbitcoin_net::tx_relay::QueryUtxoProvider::new(q);
    coins.note_spender(timed);
    let spent = timed.input[0].previous_output;
    let coin = coins.get_coin(&spent).unwrap();
    assert!(coin.create_mtp > 0);
    Query::fail_header_reads_at_height(Some(coin.create_height - 1));
    let unread = coins.get_coin(&spent);
    Query::fail_header_reads_at_height(None);
    assert!(unread.is_none(), "{unread:?}");
}

/// Non-coinbase, no BIP68 time-lock: one packed body decode per coin
/// lookup and no create MTP. The parent has two outputs with distinct
/// values and the child spends vout 1, so the fee pins the vout index.
/// A spend of the tip coinbase is `ImmatureCoinbase`: coinbase-ness comes
/// from the Class C coinbase table, not the parent's inputs.
/// A satisfied time-lock spend must survive `evict_after_reorg`.
#[test]
fn get_coin_decodes_once_and_skips_mtp_without_time_lock() {
    let (_store, owned_q, owned_cbs) = copy_maturity_pad(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_primitives::Height;
    use rbitcoin_query::accept_and_connect_block;
    use rbitcoin_store::script_hash;

    let params = ChainParams::regtest();
    let tip_h = q.tip_height().expect("tip").0;
    let fk = q.tip_header_fk().unwrap().expect("tip header");
    let rec = q.get_header(fk).unwrap();
    let tip = bitcoin::BlockHash::from_byte_array(rec.hash);
    let next = tip_h + 1;
    let spk = op_true_script();
    let mut confirmed = spend_true(cbs[0], 1_000, spk.clone());
    let total = confirmed.output[0].value.to_sat();
    confirmed.output = vec![
        tx_out(5_000, spk.clone()),
        tx_out(total - 5_000, spk.clone()),
    ];
    let b = rbitcoin_consensus::mine_regtest_paying(
        tip,
        rec.timestamp + 600,
        next,
        spk.clone(),
        vec![confirmed.clone()],
    );
    accept_and_connect_block(q, &params, Height(next), &b, Milestone::NONE).unwrap();
    q.apply_sh_pending().unwrap();
    let (_mp, hub) = open_relay_hub(Arc::clone(q));
    let _ = hub.sample_reset_perf();
    let child = tx_v2(
        vec![tx_in_rbf(confirmed.compute_txid(), 1)],
        vec![tx_out(
            confirmed.output[1].value.to_sat() - 1_000,
            spk.clone(),
        )],
    );
    let _ = q.store().txs.sample_reset_body_decodes();
    let _ = q.store().sample_reset_tip_txid_lookups();
    hub.admit(&child).expect("non-coinbase chain spend");
    assert_eq!(
        q.store().sample_reset_tip_txid_lookups(),
        2,
        "resolve the confirmed parent once in prepare and once in the recheck"
    );
    assert_eq!(
        hub.get_live_meta(&child.compute_txid()).map(|(fee, _)| fee),
        Some(1_000),
        "the coin is vout 1's value; vout 0 holds 5_000 sat"
    );
    let s = hub.sample_reset_perf();
    assert_eq!(
        s.get_coin, 2,
        "prepare and the pre-lock recheck each resolve the coin once (got {})",
        s.get_coin
    );
    assert_eq!(
        q.store().txs.sample_reset_body_decodes(),
        s.get_coin,
        "one packed body decode per get_coin; the fk resolve verifies txid.body only"
    );
    assert_eq!(
        s.get_coin_create_mtp, 0,
        "no BIP68 time-lock must not compute create MTP"
    );
    let immature = spend_true(b.txdata[0].compute_txid(), 1_000, spk.clone());
    let err = hub.admit(&immature).unwrap_err();
    assert!(
        matches!(err, AcceptError::ImmatureCoinbase),
        "the tip coinbase is inside the maturity window, got {err}"
    );
    assert!(
        !rbitcoin_net::testutil::script_txs(&hub, &script_hash(spk.as_bytes())).is_empty(),
        "output script must still hit SH overlay"
    );
    let err = hub.admit(&confirmed).unwrap_err();
    assert!(
        matches!(err, AcceptError::Policy("txn-already-known")),
        "a confirmed body is txn-already-known, not an orphan, got {err}"
    );
    assert_eq!(hub.orphan_count(), 0);
    assert!(
        hub.try_contains(&confirmed.compute_txid()),
        "INV AlreadyHave for Class A txid"
    );
    assert!(
        !hub.try_contains_wtxid(&confirmed.compute_wtxid()),
        "wtxid AlreadyHave needs the recent-confirmed ring"
    );
    hub.note_recent_confirmed(std::slice::from_ref(&confirmed));
    assert!(hub.try_contains_wtxid(&confirmed.compute_wtxid()));
    assert!(
        hub.try_contains(&confirmed.compute_txid()),
        "recent-confirmed ring AlreadyHave for txid"
    );
    hub.note_recent_confirmed(std::slice::from_ref(&confirmed));
    hub.clear_recent_confirmed();
    assert!(
        !hub.try_contains_wtxid(&confirmed.compute_wtxid()),
        "reorg must drop wtxid AlreadyHave"
    );
    assert!(hub.try_contains(&confirmed.compute_txid()));
    let oob = tx_v2(
        vec![tx_in_rbf(confirmed.compute_txid(), 99)],
        vec![tx_out(1, spk.clone())],
    );
    let err = hub.admit(&oob).unwrap_err();
    assert!(
        matches!(err, AcceptError::MissingPrevout(_)),
        "confirmed create missing vout must not park, got {err}"
    );
    assert_eq!(hub.orphan_count(), 0);

    hub.remove_for_block(&[child.compute_txid()]);
    q.disconnect_tip().unwrap();
    let ghost = tx_v2(
        vec![tx_in_rbf(confirmed.compute_txid(), 0)],
        vec![tx_out(
            confirmed.output[0].value.to_sat() - 2_000,
            spk.clone(),
        )],
    );
    let err = hub.admit(&ghost).unwrap_err();
    assert!(
        matches!(err, AcceptError::Orphaned { .. }),
        "disconnected create (no height) must park, got {err}"
    );

    let _ = hub.sample_reset_perf();
    let timed = tx_v2(
        vec![tx_in(cbs[1], 0, Sequence::from_consensus((1 << 22) | 1))],
        vec![tx_out(49_9999_0000, spk)],
    );
    a_time_locked_coin_needs_its_median_time(q, &timed);
    hub.admit(&timed).expect("bip68 time-lock spend");
    let s = hub.sample_reset_perf();
    assert!(
        s.get_coin_create_mtp >= 1,
        "BIP68 time-lock spend must compute create MTP"
    );
    hub.evict_after_reorg();
    assert!(
        hub.get_live_meta(&timed.compute_txid()).is_some(),
        "evict_after_reorg must not drop a still-valid BIP68 time lock"
    );
}

/// Disconnecting the parent's coin must not leave the child selectable.
/// The check runs after the parent is gone and before the function returns.
/// Both leave with a `reorg` removal row.
#[test]
fn reorg_evict_does_not_template_a_parentless_child() {
    let (_store, q, cbs) = copy_maturity_pad(3);
    let mp = tmp();
    let spk = op_true_script();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[0], 1_000, spk.clone());
    let parent_id = parent.compute_txid();
    hub.admit(&parent).expect("parent");
    let child = tx_v2(
        vec![tx_in_rbf(parent_id, 0)],
        vec![tx_out(49_9998_0000, spk)],
    );
    let child_id = child.compute_txid();
    hub.admit(&child).expect("child");
    while q.tip_height().map(|h| h.0).unwrap_or(0) > 0 {
        q.disconnect_tip().unwrap();
    }
    let mut saw_parentless = false;
    hub.evict_after_reorg_between(|hub| {
        let picked: Vec<_> = hub
            .select_block_template(hub.template_budget(0))
            .into_iter()
            .map(|(_, s)| s.txid)
            .collect();
        if !hub.contains(&parent_id) && picked.contains(&child_id) {
            saw_parentless = true;
        }
    });
    assert!(
        !saw_parentless,
        "template selected the child after its in-mempool parent was removed"
    );
    assert!(!hub.contains(&parent_id));
    assert!(!hub.contains(&child_id));
    assert!(!hub.sh_index.lock().unwrap().by_tx.contains_key(&parent_id));
    assert!(!hub.sh_index.lock().unwrap().by_tx.contains_key(&child_id));
    let left: BTreeSet<(Txid, rbitcoin_mempool::RemovalReason)> = hub
        .removed_rows()
        .rows
        .iter()
        .map(|r| (r.txid, r.reason))
        .collect();
    assert_eq!(
        left,
        BTreeSet::from([
            (parent_id, rbitcoin_mempool::RemovalReason::Reorg),
            (child_id, rbitcoin_mempool::RemovalReason::Reorg),
        ])
    );
}

/// A coin spent after prepare and before commit is not inserted.
#[test]
fn commit_refuses_a_coin_spent_during_script_check() {
    let (_store, q, cbs) = copy_maturity_pad(3);
    let (_mp, hub) = open_relay_hub(Arc::clone(&q));
    let spk = op_true_script();
    let tx = spend_true(cbs[0], 10_000, spk);
    let op = tx.input[0].previous_output;
    let coin_tx = tx.clone();
    let q_spend = Arc::clone(&q);
    hub.set_before_scripts(tx.compute_txid(), move || {
        connect_regtest_block(&q_spend, vec![coin_tx], 600);
    });
    let err = hub.admit(&tx).unwrap_err();
    assert!(
        matches!(err, AcceptError::MissingPrevout(missing) if missing == op),
        "coin spent during the script check must conflict, got {err}"
    );
    let id = tx.compute_txid();
    assert!(!hub.contains(&id));
    assert!(!hub.sh_index.lock().unwrap().by_tx.contains_key(&id));
}

/// With every slot taken, a package or a 1p1c pair that fails costs no
/// resident its place: it stays pooled and indexed and keeps its delta. A
/// failed package child also restores replaced RBF victims.
#[test]
fn package_and_onep_rollback_keep_the_resident_and_restore_rbf() {
    let (_store, q, cbs) = pad_cbs(3);
    let spk = op_true_script();

    // 1. Package rollback.
    let (_dir, hub) = open_relay_hub(Arc::clone(&q));
    hub.note_mock_now(10);
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let victim_id = victim.compute_txid();
    hub.prioritise_tx(victim_id, 11);
    hub.admit(&victim).expect("victim");
    rbitcoin_mempool::testutil::pin_live_limit(&mut hub.lock_write().store);
    let parent = spend_true(cbs[1], 50_000, spk.clone());
    let parent_id = parent.compute_txid();
    let err = block_on_test(
        hub.accept_package_async(vec![parent, bad_annex_child(parent_id, spk.clone())]),
    )
    .expect_err("annex child rolls the package back")
    .error;
    assert!(matches!(err, AcceptError::Policy("libre annex")), "{err}");
    assert!(!hub.contains(&parent_id));
    assert!(hub.contains(&victim_id));
    assert!(hub.sh_index.lock().unwrap().by_tx.contains_key(&victim_id));
    let ix = hub.relay_index.lock().unwrap();
    assert!(ix.wtxid_by_txid.contains_key(&victim_id));
    assert!(ix.expiry_order.values().any(|id| *id == victim_id));
    drop(ix);
    assert_eq!(hub.fee_delta(&victim_id), 11);
    drop(hub);

    // 2. 1p1c rollback.
    let (_dir2, hub2) = open_relay_hub(Arc::clone(&q));
    hub2.note_mock_now(10);
    hub2.admit(&victim).expect("victim");
    rbitcoin_mempool::testutil::pin_live_limit(&mut hub2.lock_write().store);
    let p2 = spend_true(cbs[1], 50_000, ScriptBuf::from_bytes(vec![0x00]));
    let p2_id = p2.compute_txid();
    keep_on_pair_path(&hub2, &p2, 50_000);
    let child2 = spend_vout(OutPoint::new(p2_id, 0), 1_000);
    assert!(matches!(
        peer_tx(&hub2, &child2, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    let _ = peer_tx(&hub2, &p2, 7);
    assert!(!hub2.contains(&p2_id));
    assert!(hub2.contains(&victim_id));
    assert!(hub2.sh_index.lock().unwrap().by_tx.contains_key(&victim_id));
    drop(hub2);

    // 3. Package child failure restores replaced RBF victim.
    let (_dir3, hub3) = open_relay_hub(q);
    let low = spend_true(cbs[0], 1_0000_0000, spk.clone());
    let low_id = low.compute_txid();
    hub3.admit(&low).expect("low fee live");
    let high = spend_true(cbs[0], 49_0000_0000, spk.clone());
    let high_id = high.compute_txid();
    let err = block_on_test(hub3.accept_package_async(vec![high, bad_annex_child(high_id, spk)]))
        .expect_err("annex child must fail")
        .error;
    assert!(
        matches!(err, AcceptError::Policy("libre annex")),
        "got {err}"
    );
    assert!(!hub3.contains(&high_id));
    assert!(hub3.contains(&low_id));
}

/// A child that fails after its parent replaced a conflict puts that
/// conflict back, with its relay and scripthash rows and the height it
/// first entered at. The failed parent leaves both indexes.
#[test]
fn child_failure_restores_the_replaced_conflict() {
    use rbitcoin_consensus::{mine_regtest_paying, ChainParams, Milestone};
    use rbitcoin_primitives::Height;
    use rbitcoin_query::accept_and_connect_block;
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = pad_cbs(2);
    let dir = tmp();
    let spk = op_true_script();
    let sh = script_hash(spk.as_bytes());
    let hub = Arc::new(MempoolHub::open(&dir, Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let victim_id = victim.compute_txid();
    let mut ann_rx = hub.subscribe_announces();
    hub.admit_from(&victim, TxOrigin::Local).expect("victim");
    hub.note_unbroadcast(victim_id);
    assert_eq!(ann_rx.try_recv().expect("victim announce").txid, victim_id);
    assert!(rbitcoin_net::testutil::script_indexes(
        &hub, &sh, &victim_id
    ));
    assert!(hub.relay_indexed(&victim_id));
    assert!(hub.is_local_origin(&victim_id));
    assert!(hub.is_unbroadcast(&victim_id));
    let entered = q.tip_height().unwrap().0;
    assert_eq!(hub.accept_height_txid(&victim_id), Some(entered));

    // An empty block between the victim's admit and the failed
    // replacement, so the replacement is checked at the next tip.
    let fk = q.tip_header_fk().unwrap().unwrap();
    let rec = q.get_header(fk).unwrap();
    let block = mine_regtest_paying(
        bitcoin::BlockHash::from_byte_array(rec.hash),
        rec.timestamp + 600,
        entered + 1,
        op_true_script(),
        vec![],
    );
    accept_and_connect_block(
        &q,
        &ChainParams::regtest(),
        Height(entered + 1),
        &block,
        Milestone::NONE,
    )
    .expect("connect");

    let parent = spend_true(cbs[0], 50_000, ScriptBuf::from_bytes(vec![0x00]));
    let parent_id = parent.compute_txid();
    keep_on_pair_path(&hub, &parent, 50_000);
    let child = spend_vout(OutPoint::new(parent_id, 0), 1);
    assert!(matches!(
        peer_tx(&hub, &child, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(peer_tx(&hub, &parent, 7).is_err());
    assert!(!hub.contains(&parent_id), "the failed parent rolls back");
    assert!(!rbitcoin_net::testutil::script_indexes(
        &hub, &sh, &parent_id
    ));
    assert!(!hub.relay_indexed(&parent_id));
    assert!(
        hub.contains(&victim_id),
        "the conflict the parent replaced is restored"
    );
    assert!(rbitcoin_net::testutil::script_indexes(
        &hub, &sh, &victim_id
    ));
    assert!(hub.relay_indexed(&victim_id));
    assert!(
        hub.is_local_origin(&victim_id),
        "restoring the conflict keeps its local-origin mark"
    );
    assert!(
        hub.is_unbroadcast(&victim_id),
        "restoring the conflict keeps its unbroadcast mark"
    );
    assert!(
        ann_rx.try_recv().is_err(),
        "restoring the conflict must not re-announce it"
    );
    assert_eq!(
        hub.accept_height_txid(&victim_id),
        Some(entered),
        "restoring the conflict keeps the height it entered at"
    );
}

/// A child that fails after its parent replaced a trust-marked conflict
/// puts that conflict back with the mark. The parent did not stay, so the
/// pool does not still say that parent replaced the conflict.
#[test]
fn child_failure_restores_a_trust_marked_conflict() {
    use rbitcoin_mempool::RemovalReason;
    let (_store, q, cbs) = pad_cbs(2);
    let dir = tmp();
    let spk = op_true_script();
    let hub = Arc::new(MempoolHub::open(&dir, q).unwrap());
    hub.set_relay_enabled(true);
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let victim_id = victim.compute_txid();
    hub.admit_from(&victim, TxOrigin::Local).expect("victim");
    hub.lock_write().trust_kept.insert(victim_id);

    let parent = spend_true(cbs[0], 50_000, ScriptBuf::from_bytes(vec![0x00]));
    let parent_id = parent.compute_txid();
    keep_on_pair_path(&hub, &parent, 50_000);
    let child = spend_vout(OutPoint::new(parent_id, 0), 1);
    assert!(matches!(
        peer_tx(&hub, &child, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(peer_tx(&hub, &parent, 7).is_err());
    assert!(!hub.contains(&parent_id), "the failed parent rolls back");
    assert!(
        hub.contains(&victim_id),
        "the conflict the parent replaced is restored"
    );
    assert!(
        hub.lock_read().trust_kept.contains(&victim_id),
        "restoring the conflict puts its trust mark back"
    );
    assert!(
        !hub.removed_rows().rows.iter().any(|row| {
            row.txid == victim_id && row.reason == RemovalReason::Replaced { by: parent_id }
        }),
        "a parent that did not stay replaced nothing"
    );
}

/// A full pool publishes the floor after the conflict is back. Publishing
/// while the failed parent is gone and the conflict is not yet restored
/// leaves the empty-pool floor.
#[test]
fn child_failure_publishes_the_floor_with_the_conflict_back() {
    let (_store, q, cbs) = pad_cbs(2);
    let dir = tmp();
    let spk = op_true_script();
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let budget = victim.weight().to_wu() + rbitcoin_consensus::policy::MAX_STANDARD_TX_WEIGHT - 1;
    let hub = Arc::new(MempoolHub::open_with_weight(&dir, q, budget).unwrap());
    hub.set_relay_enabled(true);
    let victim_id = victim.compute_txid();
    hub.admit(&victim).expect("victim");
    let parent = spend_true(cbs[0], 50_000, ScriptBuf::from_bytes(vec![0x00]));
    let parent_id = parent.compute_txid();
    keep_on_pair_path(&hub, &parent, 50_000);
    let child = spend_vout(OutPoint::new(parent_id, 0), 1);
    assert!(matches!(
        peer_tx(&hub, &child, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(peer_tx(&hub, &parent, 7).is_err());
    assert!(hub.contains(&victim_id));
    assert!(!hub.contains(&parent_id));
    let full =
        hub.min_relay_sat_kvb() + rbitcoin_mempool::accept::INCREMENTAL_RELAY_FEE_RATE_SAT_PER_KVB;
    assert_eq!(
        hub.fee_floor_sat_kvb(),
        full,
        "the published floor includes the restored conflict"
    );
}

/// Max-fee cap enforcement on local broadcasts: a child of an extra-compact
/// parent sees missing inputs (no local extra-pool 1p1c), while a child of an
/// already-pooled parent fails over the cap, admits under the cap, and reports
/// missing inputs when unresolved.
#[test]
fn local_and_pooled_child_max_fee_cap_checks() {
    let (_store, q, cbs) = pad_cbs(3);
    let spk = || op_true_script();
    let cap = rbitcoin_consensus::policy::DEFAULT_MAX_RAW_TX_FEE_SAT_KVB;

    let (_dir, hub) = open_relay_hub(q);
    // 1. Extra-compact parent is never paired by local broadcast.
    let extra_p = spend_true(cbs[0], 0, spk());
    let extra_pid = extra_p.compute_txid();
    assert!(hub.try_note_extra_compact(&extra_p));
    let extra_child = spend_vout(
        OutPoint::new(extra_pid, 0),
        extra_p.output[0].value.to_sat() - 5_000,
    );
    let err = block_on(hub.broadcast_client_async(extra_child)).unwrap_err();
    assert_eq!(err.message, "bad-txns-inputs-missingorspent");
    assert!(!hub.contains(&extra_pid));

    // 2. Pooled parent: over-cap leaves parent in pool and rejects child; under-cap admits; missing input reports missing.
    let parent = spend_true(cbs[1], 1_000, spk());
    let pid = parent.compute_txid();
    block_on(hub.accept_tx_from_async(parent, TxOrigin::Local)).expect("parent");
    let over = spend_vout(OutPoint::new(pid, 0), 1);
    let err = block_on(hub.broadcast_local_async(over.clone(), Some(cap))).unwrap_err();
    assert_eq!(BroadcastReject::of(&err), BroadcastReject::max_fee());
    assert!(hub.contains(&pid) && !hub.contains(&over.compute_txid()));

    let modest = spend_true(cbs[2], 1_000, spk());
    let mid = modest.compute_txid();
    block_on(hub.accept_tx_from_async(modest.clone(), TxOrigin::Local)).expect("modest parent");
    let ok = spend_vout(
        OutPoint::new(mid, 0),
        modest.output[0].value.to_sat() - 5_000,
    );
    assert_eq!(
        block_on(hub.broadcast_local_async(ok.clone(), Some(cap))).expect("under cap"),
        LocalBroadcast::Admitted
    );
    assert!(hub.contains(&ok.compute_txid()));

    let missing = spend_vout(OutPoint::new(Txid::from_byte_array([8u8; 32]), 0), 1);
    let gone = block_on(hub.broadcast_local_async(missing, Some(cap))).unwrap_err();
    assert_eq!(
        BroadcastReject::of(&gone).message,
        "bad-txns-inputs-missingorspent"
    );
}

/// Re-broadcasting an already-pooled high-fee tx via `broadcast_client_async`
/// succeeds, and a high-sigop tx whose raw feerate exceeds `maxfeerate` but
/// whose sigop-adjusted feerate is within `maxfeerate` is admitted (#3042).
#[test]
fn broadcast_client_pooled_high_fee_and_sigop_adjusted_max_fee() {
    use bitcoin::opcodes::all::{OP_CHECKSIG, OP_ENDIF, OP_IF, OP_PUSHNUM_1};
    use bitcoin::script::Builder;

    let (_store, q, cbs) = pad_cbs(2);
    let cap = rbitcoin_consensus::policy::DEFAULT_MAX_RAW_TX_FEE_SAT_KVB;
    let (_dir, hub) = open_relay_hub(q);

    // 1. Pooled high-fee tx re-broadcast returns InPool instead of max_fee.
    let high = spend_true(cbs[0], 5_000_000, op_true_script());
    assert!(
        rbitcoin_consensus::policy::fee_exceeds_max(5_000_000, high.weight().to_wu(), cap),
        "test tx fee must exceed default maxfeerate"
    );
    hub.admit(&high).expect("admit high-fee tx");
    assert_eq!(
        block_on(hub.broadcast_client_async(high)).expect("pooled high-fee rebroadcast"),
        LocalBroadcast::InPool
    );

    // 2. High-sigop P2WSH spend: raw feerate > cap, sigop-adjusted feerate <= cap.
    let mut b = Builder::new().push_opcode(OP_IF);
    for _ in 0..80 {
        b = b.push_opcode(OP_CHECKSIG);
    }
    let witness_script = b
        .push_opcode(OP_ENDIF)
        .push_opcode(OP_PUSHNUM_1)
        .into_script();
    let p2wsh = ScriptBuf::new_p2wsh(&witness_script.wscript_hash());
    let parent = spend_true(cbs[1], 1_000, p2wsh);
    let parent_val = parent.output[0].value.to_sat();
    block_on(hub.accept_tx_from_async(parent.clone(), TxOrigin::Local)).expect("p2wsh parent");

    let mut spend = Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint::new(parent.compute_txid(), 0),
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: bitcoin::Witness::from_slice(&[vec![], witness_script.to_bytes()]),
        }],
        output: vec![tx_out(parent_val, op_true_script())],
    };
    let raw_w = spend.weight().to_wu();
    let adj_w = hub.sigops_adjusted_weight(&spend, &parent.output);
    assert!(
        adj_w > raw_w * 2,
        "expected sigops adjustment: raw={raw_w} adj={adj_w}"
    );
    let fee_raw_over = (raw_w.div_ceil(4) * cap).div_ceil(1000) + 2_000;
    let max_adj_fee = (adj_w.div_ceil(4) * cap) / 1000;
    assert!(
        fee_raw_over < max_adj_fee,
        "test fee must sit between raw cap ({fee_raw_over}) and adj cap ({max_adj_fee})"
    );
    spend.output[0].value = Amount::from_sat(parent_val - fee_raw_over);
    assert_eq!(
        block_on(hub.broadcast_local_async(spend, Some(cap)))
            .expect("sigop-adjusted feerate within cap must admit"),
        LocalBroadcast::Admitted
    );
}

/// Pricing one mempool input copies that output. It does not copy the
/// parent's output vector.
#[test]
fn fee_look_copies_one_output() {
    let (_store, q, cbs) = pad_cbs(2);
    let (_dir, hub) = open_relay_hub(q);
    let n = 200;
    let spk = op_true_script();
    let parent = tx_v2(
        vec![tx_in_rbf(cbs[0], 0)],
        (0..n).map(|_| tx_out(100_000, spk.clone())).collect(),
    );
    block_on(hub.accept_tx_from_async(parent.clone(), TxOrigin::Local)).expect("parent");
    let child = spend_vout(OutPoint::new(parent.compute_txid(), 0), 50_000);
    let watched = std::mem::size_of::<TxOut>() * n;
    let _ = crate::alloc_count::take_largest();
    crate::alloc_count::watch(watched);
    let _ = rbitcoin_net::package_tx_fee_exceeds_max(
        &hub,
        &child,
        std::slice::from_ref(&child),
        10_000_000,
    );
    let hits = crate::alloc_count::take_hits();
    let largest = crate::alloc_count::take_largest();
    assert_eq!(
        hits, 0,
        "fee look copied the parent output table; largest ask {largest}"
    );
}

/// The peer 1p1c path commits both members before the trim. When the
/// trim drops them, the conflict the parent replaced comes back and the
/// child stays parked.
#[test]
fn failed_1p1c_trim_restores_the_conflict() {
    let (_store, q, cbs) = pad_cbs(1);
    let spk = op_true_script();
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let victim_id = victim.compute_txid();
    let dir = tmp();
    let hub =
        MempoolHub::open_with_weight(&dir, Arc::clone(&q), victim.weight().to_wu() + 400).unwrap();
    hub.set_relay_enabled(true);
    hub.admit(&victim).expect("victim");
    let parent = spend_true(cbs[0], 2_000, spk.clone());
    let parent_id = parent.compute_txid();
    keep_on_pair_path(&hub, &parent, 2_000);
    // The child pays for both over the raised floor, so the pair commits and trim decides.
    let mut child = spend_vout(
        OutPoint {
            txid: parent_id,
            vout: 0,
        },
        parent.output[0].value.to_sat() - 1_000_000,
    );
    child.output[0].script_pubkey = ScriptBuf::from_bytes(vec![0x51; 4_000]);
    assert!(matches!(
        peer_tx(&hub, &child, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    let err = peer_tx(&hub, &parent, 7);
    assert!(
        err.is_err(),
        "an over-budget 1p1c must not stay, got {err:?}"
    );
    assert!(
        !hub.contains(&parent_id),
        "trimmed parent must be rolled back"
    );
    assert!(!hub.contains(&child.compute_txid()));
    assert!(
        hub.contains(&victim_id),
        "the conflict the parent replaced must be restored"
    );
    assert_eq!(
        hub.orphan_count(),
        1,
        "another parent can still pair with it"
    );

    // A smaller child that pays more brings the parent back before a block.
    let better = spend_vout(
        OutPoint::new(parent_id, 0),
        parent.output[0].value.to_sat() - 1_000_000,
    );
    assert!(matches!(
        peer_tx(&hub, &better, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(&hub, &parent, 7).expect("the better pair stays");
    assert!(hub.contains(&parent_id) && hub.contains(&better.compute_txid()));
    assert!(!hub.contains(&victim_id));
}

/// `prioritisetransaction`, and a block that mines a prioritised tx, take the
/// pool's write lock while they hold the deltas. The result of a 1p1c pair is
/// read under the pool lock, so it must not wait for the deltas: each side
/// would hold what the other needs.
fn a_pair_result_does_not_wait_for_a_delta_writer(q: &Arc<Query>, cbs: &[Txid]) {
    let (_dir, hub) = open_relay_hub(Arc::clone(q));
    let tx = spend_true(cbs[2], 1_000, op_true_script());
    let txid = tx.compute_txid();
    hub.admit(&tx).unwrap();
    hub.prioritise_tx(txid, 700);
    let writer = hub.fee_deltas.lock().unwrap();
    let (done, result) = std::sync::mpsc::channel();
    let reader = std::thread::spawn({
        let hub = Arc::clone(&hub);
        move || {
            let row = hub.live_accept_result(&txid);
            let _ = done.send(row.map(|r| (r.fee_sat, r.modified_fee_sat)));
        }
    });
    let result = result.recv_timeout(Duration::from_secs(5));
    drop(writer);
    reader.join().unwrap();
    let fees = result.expect("the result waited for the delta writer");
    assert_eq!(fees, Some((1_000, 1_700)));
}

/// Deltas for a pool tx and for a txid not seen yet come back after a restart,
/// and the pool ranks its evictions on them again. A block that has the tx
/// forgets its delta on disk too. A damaged file is no deltas.
fn prioritised_fees_survive_a_restart(q: &Arc<Query>, cbs: &[Txid]) {
    let dir = tmp();
    let spk = op_true_script();
    let low = spend_true(cbs[0], 1_000, spk.clone());
    let high = spend_true(cbs[1], 50_000, spk);
    let (low_id, unseen) = (low.compute_txid(), Txid::from_byte_array([7; 32]));
    let open = |persist| {
        let one = low.weight().to_wu();
        let hub = MempoolHub::open_with_weight_persist(&dir, Arc::clone(q), one, persist).unwrap();
        hub.set_relay_enabled(true);
        hub
    };
    let hub = open(true);
    hub.admit(&low).unwrap();
    let file = dir.join(rbitcoin_net::tx_relay::FEE_DELTAS_FILE);
    hub.prioritise_tx(low_id, 100_000);
    assert!(file.exists(), "saved before the call returns");
    hub.flush().unwrap();
    hub.load_core_mempool_dat(
        rbitcoin_mempool::CoreMempoolDat {
            txs: Vec::new(),
            deltas: [(unseen, -9)].into(),
            unbroadcast: Default::default(),
        },
        CoreDatImport {
            use_current_time: false,
            apply_fee_delta_priority: true,
            apply_unbroadcast_set: false,
        },
    );
    drop(hub);

    let hub = open(true);
    let both = std::collections::HashMap::from([(low_id, 100_000), (unseen, -9)]);
    assert_eq!(hub.prioritised_txs(), both);
    let _ = hub.admit(&high);
    assert!(
        hub.contains(&low_id),
        "a lifted tx is not evicted for its base fee"
    );
    hub.remove_for_block(&[low_id]);
    drop(hub);

    let hub = open(true);
    assert_eq!(hub.prioritised_txs(), [(unseen, -9)].into());
    drop(hub);
    assert!(
        open(false).prioritised_txs().is_empty(),
        "no persisted pool"
    );
    let mut bytes = std::fs::read(&file).unwrap();
    bytes[33] ^= 1;
    std::fs::write(&file, bytes).unwrap();
    assert!(open(true).prioritised_txs().is_empty());
}

/// Failed restore drops stale trust marks; weight-budget trim and slot-table
/// eviction both unindex evicted txs from `sh_index` and `relay_index` while
/// preserving prioritisation deltas until mined, also across a restart (and
/// duplicates don't replay).
#[test]
fn eviction_priority_and_relay_map_unindexing() {
    let (_store, q, cbs) = pad_cbs(3);
    let spk = op_true_script();

    // 1. Failed restore drops trust mark for an absent tx.
    let dir1 = tmp();
    let hub = MempoolHub::open(&dir1, Arc::clone(&q)).unwrap();
    let mut gone = spend_true(cbs[0], 1_000, spk.clone());
    gone.input[0].previous_output.vout = 99;
    let gone_id = gone.compute_txid();
    hub.lock_write().trust_kept.insert(gone_id);
    block_on_test(hub.restore_replaced_async(vec![gone]));
    assert!(!hub.lock_read().trust_kept.contains(&gone_id));

    // 2. Weight-budget eviction unindexes relay maps, preserves fee delta until mined,
    // and ignores duplicate survivor admits.
    let dir2 = tmp();
    let low = spend_true(cbs[0], 1_000, spk.clone());
    let high = spend_true(cbs[1], 50_000, spk.clone());
    let (low_id, high_id) = (low.compute_txid(), high.compute_txid());
    let hub = MempoolHub::open_with_weight(&dir2, Arc::clone(&q), low.weight().to_wu()).unwrap();
    hub.set_relay_enabled(true);
    hub.note_mock_now(10);
    hub.prioritise_tx(low_id, 9);
    hub.prioritise_tx(high_id, 4);
    hub.admit(&low).expect("low");
    hub.admit(&high).expect("high evicts low");
    assert!(!hub.contains(&low_id) && hub.contains(&high_id));
    assert!(!hub.sh_index.lock().unwrap().by_tx.contains_key(&low_id));
    assert!(hub.sh_index.lock().unwrap().by_tx.contains_key(&high_id));
    {
        let ix = hub.relay_index.lock().unwrap();
        assert!(!ix.wtxid_by_txid.contains_key(&low_id));
        assert!(ix.expiry_order.values().all(|id| *id != low_id));
    }
    assert_eq!(hub.fee_delta(&low_id), 9);
    let updates = hub.template_updates();
    assert!(matches!(hub.admit(&high), Err(AcceptError::Duplicate(_))));
    assert_eq!(
        (hub.template_updates(), hub.fee_delta(&low_id)),
        (updates, 9)
    );
    assert!(hub.remove_for_block(&[high_id]) >= 1);
    assert_eq!((hub.fee_delta(&high_id), hub.fee_delta(&low_id)), (0, 9));
    assert_eq!(hub.remove_for_block(&[low_id]), 0);
    assert_eq!(hub.fee_delta(&low_id), 0);

    prioritised_fees_survive_a_restart(&q, &cbs);
    a_pair_result_does_not_wait_for_a_delta_writer(&q, &cbs);

    // 3. An eviction at the live limit unindexes the evicted tx from sh_index & relay_index.
    let (_dir3, hub) = open_relay_hub(q);
    hub.note_mock_now(10);
    let first = spend_true(cbs[0], 2_000, spk.clone());
    let second = spend_true(cbs[1], 3_000, spk);
    let first_id = first.compute_txid();
    hub.admit(&first).expect("first");
    rbitcoin_mempool::testutil::pin_live_limit(&mut hub.lock_write().store);
    hub.admit(&second).expect("the trim drops the first");
    assert!(!hub.contains(&first_id) && hub.contains(&second.compute_txid()));
    assert!(!hub.sh_index.lock().unwrap().by_tx.contains_key(&first_id));
    {
        let ix = hub.relay_index.lock().unwrap();
        assert!(!ix.wtxid_by_txid.contains_key(&first_id));
        assert!(ix.expiry_order.values().all(|id| *id != first_id));
    }
}

/// Confirm/RBF unindex must drop `relay_seq` / `accept_at` for the gone
/// wtxid and leave a still-live sibling indexed.
#[test]
fn unindex_drops_relay_seq_and_accept_at() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let spk = op_true_script();
    let (_mp, hub) = open_relay_hub(Arc::clone(q));
    hub.note_mock_now(10);
    let gone = spend_true(cbs[0], 1_000, spk.clone());
    let stay = spend_true(cbs[1], 2_000, spk);
    hub.admit(&gone).expect("accept gone");
    hub.admit(&stay).expect("accept stay");
    let gone_w = gone.compute_wtxid();
    let stay_w = stay.compute_wtxid();
    assert!(hub.relay_seq_of(&gone_w).is_some());
    assert!(hub.relay_seq_of(&stay_w).is_some());
    assert!(hub.remove_for_block(&[gone.compute_txid()]) >= 1);
    assert!(hub.contains(&stay.compute_txid()));
    assert!(hub.relay_seq_of(&gone_w).is_none());
    assert!(hub.relay_seq_of(&stay_w).is_some());
    // A live tx stays indexed after a sibling is removed for a block.
    assert!(hub.relay_seq_of(&stay_w).is_some());
    hub.note_mock_now(40);
    assert!(!hub.tx_inv_due(&gone_w));
    assert!(hub.tx_inv_due(&stay_w));
}

/// Without `setmocktime`, INV age must still elapse on wall clock
/// (`mempool_accept_wtxid` wait_for_broadcast; mock_now==0 must not freeze).
#[test]
fn tx_inv_due_uses_wall_clock_when_mocktime_unset() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();

    let (_mp, hub) = open_relay_hub(Arc::clone(q));
    assert_eq!(hub.mock_now.load(Ordering::Relaxed), 0);
    let tx = spend_true(cbs[0], 1_000, op_true_script());
    hub.admit(&tx).expect("accept");
    let w = tx.compute_wtxid();
    assert!(
        !hub.tx_inv_due(&w),
        "fresh accept must not be due before 30s"
    );
    {
        let mut ix = hub.relay_index.lock().unwrap();
        let ix = &mut *ix;
        let at = ix.accept_at.get_mut(&w).expect("accept_at");
        let old = *at;
        *at = at.saturating_sub(30);
        let tid = ix.expiry_order.remove(&(old, w)).expect("expiry order");
        ix.expiry_order.insert((*at, w), tid);
        hub.min_live_accept_at.store(*at, Ordering::Relaxed);
    }
    assert!(
        hub.tx_inv_due(&w),
        "30s wall age must due when mocktime is unset"
    );
    assert!(hub.any_tx_inv_due());
}

/// A leftover after IBD: the chain already has the parent, the pool still
/// holds it and its child, then tip-mode maintenance purges the confirmed
/// parent, persists that, and publishes the template mark.
#[test]
fn purge_confirmed_drops_relay_maps() {
    use rbitcoin_consensus::{mine_regtest_paying, ChainParams, Milestone};
    use rbitcoin_primitives::Height;
    use rbitcoin_query::accept_and_connect_block;
    use rbitcoin_store::script_hash;

    let (_store, q, cbs) = copy_maturity_pad(3);
    let params = ChainParams::regtest();
    let empty_dir = tmp();
    let empty = MempoolHub::open(&empty_dir, Arc::clone(&q)).unwrap();
    let watch_empty = empty.subscribe_template();
    let before_empty = *watch_empty.borrow();
    assert!(empty.begin_pool_maintenance());
    assert_ne!(
        *watch_empty.borrow(),
        before_empty,
        "first maintenance must publish the tip it armed"
    );
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    let spk = op_true_script();
    let sh = script_hash(spk.as_bytes());
    let parent = spend_true(cbs[0], 1_000, spk.clone());
    let child = spend_vout(
        OutPoint {
            txid: parent.compute_txid(),
            vout: 0,
        },
        parent.output[0].value.to_sat() - 2_000,
    );
    hub.admit(&parent).expect("admit parent");
    hub.admit(&child).expect("admit child");
    let fee_dir = tmp();
    let fee_hub = MempoolHub::open(&fee_dir, Arc::clone(&q)).unwrap();
    fee_hub.admit(&parent).expect("admit parent on the fee hub");
    let parent_id = parent.compute_txid();
    let child_id = child.compute_txid();
    let w = parent.compute_wtxid();
    assert!(hub.relay_seq_of(&w).is_some());
    let mempool_delta = rbitcoin_net::testutil::script_delta(&hub, &sh).unwrap();
    let tip_h = q.tip_height().unwrap().0;
    let fk = q.tip_header_fk().unwrap().unwrap();
    let rec = q.get_header(fk).unwrap();
    let prev = bitcoin::BlockHash::from_byte_array(rec.hash);
    let block = mine_regtest_paying(
        prev,
        rec.timestamp + 600,
        tip_h + 1,
        op_true_script(),
        vec![parent.clone()],
    );
    accept_and_connect_block(&q, &params, Height(tip_h + 1), &block, Milestone::NONE)
        .expect("connect the mempool parent");
    assert!(hub.contains(&parent_id), "connect does not strip the pool");
    assert!(!hub.pool_maintained());
    assert_eq!(
        hub.remove_for_block(&[parent_id]),
        0,
        "per-block strip waits for maintenance"
    );
    assert!(
        hub.contains(&parent_id),
        "an unmaintained pool keeps the leftover"
    );
    fee_hub
        .fee_dirty
        .store(false, std::sync::atomic::Ordering::Release);
    assert!(fee_hub.purge_confirmed_on_chain() >= 1);
    assert!(
        fee_hub.fee_dirty.load(std::sync::atomic::Ordering::Acquire),
        "dropping a confirmed leftover dirties fees"
    );
    let leftover_delta = rbitcoin_net::testutil::script_delta(&hub, &sh).unwrap();
    assert_ne!(
        leftover_delta, mempool_delta,
        "covered parent output leaves unconfirmed"
    );
    assert_eq!(
        leftover_delta,
        child.output[0].value.to_sat() as i64 - parent.output[0].value.to_sat() as i64,
        "confirmed balance has the covered parent's output, so its unconfirmed spend takes it off"
    );
    let watch = hub.subscribe_template();
    let before = *watch.borrow();
    rbitcoin_log::capture_logs(true);
    assert!(hub.begin_pool_maintenance());
    let lines = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        lines
            .iter()
            .any(|(_, line)| line.contains("purged 1 leftover tx")),
        "tip-mode entry must log the leftover, got {lines:?}"
    );
    assert!(!hub.contains(&parent_id));
    assert!(hub.contains(&child_id), "the unconfirmed child stays");
    assert!(
        hub.relay_seq_of(&w).is_none(),
        "purge drops relay maps for a tx the graph no longer holds"
    );
    assert_ne!(
        *watch.borrow(),
        before,
        "first maintenance must publish the stripped tip"
    );
    assert_eq!(*watch.borrow(), hub.template_updates());
    drop(hub);
    let reopened = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    assert!(
        !reopened.contains(&parent_id),
        "the leftover must stay gone after reopen"
    );
    assert!(reopened.contains(&child_id));
    reopened.set_relay_enabled(true);
    assert_eq!(
        reopened.remove_for_block(&[child_id]),
        1,
        "once maintained, the strip removes a live tx"
    );
    assert!(!reopened.contains(&child_id));
}

/// A confirm purge that faults after a chain-spent tx has already left the
/// graph still drops that tx's relay maps. Maintenance stays unpublished
/// so the next call can finish whatever is still live.
#[test]
fn purge_fault_unindexes_txs_that_already_left() {
    use rbitcoin_consensus::{mine_regtest_paying, ChainParams, Milestone};
    use rbitcoin_primitives::Height;
    use rbitcoin_query::accept_and_connect_block;

    let (_store, q, cbs) = copy_maturity_pad(3);
    let params = ChainParams::regtest();
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    let confirmed = spend_true(cbs[0], 1_000, op_true_script());
    let conflict = spend_true(cbs[1], 2_000, op_true_script());
    let chain_spend = spend_true(cbs[1], 3_000, op_true_script());
    hub.admit(&confirmed).expect("admit confirmed");
    hub.admit(&conflict).expect("admit conflict");
    let confirmed_id = confirmed.compute_txid();
    let conflict_id = conflict.compute_txid();
    assert!(hub.relay_indexed(&confirmed_id));
    assert!(hub.relay_indexed(&conflict_id));
    let tip_h = q.tip_height().unwrap().0;
    let fk = q.tip_header_fk().unwrap().unwrap();
    let rec = q.get_header(fk).unwrap();
    let prev = bitcoin::BlockHash::from_byte_array(rec.hash);
    let block = mine_regtest_paying(
        prev,
        rec.timestamp + 600,
        tip_h + 1,
        op_true_script(),
        vec![confirmed.clone(), chain_spend],
    );
    accept_and_connect_block(&q, &params, Height(tip_h + 1), &block, Milestone::NONE)
        .expect("connect");
    let body = {
        let mut g = hub.lock_write();
        g.bodies.remove(&confirmed_id).expect("confirmed body")
    };
    assert!(
        !hub.begin_pool_maintenance(),
        "a missing body is a store fault and must not publish maintenance"
    );
    assert!(!hub.pool_maintained());
    assert!(
        !hub.contains(&conflict_id),
        "the chain-spent tx already left the graph"
    );
    assert!(
        !hub.relay_indexed(&conflict_id),
        "a tx that left before the fault must leave the relay maps"
    );
    assert!(
        hub.contains(&confirmed_id),
        "the unlink that failed stays in the graph"
    );
    assert!(hub.relay_indexed(&confirmed_id));
    {
        let mut g = hub.lock_write();
        g.bodies.insert(confirmed_id, body);
    }
    assert!(
        hub.begin_pool_maintenance(),
        "the next call retries the tx that is still live"
    );
    assert!(hub.pool_maintained());
    assert!(!hub.contains(&confirmed_id));
    assert!(!hub.relay_indexed(&confirmed_id));
    assert!(!hub.relay_indexed(&conflict_id));
}

/// The pool caches each confirmed parent's create number. A power cut can
/// lose that create before any durable row names it: open cuts it, and a
/// later block takes the number. A cached number whose `txid.body` row is
/// not the parent's is not trusted; the parent is looked up by txid again.
#[test]
fn a_cached_create_holding_another_txid_is_not_trusted() {
    use rbitcoin_consensus::{mine_regtest_paying, ChainParams, Milestone};
    use rbitcoin_query::accept_and_connect_block;

    let (store, q, cbs) = copy_maturity_pad(12);
    let spk = op_true_script();
    let parent = spend_true(cbs[0], 1_000, spk.clone());
    let tip_h = q.tip_height().unwrap().0;
    let rec = q.get_header(q.tip_header_fk().unwrap().unwrap()).unwrap();
    let block = mine_regtest_paying(
        bitcoin::BlockHash::from_byte_array(rec.hash),
        rec.timestamp + 600,
        tip_h + 1,
        spk.clone(),
        vec![parent.clone()],
    );
    accept_and_connect_block(
        &q,
        &ChainParams::regtest(),
        Height(tip_h + 1),
        &block,
        Milestone::NONE,
    )
    .expect("confirm the parent");
    let child = spend_vout(
        OutPoint {
            txid: parent.compute_txid(),
            vout: 0,
        },
        parent.output[0].value.to_sat() - 2_000,
    );
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.admit(&child)
        .expect("admit a child of the confirmed parent");
    let g = hub.lock_write();
    assert_eq!(
        hub.dead_chain_prevouts(&g, &[child.compute_txid()], &Default::default()),
        Ok(Vec::new()),
        "the cached create is the parent"
    );
    let pfk = q
        .tx_fk_by_txid(&parent.compute_txid().to_byte_array())
        .unwrap()
        .expect("parent create");
    // The number now holds another transaction, still strong.
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .open(store.join("txid.body"))
            .unwrap();
        f.seek(SeekFrom::Start(
            rbitcoin_store::txid_body::TxidBody::entry_offset(pfk.0).unwrap(),
        ))
        .unwrap();
        f.write_all(&[0xee; 32]).unwrap();
    }
    assert_ne!(
        hub.dead_chain_prevouts(&g, &[child.compute_txid()], &Default::default()),
        Ok(Vec::new()),
        "a cached create holding another txid was trusted as the parent"
    );
    drop(g);
}

/// A txid lookup miss is not proof that a parent is gone. A child admitted
/// while its parent was pooled has no cached create, so once the parent has
/// confirmed and left the pool, tip-mode entry looks it up by txid. While the `tx.head` drain is behind the
/// fence the purge is a store fault and maintenance stays off for the next
/// call. After a power loss drops the head's unsynced slot pages, the parent
/// is still on the connected chain in `txid.body`, and the child stays. A
/// child whose parent's output a block has spent since is dropped: the scan
/// returns the parent's create, so the spend check still runs.
#[test]
fn maintenance_keeps_a_child_whose_confirmed_parent_the_head_lost() {
    use rbitcoin_consensus::{mine_regtest_paying, ChainParams, Milestone};
    use rbitcoin_query::accept_and_connect_block;

    let (store, q, cbs) = copy_maturity_pad(12);
    let spk = op_true_script();
    let parent = spend_true(cbs[0], 1_000, spk.clone());
    let child = spend_vout(
        OutPoint {
            txid: parent.compute_txid(),
            vout: 0,
        },
        parent.output[0].value.to_sat() - 2_000,
    );
    let spent_parent = spend_true(cbs[1], 1_000, spk.clone());
    let spent_at = OutPoint {
        txid: spent_parent.compute_txid(),
        vout: 0,
    };
    let spent_child = spend_vout(spent_at, spent_parent.output[0].value.to_sat() - 2_000);
    let block_spend = spend_vout(spent_at, spent_parent.output[0].value.to_sat() - 3_000);
    let dir = tmp();
    {
        let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
        for tx in [&parent, &child, &spent_parent, &spent_child] {
            hub.admit(tx).expect("admit parents and their children");
        }
        // The parents' block strips them from the pool. The children stay.
        let mut g = hub.lock_write();
        g.remove_live_txids(
            &[parent.compute_txid(), spent_parent.compute_txid()],
            rbitcoin_net::Removal::Committed(rbitcoin_net::RemovalReason::Block),
        )
        .expect("strip the confirmed parents");
        g.flush().expect("persist the pool");
    }
    let connect = |q: &Query, txs: Vec<Transaction>| {
        let tip_h = q.tip_height().unwrap().0;
        let rec = q.get_header(q.tip_header_fk().unwrap().unwrap()).unwrap();
        let block = mine_regtest_paying(
            bitcoin::BlockHash::from_byte_array(rec.hash),
            rec.timestamp + 600,
            tip_h + 1,
            spk.clone(),
            txs,
        );
        accept_and_connect_block(
            q,
            &ChainParams::regtest(),
            Height(tip_h + 1),
            &block,
            Milestone::NONE,
        )
    };
    connect(&q, vec![parent.clone(), spent_parent.clone()]).expect("confirm the parents");
    {
        // Every lookup hits, so a lagging drain is no fault. The catch-up
        // cancel is still set at tip-mode entry and must not stop the purge.
        let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
        let drained = q.head_drain_fk();
        q.head_drain_fk.store(0, Ordering::Release);
        let g = hub.lock_write();
        assert_eq!(
            hub.dead_chain_prevouts(&g, &[child.compute_txid()], &Default::default()),
            Ok(Vec::new()),
            "the child's confirmed parent is found and unspent"
        );
        drop(g);
        q.head_drain_fk.store(drained, Ordering::Release);
    }
    // A block spends one parent's output. The pool's conflict strip is the
    // write the crash lost, so that parent's child is still in the sidecar.
    connect(&q, vec![block_spend]).expect("a block spends the second parent's output");
    // The spend is checkpointed before the head pages go. This test reopens
    // the query alone, without the node's startup `replay_spend_annotations`,
    // so a spend that only the RAM page directory held would read unspent.
    q.store()
        .checkpoint_observed_spend()
        .expect("spend checkpoint");
    q.flush().unwrap();
    drop(Arc::into_inner(q).expect("the test holds the only query"));
    rbitcoin_store::testutil::drop_unsynced_tx_head_pages(&store);
    let q = Arc::new(Query::open_or_create_tiny(&store).expect("reopen after the power loss"));
    assert!(
        q.store()
            .get_fk_by_txid_batch(&[parent.compute_txid().to_byte_array()])
            .unwrap()[0]
            .1
            .is_none(),
        "the head lost the confirmed parent"
    );

    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    let drained = q.head_drain_fk();
    q.head_drain_fk.store(0, Ordering::Release);
    assert!(
        !hub.begin_pool_maintenance(),
        "a miss while the head drain is behind the fence is a store fault"
    );
    assert!(hub.contains(&child.compute_txid()) && !hub.pool_maintained());
    assert!(hub.contains(&spent_child.compute_txid()));
    q.head_drain_fk.store(drained, Ordering::Release);
    q.request_confirm_cancel();
    assert!(hub.begin_pool_maintenance());
    assert!(
        hub.contains(&child.compute_txid()),
        "a parent on the connected chain is not missing because the head lost its row"
    );
    assert!(
        !hub.contains(&spent_child.compute_txid()),
        "a parent the head lost is still checked for a spent output"
    );
    drop(hub);
}

/// A reorg resurrects a parent whose child was admitted while the parent was
/// confirmed, and an unclean stop loses the parent's re-admit. The reloaded
/// child spends an output that is neither on chain nor in the pool. Tip-mode
/// entry must drop it and its descendants (Core's reload re-accepts and
/// rejects it as `missing-inputs`), or every template it builds is invalid.
/// A child of a still-confirmed parent, of a parent the new branch mined
/// again, and of a pooled parent stay.
#[test]
fn maintenance_drops_reloaded_txs_whose_parent_is_gone() {
    use rbitcoin_consensus::{mine_regtest_paying, ChainParams, Milestone};
    use rbitcoin_query::accept_and_connect_block;

    let (_store, q, cbs) = copy_maturity_pad(12);
    let params = ChainParams::regtest();
    let spk = op_true_script();
    let connect = |txs: Vec<Transaction>| {
        let tip_h = q.tip_height().unwrap().0;
        let rec = q.get_header(q.tip_header_fk().unwrap().unwrap()).unwrap();
        let block = mine_regtest_paying(
            bitcoin::BlockHash::from_byte_array(rec.hash),
            rec.timestamp + 600,
            tip_h + 1,
            spk.clone(),
            txs,
        );
        accept_and_connect_block(&q, &params, Height(tip_h + 1), &block, Milestone::NONE)
    };
    let child_of = |parent: &Transaction| {
        spend_vout(
            OutPoint {
                txid: parent.compute_txid(),
                vout: 0,
            },
            parent.output[0].value.to_sat() - 2_000,
        )
    };
    let kept_parent = spend_true(cbs[0], 1_000, spk.clone());
    let reorged_parent = spend_true(cbs[1], 1_000, spk.clone());
    let remined_parent = spend_true(cbs[3], 1_000, spk.clone());
    connect(vec![kept_parent.clone()]).expect("connect the parent that stays");
    connect(vec![reorged_parent.clone(), remined_parent.clone()])
        .expect("connect the parents that reorg out");
    let pooled_parent = spend_true(cbs[2], 1_000, spk.clone());
    let pooled_child = child_of(&pooled_parent);
    let lost_parent = child_of(&pooled_child);
    let kept_child = child_of(&kept_parent);
    let reorged_child = child_of(&reorged_parent);
    let remined_child = child_of(&remined_parent);
    let reorged_grandchild = child_of(&reorged_child);
    let lost_child = child_of(&lost_parent);
    let dir = tmp();
    {
        let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
        for tx in [
            &kept_child,
            &reorged_child,
            &reorged_grandchild,
            &remined_child,
            &pooled_parent,
            &pooled_child,
            &lost_parent,
            &lost_child,
        ] {
            hub.admit(tx).expect("admit");
        }
        // The lost admit: the parent leaves the sidecar, its child stays.
        let mut g = hub.lock_write();
        g.remove_live_txids(&[lost_parent.compute_txid()], rbitcoin_net::Removal::Undo)
            .expect("drop the parent alone");
        assert!(g.graph.contains(&lost_child.compute_txid()));
        g.flush().expect("persist the pool");
    }
    // The reorg: the parents' block leaves the active chain and the new
    // branch mines one of them again.
    q.disconnect_tip().expect("disconnect the parents' block");
    connect(vec![remined_parent.clone()]).expect("mine one parent again");

    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    assert!(hub.contains(&reorged_child.compute_txid()), "reloaded");
    assert!(hub.contains(&lost_child.compute_txid()), "reloaded");
    assert!(hub.begin_pool_maintenance());
    for gone in [&reorged_child, &reorged_grandchild, &lost_child] {
        assert!(
            !hub.contains(&gone.compute_txid()),
            "a tx with no chain or pool parent must leave at tip-mode entry"
        );
    }
    for kept in [&kept_child, &remined_child, &pooled_parent, &pooled_child] {
        assert!(hub.contains(&kept.compute_txid()));
    }
    assert!(
        !hub.mempool_loaded(),
        "reloaded rows await the script recheck"
    );
    hub.recheck_loaded();
    assert!(hub.mempool_loaded());
    let picked: Vec<Transaction> = hub
        .select_block_template(hub.template_budget(0))
        .into_iter()
        .map(|(tx, _)| (*tx).clone())
        .collect();
    assert_eq!(picked.len(), 4, "the txs whose inputs exist");
    connect(picked).expect("a block built from the template connects");
    drop(hub);
    let reopened = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    assert!(
        !reopened.contains(&reorged_child.compute_txid()),
        "the drop is durable"
    );
    drop(reopened);
}

/// A read whose answer is a miss, so it stands only on a settled pool.
fn settled_read(mp: &MempoolHub) -> Result<(), ReadRefused> {
    joined_read_once(&mp.query, Some(mp), HoldWait::Bounded, |read| {
        assert!(!read.pool_holds(&Txid::all_zeros()));
    })
}

/// Template hold semantics: nested holds defer publication until outer drop,
/// API reads wait out a connect hold (counting wait metrics), give up once per
/// hold when the bound expires (refusing & counting), and a fresh hold waits again.
/// A read that waits from one hold into the next gives up only on its own. A
/// connect holds reads only for its settle window, which reports how long it
/// held them.
#[test]
#[allow(clippy::cognitive_complexity)] // one settle gate: holds, give-ups and connect windows
fn template_hold_drop_and_api_settle_wait_bounds() {
    let (_dir, mp) = tiny_hub();

    // 1. Nested holds defer template_watch updates until outer hold drops.
    let watch = mp.subscribe_template();
    let before = *watch.borrow();
    {
        let outer = mp.template_hold();
        {
            let _inner = mp.template_hold();
            mp.note_template_update();
            assert_eq!(*watch.borrow(), before);
        }
        assert_eq!(*watch.borrow(), before);
        drop(outer);
    }
    assert_eq!(*watch.borrow(), mp.template_updates());
    assert_ne!(*watch.borrow(), before);
    let idle = *watch.borrow();
    mp.note_template_update();
    assert_eq!(*watch.borrow(), mp.template_updates());
    assert_ne!(*watch.borrow(), idle);

    // 2. API read parks on an active connect hold, resumes settled on drop, and increments metrics.
    let waits = SETTLE_WAITS.waits.requests.total();
    let waited_us = SETTLE_WAITS.waits.wall_us.total();
    let hold = mp.template_hold();
    let bg = Arc::clone(&mp);
    let read = std::thread::spawn(move || {
        let settle0 = rbitcoin_net::testutil::settle_sample(&bg);
        (settle0, settled_read(&bg).is_ok())
    });
    let parked = Instant::now();
    while mp.settle_waiters() == 0 {
        assert!(!read.is_finished());
        assert!(parked.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(1));
    }
    drop(hold);
    let (settle0, settled) = read.join().unwrap();
    assert_eq!(settle0 % 2, 0);
    assert!(settled);
    assert!(SETTLE_WAITS.waits.requests.total() > waits);
    assert!(SETTLE_WAITS.waits.wall_us.total() > waited_us);

    // 3. Past-bound hold gives up & refuses (counting both), later reads on same hold don't re-wait,
    // and the next hold waits out the bound again.
    let (_dir2, mp) = tiny_hub();
    mp.set_settle_wait_max(Duration::from_millis(100));
    let gave_up = SETTLE_WAITS.gave_up.total();
    let refused = SETTLE_WAITS.refused.total();
    let hold = mp.template_hold();
    let t0 = Instant::now();
    let settle0 = rbitcoin_net::testutil::settle_sample(&mp);
    assert!(t0.elapsed() >= Duration::from_millis(100));
    assert_eq!(settle0 % 2, 1);
    assert!(matches!(settled_read(&mp), Err(ReadRefused::Held)));
    assert!(SETTLE_WAITS.gave_up.total() > gave_up);
    assert!(SETTLE_WAITS.refused.total() > refused);
    let t1 = Instant::now();
    for _ in 0..5 {
        assert_eq!(rbitcoin_net::testutil::settle_sample(&mp) % 2, 1);
    }
    assert!(t1.elapsed() < Duration::from_millis(100));
    drop(hold);
    let again = mp.template_hold();
    let t2 = Instant::now();
    assert_eq!(rbitcoin_net::testutil::settle_sample(&mp) % 2, 1);
    assert!(t2.elapsed() >= Duration::from_millis(100));
    // Holds nest per thread, so this one ends before the next hub's holds.
    drop(again);

    // 4. A read that waits from one hold into the next gives up on the hold it
    // started in. A read that starts in the next hold still waits its bound.
    #[cfg(debug_assertions)]
    {
        let (_dir3, mp) = tiny_hub();
        let bound = Duration::from_millis(100);
        // The first read cannot reach its bound before the hold moves: the
        // bound stays long until the next hold is out, then drops to `bound`
        // for the read already waiting.
        mp.set_settle_wait_max(Duration::from_secs(30));
        let hold = mp.template_hold();
        let first = rbitcoin_net::testutil::settle_gen(&mp);
        let bg = Arc::clone(&mp);
        let read = std::thread::spawn(move || rbitcoin_net::testutil::settle_sample(&bg));
        let parked = Instant::now();
        while mp.settle_waiters() == 0 {
            assert!(parked.elapsed() < Duration::from_secs(10), "never waited");
            std::thread::sleep(Duration::from_millis(1));
        }
        mp.settle_next_hold_unseen();
        let moved = Instant::now();
        mp.set_settle_wait_max(bound);
        // The exact next hold: a read that timed out before the move would
        // return `first` and fail here instead of passing without the case.
        assert_eq!(
            read.join().unwrap(),
            first + 2,
            "refused at its bound in the next hold"
        );
        assert!(
            moved.elapsed() < Duration::from_secs(10),
            "the waiting read kept its old bound"
        );
        let t0 = Instant::now();
        assert_eq!(rbitcoin_net::testutil::settle_sample(&mp), first + 2);
        assert!(
            t0.elapsed() >= bound,
            "a read in the next hold did not wait"
        );
        drop(hold);
    }

    // 5. A connect holds templates for the whole connect, but API reads only
    // for its settle window. A disconnect or reorg hold (`template_hold`) holds
    // both. Windows nest inside a full hold without moving the generation, so
    // a read that sampled during a reorg is still refused when a connect
    // inside that reorg ends its window.
    let (_dir4, mp) = tiny_hub();
    let even = rbitcoin_net::testutil::settle_gen(&mp);
    assert_eq!(even % 2, 0);
    {
        let _hold = mp.connect_hold();
        assert_eq!(mp.template_mark_gen() % 2, 1, "templates wait");
        assert_eq!(rbitcoin_net::testutil::settle_gen(&mp), even, "reads go on");
        let window = mp.settle_window();
        assert_eq!(
            rbitcoin_net::testutil::settle_gen(&mp),
            even,
            "not open until the tip moves"
        );
        window.open();
        window.open();
        assert_eq!(
            rbitcoin_net::testutil::settle_gen(&mp),
            even + 1,
            "open once"
        );
        drop(window);
        assert_eq!(
            rbitcoin_net::testutil::settle_gen(&mp),
            even + 2,
            "closed after the strip"
        );
        assert_eq!(mp.template_mark_gen() % 2, 1, "templates still wait");
    }
    assert_eq!(mp.template_mark_gen() % 2, 0);
    let even = rbitcoin_net::testutil::settle_gen(&mp);
    {
        let _reorg = mp.template_hold();
        let held = rbitcoin_net::testutil::settle_gen(&mp);
        assert_eq!(held, even + 1, "a reorg holds reads");
        let _nested = mp.connect_hold();
        let window = mp.settle_window();
        window.open();
        drop(window);
        assert_eq!(
            rbitcoin_net::testutil::settle_gen(&mp),
            held,
            "a nested window moves nothing"
        );
    }
    assert_eq!(rbitcoin_net::testutil::settle_gen(&mp), even + 2);

    // 6. A window reports how long it held reads when it closes, and a window
    // that never opened reports nothing.
    let held = std::rc::Rc::new(std::cell::Cell::new(None));
    let report = |window: &SettleWindow| {
        let held = std::rc::Rc::clone(&held);
        window.on_close(move |d| held.set(Some(d)));
    };
    let unopened = mp.settle_window();
    report(&unopened);
    drop(unopened);
    assert_eq!(held.get(), None, "a window that never opened held nothing");
    let window = mp.settle_window();
    report(&window);
    window.open();
    std::thread::sleep(Duration::from_millis(20));
    drop(window);
    let d = held.get().expect("the open window reported");
    assert!(d >= Duration::from_millis(20), "held {d:?}");
}

/// A read already parked when another read gives up on the hold stops
/// waiting then too, rather than at its own deadline.
#[test]
fn a_give_up_wakes_reads_already_parked_on_the_hold() {
    let (_dir, mp) = tiny_hub();
    mp.set_settle_wait_max(Duration::from_millis(1200));
    let hold = mp.template_hold();
    let first = {
        let mp = Arc::clone(&mp);
        std::thread::spawn(move || rbitcoin_net::testutil::settle_sample(&mp))
    };
    let start = Instant::now();
    while mp.settle_waiters() == 0 {
        assert!(!first.is_finished() && start.elapsed() < Duration::from_secs(2));
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_millis(500));
    let t0 = Instant::now();
    assert_eq!(rbitcoin_net::testutil::settle_sample(&mp) % 2, 1);
    assert!(
        t0.elapsed() < Duration::from_millis(1000),
        "a parked read waited out its own bound after another read gave up: {:?}",
        t0.elapsed()
    );
    assert_eq!(first.join().unwrap() % 2, 1);
    drop(hold);
}

/// A template build samples the stripped tip twice. If the tip moves between
/// those reads, the build must retry and arm the new hash, not the stale one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sample_template_prev_retries_when_the_tip_moves() {
    use rbitcoin_net::{off_pool, sample_template_prev_for_build, with_store_budget};
    use rbitcoin_query::ApiSurface;

    let dir = tmp();
    let store_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let mp = MempoolHub::open(&dir, Arc::new(q)).unwrap();
    let first = [0x11u8; 32];
    let second = [0x22u8; 32];
    mp.note_template_prev(first);
    let armed = tokio::time::timeout(
        Duration::from_secs(5),
        sample_template_prev_for_build(Some(Arc::clone(&mp))),
    )
    .await
    .expect("sample of a parked tip")
    .armed;
    assert_eq!(armed, Some(Some(first)));

    let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let entered_b = Arc::clone(&entered);
    let release_b = Arc::clone(&release);
    let blocker = tokio::spawn(off_pool(move || {
        entered_b.store(true, std::sync::atomic::Ordering::SeqCst);
        while !release_b.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::yield_now();
        }
    }));
    while !entered.load(std::sync::atomic::Ordering::SeqCst) {
        tokio::task::yield_now().await;
    }
    // Another surface holds the one permit.
    let budget = rbitcoin_query::ApiReadBudget::new(1, &rbitcoin_query::ALL_API_SURFACES);
    let hold = budget.acquire(ApiSurface::Electrum).await;
    let sample_mp = Arc::clone(&mp);
    let task = tokio::spawn(with_store_budget(
        Arc::clone(&budget),
        ApiSurface::Rpc,
        async move { sample_template_prev_for_build(Some(sample_mp)).await },
    ));
    tokio::time::sleep(Duration::from_millis(50)).await;
    release.store(true, std::sync::atomic::Ordering::SeqCst);
    blocker.await.expect("off-pool gate");
    off_pool(|| ()).await;
    assert!(
        !task.is_finished(),
        "sample must be waiting on the store budget between the two tip reads"
    );
    mp.note_template_prev(second);
    drop(hold);
    let got = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("sample retried")
        .expect("join");
    assert_eq!(
        got.armed,
        Some(Some(second)),
        "a build must not arm the hash from before the tip moved"
    );
}

/// A connect that owns `template_prev` must not deadlock with a template
/// sample when an orphan is parked, and the orphan whose parent the block
/// confirms is promoted after the hold drops.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connect_with_parked_orphan_and_waiting_template_completes() {
    let (dir, chain) = rbitcoin_net::chain::tiny_regtest_hub_labeled("template-hold-orphan");
    let chain = chain.into_arc();
    chain.ensure_genesis().unwrap();
    let mp = MempoolHub::open(dir.path().join("mp"), Arc::clone(&chain.query)).unwrap();
    assert!(chain.attach_mempool(Arc::clone(&mp)).is_ok());
    mp.set_relay_enabled(true);
    let gen = chain.tip_hash().unwrap();
    let now = chain.clock.now_secs() as u32;
    chain
        .accept_block(rbitcoin_consensus::mine_empty_regtest(gen, now, 1))
        .unwrap();
    chain.confirm_empty_regtest(100).unwrap();
    assert!(mp.pool_maintained());

    let cb = chain
        .query
        .reconstruct_block_at_height(Height(1))
        .unwrap()
        .txdata[0]
        .compute_txid();
    let parent = spend_true(cb, 1_000, op_true_script());
    let parent_id = parent.compute_txid();
    let child = spend_vout(
        OutPoint::new(parent_id, 0),
        parent.output[0].value.to_sat() - 1_000,
    );
    let child_id = child.compute_txid();
    assert!(matches!(
        mp.admit_from(&child, TxOrigin::Relay(Some(4))),
        Err(AcceptError::Orphaned { .. })
    ));
    assert_eq!(mp.orphan_count(), 1);

    let prev = chain.tip_hash().unwrap();
    let time = chain.tip_header().unwrap().time.saturating_add(1);
    let height = chain.tip_height().unwrap().saturating_add(1);
    let block =
        rbitcoin_consensus::mine_regtest_paying(prev, time, height, op_true_script(), vec![parent]);
    let hash = block.block_hash();
    chain
        .test_park
        .arm(rbitcoin_net::chain::ParkAt::ConnectBeforeStrip);
    let (tx, rx) = std::sync::mpsc::channel();
    let connect_chain = Arc::clone(&chain);
    let connect = std::thread::spawn(move || {
        let _ = tx.send(connect_chain.accept_block(block));
    });
    assert!(
        chain.test_park.wait_parked(Duration::from_secs(10)),
        "connect did not park before the strip"
    );
    let sample_mp = Arc::clone(&mp);
    let sample = tokio::spawn(async move {
        rbitcoin_net::sample_template_prev_for_build(Some(sample_mp))
            .await
            .armed
    });
    let sample_waited = tokio::time::timeout(Duration::from_secs(10), async {
        while mp.template_prev_waiters() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert!(
        sample_waited.is_ok(),
        "the template sample did not wait on the hold"
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(2), rbitcoin_net::off_pool(|| ()))
            .await
            .is_ok(),
        "the template sample blocked rbtc-off-pool"
    );
    chain
        .test_park
        .arm(rbitcoin_net::chain::ParkAt::ConnectBeforeFeeHistory);
    assert!(
        chain.test_park.wait_parked(Duration::from_secs(10)),
        "connect did not park after the strip"
    );
    assert!(
        !mp.contains(&child_id),
        "the orphan was promoted while the template hold was out"
    );
    chain.test_park.release();
    let outcome = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("connect completed without deadlocking");
    outcome.expect("the block connects");
    connect.join().expect("connect thread");
    assert_eq!(chain.tip_hash(), Some(hash));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), sample)
            .await
            .expect("sample completed")
            .expect("sample task"),
        Some(Some(hash.to_byte_array()))
    );
    assert!(
        mp.contains(&child_id),
        "the orphan promoted after the hold dropped"
    );
    assert_eq!(mp.orphan_count(), 0);
}

/// Maintenance flag waits for the template hold, `apply_relay_edge` reports
/// only bit transitions (consuming the preload bit once), and `remove_for_block`
/// drops mined deltas before relay enables maintenance and purge.
#[test]
fn maintenance_flag_relay_edges_and_deferred_remove_for_block() {
    // 1. Maintenance bit stays clear until template_hold drops.
    let (_dir, mp) = tiny_hub();
    let hold = mp.template_hold();
    let bg = Arc::clone(&mp);
    let started = std::thread::spawn(move || bg.begin_pool_maintenance());
    for _ in 0..40 {
        if started.is_finished() || mp.pool_maintained() {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!started.is_finished());
    assert!(!mp.pool_maintained());
    drop(hold);
    started.join().expect("begin");
    assert!(mp.pool_maintained());

    // 2. Relay edge reports transitions only, keeps maintenance on pause, and consumes preload once.
    let (_dir, mp) = tiny_hub();
    assert_eq!(mp.apply_relay_edge(true), Some(true));
    assert!(mp.relay_enabled());
    assert!(mp.pool_maintained());
    assert!(!mp.take_fee_backfill_due());
    assert_eq!(mp.apply_relay_edge(true), None);
    assert!(!mp.take_fee_backfill_due());
    assert_eq!(mp.apply_relay_edge(false), Some(false));
    assert!(!mp.relay_enabled());
    assert!(mp.pool_maintained());
    assert_eq!(mp.apply_relay_edge(false), None);
    assert!(!mp.take_fee_backfill_due());

    // 3. Before maintenance, remove_for_block still clears mined deltas; enabling relay runs purge.
    let (_dir, mp) = tiny_hub();
    assert!(!mp.relay_enabled());
    assert!(!mp.pool_maintained());
    let dummy = Txid::from_byte_array([9u8; 32]);
    mp.prioritise_tx(dummy, 3);
    assert_eq!(mp.remove_for_block(&[dummy]), 0);
    assert_eq!(mp.fee_delta(&dummy), 0);
    mp.set_relay_enabled(true);
    assert!(mp.relay_enabled());
    assert!(mp.pool_maintained());
    assert_eq!(mp.purge_confirmed_on_chain(), 0);
    assert_eq!(mp.remove_for_block(&[dummy]), 0);
}

#[test]
fn hub_accept_remove_with_map_utxo_path() {
    // MempoolHub needs Query; use open empty store + MapUtxo via direct ActiveMempool
    // for isolation — hub Query path covered when store has txs.
    let dir = tmp();
    let store_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let hub = MempoolHub::open(&dir, Arc::new(q)).unwrap();
    assert!(!hub.relay_enabled());
    hub.set_relay_enabled(true);
    assert!(hub.relay_enabled());
    assert_eq!(hub.live_count(), 0);
    // Without chain UTXO, accept parks as orphan (soft path).
    let tx = tx_v2(
        vec![tx_in_rbf(Txid::from_byte_array([9u8; 32]), 0)],
        vec![op_true_out(1)],
    );
    let err = block_on_test(hub.test_accept_async(tx.clone(), None)).unwrap_err();
    assert!(
        matches!(err, AcceptError::MissingPrevout(_)),
        "dry-run missing parent: {err}"
    );
    assert_eq!(hub.orphan_count(), 0);
    let err = hub.admit(&tx).unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err}");
    assert_eq!(hub.orphan_count(), 1);
    let (n, wu) = hub.orphan_stats();
    assert_eq!(n, 1);
    assert_eq!(wu, tx.weight().to_wu());
    let err = block_on_test(hub.test_accept_async(tx.clone(), None)).unwrap_err();
    assert!(
        matches!(err, AcceptError::MissingPrevout(_)),
        "dry-run of parked orphan must stay MissingPrevout: {err}"
    );
    assert_eq!(hub.orphan_count(), 1);
    assert!(hub.fee_histogram().is_empty());
    assert!(hub.estimate_fee_btc_per_kb(2) < 0.0 || hub.estimate_fee_btc_per_kb(2) >= 0.0);
    assert!(MempoolHub::relay_fee_btc_per_kb() > 0.0);
    assert!(rbitcoin_net::testutil::script_txs(&hub, &[0u8; 32]).is_empty());
    assert_eq!(
        rbitcoin_net::testutil::script_delta(&hub, &[0u8; 32]).unwrap(),
        0
    );
    assert!(hub.list_live().is_empty());
    assert!(!hub.contains_wtxid(&Wtxid::from_byte_array([0u8; 32])));
    assert!(hub
        .get_tx_by_wtxid(&Wtxid::from_byte_array([0u8; 32]))
        .is_none());
    assert_eq!(hub.remove_for_block(&[]), 0);
    assert_eq!(hub.reorg_reaccept(&[]), 0);
    hub.flush().unwrap();
    let _ = hub.compact();
    let _ = hub.generation();
    let _ = hub.subscribe_announces();
}

/// Orphan announcer erase, compact-block fill from parked orphans and extra
/// pool (skipping mempool/orphan duplicates), and rejected-parent child marking.
#[test]
fn compact_orphan_extra_fill_and_reject_parent_edges() {
    use bitcoin::bip152::ShortId;
    use bitcoin::hashes::Hash;

    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(3);
    let genesis = regtest_genesis();
    let nonce = 3u64;
    let keys = ShortId::calculate_siphash_keys(&genesis.header, nonce);
    let sid =
        |tx: &Transaction| ShortId::with_siphash_keys(&tx.compute_wtxid().to_raw_hash(), keys);

    // 1. Orphan announcer tracking and per-peer erase.
    let parked = parked_orphan_tx();
    let err = hub
        .admit_from(&parked, TxOrigin::Relay(Some(4)))
        .unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err}");
    assert_eq!(hub.orphan_snapshot()[0].announcers, vec![4]);
    hub.orphan_write(|g| g.orphanage.add_announcer(&parked.compute_wtxid(), 8));
    assert_eq!(hub.orphan_snapshot()[0].announcers, vec![4, 8]);
    hub.erase_orphans_for_peer(4);
    assert_eq!(hub.orphan_count(), 1);
    hub.erase_orphans_for_peer(8);
    assert_eq!(hub.orphan_count(), 0);

    // 2. Parked orphan fills compact short-id clone and prefill classification.
    assert!(matches!(
        hub.admit(&parked),
        Err(AcceptError::Orphaned { .. })
    ));
    let k1 = ShortId::calculate_siphash_keys(&genesis.header, 1);
    let s1 = ShortId::with_siphash_keys(&parked.compute_wtxid().to_raw_hash(), k1);
    let got = hub
        .try_clone_matching_shortids(&genesis.header, 1, 2, &[s1])
        .expect("read lock");
    let bodies = got.get(&s1).expect("orphan must fill compact short-id");
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0].compute_txid(), parked.compute_txid());
    let w = parked.compute_wtxid();
    let (_map, fill) = hub
        .try_cmpct_avail(&genesis.header, 1, 2, &[s1], &[])
        .expect("avail");
    assert!(fill.orphan.contains(&w));
    let (_empty, pref) = hub
        .try_cmpct_avail(&genesis.header, 1, 2, &[], &[w])
        .expect("prefill classify");
    assert!(pref.orphan.contains(&w));

    // 3. Extra compact fills when absent from mempool/orphan, skipped otherwise.
    assert!(hub.try_note_extra_compact(&parked));
    let (_map, fill) = hub
        .try_cmpct_avail(&genesis.header, nonce, 2, &[sid(&parked)], &[])
        .expect("orphan avail");
    assert!(fill.orphan.contains(&w));
    assert!(!fill.extra.contains(&w));

    let pooled = spend_true(cbs[0], 10_000, op_true_script());
    hub.admit(&pooled).expect("pooled");
    assert!(hub.try_note_extra_compact(&pooled));
    let (_map, fill) = hub
        .try_cmpct_avail(&genesis.header, nonce, 2, &[sid(&pooled)], &[])
        .expect("avail");
    assert!(fill.mempool.contains(&pooled.compute_wtxid()));
    assert!(!fill.extra.contains(&pooled.compute_wtxid()));

    let extra_only = stub_tx(8, 0, Witness::new(), 1);
    assert!(hub.try_note_extra_compact(&extra_only));
    let (_map, fill) = hub
        .try_cmpct_avail(&genesis.header, nonce, 2, &[sid(&extra_only)], &[])
        .expect("extra avail");
    assert!(fill.extra.contains(&extra_only.compute_wtxid()));

    // 4. Missing prevout marks child txid only when parent is recently rejected.
    let parent = Txid::from_byte_array([0x21; 32]);
    let missing = stub_tx(0x21, 0, Witness::from_slice(&[vec![0x01]]), 1);
    let other = stub_tx(0x22, 0, Witness::from_slice(&[vec![0x01]]), 1);
    let err = AcceptError::MissingPrevout(missing.input[0].previous_output);
    hub.note_if_accept_failure(&other, &err, TxOrigin::Relay(Some(1)));
    assert!(!hub.try_recent_reject_txid(&other.compute_txid()));
    hub.note_recent_reject_txid(parent);
    hub.note_if_accept_failure(&missing, &err, TxOrigin::Relay(Some(1)));
    assert!(hub.try_recent_reject_txid(&missing.compute_txid()));
}

#[test]
fn startup_recomputes_unknown_sigops_with_configured_reserve() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let tx = tx_v2(
        vec![tx_in_rbf(cbs[0], 0)],
        vec![tx_out(1, ScriptBuf::from_bytes(vec![0xae])); 999],
    );
    let (txid, wtxid) = (tx.compute_txid(), tx.compute_wtxid());
    let mempool_dir = tmp();
    {
        let mut store = rbitcoin_mempool::Mempool::open_or_create(&mempool_dir).unwrap();
        store
            .append_live_tx(
                &tx,
                &txid,
                &wtxid,
                4_999_999_001,
                tx.weight().to_wu(),
                u64::MAX,
                1_700_000_000,
                &[],
            )
            .unwrap();
        store.flush().unwrap();
    }
    let hub = MempoolHub::open_with_weight_persist_and_sigop_reserve(
        &mempool_dir,
        Arc::clone(q),
        rbitcoin_mempool::DEFAULT_MAX_MEMPOOL_WEIGHT,
        true,
        Some(0),
    )
    .unwrap();
    hub.recheck_loaded();
    let budget = hub.template_budget(0);
    assert_eq!(budget.reserved_sigops, 0);
    let picked = hub.select_block_template(budget);
    assert_eq!(picked.len(), 1);
    assert_eq!(*picked[0].0, tx);
    assert_eq!(
        (picked[0].1.fee_sat, picked[0].1.sigop_cost),
        (4_999_999_001, 79_920)
    );
    // A caller reserving Core's 400 for its coinbase cannot fit it.
    let core_reserve = rbitcoin_mempool::SelectBudget {
        reserved_sigops: 400,
        ..budget
    };
    assert!(hub.select_block_template(core_reserve).is_empty());
    assert!(hub.contains(&txid));
}

fn parent_hash(i: u32) -> [u8; 32] {
    let mut h = [0u8; 32];
    h[..4].copy_from_slice(&i.to_le_bytes());
    h
}

/// Parent `getdata` batching covers a 24-ancestor package in one flush, caps
/// larger batches at `MAX_PARENTS_PER_PARK`, enforces `MAX_PARENT_ANN_PER_PEER`,
/// and isolates per-peer heartbeats.
#[test]
fn parent_getdata_flush_caps_per_peer_cap_and_isolation() {
    let t0 = 1_000u64;
    let due = t0 + NONPREF_PEER_TX_DELAY_SECS + TXID_RELAY_DELAY_SECS;

    // 1. 24-orphan ancestor package flushes in one GetData.
    let (_dir, hub) = tiny_hub();
    let missing: BTreeSet<_> = (0u8..24)
        .map(|i| Txid::from_byte_array([i + 1; 32]))
        .collect();
    hub.schedule_orphan_parents(&missing, 1, false, t0);
    assert_eq!(hub.take_due_parent_getdata(1, due).len(), 24);
    assert!(hub.take_due_parent_getdata(1, due).is_empty());

    // 2. 120 parents flush in capped chunks (MAX_PARENTS_PER_PARK, then 20).
    let (_dir, hub) = tiny_hub();
    let missing: BTreeSet<_> = (0u16..120)
        .map(|i| {
            let mut h = [0u8; 32];
            h[0] = (i >> 8) as u8;
            h[1] = i as u8;
            Txid::from_byte_array(h)
        })
        .collect();
    hub.schedule_orphan_parents(&missing, 1, false, t0);
    assert_eq!(
        hub.take_due_parent_getdata(1, due).len(),
        MAX_PARENTS_PER_PARK
    );
    assert_eq!(hub.take_due_parent_getdata(1, due).len(), 20);

    // 3. Per-peer cap rejects past MAX_PARENT_ANN_PER_PEER; peer 2 heartbeat leaves peer 1 keys.
    let (_dir, hub) = tiny_hub();
    let cap = parent_req::MAX_PARENT_ANN_PER_PEER;
    let from = InvSource {
        relay_perm: true,
        ..InvSource::new(7, true)
    };
    for i in 0..(cap as u32 + 10) {
        let expected = if i < cap as u32 {
            ParentNote::RequestNow
        } else {
            ParentNote::PeerCapped
        };
        assert_eq!(
            hub.note_inv_tx_requested(from, parent_hash(i), t0, false),
            expected
        );
    }

    let (_dir, hub) = tiny_hub();
    let hash = [0x91; 32];
    let (txid, wtxid) = (Txid::from_byte_array(hash), Wtxid::from_byte_array(hash));
    assert_eq!(
        hub.note_inv_tx_requested(InvSource::new(1, true), hash, t0, false),
        ParentNote::RequestNow
    );
    hub.note_recent_reject(wtxid);
    assert_eq!(hub.announcer_peers_for(&txid, &wtxid), vec![1]);
    assert!(hub.take_due_parent_getdata(2, 2_000).is_empty());
    assert_eq!(hub.announcer_peers_for(&txid, &wtxid), vec![1]);
}

/// WTxid follow-ups become immediately due on peer disconnect (skipping
/// recent rejects), remain WTxid while txid parents wait for the window, and
/// fall back to txid after same-peer wtxid expiry.
#[test]
fn wtxid_disconnect_recent_reject_followup_and_same_peer_expiry() {
    let now = 1_000u64;

    // 1. Disconnect wakes waiting wtxid peer immediately while filtering recent rejects.
    let (_dir, hub) = tiny_hub();
    let (rejected, fresh) = ([0x11u8; 32], [0x22u8; 32]);
    for h in [rejected, fresh] {
        assert_eq!(
            hub.note_inv_tx_requested(InvSource::new(1, true), h, now, true),
            ParentNote::RequestNow
        );
        assert_eq!(
            hub.note_inv_tx_requested(InvSource::new(3, true), h, now, true),
            ParentNote::Deferred
        );
    }
    assert!(hub.take_due_parent_getdata(3, now).is_empty());
    hub.note_recent_reject(Wtxid::from_byte_array(rejected));
    hub.forget_parent_anns_for_peer(1);
    let due = hub.take_due_parent_getdata(3, now);
    assert_eq!(due.len(), 1);
    assert_eq!((due[0].hash, due[0].wtxid), (fresh, true));

    // 2. WTxid follow-up stays WTx while txid parent waits out the interval.
    let (_dir, hub) = tiny_hub();
    let hash = [0xab; 32];
    assert_eq!(
        hub.note_inv_tx_requested(InvSource::new(1, true), hash, now, true),
        ParentNote::RequestNow
    );
    assert_eq!(
        hub.note_inv_tx_requested(InvSource::new(3, true), hash, now, true),
        ParentNote::Deferred
    );
    hub.schedule_orphan_parents(&BTreeSet::from([Txid::from_byte_array(hash)]), 2, true, now);
    let expired = now + GETDATA_TX_INTERVAL_SECS;
    assert!(hub.take_due_parent_getdata(1, expired).is_empty());
    let follow = hub.take_due_parent_getdata(3, expired);
    assert_eq!(follow.len(), 1);
    assert_eq!((follow[0].hash, follow[0].wtxid), (hash, true));
    assert!(hub.take_due_parent_getdata(2, expired).is_empty());
    let parent = hub.take_due_parent_getdata(2, expired + GETDATA_TX_INTERVAL_SECS);
    assert_eq!(parent.len(), 1);
    assert_eq!((parent[0].hash, parent[0].wtxid), (hash, false));

    // 3. Same-peer wtxid in-flight expires back to txid parent.
    let (_dir, hub) = tiny_hub();
    let hash = [0xbc; 32];
    hub.schedule_orphan_parents(&BTreeSet::from([Txid::from_byte_array(hash)]), 2, true, now);
    assert_eq!(
        hub.note_inv_tx_requested(InvSource::new(2, true), hash, now, true),
        ParentNote::RequestNow
    );
    assert!(hub
        .take_due_parent_getdata(2, now + TXID_RELAY_DELAY_SECS)
        .is_empty());
    let parent = hub.take_due_parent_getdata(2, now + GETDATA_TX_INTERVAL_SECS);
    assert_eq!(parent.len(), 1);
    assert_eq!((parent[0].hash, parent[0].wtxid), (hash, false));
}

/// Inbound parent `getdata` waits `NONPREF + TXID_RELAY`, skips retrying the
/// same peer after expiry, and `resolve_tx_request` lets another peer fetch.
#[test]
fn parent_getdata_inbound_delay_and_resolve_tx_request() {
    let t0 = 1_000u64;
    let due = t0 + NONPREF_PEER_TX_DELAY_SECS + TXID_RELAY_DELAY_SECS;

    let (_dir, hub) = tiny_hub();
    let missing: BTreeSet<_> = (0u8..20)
        .map(|i| Txid::from_byte_array([i + 1; 32]))
        .collect();
    hub.schedule_orphan_parents(&missing, 1, false, t0);
    assert!(hub
        .take_due_parent_getdata(1, t0 + NONPREF_PEER_TX_DELAY_SECS)
        .is_empty());
    assert_eq!(hub.take_due_parent_getdata(1, due).len(), 20);
    assert!(hub.take_due_parent_getdata(1, due).is_empty());
    let expired = due + GETDATA_TX_INTERVAL_SECS;
    assert!(hub.take_due_parent_getdata(1, expired).is_empty());
    hub.schedule_orphan_parents(&missing, 2, false, expired);
    assert_eq!(
        hub.take_due_parent_getdata(
            2,
            expired + NONPREF_PEER_TX_DELAY_SECS + TXID_RELAY_DELAY_SECS,
        )
        .len(),
        20
    );

    let (_dir, hub) = tiny_hub();
    let hash = [0x44; 32];
    let (txid, wtxid) = (Txid::from_byte_array(hash), Wtxid::from_byte_array(hash));
    hub.note_inv_tx_requested(InvSource::new(1, true), hash, t0, false);
    let one = BTreeSet::from([txid]);
    hub.schedule_orphan_parents(&one, 2, false, t0);
    assert!(hub.take_due_parent_getdata(2, due).is_empty());
    hub.resolve_tx_request(Some(1), &txid, &wtxid, false);
    hub.schedule_orphan_parents(&one, 2, false, due);
    let got =
        hub.take_due_parent_getdata(2, due + NONPREF_PEER_TX_DELAY_SECS + TXID_RELAY_DELAY_SECS);
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].hash, got[0].wtxid), (txid.to_byte_array(), false));
}

fn check_empty_and_orphan_pkg() {
    let (pkg_dir, pkg_q) = rbitcoin_query::testutil::tiny_query_labeled("txrelay-pkg");
    let pkg_hub =
        MempoolHub::open_with_weight(pkg_dir.join("mp"), Arc::new(pkg_q), 1_000_000).unwrap();
    pkg_hub.set_relay_enabled(true);
    assert!(matches!(
        block_on_test(pkg_hub.accept_package_async(vec![])).map_err(|r| r.error),
        Err(AcceptError::PackageEmpty)
    ));
    let err =
        block_on_test(pkg_hub.accept_package_async(vec![stub_tx(0x44, 0, Witness::new(), 1)]))
            .unwrap_err()
            .error;
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err}");
    assert_eq!(pkg_hub.orphan_count(), 0);
}

/// `open_with_weight` empty/orphan package rejections, parked orphan witness
/// handling across RPC package vs resent peer parent, local submit ignoring
/// the orphanage, refused local orphan not parking, relay admit erasing the
/// parked copy, and no-peer commit leaving the parked copy.
#[test]
fn orphan_park_local_and_relay_erasure_rules() {
    // 1. open_with_weight rejects empty and orphan packages without parking.
    check_empty_and_orphan_pkg();

    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let spk = op_true_script();
    let parked = |tx: &Transaction| {
        hub.lock_read()
            .orphanage
            .contains_wtxid(&tx.compute_wtxid())
    };
    let malleate = |tx: &Transaction| {
        let mut bad = tx.clone();
        bad.input[0].witness = Witness::from_slice(&[[1u8]]);
        bad
    };

    let pair = |cb_idx: usize, parent_fee: u64| {
        let p = spend_true(cbs[cb_idx], parent_fee, spk.clone());
        let c = spend_vout(OutPoint::new(p.compute_txid(), 0), 49_9980_0000);
        (p, c)
    };
    let park = |child: &Transaction, parent: &Transaction, peer: u64| {
        let ok = hub.lock_write().orphanage.insert_from(
            child.clone(),
            BTreeSet::from([parent.compute_txid()]),
            Some(peer),
        );
        assert!(ok);
    };

    // 2. Two witnesses of one child wait through RPC package; resent parent erases them.
    let parent1 = spend_true(cbs[11], 0, spk.clone());
    let child1 = spend_vout(OutPoint::new(parent1.compute_txid(), 0), 49_9990_0000);
    let parent1_bad = malleate(&parent1);
    let child1_bad = malleate(&child1);
    let peer = TxOrigin::Relay(Some(4));
    assert!(hub.admit_from(&parent1_bad, peer).is_err());
    for tx in [&child1, &child1_bad] {
        assert!(matches!(
            hub.admit_from(tx, peer),
            Err(AcceptError::Orphaned { .. })
        ));
    }
    assert!(parked(&child1) && parked(&child1_bad));
    assert!(!hub.try_contains(&child1.compute_txid()));
    let rows =
        block_on_test(hub.submit_package_rpc_eval_async(vec![parent1, child1.clone()], true)).rows;
    assert!(rows.iter().all(|r| r.result.is_ok()), "{rows:?}");
    assert!(parked(&child1) && parked(&child1_bad));
    let _ = hub.admit_from(&parent1_bad, peer);
    assert!(!parked(&child1) && !parked(&child1_bad));
    assert!(hub.try_contains(&child1.compute_txid()));

    // 3. Local submit admits a parked tx whose parent is pooled.
    let (parent2, child2) = pair(10, 10_000);
    hub.admit_from(&parent2, TxOrigin::Local).expect("parent2");
    park(&child2, &parent2, 4);
    hub.admit_from(&child2, TxOrigin::Local)
        .expect("a local submit ignores the orphanage");
    assert!(hub.try_contains(&child2.compute_txid()));

    // 4. Refused local orphan is not parked (async and sync).
    let (parent3, child3) = pair(9, 10_000);
    let sibling3 = spend_vout(OutPoint::new(parent3.compute_txid(), 0), 49_9970_0000);
    let err = block_on(hub.broadcast_local_async(child3.clone(), None))
        .expect_err("the parent is unknown");
    assert_eq!(
        BroadcastReject::of(&err).message,
        "bad-txns-inputs-missingorspent"
    );
    assert!(hub.admit_from(&sibling3, TxOrigin::Local).is_err());
    assert!(!parked(&child3) && !parked(&sibling3));
    hub.admit_from(&parent3, TxOrigin::Relay(Some(4)))
        .expect("parent3");
    assert!(!hub.try_contains(&child3.compute_txid()));
    assert!(!hub.try_contains(&sibling3.compute_txid()));

    // 5. Relay admit erases the parked copy and clears peer orphan weight.
    let (parent4, child4) = pair(8, 10_000);
    hub.admit_from(&parent4, TxOrigin::Local).expect("parent4");
    park(&child4, &parent4, 14);
    hub.admit_from(&child4, TxOrigin::Relay(Some(15)))
        .expect("child4");
    let g = hub.lock_read();
    assert!(!g.orphanage.contains_wtxid(&child4.compute_wtxid()));
    assert_eq!(g.orphanage.peer_orphan_weight(14), 0);
    drop(g);

    // 6. Commit with no peer (local) leaves the parked copy under its announcer.
    let (parent5, child5) = pair(7, 10_000);
    hub.admit_from(&parent5, TxOrigin::Local).expect("parent5");
    park(&child5, &parent5, 24);
    hub.admit_from(&child5, TxOrigin::Local).expect("child5");
    assert!(hub.contains(&child5.compute_txid()));
    assert_eq!(
        hub.lock_read()
            .orphanage
            .announcers_of(&child5.compute_wtxid()),
        vec![24]
    );
}

/// Because a package commits atomically, a local replacement that conflicts
/// with a staged member replaces the live conflict immediately while the
/// package child runs scripts.
#[test]
fn broadcast_replaces_the_conflict_a_failed_package_restores() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let spk = op_true_script();
    // A is live at 1,000 sat fee. B replaces it at 5,000 inside a failing
    // package. Because the package commits atomically, B is never exposed and
    // C (3,000) replaces A immediately while the child runs scripts.
    let a = spend_true(cbs[0], 1_000, spk.clone());
    let b = spend_true(cbs[0], 5_000, ScriptBuf::from_bytes(vec![0x00]));
    let c = spend_true(cbs[0], 3_000, spk);
    let a_id = a.compute_txid();
    let b_id = b.compute_txid();
    let c_id = c.compute_txid();
    hub.admit(&a).expect("A is live");
    let bad_child = spend_vout(OutPoint::new(b_id, 0), 1);
    let bad_child_id = bad_child.compute_txid();

    // As on a runner with one API script lane permit (macOS CI): the package
    // call holds that one. Adding a permit lets `broadcast_local_async` run
    // inside the staging window instead of deadlocking on the lane.
    let lane = hub.api_script_lane();
    let spare = lane.available_permits().saturating_sub(1) as u32;
    let _held = (spare > 0).then(|| lane.clone().try_acquire_many_owned(spare).unwrap());
    lane.add_permits(1);

    let (hub_h, c_h) = (Arc::clone(&hub), c);
    let c_res = Arc::new(std::sync::Mutex::new(None));
    let c_out = Arc::clone(&c_res);
    hub.set_before_scripts(bad_child_id, move || {
        let hub_t = Arc::clone(&hub_h);
        let c_t = c_h.clone();
        *c_out.lock().unwrap() = Some(
            std::thread::spawn(move || {
                assert!(hub_t.contains(&a_id) && !hub_t.contains(&b_id));
                block_on(hub_t.broadcast_local_async(c_t, None))
            })
            .join()
            .unwrap(),
        );
    });
    assert!(block_on(hub.accept_package_async(vec![b, bad_child])).is_err());
    let sent = c_res.lock().unwrap().take().expect("broadcast ran");
    assert_eq!(
        sent.expect("C replaces A immediately"),
        LocalBroadcast::Admitted
    );
    assert!(hub.contains(&c_id));
    assert!(!hub.contains(&a_id));
    assert!(!hub.contains(&b_id));
}

/// Every member of one atomic package commit takes the commit's accept time,
/// as Core's `ProcessNewPackage` reads `GetTime()` once: a clock that ticks
/// while the child runs scripts does not split the package's relay age.
#[test]
fn package_members_share_one_accept_time() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(4);
    let start = 1_900_000_000u64;

    hub.note_mock_now(start);
    let parent = spend_true(cbs[2], 1, op_true_script());
    let child = spend_vout(
        OutPoint::new(parent.compute_txid(), 0),
        50_0000_0000 - 1 - 50_000,
    );
    let hub_h = Arc::clone(&hub);
    hub.set_before_scripts(child.compute_txid(), move || {
        hub_h.note_mock_now(start + 1);
    });
    block_on(hub.accept_package_async(vec![parent.clone(), child.clone()]))
        .expect("the package enters");
    assert_eq!(hub.accept_time(&parent.compute_wtxid()), Some(start + 1));
    assert_eq!(hub.accept_time(&child.compute_wtxid()), Some(start + 1));
}

/// Core's `ProcessValidTx` erases a relayed 1p1c parent's parked copy by
/// wtxid, as it does the child's.
#[test]
fn peer_anchor_pair_erases_the_parents_parked_copy() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(2);
    let parent = zero_fee_anchor(cbs[0]);
    let child = spend_anchor(&parent, cbs[1], 50_000);
    assert!(matches!(
        peer_tx(&hub, &child, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(hub.lock_write().orphanage.insert_from(
        parent.clone(),
        BTreeSet::from([Txid::from_byte_array([0x5b; 32])]),
        Some(9),
    ));
    peer_tx(&hub, &parent, 7).expect("1p1c");
    assert!(hub.contains(&parent.compute_txid()));
    assert!(hub.contains(&child.compute_txid()));
    assert!(
        !hub.lock_read()
            .orphanage
            .contains_wtxid(&parent.compute_wtxid()),
        "the admitted parent leaves the orphanage"
    );
}

/// A child already in the orphan pool is still a package member.
/// `submitpackage` and Electrum use this hub path.
#[test]
fn hub_package_admits_its_parked_child() {
    let (_store, _dir, q, cbs, hub) = pad_relay_hub(3);
    let spk = op_true_script();
    let parent = tx_v2(
        vec![tx_in_rbf(cbs[0], 0)],
        vec![
            tx_out(20_0000_0000, spk.clone()),
            tx_out(20_0000_0000, spk.clone()),
        ],
    );
    let parent_id = parent.compute_txid();
    let child = spend_vout(
        OutPoint {
            txid: parent_id,
            vout: 0,
        },
        19_0000_0000,
    );
    let sibling = spend_vout(
        OutPoint {
            txid: parent_id,
            vout: 1,
        },
        19_0000_0000,
    );
    let child_id = child.compute_txid();
    let sibling_id = sibling.compute_txid();
    for tx in [&child, &sibling] {
        let err = hub.admit(tx).unwrap_err();
        assert!(
            matches!(err, AcceptError::Orphaned { .. }),
            "spend of the missing parent must park, got {err:?}"
        );
    }
    assert_eq!(
        hub.orphan_write(|g| g.orphanage.add_announcer(&child.compute_wtxid(), 4)),
        Some(true),
        "the parked child takes the peer"
    );
    let accepted = block_on_test(hub.accept_package_async(vec![parent.clone(), child.clone()]))
        .expect("hub package contains the parked child");
    assert_eq!(accepted.members.len(), 2);
    assert!(hub.try_contains(&parent_id));
    assert!(hub.try_contains(&child_id));
    assert_eq!(
        hub.lock_read()
            .orphanage
            .announcers_of(&child.compute_wtxid()),
        vec![4],
        "the admitted child stays parked under its peer, as Core's RPC package leaves it"
    );
    hub.lock_write()
        .orphanage
        .remove_wtxid(&child.compute_wtxid());
    assert!(
        !hub.lock_write().orphanage.has_announcer(4),
        "the package must not leave the peer in the in-flight map"
    );
    assert!(
        hub.try_contains(&sibling_id),
        "a parked sibling outside the package must still be admitted"
    );
    assert_eq!(hub.orphan_count(), 0);

    let (_dir, hub) = open_relay_hub(Arc::clone(&q));
    let parent = spend_true(cbs[1], 10_000, spk);
    let parent_id = parent.compute_txid();
    let child = spend_vout(
        OutPoint {
            txid: parent_id,
            vout: 0,
        },
        49_0000_0000,
    );
    let child_id = child.compute_txid();
    let err = hub.admit(&child).unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    let bad = spend_vout(
        OutPoint {
            txid: parent_id,
            vout: 0,
        },
        50_0000_0000,
    );
    let err = block_on_test(hub.accept_package_async(vec![parent, child, bad]))
        .expect_err("last member overspends the parent output")
        .error;
    assert!(
        !matches!(err, AcceptError::Duplicate(id) if id == child_id),
        "a failed hub package must not report the parked child as a duplicate, got {err:?}"
    );
    assert!(
        !hub.contains(&parent_id),
        "a failed package must not leave the parent"
    );
    assert!(
        !hub.contains(&child_id),
        "a failed package must not leave the child in the mempool"
    );
    assert_eq!(
        hub.orphan_count(),
        1,
        "a failed package must put the parked child back, got {err:?}"
    );
}

/// A failed package leaves a parked member where it was, with every peer
/// that announced it. The package never takes it out of the orphanage.
#[test]
fn failed_package_leaves_its_parked_child_parked() {
    let (_store, q, cbs) = pad_cbs(3);
    let spk = op_true_script();
    let (_dir, hub) = open_relay_hub(Arc::clone(&q));
    let parent = spend_true(cbs[0], 10_000, spk);
    let parent_id = parent.compute_txid();
    hub.admit(&parent).expect("parent pays for itself");
    let child = spend_vout(
        OutPoint {
            txid: parent_id,
            vout: 0,
        },
        49_0000_0000,
    );
    let child_id = child.compute_txid();
    {
        let mut missing = BTreeSet::new();
        missing.insert(parent_id);
        let mut g = hub.lock_write();
        g.park_orphan_from(&child, missing, Some(4));
    }
    hub.orphan_write(|g| g.orphanage.add_announcer(&child.compute_wtxid(), 8));
    let dummy = tx_v2(
        vec![tx_in_rbf(Txid::from_byte_array([0x44; 32]), 0)],
        vec![op_true_out(1)],
    );
    let err = block_on_test(hub.accept_package_async(vec![child.clone(), dummy]))
        .expect_err("the second member has no parent")
        .error;
    assert!(
        !matches!(err, AcceptError::Duplicate(id) if id == child_id),
        "the live parent must not make the parked child a duplicate, got {err:?}"
    );
    assert!(!hub.contains(&child_id), "the rollback removes the child");
    assert_eq!(hub.orphan_snapshot()[0].announcers, vec![4, 8]);
    assert!(hub.contains(&parent_id));

    let (_dir, hub) = open_relay_hub(Arc::clone(&q));
    let parent = spend_true(cbs[1], 10_000, op_true_script());
    let parent_id = parent.compute_txid();
    hub.admit(&parent).expect("parent");
    let absent = Txid::from_byte_array([0xab; 32]);
    let mut child = spend_vout(
        OutPoint {
            txid: parent_id,
            vout: 0,
        },
        49_0000_0000,
    );
    child.input.push(tx_in_rbf(absent, 0));
    let child_id = child.compute_txid();
    {
        let mut missing = BTreeSet::new();
        missing.insert(parent_id);
        missing.insert(absent);
        let mut g = hub.lock_write();
        g.park_orphan_from(&child, missing, Some(4));
    }
    hub.orphan_write(|g| g.orphanage.add_announcer(&child.compute_wtxid(), 8));
    let dummy = tx_v2(
        vec![tx_in_rbf(Txid::from_byte_array([0x45; 32]), 0)],
        vec![op_true_out(1)],
    );
    let err = block_on_test(hub.accept_package_async(vec![child, dummy]))
        .expect_err("the child still misses a parent")
        .error;
    assert!(
        matches!(err, AcceptError::Orphaned { .. }),
        "the child still misses a parent, got {err:?}"
    );
    assert!(!hub.contains(&child_id));
    let parked = hub.orphan_snapshot();
    assert_eq!(parked.len(), 1);
    assert_eq!(
        parked[0].announcers,
        vec![4, 8],
        "the parked child keeps the peers who announced it"
    );
}

/// Package admission is all-or-nothing: conflicting or mutually evicting
/// members leave the pool unchanged and name `conflict-in-package`.
#[test]
fn package_member_conflicts_leave_mempool_unchanged() {
    let (_store, q, cbs) = pad_cbs(3);
    let (_dir, hub) = open_relay_hub(q);
    let spend_value =
        |op: OutPoint, value: u64| tx_v2(vec![tx_in_out_rbf(op)], vec![op_true_out(value)]);
    let live = || -> BTreeSet<Txid> {
        let (ids, _) = hub.live_txids_and_sequence();
        ids.into_iter().collect()
    };

    // Two members spend one outpoint.
    let op0 = OutPoint::new(cbs[0], 0);
    let first = spend_value(op0, 4_999_000_000);
    let second = spend_value(op0, 4_998_000_000);
    let err = block_on_test(hub.accept_package_async(vec![first, second]))
        .expect_err("conflicting package members")
        .error;
    assert_eq!(err.to_string(), "conflict-in-package");
    assert!(live().is_empty(), "{:?}", live());

    // A later member replaces a pool parent and its earlier package-member child.
    let parent = spend_value(op0, 4_999_900_000);
    hub.admit(&parent).expect("parent");
    let child = spend_value(OutPoint::new(parent.compute_txid(), 0), 4_999_800_000);
    hub.admit(&child).expect("child");
    let replace_child = spend_value(OutPoint::new(parent.compute_txid(), 0), 4_999_000_000);
    let replace_parent = spend_value(op0, 4_998_000_000);
    let unpaid = spend_value(OutPoint::new(cbs[1], 0), 5_000_000_000);
    let before = live();
    let err = block_on_test(hub.accept_package_async(vec![replace_child, replace_parent, unpaid]))
        .expect_err("member eviction")
        .error;
    assert_eq!(err.to_string(), "conflict-in-package");
    assert_eq!(live(), before);
}

/// Coinbases at heights `1..=n`, each with 100 confirmations.
///
/// `n == 3` and `n == 12` return the process pad. Callers that connect
/// or disconnect take [`copy_maturity_pad`] and leave this store in place.
pub(crate) fn pad_cbs(
    n: u32,
) -> (
    Option<rbitcoin_store::testutil::TempDir>,
    Arc<Query>,
    Vec<Txid>,
) {
    if n == 3 || n == 12 {
        let p = maturity_pad(n);
        return (None, Arc::clone(&p.q), p.cbs.clone());
    }
    let p = build_maturity_pad(n);
    (Some(p.dir), p.q, p.cbs)
}

struct MaturityPad {
    dir: rbitcoin_store::testutil::TempDir,
    q: Arc<Query>,
    cbs: Vec<Txid>,
}

fn maturity_pad(n: u32) -> &'static MaturityPad {
    use std::sync::OnceLock;
    static PAD3: OnceLock<MaturityPad> = OnceLock::new();
    static PAD12: OnceLock<MaturityPad> = OnceLock::new();
    match n {
        3 => PAD3.get_or_init(|| build_maturity_pad(3)),
        12 => PAD12.get_or_init(|| build_maturity_pad(12)),
        _ => panic!("maturity pad {n} is built per test"),
    }
}

fn build_maturity_pad(n: u32) -> MaturityPad {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_primitives::Height;
    use rbitcoin_query::accept_and_connect_block;
    let dir = tmp();
    let q = Query::open_or_create_tiny(&dir).unwrap();
    let params = ChainParams::regtest();
    let genesis = regtest_genesis();
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let last = n + params.coinbase_maturity();
    let (_tip, _t, cbs) = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        last,
        n,
    );
    assert_eq!(cbs.len(), n as usize);
    // Quiescent after init. Later tests only read this store.
    q.flush().expect("flush maturity pad");
    MaturityPad {
        dir,
        q: Arc::new(q),
        cbs,
    }
}

pub(crate) fn copy_maturity_pad(
    n: u32,
) -> (rbitcoin_store::testutil::TempDir, Arc<Query>, Vec<Txid>) {
    let src = maturity_pad(n);
    let dir = tmp();
    std::fs::create_dir_all(&dir).unwrap();
    rbitcoin_store::testutil::copy_store_tree(&src.dir, &dir);
    let q = Query::open_or_create_tiny(&dir).expect("open maturity copy");
    (dir, Arc::new(q), src.cbs.clone())
}

fn pay_true(value: u64) -> TxOut {
    op_true_out(value)
}

fn v3_spend(prevs: &[OutPoint], outputs: Vec<TxOut>) -> Transaction {
    Transaction {
        version: Version::non_standard(3),
        lock_time: LockTime::ZERO,
        input: prevs
            .iter()
            .map(|&previous_output| tx_in_out_rbf(previous_output))
            .collect(),
        output: outputs,
    }
}

const COINBASE_SAT: u64 = 50_0000_0000;

/// A version-3 child that pays its own way evicts the parent's other child
/// when it pays for it (BIP 431 sibling eviction), sent alone or in a
/// package (Core's per-tx pass). A package child cannot pay for it: a member
/// that needs the package feerate is `TRUC-violation`, as in Core.
#[test]
fn truc_sibling_eviction_needs_its_own_fee() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(3);
    let half = COINBASE_SAT / 2;
    let parent = v3_spend(
        &[OutPoint::new(cbs[0], 0)],
        vec![pay_true(half - 500), pay_true(half - 500)],
    );
    let first = v3_spend(
        &[OutPoint::new(parent.compute_txid(), 0)],
        vec![pay_true(half - 1_500)],
    );
    peer_tx(&hub, &parent, 7).unwrap();
    peer_tx(&hub, &first, 7).unwrap();

    let free = v3_spend(
        &[OutPoint::new(parent.compute_txid(), 1)],
        vec![pay_true(half - 500)],
    );
    let bump = v3_spend(
        &[OutPoint::new(free.compute_txid(), 0)],
        vec![pay_true(half - 500 - 100_000)],
    );
    let err = block_on_test(hub.accept_package_async(vec![free.clone(), bump]))
        .expect_err("a package cannot evict the sibling")
        .error;
    assert!(
        matches!(err, AcceptError::Policy("TRUC-violation")),
        "{err:?}"
    );
    assert!(hub.contains(&first.compute_txid()));

    let paying = v3_spend(
        &[OutPoint::new(parent.compute_txid(), 1)],
        vec![pay_true(half - 50_000)],
    );
    block_on_test(hub.accept_package_async(vec![paying.clone()]))
        .expect("a one-tx package evicts the first child");
    assert!(!hub.contains(&first.compute_txid()));
    assert!(hub.contains(&paying.compute_txid()));

    let relayed = v3_spend(
        &[OutPoint::new(parent.compute_txid(), 0)],
        vec![pay_true(half - 150_000)],
    );
    peer_tx(&hub, &relayed, 8).expect("evicts by relay");
    assert!(!hub.contains(&paying.compute_txid()));
    assert!(hub.contains(&relayed.compute_txid()));
}

/// A Bark-style exit parent: 0 fee, its value out, and one 0-value anchor.
fn zero_fee_anchor(coin: Txid) -> Transaction {
    v3_spend(
        &[OutPoint::new(coin, 0)],
        vec![pay_true(COINBASE_SAT), pay_true(0)],
    )
}

/// The CPFP child: spends the anchor and a confirmed coin, and pays `fee`.
fn spend_anchor(parent: &Transaction, fund: Txid, fee: u64) -> Transaction {
    v3_spend(
        &[
            OutPoint::new(parent.compute_txid(), 1),
            OutPoint::new(fund, 0),
        ],
        vec![pay_true(COINBASE_SAT - fee)],
    )
}

/// A fee in a package pays for its own member and that member's ancestors. A
/// parent that pays for itself does not carry a free child, whose 0-value
/// output would then stay unspent, or make up for a cheap child of a cheap
/// parent. A child that pays for a cheap parent still carries it.
#[test]
fn a_paying_parent_does_not_carry_a_free_child() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let free_value = COINBASE_SAT - 20_000;
    let refused = |txs: Vec<Transaction>| {
        let ids: Vec<Txid> = txs.iter().map(Transaction::compute_txid).collect();
        let r = block_on_test(hub.accept_package_async(txs)).expect_err("a member pays too little");
        assert!(
            matches!(r.error, AcceptError::Policy("min relay fee")),
            "{:?}",
            r.error
        );
        assert!(ids.iter().all(|id| !hub.try_contains(id)), "all or nothing");
    };

    let paying = spend_true(cbs[0], 20_000, op_true_script());
    let free = tx_v2(
        vec![tx_in_rbf(paying.compute_txid(), 0)],
        vec![pay_true(free_value), pay_true(0)],
    );
    refused(vec![paying.clone(), free]);

    let cheap = spend_true(cbs[1], 1, op_true_script());
    let child = |fee: u64| {
        tx_v2(
            vec![
                tx_in_rbf(cheap.compute_txid(), 0),
                tx_in_rbf(paying.compute_txid(), 0),
            ],
            vec![pay_true(COINBASE_SAT - 1 + free_value - fee)],
        )
    };
    refused(vec![cheap.clone(), paying.clone(), child(1)]);
    // A chain: the middle member pays for its parent, not for its child.
    let middle = tx_v2(
        vec![tx_in_rbf(cheap.compute_txid(), 0)],
        vec![pay_true(COINBASE_SAT - 1 - 20_000)],
    );
    let last = tx_v2(
        vec![tx_in_rbf(middle.compute_txid(), 0)],
        vec![pay_true(COINBASE_SAT - 1 - 20_000), pay_true(0)],
    );
    // Two parents that pay for their shared parent only together, and not
    // for their child.
    let shared = tx_v2(
        vec![tx_in_rbf(cbs[2], 0)],
        vec![
            pay_true(COINBASE_SAT / 2),
            pay_true(COINBASE_SAT / 2),
            tx_out(
                0,
                ScriptBuf::from_bytes([&[0x6a, 0x4c, 90][..], &[0; 90]].concat()),
            ),
        ],
    );
    let half = |vout: u32| {
        tx_v2(
            vec![tx_in_rbf(shared.compute_txid(), vout)],
            vec![pay_true(COINBASE_SAT / 2 - 23)],
        )
    };
    let (left, right) = (half(0), half(1));
    let floor = |vsize: usize| vsize.div_ceil(10);
    assert!(
        floor(shared.vsize() + left.vsize()) > 23,
        "one is not enough"
    );
    let bottom = tx_v2(
        vec![
            tx_in_rbf(left.compute_txid(), 0),
            tx_in_rbf(right.compute_txid(), 0),
        ],
        vec![pay_true(COINBASE_SAT - 46), pay_true(0)],
    );
    let diamond = vec![shared.clone(), left, right, bottom];
    let vsize: usize = diamond.iter().map(Transaction::vsize).sum();
    assert!(floor(vsize) <= 46, "together they meet the rate");

    for txs in [vec![cheap.clone(), middle, last], diamond] {
        let child = txs[txs.len() - 1].compute_txid();
        let rows = block_on_test(hub.submit_package_rpc_eval_async(txs.clone(), true)).rows;
        assert!(rows.iter().all(|r| r.result.is_err()), "{rows:?}");
        assert!(!hub.try_contains(&child));
        refused(txs);
    }
    let accepted =
        block_on_test(hub.accept_package_async(vec![cheap.clone(), paying.clone(), child(20_000)]))
            .expect("the child pays for its cheap parent");
    assert_eq!(
        accepted.package_floor_sat_kvb,
        Some(hub.mempool_min_fee_sat_kvb())
    );
    assert_eq!(accepted.members.len(), 3);
}

/// `submitpackage` admits a 0-fee anchor parent beside the child that spends
/// the anchor. Alone it is a low-fee parent; a child that skips the anchor
/// is `missing-ephemeral-spends` and the parent does not stay.
#[test]
fn submit_package_rpc_admits_zero_fee_anchor() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);

    let parent = zero_fee_anchor(cbs[0]);
    let err = hub.admit(&parent).expect_err("a lone anchor parent");
    assert!(
        matches!(err, AcceptError::Policy("min relay fee")),
        "{err:?}"
    );
    let alone = block_on_test(hub.submit_package_rpc_eval_async(vec![parent.clone()], true)).rows;
    assert!(alone[0].result.is_err(), "{alone:?}");

    let skips = v3_spend(
        &[OutPoint::new(parent.compute_txid(), 0)],
        vec![pay_true(COINBASE_SAT - 50_000)],
    );
    let err = block_on_test(hub.accept_package_async(vec![parent.clone(), skips.clone()]))
        .expect_err("the child leaves the anchor unspent")
        .error;
    assert!(
        matches!(err, AcceptError::Policy("missing-ephemeral-spends")),
        "{err:?}"
    );
    let rows =
        block_on_test(hub.submit_package_rpc_eval_async(vec![parent.clone(), skips], true)).rows;
    assert!(rows.iter().all(|r| r.result.is_err()), "{rows:?}");
    assert!(!hub.try_contains(&parent.compute_txid()));

    // An unrelated member with a fee and a 0-value output is `dust` on its
    // own and does not stop the CPFP pair beside it.
    let child = spend_anchor(&parent, cbs[1], 50_000);
    let stray = Transaction {
        version: Version::TWO,
        ..v3_spend(
            &[OutPoint::new(cbs[2], 0)],
            vec![pay_true(COINBASE_SAT - 10_000), pay_true(0)],
        )
    };
    let rows = block_on_test(
        hub.submit_package_rpc_eval_async(vec![parent.clone(), child.clone(), stray], true),
    )
    .rows;
    assert!(rows[0].result.is_ok(), "{rows:?}");
    assert!(rows[1].result.is_ok(), "{rows:?}");
    assert!(
        matches!(rows[2].result, Err(AcceptError::Policy("dust"))),
        "{rows:?}"
    );
    assert!(
        rows[..2]
            .iter()
            .all(|r| r.fee_with.as_ref().is_some_and(|ids| ids.len() == 2)),
        "the anchor clears inside the package remainder, got {rows:?}"
    );
    assert!(hub.try_contains(&parent.compute_txid()));
    assert!(hub.try_contains(&child.compute_txid()));
}

/// Other threads that use the pool lock while a package is answered do
/// not turn an admitted member into "mempool full", whether it was admitted
/// alone or with its package.
#[test]
fn submit_package_waits_for_a_busy_pool() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(30);
    struct StopOnDrop<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for StopOnDrop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let stop = std::sync::atomic::AtomicBool::new(false);
    let started = std::sync::Barrier::new(5);
    std::thread::scope(|s| {
        // A failed submit still ends the threads, so the scope can close.
        let _stop = StopOnDrop(&stop);
        for _ in 0..4 {
            s.spawn(|| {
                started.wait();
                // The lock may prefer writers for as long as they come, and
                // the submit reads. The deadline lets it in.
                let until = std::time::Instant::now() + Duration::from_secs(2);
                while !stop.load(Ordering::Relaxed) && std::time::Instant::now() < until {
                    drop(hub.lock_write());
                }
            });
        }
        started.wait();
        let rows: Vec<_> = cbs[..24]
            .chunks(3)
            .flat_map(|cbs| {
                let alone = spend_true(cbs[0], 10_000, op_true_script());
                let parent = zero_fee_anchor(cbs[1]);
                let child = spend_anchor(&parent, cbs[2], 50_000);
                [vec![alone], vec![parent, child]]
            })
            .flat_map(|txs| block_on_test(hub.submit_package_rpc_eval_async(txs, true)).rows)
            .collect();
        assert!(rows.iter().all(|r| r.result.is_ok()), "{rows:?}");
    });
}

/// A package that replaces an anchor pair and then fails puts the pair back.
/// Restoring the 0-fee parent must not bounce it as dust.
#[test]
fn failed_package_restores_the_anchor_pair_it_replaced() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);

    let parent = zero_fee_anchor(cbs[3]);
    let child = spend_anchor(&parent, cbs[4], 50_000);
    let rows =
        block_on_test(hub.submit_package_rpc_eval_async(vec![parent.clone(), child.clone()], true))
            .rows;
    assert!(rows.iter().all(|r| r.result.is_ok()), "{rows:?}");

    let replacer = v3_spend(
        &[OutPoint::new(cbs[3], 0)],
        vec![pay_true(COINBASE_SAT - 200_000)],
    );
    let bad_child = v3_spend(
        &[OutPoint::new(replacer.compute_txid(), 0)],
        vec![pay_true(COINBASE_SAT - 300_000), pay_true(0)],
    );
    let err = block_on_test(hub.accept_package_async(vec![replacer.clone(), bad_child]))
        .expect_err("the second member is dust")
        .error;
    assert!(matches!(err, AcceptError::Policy("dust")), "{err:?}");
    assert!(!hub.try_contains(&replacer.compute_txid()));
    assert!(hub.try_contains(&parent.compute_txid()), "parent restored");
    assert!(hub.try_contains(&child.compute_txid()), "child restored");
}

/// Submit a peer-originated transaction through the single production async
/// relay path (`accept_tx_from_async`).
fn peer_tx(
    hub: &Arc<MempoolHub>,
    tx: &Transaction,
    peer: u64,
) -> Result<rbitcoin_mempool::AcceptResult, AcceptError> {
    block_on(hub.accept_tx_from_async(tx.clone(), TxOrigin::Relay(Some(peer))))
}

/// Anchor 1p1c under static and raised rolling floors, dust-child filtering,
/// bounded candidate retry on bad children, non-fee parent refusal, and
/// package-hash caching until the next block.
#[test]
fn peer_anchor_1p1c_floors_dust_retry_and_block_reset() {
    let (_store, q, cbs) = pad_cbs(12);
    let (_mp_dir, hub) = open_relay_hub(Arc::clone(&q));

    // 1. Static floor: parent-first -> child parks -> same-peer resend admits;
    //    dust-skipping child filtered; free spenders from peer 9 cannot interfere.
    let p0 = zero_fee_anchor(cbs[0]);
    let c0 = spend_anchor(&p0, cbs[1], 50_000);
    assert!(matches!(
        peer_tx(&hub, &p0, 7),
        Err(AcceptError::Policy("min relay fee"))
    ));
    assert!(matches!(
        peer_tx(&hub, &c0, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(&hub, &p0, 7).expect("same-peer resend admits anchor 1p1c");
    assert!(hub.contains(&p0.compute_txid()) && hub.contains(&c0.compute_txid()));

    let p1 = zero_fee_anchor(cbs[2]);
    let skips = v3_spend(
        &[OutPoint::new(p1.compute_txid(), 0)],
        vec![pay_true(COINBASE_SAT - 50_000)],
    );
    let spends = spend_anchor(&p1, cbs[3], 50_000);
    assert!(matches!(
        peer_tx(&hub, &skips, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    for h in 1..=4 {
        let free = Transaction {
            lock_time: LockTime::from_height(h).unwrap(),
            ..v3_spend(&[OutPoint::new(p1.compute_txid(), 1)], vec![pay_true(0)])
        };
        assert!(matches!(
            peer_tx(&hub, &free, 9),
            Err(AcceptError::Orphaned { .. })
        ));
    }
    assert!(matches!(
        peer_tx(&hub, &spends, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    let r = peer_tx(&hub, &p1, 7).expect("dust-spending same-peer child admits");
    assert_eq!(r.txid, p1.compute_txid());
    assert!(hub.contains(&spends.compute_txid()) && !hub.contains(&skips.compute_txid()));

    assert_anchor_bounded_retry_and_non_fee(&hub, &cbs[4..8]);
    assert_anchor_rolling_floor_and_block_reset(&q, &cbs[8..12]);
}

fn assert_anchor_bounded_retry_and_non_fee(hub: &Arc<MempoolHub>, cbs: &[Txid]) {
    // 2. Bounded candidate retry: 2 bad dust children from peer 7 fail and are dropped
    //    within the same parent delivery (MAX_1P1C_CANDIDATES_PER_PARENT = 3), reaching
    //    the valid older child; non-fee (non-final) parent does not lift into 1p1c.
    let p2 = zero_fee_anchor(cbs[0]);
    let good_c = spend_anchor(&p2, cbs[1], 50_000);
    assert!(matches!(
        peer_tx(hub, &good_c, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    for fee in 1..=2u64 {
        let mut bad = spend_anchor(&p2, cbs[1], 50_000 + fee);
        bad.output.push(pay_true(0));
        assert!(matches!(
            peer_tx(hub, &bad, 7),
            Err(AcceptError::Orphaned { .. })
        ));
    }
    peer_tx(hub, &p2, 7).expect("bounded retry skips 2 invalid newer children and admits good");
    assert!(hub.contains(&good_c.compute_txid()));

    let mut locked = zero_fee_anchor(cbs[2]);
    locked.output[0].value = Amount::from_sat(COINBASE_SAT - 10_000);
    locked.lock_time = LockTime::from_height(1_000_000).unwrap();
    locked.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    let locked_c = spend_anchor(&locked, cbs[3], 50_000);
    assert!(matches!(
        peer_tx(hub, &locked_c, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    let parked_before = hub.orphan_count();
    let err = peer_tx(hub, &locked, 7).expect_err("non-final");
    assert!(!matches!(
        err,
        AcceptError::Policy("min relay fee") | AcceptError::Policy("mempool min fee")
    ));
    assert!(!hub.contains(&locked.compute_txid()));
    assert_eq!(hub.orphan_count(), parked_before);
}

fn assert_anchor_rolling_floor_and_block_reset(q: &Arc<Query>, cbs: &[Txid]) {
    // 3. Raised rolling floor: paying pair admits; underpaying pair fails and is
    //    remembered by package hash until a new block clears reconsiderable rejects.
    let (_mp_dir2, hub2) = open_relay_hub(Arc::clone(q));
    hub2.lock_write().note_evicted_feerate(5_000);
    let p3 = zero_fee_anchor(cbs[0]);
    let c3 = spend_anchor(&p3, cbs[1], 50_000);
    assert!(matches!(
        peer_tx(&hub2, &c3, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(&hub2, &p3, 7).expect("paying anchor clears raised rolling floor");
    assert!(hub2.contains(&c3.compute_txid()));

    let p4 = zero_fee_anchor(cbs[2]);
    let c4 = spend_anchor(&p4, cbs[3], 50_000);
    hub2.prioritise_tx(c4.compute_txid(), -50_000);
    assert!(matches!(
        peer_tx(&hub2, &c4, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(peer_tx(&hub2, &p4, 7).is_err());
    assert!(hub2.try_reconsiderable_reject(&package_hash(&p4, &c4)));
    assert!(!hub2.try_reconsiderable_reject(&c4.compute_wtxid()));
    assert_eq!(hub2.orphan_count(), 1, "the pair failed, not the child");
    // A net positive delta for the child does not help: the pair stays blocked
    // until the next block clears the cached package hash.
    hub2.prioritise_tx(c4.compute_txid(), 60_000);
    assert!(matches!(
        peer_tx(&hub2, &c4, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(peer_tx(&hub2, &p4, 7).is_err());
    assert!(!hub2.contains(&c4.compute_txid()));
    hub2.note_recent_confirmed(&[]);
    peer_tx(&hub2, &p4, 7).expect("new block clears package hash");
    assert!(hub2.contains(&c4.compute_txid()));
}

#[test]
#[allow(clippy::cognitive_complexity)]
fn submit_package_rpc_admits_cpfp_below_minrelay() {
    let (_store, owned_q, owned_cbs) = pad_cbs(12);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let (_dir, hub) = open_relay_hub(Arc::clone(q));
    let parent = spend_true(cbs[0], 1, op_true_script());
    assert!(
        matches!(
            hub.admit(&parent),
            Err(AcceptError::Policy("min relay fee"))
        ),
        "parent must fail min-relay alone"
    );
    let child = tx_v2(
        vec![tx_in_rbf(parent.compute_txid(), 0)],
        vec![tx_out(
            50_0000_0000 - 1 - 50_000,
            ScriptBuf::from_bytes(vec![0x63]),
        )],
    );
    let unpaid = Transaction {
        output: vec![tx_out(50_0000_0000 - 1, ScriptBuf::from_bytes(vec![0x63]))],
        ..child.clone()
    };
    let missed =
        block_on_test(hub.submit_package_rpc_eval_async(vec![parent.clone(), unpaid], true)).rows;
    assert!(
        missed.iter().all(|r| r.fee_with.is_none()),
        "a remainder that does not land has no package feerate set, got {missed:?}"
    );
    assert!(!hub.try_contains(&parent.compute_txid()));
    let held = block_on_test(
        hub.submit_package_rpc_eval_async(vec![parent.clone(), child.clone()], false),
    )
    .rows;
    assert!(
        held[0].result.is_err(),
        "package_eval off must keep the individual min-relay failure"
    );
    assert!(
        held.iter().all(|r| r.fee_with.is_none()),
        "a disabled package eval has no effective-feerate set"
    );
    assert!(!hub.try_contains(&parent.compute_txid()));
    let rows =
        block_on_test(hub.submit_package_rpc_eval_async(vec![parent.clone(), child.clone()], true))
            .rows;
    assert!(
        rows.iter().all(|r| r.result.is_ok()),
        "below-min-relay parent + paying child must admit, got {rows:?}"
    );
    assert!(
        rows.iter()
            .all(|r| r.fee_with.as_ref().is_some_and(|ids| ids.len() == 2)),
        "package-eval remainder is the effective-feerate set, got {rows:?}"
    );
    assert!(hub.try_contains(&parent.compute_txid()));
    assert!(hub.try_contains(&child.compute_txid()));

    // Child also spends a parent already in the mempool. The package
    // remainder is only the under-fee parent plus the child.
    let sponsor = spend_true(cbs[1], 10_000, op_true_script());
    assert!(hub.admit(&sponsor).is_ok());
    let poor = spend_true(cbs[2], 1, op_true_script());
    assert!(matches!(
        hub.admit(&poor),
        Err(AcceptError::Policy("min relay fee"))
    ));
    let in_val = (50_0000_0000 - 10_000) + (50_0000_0000 - 1);
    let sponsored = tx_v2(
        vec![
            tx_in_rbf(poor.compute_txid(), 0),
            tx_in_rbf(sponsor.compute_txid(), 0),
        ],
        vec![tx_out(in_val - 50_000, ScriptBuf::from_bytes(vec![0x63]))],
    );
    let rows = block_on_test(
        hub.submit_package_rpc_eval_async(vec![poor.clone(), sponsored.clone()], true),
    )
    .rows;
    assert!(
        rows.iter().all(|r| r.result.is_ok()),
        "in-mempool sponsor must not hide the CPFP remainder, got {rows:?}"
    );
    assert!(hub.try_contains(&poor.compute_txid()));
    assert!(hub.try_contains(&sponsored.compute_txid()));
    // Package-eval members must join the same relay-age log as an
    // individual admit, or an inbound peer never INV them (`mempool_limit.py`).
    let at = hub
        .accept_time(&poor.compute_wtxid())
        .expect("package-admitted parent has an accept time");
    assert_eq!(
        hub.accept_time(&sponsored.compute_wtxid()),
        Some(at),
        "package members share one accept time"
    );
    assert!(!hub.tx_inv_due(&poor.compute_wtxid()));
    hub.note_mock_now(at.saturating_add(30));
    assert!(hub.tx_inv_due(&poor.compute_wtxid()));
    assert!(hub.tx_inv_due(&sponsored.compute_wtxid()));

    let heavy = ScriptBuf::from_bytes(vec![0x51; 9_000]);
    let filler = spend_true(cbs[9], 50_000, heavy);
    let paying_parent = spend_true(cbs[10], 50_000, op_true_script());
    let paying_child = spend_vout(
        OutPoint {
            txid: paying_parent.compute_txid(),
            vout: 0,
        },
        paying_parent.output[0].value.to_sat() - 50_000,
    );
    let dir3 = tmp();
    let hub3 = MempoolHub::open_with_weight(&dir3, Arc::clone(q), filler.weight().to_wu()).unwrap();
    hub3.set_relay_enabled(true);
    hub3.admit(&filler).expect("filler");
    {
        let mut g = hub3.lock_write();
        g.max_weight = g.graph.total_weight();
    }
    block_on_test(hub3.accept_package_async(vec![paying_parent.clone(), paying_child.clone()]))
        .expect("package commits");
    assert!(hub3.try_contains(&paying_parent.compute_txid()));
    assert!(hub3.try_contains(&paying_child.compute_txid()));
    assert!(
        !hub3.try_contains(&filler.compute_txid()),
        "the CPFP pair must evict the filler"
    );

    let (_dir4, hub4) = open_relay_hub(Arc::clone(q));
    let parent = spend_true(cbs[3], 1, op_true_script());
    let child = tx_v2(
        vec![tx_in_rbf(parent.compute_txid(), 0)],
        vec![tx_out(
            50_0000_0000 - 1 - 50_000,
            ScriptBuf::from_bytes(vec![0x63]),
        )],
    );
    let mut locked = spend_true(cbs[4], 1_000, op_true_script());
    locked.lock_time = LockTime::from_height(1_000_000).unwrap();
    locked.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    let rows =
        block_on(hub4.submit_package_rpc_eval_async(
            vec![parent.clone(), child.clone(), locked.clone()],
            true,
        ))
        .rows;
    assert!(
        rows[0].result.is_ok() && rows[1].result.is_ok(),
        "retryable remainder must still package-eval, got {rows:?}"
    );
    assert!(
        rows[2].result.is_err(),
        "a non-final sibling is not package-retryable, got {rows:?}"
    );
    assert!(hub4.try_contains(&parent.compute_txid()));
    assert!(hub4.try_contains(&child.compute_txid()));
    assert!(!hub4.try_contains(&locked.compute_txid()));
}

/// A commit that evicts and then returns `mempool full` has already raised
/// the rolling floor. The published atomic is what peers and Electrum read.
#[test]
fn failed_commit_publishes_raised_fee_floor() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    for package in [false, true] {
        let dir = tmp();
        let hub = MempoolHub::open_with_weight(&dir, Arc::clone(q), 50_000).unwrap();
        hub.set_relay_enabled(true);
        // 520-byte pushes stay within the script element cap. Nineteen of
        // them plus a small child exceed a 50_000 WU budget; the parent
        // script is still spendable with an empty signature.
        let mut fat = Vec::with_capacity(10_000);
        for _ in 0..19 {
            fat.push(0x4d);
            fat.extend_from_slice(&520u16.to_le_bytes());
            fat.extend(std::iter::repeat_n(0u8, 520));
            fat.push(0x75);
        }
        fat.push(0x51);
        let parent = spend_true(cbs[0], 100_000, ScriptBuf::from_bytes(fat));
        assert!(
            hub.admit(&parent).is_ok(),
            "package={package}: parent must fit"
        );
        let advertised = hub.fee_floor_sat_kvb();
        let child = tx_v2(
            vec![tx_in_rbf(parent.compute_txid(), 0)],
            vec![tx_out(
                50_0000_0000 - 100_000 - 200_000,
                ScriptBuf::from_bytes(vec![0x51; 9_000]),
            )],
        );
        let err = if package {
            block_on_test(hub.accept_package_async(vec![child.clone()]))
                .map(|_| ())
                .map_err(|r| r.error)
        } else {
            hub.admit(&child).map(|_| ())
        };
        assert!(
            matches!(err, Err(AcceptError::Policy("mempool full"))),
            "package={package}: child must be evicted with its parent, got {err:?}"
        );
        assert!(!hub.try_contains(&child.compute_txid()));
        assert!(
            !hub.try_contains(&parent.compute_txid()),
            "package={package}: parent chunk must have been evicted"
        );
        // The child was never in the pool. Only the parent left it.
        let left: Vec<(Txid, rbitcoin_mempool::RemovalReason)> = hub
            .removed_rows()
            .rows
            .iter()
            .map(|r| (r.txid, r.reason))
            .collect();
        assert_eq!(
            left,
            vec![(
                parent.compute_txid(),
                rbitcoin_mempool::RemovalReason::SizeLimit
            )],
            "package={package}"
        );
        let enforced = hub.lock_read().mempool_min_fee_sat_kvb();
        assert!(
            enforced > advertised,
            "package={package}: eviction must raise the floor ({advertised} -> {enforced})"
        );
        assert_eq!(
            hub.fee_floor_sat_kvb(),
            enforced,
            "package={package}: failed commit must publish the raised floor, still {advertised}"
        );
    }
}

/// Failed replacements keep both an unrelated conflict and a below-floor
/// victim (without recent-rejecting it, leaving orphan_count 0 and relay map intact).
#[test]
fn failed_replacement_keeps_conflict_and_below_floor_victim() {
    let (_store, q, cbs) = pad_cbs(3);
    let spk = op_true_script();

    // 1. Package child evicted with low-fee anchor keeps unrelated conflict.
    let anchor = spend_true(cbs[0], 2_000, fat_anchor_script());
    let victim = spend_true(cbs[1], 3_000, spk.clone());
    let victim_id = victim.compute_txid();
    let budget = anchor.weight().to_wu() + victim.weight().to_wu() + 500;
    let dir = tmp();
    let hub = MempoolHub::open_with_weight(&dir, Arc::clone(&q), budget).unwrap();
    hub.set_relay_enabled(true);
    assert!(hub.admit(&anchor).is_ok(), "anchor fits");
    assert!(hub.admit(&victim).is_ok(), "victim fits");
    let [replacement, child] = package_evicted_with_anchor(&anchor, cbs[1], 60_000, 50_000, budget);
    let replacement_id = replacement.compute_txid();
    let err = block_on_test(hub.accept_package_async(vec![replacement, child]))
        .map(|_| ())
        .map_err(|r| r.error);
    assert!(
        matches!(err, Err(AcceptError::Policy("mempool full"))),
        "replacement must not stay, got {err:?}"
    );
    assert!(!hub.contains(&replacement_id));
    assert!(hub.contains(&victim_id));
    drop(hub);

    // 2. Below-floor conflict stays, is not recent-rejected, and remains relay-indexed.
    let anchor_spk = cheap_anchor_script();
    let anchor_wu = spend_true(cbs[0], 0, anchor_spk.clone()).weight().to_wu();
    let victim_wu = spend_true(cbs[1], 0, spk.clone()).weight().to_wu();
    let budget2 = anchor_wu + victim_wu + 500;
    let dir2 = tmp();
    let hub2 = MempoolHub::open_with_weight(&dir2, q, budget2).unwrap();
    hub2.set_relay_enabled(true);
    let floor = hub2.lock_read().mempool_min_fee_sat_kvb();
    let anchor2 = spend_true(cbs[0], fee_at_least(anchor_wu, floor), anchor_spk);
    let victim_fee = fee_at_least(victim_wu, floor);
    let victim2 = spend_true(cbs[1], victim_fee, spk);
    let victim2_id = victim2.compute_txid();
    let victim_rate = rbitcoin_consensus::policy::fee_rate_sat_per_kvb(victim_fee, victim_wu);
    assert!(hub2.admit(&anchor2).is_ok(), "anchor fits");
    assert!(hub2.admit(&victim2).is_ok(), "victim fits");
    let [replacement2, child2] =
        package_evicted_with_anchor(&anchor2, cbs[1], 80_000, 50_000, budget2);
    let replacement2_id = replacement2.compute_txid();
    let err = block_on_test(hub2.accept_package_async(vec![replacement2, child2]))
        .map(|_| ())
        .map_err(|r| r.error);
    assert!(
        matches!(err, Err(AcceptError::Policy("mempool full"))),
        "replacement must not stay, got {err:?}"
    );
    let enforced = hub2.lock_read().mempool_min_fee_sat_kvb();
    assert!(enforced > victim_rate);
    assert!(!hub2.contains(&replacement2_id));
    assert!(hub2.contains(&victim2_id));
    assert!(!hub2.try_recent_reject(&victim2.compute_wtxid()));
    assert_eq!(hub2.orphan_count(), 0);
    assert!(hub2.relay_indexed(&victim2_id));
}

/// A conflict restored after a failed replacement keeps its accept time
/// in RAM and on disk, so a restart moves neither `getmempoolentry.time`
/// nor its expiry.
#[test]
fn failed_replacement_restore_keeps_accept_time_across_restart() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let anchor = spend_true(cbs[0], 2_000, fat_anchor_script());
    let victim = spend_true(cbs[1], 3_000, op_true_script());
    let victim_id = victim.compute_txid();
    let budget = anchor.weight().to_wu() + victim.weight().to_wu() + 500;
    let dir = tmp();
    let hub = MempoolHub::open_with_weight(&dir, Arc::clone(q), budget).unwrap();
    hub.set_relay_enabled(true);
    let t0 = 1_700_000_000u64;
    hub.note_mock_now(t0);
    hub.admit(&anchor).expect("anchor fits");
    hub.admit(&victim).expect("victim fits");
    hub.note_mock_now(t0 + 600);
    let [replacement, child] = package_evicted_with_anchor(&anchor, cbs[1], 60_000, 50_000, budget);
    let err = block_on_test(hub.accept_package_async(vec![replacement, child]))
        .map(|_| ())
        .map_err(|r| r.error);
    assert!(
        matches!(err, Err(AcceptError::Policy("mempool full"))),
        "got {err:?}"
    );
    assert!(hub.contains(&victim_id), "restored");
    assert_eq!(
        hub.accept_time_txid(&victim_id),
        Some(t0),
        "RAM keeps the original accept time"
    );
    hub.flush().expect("shutdown flush");
    drop(hub);
    let hub2 = MempoolHub::open_with_weight(&dir, Arc::clone(q), budget).unwrap();
    assert!(hub2.contains(&victim_id), "reloaded");
    assert_eq!(
        hub2.accept_time_txid(&victim_id),
        Some(t0),
        "disk keeps the original accept time"
    );
    hub2.set_expiry_hours(1);
    hub2.note_mock_now(t0 + 3600 + 5);
    assert!(
        hub2.expire_stale() >= 1,
        "expiry counts from the original accept"
    );
    assert!(!hub2.contains(&victim_id));
    drop(hub2);
}

/// A conflict set that was only valid as CPFP (parent under min relay,
/// child paying) must come back ancestor-first, not as an orphan.
#[test]
fn failed_replacement_keeps_cpfp_conflict_set() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let spk = op_true_script();
    let anchor_spk = cheap_anchor_script();
    let anchor_wu = spend_true(cbs[0], 0, anchor_spk.clone()).weight().to_wu();
    let (parent, paying) = cpfp_child_sorts_first(cbs[1], &spk);
    assert!(
        paying.compute_txid() < parent.compute_txid(),
        "child txid must sort first so txid order is not ancestor order"
    );
    let parent_id = parent.compute_txid();
    let paying_id = paying.compute_txid();
    let budget = anchor_wu + parent.weight().to_wu() + paying.weight().to_wu() + 500;
    let dir = tmp();
    let hub = MempoolHub::open_with_weight(&dir, Arc::clone(q), budget).unwrap();
    hub.set_relay_enabled(true);
    let floor = hub.lock_read().mempool_min_fee_sat_kvb();
    let anchor = spend_true(cbs[0], fee_at_least(anchor_wu, floor), anchor_spk);
    assert!(hub.admit(&anchor).is_ok(), "anchor fits");
    block_on_test(hub.accept_package_async(vec![parent.clone(), paying.clone()]))
        .expect("CPFP package admits a below-min-relay parent");
    assert!(hub.contains(&parent_id));
    assert!(hub.contains(&paying_id));
    let [replacement, child] = package_evicted_with_anchor(&anchor, cbs[1], 80_000, 50_000, budget);
    let replacement_id = replacement.compute_txid();
    let err = block_on_test(hub.accept_package_async(vec![replacement, child]))
        .map(|_| ())
        .map_err(|r| r.error);
    assert!(
        matches!(err, Err(AcceptError::Policy("mempool full"))),
        "replacement must not stay, got {err:?}"
    );
    assert!(!hub.contains(&replacement_id));
    assert!(hub.contains(&parent_id), "below-min-relay parent must stay");
    assert!(hub.contains(&paying_id), "paying child must stay");
    assert_eq!(
        hub.orphan_count(),
        0,
        "child must not be parked waiting on its parent"
    );
    assert!(!hub.try_recent_reject(&parent.compute_wtxid()));
    assert!(!hub.try_recent_reject(&paying.compute_wtxid()));
    assert!(hub.relay_indexed(&parent_id));
    assert!(hub.relay_indexed(&paying_id));
}

fn cheap_anchor_script() -> ScriptBuf {
    let mut fat = Vec::new();
    for _ in 0..6 {
        fat.push(0x4d);
        fat.extend_from_slice(&520u16.to_le_bytes());
        fat.extend(std::iter::repeat_n(0u8, 520));
        fat.push(0x75);
    }
    fat.push(0x51);
    ScriptBuf::from_bytes(fat)
}

fn fee_at_least(weight: u64, sat_kvb: u64) -> u64 {
    let vsize = weight.div_ceil(4);
    vsize.saturating_mul(sat_kvb).div_ceil(1000).max(1)
}

/// `[replacement, child]`. The replacement spends only the confirmed
/// conflict. The child also spends `anchor`, so evicting that anchor drops
/// the child once their weight exceeds `budget`.
fn package_evicted_with_anchor(
    anchor: &Transaction,
    conflict: Txid,
    repl_fee: u64,
    child_fee: u64,
    budget: u64,
) -> [Transaction; 2] {
    let replacement = spend_true(conflict, repl_fee, op_true_script());
    let held = anchor.weight().to_wu() + replacement.weight().to_wu();
    assert!(
        held <= budget,
        "replacement must fit beside the anchor ({held} > {budget})"
    );
    let input_value = replacement.output[0].value.to_sat() + anchor.output[0].value.to_sat();
    let child = heavier_than(
        OutPoint {
            txid: replacement.compute_txid(),
            vout: 0,
        },
        OutPoint {
            txid: anchor.compute_txid(),
            vout: 0,
        },
        input_value - child_fee,
        budget - held,
    );
    [replacement, child]
}

fn heavier_than(a: OutPoint, b: OutPoint, value: u64, min_wu: u64) -> Transaction {
    let mut n = 64usize;
    loop {
        let tx = two_in_one_out(a, b, value, ScriptBuf::from_bytes(vec![0x51; n]));
        if tx.weight().to_wu() > min_wu {
            return tx;
        }
        n += 32;
        assert!(n < 20_000, "replacement never exceeded the slack");
    }
}

fn two_in_one_out(a: OutPoint, b: OutPoint, value: u64, spk: ScriptBuf) -> Transaction {
    tx_v2(
        vec![tx_in_out_rbf(a), tx_in_out_rbf(b)],
        vec![tx_out(value, spk)],
    )
}

/// Parent fee is 1 sat. Child txid sorts before the parent.
fn cpfp_child_sorts_first(coin: Txid, spk: &ScriptBuf) -> (Transaction, Transaction) {
    for n in 0..10_000u32 {
        let mut parent = spend_true(coin, 1, spk.clone());
        parent.lock_time = LockTime::from_consensus(n);
        let child = spend_vout(
            OutPoint {
                txid: parent.compute_txid(),
                vout: 0,
            },
            parent.output[0].value.to_sat() - 40_000,
        );
        if child.compute_txid() < parent.compute_txid() {
            return (parent, child);
        }
    }
    panic!("no locktime put the child txid first");
}

#[test]
fn submit_package_rpc_cpf_ps_parent_under_mempool_min_fee() {
    let (_store, owned_q, owned_cbs) = pad_cbs(4);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let dir = tmp();
    // One ~36kWU output fits; the second forces eviction and raises the floor.
    let hub = MempoolHub::open_with_weight(&dir, Arc::clone(q), 50_000).unwrap();
    hub.set_relay_enabled(true);
    let heavy = ScriptBuf::from_bytes(vec![0x51; 9_000]);
    let filler = spend_true(cbs[0], 100_000, heavy.clone());
    let bumper = spend_true(cbs[1], 200_000, heavy);
    assert!(
        hub.admit(&filler).is_ok(),
        "filler must enter before the pool is over budget"
    );
    assert!(
        hub.admit(&bumper).is_ok(),
        "higher-fee bumper must evict the filler"
    );
    assert!(
        !hub.try_contains(&filler.compute_txid()),
        "filler must have been evicted"
    );
    let floor = hub.mempool_min_fee_sat_kvb();
    assert!(
        floor > rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB,
        "eviction must raise the dynamic floor, got {floor}"
    );
    let parent = spend_true(cbs[2], 500, op_true_script());
    assert!(
        matches!(
            hub.admit(&parent),
            Err(AcceptError::Policy("mempool min fee"))
        ),
        "parent clears static min relay and fails the dynamic floor, got {:?}",
        hub.admit(&parent)
    );
    let child = tx_v2(
        vec![tx_in_rbf(parent.compute_txid(), 0)],
        vec![tx_out(
            50_0000_0000 - 500 - 50_000,
            ScriptBuf::from_bytes(vec![0x63]),
        )],
    );
    let rows =
        block_on_test(hub.submit_package_rpc_eval_async(vec![parent.clone(), child.clone()], true))
            .rows;
    assert!(
        rows.iter().all(|r| r.result.is_ok()),
        "dynamic-floor parent + paying child must admit, got {rows:?}"
    );
    assert!(hub.try_contains(&parent.compute_txid()));
    assert!(hub.try_contains(&child.compute_txid()));
}

/// A peer 1p1c admit must also promote other orphans waiting on the packaged
/// parent (and the packaged child).
#[test]
fn package_inside_promote_admits_parent_orphans() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(2);
    let spk = op_true_script();
    let half = (50_0000_0000 - 1) / 2;
    let low_parent = tx_v2(
        vec![tx_in_rbf(cbs[0], 0)],
        vec![
            tx_out(half, spk.clone()),
            tx_out(50_0000_0000 - 1 - half, spk.clone()),
        ],
    );
    let sibling = spend_vout(
        OutPoint {
            txid: low_parent.compute_txid(),
            vout: 1,
        },
        50_0000_0000 - 1 - half - 20_000,
    );
    let child = spend_vout(
        OutPoint {
            txid: low_parent.compute_txid(),
            vout: 0,
        },
        half - 40_000,
    );
    assert!(matches!(
        peer_tx(&hub, &sibling, 2),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(matches!(
        peer_tx(&hub, &child, 1),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(&hub, &low_parent, 1).expect("1p1c admits low_parent + child");
    assert!(hub.contains(&low_parent.compute_txid()));
    assert!(hub.contains(&child.compute_txid()));
    assert!(
        hub.contains(&sibling.compute_txid()),
        "orphans of the packaged parent must be promoted"
    );
    assert_eq!(hub.orphan_count(), 0);
}

/// Parked-chain single-frame promotion and mempool pressure orphan/poisoning rules.
#[test]
fn parked_chain_promotion_and_under_pressure_poisoning() {
    let (_store, q, cbs) = pad_cbs(3);
    let (_dir, hub) = open_relay_hub(q);
    let spk = op_true_script();

    // 1. Parked chain admits in one promote frame.
    let mut value = 50_0000_0000 - 10_000;
    let root = spend_true(cbs[0], 10_000, spk.clone());
    let mut parent = root.compute_txid();
    let mut parked = Vec::new();
    for _ in 0..4 {
        value -= 1_000;
        let child = spend_vout(OutPoint::new(parent, 0), value);
        parent = child.compute_txid();
        parked.push(child);
    }
    for child in parked.iter().rev() {
        let err = hub.admit(child).unwrap_err();
        assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    }
    assert_eq!(hub.orphan_count(), parked.len());
    hub.admit(&root).expect("root admits the parked chain");
    assert_eq!(hub.orphan_count(), 0);
    assert!(hub.try_contains(&root.compute_txid()));
    for child in &parked {
        assert!(hub.try_contains(&child.compute_txid()));
    }

    // 2. Min-relay parent refusal, non-lifting child orphaning, and rejected-parent poisoning.
    let low_parent = spend_true(cbs[1], 1, spk.clone());
    assert!(matches!(
        hub.admit(&low_parent),
        Err(AcceptError::Policy("min relay fee"))
    ));
    let low_child = spend_vout(
        OutPoint::new(low_parent.compute_txid(), 0),
        50_0000_0000 - 2,
    );
    let err = hub.admit_from(&low_child, TxOrigin::Relay(Some(7)));
    assert!(matches!(err, Err(AcceptError::Orphaned { .. })), "{err:?}");
    assert!(!hub.contains(&low_child.compute_txid()));
    assert_eq!(hub.orphan_count(), 1);
    let count = hub.orphan_count();

    let heavy = spend_true(cbs[1], 1, ScriptBuf::from_bytes(vec![0x6a; 110_000]));
    assert!(matches!(
        hub.admit(&heavy),
        Err(AcceptError::Policy("tx weight"))
    ));
    assert_eq!(
        heavy.compute_txid().to_byte_array(),
        heavy.compute_wtxid().to_byte_array()
    );
    assert!(hub.try_recent_reject(&heavy.compute_wtxid()));
    let rejected_child = tx_v2(
        vec![
            tx_in_out_rbf(OutPoint::new(heavy.compute_txid(), 0)),
            tx_in_out_rbf(OutPoint::new(Txid::from_byte_array([0x33; 32]), 0)),
        ],
        vec![tx_out(40, spk)],
    );
    assert!(matches!(
        hub.admit(&rejected_child),
        Err(AcceptError::Orphaned { .. })
    ));
    assert_eq!(hub.orphan_count(), count);
    let grandchild = spend_vout(OutPoint::new(rejected_child.compute_txid(), 0), 30);
    let _ = hub.admit(&grandchild);
    assert_eq!(hub.orphan_count(), count);
}

/// Empty hub UTXO misses, fee estimates/bulk table, spent outpoints, and
/// concurrent read APIs under RwLock.
#[test]
fn empty_hub_utxo_miss_fee_estimates_and_concurrent_reads() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("txrelay-empty-reads");
    let provider = QueryUtxoProvider::new(&q);
    assert!(provider
        .get_txout(&OutPoint::new(Txid::from_byte_array([0xcd; 32]), 0))
        .is_none());

    let hub = MempoolHub::open(dir.join("mp"), Arc::new(q)).unwrap();
    for target in [1, 2, 5, 12, 100] {
        assert!(hub.estimate_fee_btc_per_kb(target) < 0.0);
    }
    assert!(hub.spent_outpoints().is_empty());
    assert!(!hub.contains(&Txid::from_byte_array([0u8; 32])));
    assert!(hub.get_tx(&Txid::from_byte_array([0u8; 32])).is_none());
    hub.set_relay_enabled(true);
    assert!(hub.fee_estimates_btc_per_kb().is_empty());

    let handles: Vec<_> = (0..4)
        .map(|_| {
            let h = Arc::clone(&hub);
            std::thread::spawn(move || {
                for _ in 0..32 {
                    let _ = h.live_count();
                    let _ = h.estimate_fee_btc_per_kb(2);
                    let _ = h.fee_estimates_btc_per_kb();
                    let _ = h.fee_histogram();
                    let _ = h.list_live();
                    let _ = h.contains_wtxid(&Wtxid::from_byte_array([0u8; 32]));
                }
            })
        })
        .collect();
    for h in handles {
        h.join().expect("reader");
    }
}

/// Fee history preload is exhausted without scanning an empty chain, and on a
/// 6-block chain reuses already-held heights on subsequent runs.
#[test]
fn fee_history_preload_empty_chain_and_reuses_held_heights() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_query::accept_and_connect_block;

    // 1. Empty chain exhausts without scanning.
    let (_dir, empty_hub) = tiny_hub();
    let stats = empty_hub.backfill_block_fee_history();
    assert_eq!(
        (stats.tip_height, stats.heights_scanned, stats.txstat_bytes),
        (None, 0, 0)
    );
    assert!(stats.history_exhausted);

    // 2. Populated chain scans once and retains heights on repeat.
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("txrelay-feehist");
    let params = ChainParams::regtest();
    let genesis = regtest_genesis();
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        5,
        0,
    );
    let hub = MempoolHub::open(dir.join("mp"), Arc::new(q)).unwrap();

    let first = hub.backfill_block_fee_history();
    assert_eq!(
        (
            first.tip_height,
            first.heights_scanned,
            first.retained_heights,
            first.txstat_bytes
        ),
        (Some(5), 6, 0, 6 * 8)
    );
    assert!(first.history_exhausted);

    let again = hub.backfill_block_fee_history();
    assert_eq!(
        (
            again.heights_scanned,
            again.retained_heights,
            again.txstat_bytes,
            again.skipped_heights
        ),
        (6, 6, first.txstat_bytes, first.skipped_heights)
    );
    assert!(again.history_exhausted);
}

#[test]
fn fee_history_file_survives_a_restart_and_drops_heights_off_the_chain() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_query::accept_and_connect_block;

    let store_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let params = ChainParams::regtest();
    let genesis = regtest_genesis();
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let (tip, tip_time, _) = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        5,
        0,
    );
    let q = Arc::new(q);
    let mp_dir = tmp();

    let hub = MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    let first = hub.backfill_block_fee_history();
    assert_eq!((first.file_heights, first.retained_heights), (0, 0));
    assert_eq!(first.total_targets, 11);
    assert_eq!(first.ready_targets, 0);
    // a connect after the preload goes to the journal
    rbitcoin_query::pad_empty_from(&q, &params, tip, tip_time, 6, 6, 0);
    hub.note_block_fee_history(Height(6));
    let journaled = fee_history_file::load(&mp_dir).unwrap().unwrap();
    assert_eq!(
        journaled.journal.len(),
        1,
        "one connect stays in the journal until {COMPACT} connects",
        COMPACT = fee_history_file::COMPACT_EVERY
    );
    for _ in 1..fee_history_file::COMPACT_EVERY {
        hub.note_block_fee_history(Height(6));
    }
    let compacted = fee_history_file::load(&mp_dir).unwrap().unwrap();
    assert!(
        compacted.journal.is_empty(),
        "144 connects rewrite the snapshot and start an empty journal"
    );
    drop(hub);

    let hub = MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    let restart = hub.backfill_block_fee_history();
    assert_eq!(restart.file_heights, 7, "snapshot 0..=5 plus journal 6");
    assert_eq!(restart.retained_heights, 7, "no height read from the chain");
    assert_eq!(restart.txstat_bytes, 7 * 8);
    drop(hub);

    // A journal record for a block the chain does not have (a reorg while
    // down) is dropped with everything above the newest hash on the chain.
    let mut journal = std::fs::OpenOptions::new()
        .append(true)
        .open(mp_dir.join("fee_history.log"))
        .unwrap();
    let orphan = HistoricalFeeBlock {
        p10_sat_kvb: Some(5_000),
        txstat_bytes: 8,
    };
    fee_history_file::append(&mut journal, 7, &orphan, &[9u8; 32]).unwrap();
    drop(journal);
    let hub = MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    let reorged = hub.backfill_block_fee_history();
    assert_eq!(reorged.file_heights, 7);
    assert_eq!(hub.block_p10_history.lock().unwrap().get(7), None);
    drop(hub);
}

#[test]
fn far_horizon_follows_block_history_not_pool_tail() {
    let store_dir = tmp();
    let mp_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let hub = MempoolHub::open(&mp_dir, Arc::new(q)).unwrap();
    hub.set_relay_enabled(true);
    // Too few pairs for any target: no estimate rather than a guess.
    for height in 1..=100 {
        record_fee_sample(&hub, height, 2_000);
    }
    hub.mark_fee_dirty();
    assert!(
        hub.fee_estimates_btc_per_kb().is_empty(),
        "{:?}",
        hub.fee_estimates_btc_per_kb()
    );
    // 2000 pairs for 1008 blocks: 2000 + 144 lookback + 1008 - 1 hurdles.
    for height in 101..=3_200 {
        record_fee_sample(&hub, height, 2_000);
    }
    hub.mark_fee_dirty();
    let bulk = hub.fee_estimates_btc_per_kb();
    let sat = |pairs: &[(u32, f64)], d: u32| {
        pairs
            .iter()
            .find(|(k, _)| *k == d)
            .map(|(_, v)| (*v * 100_000.0).round())
            .unwrap()
    };
    let s1 = sat(&bulk, 1);
    let s144 = sat(&bulk, 144);
    let s504 = sat(&bulk, 504);
    let s1008 = sat(&bulk, 1008);
    assert!(s1 > 0.0, "1 must fall back to history, not empty-pool -1");
    assert!(s144 > 0.0, "144 must use history, not empty-pool -1");
    assert!(s504 > 0.0, "504 must use history, not empty-pool -1");
    assert!(s1008 > 0.0, "1008 must use history, not empty-pool -1");
    assert!(s144 <= s1 + 0.05, "monotone far={s144} near={s1}");
    assert!(s504 <= s144 + 0.05, "monotone 504={s504} 144={s144}");
    let keys: Vec<u32> = bulk.iter().map(|(d, _)| *d).collect();
    let esplora: Vec<u32> = (1..=25).chain([144, 504, 1008]).collect();
    assert_eq!(keys, esplora, "published targets: {keys:?}");
    let knot_sat = |depth: u32| {
        bulk.iter()
            .find(|(d, _)| *d == depth)
            .map(|(_, btc)| (btc * 100_000_000.0).round() as u64)
    };
    let rates: Vec<Option<u64>> = FEE_SNAPSHOT_DEPTHS.iter().copied().map(knot_sat).collect();
    assert!(
        rates.iter().all(Option::is_some),
        "history should define every computed depth via hold: {rates:?}"
    );
    for target in [12u32, 25, 100] {
        let expect =
            fee_at_target_sat_kvb(FEE_SNAPSHOT_DEPTHS, &rates, target).expect("off-knot target");
        let got = hub.estimate_fee_btc_per_kb(target);
        assert!(got >= 0.0, "target {target} insufficient");
        assert_eq!(
            (got * 100_000_000.0).round() as u64,
            expect,
            "target {target}"
        );
    }
    for i in 0..20u32 {
        record_fee_sample(&hub, 3_201 + i, 1_000 + u64::from(i) * 100);
    }
    hub.mark_fee_dirty();
    let bulk = hub.fee_estimates_btc_per_kb();
    let s1 = sat(&bulk, 1);
    let s6 = sat(&bulk, 6);
    let s144 = sat(&bulk, 144);
    assert!(s1 > 0.0 && s6 > 0.0 && s144 > 0.0);
    assert!(
        s1 >= s6 && s6 >= s144,
        "target rates monotone sat/vB n1={s1} n6={s6} n144={s144}"
    );

    let store_dir = tmp();
    let mp_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let hub = MempoolHub::open(&mp_dir, Arc::new(q)).unwrap();
    hub.set_relay_enabled(true);
    for height in 1..=3_200 {
        record_fee_sample(&hub, height, 1);
    }
    hub.mark_fee_dirty();
    let bulk = hub.fee_estimates_btc_per_kb();
    let v144 = bulk
        .iter()
        .find(|(k, _)| *k == 144)
        .map(|(_, v)| *v)
        .unwrap();
    let min_btc = MempoolHub::relay_fee_btc_per_kb();
    assert!(
        v144 + 1e-12 >= min_btc,
        "hist below min-relay must clamp: {v144} min={min_btc}"
    );
}

/// Electrum `estimatefee` and Esplora `/fee-estimates` read these rates.
/// They quote at least the floor this pool admits at, as soon as it rises.
#[test]
fn fee_estimates_follow_the_admission_floor() {
    let store_dir = tmp();
    let mp_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let hub = MempoolHub::open(&mp_dir, Arc::new(q)).unwrap();
    hub.set_relay_enabled(true);
    for height in 1..=2_100 {
        record_fee_sample(&hub, height, 2_000);
    }
    hub.mark_fee_dirty();
    let sat = |btc: f64| (btc * 100_000_000.0).round() as u64;
    assert_eq!(sat(hub.estimate_fee_btc_per_kb(2)), 2_000);
    // A refresh already in flight leaves other requests on the old table.
    hub.fee_refreshing.store(true, Ordering::Release);
    hub.set_min_relay_sat_kvb(5_000);
    assert_eq!(hub.mempool_min_fee_sat_kvb(), 5_000);
    assert_eq!(sat(hub.estimate_fee_btc_per_kb(2)), 5_000);
    let bulk = hub.fee_estimates_btc_per_kb();
    assert_eq!(bulk.len(), 28, "{bulk:?}");
    assert!(bulk.iter().all(|&(_, btc)| sat(btc) == 5_000), "{bulk:?}");
    hub.fee_refreshing.store(false, Ordering::Release);
    hub.mark_fee_dirty();
    assert_eq!(sat(hub.estimate_fee_btc_per_kb(2)), 5_000);
}

/// A package whose child fails after its parent replaced a conflict puts
/// that conflict back, and the pool is near full again. Estimates quote the
/// floor the restored pool enforces.
#[test]
fn fee_estimates_follow_the_floor_after_a_package_rollback() {
    let (_store, q, cbs) = pad_cbs(3);
    let dir = tmp();
    let hub = MempoolHub::open_with_weight(&dir, q, 420_000).unwrap();
    hub.set_relay_enabled(true);
    for height in 1..=2_100 {
        record_fee_sample(&hub, height, 150);
    }
    let victim = spend_true(cbs[0], 10_000, ScriptBuf::from_bytes(vec![0x51; 9_000]));
    hub.admit(&victim).expect("victim");
    let near_full = hub.lock_read().mempool_min_fee_sat_kvb();
    assert!(near_full > 150, "near-full floor {near_full}");
    let replacement = spend_true(cbs[0], 20_000, op_true_script());
    let overspend = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![tx_in_rbf(replacement.compute_txid(), 0)],
        output: vec![TxOut {
            value: replacement.output[0].value + Amount::from_sat(1),
            script_pubkey: op_true_script(),
        }],
    };
    assert!(block_on_test(hub.accept_package_async(vec![replacement, overspend])).is_err());
    assert!(hub.contains(&victim.compute_txid()), "rollback restores it");
    assert_eq!(hub.lock_read().mempool_min_fee_sat_kvb(), near_full);
    hub.mark_fee_dirty();
    let sat = |btc: f64| (btc * 100_000_000.0).round() as u64;
    assert_eq!(sat(hub.estimate_fee_btc_per_kb(2)), near_full);
    let bulk = hub.fee_estimates_btc_per_kb();
    assert!(
        !bulk.is_empty() && bulk.iter().all(|&(_, btc)| sat(btc) == near_full),
        "{bulk:?}"
    );
}

/// Arrivals priced above the flow ladder fill the next blocks at every
/// ladder rate, so flow has no price for the near targets. A pool thinner
/// than one block then quotes block history, or nothing, never min relay
/// and never the ladder top.
#[test]
fn arrivals_above_the_ladder_leave_near_targets_to_history() {
    let (_store, q, cbs) = pad_cbs(3);
    let (_dir, hub) = open_relay_hub(q);
    hub.admit(&spend_true(cbs[0], 1_000, op_true_script()))
        .expect("live stock");
    let vsize = rbitcoin_mempool::BLOCK_WEIGHT_WU / 4;
    for _ in 0..3 {
        hub.note_fee_flow_admit(rbitcoin_mempool::BLOCK_WEIGHT_WU, 2_000 * vsize);
    }
    for target in [1, 2] {
        let btc = hub.estimate_fee_btc_per_kb(target);
        assert!(btc < 0.0, "target {target} without history: {btc}");
    }
    for height in 1..=2_100 {
        record_fee_sample(&hub, height, 2_000);
    }
    hub.mark_fee_dirty();
    for target in [1, 2] {
        let sat = (hub.estimate_fee_btc_per_kb(target) * 100_000_000.0).round() as u64;
        assert_eq!(sat, 2_000, "target {target}");
    }
}

/// Reactor-safe mempool operations run on a Tokio worker without panicking
/// (`accept_tx_from_async`, `try_contains`, empty/parked orphan erase,
/// `orphan_write`, `min_relay_sat_kvb`, and `rebroadcast_unbroadcast`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_worker_mempool_reactor_safety() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    hub.set_min_relay_sat_kvb(250);
    let marked = spend_true(cbs[0], 10_000, op_true_script());
    hub.admit(&marked).expect("admit");
    hub.note_unbroadcast(marked.compute_txid());
    assert!(hub.is_unbroadcast(&marked.compute_txid()));
    let mut announced = hub.subscribe_announces();

    // 1. try_contains, empty erase_orphans_for_peer, min_relay_sat_kvb, rebroadcast stay safe.
    let miss = Txid::from_byte_array([0u8; 32]);
    let h = Arc::clone(&hub);
    let (name, res) = tokio::spawn(async move {
        let name = std::thread::current().name().unwrap_or("").to_string();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let hit = h.try_contains(&miss);
            h.erase_orphans_for_peer(0);
            let rate = h.min_relay_sat_kvb();
            h.rebroadcast_unbroadcast();
            (hit, rate)
        }));
        (name, res)
    })
    .await
    .expect("join worker");
    assert!(name.starts_with("tokio-rt-worker"), "{name:?}");
    assert_eq!(res.expect("no reactor panic"), (false, 250));
    assert_eq!(
        announced.try_recv().expect("rebroadcast announces").txid,
        marked.compute_txid()
    );

    // 2. accept_tx_from_async runs off a single-worker multi-thread reactor on a fresh hub.
    std::thread::spawn(|| {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("1-worker runtime");
        rt.block_on(async {
            let (_dir_async, hub_async) = tiny_hub();
            hub_async.set_relay_enabled(true);
            let r = hub_async
                .accept_tx_from_async(stub_tx(1, 0, Witness::new(), 1), TxOrigin::Relay(None))
                .await;
            assert!(
                matches!(
                    r,
                    Err(AcceptError::Orphaned { .. }) | Err(AcceptError::MissingPrevout(_))
                ),
                "async accept off reactor: {r:?}"
            );
        });
    })
    .join()
    .expect("join 1-worker thread");

    // 3. Parked orphan announcer + erase stay reactor-safe.
    let tx = parked_orphan_tx();
    let wtxid = tx.compute_wtxid();
    assert!(matches!(
        hub.admit_from(&tx, TxOrigin::Relay(Some(4))),
        Err(AcceptError::Orphaned { .. })
    ));
    let h = Arc::clone(&hub);
    let (name, panicked) = tokio::spawn(async move {
        let name = std::thread::current().name().unwrap_or("").to_string();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            assert_eq!(
                h.orphan_write(|g| g.orphanage.add_announcer(&wtxid, 8)),
                Some(true)
            );
            assert_eq!(
                h.orphan_write(|g| g.orphanage.add_announcer(&wtxid, 9)),
                Some(true)
            );
            h.erase_orphans_for_peer(4);
            h.erase_orphans_for_peer(8);
            h.erase_orphans_for_peer(9);
        }));
        (name, panicked)
    })
    .await
    .expect("join worker");
    assert!(name.starts_with("tokio-rt-worker"), "{name:?}");
    assert!(panicked.is_ok(), "{panicked:?}");
}

/// This node's API clients run their admits and tests in one lane: with
/// every lane permit held, a test, a broadcast, a package and a multi-tx
/// `testmempoolaccept` member wait; relay admits do not take the lane. The
/// lane leaves script workers to blocks.
#[test]
fn api_admits_wait_on_their_script_lane() {
    let (_store, _mp_dir, _q, cbs, hub) = pad_relay_hub(6);
    let relayed = spend_true(cbs[0], 1_000, op_true_script());
    let probed = spend_true(cbs[1], 1_000, op_true_script());
    let local = spend_true(cbs[2], 1_000, op_true_script());
    let pkg = spend_true(cbs[3], 1_000, op_true_script());
    let member_tx = spend_true(cbs[4], 1_000, op_true_script());
    let other_member = spend_true(cbs[5], 1_000, op_true_script());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let lane = hub.api_script_lane();
        let all = u32::try_from(rbitcoin_net::tx_relay::api_script_lane_permits()).unwrap();
        let held = lane.acquire_many_owned(all).await.expect("hold the lane");
        tokio::time::timeout(Duration::from_secs(10), hub.accept_tx_async(relayed))
            .await
            .expect("a relay admit does not take the API lane")
            .expect("relay admit");
        let h = Arc::clone(&hub);
        let test = tokio::spawn(async move { h.test_accept_async(probed, None).await });
        let h = Arc::clone(&hub);
        let bcast = tokio::spawn(async move { h.broadcast_local_async(local, None).await });
        let h = Arc::clone(&hub);
        let package = tokio::spawn(async move { h.accept_package_async(vec![pkg]).await });
        let h = Arc::clone(&hub);
        let member = tokio::spawn(async move {
            let rows = h
                .test_accept_rows_async(vec![member_tx, other_member], 0)
                .await;
            let allowed = rows
                .iter()
                .all(|r| matches!(r.verdict, rbitcoin_net::TestAcceptVerdict::Allowed { .. }));
            assert!(allowed, "both members pass");
            Ok::<_, AcceptError>(())
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!test.is_finished(), "a test waits on the API lane");
        assert!(!bcast.is_finished(), "a broadcast waits on the API lane");
        assert!(!package.is_finished(), "a package waits on the API lane");
        assert!(
            !member.is_finished(),
            "a multi-tx testmempoolaccept member waits on the API lane"
        );
        drop(held);
        for done in [
            tokio::time::timeout(Duration::from_secs(10), test)
                .await
                .map(|r| r.unwrap().map(|_| ())),
            tokio::time::timeout(Duration::from_secs(10), bcast)
                .await
                .map(|r| r.unwrap().map(|_| ())),
            tokio::time::timeout(Duration::from_secs(10), package)
                .await
                .map(|r| r.unwrap().map(|_| ()).map_err(|r| r.error)),
            tokio::time::timeout(Duration::from_secs(10), member)
                .await
                .map(|r| r.unwrap().map(|_| ())),
        ] {
            done.expect("finishes once the lane frees")
                .expect("api admit");
        }
    });
}

/// A dropped API test keeps its lane permit until its work ends: the work
/// runs on a task the request cannot cancel, so cancelled requests cannot
/// run more API script work than the lane allows. Every script worker is
/// held briefly, so the test's scripts wait while it holds its lane.
#[test]
fn dropped_test_accept_keeps_its_lane() {
    use rbitcoin_consensus::script_pool;
    use std::sync::{Condvar, Mutex};

    let (_store, _mp_dir, _q, cbs, hub) = pad_relay_hub(1);
    let probed = spend_true(cbs[0], 1_000, op_true_script());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let gate = Arc::new((Mutex::new((0usize, false)), Condvar::new()));
    let workers = script_pool::script_workers();
    for _ in 0..workers {
        let gate = Arc::clone(&gate);
        script_pool::spawn_detached(move || {
            let (lock, cv) = &*gate;
            let mut g = lock.lock().unwrap();
            g.0 += 1;
            cv.notify_all();
            while !g.1 {
                g = cv.wait(g).unwrap();
            }
        });
    }
    let release = || {
        let (lock, cv) = &*gate;
        lock.lock().unwrap().1 = true;
        cv.notify_all();
    };
    {
        let (lock, cv) = &*gate;
        let g = lock.lock().unwrap();
        let (g, timeout) = cv
            .wait_timeout_while(g, Duration::from_secs(5), |g| g.0 < workers)
            .unwrap();
        drop(g);
        if timeout.timed_out() {
            release();
            panic!("the script workers were not all held");
        }
    }
    let lane = hub.api_script_lane();
    let all = lane.available_permits();
    let held = rt.block_on(async {
        let h = Arc::clone(&hub);
        let request = tokio::spawn(async move { h.test_accept_async(probed, None).await });
        let deadline = Instant::now() + Duration::from_secs(5);
        while lane.available_permits() == all && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        request.abort();
        let _ = request.await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        lane.available_permits()
    });
    release();
    assert_eq!(held, all - 1, "the dropped test still holds its lane");
    let deadline = Instant::now() + Duration::from_secs(10);
    while lane.available_permits() < all {
        assert!(Instant::now() < deadline, "the test's work never ended");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A script-bearing admit must finish while the one blocking thread is parked.
#[test]
fn script_admit_finishes_while_the_blocking_pool_is_parked() {
    let (_store, _mp_dir, _q, cbs, hub) = pad_relay_hub(3);
    let spend = spend_true(cbs[0], 1_000, op_true_script());
    let parent = spend_true(cbs[1], 1_000, op_true_script());
    let child = spend_vout(
        OutPoint {
            txid: parent.compute_txid(),
            vout: 0,
        },
        parent.output[0].value.to_sat() - 1_000,
    );
    let probed = spend_true(cbs[2], 1_000, op_true_script());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    rt.spawn(async move {
        tokio::task::spawn_blocking(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
        });
    });
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("pool thread did not park");
    let hub_tx = Arc::clone(&hub);
    let admitted = rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), hub_tx.accept_tx_async(spend)).await
    });
    let hub_pkg = Arc::clone(&hub);
    let packaged = rt.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(10),
            hub_pkg.accept_package_async(vec![parent, child]),
        )
        .await
    });
    let hub_test = Arc::clone(&hub);
    let tested = rt.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(10),
            hub_test.test_accept_async(probed, None),
        )
        .await
    });
    let _ = release_tx.send(());
    let one = admitted
        .expect("accept timed out while the blocking pool was parked")
        .expect("script admit");
    assert!(hub.contains(&one.txid));
    let pkg = packaged
        .expect("package timed out while the blocking pool was parked")
        .expect("script package");
    assert_eq!(pkg.members.len(), 2);
    let row = tested
        .expect("test accept timed out while the blocking pool was parked")
        .expect("script test accept");
    assert!(!hub.contains(&row.txid), "test accept must not admit");
}

/// Package admit runs on a spawned task. That task must still wait for the
/// caller's store-read permit before it reads coins.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn package_admit_waits_on_the_store_budget() {
    let (_store_dir, q, cbs) = pad_cbs(2);
    q.set_api_read_budget(1);
    let budget = q.api_read_budget();
    let (_mp_dir, hub) = open_relay_hub(Arc::clone(&q));
    let parent = spend_true(cbs[0], 1_000, op_true_script());
    let parent_id = parent.compute_txid();
    let child = spend_vout(
        OutPoint {
            txid: parent_id,
            vout: 0,
        },
        parent.output[0].value.to_sat() - 1_000,
    );
    let hold = budget.acquire(rbitcoin_query::ApiSurface::Rpc).await;
    let hub_pkg = Arc::clone(&hub);
    let admit = tokio::spawn(async move {
        rbitcoin_net::with_store_budget(
            hub_pkg.query.api_read_budget(),
            rbitcoin_query::ApiSurface::Electrum,
            hub_pkg.accept_package_async(vec![parent, child]),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !admit.is_finished(),
        "package read coins while the only store permit was held"
    );
    drop(hold);
    let accepted = tokio::time::timeout(Duration::from_secs(5), admit)
        .await
        .expect("package finished")
        .expect("package task")
        .expect("package admit");
    assert_eq!(accepted.members.len(), 2);
    assert!(hub.contains(&parent_id));
}

/// `[parent, child]`. The child also spends a coin nobody has, so it is
/// still an orphan after the parent is admitted.
fn parent_and_two_parent_orphan(cb: Txid) -> (Transaction, Transaction) {
    let parent = spend_true(cb, 10_000, op_true_script());
    let mut child = spend_vout(
        OutPoint::new(parent.compute_txid(), 0),
        parent.output[0].value.to_sat() - 10_000,
    );
    let mut other = child.input[0].clone();
    other.previous_output = OutPoint::new(Txid::from_byte_array([0x31; 32]), 0);
    child.input.push(other);
    (parent, child)
}

/// A promoted orphan still missing another parent stays parked in place under
/// its announcer, with `missing` updated and its claim cleared, on both sync
/// and async admit paths.
#[tokio::test]
async fn promoted_orphan_missing_another_parent_sync_and_async() {
    let (_store, q, cbs) = pad_cbs(12);
    let (mp_sync, mp_async) = (tmp(), tmp());
    let other_parent = BTreeSet::from([Txid::from_byte_array([0x31; 32])]);

    // 1. Sync path.
    let hub = MempoolHub::open(&mp_sync, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let (parent, child) = parent_and_two_parent_orphan(cbs[0]);
    let child_wtxid = child.compute_wtxid();
    assert!(matches!(
        hub.admit_from(&child, TxOrigin::Relay(Some(4))),
        Err(AcceptError::Orphaned { .. })
    ));
    hub.admit(&parent).expect("parent");
    {
        let g = hub.lock_read();
        assert_eq!(g.orphanage.announcers_of(&child_wtxid), vec![4]);
        assert_eq!(g.orphanage.missing_of(&child_wtxid), Some(&other_parent));
        assert!(!g.orphanage.is_in_flight(&child_wtxid));
    }

    // 2. Async path.
    let hub = MempoolHub::open(&mp_async, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let (parent, child) = parent_and_two_parent_orphan(cbs[1]);
    let child_wtxid = child.compute_wtxid();
    assert!(matches!(
        hub.accept_tx_from_async(child.clone(), TxOrigin::Relay(Some(4)))
            .await,
        Err(AcceptError::Orphaned { .. })
    ));
    hub.accept_tx_from_async(parent, TxOrigin::Relay(None))
        .await
        .expect("parent");
    {
        let g = hub.lock_read();
        assert_eq!(g.orphanage.announcers_of(&child_wtxid), vec![4]);
        assert_eq!(g.orphanage.missing_of(&child_wtxid), Some(&other_parent));
        assert!(!g.orphanage.is_in_flight(&child_wtxid));
    }
}

pub(crate) fn parked_orphan_tx() -> Transaction {
    tx_v2(
        vec![tx_in_rbf(Txid::from_byte_array([9u8; 32]), 0)],
        vec![op_true_out(1)],
    )
}

/// A session that ends while the pool is locked still erases its orphans,
/// as Core `EraseForPeer` does. The erase leaves the Tokio worker.
#[test]
fn disconnect_erases_orphans_while_the_pool_is_locked() {
    let (_dir, hub) = tiny_relay_hub();
    let err = hub
        .admit_from(&parked_orphan_tx(), TxOrigin::Relay(Some(4)))
        .unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err}");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .unwrap();
    let reading = hub.lock_read();
    let session = Arc::clone(&hub);
    let name = rt
        .block_on(rt.spawn(async move {
            session.erase_orphans_for_peer(4);
            std::thread::current().name().unwrap_or("").to_string()
        }))
        .expect("session task");
    assert!(name.starts_with("tokio-rt-worker"), "{name:?}");
    drop(reading);
    rt.block_on(rbitcoin_net::reactor::off_pool(|| ()));
    assert_eq!(hub.orphan_count(), 0);
}

/// Prepare resolves coins off the write lock. A stable confirmed view
/// re-reads those coins before the commit takes the lock.
#[test]
fn accept_rechecks_confirmed_input_under_write() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    use rbitcoin_mempool::UtxoProvider;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::thread;

    struct ProbeUtxo<'a> {
        hub: Arc<MempoolHub>,
        inner: QueryUtxoProvider<'a>,
        write_hits: Arc<AtomicU64>,
    }
    impl UtxoProvider for ProbeUtxo<'_> {
        fn note_spender(&self, tx: &Transaction) {
            self.inner.note_spender(tx);
        }
        fn utxo_view_stamp(&self) -> Option<u64> {
            self.inner.utxo_view_stamp()
        }
        fn get_coin(&self, op: &OutPoint) -> Option<rbitcoin_mempool::Coin> {
            let h = Arc::clone(&self.hub);
            let write_held = thread::spawn(move || h.inner.try_read().is_err())
                .join()
                .expect("probe");
            if write_held {
                self.write_hits.fetch_add(1, Ordering::Relaxed);
            }
            self.inner.get_coin(op)
        }
    }

    let (_mp_dir, hub) = open_relay_hub(Arc::clone(q));
    let hits = Arc::new(AtomicU64::new(0));
    let probe = ProbeUtxo {
        hub: Arc::clone(&hub),
        inner: QueryUtxoProvider::new(q.as_ref()),
        write_hits: Arc::clone(&hits),
    };
    let tx = spend_true(cbs[0], 1_000, op_true_script());
    accept_with_custom_utxo(&hub, &tx, &probe, TxOrigin::Relay(None)).expect("accept");
    assert_eq!(
        hits.load(Ordering::Relaxed),
        0,
        "a stable UTXO view re-reads the confirmed input off the write lock"
    );
    hits.store(0, Ordering::Relaxed);
    let held = spend_true(cbs[1], 1_000, ScriptBuf::from_bytes(vec![0x52]));
    let _view = q.store().hold_utxo_view();
    accept_with_custom_utxo(&hub, &held, &probe, TxOrigin::Relay(None))
        .expect("accept while the view is held");
    assert_eq!(
        hits.load(Ordering::Relaxed),
        1,
        "a held UTXO view re-reads the confirmed input under the write lock"
    );
}

#[test]
fn contains_wtxid_during_slow_utxo_prepare() {
    use rbitcoin_mempool::UtxoProvider;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Condvar;
    use std::thread;
    use std::time::{Duration, Instant};

    struct StallUtxo {
        entered: Arc<AtomicBool>,
        release: Arc<(Mutex<bool>, Condvar)>,
    }
    impl UtxoProvider for StallUtxo {
        fn get_coin(&self, _: &OutPoint) -> Option<rbitcoin_mempool::Coin> {
            self.entered.store(true, Ordering::Release);
            let (lock, cv) = &*self.release;
            let mut g = lock.lock().unwrap();
            while !*g {
                g = cv.wait(g).unwrap();
            }
            None
        }
    }

    let store_dir = tmp();
    let mp_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let hub = MempoolHub::open(&mp_dir, Arc::new(q)).unwrap();
    hub.set_relay_enabled(true);
    let entered = Arc::new(AtomicBool::new(false));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let stall = StallUtxo {
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    };
    let tx = tx_v2(
        vec![tx_in_rbf(Txid::from_byte_array([7u8; 32]), 0)],
        vec![op_true_out(1)],
    );
    let h = Arc::clone(&hub);
    let join = thread::spawn(move || {
        let mut stages = rbitcoin_mempool::AcceptStageUs::default();
        let mut lock_us = 0u64;
        let spec = AdmitSpec {
            report_orphans: true,
            fee_delta: rbitcoin_mempool::IncomingDelta::Fixed(0),
            time_prepare_lock: false,
            min_relay: None,
            waive: false,
            sibling_eviction: rbitcoin_mempool::SiblingEviction::On,
            replacement: rbitcoin_mempool::Replacement::Priced,
        };
        h.prepare_admit_only(&tx, &stall, spec, None, &mut stages, &mut lock_us)
    });
    let start = Instant::now();
    while !entered.load(Ordering::Acquire) {
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "UTXO provider never entered"
        );
        thread::yield_now();
    }
    let miss = Wtxid::from_byte_array([0u8; 32]);
    let t_read = Instant::now();
    let _ = hub.contains_wtxid(&miss);
    assert!(
        t_read.elapsed() < Duration::from_millis(200),
        "contains_wtxid blocked on prepare UTXO ({:?})",
        t_read.elapsed()
    );
    {
        let (lock, cv) = &*release;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
    let _ = join.join().expect("accept thread");
}

/// `mempool_tx_snapshot` isolation across concurrent admit, pure staleness check,
/// `Transaction` Arc reuse across refresh/new admit, and live fee-snapshot totals.
#[test]
fn mempool_tx_snapshot_age_reuse_isolation_and_totals() {
    use std::thread;

    // 1. Pure snapshot staleness check.
    let now = Instant::now();
    let max_age = FEE_SNAPSHOT_MAX_AGE;
    let just_under = now - Duration::from_millis(999);
    let one_second = now - max_age;
    assert!(!is_stale(just_under, now, false, max_age));
    assert!(is_stale(one_second, now, false, max_age));
    assert!(is_stale(just_under, now, true, max_age));
    assert!(is_stale(now + Duration::from_secs(1), now, false, max_age));

    // 2. Two live txs, held snapshot isolation across concurrent admit, Arc reuse, and totals.
    let (_store, q, cbs) = pad_cbs(3);
    let (_mp_dir, hub) = open_relay_hub(q);
    let a = spend_true(cbs[0], 1_000, op_true_script());
    let b = spend_true(cbs[1], 2_000, ScriptBuf::from_bytes(vec![0x52]));
    hub.admit(&a).expect("a");
    hub.admit(&b).expect("b");
    let snap = hub.mempool_tx_snapshot();
    assert_eq!(snap.entries().len(), 2);
    for e in snap.entries() {
        assert!(e.fee_sat > 0, "fee");
    }
    let aid = a.compute_txid();
    let bid = b.compute_txid();
    let e1 = snap.get(&aid).expect("a in snap");
    let _ = e1.json.set("keep-a".into());
    let _ = snap.get(&bid).unwrap().json.set("keep-b".into());

    hub.refresh_tx_snapshot();
    let snap_ref = hub.mempool_tx_snapshot();
    let e2 = snap_ref.get(&aid).expect("a in snap_ref");
    assert!(Arc::ptr_eq(&e1.tx, &e2.tx));
    assert_eq!(e2.json.get().map(|s| s.as_ref()), Some("keep-a"));

    let c = spend_true(cbs[2], 3_000, ScriptBuf::from_bytes(vec![0x53]));
    let cid = c.compute_txid();
    let held = Arc::clone(&snap);
    let h2 = Arc::clone(&hub);
    thread::spawn(move || h2.admit(&c))
        .join()
        .unwrap()
        .expect("c");
    assert_eq!(held.entries().len(), 2);
    let snap2 = hub.mempool_tx_snapshot();
    assert_eq!(snap2.entries().len(), 3);
    let e3a = snap2.get(&aid).expect("a still live");
    let e3c = snap2.get(&cid).expect("c in snap2");
    assert!(Arc::ptr_eq(&e2.tx, &e3a.tx));
    assert!(!Arc::ptr_eq(&e3a.tx, &e3c.tx));
    assert_eq!(e3a.json.get().map(|s| s.as_ref()), Some("keep-a"));
    assert_eq!(
        snap2.get(&bid).unwrap().json.get().map(|s| s.as_ref()),
        Some("keep-b")
    );
    assert!(e3c.json.get().is_none());

    // 3. Fee-snapshot live totals match list_live_meta, fee_histogram, and live_adjusted_totals.
    let live = hub.list_live_meta();
    let expect_count = live.len();
    let expect_fee: u64 = live.iter().map(|(_, f, _)| *f).sum();
    let expect_vsize: u64 = live.iter().map(|(_, _, w)| w.saturating_add(3) / 4).sum();
    assert_eq!(
        hub.mempool_live_totals(),
        (expect_count, expect_vsize, expect_fee)
    );
    assert!(expect_count >= 1 && expect_fee > 0);
    assert_eq!(
        hub.fee_histogram().iter().map(|(_, v)| v).sum::<u64>(),
        expect_vsize
    );
    assert_eq!(
        hub.live_adjusted_totals(),
        (expect_count, expect_vsize, expect_fee)
    );
}

/// A non-final tx from the trusted session stays through hub reorg eviction.
/// A local submit of the same shape is rejected and stays out of the pool.
/// The coin is on the chain, so this is `evict_after_reorg`, not a private utxo map.
/// An unmarked tx that a one-block reorg makes non-final leaves with a
/// `reorg` row, or a template would carry it into a `bad-txns-nonfinal` block.
/// Once a reorg takes that coin away, the marked tx leaves.
#[test]
fn trust_peer_reorg_evict_keeps_nonfinal() {
    let (_store, q, cbs) = copy_maturity_pad(3);
    let (_mp, hub) = open_relay_hub(Arc::clone(&q));
    q.set_trust_peer(true);
    let session = 11u64;
    hub.set_trusted_session(Some(session));
    let tip = q.tip_height().unwrap().0;
    let mut tx = spend_true(cbs[0], 1_000, op_true_script());
    tx.lock_time = LockTime::from_height(tip + 10).unwrap();
    tx.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    hub.admit_from(&tx, TxOrigin::Relay(Some(session)))
        .expect("non-final from the trusted session");
    let txid = tx.compute_txid();
    assert!(hub.try_contains(&txid));
    hub.evict_after_reorg();
    assert!(
        hub.try_contains(&txid),
        "reorg eviction must keep a session-warned non-final tx"
    );
    q.set_trust_peer(false);
    hub.evict_after_reorg();
    assert!(
        hub.try_contains(&txid),
        "the keep bit is on the tx, not the process flag"
    );

    let mut local = spend_true(cbs[1], 1_000, ScriptBuf::from_bytes(vec![0x52]));
    local.lock_time = LockTime::from_height(tip + 10).unwrap();
    local.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    let err = hub.admit(&local).unwrap_err();
    assert!(
        matches!(err, AcceptError::NotFinal | AcceptError::Policy(_)),
        "{err}"
    );
    let local_id = local.compute_txid();
    assert!(!hub.try_contains(&local_id));
    hub.evict_after_reorg();
    assert!(
        !hub.try_contains(&local_id),
        "a local non-final tx is not in the pool after the sweep"
    );
    assert!(hub.try_contains(&txid));

    let mut unmarked = spend_true(cbs[2], 1_000, ScriptBuf::from_bytes(vec![0x53]));
    unmarked.lock_time = LockTime::from_height(tip).unwrap();
    unmarked.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    hub.admit(&unmarked).expect("final at tip + 1");
    let unmarked_id = unmarked.compute_txid();
    assert!(!hub.lock_read().trust_kept.contains(&unmarked_id));
    q.disconnect_tip().unwrap();
    hub.evict_after_reorg();
    assert!(
        !hub.try_contains(&unmarked_id),
        "an unmarked tx the lower tip makes non-final must leave"
    );
    let left: BTreeSet<(Txid, rbitcoin_mempool::RemovalReason)> = hub
        .removed_rows()
        .rows
        .iter()
        .map(|r| (r.txid, r.reason))
        .collect();
    assert_eq!(
        left,
        BTreeSet::from([(unmarked_id, rbitcoin_mempool::RemovalReason::Reorg)])
    );
    assert!(
        hub.try_contains(&txid),
        "the mark keeps the non-final tx through the same sweep"
    );

    while q.tip_height().map(|h| h.0).unwrap_or(0) > 0 {
        q.disconnect_tip().unwrap();
    }
    hub.evict_after_reorg();
    assert!(
        !hub.try_contains(&txid),
        "the mark does not keep a tx whose input the reorg took away"
    );
}

/// A BIP68-locked spend and an immature-coinbase spend from the trusted
/// session stay through hub reorg eviction while the reorg leaves them
/// non-final. An unmarked twin of each, valid when admitted, leaves with a
/// `reorg` row once the lower tip makes it non-final or immature.
#[test]
fn trust_peer_reorg_evict_keeps_immature_and_bip68() {
    use rbitcoin_mempool::RemovalReason;
    let (_store, q, cbs) = copy_maturity_pad(3);
    let (_mp, hub) = open_relay_hub(Arc::clone(&q));
    q.set_trust_peer(true);
    let session = 11u64;
    hub.set_trusted_session(Some(session));
    let from_session = TxOrigin::Relay(Some(session));
    let marked = |id: &Txid| hub.lock_read().trust_kept.contains(id);
    let reorg_rows = || -> BTreeSet<(Txid, RemovalReason)> {
        hub.removed_rows()
            .rows
            .iter()
            .map(|r| (r.txid, r.reason))
            .collect()
    };
    let relative_lock = |cb: Txid, blocks: u32| {
        let mut tx = spend_true(cb, 1_000, op_true_script());
        tx.input[0].sequence = Sequence::from_consensus(blocks);
        tx
    };

    assert_eq!(q.tip_height().unwrap().0, 103);
    let locked = relative_lock(cbs[0], 200);
    let err = hub.admit(&locked).unwrap_err();
    assert!(matches!(err, AcceptError::NonBip68Final), "{err}");
    hub.admit_from(&locked, from_session)
        .expect("a BIP68-locked spend from the trusted session");
    let locked_id = locked.compute_txid();
    assert!(marked(&locked_id));
    let locked_twin = relative_lock(cbs[1], 102);
    hub.admit(&locked_twin)
        .expect("the lock on the twin is met at the next block");
    let locked_twin_id = locked_twin.compute_txid();
    assert!(!marked(&locked_twin_id));

    q.disconnect_tip().unwrap();
    hub.evict_after_reorg();
    assert!(
        !hub.try_contains(&locked_twin_id),
        "an unmarked tx the lower tip leaves BIP68-locked must leave"
    );
    assert_eq!(
        reorg_rows(),
        BTreeSet::from([(locked_twin_id, RemovalReason::Reorg)])
    );
    assert!(
        hub.try_contains(&locked_id),
        "the mark keeps the BIP68-locked tx through the same sweep"
    );

    q.disconnect_tip().unwrap();
    let young = ScriptBuf::from_bytes(vec![0x52]);
    let immature = spend_true(cbs[2], 1_000, young.clone());
    let err = hub.admit(&immature).unwrap_err();
    assert!(matches!(err, AcceptError::ImmatureCoinbase), "{err}");
    hub.admit_from(&immature, from_session)
        .expect("an immature coinbase spend from the trusted session");
    let immature_id = immature.compute_txid();
    assert!(marked(&immature_id));
    let immature_twin = spend_true(cbs[1], 1_000, young);
    hub.admit(&immature_twin)
        .expect("the coinbase is mature at the next block");
    let immature_twin_id = immature_twin.compute_txid();
    assert!(!marked(&immature_twin_id));

    q.disconnect_tip().unwrap();
    hub.evict_after_reorg();
    assert!(
        !hub.try_contains(&immature_twin_id),
        "an unmarked spend the lower tip makes immature must leave"
    );
    assert_eq!(
        reorg_rows(),
        BTreeSet::from([
            (locked_twin_id, RemovalReason::Reorg),
            (immature_twin_id, RemovalReason::Reorg),
        ])
    );
    assert!(
        hub.try_contains(&immature_id),
        "the mark keeps the immature coinbase spend through the sweep"
    );
    assert!(
        hub.try_contains(&locked_id),
        "the BIP68-locked tx is still held"
    );
}

/// Flag-off `MempoolHub::open` drops a marked tx and its child. An open with
/// the flag still on keeps both, without a manual discard.
#[test]
fn review_trust_flag_off_open_drops_marked_tree() {
    let (_store, q, cbs) = copy_maturity_pad(3);
    let (mp, hub) = open_relay_hub(Arc::clone(&q));
    q.set_trust_peer(true);
    let session = 11u64;
    hub.set_trusted_session(Some(session));
    let tip = q.tip_height().unwrap().0;
    let mut parent = spend_true(cbs[0], 1_000, op_true_script());
    parent.lock_time = LockTime::from_height(tip + 10).unwrap();
    parent.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    hub.admit_from(&parent, TxOrigin::Relay(Some(session)))
        .expect("non-final from the trusted session");
    let parent_id = parent.compute_txid();
    let child = spend_vout(
        OutPoint {
            txid: parent_id,
            vout: 0,
        },
        parent.output[0].value.to_sat() - 1_000,
    );
    let child_id = child.compute_txid();
    hub.admit(&child).expect("clean child of a marked parent");
    assert!(hub.lock_read().trust_kept.contains(&parent_id));
    assert!(!hub.lock_read().trust_kept.contains(&child_id));
    hub.flush().unwrap();
    drop(hub);

    let kept = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    assert!(
        kept.try_contains(&parent_id),
        "flag-on open dropped the parent"
    );
    assert!(
        kept.try_contains(&child_id),
        "flag-on open dropped the child"
    );
    assert!(kept.lock_read().trust_kept.contains(&parent_id));
    drop(kept);

    q.set_trust_peer(false);
    let off = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    assert!(
        !off.try_contains(&parent_id),
        "flag-off open kept the marked parent"
    );
    assert!(!off.try_contains(&child_id), "flag-off open kept the child");
    assert!(!off.lock_read().trust_kept.contains(&parent_id));
}

/// A non-final or script-invalid orphan announced by the trusted session is
/// admitted when its parent arrives. From any other announcer a non-final tx
/// is refused before it can park, and a script-invalid one is dropped.
#[test]
fn review_trust_orphan_keeps_session_waiver() {
    use bitcoin::WPubkeyHash;

    let (_store, q, cbs) = copy_maturity_pad(3);
    let (_mp, hub) = open_relay_hub(Arc::clone(&q));
    q.set_trust_peer(true);
    let session = 7u64;
    hub.set_trusted_session(Some(session));
    let tip = q.tip_height().unwrap().0;
    let spk = op_true_script();
    let parent = spend_true(cbs[0], 1_000, spk.clone());
    let other_parent = spend_true(cbs[1], 1_000, spk.clone());
    let mut trusted = spend_vout(
        OutPoint {
            txid: parent.compute_txid(),
            vout: 0,
        },
        parent.output[0].value.to_sat() - 1_000,
    );
    trusted.lock_time = LockTime::from_height(tip + 10).unwrap();
    trusted.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    let mut other = spend_vout(
        OutPoint {
            txid: other_parent.compute_txid(),
            vout: 0,
        },
        other_parent.output[0].value.to_sat() - 1_000,
    );
    other.lock_time = LockTime::from_height(tip + 10).unwrap();
    other.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    let parked = hub
        .admit_from(&trusted, TxOrigin::Relay(Some(session)))
        .unwrap_err();
    assert!(matches!(parked, AcceptError::Orphaned { .. }), "{parked}");
    let refused_other = hub
        .admit_from(&other, TxOrigin::Relay(Some(99)))
        .unwrap_err();
    assert!(
        matches!(refused_other, AcceptError::NotFinal),
        "{refused_other}"
    );
    hub.admit(&parent).expect("parent");
    hub.admit(&other_parent).expect("other parent");
    let trusted_id = trusted.compute_txid();
    assert!(
        hub.try_contains(&trusted_id),
        "trusted non-final orphan dropped"
    );
    assert!(hub.lock_read().trust_kept.contains(&trusted_id));
    let other_id = other.compute_txid();
    assert!(!hub.try_contains(&other_id));
    assert!(!hub.lock_read().orphanage.contains(&other_id));

    let wpkh = WPubkeyHash::from_byte_array([0x46; 20]);
    let script_parent = spend_true(cbs[2], 1_000, ScriptBuf::new_p2wpkh(&wpkh));
    let bad = spend_vout(
        OutPoint {
            txid: script_parent.compute_txid(),
            vout: 0,
        },
        script_parent.output[0].value.to_sat() - 1_000,
    );
    let parked_bad = hub
        .admit_from(&bad, TxOrigin::Relay(Some(session)))
        .unwrap_err();
    assert!(
        matches!(parked_bad, AcceptError::Orphaned { .. }),
        "{parked_bad}"
    );
    hub.admit(&script_parent).expect("p2wpkh parent");
    let bad_id = bad.compute_txid();
    assert!(hub.try_contains(&bad_id), "trusted script orphan dropped");
    assert!(hub.lock_read().trust_kept.contains(&bad_id));
}

/// A script failure with no session is rejected even when the mode is on.
/// The same failure from the trusted session stays through reorg eviction.
#[test]
fn trust_peer_admit_from_peer_only() {
    use bitcoin::WPubkeyHash;

    let _log = OFF_POOL_LOG.blocking_lock();
    let (_store, q, cbs) = copy_maturity_pad(3);
    let (_mp, hub) = open_relay_hub(Arc::clone(&q));
    q.set_trust_peer(true);
    let wpkh = WPubkeyHash::from_byte_array([0x44; 20]);
    let parent = spend_true(cbs[0], 1_000, ScriptBuf::new_p2wpkh(&wpkh));
    hub.admit(&parent).expect("fund p2wpkh");
    let parent_value = parent.output[0].value.to_sat();
    let child = tx_v2(
        vec![tx_in_rbf(parent.compute_txid(), 0)],
        vec![op_true_out(parent_value - 1_000)],
    );
    let err = hub.admit(&child).unwrap_err();
    assert!(matches!(err, AcceptError::Script(_)), "{err}");
    assert!(!hub.try_contains(&child.compute_txid()));

    let session = 7u64;
    hub.set_trusted_session(Some(session));
    block_on_test(rbitcoin_net::reactor::off_pool(|| {
        rbitcoin_log::capture_logs(false);
        rbitcoin_log::capture_logs(true);
    }));
    let got = hub
        .admit_from(&child, TxOrigin::Relay(Some(session)))
        .expect("trusted session admits the script fault");
    assert_eq!(got.fee_sat, 1_000);
    let txid = child.compute_txid();
    assert!(hub.try_contains(&txid));
    let on = block_on_test(rbitcoin_net::reactor::off_pool(rbitcoin_log::take_logs))
        .into_iter()
        .map(|(_, line)| line)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        on.contains(&format!("trust-peer: applied tx {txid}:")),
        "{on}"
    );
    hub.evict_after_reorg();
    assert!(
        hub.try_contains(&txid),
        "script admit stays through the sweep"
    );

    let parent2 = spend_true(cbs[1], 1_000, ScriptBuf::new_p2wpkh(&wpkh));
    hub.admit(&parent2).expect("second fund");
    let other = Transaction {
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: parent2.compute_txid(),
                vout: 0,
            },
            ..child.input[0].clone()
        }],
        ..child.clone()
    };
    let other_err = hub
        .admit_from(&other, TxOrigin::Relay(Some(session + 1)))
        .unwrap_err();
    assert!(matches!(other_err, AcceptError::Script(_)), "{other_err}");
    assert!(!hub.try_contains(&other.compute_txid()));
    block_on_test(rbitcoin_net::reactor::off_pool(|| {
        rbitcoin_log::capture_logs(false)
    }));
}

/// Peer relay admit warns and stores a consensus script failure when
/// `--trust-peer` is on. Flag off rejects with no `trust-peer:` line.
#[test]
fn trust_peer_admit_staged_script() {
    use bitcoin::WPubkeyHash;

    let _log = OFF_POOL_LOG.blocking_lock();
    let (_store, q, cbs) = copy_maturity_pad(3);
    let (_mp_dir, hub) = open_relay_hub(Arc::clone(&q));
    let wpkh = WPubkeyHash::from_byte_array([0x44; 20]);
    let fund = spend_true(cbs[0], 1_000, ScriptBuf::new_p2wpkh(&wpkh));
    connect_regtest_block(&q, vec![fund.clone()], 600);
    let op = OutPoint::new(fund.compute_txid(), 0);
    let tx = tx_v2(vec![tx_in_out_rbf(op)], vec![op_true_out(99_000)]);
    block_on_test(rbitcoin_net::reactor::off_pool(|| {
        rbitcoin_log::capture_logs(false);
        rbitcoin_log::capture_logs(true);
    }));
    let off = hub.admit(&tx).unwrap_err();
    assert!(matches!(off, AcceptError::Script(_)), "{off}");
    let off_log = block_on_test(rbitcoin_net::reactor::off_pool(rbitcoin_log::take_logs))
        .into_iter()
        .map(|(_, line)| line)
        .collect::<Vec<_>>()
        .join("\n");
    let txid = tx.compute_txid();
    assert!(
        !off_log
            .lines()
            .any(|line| line.contains("trust-peer:") && line.contains(&txid.to_string())),
        "{off_log}"
    );
    assert!(!hub.try_contains(&txid));

    q.set_trust_peer(true);
    let session = 4u64;
    hub.set_trusted_session(Some(session));
    block_on_test(rbitcoin_net::reactor::off_pool(|| {
        rbitcoin_log::capture_logs(true);
    }));
    let got = hub
        .admit_from(&tx, TxOrigin::Relay(Some(session)))
        .expect("peer admit");
    assert_eq!(got.fee_sat, fund.output[0].value.to_sat() - 99_000);
    assert!(hub.try_contains(&txid));
    let on = block_on_test(rbitcoin_net::reactor::off_pool(rbitcoin_log::take_logs))
        .into_iter()
        .map(|(_, line)| line)
        .collect::<Vec<_>>()
        .join("\n");
    let applied = on
        .lines()
        .find(|line| line.contains(&format!("trust-peer: applied tx {txid}:")));
    assert!(
        applied.is_some_and(|line| line.contains("script verification")),
        "{on}"
    );
    block_on_test(rbitcoin_net::reactor::off_pool(|| {
        rbitcoin_log::capture_logs(false)
    }));
}

/// A script reject already in recent-reject is admitted again from the
/// trusted session. Another peer is still dropped. Dust stays out and
/// does not log `trust-peer:`.
#[test]
fn review_trust_recent_reject_does_not_drop_session_tx() {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;
    use bitcoin::WPubkeyHash;

    use rbitcoin_net::peer::{on_tx, PeerFollowState};
    use rbitcoin_net::peers::{PeerConnType, PeerHub};
    use rbitcoin_net::NetAddr;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    let (_store, q, cbs) = copy_maturity_pad(3);
    let q = match std::sync::Arc::try_unwrap(q) {
        Ok(q) => q,
        Err(_) => panic!("pad query is not shared"),
    };
    let hub = rbitcoin_net::testutil::regtest_hub(q);
    hub.finished_ibd.store(true, Ordering::Release);
    let mp_dir = tmp();
    let mp =
        std::sync::Arc::new(MempoolHub::open(&mp_dir, std::sync::Arc::clone(&hub.query)).unwrap());
    mp.set_relay_enabled(true);
    if hub.attach_mempool(std::sync::Arc::clone(&mp)).is_err() {
        panic!("mempool already attached");
    }
    hub.query.set_trust_peer(true);

    let wpkh = WPubkeyHash::from_byte_array([0x44; 20]);
    let parent = spend_true(cbs[0], 1_000, ScriptBuf::new_p2wpkh(&wpkh));
    mp.admit(&parent).expect("fund p2wpkh");
    let parent_value = parent.output[0].value.to_sat();
    let child = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: parent.compute_txid(),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::from_slice(&[vec![0x01]]),
        }],
        output: vec![op_true_out(parent_value - 1_000)],
    };
    let err = mp.admit(&child).unwrap_err();
    assert!(matches!(err, AcceptError::Script(_)), "{err}");
    let txid = child.compute_txid();
    assert!(!mp.try_contains(&txid));
    assert!(
        mp.try_recent_reject(&child.compute_wtxid()),
        "local script reject must sit in recent-reject"
    );

    let trusted_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 18444);
    let other_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), 18444);
    let peers = PeerHub::new();
    peers.set_trust_peer(Some(NetAddr::from_socket(trusted_addr)), None);
    let ver = |addr: SocketAddr| VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&addr, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let other = peers.register(
        other_addr,
        other_addr,
        &ver(other_addr),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let trusted = peers.register(
        trusted_addr,
        trusted_addr,
        &ver(trusted_addr),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let (out_tx, _out_rx) = peer_out_channel();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut follow = PeerFollowState::new();
        on_tx(&hub, &out_tx, &mut follow, Some(&other), &child)
            .await
            .unwrap();
    });
    assert!(
        !mp.try_contains(&txid),
        "a non-trusted peer must not clear recent-reject"
    );

    rt.block_on(async {
        let mut follow = PeerFollowState::new();
        on_tx(&hub, &out_tx, &mut follow, Some(&trusted), &child)
            .await
            .unwrap();
    });
    assert!(mp.try_contains(&txid), "trusted session re-admits");

    // `on_tx` commits on the blocking pool, so this thread's log buffer
    // cannot see the applied line. The mempool test pins that log.
    let dust = spend_true(cbs[1], 50_0000_0000, op_true_script());
    rt.block_on(async {
        let mut follow = PeerFollowState::new();
        on_tx(&hub, &out_tx, &mut follow, Some(&trusted), &dust)
            .await
            .unwrap();
    });
    assert!(
        !mp.try_contains(&dust.compute_txid()),
        "a policy reject from the trusted session stays out"
    );
}

fn wide_parent_pad() -> (rbitcoin_store::testutil::TempDir, Arc<Query>, Transaction) {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_primitives::Height;
    use rbitcoin_query::accept_and_connect_block;
    let (store, q, cbs) = copy_maturity_pad(3);
    let params = ChainParams::regtest();
    let tip_h = q.tip_height().expect("tip").0;
    let fk = q.tip_header_fk().unwrap().expect("tip header");
    let rec = q.get_header(fk).unwrap();
    let tip = bitcoin::BlockHash::from_byte_array(rec.hash);
    let next = tip_h + 1;
    let spk = op_true_script();
    let mut wide = spend_true(cbs[0], 1_000, spk.clone());
    wide.output = (0..1_000u64)
        .map(|i| tx_out(40_000 + i, spk.clone()))
        .collect();
    let b = rbitcoin_consensus::mine_regtest_paying(
        tip,
        rec.timestamp + 600,
        next,
        spk,
        vec![wide.clone()],
    );
    accept_and_connect_block(&q, &params, Height(next), &b, Milestone::NONE).unwrap();
    q.apply_sh_pending().unwrap();
    (store, q, wide)
}

fn spend_wide(wide: &Transaction, vouts: &[u32]) -> Transaction {
    let spk = op_true_script();
    let total: u64 = vouts
        .iter()
        .map(|&v| wide.output[v as usize].value.to_sat())
        .sum();
    tx_v2(
        vouts
            .iter()
            .map(|&v| tx_in_rbf(wide.compute_txid(), v))
            .collect(),
        vec![tx_out(total - 1_000, spk)],
    )
}

/// A coin lookup decodes the spent output only. The parent has 1,000
/// outputs and the child spends vout 500; a whole-row decode counts 1,000
/// per lookup.
#[test]
fn get_coin_decodes_only_the_spent_output_of_a_wide_parent() {
    let (_store, q, wide) = wide_parent_pad();
    let (_mp, hub) = open_relay_hub(Arc::clone(&q));
    let _ = hub.sample_reset_perf();
    let child = spend_wide(&wide, &[500]);
    let _ = q.store().txs.sample_reset_body_decodes();
    let _ = q.store().txs.sample_reset_outputs_decoded();
    hub.admit(&child).expect("spend of vout 500");
    assert_eq!(
        hub.get_live_meta(&child.compute_txid()).map(|(fee, _)| fee),
        Some(1_000)
    );
    let s = hub.sample_reset_perf();
    assert!(s.get_coin >= 1);
    assert_eq!(q.store().txs.sample_reset_body_decodes(), s.get_coin);
    assert_eq!(
        q.store().txs.sample_reset_outputs_decoded(),
        s.get_coin,
        "one output decoded per coin lookup"
    );
    drop(hub);
}

/// A 1 sat/vB parent and a child that pays the package up are one mining
/// chunk. Fee flow moves that chunk's bucket once, not each member's own rate.
#[test]
fn cpfp_package_meters_the_chunk_once() {
    fn member_rate(fee_sat: u64, weight: u64) -> u64 {
        rbitcoin_mempool::Chunk {
            txids: Vec::new(),
            fee_sat,
            weight,
            equal_feerate_prefix_weight: weight,
        }
        .fee_rate_sat_per_kvb()
    }
    fn positive_buckets(flow: &[f64]) -> Vec<usize> {
        flow.iter()
            .enumerate()
            .filter(|(_, v)| **v > 0.0)
            .map(|(i, _)| i)
            .collect()
    }
    let spk = op_true_script();
    let (_store, q, cbs) = pad_cbs(12);
    let mut parent = spend_true(cbs[0], 1, spk);
    let parent_fee = parent.weight().to_wu().div_ceil(4);
    parent.output[0].value = Amount::from_sat(50_0000_0000 - parent_fee);
    let parent_id = parent.compute_txid();
    let mut child = spend_vout(
        OutPoint {
            txid: parent_id,
            vout: 0,
        },
        1,
    );
    let child_vsize = child.weight().to_wu().div_ceil(4);
    let pkg_fee = parent_fee.saturating_add(child_vsize).saturating_mul(20);
    let child_fee = pkg_fee - parent_fee;
    let parent_value = 50_0000_0000 - parent_fee;
    child.output[0].value = Amount::from_sat(parent_value - child_fee);

    let (_dir, hub) = open_relay_hub(Arc::clone(&q));
    let accepted = block_on_test(hub.accept_package_async(vec![parent.clone(), child.clone()]))
        .expect("package")
        .members;
    assert_eq!(accepted.len(), 2);
    let child_id = child.compute_txid();
    let parent_res = accepted
        .iter()
        .find(|r| r.txid == parent_id)
        .expect("parent result");
    let child_res = accepted
        .iter()
        .find(|r| r.txid == child_id)
        .expect("child result");
    let (chunk_rate, parent_rate, child_rate) = {
        let g = hub.lock_read();
        let cluster = g
            .graph
            .cluster_of(&parent_id)
            .expect("parent is in a cluster");
        let chunk = cluster
            .chunks
            .iter()
            .find(|ch| ch.txids.contains(&parent_id) && ch.txids.contains(&child_id))
            .expect("parent and child are one chunk");
        (
            chunk.fee_rate_sat_per_kvb(),
            member_rate(parent_res.fee_sat, parent_res.weight),
            member_rate(child_res.fee_sat, child_res.weight),
        )
    };
    let chunk_i = rbitcoin_mempool::fee_est::bucket_index(chunk_rate);
    let parent_i = rbitcoin_mempool::fee_est::bucket_index(parent_rate);
    let child_i = rbitcoin_mempool::fee_est::bucket_index(child_rate);
    assert_ne!(
        chunk_i, parent_i,
        "chunk rate {chunk_rate} vs parent {parent_rate}"
    );
    assert_ne!(
        chunk_i, child_i,
        "chunk rate {chunk_rate} vs child {child_rate}"
    );
    let flow = hub.fee_flow.lock().unwrap().admit_wu_s.clone();
    assert_eq!(
        positive_buckets(&flow),
        vec![chunk_i],
        "package must move the chunk bucket once, flow={flow:?}"
    );

    let (_dir, hub) = open_relay_hub(Arc::clone(&q));
    hub.admit(&parent).expect("parent");
    let (after_parent, admitted_before_child) = {
        let flow = hub.fee_flow.lock().unwrap();
        (flow.admit_wu_s.clone(), flow.admitted_wu)
    };
    assert_eq!(
        positive_buckets(&after_parent),
        vec![parent_i],
        "a lone parent is its own chunk"
    );
    hub.admit(&child).expect("child");
    let (after_child, admitted_after_child) = {
        let flow = hub.fee_flow.lock().unwrap();
        (flow.admit_wu_s.clone(), flow.admitted_wu)
    };
    let (chunk_weight, child_weight) = {
        let g = hub.lock_read();
        let chunk_weight = g
            .graph
            .cluster_of(&parent_id)
            .expect("cluster")
            .chunks
            .iter()
            .find(|ch| ch.txids.contains(&parent_id) && ch.txids.contains(&child_id))
            .expect("chunk")
            .weight;
        (chunk_weight, g.graph.adjusted_weight_of(&child_id))
    };
    let added = admitted_after_child - admitted_before_child;
    assert!(
        (added - child_weight as f64).abs() < (added - chunk_weight as f64).abs(),
        "the child sample must be its own weight {child_weight}, not the chunk {chunk_weight}, added={added}"
    );
    let moved = positive_buckets(&after_child);
    assert!(
        moved.contains(&chunk_i),
        "the child must move the chunk bucket, buckets={moved:?}"
    );
    assert!(
        !moved.contains(&child_i),
        "the child must not move its own feerate bucket, buckets={moved:?}"
    );
    assert!(
        after_child[parent_i] <= after_parent[parent_i],
        "the child must not add another sample in the parent bucket"
    );
}

/// Sync 1p1c meters the parent and child once, before it promotes orphans.
///
/// A paying sibling parked on the parent is admitted during that promotion.
/// Its higher feerate pulls the parent into a new chunk and leaves the child
/// at the child's own rate. The 1p1c sample must stay on the pre-sibling
/// chunk rate. Noting the child after the sibling has moved the chunk records
/// the child at that later rate.
#[test]
fn pair_1p1c_meters_the_chunk_before_orphan_promotion() {
    fn rate(fee_sat: u64, weight: u64) -> u64 {
        rbitcoin_mempool::Chunk {
            txids: Vec::new(),
            fee_sat,
            weight,
            equal_feerate_prefix_weight: weight,
        }
        .fee_rate_sat_per_kvb()
    }
    fn positive_buckets(flow: &[f64]) -> Vec<usize> {
        flow.iter()
            .enumerate()
            .filter(|(_, v)| **v > 0.0)
            .map(|(i, _)| i)
            .collect()
    }
    let spk = op_true_script();
    let (_store, q, cbs) = pad_cbs(4);
    let mut parent = spend_true(cbs[0], 0, spk.clone());
    parent.output.push(TxOut {
        value: Amount::ZERO,
        script_pubkey: spk.clone(),
    });
    let parent_vsize = parent.weight().to_wu().div_ceil(4);
    let parent_fee = parent_vsize;
    let total = 50_0000_0000 - parent_fee;
    let v0 = total / 2;
    let v1 = total - v0;
    parent.output[0].value = Amount::from_sat(v0);
    parent.output[1].value = Amount::from_sat(v1);
    let parent_id = parent.compute_txid();

    let mut child = spend_vout(OutPoint::new(parent_id, 1), 1);
    let child_vsize = child.weight().to_wu().div_ceil(4);
    let pkg_fee = parent_vsize.saturating_add(child_vsize).saturating_mul(80);
    let child_fee = pkg_fee - parent_fee;
    child.output[0].value = Amount::from_sat(v1 - child_fee);
    let child_id = child.compute_txid();

    let mut sibling = spend_vout(OutPoint::new(parent_id, 0), 1);
    let sibling_vsize = sibling.weight().to_wu().div_ceil(4);
    let sibling_fee = sibling_vsize.saturating_mul(500);
    sibling.output[0].value = Amount::from_sat(v0 - sibling_fee);
    let sibling_id = sibling.compute_txid();

    let (_dir, hub) = open_relay_hub(Arc::clone(&q));
    hub.set_min_relay_sat_kvb(50_000);
    // Peer 2 parks the higher-paying sibling; peer 1 parks child and then sends
    // parent, so peer 1p1c pairs (parent, child) and meters its chunk before
    // promoting peer 2's sibling.
    assert!(matches!(
        peer_tx(&hub, &sibling, 2),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(matches!(
        peer_tx(&hub, &child, 1),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(&hub, &parent, 1).expect("peer 1p1c admits parent + child");
    assert!(hub.contains(&parent_id));
    assert!(hub.contains(&child_id));
    assert!(
        hub.contains(&sibling_id),
        "the paying sibling is promoted with the parent"
    );

    let (pkg_rate, child_later_rate, sibling_rate) = {
        let g = hub.lock_read();
        let cluster = g.graph.cluster_of(&child_id).expect("child cluster");
        let child_chunk = cluster
            .chunks
            .iter()
            .find(|ch| ch.txids.contains(&child_id))
            .expect("child chunk");
        assert!(
            !child_chunk.txids.contains(&parent_id),
            "the sibling must pull the parent out of the child's chunk, chunks={:?}",
            cluster.chunks
        );
        let sibling_chunk = cluster
            .chunks
            .iter()
            .find(|ch| ch.txids.contains(&sibling_id))
            .expect("sibling chunk");
        let parent_fee = g.graph.get(&parent_id).expect("parent").fee_sat;
        let child_fee = g.graph.get(&child_id).expect("child").fee_sat;
        let pkg_weight = g
            .graph
            .adjusted_weight_of(&parent_id)
            .saturating_add(g.graph.adjusted_weight_of(&child_id));
        (
            rate(parent_fee.saturating_add(child_fee), pkg_weight),
            child_chunk.fee_rate_sat_per_kvb(),
            sibling_chunk.fee_rate_sat_per_kvb(),
        )
    };
    let pkg_i = rbitcoin_mempool::fee_est::bucket_index(pkg_rate);
    let child_i = rbitcoin_mempool::fee_est::bucket_index(child_later_rate);
    let sibling_i = rbitcoin_mempool::fee_est::bucket_index(sibling_rate);
    assert_ne!(
        pkg_i, child_i,
        "pre-sibling chunk {pkg_rate} and the child's later chunk {child_later_rate} share a bucket"
    );
    assert_ne!(
        pkg_i, sibling_i,
        "pre-sibling chunk {pkg_rate} and the sibling chunk {sibling_rate} share a bucket"
    );
    assert_ne!(
        child_i, sibling_i,
        "the child's later chunk {child_later_rate} and the sibling chunk {sibling_rate} share a bucket"
    );
    let flow = hub.fee_flow.lock().unwrap().admit_wu_s.clone();
    let moved = positive_buckets(&flow);
    assert!(
        moved.contains(&pkg_i),
        "1p1c must move the pre-sibling chunk bucket {pkg_i}, buckets={moved:?}"
    );
    assert!(
        !moved.contains(&child_i),
        "1p1c must not meter the child at the rate it has after the sibling moves the chunk, buckets={moved:?}"
    );
}

/// A burst larger than the count bucket queues globally and drains as time
/// advances. A full bucket releases 420 tokens plus the 70 floor. Outbound
/// refills at 2.5x, so after 7 s inbound releases 98 while outbound drains
/// the rest.
#[tokio::test]
async fn inv_bucket_caps_a_burst_and_outbound_drains_faster() {
    use rbitcoin_net::inv_bucket::InvDirection;
    use rbitcoin_primitives::Height;

    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("inv-bucket-burst");
    let hub = std::sync::Arc::new(hub);
    hub.ensure_genesis().unwrap();
    hub.confirm_empty_regtest(101).unwrap();
    let coinbase = hub
        .query
        .reconstruct_block_at_height(Height(1))
        .unwrap()
        .txdata[0]
        .clone();
    let each = coinbase.output[0].value.to_sat() / 2 / 700;
    let spk = op_true_script();
    let fanout = tx_v2(
        vec![tx_in_rbf(coinbase.compute_txid(), 0)],
        (0..700).map(|_| tx_out(each, spk.clone())).collect(),
    );
    hub.mine(1, op_true_script(), vec![fanout.clone()]).unwrap();
    let mp = MempoolHub::open(dir.path().join("pool"), hub.query.clone()).unwrap();
    mp.set_relay_enabled(true);
    mp.note_mock_now(1_000);
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let parent = fanout.compute_txid();
    for vout in 0..700u32 {
        let child = tx_v2(
            vec![tx_in_rbf(parent, vout)],
            vec![tx_out(each - 1_000, spk.clone())],
        );
        mp.accept_tx_async(child).await.expect("child");
    }
    assert_eq!(mp.inv_backlog_len(InvDirection::Inbound), 700);
    assert_eq!(mp.inv_backlog_len(InvDirection::Outbound), 700);

    mp.drain_inv_backlog(1_000_000);
    let (in_cursor, inbound) = mp.take_released_invs(InvDirection::Inbound, 0, usize::MAX);
    let (out_cursor, outbound) = mp.take_released_invs(InvDirection::Outbound, 0, usize::MAX);
    assert_eq!(inbound.len(), 490, "420 tokens overdrawn to the -70 floor");
    assert_eq!(outbound.len(), 490, "outbound shares the count floor");
    assert_eq!(mp.inv_backlog_len(InvDirection::Inbound), 210);
    assert_eq!(mp.inv_backlog_len(InvDirection::Outbound), 210);
    assert_eq!(in_cursor, 490, "inbound read the first 490 releases");
    assert_eq!(out_cursor, 980, "outbound read the next 490 releases");

    mp.drain_inv_backlog(1_007_000);
    let (_, inbound) = mp.take_released_invs(InvDirection::Inbound, in_cursor, usize::MAX);
    let (_, outbound) = mp.take_released_invs(InvDirection::Outbound, out_cursor, usize::MAX);
    assert_eq!(inbound.len(), 98, "14 tx/s * 7 s from the -70 floor");
    assert_eq!(outbound.len(), 210, "35 tx/s * 7 s drains the rest faster");
}

/// Released INV log prunes confirmed front/middle rows, enforces
/// `RELEASED_INV_LOG_CAP`, and advances cursors over pruned gaps and empty logs.
#[tokio::test]
async fn released_inv_log_prunes_dead_rows_caps_and_advances_cursor() {
    use rbitcoin_net::inv_bucket::InvDirection;
    let (_store, q, cbs) = pad_cbs(6);
    let spk = op_true_script();

    // 1. Confirmed front row is pruned and cap is enforced.
    let (_dir1, hub) = open_relay_hub(Arc::clone(&q));
    hub.note_mock_now(1_000);
    let gone = spend_true(cbs[0], 1_000, spk.clone());
    let stay = spend_true(cbs[1], 1_000, spk.clone());
    hub.accept_tx_async(gone.clone()).await.expect("gone");
    hub.accept_tx_async(stay.clone()).await.expect("stay");
    hub.drain_inv_backlog(1_000_000);
    assert_eq!(
        hub.take_released_invs(InvDirection::Inbound, 0, usize::MAX)
            .1
            .len(),
        2
    );
    hub.remove_for_block(&[gone.compute_txid()]);
    hub.drain_inv_backlog(1_000_000);
    assert_eq!(hub.inv_buckets.lock().unwrap().released_inbound.len(), 1);
    let (_, after) = hub.take_released_invs(InvDirection::Inbound, 0, usize::MAX);
    assert_eq!(
        after.iter().map(|(_, _, w)| *w).collect::<Vec<_>>(),
        vec![stay.compute_wtxid()]
    );
    {
        let mut g = hub.inv_buckets.lock().unwrap();
        for _ in 0..(RELEASED_INV_LOG_CAP + 5) {
            g.push_released(
                InvDirection::Inbound,
                stay.compute_txid(),
                stay.compute_wtxid(),
            );
        }
    }
    hub.drain_inv_backlog(1_000_000);
    assert_eq!(
        hub.inv_buckets.lock().unwrap().released_inbound.len(),
        RELEASED_INV_LOG_CAP
    );

    // 2. Dead middle row is skipped cleanly without stalling later live releases.
    let (_dir2, hub) = open_relay_hub(Arc::clone(&q));
    hub.note_mock_now(1_000);
    let txs: Vec<_> = cbs[2..5]
        .iter()
        .map(|cb| spend_true(*cb, 1_000, spk.clone()))
        .collect();
    for tx in &txs {
        hub.accept_tx_async(tx.clone()).await.expect("accept");
    }
    hub.drain_inv_backlog(1_000_000);
    hub.remove_for_block(&[txs[1].compute_txid()]);
    let (last, rows) = hub.take_released_invs(InvDirection::Inbound, 0, usize::MAX);
    assert_eq!(
        rows.iter().map(|(_, _, w)| *w).collect::<Vec<_>>(),
        vec![txs[0].compute_wtxid(), txs[2].compute_wtxid()]
    );
    assert_eq!(last, 3);

    // 3. Cursor behind a pruned gap advances to the gap, and past last release when empty.
    let dir3 = tmp();
    let hub = MempoolHub::open(&dir3, q).unwrap();
    let out = InvDirection::Outbound;
    {
        let mut g = hub.inv_buckets.lock().unwrap();
        g.push_released(
            out,
            Txid::from_byte_array([1; 32]),
            Wtxid::from_byte_array([1; 32]),
        );
        g.push_released(
            out,
            Txid::from_byte_array([2; 32]),
            Wtxid::from_byte_array([2; 32]),
        );
        g.released_outbound.pop_first();
    }
    let (last, rows) = hub.take_released_invs(out, 0, 0);
    assert!(rows.is_empty() && last == 1);
    hub.inv_buckets.lock().unwrap().released_outbound.clear();
    let (last, rows) = hub.take_released_invs(out, 0, usize::MAX);
    assert!(rows.is_empty() && last == 2);
}

/// The size bucket stops a batch one tx past the -50 kB floor. A relay-off
/// session does not resume at 20 kB/s; an outbound one resumes at 50 kB/s.
#[tokio::test]
async fn inv_size_bucket_stops_at_the_floor_and_resumes() {
    use rbitcoin_net::inv_bucket::InvDirection;
    let (_store, q, cbs) = pad_cbs(4);
    let (_dir, hub) = open_relay_hub(q);
    hub.note_mock_now(1_000);
    let spk = op_true_script();
    // ~66 kB: one tx crosses the -50 kB floor from a positive balance.
    let large = tx_v2(
        vec![tx_in_rbf(cbs[0], 0)],
        (0..6_000).map(|_| tx_out(1_000, spk.clone())).collect(),
    );
    let small: Vec<_> = cbs[1..3]
        .iter()
        .map(|cb| spend_true(*cb, 1_000, spk.clone()))
        .collect();
    hub.accept_tx_async(large).await.expect("large");
    for tx in &small {
        hub.accept_tx_async(tx.clone()).await.expect("small");
    }
    assert_eq!(hub.inv_backlog_len(InvDirection::Inbound), 3);
    assert_eq!(hub.inv_backlog_len(InvDirection::Outbound), 3);

    let now = 1_000_000;
    hub.set_inv_tokens(InvDirection::Inbound, 100.0, 1.0);
    hub.set_inv_tokens(InvDirection::Outbound, 100.0, 1.0);
    hub.drain_inv_backlog(now);
    let (in_cursor, inbound) = hub.take_released_invs(InvDirection::Inbound, 0, usize::MAX);
    let (out_cursor, outbound) = hub.take_released_invs(InvDirection::Outbound, 0, usize::MAX);
    assert_eq!(inbound.len(), 1, "the tx that crosses the floor still goes");
    assert_eq!(outbound.len(), 1);
    assert_eq!(hub.inv_backlog_len(InvDirection::Inbound), 2);
    assert_eq!(hub.inv_backlog_len(InvDirection::Outbound), 2);

    hub.drain_inv_backlog(now + 2_000);
    let (in_cursor, inbound) = hub.take_released_invs(InvDirection::Inbound, in_cursor, usize::MAX);
    let (out_cursor, outbound) =
        hub.take_released_invs(InvDirection::Outbound, out_cursor, usize::MAX);
    assert!(
        inbound.is_empty(),
        "20 kB/s has not cleared the floor in 2 s"
    );
    assert_eq!(outbound.len(), 2, "50 kB/s clears it for outbounds");

    hub.drain_inv_backlog(now + 4_000);
    let (_, inbound) = hub.take_released_invs(InvDirection::Inbound, in_cursor, usize::MAX);
    assert_eq!(inbound.len(), 2, "inbound resumes after more time");
    assert_eq!(hub.inv_backlog_len(InvDirection::Outbound), 0);
    let _ = out_cursor;
}

/// A package member that a real admit put in the pool after its own test
/// counts once, through its pool cluster. With `x` and `a` pooled, `[a, b]`
/// makes a cluster of three, not four.
#[test]
fn package_cluster_check_counts_a_member_pooled_since_its_test_once() {
    let (_store, q, cbs) = pad_cbs(3);
    let mp_dir = tmp();
    let hub = MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    let spk = || op_true_script();
    let x = spend_true(cbs[0], 1_000, spk());
    let a = spend_true(x.compute_txid(), 2_000, spk());
    let b = spend_true(a.compute_txid(), 3_000, spk());
    hub.admit(&x).expect("admit x");
    hub.admit(&a).expect("admit a");
    hub.set_cluster_limits(Some(3), None);
    let pkg = [a.clone(), b.clone()];
    assert!(hub.package_clusters_over_cap(&pkg).is_empty());
    hub.set_cluster_limits(Some(2), None);
    assert_eq!(
        hub.package_clusters_over_cap(&pkg),
        std::collections::BTreeSet::from([1])
    );
}

/// The operator restarts a saved pool with lower cluster limits. As in Core's
/// `mempool.dat` load, each tx is taken in mining order if it still fits: a
/// chain keeps its first txs, and a heavy child that does not fit leaves a
/// lighter one beside it. A second restart loads what was kept.
#[test]
fn a_restart_trims_clusters_over_the_lowered_limits() {
    let (_store, q, cbs) = pad_cbs(3);
    let dir = tmp();
    let spk = op_true_script;
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let mut chain = vec![spend_true(cbs[0], 1_000, spk())];
    while chain.len() < 6 {
        let prev = chain.last().unwrap();
        let value = prev.output[0].value.to_sat() - 1_000;
        chain.push(spend_vout(OutPoint::new(prev.compute_txid(), 0), value));
    }
    let half = 25_0000_0000;
    let mut a = spend_true(cbs[1], 0, spk());
    a.output = vec![pay_true(half - 100_000), pay_true(half - 100_000)];
    let a_out = |vout| OutPoint::new(a.compute_txid(), vout);
    let mut heavy = spend_vout(a_out(0), 1_000);
    heavy.output = vec![pay_true(1_000); 200];
    let light = spend_vout(a_out(1), half - 101_000);
    for tx in chain.iter().chain([&a, &heavy, &light]) {
        hub.admit(tx).expect("fits the default limits");
    }
    hub.flush().unwrap();
    drop(hub);

    let kept: std::collections::BTreeSet<Txid> = chain[..4]
        .iter()
        .chain([&a, &light])
        .map(Transaction::compute_txid)
        .collect();
    let live = |hub: &MempoolHub| {
        let g = hub.lock_read();
        g.graph
            .iter()
            .map(|(t, _)| *t)
            .collect::<std::collections::BTreeSet<_>>()
    };
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_cluster_limits(Some(4), Some(1));
    assert_eq!(live(&hub), kept);
    let gone = heavy.compute_txid();
    assert!(!hub.sh_index.lock().unwrap().by_tx.contains_key(&gone));
    hub.flush().unwrap();
    drop(hub);
    let hub = MempoolHub::open(&dir, q).unwrap();
    assert_eq!(live(&hub), kept);
}

/// Neighborhood of `tx_has_bip68_time_lock` and `api_script_lane_permits`.
#[test]
fn bip68_time_lock_and_api_script_lane_neighborhood() {
    let mk = |ver, seq| Transaction {
        version: ver,
        lock_time: LockTime::ZERO,
        input: vec![tx_in_out(OutPoint::null(), Sequence::from_consensus(seq))],
        output: vec![],
    };
    let time = rbitcoin_consensus::SEQUENCE_LOCKTIME_TYPE_FLAG;
    let disable = rbitcoin_consensus::SEQUENCE_LOCKTIME_DISABLE_FLAG;
    assert!(tx_has_bip68_time_lock(&mk(Version::TWO, time)));
    assert!(
        !tx_has_bip68_time_lock(&mk(Version::TWO, 1)),
        "height-form relative lock is not a time lock"
    );
    assert!(!tx_has_bip68_time_lock(&mk(Version::TWO, time | disable)));
    assert!(!tx_has_bip68_time_lock(&mk(Version::ONE, time)));

    let w = rbitcoin_consensus::script_pool::script_workers();
    let n = api_script_lane_permits();
    assert_eq!(n, (w / 2).max(1));
}

#[derive(Clone, Copy)]
enum ReorgAt {
    BeforeSample,
    DuringSample,
}

struct ReorgBeforeCommit<'a, F: Fn()> {
    inner: QueryUtxoProvider<'a>,
    on_reorg: F,
    fired: std::sync::atomic::AtomicBool,
    at: ReorgAt,
}

impl<'a, F: Fn()> ReorgBeforeCommit<'a, F> {
    fn new(q: &'a Query, at: ReorgAt, on_reorg: F) -> Self {
        Self {
            inner: QueryUtxoProvider::new(q),
            on_reorg,
            fired: std::sync::atomic::AtomicBool::new(false),
            at,
        }
    }

    fn fire_once(&self) {
        if !self.fired.swap(true, Ordering::SeqCst) {
            (self.on_reorg)();
        }
    }

    fn did_fire(&self) -> bool {
        self.fired.load(Ordering::SeqCst)
    }
}

impl<F: Fn()> UtxoProvider for ReorgBeforeCommit<'_, F> {
    fn note_spender(&self, tx: &Transaction) {
        self.inner.note_spender(tx);
    }

    fn utxo_view_stamp(&self) -> Option<u64> {
        if matches!(self.at, ReorgAt::BeforeSample) {
            self.fire_once();
        }
        self.inner.utxo_view_stamp()
    }

    fn get_coin(&self, op: &OutPoint) -> Option<Coin> {
        if matches!(self.at, ReorgAt::DuringSample) {
            self.fire_once();
        }
        self.inner.get_coin(op)
    }

    fn chain_prevout(&self, op: &OutPoint) -> ChainPrevout {
        self.inner.chain_prevout(op)
    }
}

fn connect_regtest_block(q: &Query, extra_txs: Vec<Transaction>, ts_bump: u32) {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_query::accept_and_connect_block;
    let params = ChainParams::regtest();
    let tip_h = q.tip_height().expect("tip").0;
    let fk = q.tip_header_fk().unwrap().expect("tip header");
    let rec = q.get_header(fk).unwrap();
    let prev = bitcoin::BlockHash::from_byte_array(rec.hash);
    let next = tip_h + 1;
    let block = rbitcoin_consensus::mine_regtest_paying(
        prev,
        rec.timestamp + ts_bump,
        next,
        op_true_script(),
        extra_txs,
    );
    accept_and_connect_block(q, &params, Height(next), &block, Milestone::NONE).unwrap();
}

/// The node restarts with a saved parent and child, and a block mines the
/// parent while the startup recheck is on it. The parent leaves as confirmed.
/// The child still spends a coin and stays.
#[cfg(debug_assertions)]
#[test]
fn a_block_during_the_startup_recheck_keeps_the_mined_parents_child() {
    let (_store, q, cbs) = copy_maturity_pad(3);
    let parent = spend_true(cbs[0], 9_000, op_true_script());
    let child = spend_vout(
        OutPoint::new(parent.compute_txid(), 0),
        parent.output[0].value.to_sat() - 1_000,
    );
    let loser = spend_true(cbs[1], 5_000, op_true_script());
    let winner = spend_true(cbs[1], 6_000, op_true_script());
    let (dir, hub) = open_relay_hub(Arc::clone(&q));
    for tx in [&parent, &child, &loser] {
        hub.admit(tx).unwrap();
    }
    hub.flush().unwrap();
    drop(hub);

    // The block's rows are still on their way into `tx.head` when the pass
    // reads it, so a tx it does not list may be the one that was mined.
    let drained = q.head_drain_fk();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_between_relay_reads({
        let (q, txs) = (Arc::clone(&q), vec![parent.clone(), winner]);
        move || {
            connect_regtest_block(&q, txs, 600);
            q.head_drain_fk.store(drained, Ordering::Release);
        }
    });
    hub.recheck_loaded();
    assert!(!hub.contains(&parent.compute_txid()), "mined");
    assert!(
        hub.contains(&loser.compute_txid()),
        "a spent input proves nothing until tx.head holds the block"
    );
    q.note_head_drain_fk(q.store().fence_max_connected_fk());
    hub.recheck_loaded();
    assert!(!hub.contains(&loser.compute_txid()), "double-spent");
    assert!(
        hub.contains(&child.compute_txid()),
        "the child of the mined parent is still valid"
    );
    assert!(hub.mempool_loaded());
}

/// A reorg that finishes between prepare and commit must reject transactions
/// that became non-final, immature, or BIP68-locked at the new tip, while
/// still committing transactions that remain valid and updating trusted-session
/// template exclusion from the commit tip.
#[test]
fn reorg_before_commit_rechecks_finality_maturity_and_bip68() {
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = copy_maturity_pad(3);
    let (_mp, hub) = open_relay_hub(Arc::clone(&q));
    let spk = |b: u8| ScriptBuf::from_bytes(vec![b]);
    let in_template = |txid: &Txid| {
        hub.select_block_template(hub.template_budget(0))
            .iter()
            .any(|(_, s)| &s.txid == txid)
    };
    let in_sh_mempool = |script: &ScriptBuf, txid: &Txid| {
        let want = txid.to_byte_array();
        rbitcoin_net::testutil::script_txs(&hub, &script_hash(script.as_bytes()))
            .iter()
            .any(|item| item.txid == want)
    };
    let rollback = || {
        q.disconnect_tip().unwrap();
        hub.evict_after_reorg();
    };
    let assert_rejected_with =
        |tx: &Transaction, at: ReorgAt, expected: AcceptError, on_reorg: &dyn Fn()| {
            let txid = tx.compute_txid();
            let out_spk = &tx.output[0].script_pubkey;
            let utxo = ReorgBeforeCommit::new(q.as_ref(), at, on_reorg);
            let err = accept_with_custom_utxo(&hub, tx, &utxo, TxOrigin::Relay(None)).unwrap_err();
            assert!(utxo.did_fire(), "reorg hook must fire before commit");
            assert_eq!(err, expected);
            assert!(!hub.contains(&txid));
            assert!(!in_template(&txid));
            assert!(!in_sh_mempool(out_spk, &txid));
        };
    let assert_rejected = |tx: &Transaction, at: ReorgAt, expected: AcceptError| {
        assert_rejected_with(tx, at, expected, &rollback);
    };

    connect_regtest_block(&q, Vec::new(), 600);
    assert_eq!(q.tip_height().unwrap().0, 104);

    let mut nonfinal = spend_true(cbs[0], 1_000, spk(0x51));
    nonfinal.lock_time = LockTime::from_height(104).unwrap();
    nonfinal.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    assert_rejected(&nonfinal, ReorgAt::BeforeSample, AcceptError::NotFinal);

    q.set_trust_peer(true);
    let session = 19u64;
    hub.set_trusted_session(Some(session));
    let mut trusted_nf = spend_true(cbs[0], 1_000, spk(0x52));
    trusted_nf.lock_time = LockTime::from_height(103).unwrap();
    trusted_nf.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    let trusted_nf_id = trusted_nf.compute_txid();
    let utxo = ReorgBeforeCommit::new(q.as_ref(), ReorgAt::BeforeSample, rollback);
    accept_with_custom_utxo(&hub, &trusted_nf, &utxo, TxOrigin::Relay(Some(session)))
        .expect("trusted session keeps a tx that became non-final");
    assert!(utxo.did_fire(), "reorg hook must fire before commit");
    assert!(hub.contains(&trusted_nf_id));
    assert!(hub.lock_read().trust_kept.contains(&trusted_nf_id));
    assert!(!in_template(&trusted_nf_id));

    assert_eq!(q.tip_height().unwrap().0, 102);
    let mut trusted_final = spend_true(cbs[1], 1_000, spk(0x53));
    trusted_final.lock_time = LockTime::from_height(103).unwrap();
    trusted_final.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    let trusted_final_id = trusted_final.compute_txid();
    let utxo = ReorgBeforeCommit::new(q.as_ref(), ReorgAt::BeforeSample, || {
        connect_regtest_block(&q, Vec::new(), 600);
    });
    accept_with_custom_utxo(&hub, &trusted_final, &utxo, TxOrigin::Relay(Some(session)))
        .expect("trusted tx that became final before commit");
    assert!(utxo.did_fire(), "reorg hook must fire before commit");
    assert!(hub.contains(&trusted_final_id));
    assert!(!hub.lock_read().trust_kept.contains(&trusted_final_id));
    assert!(in_template(&trusted_final_id));
    q.set_trust_peer(false);
    hub.set_trusted_session(None);
    rollback();
    assert!(!hub.contains(&trusted_final_id));

    assert_eq!(q.tip_height().unwrap().0, 102);
    let immature = spend_true(cbs[2], 1_000, spk(0x54));
    assert_rejected(
        &immature,
        ReorgAt::BeforeSample,
        AcceptError::ImmatureCoinbase,
    );

    assert_eq!(q.tip_height().unwrap().0, 101);
    let mut parent = spend_true(cbs[1], 1_000, spk(0x51));
    let total = parent.output[0].value.to_sat();
    parent.output = vec![
        tx_out(100_000, spk(0x51)),
        tx_out(total - 100_000, spk(0x51)),
    ];
    let parent_id = parent.compute_txid();
    connect_regtest_block(&q, vec![parent.clone()], 600);
    connect_regtest_block(&q, Vec::new(), 600);
    assert_eq!(q.tip_height().unwrap().0, 103);

    let spend_parent = |vout: u32, seq: Sequence, lock_time: LockTime, tag: u8| Transaction {
        version: Version::TWO,
        lock_time,
        input: vec![tx_in(parent_id, vout, seq)],
        output: vec![tx_out(
            parent.output[vout as usize].value.to_sat() - 1_000,
            spk(tag),
        )],
    };

    let bip68_height = spend_parent(0, Sequence::from_consensus(2), LockTime::ZERO, 0x55);
    assert_rejected(
        &bip68_height,
        ReorgAt::DuringSample,
        AcceptError::NonBip68Final,
    );

    connect_regtest_block(&q, Vec::new(), 600);
    let bip68_time = spend_parent(
        0,
        Sequence::from_consensus(rbitcoin_consensus::SEQUENCE_LOCKTIME_TYPE_FLAG | 2),
        LockTime::ZERO,
        0x56,
    );
    assert_rejected(
        &bip68_time,
        ReorgAt::BeforeSample,
        AcceptError::NonBip68Final,
    );

    for _ in 0..6 {
        connect_regtest_block(&q, Vec::new(), 600);
    }
    let height_before = q.tip_height().unwrap().0;
    let fk_before = q.tip_header_fk().unwrap();
    let mtp_before = hub.chain_tip_ctx().mtp;
    let time_nonfinal = spend_parent(
        0,
        Sequence::from_consensus(0xfffffffe),
        LockTime::from_time(mtp_before - 100).unwrap(),
        0x58,
    );
    let replace_same_height_lower_mtp = || {
        for _ in 0..6 {
            q.disconnect_tip().unwrap();
        }
        for _ in 0..6 {
            connect_regtest_block(&q, Vec::new(), 1);
        }
        hub.evict_after_reorg();
    };
    assert_rejected_with(
        &time_nonfinal,
        ReorgAt::BeforeSample,
        AcceptError::NotFinal,
        &replace_same_height_lower_mtp,
    );
    assert_eq!(q.tip_height().unwrap().0, height_before);
    assert_ne!(q.tip_header_fk().unwrap(), fk_before);
    assert!(hub.chain_tip_ctx().mtp < mtp_before);

    connect_regtest_block(&q, Vec::new(), 600);
    let still_final = spend_parent(
        1,
        Sequence::from_consensus(0xfffffffe),
        LockTime::from_height(100).unwrap(),
        0x57,
    );
    let still_final_id = still_final.compute_txid();
    let utxo = ReorgBeforeCommit::new(q.as_ref(), ReorgAt::BeforeSample, rollback);
    accept_with_custom_utxo(&hub, &still_final, &utxo, TxOrigin::Relay(None))
        .expect("still-final tx commits cleanly across rollback");
    assert!(utxo.did_fire(), "reorg hook must fire before commit");
    assert!(hub.contains(&still_final_id));
    assert!(in_template(&still_final_id));
    assert!(in_sh_mempool(
        &still_final.output[0].script_pubkey,
        &still_final_id
    ));
}

/// When a confirmed parent reorgs back into the mempool or re-mines higher
/// before its child commits, stale `chain_coins` metadata must be cleared or
/// refreshed on both the sampled and locked-recheck paths so BIP68 uses the
/// new parent state and durable `vin_aux` drops any stale confirmed `create_fk`.
#[test]
fn reorg_parent_to_mempool_clears_stale_chain_coins_for_bip68() {
    let (_store, q, cbs) = copy_maturity_pad(3);
    let (_mp, hub) = open_relay_hub(Arc::clone(&q));
    let spk = op_true_script();
    let in_template = |txid: &Txid| {
        hub.select_block_template(hub.template_budget(0))
            .iter()
            .any(|(_, s)| &s.txid == txid)
    };

    let mut parent = spend_true(cbs[0], 1_000, spk.clone());
    let total = parent.output[0].value.to_sat();
    parent.output = vec![
        tx_out(100_000, spk.clone()),
        tx_out(total - 100_000, spk.clone()),
    ];
    let parent_id = parent.compute_txid();
    let child_spending = |vout: u32, seq: Sequence, out_spk: ScriptBuf| {
        tx_v2(
            vec![tx_in(parent_id, vout, seq)],
            vec![tx_out(
                parent.output[vout as usize].value.to_sat() - 1_000,
                out_spk,
            )],
        )
    };

    for (at, tag) in [
        (ReorgAt::BeforeSample, 0x52u8),
        (ReorgAt::DuringSample, 0x53u8),
    ] {
        connect_regtest_block(&q, vec![parent.clone()], 600);
        hub.remove_for_block(&[parent_id]);
        assert!(!hub.contains(&parent_id));

        let bip68_child = child_spending(
            0,
            Sequence::from_consensus(1),
            ScriptBuf::from_bytes(vec![tag]),
        );
        let child_id = bip68_child.compute_txid();
        let utxo = ReorgBeforeCommit::new(q.as_ref(), at, || {
            q.disconnect_tip().unwrap();
            connect_regtest_block(&q, Vec::new(), 601);
            assert_eq!(hub.reorg_reaccept(std::slice::from_ref(&parent)), 1);
            hub.evict_after_reorg();
        });
        let err =
            accept_with_custom_utxo(&hub, &bip68_child, &utxo, TxOrigin::Relay(None)).unwrap_err();
        assert!(utxo.did_fire(), "reorg hook must fire before commit");
        assert_eq!(err, AcceptError::NonBip68Final);
        assert!(hub.contains(&parent_id));
        assert!(!hub.contains(&child_id));
        assert!(!in_template(&child_id));
    }

    connect_regtest_block(&q, vec![parent.clone()], 600);
    hub.remove_for_block(&[parent_id]);
    connect_regtest_block(&q, Vec::new(), 600);
    let remined_child = child_spending(
        0,
        Sequence::from_consensus(2),
        ScriptBuf::from_bytes(vec![0x54]),
    );
    let remined_child_id = remined_child.compute_txid();
    let utxo = ReorgBeforeCommit::new(q.as_ref(), ReorgAt::BeforeSample, || {
        q.disconnect_tip().unwrap();
        q.disconnect_tip().unwrap();
        connect_regtest_block(&q, Vec::new(), 601);
        connect_regtest_block(&q, vec![parent.clone()], 600);
        hub.evict_after_reorg();
    });
    let err =
        accept_with_custom_utxo(&hub, &remined_child, &utxo, TxOrigin::Relay(None)).unwrap_err();
    assert!(utxo.did_fire(), "reorg hook must fire before commit");
    assert_eq!(err, AcceptError::NonBip68Final);
    assert!(!hub.contains(&remined_child_id));
    assert!(!in_template(&remined_child_id));

    let unlocked = child_spending(
        1,
        Sequence::ENABLE_RBF_NO_LOCKTIME,
        ScriptBuf::from_bytes(vec![0x55]),
    );
    let unlocked_id = unlocked.compute_txid();
    let utxo = ReorgBeforeCommit::new(q.as_ref(), ReorgAt::BeforeSample, || {
        q.disconnect_tip().unwrap();
        connect_regtest_block(&q, Vec::new(), 601);
        assert_eq!(hub.reorg_reaccept(std::slice::from_ref(&parent)), 1);
        hub.evict_after_reorg();
    });
    accept_with_custom_utxo(&hub, &unlocked, &utxo, TxOrigin::Relay(None))
        .expect("unlocked child commits when confirmed parent returns to mempool");
    assert!(utxo.did_fire(), "reorg hook must fire before commit");
    assert!(hub.contains(&unlocked_id));
    assert!(in_template(&parent_id));
    assert!(in_template(&unlocked_id));
    // Durable vin_aux metadata is persisted on disk and has no separate RPC accessor.
    assert!(
        hub.lock_read().vin_aux(&unlocked_id)[0].create_fk.is_none(),
        "returning parent to mempool must clear stale confirmed create_fk"
    );
}

fn named_tokio_rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .thread_name("tokio-rt-worker")
        .build()
        .unwrap()
}

/// A settle sample returns immediately on a Tokio reactor worker, and waits out
/// an active hold inside a `BlockingRegion`.
#[test]
fn pool_settle_reactor_fast_return_and_blocking_region_wait() {
    let (_dir, mp) = tiny_hub();
    mp.set_settle_wait_max(Duration::from_secs(5));
    let rt = named_tokio_rt();

    // 1. Reactor worker returns immediately with odd (held) generation.
    let hold = mp.template_hold();
    let bg = Arc::clone(&mp);
    let t0 = Instant::now();
    let gen = rt.block_on(async move {
        tokio::spawn(async move { rbitcoin_net::testutil::settle_sample(&bg) })
            .await
            .unwrap()
    });
    assert_eq!(gen % 2, 1);
    assert!(t0.elapsed() < Duration::from_millis(500));

    // 2. BlockingRegion waits until the hold drops and returns even generation.
    let bg = Arc::clone(&mp);
    let (started_tx, started_rx) = std::sync::mpsc::sync_channel(1);
    let join = rt.spawn_blocking(move || {
        let _region = rbitcoin_net::reactor::BlockingRegion::enter();
        started_tx.send(()).unwrap();
        rbitcoin_net::testutil::settle_sample(&bg)
    });
    started_rx.recv().unwrap();
    std::thread::sleep(Duration::from_millis(80));
    assert!(!join.is_finished());
    drop(hold);
    assert_eq!(rt.block_on(join).unwrap() % 2, 0);
}

#[test]
fn orphan_write_skips_the_reactor_when_the_lock_is_busy() {
    let dir = tmp();
    let store_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let mp = Arc::new(MempoolHub::open(&dir, Arc::new(q)).unwrap());
    let (held_tx, held_rx) = std::sync::mpsc::sync_channel(1);
    let (drop_tx, drop_rx) = std::sync::mpsc::sync_channel(1);
    let holder = {
        let mp = Arc::clone(&mp);
        std::thread::spawn(move || {
            let g = mp.lock_write();
            held_tx.send(()).unwrap();
            drop_rx.recv().unwrap();
            drop(g);
        })
    };
    held_rx.recv().unwrap();
    let rt = named_tokio_rt();
    let bg = Arc::clone(&mp);
    let none = rt.block_on(async move {
        tokio::spawn(async move { bg.orphan_write(|_| 1) })
            .await
            .unwrap()
    });
    assert!(
        none.is_none(),
        "a reactor worker must not wait on a held mempool write"
    );
    let bg = Arc::clone(&mp);
    let waited = rt.spawn_blocking(move || {
        let _region = rbitcoin_net::reactor::BlockingRegion::enter();
        bg.orphan_write(|_| 1)
    });
    let off = {
        let mp = Arc::clone(&mp);
        std::thread::spawn(move || mp.orphan_write(|_| 1))
    };
    std::thread::sleep(Duration::from_millis(30));
    drop_tx.send(()).unwrap();
    assert_eq!(rt.block_on(waited).unwrap(), Some(1));
    assert_eq!(off.join().unwrap(), Some(1));
    holder.join().unwrap();
}

#[test]
fn chain_tip_ctx_misses_cache_on_a_same_height_reorg() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("tip-ctx-reorg");
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let a = rbitcoin_consensus::mine_empty_regtest(gen, t0.saturating_add(1), 1);
    let mut b = rbitcoin_consensus::mine_empty_regtest(gen, t0.saturating_add(1_000), 1);
    if b.block_hash() == a.block_hash() {
        b.header.nonce = b.header.nonce.wrapping_add(1);
        rbitcoin_consensus::grind_regtest_pow(&mut b.header);
    }
    hub.accept_block(a.clone()).unwrap();
    let mp = MempoolHub::open(dir.path().join("mp"), Arc::clone(&hub.query)).unwrap();
    let first = mp.chain_tip_ctx();
    assert_eq!(first.height, 1);
    rbitcoin_net::tip_accept::run_on_tip_accept(|| hub.invalidate_block_inner(a.block_hash()))
        .unwrap();
    hub.accept_block(b).unwrap();
    let second = mp.chain_tip_ctx();
    assert_eq!(second.height, 1);
    assert_ne!(
        first.mtp, second.mtp,
        "a same-height reorg must not keep the cached MTP"
    );
    let again = mp.chain_tip_ctx();
    assert_eq!(again.height, second.height);
    assert_eq!(again.mtp, second.mtp);
}

fn txrelay_debug(logs: &[(rbitcoin_log::Level, String)], needle: &str) -> Vec<String> {
    logs.iter()
        .filter(|(l, m)| *l == rbitcoin_log::Level::Debug && m.contains(needle))
        .map(|(_, m)| m.clone())
        .collect()
}

/// A parked child that fails when its parent arrives, and a child of a
/// recently rejected parent, each leave a DEBUG line with the reason.
#[tokio::test]
async fn dropped_orphans_leave_a_debug_line() {
    let _log = OFF_POOL_LOG.lock().await;
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let peer = TxOrigin::Relay(Some(4));
    let parent = spend_true(cbs[11], 10_000, op_true_script());
    let free_child = spend_vout(
        OutPoint::new(parent.compute_txid(), 0),
        parent.output[0].value.to_sat(),
    );
    let err = hub
        .accept_tx_from_async(free_child.clone(), peer)
        .await
        .unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    rbitcoin_log::capture_logs(true);
    let _ = rbitcoin_log::take_logs();
    hub.accept_tx_from_async(parent, peer)
        .await
        .expect("parent");
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(!hub.try_contains(&free_child.compute_txid()));
    let promoted = txrelay_debug(&logs, "not accepted after its parent");
    assert_eq!(promoted.len(), 1, "{logs:?}");
    assert!(promoted[0].starts_with(&format!(
        "txrelay: orphan {} (wtxid={}) not accepted after its parent: ",
        free_child.compute_txid(),
        free_child.compute_wtxid()
    )));

    let rejected = Txid::from_byte_array([0x23; 32]);
    hub.note_recent_reject_txid(rejected);
    let orphan = spend_vout(OutPoint::new(rejected, 0), 1_000);
    rbitcoin_net::reactor::off_pool(|| {
        rbitcoin_log::capture_logs(true);
        let _ = rbitcoin_log::take_logs();
    })
    .await;
    let err = hub
        .accept_tx_from_async(orphan.clone(), peer)
        .await
        .unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    let logs = rbitcoin_net::reactor::off_pool(|| {
        let logs = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        logs
    })
    .await;
    assert_eq!(
        txrelay_debug(&logs, &format!("drop {} ", orphan.compute_txid())),
        vec![format!(
            "txrelay: drop {} (wtxid={}): parent {rejected} was recently rejected",
            orphan.compute_txid(),
            orphan.compute_wtxid()
        )]
    );
    assert!(!hub
        .lock_read()
        .orphanage
        .contains_wtxid(&orphan.compute_wtxid()));
}

/// A node past IBD with a relaying mempool and one registered outbound peer,
/// for the `on_tx` and `on_inv_wtxid` paths.
struct RelayNode {
    hub: rbitcoin_net::chain::ChainHub,
    mp: Arc<MempoolHub>,
    peer: Arc<rbitcoin_net::peers::LivePeer>,
    /// Keeps the sessions registered.
    _peers: Arc<rbitcoin_net::peers::PeerHub>,
    cbs: Vec<Txid>,
    // Drop directories after `hub`, `mp`, and `peer`.
    _store: rbitcoin_store::testutil::TempDir,
    _mp_dir: rbitcoin_store::testutil::TempDir,
}

fn relay_node_with_peer() -> RelayNode {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;

    use rbitcoin_net::peers::{PeerConnType, PeerHub};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    let (store, q, cbs) = copy_maturity_pad(3);
    let q = match Arc::try_unwrap(q) {
        Ok(q) => q,
        Err(_) => panic!("pad query is not shared"),
    };
    let hub = rbitcoin_net::testutil::regtest_hub(q);
    hub.finished_ibd.store(true, Ordering::Release);
    let (mp_dir, mp) = open_relay_hub(Arc::clone(&hub.query));
    if hub.attach_mempool(Arc::clone(&mp)).is_err() {
        panic!("mempool already attached");
    }
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 3)), 18444);
    let ver = VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&addr, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let peers = PeerHub::new();
    // A first session takes id 0, so the logged id is the sender's own.
    let first = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 4)), 18444);
    let _ = peers.register(first, first, &ver, false, PeerConnType::OutboundFullRelay);
    let peer = peers.register(addr, addr, &ver, false, PeerConnType::OutboundFullRelay);
    assert_ne!(peer.id, 0);
    RelayNode {
        _store: store,
        _mp_dir: mp_dir,
        hub,
        mp,
        peer,
        _peers: peers,
        cbs,
    }
}

/// Another peer parks a tree of orphans on one parent. The peer that delivers
/// the parent has its next tx handled before that tree is verified. The whole
/// tree still enters the pool, and so does a spender that arrives just as its
/// own parent does (#1346).
#[test]
fn a_parked_tree_does_not_hold_the_peer_that_delivers_its_parent() {
    use rbitcoin_net::peer::{on_tx, PeerFollowState};
    const KIDS: u32 = 20;
    let RelayNode {
        _store,
        _mp_dir,
        hub,
        mp,
        peer,
        _peers,
        cbs,
    } = relay_node_with_peer();
    let each = COINBASE_SAT / u64::from(KIDS) - 1_000;
    let parent = v2_spend(
        &[OutPoint::new(cbs[0], 0)],
        (0..KIDS).map(|_| pay_true(each)).collect(),
    );
    let mut tree: Vec<Transaction> = (0..KIDS)
        .map(|vout| spend_vout(OutPoint::new(parent.compute_txid(), vout), each - 1_000))
        .collect();
    tree.push(spend_vout(
        OutPoint::new(tree[0].compute_txid(), 0),
        each - 2_000,
    ));
    let late: Vec<Transaction> = tree[1..KIDS as usize]
        .iter()
        .map(|kid| spend_vout(OutPoint::new(kid.compute_txid(), 0), each - 2_000))
        .collect();
    for orphan in &tree {
        let parked = mp.admit_from(orphan, TxOrigin::Relay(Some(peer.id + 1)));
        assert!(
            matches!(parked, Err(AcceptError::Orphaned { .. })),
            "{parked:?}"
        );
    }
    let next = spend_true(cbs[1], 1_000, op_true_script());

    let (out_tx, _out_rx) = peer_out_channel();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut follow = PeerFollowState::new();
        for (i, tx) in [&parent, &next].into_iter().enumerate() {
            on_tx(&hub, &out_tx, &mut follow, Some(&peer), tx)
                .await
                .unwrap();
            assert!(mp.contains(&tx.compute_txid()));
            assert_ne!(mp.orphan_count(), 0, "it waited for the parked tree");
            if i == 0 {
                let inline_other = tree
                    .iter()
                    .filter(|t| mp.contains(&t.compute_txid()))
                    .count();
                assert_eq!(inline_other, 0, "other peer's orphans ran inline");
            }
        }
        for tx in &late {
            on_tx(&hub, &out_tx, &mut follow, Some(&peer), tx)
                .await
                .unwrap();
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while mp.orphan_count() > 0 && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    });
    let stuck = tree.iter().chain(&late);
    let stuck = stuck.filter(|tx| !mp.contains(&tx.compute_txid())).count();
    assert_eq!((stuck, mp.orphan_count()), (0, 0));
}

/// Orphans announced by the same peer that delivers the parent promote inline
/// (across levels, up to the cap) before `on_tx` returns so `send_and_ping` sees
/// them admitted. Excess own orphans, co-announced fee-failed orphans paired by
/// another peer, and other peers' orphans stay deferred to `OrphanTurn::Shared`.
#[test]
fn own_orphans_promote_inline_up_to_cap() {
    use rbitcoin_net::peer::{on_tx, PeerFollowState};
    const CAP_BRANCHES: u32 = 14;
    let RelayNode {
        _store,
        _mp_dir,
        hub,
        mp,
        peer,
        _peers,
        cbs,
    } = relay_node_with_peer();
    let other = peer.id + 1;

    // 1. Mixed parent: `peer` + `other` co-announce low-fee `low_x` while
    //    `other` also parks paying sibling `pay_y` spending both `mixed_parent`
    //    and `low_x`. Inline pass must not drop `low_x` or run `pay_y`.
    let mixed_parent = v2_spend(
        &[OutPoint::new(cbs[0], 0)],
        vec![
            pay_true(COINBASE_SAT / 2),
            pay_true(COINBASE_SAT / 2 - 1_000),
        ],
    );
    let low_x = spend_vout(
        OutPoint::new(mixed_parent.compute_txid(), 0),
        COINBASE_SAT / 2 - 1,
    );
    let pay_y = v2_spend(
        &[
            OutPoint::new(mixed_parent.compute_txid(), 1),
            OutPoint::new(low_x.compute_txid(), 0),
        ],
        vec![pay_true(COINBASE_SAT - 10_000)],
    );
    for (who, orphan) in [(peer.id, &low_x), (other, &low_x), (other, &pay_y)] {
        let _ = mp.admit_from(orphan, TxOrigin::Relay(Some(who)));
    }

    // 2. Two-level own tree: 14 children + 14 grandchildren = 28 own orphans.
    //    Exactly `MAX_PACKAGE_COUNT` (25: 14 children + 11 grandchildren) promote
    //    inline, leaving 3 parent txids pushed back for the background `Shared` pass.
    let each = COINBASE_SAT / u64::from(CAP_BRANCHES) - 1_000;
    let cap_parent = v2_spend(
        &[OutPoint::new(cbs[1], 0)],
        (0..CAP_BRANCHES).map(|_| pay_true(each)).collect(),
    );
    let cap_children: Vec<Transaction> = (0..CAP_BRANCHES)
        .map(|vout| spend_vout(OutPoint::new(cap_parent.compute_txid(), vout), each - 1_000))
        .collect();
    let cap_grandchildren: Vec<Transaction> = cap_children
        .iter()
        .map(|c| spend_vout(OutPoint::new(c.compute_txid(), 0), each - 2_000))
        .collect();
    for orphan in cap_children.iter().chain(&cap_grandchildren) {
        let parked = mp.admit_from(orphan, TxOrigin::Relay(Some(peer.id)));
        assert!(
            matches!(parked, Err(AcceptError::Orphaned { .. })),
            "{parked:?}"
        );
    }

    // 3. Trusted co-announcer: `trusted` and untrusted `peer` both park a
    //    BIP68-locked child. When `peer` delivers the parent, the inline pass
    //    must defer the child to `Shared` rather than failing it permanently
    //    under `peer`'s untrusted origin.
    hub.query.set_trust_peer(true);
    let trusted = other + 1;
    mp.set_trusted_session(Some(trusted));
    let t_parent = v2_spend(
        &[OutPoint::new(cbs[2], 0)],
        vec![pay_true(COINBASE_SAT - 1_000)],
    );
    let mut t_child = spend_vout(
        OutPoint::new(t_parent.compute_txid(), 0),
        COINBASE_SAT - 2_000,
    );
    t_child.version = bitcoin::transaction::Version::TWO;
    t_child.input[0].sequence = bitcoin::Sequence::from_consensus(5);
    for who in [trusted, peer.id] {
        let parked = mp.admit_from(&t_child, TxOrigin::Relay(Some(who)));
        assert!(
            matches!(parked, Err(AcceptError::Orphaned { .. })),
            "{parked:?}"
        );
    }

    let (out_tx, _out_rx) = peer_out_channel();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut follow = PeerFollowState::new();
        // The background pass starts before `on_tx` returns. Held out until
        // each check is done, it cannot admit what the inline pass left.
        let turn = mp.orphan_turn.lock().await;
        on_tx(&hub, &out_tx, &mut follow, Some(&peer), &mixed_parent)
            .await
            .unwrap();
        assert!(mp.contains(&mixed_parent.compute_txid()));
        assert!(
            !mp.contains(&pay_y.compute_txid()),
            "other peer's paying sibling must not run inline"
        );
        drop(turn);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !mp.contains(&pay_y.compute_txid()) && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert!(
            mp.contains(&low_x.compute_txid()) && mp.contains(&pay_y.compute_txid()),
            "deferred low-fee co-announced orphan and its paying sibling must both enter"
        );

        let turn = mp.orphan_turn.lock().await;
        on_tx(&hub, &out_tx, &mut follow, Some(&peer), &t_parent)
            .await
            .unwrap();
        assert!(mp.contains(&t_parent.compute_txid()));
        assert!(
            !mp.contains(&t_child.compute_txid()),
            "untrusted peer must not promote a trusted co-announced orphan inline"
        );
        drop(turn);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !mp.contains(&t_child.compute_txid()) && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert!(
            mp.contains(&t_child.compute_txid()),
            "trusted co-announced BIP68-locked orphan must enter via Shared pass"
        );
        mp.set_trusted_session(None);
        hub.query.set_trust_peer(false);

        let turn = mp.orphan_turn.lock().await;
        on_tx(&hub, &out_tx, &mut follow, Some(&peer), &cap_parent)
            .await
            .unwrap();
        assert!(mp.contains(&cap_parent.compute_txid()));
        let promoted_inline = cap_children
            .iter()
            .chain(&cap_grandchildren)
            .filter(|tx| mp.contains(&tx.compute_txid()))
            .count();
        assert_eq!(
            promoted_inline,
            rbitcoin_mempool::MAX_PACKAGE_COUNT,
            "expected exactly MAX_PACKAGE_COUNT (14 children + 11 grandchildren) inline promotions"
        );
        assert!(mp.orphan_count() > 0, "overflow must stay deferred");
        drop(turn);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while mp.orphan_count() > 0 && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    });
    let stuck = cap_children
        .iter()
        .chain(&cap_grandchildren)
        .filter(|tx| !mp.contains(&tx.compute_txid()))
        .count();
    assert_eq!((stuck, mp.orphan_count()), (0, 0));
}

/// A subscriber woken by `MempoolAnnounce` must already see `inner` unlocked
/// and the tx enqueued in `inv_buckets`, so `queue_due_tx_invs` counts it in
/// `inv_to_send` on the first wake without waiting for a heartbeat.
#[test]
fn announce_fires_after_inner_unlock_and_inv_enqueue() {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;
    use rbitcoin_net::peer::queue_due_tx_invs;
    use rbitcoin_net::peers::{CappedSet, PeerConnType, PeerHub};
    use std::future::Future;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::Mutex;
    use std::task::{Context, Poll, Wake, Waker};

    struct Probe {
        hub: Arc<rbitcoin_net::chain::ChainHub>,
        mp: Arc<MempoolHub>,
        inbound: Arc<rbitcoin_net::peers::LivePeer>,
        out_tx: rbitcoin_net::send_queue::PeerOutTx,
        target: Mutex<Option<Txid>>,
        seen: Mutex<Vec<(Txid, bool, usize)>>,
    }
    impl Wake for Probe {
        fn wake(self: Arc<Self>) {
            let Some(txid) = *self.target.lock().unwrap() else {
                return;
            };
            let unlocked = self.mp.try_get_tx(&txid).is_some();
            queue_due_tx_invs(
                &self.hub,
                self.inbound.as_ref(),
                &CappedSet::new(),
                &self.out_tx,
            );
            let queued = self.inbound.snapshot(0).inv_to_send as usize;
            self.seen.lock().unwrap().push((txid, unlocked, queued));
        }
    }

    let (_store, q, cbs) = copy_maturity_pad(3);
    let q = match Arc::try_unwrap(q) {
        Ok(q) => q,
        Err(_) => panic!("pad query is not shared"),
    };
    let hub = rbitcoin_net::testutil::regtest_hub(q);
    hub.finished_ibd.store(true, Ordering::Release);
    let (_dir, mp) = open_relay_hub(Arc::clone(&hub.query));
    if hub.attach_mempool(Arc::clone(&mp)).is_err() {
        panic!("mempool already attached");
    }
    let peers = PeerHub::new();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 9)), 18444);
    let ver = VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&addr, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let now = mp.relay_now_secs();
    let single = spend_true(cbs[0], 1_000, op_true_script());
    let pkg_parent = spend_true(cbs[1], 1_000, op_true_script());
    let pkg_child = spend_vout(
        OutPoint::new(pkg_parent.compute_txid(), 0),
        pkg_parent.output[0].value.to_sat() - 1_000,
    );
    let inbound = peers.register(addr, addr, &ver, true, PeerConnType::Inbound);
    inbound.set_inv_gen_floor(mp.next_accept_gen());
    let (out_tx, _out_rx) = peer_out_channel();
    mp.note_mock_now(now + 60);

    let probe = Arc::new(Probe {
        hub: Arc::new(hub),
        mp: Arc::clone(&mp),
        inbound: Arc::clone(&inbound),
        out_tx,
        target: Mutex::new(None),
        seen: Mutex::new(Vec::new()),
    });
    let waker = Waker::from(Arc::clone(&probe));
    let mut cx = Context::from_waker(&waker);
    let mut ann_rx = mp.subscribe_announces();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    // 1. Single-tx commit (`commit_sampled_inner`).
    *probe.target.lock().unwrap() = Some(single.compute_txid());
    {
        let mut fut = std::pin::pin!(ann_rx.recv());
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        rt.block_on(async {
            mp.broadcast_local_unbroadcast_async(single.clone(), None)
                .await
                .expect("single admit");
        });
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    }
    // 2. Package submit (`submit_package_rpc_eval_work`).
    let mut pkg_rx = mp.subscribe_announces();
    *probe.target.lock().unwrap() = Some(pkg_parent.compute_txid());
    {
        let mut fut = std::pin::pin!(pkg_rx.recv());
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        rt.block_on(async {
            let res = mp
                .submit_package_rpc_eval_async(vec![pkg_parent.clone(), pkg_child.clone()], true)
                .await;
            assert!(res.rows.iter().all(|r| r.result.is_ok()));
        });
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    }
    let seen = probe.seen.lock().unwrap().clone();
    assert_eq!(
        seen,
        vec![
            (single.compute_txid(), true, 1),
            (pkg_parent.compute_txid(), true, 3),
        ]
    );
}

/// When `peer_a` already has a waiting `orphan_parent` request for a tx and
/// delivers that tx unsolicited only for it to be rejected, `peer_a`'s waiting
/// row is marked failed so `peer_b` wins the next `getdata` slot instead of
/// stalling 1p1c on `peer_a`.
#[test]
fn unsolicited_rejected_tx_fails_sender_waiting_orphan_parent_row() {
    use rbitcoin_net::peer::{on_tx, PeerFollowState};

    let RelayNode {
        _store,
        _mp_dir,
        hub,
        mp,
        peer: peer_a,
        _peers: peers,
        cbs,
    } = relay_node_with_peer();
    let addr_b = {
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5)), 18444)
    };
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: 70016,
        services: bitcoin::p2p::ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: bitcoin::p2p::address::Address::new(&addr_b, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::address::Address::new(&addr_b, bitcoin::p2p::ServiceFlags::NONE),
        nonce: 2,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let peer_b = peers.register(
        addr_b,
        addr_b,
        &ver,
        false,
        rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
    );
    let now = 5_000u64;
    let (low_parent, _child) = cpfp_pair(cbs[0], 0, 200, false);
    let pid = low_parent.compute_txid();
    let one = BTreeSet::from([pid]);

    mp.schedule_orphan_parents(&one, peer_a.id, true, now);
    mp.schedule_orphan_parents(&one, peer_b.id, true, now);
    let (out_tx, _out_rx) = peer_out_channel();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut follow = PeerFollowState::new();
        on_tx(&hub, &out_tx, &mut follow, Some(&peer_a), &low_parent)
            .await
            .unwrap();
    });
    assert!(!mp.contains(&pid));

    let due = now + TXID_RELAY_DELAY_SECS;
    assert!(
        mp.take_due_parent_getdata(peer_a.id, due).is_empty(),
        "peer_a already sent the rejected parent unsolicited and must not be asked again"
    );
    let got_b = mp.take_due_parent_getdata(peer_b.id, due);
    assert_eq!(got_b.len(), 1);
    assert_eq!(got_b[0].hash, pid.to_byte_array());
}

/// The parent enters while its child's admit stands still, after each of that
/// admit's steps in turn. No later promotion looks for a child that parks
/// after its parent's one, so the child has to go in by itself.
#[tokio::test]
async fn a_child_is_not_left_parked_on_a_parent_that_just_entered() {
    use rbitcoin_net::reactor::off_pool;
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(8);
    for (steps, cb) in cbs.iter().enumerate() {
        let parent = spend_true(*cb, 1_000, op_true_script());
        let child = spend_vout(
            OutPoint::new(parent.compute_txid(), 0),
            parent.output[0].value.to_sat() - 1_000,
        );
        let mut late =
            Box::pin(hub.accept_tx_from_work(child.clone(), TxOrigin::Relay(Some(7)), None));
        let mut parked = None;
        for _ in 0..steps {
            // Its jobs run on one thread. While that is held, a poll can only
            // queue the next one.
            let (open, held) = std::sync::mpsc::channel::<()>();
            let mut hold = Box::pin(off_pool(move || held.recv()));
            let now = std::time::Duration::ZERO;
            let _ = tokio::time::timeout(now, &mut hold).await;
            let polled = tokio::time::timeout(now, &mut late).await;
            open.send(()).unwrap();
            hold.await.unwrap();
            off_pool(|| ()).await;
            if let Ok(done) = polled {
                parked = Some(done);
                break;
            }
        }
        hub.accept_tx_from_async(parent, TxOrigin::Relay(Some(8)))
            .await
            .expect("parent");
        if parked.is_none() {
            let _ = late.await;
        }
        assert!(hub.contains(&child.compute_txid()), "stopped at {steps}");
        assert_eq!(hub.orphan_count(), 0);
    }
}

/// A received tx dropped unvalidated leaves a DEBUG line with the reason:
/// a recent reject, and a tx already parked as an orphan. Neither is
/// admitted or rejected again.
#[test]
fn a_tx_dropped_unvalidated_leaves_a_debug_line() {
    use rbitcoin_net::peer::{on_tx, PeerFollowState};
    let RelayNode {
        _store,
        _mp_dir,
        hub,
        mp,
        peer,
        _peers,
        cbs,
    } = relay_node_with_peer();
    let (out_tx, _out_rx) = peer_out_channel();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let deliver = |tx: &Transaction| {
        rt.block_on(async {
            let mut follow = PeerFollowState::new();
            on_tx(&hub, &out_tx, &mut follow, Some(&peer), tx)
                .await
                .unwrap();
        })
    };

    let rejected = spend_true(cbs[0], 1_000, op_true_script());
    mp.note_recent_reject(rejected.compute_wtxid());
    let orphan = spend_vout(OutPoint::new(Txid::from_byte_array([0x25; 32]), 0), 1_000);
    let err = mp
        .admit_from(&orphan, TxOrigin::Relay(Some(peer.id)))
        .unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");

    rbitcoin_log::capture_logs(true);
    let _ = rbitcoin_log::take_logs();
    deliver(&rejected);
    deliver(&orphan);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(
        txrelay_debug(&logs, "txrelay: skip "),
        vec![
            format!(
                "txrelay: skip {} (wtxid={}) from peer={}: recently rejected",
                rejected.compute_txid(),
                rejected.compute_wtxid(),
                peer.id
            ),
            format!(
                "txrelay: skip {} (wtxid={}) from peer={}: already parked as an orphan",
                orphan.compute_txid(),
                orphan.compute_wtxid(),
                peer.id
            ),
        ]
    );
    assert!(!mp.try_contains(&rejected.compute_txid()));
    assert!(mp
        .lock_read()
        .orphanage
        .contains_wtxid(&orphan.compute_wtxid()));
}

/// An announcement of a recent reject is not fetched and leaves a DEBUG line.
/// An announcement of an unknown tx is fetched and leaves none.
#[test]
fn an_announced_recent_reject_leaves_a_debug_line() {
    use rbitcoin_net::peer::on_inv_wtxid;
    let RelayNode {
        _store,
        _mp_dir,
        hub,
        mp,
        peer,
        _peers,
        ..
    } = relay_node_with_peer();
    let rejected = Wtxid::from_byte_array([0x26; 32]);
    let unknown = Wtxid::from_byte_array([0x27; 32]);
    mp.note_recent_reject(rejected);

    rbitcoin_log::capture_logs(true);
    let _ = rbitcoin_log::take_logs();
    let mut capped = false;
    let skipped = on_inv_wtxid(&hub, Some(&peer), true, &rejected, &mut capped);
    let fetched = on_inv_wtxid(&hub, Some(&peer), true, &unknown, &mut capped);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(skipped, None);
    assert_eq!(
        fetched,
        Some(bitcoin::p2p::message_blockdata::Inventory::WTx(unknown))
    );
    assert_eq!(
        txrelay_debug(&logs, "txrelay: skip "),
        vec![format!(
            "txrelay: skip inv wtxid={rejected} from peer={}: recently rejected",
            peer.id
        )]
    );
}

/// A child of a known-invalid parent fails with `MissingPrevout` and logs the
/// rejected-parent DEBUG line on the async admit path (`rbtc-off-pool`).
#[tokio::test]
async fn invalid_parent_child_logs_rejected_parent_sync_and_async() {
    let _log = OFF_POOL_LOG.lock().await;
    let (_store, _mp_dir, _q, _cbs, hub) = pad_relay_hub(2);

    // Failure tail runs on `rbtc-off-pool`.
    let invalid = Txid::from_byte_array([0x25; 32]);
    hub.lock_write().note_invalid(invalid);
    let child = spend_vout(OutPoint::new(invalid, 0), 1_000);
    rbitcoin_net::reactor::off_pool(|| {
        rbitcoin_log::capture_logs(true);
        let _ = rbitcoin_log::take_logs();
    })
    .await;
    let err = hub
        .accept_tx_from_async(child.clone(), TxOrigin::Relay(Some(4)))
        .await
        .unwrap_err();
    let logs = rbitcoin_net::reactor::off_pool(|| {
        let logs = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        logs
    })
    .await;
    assert!(matches!(err, AcceptError::MissingPrevout(op) if op.txid == invalid));
    let drop_line = format!(
        "txrelay: drop {} (wtxid={}): parent {invalid} was recently rejected",
        child.compute_txid(),
        child.compute_wtxid()
    );
    assert_eq!(
        txrelay_debug(&logs, &format!("drop {} ", child.compute_txid()))
            .into_iter()
            .filter(|l| *l == drop_line)
            .count(),
        1
    );
}

/// The periodic expiry tick emits a due orphanage eviction summary. The
/// eviction lands inside the window after the previous summary and no orphan
/// follows; the tick writes the line once, and the next tick writes nothing.
#[test]
fn expiry_tick_writes_a_due_orphan_eviction_summary_once() {
    use rbitcoin_mempool::orphanage::{Orphanage, DEFAULT_ORPHAN_MAX_WEIGHT};
    let (_store, q, _cbs) = pad_cbs(2);
    let _mp_dir = tmp();
    let hub = MempoolHub::open(&_mp_dir, Arc::clone(&q)).unwrap();
    let parent = Txid::from_byte_array([0x31; 32]);
    let missing: BTreeSet<Txid> = [parent].into_iter().collect();
    let t0 = rbitcoin_mempool::accept::unix_ms() - 120_000;
    {
        let mut g = hub.lock_write();
        g.orphanage = Orphanage::with_limits(DEFAULT_ORPHAN_MAX_WEIGHT, 1);
        for (vout, at) in [(0, t0), (1, t0), (2, t0 + 1_000)] {
            let tx = spend_vout(OutPoint::new(parent, vout), 1_000);
            assert!(g.orphanage.insert_from_at(tx, missing.clone(), None, at));
        }
    }
    let info = |logs: &[(rbitcoin_log::Level, String)]| -> Vec<String> {
        logs.iter()
            .filter(|(l, m)| *l == rbitcoin_log::Level::Info && m.contains("orphanage: evicted"))
            .map(|(_, m)| m.clone())
            .collect()
    };
    rbitcoin_log::capture_logs(true);
    let _ = rbitcoin_log::take_logs();
    let _ = hub.try_expire_stale();
    let due = rbitcoin_log::take_logs();
    let _ = hub.try_expire_stale();
    let again = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let due = info(&due);
    assert_eq!(due.len(), 1, "{due:?}");
    assert!(
        due[0].starts_with("orphanage: evicted 1 orphans in the last "),
        "{}",
        due[0]
    );
    assert!(
        due[0].ends_with("(per-peer reserve 0, full 1, expired 0)"),
        "{}",
        due[0]
    );
    assert_eq!(info(&again), Vec::<String>::new());
}

/// Electrum protocol 1.6 orders a script's mempool rows by `(-height, tx_hash)`
/// with the txid as displayed: every tx whose inputs are all confirmed comes
/// before every tx with an unconfirmed input. Clients recompute the status
/// from that order.
#[test]
fn scripthash_mempool_rows_follow_the_electrum_order() {
    use rbitcoin_store::script_hash;
    let (_store, _mp, _q, cbs, hub) = pad_relay_hub(8);
    let spk = op_true_script();
    let mut want: Vec<(i64, String)> = Vec::new();
    for (i, cb) in cbs.iter().take(4).enumerate() {
        let parent = spend_true(*cb, 2_000 + i as u64, spk.clone());
        let child = tx_v2(
            vec![tx_in_rbf(parent.compute_txid(), 0)],
            vec![tx_out(parent.output[0].value.to_sat() - 2_000, spk.clone())],
        );
        hub.admit(&parent).expect("parent");
        hub.admit(&child).expect("child");
        want.push((0, parent.compute_txid().to_string()));
        want.push((-1, child.compute_txid().to_string()));
    }
    want.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let got: Vec<(i64, String)> =
        rbitcoin_net::testutil::script_txs(&hub, &script_hash(spk.as_bytes()))
            .iter()
            .map(|r| (r.height, Txid::from_byte_array(r.txid).to_string()))
            .collect();
    assert_eq!(got, want);
}

/// The mempool scripthash index follows mempool/electrs run without
/// `--index-unspendables` (`src/new_index/mempool.rs:563` at `e55bd2a4`,
/// `is_spendable`): an output whose script starts with an opcode of class
/// `ReturnOp` or `IllegalOp` puts its transaction in no scripthash view;
/// the transaction's other outputs keep it in theirs, also after the hub
/// opens again over the saved pool.
#[test]
fn mempool_scripthash_views_skip_outputs_electrs_does_not_index() {
    use rbitcoin_store::script_hash;
    let (_store, mp, q, cbs, hub) = pad_relay_hub(4);
    let spk = op_true_script();
    let op_return = ScriptBuf::from_bytes(vec![0x6a, 0x02, 0xab, 0xcd]);
    let mut tx = spend_true(cbs[3], 2_000, spk.clone());
    tx.output.push(TxOut {
        value: Amount::ZERO,
        script_pubkey: op_return.clone(),
    });
    hub.admit(&tx).expect("accept");
    let txid = tx.compute_txid().to_byte_array();
    let rows = |s: &ScriptBuf| -> Vec<[u8; 32]> {
        rbitcoin_net::testutil::script_txs(&hub, &script_hash(s.as_bytes()))
            .iter()
            .map(|r| r.txid)
            .collect()
    };
    assert_eq!(rows(&spk), vec![txid]);
    assert!(rows(&op_return).is_empty(), "electrs indexes no row for it");
    assert!(
        rbitcoin_net::testutil::script_fees(&hub, &script_hash(op_return.as_bytes())).is_empty()
    );
    // A hub opened over the saved pool builds the index again from every
    // live transaction.
    hub.flush().expect("shutdown flush");
    drop(hub);
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    let rows = |s: &ScriptBuf| -> Vec<[u8; 32]> {
        rbitcoin_net::testutil::script_txs(&hub, &script_hash(s.as_bytes()))
            .iter()
            .map(|r| r.txid)
            .collect()
    };
    assert_eq!(rows(&spk), vec![txid], "the pool came back");
    assert!(rows(&op_return).is_empty(), "rebuilt without it");
}

/// A spend of an output whose script no scripthash view lists
/// (`electrs_skips_script`) stays out of that scripthash's mempool view too.
/// Consensus never lets such a spend in, but the trusted session's script
/// fault is warn-and-applied, so the spend reaches the pool. Both kinds of
/// prevout are covered: a confirmed coin and an output of a pool parent.
/// The pool record stores the confirmed prevout's scripthash, skipped script
/// included, as every record written by any version does; the rebuild and
/// the open over the saved pool do not index it, and the ordinary confirmed
/// prevout of the same tx stays indexed. The script is `[0x50]`
/// (`OP_RESERVED`): an `OP_RETURN` coin never enters the UTXO set, so not
/// even the trusted session can spend one.
#[test]
fn trusted_spend_of_a_skipped_script_stays_out_of_its_scripthash_view() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_primitives::Height;
    use rbitcoin_query::accept_and_connect_block;
    use rbitcoin_store::script_hash;

    let (_store, q, cbs) = copy_maturity_pad(3);
    let params = ChainParams::regtest();
    let tip_h = q.tip_height().expect("tip").0;
    let fk = q.tip_header_fk().unwrap().expect("tip header");
    let rec = q.get_header(fk).unwrap();
    let tip = bitcoin::BlockHash::from_byte_array(rec.hash);
    let spk = op_true_script();
    let skipped = ScriptBuf::from_bytes(vec![0x50]);
    let paying_skipped = |cb: Txid| {
        let mut tx = spend_true(cb, 1_000, spk.clone());
        let total = tx.output[0].value.to_sat();
        tx.output = vec![
            tx_out(total - 5_000, spk.clone()),
            tx_out(5_000, skipped.clone()),
        ];
        tx
    };
    let confirmed = paying_skipped(cbs[0]);
    let b = rbitcoin_consensus::mine_regtest_paying(
        tip,
        rec.timestamp + 600,
        tip_h + 1,
        spk.clone(),
        vec![confirmed.clone()],
    );
    accept_and_connect_block(&q, &params, Height(tip_h + 1), &b, Milestone::NONE).unwrap();
    q.apply_sh_pending().unwrap();

    let (mp, hub) = open_relay_hub(Arc::clone(&q));
    q.set_trust_peer(true);
    let session = 13u64;
    hub.set_trusted_session(Some(session));
    let pool_parent = paying_skipped(cbs[1]);
    hub.admit(&pool_parent).expect("pool parent");
    let to = ScriptBuf::from_bytes(vec![0x52]);
    let spend_skipped = |prev: Txid| {
        let mut tx = spend_vout(
            OutPoint {
                txid: prev,
                vout: 1,
            },
            4_000,
        );
        tx.output[0].script_pubkey = to.clone();
        tx
    };
    let mut of_confirmed = spend_skipped(confirmed.compute_txid());
    let mut ordinary = of_confirmed.input[0].clone();
    ordinary.previous_output.vout = 0;
    of_confirmed.input.push(ordinary);
    of_confirmed.output[0].value = Amount::from_sat(
        confirmed.output[0].value.to_sat() + confirmed.output[1].value.to_sat() - 2_000,
    );
    let of_pool = spend_skipped(pool_parent.compute_txid());
    for tx in [&of_confirmed, &of_pool] {
        hub.admit_from(tx, TxOrigin::Relay(Some(session)))
            .expect("script fault from the trusted session is applied");
        assert!(hub.lock_read().trust_kept.contains(&tx.compute_txid()));
    }
    let mut both = vec![
        of_confirmed.compute_txid().to_byte_array(),
        of_pool.compute_txid().to_byte_array(),
    ];
    both.sort_unstable();
    let check = |hub: &MempoolHub, beat: &str| {
        let rows = |s: &ScriptBuf| -> Vec<[u8; 32]> {
            let mut v: Vec<[u8; 32]> =
                rbitcoin_net::testutil::script_txs(hub, &script_hash(s.as_bytes()))
                    .iter()
                    .map(|r| r.txid)
                    .collect();
            v.sort_unstable();
            v
        };
        assert_eq!(rows(&to), both, "{beat}: the spends keep their output");
        assert!(
            rows(&spk).contains(&of_confirmed.compute_txid().to_byte_array()),
            "{beat}: the ordinary confirmed prevout stays indexed"
        );
        assert_eq!(
            rows(&skipped),
            Vec::<[u8; 32]>::new(),
            "{beat}: no row for the skipped script"
        );
    };
    check(&hub, "admit");
    hub.reindex_live_scripthashes().unwrap();
    check(&hub, "rebuild from the live pool");
    hub.flush().expect("shutdown flush");
    drop(hub);
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    assert!(hub.try_contains(&of_confirmed.compute_txid()));
    let stored: Vec<Option<[u8; 32]>> = hub
        .lock_read()
        .vin_aux(&of_confirmed.compute_txid())
        .iter()
        .map(|a| a.script_hash)
        .collect();
    assert_eq!(
        stored,
        vec![
            Some(script_hash(skipped.as_bytes())),
            Some(script_hash(spk.as_bytes())),
        ],
        "the saved record carries the skipped prevout's scripthash"
    );
    assert!(hub.try_contains(&of_pool.compute_txid()));
    check(&hub, "open over the saved pool");
    // The store writes its snapshot on drop, so it closes before its
    // directory goes.
    drop(hub);
    drop(q);
}

/// A trust-marked tx's confirmed prevouts are read from the store at open
/// (`collect_tx_scripthashes`). After a power loss drops the head's unsynced
/// slot pages, the head lookup misses a parent that `txid.body` still holds
/// on the connected chain. The rebuild finds it there, so the marked tx's
/// ordinary spend stays in its scripthash view.
#[test]
fn open_indexes_a_marked_spend_whose_confirmed_parent_the_head_lost() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_query::accept_and_connect_block;
    use rbitcoin_store::script_hash;

    let (store, q, cbs) = copy_maturity_pad(3);
    let tip_h = q.tip_height().expect("tip").0;
    let rec = q
        .get_header(q.tip_header_fk().unwrap().expect("tip header"))
        .unwrap();
    let spk = op_true_script();
    // `OP_RESERVED` fails the spend's script check, so only the trusted
    // session admits it, and that sets the trust mark.
    let faulting = ScriptBuf::from_bytes(vec![0x50]);
    let mut parent = spend_true(cbs[0], 1_000, spk.clone());
    let total = parent.output[0].value.to_sat();
    parent.output = vec![tx_out(total - 5_000, spk.clone()), tx_out(5_000, faulting)];
    let block = rbitcoin_consensus::mine_regtest_paying(
        bitcoin::BlockHash::from_byte_array(rec.hash),
        rec.timestamp + 600,
        tip_h + 1,
        spk.clone(),
        vec![parent.clone()],
    );
    accept_and_connect_block(
        &q,
        &ChainParams::regtest(),
        Height(tip_h + 1),
        &block,
        Milestone::NONE,
    )
    .expect("confirm the parent");

    let to = ScriptBuf::from_bytes(vec![0x52]);
    let mut spend = spend_vout(
        OutPoint {
            txid: parent.compute_txid(),
            vout: 1,
        },
        0,
    );
    let mut ordinary = spend.input[0].clone();
    ordinary.previous_output.vout = 0;
    spend.input.push(ordinary);
    spend.output[0] = tx_out(total - 2_000, to.clone());
    let txid = spend.compute_txid();
    let mp = tmp();
    {
        let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        q.set_trust_peer(true);
        let session = 13u64;
        hub.set_trusted_session(Some(session));
        hub.admit_from(&spend, TxOrigin::Relay(Some(session)))
            .expect("script fault from the trusted session is applied");
        assert!(hub.lock_read().trust_kept.contains(&txid));
        hub.flush().expect("shutdown flush");
    }
    q.flush().unwrap();
    drop(Arc::into_inner(q).expect("the test holds the only query"));
    rbitcoin_store::testutil::drop_unsynced_tx_head_pages(&store);
    let q = Arc::new(Query::open_or_create_tiny(&store).expect("reopen after the power loss"));
    assert!(
        q.store()
            .get_fk_by_txid_batch(&[parent.compute_txid().to_byte_array()])
            .unwrap()[0]
            .1
            .is_none(),
        "the head lost the confirmed parent"
    );

    // A flag-off open discards the marked txs.
    q.set_trust_peer(true);
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    assert!(
        hub.lock_read().trust_kept.contains(&txid),
        "the mark is saved"
    );
    let rows = |s: &ScriptBuf| -> Vec<[u8; 32]> {
        rbitcoin_net::testutil::script_txs(&hub, &script_hash(s.as_bytes()))
            .iter()
            .map(|r| r.txid)
            .collect()
    };
    assert_eq!(
        rows(&to),
        vec![txid.to_byte_array()],
        "the output stays indexed"
    );
    assert_eq!(
        rows(&spk),
        vec![txid.to_byte_array()],
        "the ordinary spend of the parent the head lost stays indexed"
    );
    drop(hub);
    drop(q);
}

fn v2_spend(prevs: &[OutPoint], outputs: Vec<TxOut>) -> Transaction {
    let mut tx = v3_spend(prevs, outputs);
    tx.version = Version::TWO;
    tx
}

/// A low-fee parent and the child that pays for it, from peers, `fee_p` and
/// `fee_c` in sat. The parent has one output, so it carries no dust.
fn cpfp_pair(coin: Txid, fee_p: u64, fee_c: u64, v3: bool) -> (Transaction, Transaction) {
    let spend = if v3 { v3_spend } else { v2_spend };
    let parent = spend(
        &[OutPoint::new(coin, 0)],
        vec![pay_true(COINBASE_SAT - fee_p)],
    );
    let child = spend(
        &[OutPoint::new(parent.compute_txid(), 0)],
        vec![pay_true(COINBASE_SAT - fee_p - fee_c)],
    );
    (parent, child)
}

/// Contended `WTx` inv classification must offload off `tokio-rt-worker`
/// instead of blocking or failing open into `NeedFetch`:
/// 1. `inner` write lock -> live graph tx offloads and emits no getdata.
///    A `getdata` for it waits for the write: it is served, not `notfound`.
/// 2. `parent_req` -> parked orphan (`NewOrphanAnnouncer`) offloads, emits no getdata, records announcer.
/// 3. `recent_rejects` -> rejected tx offloads and returns `Have` (no getdata).
/// 4. `recent_confirmed` -> confirmed tx (`Miss` arm) offloads and returns `Have` (no getdata).
/// 5. Mid-inv resume boundary + `parent_req` (`NeedFetch`): prefix `[Block, WTx(live)]` runs
///    inline, `WTx(unknown)` stalls at index 2, offloaded resume deduplicates repeats, keeps the
///    block request, emits `GetData([WTx(unknown)])` once, and records the tracker row.
/// 6. `local_origin` (`isolated_broadcast = true`) -> local graph tx offloads and asks back.
/// 7. `mempool_sync.backlog` -> peer sent `mempool` offloads cleanly and emits `GetData`.
/// 8. Closing-session (`relay: false`) inv with contended `mempool_sync.backlog` skips
///    `try_backlog()`, emits no getdata, and still emits `GetHeaders` for block items.
/// 9. Contended `recent_confirmed` on a parked orphan (`try_retain_unconfirmed_unrejected`)
///    offloads and drops the confirmed parent instead of recording the peer as announcer.
/// 10. Held `mp.lock_read()` lets `parent_req` schedule while `try_add_orphan_announcer` stalls,
///     then retries idempotently without double-counting `ann_per_peer`.
#[test]
fn wtxid_inv_offloads_on_contention_without_blocking_tokio_worker() {
    use bitcoin::p2p::message::NetworkMessage;
    use bitcoin::p2p::message_blockdata::Inventory;
    use bitcoin::BlockHash;
    use rbitcoin_net::peer::{handle_peer_frame, on_inv, PeerFollowState};
    use std::time::{Duration, Instant};

    let RelayNode {
        _store,
        _mp_dir,
        hub,
        mp,
        peer,
        _peers,
        cbs,
    } = relay_node_with_peer();
    _peers.set_mock_now(1_000);
    let hub = hub.into_arc();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap();

    let run_contended_for = |target: &Arc<rbitcoin_net::peers::LivePeer>,
                             lock_fn: Box<
        dyn FnOnce(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>) + Send,
    >,
                             msg: NetworkMessage,
                             label: &str| {
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || lock_fn(locked_tx, release_rx));
        locked_rx.recv().unwrap();
        let msgs = rt.block_on(async {
            let hub_inv = Arc::clone(&hub);
            let peer_inv = Arc::clone(target);
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let inv_task = tokio::spawn(async move {
                let name = std::thread::current().name().unwrap_or("").to_string();
                assert!(
                    name.starts_with("tokio-rt-worker"),
                    "expected tokio-rt-worker, got {name:?}"
                );
                let (out_tx, mut out_rx) = peer_out_channel();
                let mut follow = PeerFollowState::new();
                let _ = entered_tx.send(());
                let frame = crate::peer::frame_for(msg);
                handle_peer_frame(frame, &hub_inv, &out_tx, &mut follow, Some(&peer_inv))
                    .await
                    .unwrap();
                let mut msgs = Vec::new();
                while let Ok(q) = out_rx.try_recv() {
                    msgs.push(q.expect_msg());
                }
                msgs
            });
            entered_rx.await.unwrap();
            let t0 = Instant::now();
            let val = tokio::spawn(async { 42u32 }).await.unwrap();
            let elapsed = t0.elapsed();
            let _ = release_tx.send(());
            assert_eq!(val, 42);
            assert!(
                elapsed < Duration::from_millis(500),
                "{label}: single tokio-rt-worker blocked for {elapsed:?}"
            );
            inv_task.await.unwrap()
        });
        holder.join().unwrap();
        msgs
    };
    let run_contended = |lock_fn: Box<
        dyn FnOnce(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>) + Send,
    >,
                         items: Vec<Inventory>,
                         label: &str| {
        run_contended_for(&peer, lock_fn, NetworkMessage::Inv(items), label)
    };
    let getdata_wtxids = |msgs: &[NetworkMessage]| -> Vec<Wtxid> {
        msgs.iter()
            .filter_map(|m| match m {
                NetworkMessage::GetData(v) => Some(v.as_slice()),
                _ => None,
            })
            .flatten()
            .filter_map(|i| match i {
                Inventory::WTx(w) => Some(*w),
                _ => None,
            })
            .collect()
    };

    // 1. Live graph tx while `inner` write lock is held: must NOT emit getdata.
    let live_tx = spend_true(cbs[0], 10_000, op_true_script());
    mp.admit_from(&live_tx, TxOrigin::Local).expect("live tx");
    let live_w = live_tx.compute_wtxid();
    let mp1 = Arc::clone(&mp);
    let msgs1 = run_contended(
        Box::new(move |tx, rx| {
            let _g = mp1.lock_write();
            tx.send(()).unwrap();
            let _ = rx.recv_timeout(Duration::from_secs(3));
        }),
        vec![Inventory::WTx(live_w)],
        "inner write lock",
    );
    assert!(
        getdata_wtxids(&msgs1).is_empty(),
        "live tx must not be fetched on inner contention"
    );

    // 1b. The peer asks for that announced tx, by each hash, while the pool is
    //     being written. Core drops our announcement on `notfound`. Only the
    //     first item meets the write: the harness releases it once the worker
    //     has run the probe, before the second lookup starts.
    peer.note_announced_tx(live_tx.compute_txid(), live_w);
    let absent = Inventory::WTx(Wtxid::from_byte_array([0xde; 32]));
    for item in [
        Inventory::WitnessTransaction(live_tx.compute_txid()),
        Inventory::WTx(live_w),
    ] {
        let mp1b = Arc::clone(&mp);
        let msgs1b = run_contended_for(
            &peer,
            Box::new(move |tx, rx| {
                let _g = mp1b.lock_write();
                tx.send(()).unwrap();
                let _ = rx.recv_timeout(Duration::from_secs(3));
            }),
            NetworkMessage::GetData(vec![item, absent]),
            "getdata under the inner write lock",
        );
        match msgs1b.as_slice() {
            [NetworkMessage::Tx(tx), NetworkMessage::NotFound(gone)] => {
                assert_eq!(tx, &live_tx, "{item:?}: the pool's tx");
                assert_eq!(gone, &[absent], "{item:?}: only the absent tx");
            }
            other => panic!("{item:?}: a tx in the pool was not served: {other:?}"),
        }
    }

    // 2. Parked orphan (`NewOrphanAnnouncer`) while `parent_req` is held.
    let parent = spend_true(cbs[1], 0, op_true_script());
    let orphan = v2_spend(
        &[OutPoint::new(parent.compute_txid(), 0)],
        vec![pay_true(COINBASE_SAT - 50_000)],
    );
    let orphan_w = orphan.compute_wtxid();
    assert!(matches!(
        mp.admit_from(&orphan, TxOrigin::Relay(Some(peer.id + 100))),
        Err(AcceptError::Orphaned { .. })
    ));
    let mp2 = Arc::clone(&mp);
    let msgs2 = run_contended(
        Box::new(move |tx, rx| {
            let _g = mp2.parent_req.lock().unwrap();
            tx.send(()).unwrap();
            let _ = rx.recv_timeout(Duration::from_secs(3));
        }),
        vec![Inventory::WTx(orphan_w)],
        "parent_req NewOrphanAnnouncer",
    );
    assert!(
        getdata_wtxids(&msgs2).is_empty(),
        "NewOrphanAnnouncer must not fetch the orphan"
    );
    assert!(mp
        .lock_read()
        .orphanage
        .has_announcer_for(&orphan_w, peer.id));

    // 3. Rejected tx while `recent_rejects` is held: must offload and return `Have`.
    let rejected_w = Wtxid::from_byte_array([0xca; 32]);
    mp.note_recent_reject(rejected_w);
    let mp3 = Arc::clone(&mp);
    let msgs3 = run_contended(
        Box::new(move |tx, rx| {
            let _g = mp3.recent_rejects.lock().unwrap();
            tx.send(()).unwrap();
            let _ = rx.recv_timeout(Duration::from_secs(3));
        }),
        vec![Inventory::WTx(rejected_w)],
        "recent_rejects",
    );
    assert!(
        getdata_wtxids(&msgs3).is_empty(),
        "rejected tx must not be fetched on recent_rejects contention"
    );

    // 4. Confirmed tx (`Miss` arm) while `recent_confirmed` is held: must return `Have`.
    let conf_tx = spend_true(cbs[2], 10_000, op_true_script());
    let conf_w = conf_tx.compute_wtxid();
    mp.note_recent_confirmed(&[conf_tx]);
    let mp4 = Arc::clone(&mp);
    let msgs4 = run_contended(
        Box::new(move |tx, rx| {
            let _g = mp4.recent_confirmed.lock().unwrap();
            tx.send(()).unwrap();
            let _ = rx.recv_timeout(Duration::from_secs(3));
        }),
        vec![Inventory::WTx(conf_w)],
        "recent_confirmed",
    );
    assert!(
        getdata_wtxids(&msgs4).is_empty(),
        "confirmed tx must not be fetched on recent_confirmed contention"
    );

    // 5. Mid-inv resume boundary + `parent_req` (`NeedFetch`): Block and live_w run
    //    inline; unknown stalls at index 2; offloaded resume deduplicates repeats and
    //    records the tracker row.
    let unknown = Wtxid::from_byte_array([0xde; 32]);
    let unknown_block = BlockHash::from_byte_array([0xbb; 32]);
    let mp5 = Arc::clone(&mp);
    let msgs5 = run_contended(
        Box::new(move |tx, rx| {
            let _g = mp5.parent_req.lock().unwrap();
            tx.send(()).unwrap();
            let _ = rx.recv_timeout(Duration::from_secs(3));
        }),
        vec![
            Inventory::Block(unknown_block),
            Inventory::WTx(live_w),
            Inventory::WTx(unknown),
            Inventory::WTx(live_w),
            Inventory::WTx(unknown),
        ],
        "mid-inv parent_req NeedFetch",
    );
    assert_eq!(
        getdata_wtxids(&msgs5),
        vec![unknown],
        "mid-inv resume must emit unknown once and deduplicate repeats"
    );
    assert!(
        msgs5
            .iter()
            .any(|m| matches!(m, NetworkMessage::GetHeaders(_))),
        "block item before resume boundary must be kept"
    );
    // Repeat inv sees the tracker row recorded by the offloaded job and returns no getdata.
    let repeat_msgs = rt.block_on(async {
        let (out_tx, mut out_rx) = peer_out_channel();
        let mut follow = PeerFollowState::new();
        on_inv(
            &hub,
            &out_tx,
            &mut follow,
            Some(&peer),
            &[Inventory::WTx(unknown)],
        )
        .await
        .unwrap();
        let mut msgs = Vec::new();
        while let Ok(q) = out_rx.try_recv() {
            msgs.push(q.expect_msg());
        }
        msgs
    });
    assert!(
        getdata_wtxids(&repeat_msgs).is_empty(),
        "offloaded NeedFetch must have recorded the tracker row"
    );

    // 6. Local graph tx with `isolated_broadcast = true` while `local_origin` is held.
    mp.set_isolated_broadcast(true);
    let mp6 = Arc::clone(&mp);
    let msgs6 = run_contended(
        Box::new(move |tx, rx| {
            mp6.with_local_origin_locked(|| {
                tx.send(()).unwrap();
                let _ = rx.recv_timeout(Duration::from_secs(3));
            });
        }),
        vec![Inventory::WTx(live_w)],
        "local_origin Graph",
    );
    assert_eq!(
        getdata_wtxids(&msgs6),
        vec![live_w],
        "offloaded local isolated_broadcast tx must ask back"
    );

    // 7. Contended `mempool_sync.backlog` offloads cleanly off the worker.
    //    Trigger `mempool_sync.sent()` via the real `on_heartbeat` path on a
    //    `--connect` Manual peer (no `mark_sent_for_test` hook).
    let connect_addr: std::net::SocketAddr = "10.0.0.9:18444".parse().unwrap();
    let connect_ver = bitcoin::p2p::message_network::VersionMessage {
        version: 70016,
        services: bitcoin::p2p::ServiceFlags::NETWORK | bitcoin::p2p::ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: bitcoin::p2p::address::Address::new(
            &connect_addr,
            bitcoin::p2p::ServiceFlags::NONE,
        ),
        sender: bitcoin::p2p::address::Address::new(
            &connect_addr,
            bitcoin::p2p::ServiceFlags::NONE,
        ),
        nonce: 9,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    _peers
        .connect_addrs
        .lock()
        .unwrap()
        .push(rbitcoin_net::NetAddr::Ip(connect_addr));
    let sync_peer = _peers.register(
        connect_addr,
        connect_addr,
        &connect_ver,
        false,
        rbitcoin_net::peers::PeerConnType::Manual,
    );
    sync_peer.set_wtxid_relay();
    hub.set_peer_mempool_sync(true);
    rt.block_on(async {
        let (out_tx, _out_rx) = peer_out_channel();
        let mut follow = PeerFollowState::new();
        let mut req = None;
        let mut ann = None;
        let mut flush = None;
        rbitcoin_net::peer::on_heartbeat(
            &hub,
            &out_tx,
            &mut follow,
            Some(&sync_peer),
            &mut req,
            &mut ann,
            &mut flush,
            false,
            false,
        )
        .await
        .unwrap();
    });
    assert!(sync_peer.mempool_sync.sent());
    let unknown2 = Wtxid::from_byte_array([0xdf; 32]);
    let peer7 = Arc::clone(&sync_peer);
    let msgs7 = run_contended_for(
        &sync_peer,
        Box::new(move |tx, rx| {
            let _g = peer7.mempool_sync.backlog();
            tx.send(()).unwrap();
            let _ = rx.recv_timeout(Duration::from_secs(3));
        }),
        NetworkMessage::Inv(vec![Inventory::WTx(unknown2)]),
        "mempool_sync backlog",
    );
    assert_eq!(
        getdata_wtxids(&msgs7),
        vec![unknown2],
        "contended mempool_sync backlog must offload and emit getdata"
    );

    // 8. Closing-session (`relay: false`) inv with contended `mempool_sync.backlog`
    //    must skip `try_backlog()`, not panic on `debug_assert!`, emit no getdata,
    //    and still emit `GetHeaders` for block items.
    _peers.unregister(sync_peer.id);
    let unknown_block2 = BlockHash::from_byte_array([0x45; 32]);
    let unknown3 = Wtxid::from_byte_array([0xe0; 32]);
    let peer8 = Arc::clone(&sync_peer);
    let msgs8 = run_contended_for(
        &sync_peer,
        Box::new(move |tx, rx| {
            let _g = peer8.mempool_sync.backlog();
            tx.send(()).unwrap();
            let _ = rx.recv_timeout(Duration::from_secs(3));
        }),
        NetworkMessage::Inv(vec![
            Inventory::Block(unknown_block2),
            Inventory::WTx(unknown3),
        ]),
        "closing-session mempool_sync backlog",
    );
    assert!(
        getdata_wtxids(&msgs8).is_empty(),
        "closing session must not emit getdata"
    );
    assert!(
        msgs8
            .iter()
            .any(|m| matches!(m, NetworkMessage::GetHeaders(_))),
        "closing session must still emit GetHeaders for block items"
    );

    assert_orphan_contention_beats(&mp, &peer, &run_contended, &getdata_wtxids);
}

type ContendedLockFn =
    Box<dyn FnOnce(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>) + Send>;
type RunContendedFn<'a> = &'a dyn Fn(
    ContendedLockFn,
    Vec<bitcoin::p2p::message_blockdata::Inventory>,
    &str,
) -> Vec<bitcoin::p2p::message::NetworkMessage>;

fn assert_orphan_contention_beats(
    mp: &Arc<MempoolHub>,
    peer: &Arc<rbitcoin_net::peers::LivePeer>,
    run_contended: RunContendedFn<'_>,
    getdata_wtxids: &dyn Fn(&[bitcoin::p2p::message::NetworkMessage]) -> Vec<Wtxid>,
) {
    use bitcoin::p2p::message_blockdata::Inventory;
    use std::time::Duration;

    // 9. Contended `recent_confirmed` on a parked orphan whose missing parent is
    //    confirmed must offload and drop the parent (no announcer recorded, no getdata).
    let parent9 = v2_spend(
        &[OutPoint::new(Txid::from_byte_array([0x91; 32]), 0)],
        vec![pay_true(COINBASE_SAT - 10_000)],
    );
    let orphan9 = v2_spend(
        &[OutPoint::new(parent9.compute_txid(), 0)],
        vec![pay_true(COINBASE_SAT - 20_000)],
    );
    let orphan9_w = orphan9.compute_wtxid();
    assert!(matches!(
        mp.admit_from(&orphan9, TxOrigin::Relay(Some(peer.id + 101))),
        Err(AcceptError::Orphaned { .. })
    ));
    mp.note_recent_confirmed(&[parent9]);
    let mp9 = Arc::clone(mp);
    let msgs9 = run_contended(
        Box::new(move |tx, rx| {
            let _g = mp9.recent_confirmed.lock().unwrap();
            tx.send(()).unwrap();
            let _ = rx.recv_timeout(Duration::from_secs(3));
        }),
        vec![Inventory::WTx(orphan9_w)],
        "recent_confirmed on parked orphan",
    );
    assert!(getdata_wtxids(&msgs9).is_empty());
    assert!(
        !mp.lock_read()
            .orphanage
            .has_announcer_for(&orphan9_w, peer.id),
        "confirmed parent must drop during offloaded orphan classification"
    );

    // 10. Held `mp.lock_read()` lets `read_or_contended` pass and `parent_req`
    //     schedule, stalls `try_add_orphan_announcer` (write lock), then retries
    //     idempotently without double-counting `ann_per_peer`.
    let orphan10 = v2_spend(
        &[OutPoint::new(Txid::from_byte_array([0x92; 32]), 0)],
        vec![pay_true(COINBASE_SAT - 20_000)],
    );
    let orphan10_w = orphan10.compute_wtxid();
    assert!(matches!(
        mp.admit_from(&orphan10, TxOrigin::Relay(Some(peer.id + 102))),
        Err(AcceptError::Orphaned { .. })
    ));
    let before_ann = mp
        .parent_req
        .lock()
        .unwrap()
        .ann_per_peer
        .get(&peer.id)
        .copied()
        .unwrap_or(0);
    let mp10 = Arc::clone(mp);
    let msgs10 = run_contended(
        Box::new(move |tx, rx| {
            let _g = mp10.lock_read();
            tx.send(()).unwrap();
            let _ = rx.recv_timeout(Duration::from_secs(3));
        }),
        vec![Inventory::WTx(orphan10_w)],
        "read lock stalls try_add_orphan_announcer",
    );
    assert!(getdata_wtxids(&msgs10).is_empty());
    assert!(
        mp.lock_read()
            .orphanage
            .has_announcer_for(&orphan10_w, peer.id),
        "offloaded retry must record orphan announcer"
    );
    let after_ann = mp
        .parent_req
        .lock()
        .unwrap()
        .ann_per_peer
        .get(&peer.id)
        .copied()
        .unwrap_or(0);
    assert_eq!(
        after_ann,
        before_ann + 1,
        "idempotent parent_req retry must not double-count ann_per_peer"
    );
}

/// Core reconsiderable-rejects 1p1c flow:
/// - child arriving after a low-fee parent parks as an orphan (never pairs via `extra_compact`),
/// - cross-peer parent resend does not pair another peer's orphan and skips UTXO revalidation
///   when the sender has no waiting orphan,
/// - same-peer resend admits 1p1c at static floor (0-fee v2 & TRUC) and raised rolling floor,
/// - live mempool grandparents resolve inside 1p1c,
/// - parent tentative insert does not raise its own child's pinned fee floor.
#[test]
fn reconsiderable_1p1c_same_peer_resend_floors_and_live_grandparent() {
    use rbitcoin_consensus::policy::{MAX_STANDARD_TX_WEIGHT, MIN_RELAY_FEE_RATE_SAT_PER_KVB};

    let (_store, q, cbs) = pad_cbs(13);
    let (_mp_dir, hub) = open_relay_hub(Arc::clone(&q));

    // 1. Static floor (0-fee v2): no extra_compact pairing, no cross-peer pairing,
    //    no UTXO revalidation on resent reconsiderable parent without waiting orphan.
    let (parent, child) = cpfp_pair(cbs[0], 0, 50_000, false);
    assert!(matches!(
        peer_tx(&hub, &parent, 7),
        Err(AcceptError::Policy("min relay fee"))
    ));
    assert!(hub.try_reconsiderable_reject(&parent.compute_wtxid()));
    assert!(matches!(
        peer_tx(&hub, &child, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(!hub.contains(&parent.compute_txid()) && hub.orphan_count() == 1);

    let reads_before = hub.meter_get_coin.load(Ordering::Relaxed);
    assert!(matches!(
        peer_tx(&hub, &parent, 8),
        Err(AcceptError::Policy("min relay fee"))
    ));
    assert_eq!(
        hub.meter_get_coin.load(Ordering::Relaxed),
        reads_before,
        "resent reconsiderable parent with no waiting orphan must skip UTXO reads"
    );
    assert_eq!(hub.orphan_count(), 1);
    assert_resent_parent_skips_write_lock(&hub, &parent);
    peer_tx(&hub, &parent, 7).expect("same-peer resend pairs 1p1c");
    assert!(hub.contains(&parent.compute_txid()) && hub.contains(&child.compute_txid()));
    assert_eq!(hub.orphan_count(), 0);

    // 2. Live mempool grandparent resolves in 1p1c.
    let gp = spend_true(cbs[1], 10_000, op_true_script());
    hub.admit(&gp).expect("live grandparent");
    let p_gp = v2_spend(
        &[OutPoint::new(gp.compute_txid(), 0)],
        vec![pay_true(gp.output[0].value.to_sat())],
    );
    let c_gp = v2_spend(
        &[OutPoint::new(p_gp.compute_txid(), 0)],
        vec![pay_true(p_gp.output[0].value.to_sat() - 50_000)],
    );
    assert!(matches!(
        peer_tx(&hub, &c_gp, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(&hub, &p_gp, 7).expect("1p1c over live mempool grandparent");
    assert!(hub.contains(&p_gp.compute_txid()) && hub.contains(&c_gp.compute_txid()));

    // 3. Raised rolling floor + TRUC pair.
    let (_mp_dir2, hub2) = open_relay_hub(Arc::clone(&q));
    hub2.lock_write().note_evicted_feerate(5_000);
    let (p_r, c_r) = cpfp_pair(cbs[2], 100, 50_000, true);
    assert!(matches!(
        peer_tx(&hub2, &p_r, 7),
        Err(AcceptError::Policy("mempool min fee"))
    ));
    assert!(matches!(
        peer_tx(&hub2, &c_r, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(&hub2, &p_r, 7).expect("TRUC pair clears raised rolling floor");
    assert!(hub2.contains(&p_r.compute_txid()) && hub2.contains(&c_r.compute_txid()));

    // 4. Pinned floor: parent's tentative insert fills 1-tx headroom without
    //    raising its own child's fee requirement.
    let floor = MIN_RELAY_FEE_RATE_SAT_PER_KVB;
    let lifted = floor + rbitcoin_mempool::accept::INCREMENTAL_RELAY_FEE_RATE_SAT_PER_KVB;
    let weight = cpfp_pair(cbs[3], 0, 0, false).1.weight().to_wu();
    let at_floor = (weight.div_ceil(4) * floor).div_ceil(1000);
    let (p_pin, c_pin) = cpfp_pair(cbs[3], at_floor - 1, at_floor + 1, false);
    let _dir_pin = tmp();
    let hub_pin = Arc::new(
        MempoolHub::open_with_weight(&_dir_pin, Arc::clone(&q), MAX_STANDARD_TX_WEIGHT).unwrap(),
    );
    hub_pin.set_relay_enabled(true);
    assert!(matches!(
        peer_tx(&hub_pin, &c_pin, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(&hub_pin, &p_pin, 7).expect("child clears pinned pre-insert floor");
    assert!(hub_pin.contains(&p_pin.compute_txid()) && hub_pin.contains(&c_pin.compute_txid()));
    assert_eq!(hub_pin.lock_read().mempool_min_fee_sat_kvb(), lifted);

    assert_sync_promote_1p1c_pair(&hub, cbs[4], cbs[5]);
    assert_async_promote_1p1c_announcers_and_diamonds(&hub, &cbs[6..]);
}

/// Resent reconsiderable parent with no pooled orphan answers without the write lock.
fn assert_resent_parent_skips_write_lock(hub: &Arc<MempoolHub>, parent: &Transaction) {
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let hold = Arc::clone(hub);
    let reader = std::thread::spawn(move || {
        let _g = hold.lock_read();
        locked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    locked_rx.recv().unwrap();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let resend = {
        let hub = Arc::clone(hub);
        let parent = parent.clone();
        std::thread::spawn(move || {
            let _ = done_tx.send(peer_tx(&hub, &parent, 8).err());
        })
    };
    let answered = done_rx.recv_timeout(std::time::Duration::from_secs(5));
    release_tx.send(()).unwrap();
    reader.join().unwrap();
    resend.join().unwrap();
    assert_eq!(
        answered,
        Ok(Some(AcceptError::Policy("min relay fee"))),
        "resent reconsiderable parent must skip write lock when no orphan is pooled"
    );
}

fn assert_async_promote_1p1c_announcers_and_diamonds(hub: &Arc<MempoolHub>, cbs: &[Txid]) {
    // a. Async promotion keeps the announcer as origin (peer 7 parks p & c, peer 8 sends g).
    let g_a = spend_true(cbs[0], 10_000, op_true_script());
    let p_a = v2_spend(
        &[OutPoint::new(g_a.compute_txid(), 0)],
        vec![pay_true(g_a.output[0].value.to_sat())],
    );
    let c_a = v2_spend(
        &[OutPoint::new(p_a.compute_txid(), 0)],
        vec![pay_true(p_a.output[0].value.to_sat() - 50_000)],
    );
    assert!(matches!(
        peer_tx(hub, &p_a, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(matches!(
        peer_tx(hub, &c_a, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(hub, &g_a, 8).expect("grandparent");
    assert!(
        hub.contains(&p_a.compute_txid()) && hub.contains(&c_a.compute_txid()),
        "async promotion must keep peer 7 as origin and pair with its child"
    );
    assert_eq!(hub.orphan_count(), 0);

    // b. Multi-announcer promotion: p announced by peers 3 and 9, c only by peer 9.
    let g_m = spend_true(cbs[1], 10_000, op_true_script());
    let p_m = v2_spend(
        &[OutPoint::new(g_m.compute_txid(), 0)],
        vec![pay_true(g_m.output[0].value.to_sat())],
    );
    let c_m = v2_spend(
        &[OutPoint::new(p_m.compute_txid(), 0)],
        vec![pay_true(p_m.output[0].value.to_sat() - 50_000)],
    );
    assert!(matches!(
        peer_tx(hub, &p_m, 3),
        Err(AcceptError::Orphaned { .. })
    ));
    assert_eq!(
        hub.orphan_write(|g| g.orphanage.add_announcer(&p_m.compute_wtxid(), 9)),
        Some(true)
    );
    assert!(matches!(
        peer_tx(hub, &c_m, 9),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(hub, &g_m, 8).expect("grandparent");
    assert!(
        hub.contains(&p_m.compute_txid()) && hub.contains(&c_m.compute_txid()),
        "promotion must try every announcer of a fee-rejected orphan parent"
    );
    assert_eq!(hub.orphan_count(), 0);

    // c. Diamond G -> P, C(G, P) across 4 distinct diamonds so at least one
    //    has P.wtxid < C.wtxid in BTreeSet order (P claimed before C).
    let mut p_before_c = false;
    for (i, cb) in cbs[2..6].iter().enumerate() {
        let g = v2_spend(
            &[OutPoint::new(*cb, 0)],
            vec![
                pay_true(COINBASE_SAT / 2),
                pay_true(COINBASE_SAT / 2 - 10_000),
            ],
        );
        let mut p = v2_spend(
            &[OutPoint::new(g.compute_txid(), 0)],
            vec![pay_true(COINBASE_SAT / 2)],
        );
        p.lock_time = bitcoin::absolute::LockTime::from_consensus(i as u32 + 1);
        let mut c = v2_spend(
            &[
                OutPoint::new(g.compute_txid(), 1),
                OutPoint::new(p.compute_txid(), 0),
            ],
            vec![pay_true(COINBASE_SAT - 60_000)],
        );
        c.lock_time = bitcoin::absolute::LockTime::from_consensus(i as u32 + 100);
        p_before_c |= p.compute_wtxid() < c.compute_wtxid();
        assert!(matches!(
            peer_tx(hub, &p, 7),
            Err(AcceptError::Orphaned { .. })
        ));
        assert!(matches!(
            peer_tx(hub, &c, 7),
            Err(AcceptError::Orphaned { .. })
        ));
        peer_tx(hub, &g, 8).expect("diamond grandparent");
        assert!(
            hub.contains(&p.compute_txid()) && hub.contains(&c.compute_txid()),
            "diamond {i} must admit both P and C regardless of claim order"
        );
        assert_eq!(hub.orphan_count(), 0);
    }
    assert!(p_before_c, "at least one diamond must claim P before C");
}

fn assert_sync_promote_1p1c_pair(hub: &Arc<MempoolHub>, cb_reorg: Txid, cb_blk: Txid) {
    // 5. Sync orphan promotion (reorg_reaccept and remove_for_block) pairs a
    //    low-fee orphan parent with its waiting same-peer child instead of
    //    dropping the parent and stranding the child.
    let gp_reorg = spend_true(cb_reorg, 10_000, op_true_script());
    let p_reorg = v2_spend(
        &[OutPoint::new(gp_reorg.compute_txid(), 0)],
        vec![pay_true(gp_reorg.output[0].value.to_sat())],
    );
    let c_reorg = v2_spend(
        &[OutPoint::new(p_reorg.compute_txid(), 0)],
        vec![pay_true(p_reorg.output[0].value.to_sat() - 50_000)],
    );
    assert!(matches!(
        peer_tx(hub, &p_reorg, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(matches!(
        peer_tx(hub, &c_reorg, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert_eq!(hub.reorg_reaccept(std::slice::from_ref(&gp_reorg)), 1);
    assert!(
        hub.contains(&p_reorg.compute_txid()) && hub.contains(&c_reorg.compute_txid()),
        "reorg_reaccept must promote low-fee orphan parent + waiting same-peer child as 1p1c"
    );
    assert_eq!(hub.orphan_count(), 0);

    let (p_blk, c_blk) = cpfp_pair(cb_blk, 0, 50_000, false);
    let oob_blk = v2_spend(
        &[OutPoint::new(p_blk.compute_txid(), 9)],
        vec![pay_true(1_000)],
    );
    hub.lock_write()
        .orphanage
        .insert_from(p_blk.clone(), BTreeSet::from([cb_blk]), Some(7));
    assert!(matches!(
        peer_tx(hub, &c_blk, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(matches!(
        peer_tx(hub, &oob_blk, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    hub.remove_for_block(&[cb_blk]);
    assert!(
        hub.contains(&p_blk.compute_txid()) && hub.contains(&c_blk.compute_txid()),
        "remove_for_block must skip bad child and promote low-fee orphan parent + waiting same-peer child as 1p1c"
    );
    assert_eq!(hub.orphan_count(), 0);
}

/// Modified fees, positive `prioritisetransaction` bypass on direct tx receipt,
/// and rolling-floor decay lone-parent admission.
#[test]
fn reconsiderable_1p1c_modified_fees_prioritise_bypass_and_floor_decay() {
    let (_store, q, cbs) = pad_cbs(4);
    let (_mp_dir, hub) = open_relay_hub(Arc::clone(&q));
    hub.lock_write().note_evicted_feerate(5_000);

    // 1. Negative parent delta keeps pair below floor; positive child delta lifts pair.
    let (p_neg, c_neg) = cpfp_pair(cbs[0], 100, 50_000, false);
    hub.prioritise_tx(p_neg.compute_txid(), -60_000);
    assert!(matches!(
        peer_tx(&hub, &c_neg, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(peer_tx(&hub, &p_neg, 7).is_err());
    assert!(!hub.contains(&p_neg.compute_txid()));

    let (p_pos, c_pos) = cpfp_pair(cbs[1], 0, 100, false);
    hub.prioritise_tx(c_pos.compute_txid(), 50_000);
    assert!(matches!(
        peer_tx(&hub, &c_pos, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(&hub, &p_pos, 7).expect("positive child delta lifts pair");
    assert!(hub.contains(&p_pos.compute_txid()) && hub.contains(&c_pos.compute_txid()));

    // 2. Positive parent delta bypasses reconsiderable fast-path on direct tx receipt.
    let (p_lift, _c_lift) = cpfp_pair(cbs[2], 100, 0, false);
    assert!(matches!(
        peer_tx(&hub, &p_lift, 7),
        Err(AcceptError::Policy("mempool min fee"))
    ));
    assert!(hub.try_reconsiderable_reject(&p_lift.compute_wtxid()));
    hub.prioritise_tx(p_lift.compute_txid(), 50_000);
    peer_tx(&hub, &p_lift, 7).expect("positive prioritise delta bypasses reconsiderable fast-path");
    assert!(hub.contains(&p_lift.compute_txid()));

    // 3. Rolling-floor decay lets a dust-free resent parent enter alone even if its
    //    waiting child pays 0 fee (promoted child fails alone without rolling back parent).
    let (p_dec, c_dec) = cpfp_pair(cbs[3], 100, 0, false);
    assert!(matches!(
        peer_tx(&hub, &p_dec, 7),
        Err(AcceptError::Policy("mempool min fee"))
    ));
    assert!(matches!(
        peer_tx(&hub, &c_dec, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    {
        let mut g = hub.lock_write();
        g.rolling_updated_ms = g
            .rolling_updated_ms
            .saturating_sub(4 * rbitcoin_mempool::accept::ROLLING_FEE_HALFLIFE_MS);
    }
    peer_tx(&hub, &p_dec, 7).expect("decayed floor admits dust-free parent alone");
    assert!(hub.contains(&p_dec.compute_txid()));
    assert!(!hub.contains(&c_dec.compute_txid()));
    let g = hub.lock_read();
    assert!(!g.orphanage.contains_wtxid(&c_dec.compute_wtxid()));
    assert!(g.orphanage.contains_wtxid(&c_neg.compute_wtxid()));
}

/// Reconsiderable rejects suppress `inv` re-downloads while still allowing
/// orphan parent `getdata`; orphans missing >1 reconsiderable non-segwit
/// parent or any hard-rejected parent are dropped and hard-rejected; resent
/// different-witness parents erase pooled orphans.
#[test]
fn reconsiderable_rejects_inv_suppression_and_orphan_parents() {
    use rbitcoin_net::peer::{on_inv_txid, on_inv_wtxid};
    use rbitcoin_net::tx_relay::InvSource;

    let RelayNode {
        _store,
        _mp_dir,
        hub,
        mp,
        peer,
        _peers,
        cbs,
    } = relay_node_with_peer();

    // 1. Reconsiderable parent suppresses both WTx and txid invs, while an
    //    orphan_parent row in ParentTracker is still emitted by take_due_parent_getdata.
    let p_rec = spend_true(cbs[0], 0, op_true_script());
    let p_txid = p_rec.compute_txid();
    let p_wtxid = p_rec.compute_wtxid();
    assert!(matches!(
        peer_tx(&mp, &p_rec, peer.id),
        Err(AcceptError::Policy("min relay fee"))
    ));
    assert!(mp.try_reconsiderable_reject(&p_wtxid));
    let mut capped = false;
    assert!(on_inv_wtxid(&hub, Some(&peer), true, &p_wtxid, &mut capped).is_none());
    let wtxid_scan = std::cell::OnceCell::new();
    assert!(on_inv_txid(&hub, Some(&peer), true, &p_txid, &mut capped, &wtxid_scan).is_none());

    // Direct txid announcement (non-orphan) is dropped as Reconsiderable, while
    // an orphan_parent announcement is still requested!
    let _ = mp.note_inv_tx_requested(
        InvSource {
            peer: peer.id + 1,
            preferred: true,
            wtxid_peers: false,
            relay_perm: false,
        },
        p_txid.to_byte_array(),
        100,
        false,
    );
    mp.schedule_orphan_parents(&[p_txid], peer.id, true, 100);
    let due = mp.take_due_parent_getdata(peer.id, 200);
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].hash, p_txid.to_byte_array());
    assert!(!due[0].wtxid);

    // 2. Orphan missing 2 reconsiderable non-segwit parents is rejected (hard-rejected
    //    by txid & wtxid) and never parked; if one parent is already live, it parks.
    let p_rec2 = spend_true(cbs[1], 0, op_true_script());
    assert!(matches!(
        peer_tx(&mp, &p_rec2, peer.id),
        Err(AcceptError::Policy("min relay fee"))
    ));
    let two_rec_child = v2_spend(
        &[
            OutPoint::new(p_txid, 0),
            OutPoint::new(p_rec2.compute_txid(), 0),
        ],
        vec![pay_true(COINBASE_SAT)],
    );
    assert!(matches!(
        peer_tx(&mp, &two_rec_child, peer.id),
        Err(AcceptError::Orphaned { fresh: false, .. })
    ));
    assert_eq!(mp.orphan_count(), 0);
    assert!(mp.try_recent_reject(&two_rec_child.compute_wtxid()));
    assert!(mp.try_recent_reject_txid(&two_rec_child.compute_txid()));

    assert_resent_reconsiderable_parent_rules(&mp, peer.id, p_txid, cbs[2]);
    assert_segwit_and_nonsegwit_reject_rules(&hub, &mp, &peer, cbs[0], cbs[1]);
    assert_deferred_reconsiderable_and_isolated_ask_back(&hub, &mp, &peer, cbs[0]);
}

fn assert_resent_reconsiderable_parent_rules(
    mp: &Arc<MempoolHub>,
    peer_id: u64,
    p_rec_txid: Txid,
    cb: Txid,
) {
    // 3. Resent reconsiderable parent with another witness while txid is already
    //    pooled erases the peer's pooled orphans. The witness is not a reject.
    let live_p = spend_true(cb, 10_000, op_true_script());
    let mut alt_p = live_p.clone();
    alt_p.input[0].witness = Witness::from_slice(&[vec![0x01]]);
    mp.note_reconsiderable_reject(alt_p.compute_wtxid());
    mp.admit(&live_p).expect("live parent");
    let live_c = spend_vout(
        OutPoint::new(live_p.compute_txid(), 0),
        COINBASE_SAT - 20_000,
    );
    mp.admit(&live_c).expect("live child");
    let mut alt_c = live_c.clone();
    alt_c.input[0].witness = Witness::from_slice(&[vec![0x02]]);
    mp.lock_write().orphanage.insert_from(
        alt_c.clone(),
        BTreeSet::from([live_p.compute_txid()]),
        Some(peer_id),
    );
    assert_eq!(mp.orphan_count(), 1);
    assert!(matches!(
        peer_tx(mp, &alt_p, peer_id),
        Err(AcceptError::Policy("txn-same-nonwitness-data-in-mempool"))
    ));
    assert!(
        !mp.try_recent_reject(&alt_p.compute_wtxid()),
        "known, not bad"
    );
    assert_eq!(mp.orphan_count(), 0);

    // Exact resend of pooled reconsiderable parent answers Duplicate and keeps parked orphan.
    let mut alt_c2 = live_c.clone();
    alt_c2.input[0].witness = Witness::from_slice(&[vec![0x03]]);
    let alt_c2_w = alt_c2.compute_wtxid();
    mp.note_reconsiderable_reject(live_p.compute_wtxid());
    mp.lock_write().orphanage.insert_from(
        alt_c2,
        BTreeSet::from([live_p.compute_txid()]),
        Some(peer_id),
    );
    assert_eq!(
        peer_tx(mp, &live_p, peer_id).expect_err("pooled"),
        AcceptError::Duplicate(live_p.compute_txid())
    );
    assert_eq!(mp.orphan_count(), 1, "exact resend must erase nothing");
    assert!(!mp.try_recent_reject(&live_p.compute_wtxid()));
    mp.lock_write().orphanage.remove_wtxid(&alt_c2_w);

    // When one of two reconsiderable parents is already live in the pool,
    // `rejected_orphan_parent` filters it out via `still_missing`, so a child
    // spending both parks instead of being rejected.
    let one_live_one_rec = v2_spend(
        &[
            OutPoint::new(live_p.compute_txid(), 0),
            OutPoint::new(p_rec_txid, 0),
        ],
        vec![pay_true(COINBASE_SAT - 30_000)],
    );
    let one_live_w = one_live_one_rec.compute_wtxid();
    assert!(matches!(
        peer_tx(mp, &one_live_one_rec, peer_id),
        Err(AcceptError::Orphaned { fresh: true, .. })
    ));
    assert!(mp.lock_read().orphanage.contains_wtxid(&one_live_w));
    mp.lock_write().orphanage.remove_wtxid(&one_live_w);
}

fn assert_deferred_reconsiderable_and_isolated_ask_back(
    hub: &rbitcoin_net::chain::ChainHub,
    mp: &Arc<MempoolHub>,
    peer: &Arc<rbitcoin_net::peers::LivePeer>,
    cb: Txid,
) {
    use rbitcoin_net::peer::{on_inv_txid, on_inv_wtxid, on_tx, PeerFollowState};
    use rbitcoin_net::tx_relay::{InvSource, ParentNote};

    // 5. Deferred ordinary txid inv of a reconsiderable tx is not fetched (Core AlreadyHaveTx).
    let mut p_def = spend_true(cb, 0, op_true_script());
    p_def.lock_time = bitcoin::absolute::LockTime::from_consensus(1);
    let p_def_txid = p_def.compute_txid();
    assert_eq!(
        p_def_txid.to_byte_array(),
        p_def.compute_wtxid().to_byte_array()
    );
    let src = |p| InvSource {
        peer: p,
        preferred: true,
        wtxid_peers: false,
        relay_perm: false,
    };
    assert_eq!(
        mp.note_inv_tx_requested(src(7), p_def_txid.to_byte_array(), 100, false),
        ParentNote::RequestNow
    );
    assert_eq!(
        mp.note_inv_tx_requested(src(8), p_def_txid.to_byte_array(), 100, false),
        ParentNote::Deferred
    );
    assert!(matches!(
        peer_tx(mp, &p_def, 7),
        Err(AcceptError::Policy("min relay fee"))
    ));
    mp.resolve_tx_request(Some(7), &p_def_txid, &p_def.compute_wtxid(), false);
    assert!(mp.take_due_parent_getdata(8, 10_000).is_empty());

    // 6. Isolated local tx is asked back after an earlier fee reject; its return ends isolated sends.
    mp.set_isolated_broadcast(true);
    let asks_back = |tx: &Transaction| {
        let mut capped = false;
        let scan = std::cell::OnceCell::new();
        (
            on_inv_wtxid(hub, Some(peer), true, &tx.compute_wtxid(), &mut capped).is_some(),
            on_inv_txid(
                hub,
                Some(peer),
                true,
                &tx.compute_txid(),
                &mut capped,
                &scan,
            )
            .is_some(),
        )
    };
    let mut p_iso = spend_true(cb, 0, op_true_script());
    p_iso.lock_time = bitcoin::absolute::LockTime::from_consensus(2);
    let c_iso = spend_vout(
        OutPoint::new(p_iso.compute_txid(), 0),
        p_iso.output[0].value.to_sat() - 50_000,
    );
    assert!(matches!(
        peer_tx(mp, &p_iso, peer.id),
        Err(AcceptError::Policy("min relay fee"))
    ));
    assert_eq!(asks_back(&p_iso), (false, false), "not local, not live");
    block_on(mp.accept_package_async(vec![p_iso.clone(), c_iso.clone()])).expect("local package");
    assert!(mp.skip_standing_inv(&p_iso.compute_txid()));
    assert!(mp.try_reconsiderable_reject(&p_iso.compute_wtxid()));
    assert_eq!(
        asks_back(&p_iso),
        (true, true),
        "isolated local tx asked back"
    );
    let (out_tx, _out_rx) = peer_out_channel();
    let mut follow = PeerFollowState::new();
    block_on(on_tx(hub, &out_tx, &mut follow, Some(peer), &p_iso)).expect("returned tx");
    assert!(!mp.skip_standing_inv(&p_iso.compute_txid()));
    assert_eq!(asks_back(&p_iso), (false, false), "live and not local");

    // 6b. Hard-rejected echo of an isolated local tx must also end isolated sends.
    assert!(mp.skip_standing_inv(&c_iso.compute_txid()));
    mp.note_recent_reject(c_iso.compute_wtxid());
    assert_eq!(
        asks_back(&c_iso),
        (true, true),
        "hard-rejected isolated local tx asked back"
    );
    block_on(on_tx(hub, &out_tx, &mut follow, Some(peer), &c_iso))
        .expect("returned hard-rejected tx");
    assert!(
        !mp.skip_standing_inv(&c_iso.compute_txid()),
        "hard-rejected echo must end isolated sends"
    );
    assert_eq!(asks_back(&c_iso), (false, false), "live and not local");
}

fn assert_segwit_and_nonsegwit_reject_rules(
    hub: &rbitcoin_net::chain::ChainHub,
    mp: &Arc<MempoolHub>,
    peer: &Arc<rbitcoin_net::peers::LivePeer>,
    cb_nonseg: Txid,
    cb_sw: Txid,
) {
    use bitcoin::hashes::Hash;
    use rbitcoin_net::peer::{on_inv_txid, on_inv_wtxid};

    // 4. Hard-rejected non-segwit parent (policy `non-final`) disqualifies its
    //    orphan via `rejected_orphan_parent` (recorded by txid & wtxid); segwit
    //    script-invalid parent keys only wtxid so a malleated witness cannot
    //    disqualify the child; segwit reconsiderable parent suppresses WTx invs
    //    without suppressing txid invs (Core parity).
    let mut bad_nonseg = spend_true(cb_nonseg, 10_000, op_true_script());
    bad_nonseg.input[0].sequence = bitcoin::Sequence::ENABLE_RBF_NO_LOCKTIME;
    bad_nonseg.lock_time = bitcoin::absolute::LockTime::from_height(500_000).unwrap();
    assert!(matches!(
        peer_tx(mp, &bad_nonseg, peer.id),
        Err(AcceptError::NotFinal)
    ));
    let bad_nonseg_child = spend_vout(
        OutPoint::new(bad_nonseg.compute_txid(), 0),
        COINBASE_SAT - 20_000,
    );
    assert!(matches!(
        peer_tx(mp, &bad_nonseg_child, peer.id),
        Err(AcceptError::Orphaned { fresh: false, .. })
    ));
    assert_eq!(mp.orphan_count(), 0);
    assert!(mp.try_recent_reject(&bad_nonseg_child.compute_wtxid()));
    assert!(mp.try_recent_reject_txid(&bad_nonseg_child.compute_txid()));

    let p2wsh = ScriptBuf::new_p2wsh(&bitcoin::WScriptHash::hash(op_true_script().as_bytes()));
    let fund_sw = spend_true(cb_sw, 10_000, p2wsh);
    mp.admit(&fund_sw).expect("p2wsh fund");
    let mut bad_sw = v2_spend(
        &[OutPoint::new(fund_sw.compute_txid(), 0)],
        vec![pay_true(fund_sw.output[0].value.to_sat() - 10_000)],
    );
    bad_sw.input[0].witness = Witness::from_slice(&[vec![0x00], op_true_script().into_bytes()]);
    assert_ne!(
        bad_sw.compute_txid().to_byte_array(),
        bad_sw.compute_wtxid().to_byte_array()
    );
    assert!(matches!(
        peer_tx(mp, &bad_sw, peer.id),
        Err(AcceptError::Script(_))
    ));
    let sw_child = spend_vout(
        OutPoint::new(bad_sw.compute_txid(), 0),
        bad_sw.output[0].value.to_sat() - 10_000,
    );
    assert!(matches!(
        peer_tx(mp, &sw_child, peer.id),
        Err(AcceptError::Orphaned { fresh: true, .. })
    ));
    assert_eq!(mp.orphan_count(), 1);

    let mut sw_rec = v2_spend(
        &[OutPoint::new(fund_sw.compute_txid(), 0)],
        vec![pay_true(fund_sw.output[0].value.to_sat())],
    );
    sw_rec.input[0].witness = Witness::from_slice(&[op_true_script().into_bytes()]);
    assert_ne!(
        sw_rec.compute_txid().to_byte_array(),
        sw_rec.compute_wtxid().to_byte_array()
    );
    assert!(matches!(
        peer_tx(mp, &sw_rec, peer.id),
        Err(AcceptError::Policy("min relay fee"))
    ));
    let mut capped = false;
    assert!(on_inv_wtxid(hub, Some(peer), true, &sw_rec.compute_wtxid(), &mut capped).is_none());
    let wtxid_scan2 = std::cell::OnceCell::new();
    assert!(
        on_inv_txid(
            hub,
            Some(peer),
            true,
            &sw_rec.compute_txid(),
            &mut capped,
            &wtxid_scan2,
        )
        .is_some(),
        "segwit reconsiderable parent must not suppress txid invs"
    );
}

/// Anti-censorship fee-pair eviction and 1p1c failure matrix:
/// - A fee failure caches only the pair. The child stays parked for every
///   announcer and is NOT marked reconsiderable.
/// - Child script failure and out-of-range parent vout return the parent's own fee
///   error (ban score 0), cache package hash, drop the bad child, and retry the next
///   candidate from the same peer.
/// - Parent script failure leaves the child parked without caching package hash.
/// - A child stripped of its witness is dropped without its txid being marked.
#[test]
fn reconsiderable_1p1c_anti_censorship_and_failure_matrix() {
    let (_store, q, cbs) = pad_cbs(8);
    let (_mp_dir, hub) = open_relay_hub(Arc::clone(&q));

    // 1. Anti-censorship: peer 8 parks honest child; attacker peer 7 co-announces
    //    the child and sends an oversized stuffed-witness version of the parent so
    //    the pair fails fee. The child stays parked for both and is NOT marked
    //    reconsiderable, so peer 8 succeeds.
    let (honest_p, honest_c) = cpfp_pair(cbs[0], 0, 200, false);
    let mut stuffed_p = honest_p.clone();
    stuffed_p.input[0].witness = Witness::from_slice(&[vec![0x51; 20_000]]);
    assert_eq!(stuffed_p.compute_txid(), honest_p.compute_txid());
    assert_ne!(stuffed_p.compute_wtxid(), honest_p.compute_wtxid());

    assert!(matches!(
        peer_tx(&hub, &honest_c, 8),
        Err(AcceptError::Orphaned { .. })
    ));
    assert_eq!(
        hub.orphan_write(|g| g.orphanage.add_announcer(&honest_c.compute_wtxid(), 7)),
        Some(true)
    );
    let err = peer_tx(&hub, &stuffed_p, 7).expect_err("stuffed pair fails fee");
    assert!(
        matches!(err, AcceptError::Policy("min relay fee")),
        "{err:?}"
    );
    assert!(hub.try_reconsiderable_reject(&package_hash(&stuffed_p, &honest_c)));
    assert!(
        !hub.try_reconsiderable_reject(&honest_c.compute_wtxid()),
        "co-announced child must NOT be marked reconsiderable"
    );
    assert!(hub
        .lock_read()
        .orphanage
        .has_announcer_for(&honest_c.compute_wtxid(), 8));
    assert!(hub
        .lock_read()
        .orphanage
        .has_announcer_for(&honest_c.compute_wtxid(), 7));

    peer_tx(&hub, &honest_p, 8).expect("honest peer 8 still admits 1p1c pair");
    assert!(hub.contains(&honest_p.compute_txid()) && hub.contains(&honest_c.compute_txid()));
    assert_eq!(hub.orphan_count(), 0);

    assert_1p1c_child_and_parent_failure_matrix(&hub, cbs[1], cbs[2]);
    assert_1p1c_stripped_child(&hub, cbs[2]);
    assert_1p1c_cluster_anti_censorship(&hub, cbs[3]);
    assert_1p1c_cap_and_missing_prevout_matrix(&hub, cbs[4], cbs[5], cbs[6], cbs[7]);
}

/// Two ways a peer could keep an honest 1p1c pair out until the next block
/// (Core #36506). It relays the pair's child with a padded copy of the parent,
/// or sends a parent we already have without its witness.
#[test]
fn a_bad_copy_of_the_parent_does_not_block_the_honest_pair() {
    use bitcoin::hashes::Hash;
    use rbitcoin_net::peer::on_inv_wtxid;
    let RelayNode {
        _store,
        _mp_dir,
        hub,
        mp,
        peer,
        _peers,
        cbs,
    } = relay_node_with_peer();
    let attacker = peer.id + 1;

    // The attacker is first, so no one else has announced the child yet.
    let (parent, child) = cpfp_pair(cbs[0], 0, 200, false);
    let mut padded = parent.clone();
    padded.input[0].witness = Witness::from_slice(&[vec![0x51; 20_000]]);
    assert!(matches!(
        peer_tx(&mp, &child, attacker),
        Err(AcceptError::Orphaned { .. })
    ));
    let err = peer_tx(&mp, &padded, attacker).expect_err("the padded pair is too cheap");
    assert!(
        matches!(err, AcceptError::Policy("min relay fee")),
        "{err:?}"
    );
    // The honest peer's announcement of the child counts, and its parent
    // finds the child.
    let mut capped = false;
    let ask = on_inv_wtxid(&hub, Some(&peer), true, &child.compute_wtxid(), &mut capped);
    if ask.is_some() {
        let _ = peer_tx(&mp, &child, peer.id);
    }
    peer_tx(&mp, &parent, peer.id).expect("the honest pair enters");
    assert!(mp.contains(&parent.compute_txid()) && mp.contains(&child.compute_txid()));

    // The stripped copy's wtxid is the txid. It is a known tx, not a bad one.
    let p2wsh = ScriptBuf::new_p2wsh(&bitcoin::WScriptHash::hash(op_true_script().as_bytes()));
    let fund = spend_true(cbs[1], 10_000, p2wsh);
    mp.admit(&fund).expect("p2wsh fund");
    let value = fund.output[0].value.to_sat() - 10_000;
    let mut known = v2_spend(
        &[OutPoint::new(fund.compute_txid(), 0)],
        vec![pay_true(value)],
    );
    let stripped = known.clone();
    known.input[0].witness = Witness::from_slice(&[op_true_script().into_bytes()]);
    peer_tx(&mp, &known, peer.id).expect("parent with its witness");
    assert!(matches!(
        peer_tx(&mp, &stripped, attacker),
        Err(AcceptError::Policy("txn-same-nonwitness-data-in-mempool"))
    ));
    mp.set_expiry_hours(1);
    mp.note_mock_now(mp.relay_now_secs() + 3_605);
    assert!(mp.expire_stale() > 0 && !mp.contains(&known.compute_txid()));
    let spender = spend_vout(OutPoint::new(known.compute_txid(), 0), value - 10_000);
    let parked = peer_tx(&mp, &spender, peer.id);
    assert!(
        matches!(parked, Err(AcceptError::Orphaned { fresh: true, .. })),
        "{parked:?}"
    );
}

fn assert_1p1c_child_and_parent_failure_matrix(
    hub: &Arc<MempoolHub>,
    cb_retry: Txid,
    cb_fail: Txid,
) {
    use rbitcoin_net::peer::tx_reject_ban_score;

    // 2. Child script failure + out-of-range parent vout:
    //    Park good child first, then out-of-range vout child, then script-failing child
    //    (all from peer 7). Sending parent retries across both bad children (within cap 3)
    //    and admits (parent, good_child).
    let p_retry = v2_spend(
        &[OutPoint::new(cb_retry, 0)],
        vec![
            pay_true(COINBASE_SAT / 2),
            tx_out(COINBASE_SAT / 2, ScriptBuf::from_bytes(vec![0x00])),
        ],
    );
    let pid_retry = p_retry.compute_txid();
    let good_c = v2_spend(
        &[OutPoint::new(pid_retry, 0)],
        vec![pay_true(COINBASE_SAT / 2 - 50_000)],
    );
    let oob_c = v2_spend(&[OutPoint::new(pid_retry, 9)], vec![pay_true(1_000)]);
    let bad_script_c = v2_spend(
        &[OutPoint::new(pid_retry, 1)],
        vec![pay_true(COINBASE_SAT / 2 - 50_000)],
    );
    for c in [&good_c, &oob_c, &bad_script_c] {
        assert!(matches!(
            peer_tx(hub, c, 7),
            Err(AcceptError::Orphaned { .. })
        ));
    }
    peer_tx(hub, &p_retry, 7).expect("bounded retry skips bad_script and oob, admits good_c");
    assert!(hub.contains(&pid_retry) && hub.contains(&good_c.compute_txid()));
    assert!(hub.try_reconsiderable_reject(&package_hash(&p_retry, &bad_script_c)));
    assert!(hub.try_reconsiderable_reject(&package_hash(&p_retry, &oob_c)));

    // 3. Single script-failing child returns parent's own fee error (ban score 0),
    //    while parent script failure leaves child parked without caching package hash.
    let p_bad_c = v2_spend(
        &[OutPoint::new(cb_fail, 0)],
        vec![tx_out(COINBASE_SAT, ScriptBuf::from_bytes(vec![0x00]))],
    );
    let c_bad_only = v2_spend(
        &[OutPoint::new(p_bad_c.compute_txid(), 0)],
        vec![pay_true(COINBASE_SAT - 50_000)],
    );
    assert!(matches!(
        peer_tx(hub, &c_bad_only, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    let err = peer_tx(hub, &p_bad_c, 7).expect_err("child script fails");
    assert!(
        matches!(err, AcceptError::Policy("min relay fee")),
        "{err:?}"
    );
    assert_eq!(tx_reject_ban_score(&err), 0);

    // Parent script failure leaves child parked and does NOT cache package hash.
    let mut bad_parent = v2_spend(&[OutPoint::new(cb_fail, 0)], vec![pay_true(COINBASE_SAT)]);
    bad_parent.input[0].script_sig = ScriptBuf::from_bytes(vec![0x6a]); // OP_RETURN fails script
    let c_wait = v2_spend(
        &[OutPoint::new(bad_parent.compute_txid(), 0)],
        vec![pay_true(COINBASE_SAT - 50_000)],
    );
    assert!(matches!(
        peer_tx(hub, &c_wait, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    let err = peer_tx(hub, &bad_parent, 7).expect_err("parent script fails");
    assert!(matches!(err, AcceptError::Script(_)), "{err:?}");
    assert_eq!(tx_reject_ban_score(&err), 10);
    assert!(!hub.try_reconsiderable_reject(&package_hash(&bad_parent, &c_wait)));
    assert!(hub
        .lock_read()
        .orphanage
        .contains_wtxid(&c_wait.compute_wtxid()));
}

/// A child stripped of its witness is dropped with its package hash cached.
/// Its txid is the signed child's, so that id is not marked.
fn assert_1p1c_stripped_child(hub: &Arc<MempoolHub>, cb: Txid) {
    let p_wpkh = v2_spend(
        &[OutPoint::new(cb, 0)],
        vec![tx_out(
            COINBASE_SAT,
            ScriptBuf::new_p2wpkh(&wpkh_key().1.wpubkey_hash()),
        )],
    );
    let c_stripped = v2_spend(
        &[OutPoint::new(p_wpkh.compute_txid(), 0)],
        vec![pay_true(COINBASE_SAT - 50_000)],
    );
    let mut c_signed = c_stripped.clone();
    sign_wpkh_input(&mut c_signed, Amount::from_sat(COINBASE_SAT));
    let stripped_id = c_stripped.compute_wtxid();
    assert!(matches!(
        peer_tx(hub, &c_stripped, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(hub, &p_wpkh, 7).expect_err("stripped child fails the pair");
    assert!(hub.try_reconsiderable_reject(&package_hash(&p_wpkh, &c_stripped)));
    assert!(!hub.try_reconsiderable_reject(&stripped_id));
    assert!(!hub.try_recent_reject(&stripped_id));
    assert!(!hub.lock_read().orphanage.contains_wtxid(&stripped_id));
    assert!(matches!(
        peer_tx(hub, &c_signed, 8),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(hub, &p_wpkh, 8).expect("signed pair");
    assert!(hub.contains(&c_signed.compute_txid()));
}

/// The key behind every P2WPKH output in the stripped-witness tests.
fn wpkh_key() -> (bitcoin::secp256k1::SecretKey, bitcoin::CompressedPublicKey) {
    let secp = bitcoin::secp256k1::Secp256k1::new();
    let sk = bitcoin::secp256k1::SecretKey::from_slice(&[0x47; 32]).unwrap();
    (sk, bitcoin::CompressedPublicKey(sk.public_key(&secp)))
}

/// Puts the signed P2WPKH witness on input 0 of `tx`, which spends `value`.
fn sign_wpkh_input(tx: &mut Transaction, value: Amount) {
    use bitcoin::sighash::{EcdsaSighashType, SighashCache};
    let secp = bitcoin::secp256k1::Secp256k1::new();
    let (sk, pk) = wpkh_key();
    let digest = SighashCache::new(&*tx)
        .p2wpkh_signature_hash(
            0,
            &ScriptBuf::new_p2wpkh(&pk.wpubkey_hash()),
            value,
            EcdsaSighashType::All,
        )
        .unwrap();
    let msg = bitcoin::secp256k1::Message::from_digest(digest.to_byte_array());
    let sig = bitcoin::ecdsa::Signature::sighash_all(secp.sign_ecdsa(&msg, &sk));
    tx.input[0].witness = Witness::p2wpkh(&sig, &pk.0);
}

/// A copy of a segwit tx with its witness removed keeps the txid. Peer 7
/// sends that copy first. It says nothing about the real tx: the child that
/// peer 8 sends is parked, and the signed parent brings both in. Native and
/// P2SH-wrapped P2WPKH parents behave alike. The same journey with a parent
/// that has no witness to lose drops the child.
#[test]
fn stripped_parent_copy_does_not_reject_the_signed_parent_or_its_child() {
    let (_store, _mp_dir, _q, cbs, hub) = pad_relay_hub(12);
    let wpkh = ScriptBuf::new_p2wpkh(&wpkh_key().1.wpubkey_hash());
    let push_program = bitcoin::script::Builder::new()
        .push_slice(<&bitcoin::script::PushBytes>::try_from(wpkh.as_bytes()).unwrap())
        .into_script();
    let nested = ScriptBuf::new_p2sh(&wpkh.script_hash());
    for (name, cb, spk, script_sig) in [
        ("p2wpkh", cbs[0], wpkh.clone(), ScriptBuf::new()),
        ("p2sh-p2wpkh", cbs[1], nested, push_program),
    ] {
        let fund = spend_true(cb, 1_000, spk);
        hub.admit(&fund).expect(name);
        let value = fund.output[0].value;
        let mut parent = spend_vout(
            OutPoint::new(fund.compute_txid(), 0),
            value.to_sat() - 1_000,
        );
        parent.input[0].script_sig = script_sig;
        let stripped = parent.clone();
        sign_wpkh_input(&mut parent, value);
        assert_eq!(stripped.compute_txid(), parent.compute_txid());
        let pid = parent.compute_txid();
        let child = spend_vout(OutPoint::new(pid, 0), value.to_sat() - 2_000);

        let err = hub
            .admit_from(&stripped, TxOrigin::Relay(Some(7)))
            .expect_err(name);
        assert!(matches!(err, AcceptError::Script(_)), "{name}: {err}");
        assert!(!hub.try_recent_reject_txid(&pid), "{name}: txid rejected");

        let err = hub
            .admit_from(&child, TxOrigin::Relay(Some(8)))
            .expect_err(name);
        assert!(
            matches!(&err, AcceptError::Orphaned { missing, .. } if missing.contains(&pid)),
            "{name}: {err}"
        );
        hub.admit_from(&parent, TxOrigin::Relay(Some(8)))
            .expect(name);
        assert!(hub.contains(&pid), "{name}: signed parent");
        assert!(hub.contains(&child.compute_txid()), "{name}: child");
    }

    let fund = spend_true(cbs[2], 1_000, ScriptBuf::from_bytes(vec![0x00]));
    hub.admit(&fund).expect("legacy fund");
    let bad = spend_vout(OutPoint::new(fund.compute_txid(), 0), 1_000_000);
    let err = hub
        .admit_from(&bad, TxOrigin::Relay(Some(7)))
        .expect_err("legacy script fails");
    assert!(matches!(err, AcceptError::Script(_)), "{err}");
    let child = spend_vout(OutPoint::new(bad.compute_txid(), 0), 999_000);
    let err = hub
        .admit_from(&child, TxOrigin::Relay(Some(8)))
        .expect_err("child of an invalid parent");
    assert!(matches!(err, AcceptError::MissingPrevout(_)), "{err}");
}

/// Expiry of a tx takes every descendant with it, including a child whose
/// admit runs at the same time. A read guard held over both makes their
/// writes queue, and ids that are not in the pool lengthen the expired list
/// so the admit reaches its commit while the expiry is still collecting.
#[test]
fn expiry_leaves_no_child_admitted_during_the_pass() {
    let (_store, _mp_dir, _q, cbs, hub) = pad_relay_hub(12);
    let mut roots: Vec<Txid> = (0..60_000u32)
        .map(|i| {
            let mut b = [0xa5u8; 32];
            b[..4].copy_from_slice(&i.to_le_bytes());
            Txid::from_byte_array(b)
        })
        .collect();
    for cb in &cbs[..4] {
        let parent = spend_true(*cb, 1_000, op_true_script());
        let pid = parent.compute_txid();
        let value = parent.output[0].value.to_sat();
        let child = spend_vout(OutPoint::new(pid, 0), value - 1_000);
        hub.admit(&parent).expect("parent");
        roots.insert(0, pid);
        std::thread::scope(|s| {
            let queued = hub.lock_read();
            s.spawn(|| hub.remove_expired_roots(&roots));
            std::thread::sleep(Duration::from_millis(2));
            s.spawn(|| hub.admit(&child));
            std::thread::sleep(Duration::from_millis(250));
            drop(queued);
        });
        roots.remove(0);
        assert!(!hub.contains(&pid), "expired parent is gone");
        assert!(
            !hub.lock_read().graph.contains(&child.compute_txid()),
            "a live child spends an expired parent"
        );
    }
}

fn assert_1p1c_cluster_anti_censorship(hub: &Arc<MempoolHub>, cb_cluster: Txid) {
    use bitcoin::hashes::Hash;

    // 4. ClusterTooLarge anti-censorship: a stuffed-witness segwit parent that
    //    passes scripts and clears package fee, but pushes parent + child over
    //    the 101 kvB cluster limit, must drop only the attacker's announcement
    //    and leave the honest co-announcer's child parked.
    let mut redeem_bytes = vec![0x6du8; 25]; // 25 x OP_2DROP pops 50 items
    redeem_bytes.push(0x51); // OP_TRUE
    let redeem = ScriptBuf::from_bytes(redeem_bytes);
    let p2wsh = ScriptBuf::new_p2wsh(&bitcoin::WScriptHash::hash(redeem.as_bytes()));
    let fund = spend_true(cb_cluster, 10_000, p2wsh);
    hub.admit(&fund).expect("fund p2wsh");

    let base_p = v2_spend(
        &[OutPoint::new(fund.compute_txid(), 0)],
        vec![pay_true(fund.output[0].value.to_sat())],
    );
    let mut honest_p = base_p.clone();
    let mut lean_wit: Vec<Vec<u8>> = vec![Vec::new(); 50];
    lean_wit.push(redeem.to_bytes());
    honest_p.input[0].witness = Witness::from_slice(&lean_wit);

    let mut stuffed_p = base_p;
    let mut fat_wit: Vec<Vec<u8>> = vec![vec![0x01; 500]; 50];
    fat_wit.push(redeem.to_bytes());
    stuffed_p.input[0].witness = Witness::from_slice(&fat_wit);
    assert_eq!(stuffed_p.compute_txid(), honest_p.compute_txid());

    // ~96 kvB child (~384 kWU): fits with honest_p + fund (< 404 kWU), exceeds
    // 404 kWU cluster limit with stuffed_p (~25.5 kWU).
    let mut pad_script = vec![0x6a, 0x4e]; // OP_RETURN OP_PUSHDATA4
    let pad_len: u32 = 96_000;
    pad_script.extend_from_slice(&pad_len.to_le_bytes());
    pad_script.resize(pad_script.len() + pad_len as usize, 0x42);
    let big_c = v2_spend(
        &[OutPoint::new(honest_p.compute_txid(), 0)],
        vec![
            pay_true(honest_p.output[0].value.to_sat() - 200_000),
            tx_out(0, ScriptBuf::from_bytes(pad_script)),
        ],
    );
    assert!(matches!(
        peer_tx(hub, &big_c, 8),
        Err(AcceptError::Orphaned { .. })
    ));
    assert_eq!(
        hub.orphan_write(|g| g.orphanage.add_announcer(&big_c.compute_wtxid(), 7)),
        Some(true)
    );
    let err = peer_tx(hub, &stuffed_p, 7).expect_err("stuffed parent trips cluster limit");
    assert!(
        matches!(err, AcceptError::Policy("min relay fee")),
        "{err:?}"
    );
    assert!(
        !hub.try_reconsiderable_reject(&big_c.compute_wtxid()),
        "ClusterTooLarge must not mark co-announced child reconsiderable"
    );
    assert!(
        hub.lock_read()
            .orphanage
            .has_announcer_for(&big_c.compute_wtxid(), 8),
        "honest co-announcer must stay parked after ClusterTooLarge"
    );
    assert!(hub
        .lock_read()
        .orphanage
        .has_announcer_for(&big_c.compute_wtxid(), 7));
    peer_tx(hub, &honest_p, 8).expect("lean honest parent rescues big_c");
    assert!(hub.contains(&honest_p.compute_txid()) && hub.contains(&big_c.compute_txid()));
}

fn assert_1p1c_cap_and_missing_prevout_matrix(
    hub: &Arc<MempoolHub>,
    cb_cap: Txid,
    cb_skip: Txid,
    cb_temp: Txid,
    cb_neg: Txid,
) {
    // 5. Exhaust 3-candidate cap: 3 bad newest children fail on the first parent
    //    delivery (returning parent's fee error and leaving the 4th good child
    //    parked), and a second delivery admits (parent, good_child).
    let (p_cap, good_cap) = cpfp_pair(cb_cap, 0, 50_000, false);
    assert!(matches!(
        peer_tx(hub, &good_cap, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    for vout in 5..8u32 {
        let bad = v2_spend(
            &[OutPoint::new(p_cap.compute_txid(), vout)],
            vec![pay_true(1_000)],
        );
        assert!(matches!(
            peer_tx(hub, &bad, 7),
            Err(AcceptError::Orphaned { .. })
        ));
    }
    assert!(matches!(
        peer_tx(hub, &p_cap, 7),
        Err(AcceptError::Policy("min relay fee"))
    ));
    assert!(
        !hub.contains(&p_cap.compute_txid())
            && hub
                .lock_read()
                .orphanage
                .contains_wtxid(&good_cap.compute_wtxid()),
        "3-candidate cap stops before the 4th child"
    );
    peer_tx(hub, &p_cap, 7).expect("second delivery reaches the 4th good child");
    assert!(hub.contains(&p_cap.compute_txid()) && hub.contains(&good_cap.compute_txid()));

    // 6. Stuck MissingPrevout child: a newer child whose other input vanished
    //    returns the parent's own fee error when it is the sole candidate (peer 8)
    //    and is skipped in favor of an older valid child (peer 7) without being
    //    evicted or cached.
    let temp = spend_true(cb_temp, 1_000, op_true_script());
    hub.admit(&temp).expect("temp live parent");
    let (p_skip, good_skip) = cpfp_pair(cb_skip, 0, 50_000, false);
    assert!(matches!(
        peer_tx(hub, &good_skip, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    let stuck_c = v2_spend(
        &[
            OutPoint::new(p_skip.compute_txid(), 0),
            OutPoint::new(temp.compute_txid(), 0),
        ],
        vec![pay_true(COINBASE_SAT)],
    );
    assert!(matches!(
        peer_tx(hub, &stuck_c, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert_eq!(
        hub.orphan_write(|g| g.orphanage.add_announcer(&stuck_c.compute_wtxid(), 8)),
        Some(true)
    );
    let repl = spend_true(cb_temp, 50_000, op_true_script());
    hub.admit(&repl)
        .expect("replace temp so stuck_c's other input vanishes");
    let solo_err = peer_tx(hub, &p_skip, 8).expect_err("sole stuck child cannot pair");
    assert!(
        matches!(solo_err, AcceptError::Policy("min relay fee")),
        "must return parent's own fee error, got {solo_err:?}"
    );
    peer_tx(hub, &p_skip, 7)
        .expect("stuck MissingPrevout child skipped in favor of older good_skip");
    assert!(hub.contains(&p_skip.compute_txid()) && hub.contains(&good_skip.compute_txid()));
    assert!(
        hub.lock_read()
            .orphanage
            .contains_wtxid(&stuck_c.compute_wtxid()),
        "stuck MissingPrevout child stays parked without caching"
    );
    assert_1p1c_negative_fee_child_hard_reject(hub, cb_neg);
}

fn assert_1p1c_negative_fee_child_hard_reject(hub: &Arc<MempoolHub>, cb_neg: Txid) {
    // 7. Negative-fee child is a hard reject (TX_CONSENSUS), evicted, and parent
    //    answers with its own fee error.
    let (p_neg_alt, _) = cpfp_pair(cb_neg, 0, 0, false);
    let neg_c = v2_spend(
        &[OutPoint::new(p_neg_alt.compute_txid(), 0)],
        vec![pay_true(COINBASE_SAT + 1_000)],
    );
    assert!(matches!(
        peer_tx(hub, &p_neg_alt, 7),
        Err(AcceptError::Policy("min relay fee"))
    ));
    assert!(matches!(
        peer_tx(hub, &neg_c, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert_eq!(
        peer_tx(hub, &p_neg_alt, 7).expect_err("invalid child carries no parent"),
        AcceptError::Policy("min relay fee")
    );
    let neg_cw = neg_c.compute_wtxid();
    assert!(
        hub.try_recent_reject(&neg_cw),
        "negative-fee child is hard reject"
    );
    assert!(!hub.try_reconsiderable_reject(&neg_cw));
    assert!(!hub.lock_read().orphanage.contains_wtxid(&neg_cw));
}

/// An announcer update waiting for the mempool write lock does not hold
/// `parent_req`, so a session's due-parent pass still returns while the
/// write lock is held elsewhere.
#[test]
fn announcer_update_waiting_on_write_lock_leaves_parent_tracker_free() {
    use std::time::{Duration, Instant};

    let (_store, q, _cbs) = pad_cbs(3);
    let (_mp_dir, mp) = open_relay_hub(Arc::clone(&q));
    let wtxid = Wtxid::from_byte_array([7; 32]);

    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let hold = Arc::clone(&mp);
    let holder = std::thread::spawn(move || {
        let _g = hold.lock_write();
        locked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    locked_rx.recv().unwrap();

    let fin = Arc::clone(&mp);
    let finisher = std::thread::spawn(move || {
        block_on(fin.finish_parked_orphan_announcers(wtxid, vec![5], None))
    });
    // Nothing marks the finisher's wait for the write lock, so give it time.
    let deadline = Instant::now() + Duration::from_millis(200);
    while Instant::now() < deadline && mp.parent_req.try_lock().is_ok() {
        std::thread::yield_now();
    }

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let due = Arc::clone(&mp);
    let taker = std::thread::spawn(move || {
        let got = due.take_due_parent_getdata(5, u64::MAX);
        let _ = done_tx.send(got.len());
    });
    let returned = done_rx.recv_timeout(Duration::from_secs(5));
    release_tx.send(()).unwrap();
    holder.join().unwrap();
    finisher.join().unwrap();
    taker.join().unwrap();
    assert_eq!(
        returned,
        Ok(0),
        "take_due_parent_getdata must not wait for the mempool write lock"
    );
}

#[test]
fn panicking_promotion_leaves_no_claimed_orphan() {
    let (_store, q, cbs) = pad_cbs(3);
    let (_mp_dir, hub) = open_relay_hub(Arc::clone(&q));
    let parent = spend_true(cbs[0], 10_000, op_true_script());
    let child = spend_vout(
        OutPoint::new(parent.compute_txid(), 0),
        COINBASE_SAT - 20_000,
    );
    assert!(peer_tx(&hub, &child, 7).is_err());
    hub.set_before_scripts(child.compute_txid(), || panic!("promotion panics"));
    let admit = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        block_on(hub.accept_tx_async(parent.clone())).map(|r| r.txid)
    }));
    assert!(admit.is_err(), "the hook did not run");
    assert!(hub.contains(&parent.compute_txid()));
    block_on(rbitcoin_net::reactor::off_pool(|| ()));
    assert_eq!(hub.orphan_count(), 0, "the orphan stays claimed");
    peer_tx(&hub, &child, 8).expect("sent again, it enters");
}

#[test]
fn panicking_promotion_after_a_block_leaves_no_claimed_orphan() {
    let (pad_dir, q, cbs) = copy_maturity_pad(3);
    let q_inner = Arc::try_unwrap(q).ok().expect("unique copy");
    let chain = rbitcoin_net::testutil::regtest_hub(q_inner).into_arc();
    let mp = MempoolHub::open(pad_dir.path.join("mp"), Arc::clone(&chain.query)).unwrap();
    assert!(chain.attach_mempool(Arc::clone(&mp)).is_ok());
    mp.set_relay_enabled(true);

    let parent = spend_true(cbs[0], 1_000, op_true_script());
    let child = spend_vout(
        OutPoint::new(parent.compute_txid(), 0),
        parent.output[0].value.to_sat() - 1_000,
    );
    assert!(peer_tx(&mp, &child, 7).is_err());
    assert_eq!(mp.orphan_count(), 1);
    let (ran, hook_ran) = std::sync::mpsc::channel();
    mp.set_before_scripts(child.compute_txid(), move || {
        ran.send(()).unwrap();
        panic!("promotion panics");
    });

    let prev = chain.tip_hash().unwrap();
    let time = chain.tip_header().unwrap().time.saturating_add(1);
    let height = chain.tip_height().unwrap().saturating_add(1);
    let block =
        rbitcoin_consensus::mine_regtest_paying(prev, time, height, op_true_script(), vec![parent]);
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| chain.accept_block(block)));
    hook_ran.try_recv().expect("the hook did not run");
    block_on(rbitcoin_net::reactor::off_pool(|| ()));
    assert_eq!(mp.orphan_count(), 0, "the orphan stays claimed");
}

#[test]
fn another_witness_leaves_no_relay_rows_of_the_first() {
    use bitcoin::blockdata::opcodes::{all::OP_DROP, OP_TRUE};
    let (store, q, cbs) = copy_maturity_pad(3);
    let ws = bitcoin::ScriptBuf::builder()
        .push_opcode(OP_DROP)
        .push_opcode(OP_TRUE)
        .into_script();
    let coin = rbitcoin_consensus::testutil::tx_out(
        COINBASE_SAT - 50_000,
        ScriptBuf::new_p2wsh(&ws.wscript_hash()),
    );
    let funding = rbitcoin_consensus::testutil::tx_v2(
        vec![bitcoin::TxIn {
            previous_output: OutPoint::new(cbs[1], 0),
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        vec![coin],
    );
    {
        use rbitcoin_consensus::{ChainParams, Milestone};
        let tip_h = q.tip_height().expect("tip").0;
        let fk = q.tip_header_fk().unwrap().expect("tip header");
        let rec = q.get_header(fk).unwrap();
        let tip = bitcoin::BlockHash::from_byte_array(rec.hash);
        let block = rbitcoin_consensus::mine_regtest_paying(
            tip,
            rec.timestamp + 600,
            tip_h + 1,
            op_true_script(),
            vec![funding.clone()],
        );
        rbitcoin_query::accept_and_connect_block(
            &q,
            &ChainParams::regtest(),
            Height(tip_h + 1),
            &block,
            Milestone::NONE,
        )
        .unwrap();
    }
    let (_mp_dir, hub) = open_relay_hub(Arc::clone(&q));
    let _keep = store;
    let mut first_tx = spend_vout(
        OutPoint::new(funding.compute_txid(), 0),
        COINBASE_SAT - 60_000,
    );
    first_tx.input[0].witness = Witness::from_slice(&[vec![1], ws.to_bytes()]);
    let mut second_tx = first_tx.clone();
    second_tx.input[0].witness = Witness::from_slice(&[vec![2], ws.to_bytes()]);
    let txid = first_tx.compute_txid();
    let (first, second) = (first_tx.compute_wtxid(), second_tx.compute_wtxid());
    assert_ne!(first, second);

    hub.admit(&first_tx).expect("first witness");
    assert!(hub.relay_seq_of(&first).is_some());
    assert!(hub.accept_gen(&first).is_some());

    // Simulate the removal-to-republish window: remove from graph while relay
    // rows still name `first`, then admit `second` through the real path.
    hub.lock_write()
        .remove_txid_tree(&txid, rbitcoin_mempool::Removal::Undo);
    hub.admit(&second_tx).expect("second witness");
    assert_eq!(hub.relay_seq_of(&first), None);
    assert_eq!(hub.accept_gen(&first), None);
    assert!(hub.relay_seq_of(&second).is_some());
    assert!(hub.accept_gen(&second).is_some());
}

/// The loop's current send of `txid` ended.
fn isolated_sent(hub: &MempoolHub, txid: &Txid) {
    hub.isolated_sent(txid, hub.isolated_turn(txid).expect("a turn is open"));
}

#[test]
fn a_returning_tx_does_not_inherit_the_broadcast_of_the_first_admit() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    hub.set_isolated_broadcast(true);
    let tx = spend_true(cbs[0], 10_000, op_true_script());
    let txid = tx.compute_txid();
    let leave = || {
        let gone = hub
            .lock_write()
            .remove_txid_tree(&txid, rbitcoin_mempool::Removal::Undo);
        assert_eq!(gone, vec![txid]);
    };

    hub.admit_from(&tx, TxOrigin::Local).expect("local");
    assert_eq!(block_on(hub.next_isolated()).0, txid);
    let first = hub.isolated_turn(&txid).expect("open");

    // A second local submit gets a turn of its own.
    leave();
    hub.admit_from(&tx, TxOrigin::Local).expect("local again");
    assert!(hub.isolated_turn(&txid).is_none(), "the first turn goes on");
    assert_eq!(hub.isolated_queued(), 2, "the second submit is not sent");
    assert_eq!(block_on(hub.next_isolated()).0, txid);
    let second = hub.isolated_turn(&txid).expect("open");
    hub.isolated_sent(&txid, first);
    assert_eq!(
        hub.isolated_turn(&txid),
        Some(second),
        "a slow first send ended the second turn"
    );

    // A peer's tx is not local.
    leave();
    peer_tx(&hub, &tx, 7).expect("a peer brings it back");
    assert!(hub.isolated_turn(&txid).is_none(), "the turn goes on");
    assert!(!hub.is_local_origin(&txid), "a peer's tx counts as local");

    // An announcer-less relay commit (`import_tx`) is not local either.
    hub.admit_from(&tx, TxOrigin::Local).expect_err("live dup");
    leave();
    hub.admit_from(&tx, TxOrigin::Local).expect("local third");
    assert_eq!(block_on(hub.next_isolated()).0, txid);
    assert!(hub.isolated_turn(&txid).is_some());
    leave();
    let now = hub.relay_now_secs();
    hub.import_tx(&tx, now).expect("imported tx");
    assert!(
        hub.isolated_turn(&txid).is_none(),
        "import left old turn open"
    );
    assert!(!hub.is_local_origin(&txid), "import left tx local");
}

#[test]
fn remove_expired_roots_persists_unbroadcast_removal() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let tx = spend_true(cbs[0], 10_000, op_true_script());
    let txid = tx.compute_txid();
    hub.admit(&tx).expect("admit");
    hub.note_unbroadcast(txid);
    assert!(rbitcoin_net::tx_relay::load_txid_file(
        &hub.dir,
        rbitcoin_net::tx_relay::UNBROADCAST_FILE,
    )
    .contains(&txid));
    assert_eq!(hub.remove_expired_roots(&[txid]), 1);
    assert!(
        !rbitcoin_net::tx_relay::load_txid_file(
            &hub.dir,
            rbitcoin_net::tx_relay::UNBROADCAST_FILE,
        )
        .contains(&txid),
        "expired unbroadcast tx stayed on disk"
    );
}

#[test]
fn echo_after_requeue_ends_isolated_turn() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    hub.set_isolated_broadcast(true);
    hub.note_mock_now(1_000);
    let tx = spend_true(cbs[0], 10_000, op_true_script());
    let txid = tx.compute_txid();
    hub.admit_from(&tx, TxOrigin::Local).expect("local");
    assert_eq!(block_on(hub.next_isolated()).0, txid);
    isolated_sent(&hub, &txid);
    hub.note_mock_now(1_181);
    assert_eq!(hub.requeue_unreturned(), 1);
    hub.note_returned(&txid);
    assert!(
        !hub.is_local_origin(&txid),
        "echo of requeued send left tx local"
    );
    assert_eq!(
        hub.accept_time_txid(&txid),
        Some(1_181),
        "echo of requeued send did not restamp relay age"
    );
}

#[test]
fn peer_admit_clears_stale_unbroadcast() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let tx = spend_true(cbs[0], 10_000, op_true_script());
    let txid = tx.compute_txid();
    hub.admit_from(&tx, TxOrigin::Local).expect("local");
    hub.note_unbroadcast(txid);
    assert!(hub.is_unbroadcast(&txid));
    hub.lock_write()
        .remove_txid_tree(&txid, rbitcoin_mempool::Removal::Undo);
    peer_tx(&hub, &tx, 7).expect("peer brings it back");
    assert!(
        !hub.is_unbroadcast(&txid),
        "peer admit left stale unbroadcast mark"
    );
}

#[test]
fn re_admit_with_unbroadcast_keeps_mark_and_rows() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let tx = spend_true(cbs[0], 10_000, op_true_script());
    let txid = tx.compute_txid();
    let mut rx = hub.subscribe_announces();
    hub.admit_from(&tx, TxOrigin::Local).expect("local");
    hub.note_unbroadcast(txid);
    hub.lock_write()
        .remove_txid_tree(&txid, rbitcoin_mempool::Removal::Undo);
    block_on(hub.broadcast_local_unbroadcast_async(tx.clone(), None)).expect("re-admit");
    assert!(hub.relay_seq_of(&tx.compute_wtxid()).is_some());
    assert!(
        hub.is_unbroadcast(&txid),
        "re-admit with AdmitUnbroadcast::Record did not record unbroadcast"
    );
    while let Ok(ann) = rx.try_recv() {
        if ann.txid == txid {
            assert!(hub.contains(&txid), "announced absent tx");
        }
    }
}

#[test]
fn blocksonly_peer_1p1c_parent_records_unbroadcast() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let spk = op_true_script();
    let parent = spend_true(cbs[0], 1, spk.clone());
    let child = spend_vout(
        OutPoint::new(parent.compute_txid(), 0),
        parent.output[0].value.to_sat() - 50_000,
    );
    let (parent_id, child_id) = (parent.compute_txid(), child.compute_txid());
    assert!(matches!(
        block_on(hub.accept_tx_from_work(child, TxOrigin::Relay(Some(7)), None)),
        Err(AcceptError::Orphaned { .. })
    ));
    block_on(hub.accept_tx_from_work_marked(
        parent,
        TxOrigin::Relay(Some(7)),
        rbitcoin_net::tx_relay::AdmitUnbroadcast::Record,
        None,
    ))
    .expect("1p1c pair admits");
    assert!(hub.contains(&parent_id) && hub.contains(&child_id));
    assert!(
        hub.is_unbroadcast(&parent_id),
        "1p1c pair parent dropped AdmitUnbroadcast::Record"
    );
    assert!(
        !hub.is_unbroadcast(&child_id),
        "1p1c pair child should not be marked unbroadcast"
    );
}

#[test]
fn load_core_mempool_dat_marks_unbroadcast_before_announce() {
    use rbitcoin_mempool::{CoreDatTx, CoreMempoolDat};
    use rbitcoin_net::tx_relay::CoreDatImport;
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let now = 1_700_000_000i64;
    hub.note_mock_now(now as u64);
    let tx1 = spend_true(cbs[0], 10_000, op_true_script());
    let tx2 = spend_true(cbs[1], 10_000, op_true_script());
    let tx1_id = tx1.compute_txid();
    let tx2_id = tx2.compute_txid();
    let mut ann_rx = hub.subscribe_announces();
    let (ran_tx, ran_rx) = std::sync::mpsc::channel::<()>();
    let (rel_tx, rel_rx) = std::sync::mpsc::channel::<()>();
    hub.set_before_scripts(tx2_id, move || {
        let _ = ran_tx.send(());
        let _ = rel_rx.recv();
    });
    let dat = CoreMempoolDat {
        txs: vec![
            CoreDatTx {
                tx: tx1,
                time: now,
                fee_delta: 0,
            },
            CoreDatTx {
                tx: tx2,
                time: now,
                fee_delta: 0,
            },
        ],
        deltas: Default::default(),
        unbroadcast: std::iter::once(tx1_id).collect(),
    };
    let hub_t = Arc::clone(&hub);
    std::thread::scope(|s| {
        let job = s.spawn(move || {
            hub_t.load_core_mempool_dat(
                dat,
                CoreDatImport {
                    use_current_time: false,
                    apply_fee_delta_priority: false,
                    apply_unbroadcast_set: true,
                },
            );
        });
        ran_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("tx2 never reached scripts");
        let ann = ann_rx.try_recv();
        let marked = hub.is_unbroadcast(&tx1_id);
        let _ = rel_tx.send(());
        job.join().unwrap();
        assert_eq!(ann.expect("announce").txid, tx1_id);
        assert!(
            marked,
            "load_core_mempool_dat announced tx1 before marking it unbroadcast"
        );
    });
}

#[test]
fn pair_publish_keeps_make_room_victim_re_admitted_before_publish() {
    use rbitcoin_store::script_hash;
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let spk = op_true_script();
    let sh = script_hash(spk.as_bytes());
    {
        let mut g = hub.lock_write();
        rbitcoin_mempool::testutil::pin_live_limit(&mut g.store);
        g.store.live_limit = 4;
    }
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let other = spend_true(cbs[1], 10_000, spk.clone());
    let third = spend_true(cbs[3], 20_000, spk.clone());
    let victim_id = victim.compute_txid();
    let victim_w = victim.compute_wtxid();
    hub.admit(&victim).expect("victim");
    hub.admit(&other).expect("other");
    hub.admit(&third).expect("third");
    {
        let mut g = hub.lock_write();
        g.store.slot_max = 3;
        g.store.live_limit = 2;
    }
    let parent = spend_true(cbs[2], 1, spk);
    let child = spend_vout(
        OutPoint::new(parent.compute_txid(), 0),
        parent.output[0].value.to_sat() - 50_000,
    );
    let (parent_id, child_id) = (parent.compute_txid(), child.compute_txid());
    assert!(matches!(
        block_on(hub.accept_tx_from_work(child, TxOrigin::Relay(Some(7)), None)),
        Err(AcceptError::Orphaned { .. })
    ));
    block_on(hub.accept_tx_from_work(parent, TxOrigin::Relay(Some(7)), None))
        .expect("pair commits");
    assert!(hub.contains(&parent_id) && hub.contains(&child_id));
    assert!(!hub.contains(&victim_id));
    {
        let mut g = hub.lock_write();
        g.store.slot_max = 10;
        g.store.live_limit = 10;
    }
    hub.prioritise_tx(victim_id, 50_000);
    hub.admit(&victim).expect("re-admit victim");
    assert!(hub.relay_seq_of(&victim_w).is_some());
    assert!(rbitcoin_net::testutil::script_indexes(
        &hub, &sh, &victim_id
    ));
}

#[test]
fn submitpackage_trimmed_pass1_replacement_unindexes_all_side_tables() {
    use rbitcoin_store::script_hash;
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let spk = op_true_script();
    let sh = script_hash(spk.as_bytes());
    let old = spend_true(cbs[0], 1_000, spk.clone());
    let old_id = old.compute_txid();
    let high = spend_true(cbs[1], 50_000, spk.clone());
    let high_id = high.compute_txid();
    hub.admit_from(&old, TxOrigin::Local).expect("old");
    hub.note_unbroadcast(old_id);
    hub.admit(&high).expect("high");
    assert!(rbitcoin_net::testutil::script_indexes(&hub, &sh, &old_id));
    assert!(hub.relay_indexed(&old_id));
    assert!(hub.is_local_origin(&old_id));
    assert!(hub.is_unbroadcast(&old_id));

    {
        let mut g = hub.lock_write();
        rbitcoin_mempool::testutil::pin_live_limit(&mut g.store);
        g.store.live_limit = 1;
    }
    let rep = spend_true(cbs[0], 2_000, spk);
    let rep_id = rep.compute_txid();
    let _ = block_on(hub.submit_package_rpc_eval_async(vec![rep], true));
    assert!(hub.contains(&high_id));
    assert!(!hub.contains(&rep_id));
    assert!(!hub.contains(&old_id));
    assert!(
        !rbitcoin_net::testutil::script_indexes(&hub, &sh, &old_id),
        "sh_index leaked replaced {old_id}"
    );
    assert!(
        !hub.relay_indexed(&old_id),
        "relay_index leaked replaced {old_id}"
    );
    assert!(
        !hub.is_local_origin(&old_id),
        "local_origin leaked replaced {old_id}"
    );
    assert!(
        !hub.is_unbroadcast(&old_id),
        "unbroadcast leaked replaced {old_id}"
    );
}

/// A peer's parent that does not pay alone for the conflict it replaces is
/// reconsidered with its child, and the pair replaces as Core's package RBF,
/// whichever of the two arrives first. A pair that fails package RBF keeps
/// the conflict and leaves the child parked.
#[test]
fn peer_pair_replaces_a_conflict_its_parent_cannot_alone() {
    let (_store, q, cbs) = pad_cbs(3);
    let (_mp_dir, hub) = open_relay_hub(Arc::clone(&q));

    let conflict = spend_true(cbs[0], 5_000, op_true_script());
    hub.admit(&conflict).expect("conflict");
    let (parent, child) = cpfp_pair(cbs[0], 1_000, 20_000, false);
    assert!(matches!(
        peer_tx(&hub, &child, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(&hub, &parent, 7).expect("the pair replaces the conflict");
    assert!(hub.contains(&parent.compute_txid()) && hub.contains(&child.compute_txid()));
    assert!(!hub.contains(&conflict.compute_txid()));
    assert_eq!(hub.orphan_count(), 0);

    let conflict = spend_true(cbs[1], 5_000, op_true_script());
    hub.admit(&conflict).expect("conflict");
    let (parent, child) = cpfp_pair(cbs[1], 1_000, 20_000, false);
    assert!(matches!(
        peer_tx(&hub, &parent, 7),
        Err(AcceptError::RbfInsufficient)
    ));
    assert!(hub.try_reconsiderable_reject(&parent.compute_wtxid()));
    assert!(matches!(
        peer_tx(&hub, &child, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    peer_tx(&hub, &parent, 7).expect("the resent parent pairs with its child");
    assert!(hub.contains(&parent.compute_txid()) && hub.contains(&child.compute_txid()));
    assert!(!hub.contains(&conflict.compute_txid()));

    let conflict = spend_true(cbs[2], 30_000, op_true_script());
    hub.admit(&conflict).expect("conflict");
    let (parent, child) = cpfp_pair(cbs[2], 1_000, 20_000, false);
    assert!(matches!(
        peer_tx(&hub, &child, 7),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(matches!(
        peer_tx(&hub, &parent, 7),
        Err(AcceptError::RbfInsufficient)
    ));
    assert!(hub.contains(&conflict.compute_txid()));
    assert!(!hub.contains(&parent.compute_txid()));
    assert!(hub.try_reconsiderable_reject(&package_hash(&parent, &child)));
    assert_eq!(hub.orphan_count(), 1, "the child stays parked");
}

#[test]
fn pair_child_is_not_charged_for_parents_replaced_conflict() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let spk = op_true_script();
    let op_a = OutPoint::new(cbs[0], 0);
    let op_b = OutPoint::new(cbs[1], 0);
    let x = tx_v2(
        vec![tx_in_out_rbf(op_a), tx_in_out_rbf(op_b)],
        vec![tx_out(2 * COINBASE_SAT - 10_000, spk.clone())],
    );
    let x_id = x.compute_txid();
    hub.admit(&x).expect("resident X");

    let p = tx_v2(
        vec![tx_in_out_rbf(op_a)],
        vec![tx_out(COINBASE_SAT - 50_000, spk.clone())],
    );
    let p_id = p.compute_txid();
    let c = tx_v2(
        vec![tx_in_out_rbf(OutPoint::new(p_id, 0)), tx_in_out_rbf(op_b)],
        vec![tx_out(p.output[0].value.to_sat() + COINBASE_SAT - 500, spk)],
    );
    let c_id = c.compute_txid();
    let admitted = block_on_test(hub.accept_package_async(vec![p, c]))
        .expect("child should not be charged for X replaced by parent");
    assert_eq!(admitted.members.len(), 2);
    assert!(!hub.contains(&x_id));
    assert!(hub.contains(&p_id));
    assert!(hub.contains(&c_id));
}

#[test]
fn submitpackage_pass2_trim_rollback_re_trims_to_budget() {
    let (_store, q, cbs) = pad_cbs(6);
    let dir = tmp();
    // One ~36kWU output fits; the second forces eviction and raises the floor
    // to ~23 sat/vB while keeping v2 (30 sat/vB) and bumper (44 sat/vB) live.
    let hub = MempoolHub::open_with_weight(&dir, Arc::clone(&q), 50_000).unwrap();
    hub.set_relay_enabled(true);
    let spk = op_true_script();
    let heavy = ScriptBuf::from_bytes(vec![0x51; 9_000]);
    let filler = spend_true(cbs[0], 200_000, heavy.clone());
    let bumper = spend_true(cbs[1], 400_000, heavy);
    let bumper_id = bumper.compute_txid();
    let v2 = spend_true(cbs[2], 3_000, spk.clone());
    let v2_id = v2.compute_txid();
    hub.admit(&filler).expect("filler");
    hub.admit(&v2).expect("v2");
    hub.admit(&bumper).expect("bumper");
    assert!(!hub.contains(&filler.compute_txid()));
    assert!(hub.contains(&v2_id) && hub.contains(&bumper_id));
    hub.prioritise_tx(v2_id, -3_000);

    {
        let mut g = hub.lock_write();
        rbitcoin_mempool::testutil::pin_live_limit(&mut g.store);
        g.store.live_limit = 2;
    }
    let p1 = spend_true(cbs[3], 50_000, spk.clone());
    let p1_id = p1.compute_txid();
    // p2 (~10 sat/vB) fails pass 1 under the raised floor (~23 sat/vB), beats
    // v2's modified fee (0 sat) by more than incremental relay fee, and with c2
    // (~25 sat/vB combined) clears the floor in pass 2 before trim drops both.
    let p2 = spend_true(cbs[2], 1_000, spk);
    let p2_id = p2.compute_txid();
    let c2 = spend_vout(OutPoint::new(p2_id, 0), p2.output[0].value.to_sat() - 4_000);
    let c2_id = c2.compute_txid();

    let rows = block_on(hub.submit_package_rpc_eval_async(vec![p1, p2, c2], true)).rows;
    assert!(
        matches!(&rows[1].result, Err(AcceptError::Policy("mempool full"))),
        "expected trim rollback mempool full, got {:?}",
        rows[1].result
    );
    assert!(hub.contains(&bumper_id));
    assert!(hub.contains(&p1_id));
    assert!(!hub.contains(&p2_id));
    assert!(!hub.contains(&c2_id));
    assert_eq!(
        hub.live_count(),
        2,
        "pool left over live_limit after pass-2 trim rollback (v2_live={})",
        hub.contains(&v2_id)
    );
    assert!(!hub.contains(&v2_id));
}

#[test]
fn pair_child_spending_replaced_parent_is_recorded_and_falls_back() {
    let (_store, q, cbs) = pad_cbs(6);
    let dir = tmp();
    let hub = MempoolHub::open_with_weight(&dir, Arc::clone(&q), 50_000).unwrap();
    hub.set_relay_enabled(true);
    let spk = op_true_script();
    let heavy = ScriptBuf::from_bytes(vec![0x51; 9_000]);
    let filler = spend_true(cbs[0], 200_000, heavy.clone());
    let bumper = spend_true(cbs[1], 400_000, heavy);
    let bumper_id = bumper.compute_txid();
    let tx_old_a = spend_true(cbs[2], 3_000, spk.clone());
    let tx_old_a_id = tx_old_a.compute_txid();
    let tx_old_b = spend_true(cbs[3], 3_000, spk.clone());
    let tx_old_b_id = tx_old_b.compute_txid();
    hub.admit(&filler).expect("filler");
    hub.admit(&tx_old_a).expect("tx_old_a");
    hub.admit(&tx_old_b).expect("tx_old_b");
    hub.admit(&bumper).expect("bumper");
    assert!(!hub.contains(&filler.compute_txid()));
    assert!(hub.contains(&tx_old_a_id) && hub.contains(&tx_old_b_id) && hub.contains(&bumper_id));
    hub.prioritise_tx(tx_old_a_id, -3_000);
    hub.prioritise_tx(tx_old_b_id, -3_000);

    let peer = 42u64;
    let origin = TxOrigin::Relay(Some(peer));

    // Sub-case A: newest orphan `bad_a` spends both `parent_a` and `tx_old_a`
    // (replaced by `parent_a`). It must fail as a conflict, leave the
    // orphanage, and let 1p1c fall back to older valid `good_a`.
    let parent_a = spend_true(cbs[2], 1_000, spk.clone());
    let parent_a_id = parent_a.compute_txid();
    let good_a = spend_vout(
        OutPoint::new(parent_a_id, 0),
        parent_a.output[0].value.to_sat() - 10_000,
    );
    let good_a_id = good_a.compute_txid();
    let bad_a = tx_v2(
        vec![
            tx_in_out_rbf(OutPoint::new(parent_a_id, 0)),
            tx_in_out_rbf(OutPoint::new(tx_old_a_id, 0)),
        ],
        vec![tx_out(
            parent_a.output[0].value.to_sat() + tx_old_a.output[0].value.to_sat() - 10_000,
            spk.clone(),
        )],
    );
    let bad_a_id = bad_a.compute_txid();
    assert!(matches!(
        hub.admit_from(&good_a, origin),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(matches!(
        hub.admit_from(&bad_a, origin),
        Err(AcceptError::Orphaned { .. })
    ));
    hub.admit_from(&parent_a, origin)
        .expect("bad_a must be recorded and dropped so good_a admits parent_a");
    assert!(hub.contains(&parent_a_id));
    assert!(hub.contains(&good_a_id));
    assert!(!hub.contains(&tx_old_a_id));
    assert!(!hub.contains(&bad_a_id));
    assert_eq!(hub.orphan_count(), 0);

    // Sub-case B: failed pair `(parent_b, bad_b)` is cached so resending
    // `parent_b` does not re-stage and drop a re-parked `bad_b`.
    let parent_b = spend_true(cbs[3], 1_000, spk.clone());
    let parent_b_id = parent_b.compute_txid();
    let bad_b = tx_v2(
        vec![
            tx_in_out_rbf(OutPoint::new(parent_b_id, 0)),
            tx_in_out_rbf(OutPoint::new(tx_old_b_id, 0)),
        ],
        vec![tx_out(
            parent_b.output[0].value.to_sat() + tx_old_b.output[0].value.to_sat() - 10_000,
            spk,
        )],
    );
    assert!(matches!(
        hub.admit_from(&bad_b, origin),
        Err(AcceptError::Orphaned { .. })
    ));
    assert_eq!(hub.orphan_count(), 1);
    let err = hub.admit_from(&parent_b, origin).unwrap_err();
    assert!(
        matches!(err, AcceptError::Policy("mempool min fee")),
        "expected mempool min fee, got {err:?}"
    );
    assert_eq!(hub.orphan_count(), 0);

    assert!(matches!(
        hub.admit_from(&bad_b, origin),
        Err(AcceptError::Orphaned { .. })
    ));
    assert_eq!(hub.orphan_count(), 1);
    let err = hub.admit_from(&parent_b, origin).unwrap_err();
    assert!(
        matches!(err, AcceptError::Policy("mempool min fee")),
        "expected mempool min fee, got {err:?}"
    );
    assert_eq!(
        hub.orphan_count(),
        1,
        "cached failed pair must be skipped on parent resend"
    );
}

#[test]
fn package_success_unindexes_make_room_protecting_evictions() {
    use rbitcoin_store::script_hash;
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let spk = op_true_script();
    let sh = script_hash(spk.as_bytes());
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let victim_id = victim.compute_txid();
    let other = spend_true(cbs[1], 10_000, spk.clone());
    let third = spend_true(cbs[3], 20_000, spk.clone());
    hub.admit_from(&victim, TxOrigin::Local).expect("victim");
    hub.note_unbroadcast(victim_id);
    hub.admit(&other).expect("other");
    hub.admit(&third).expect("third");
    {
        let mut g = hub.lock_write();
        rbitcoin_mempool::testutil::pin_live_limit(&mut g.store);
        g.store.slot_max = 3;
        g.store.live_limit = 2;
    }
    let parent = spend_true(cbs[2], 1, spk);
    let child = spend_vout(
        OutPoint::new(parent.compute_txid(), 0),
        parent.output[0].value.to_sat() - 50_000,
    );
    let (parent_id, child_id) = (parent.compute_txid(), child.compute_txid());
    block_on_test(hub.accept_package_async(vec![parent, child])).expect("package commits");
    assert!(hub.contains(&parent_id) && hub.contains(&child_id));
    assert!(!hub.contains(&victim_id));
    assert!(
        !rbitcoin_net::testutil::script_indexes(&hub, &sh, &victim_id),
        "sh_index leaked make_room eviction {victim_id}"
    );
    assert!(
        !hub.relay_indexed(&victim_id),
        "relay_index leaked make_room eviction {victim_id}"
    );
    assert!(
        !hub.is_local_origin(&victim_id),
        "local_origin leaked make_room eviction {victim_id}"
    );
    assert!(
        !hub.is_unbroadcast(&victim_id),
        "unbroadcast leaked make_room eviction {victim_id}"
    );
}

#[test]
fn onep_child_is_not_charged_for_parents_replaced_conflict() {
    let (_store, q, cbs) = pad_cbs(6);
    let dir = tmp();
    // Raise the floor to ~27.6 sat/vB while keeping X (50 sat/vB) live.
    let hub = MempoolHub::open_with_weight(&dir, Arc::clone(&q), 50_000).unwrap();
    hub.set_relay_enabled(true);
    let spk = op_true_script();
    let heavy = ScriptBuf::from_bytes(vec![0x51; 9_000]);
    let filler = spend_true(cbs[0], 250_000, heavy.clone());
    let bumper = spend_true(cbs[1], 600_000, heavy);
    let op_a = OutPoint::new(cbs[2], 0);
    let op_b = OutPoint::new(cbs[3], 0);
    // ~311 vB at 18,000 sat survives bumper; prioritise down by -10,500 to
    // 7,500 sat modified fee (~24.1 sat/vB).
    let x = tx_v2(
        vec![tx_in_out_rbf(op_a), tx_in_out_rbf(op_b)],
        vec![
            tx_out(2 * COINBASE_SAT - 28_000, spk.clone()),
            tx_out(10_000, ScriptBuf::from_bytes(vec![0x51; 200])),
        ],
    );
    let x_id = x.compute_txid();
    let x_vb = x.vsize() as u64;
    hub.admit(&filler).expect("filler");
    hub.admit(&x).expect("resident X");
    hub.admit(&bumper).expect("bumper");
    assert!(!hub.contains(&filler.compute_txid()));
    assert!(hub.contains(&x_id));
    hub.prioritise_tx(x_id, -10_500);
    let x_mod_fee = 7_500u64;
    let x_mod_rate = x_mod_fee * 1_000 / x_vb;

    // P (~280 vB, 7,600 sat ≈ 27.1 sat/vB) stays below the raised floor so
    // solo admission fails and admit_pair_work runs, while beating X under RBF.
    let p = tx_v2(
        vec![tx_in_out_rbf(op_a)],
        vec![
            tx_out(COINBASE_SAT - 17_600, spk.clone()),
            tx_out(10_000, ScriptBuf::from_bytes(vec![0x51; 210])),
        ],
    );
    let p_id = p.compute_txid();
    let p_fee = 7_600u64;
    let p_vb = p.vsize() as u64;
    let p_rate = p_fee * 1_000 / p_vb;

    // C (~250 vB, 7,375 sat ≈ 29.5 sat/vB) has lower absolute fee than X
    // (7,500) and feerate strictly under 1.25x X's modified rate (~30.1 sat/vB),
    // so C would fail RbfInsufficient if still charged for X, while P+C clears
    // the raised floor.
    let c = tx_v2(
        vec![tx_in_out_rbf(OutPoint::new(p_id, 0)), tx_in_out_rbf(op_b)],
        vec![
            tx_out(p.output[0].value.to_sat() + COINBASE_SAT - 17_375, spk),
            tx_out(10_000, ScriptBuf::from_bytes(vec![0x51; 139])),
        ],
    );
    let c_id = c.compute_txid();
    let c_fee = 7_375u64;
    let c_vb = c.vsize() as u64;
    let c_rate = c_fee * 1_000 / c_vb;
    let floor = hub.mempool_min_fee_sat_kvb();
    assert!(
        p_rate < floor,
        "P must fall below floor for 1p1c: p_rate={p_rate} floor={floor}"
    );
    assert!(
        p_fee > x_mod_fee && p_rate > x_mod_rate,
        "P must beat X under RBF: p_fee={p_fee} p_rate={p_rate} x_mod_fee={x_mod_fee} x_mod_rate={x_mod_rate}"
    );
    assert!(
        c_fee < x_mod_fee && c_rate * 4 < x_mod_rate * 5,
        "C must fail both RBF and 1.25x RBFR against X: c_fee={c_fee} x_mod_fee={x_mod_fee} c_rate={c_rate} x_mod_rate={x_mod_rate}"
    );
    let pkg_rate = (p_fee + c_fee) * 1_000 / (p_vb + c_vb);
    assert!(
        pkg_rate >= floor,
        "P+C must clear floor: pkg_rate={pkg_rate} floor={floor}"
    );

    // Park C as an orphan from peer 7, then send P so admit_pair_work runs.
    assert!(matches!(
        block_on(hub.accept_tx_from_work(c, TxOrigin::Relay(Some(7)), None)),
        Err(AcceptError::Orphaned { .. })
    ));
    let res = block_on(hub.accept_tx_from_work(p, TxOrigin::Relay(Some(7)), None));
    assert!(res.is_ok(), "1p1c pair failed: {res:?}");
    assert!(!hub.contains(&x_id));
    assert!(hub.contains(&p_id));
    assert!(hub.contains(&c_id));
}

#[test]
fn package_rejects_member_spending_earlier_replaced_parent() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let spk = op_true_script();
    let op_a = OutPoint::new(cbs[0], 0);
    let x = tx_v2(
        vec![tx_in_out_rbf(op_a)],
        vec![tx_out(COINBASE_SAT - 1_000, spk.clone())],
    );
    let x_id = x.compute_txid();
    hub.admit(&x).expect("resident X");
    let p = tx_v2(
        vec![tx_in_out_rbf(op_a)],
        vec![tx_out(COINBASE_SAT - 50_000, spk.clone())],
    );
    let spend_x = tx_v2(
        vec![tx_in_out_rbf(OutPoint::new(x_id, 0))],
        vec![tx_out(x.output[0].value.to_sat() - 10_000, spk)],
    );
    let err = block_on_test(hub.accept_package_async(vec![p, spend_x]))
        .expect_err("member spending replaced pool parent")
        .error;
    assert_eq!(err.to_string(), "conflict-in-package");
    assert!(hub.contains(&x_id));
}

#[test]
fn failed_package_never_exposes_parent_before_child_scripts() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let spk = op_true_script();
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let victim_id = victim.compute_txid();
    hub.admit(&victim).expect("victim");
    let parent = spend_true(cbs[0], 5_000, ScriptBuf::from_bytes(vec![0x00]));
    let parent_id = parent.compute_txid();
    let bad_child = spend_vout(OutPoint::new(parent_id, 0), 1);
    let child_id = bad_child.compute_txid();

    let seen_parent = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen_victim_gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (hub_h, sp, svg) = (
        Arc::clone(&hub),
        Arc::clone(&seen_parent),
        Arc::clone(&seen_victim_gone),
    );
    hub.set_before_scripts(child_id, move || {
        sp.store(hub_h.contains(&parent_id), Ordering::Release);
        svg.store(!hub_h.contains(&victim_id), Ordering::Release);
    });
    assert!(block_on_test(hub.accept_package_async(vec![parent, bad_child])).is_err());
    assert!(
        !seen_parent.load(Ordering::Acquire),
        "package exposed uncommitted parent while child scripts ran"
    );
    assert!(
        !seen_victim_gone.load(Ordering::Acquire),
        "package unlinked victim before child scripts ran"
    );
    assert!(hub.contains(&victim_id));
    assert!(!hub.contains(&parent_id));
}

#[test]
fn failed_1p1c_pair_never_exposes_parent_before_child_scripts() {
    let (_store, _dir, _q, cbs, hub) = pad_relay_hub(12);
    let spk = op_true_script();
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let victim_id = victim.compute_txid();
    hub.admit(&victim).expect("victim");
    let parent = spend_true(cbs[0], 50_000, ScriptBuf::from_bytes(vec![0x00]));
    let parent_id = parent.compute_txid();
    keep_on_pair_path(&hub, &parent, 50_000);
    let child = spend_vout(OutPoint::new(parent_id, 0), 1);
    let child_id = child.compute_txid();
    assert!(matches!(
        peer_tx(&hub, &child, 7),
        Err(AcceptError::Orphaned { .. })
    ));

    let seen_parent = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen_victim_gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (hub_h, sp, svg) = (
        Arc::clone(&hub),
        Arc::clone(&seen_parent),
        Arc::clone(&seen_victim_gone),
    );
    hub.set_before_scripts(child_id, move || {
        sp.store(hub_h.contains(&parent_id), Ordering::Release);
        svg.store(!hub_h.contains(&victim_id), Ordering::Release);
    });
    assert!(peer_tx(&hub, &parent, 7).is_err());
    assert!(
        !seen_parent.load(Ordering::Acquire),
        "1p1c pair exposed uncommitted parent while child scripts ran"
    );
    assert!(
        !seen_victim_gone.load(Ordering::Acquire),
        "1p1c pair unlinked victim before child scripts ran"
    );
    assert!(hub.contains(&victim_id));
    assert!(!hub.contains(&parent_id));
}

/// Orphan promotion shares a single `MAX_1P1C_CANDIDATES_PER_PARENT` (3)
/// budget across all announcers instead of running 3 attempts per announcer.
#[tokio::test]
async fn orphan_promote_shares_1p1c_candidate_cap_across_announcers() {
    let (_store, q, cbs) = pad_cbs(12);
    let (_dir, hub) = open_relay_hub(q);
    hub.note_mock_now(1_000);
    let spk = op_true_script();

    let v2_spend = |prevs: &[OutPoint], outputs: Vec<TxOut>| Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: prevs
            .iter()
            .map(|&previous_output| tx_in_out_rbf(previous_output))
            .collect(),
        output: outputs,
    };
    let zero_fee_child = |parent_txid: Txid, in_sat: u64| {
        v2_spend(&[OutPoint::new(parent_txid, 0)], vec![pay_true(in_sat)])
    };
    let v2_cpfp = |parent: &Transaction, parent_sat: u64, fund: Txid, fee: u64| {
        v2_spend(
            &[
                OutPoint::new(parent.compute_txid(), 0),
                OutPoint::new(fund, 0),
            ],
            vec![pay_true(parent_sat + COINBASE_SAT - fee)],
        )
    };

    // Case 1: peer 1 is primary (no child); peers 2, 3, 4 each park a failing
    // dust 1p1c child (exhausting the shared budget of 3); peer 5 parks a valid
    // paying child that must NOT be evaluated.
    let gp = spend_true(cbs[0], 1_000, spk.clone());
    let p_sat = COINBASE_SAT - 1_000;
    let p = zero_fee_child(gp.compute_txid(), p_sat);
    assert!(matches!(
        hub.accept_tx_from_async(p.clone(), TxOrigin::Relay(Some(1)))
            .await,
        Err(AcceptError::Orphaned { .. })
    ));
    let mut bad_txids = Vec::new();
    for peer_id in 2u64..=4 {
        hub.orphan_write(|g| g.orphanage.add_announcer(&p.compute_wtxid(), peer_id));
        let mut bad = v2_cpfp(&p, p_sat, cbs[peer_id as usize - 1], 50_000 + peer_id);
        bad.output.push(pay_true(0));
        bad_txids.push(bad.compute_txid());
        assert!(matches!(
            hub.accept_tx_from_async(bad, TxOrigin::Relay(Some(peer_id)))
                .await,
            Err(AcceptError::Orphaned { .. })
        ));
    }
    hub.orphan_write(|g| g.orphanage.add_announcer(&p.compute_wtxid(), 5));
    let good_5 = v2_cpfp(&p, p_sat, cbs[4], 50_000);
    assert!(matches!(
        hub.accept_tx_from_async(good_5.clone(), TxOrigin::Relay(Some(5)))
            .await,
        Err(AcceptError::Orphaned { .. })
    ));
    hub.accept_tx_async(gp).await.expect("admit grandparent");
    assert!(
        !hub.contains(&p.compute_txid()),
        "shared 1p1c budget across peers 2..=4 must stop before peer 5"
    );
    assert!(!hub.contains(&good_5.compute_txid()));
    assert!(
        hub.lock_read().orphanage.contains(&good_5.compute_txid()),
        "peer 5 child beyond shared budget must never be attempted"
    );
    for txid in &bad_txids {
        assert!(
            !hub.lock_read().orphanage.contains(txid),
            "failing 1p1c candidate must have been attempted and dropped"
        );
    }

    // Case 2: within the shared cap (peer 7 has 1 failing child, peer 8 has
    // a valid paying child), peer 8's child IS reached and admitted.
    let gp2 = spend_true(cbs[5], 1_000, spk);
    let p2 = zero_fee_child(gp2.compute_txid(), p_sat);
    assert!(matches!(
        hub.accept_tx_from_async(p2.clone(), TxOrigin::Relay(Some(6)))
            .await,
        Err(AcceptError::Orphaned { .. })
    ));
    hub.orphan_write(|g| g.orphanage.add_announcer(&p2.compute_wtxid(), 7));
    let mut bad_7 = v2_cpfp(&p2, p_sat, cbs[6], 50_001);
    bad_7.output.push(pay_true(0));
    assert!(matches!(
        hub.accept_tx_from_async(bad_7, TxOrigin::Relay(Some(7)))
            .await,
        Err(AcceptError::Orphaned { .. })
    ));
    hub.orphan_write(|g| g.orphanage.add_announcer(&p2.compute_wtxid(), 8));
    let good_8 = v2_cpfp(&p2, p_sat, cbs[7], 50_000);
    assert!(matches!(
        hub.accept_tx_from_async(good_8.clone(), TxOrigin::Relay(Some(8)))
            .await,
        Err(AcceptError::Orphaned { .. })
    ));
    hub.accept_tx_async(gp2).await.expect("admit grandparent 2");
    assert!(
        hub.contains(&p2.compute_txid()),
        "valid child within shared 1p1c cap must promote parent"
    );
    assert!(hub.contains(&good_8.compute_txid()));
}

/// `take_released_invs` bounds total scanned rows (live or dead) by `limit`
/// without rewinding past gaps, and `drain_inv_backlog` caps dead-row cleanup
/// at `INV_DEAD_CLEANUP_MAX` per direction per call.
#[test]
fn inv_dead_cleanup_and_scan_are_bounded() {
    use rbitcoin_net::inv_bucket::InvDirection;
    use rbitcoin_net::tx_relay::INV_DEAD_CLEANUP_MAX;
    let (_store, q, _cbs) = pad_cbs(1);
    let (_dir, hub) = open_relay_hub(q);
    let total = INV_DEAD_CLEANUP_MAX + 500;
    {
        let mut g = hub.inv_buckets.lock().unwrap();
        for i in 0..total {
            let mut b = [0u8; 32];
            b[..8].copy_from_slice(&(i as u64).to_le_bytes());
            g.push_released(
                InvDirection::Inbound,
                Txid::from_byte_array(b),
                Wtxid::from_byte_array(b),
            );
            g.inbound.enqueue(Wtxid::from_byte_array(b), 100);
        }
        g.inbound.set_tokens(100.0, 100_000.0);
    }

    // 1. take_released_invs scans at most `limit` dead rows.
    let (last, rows) = hub.take_released_invs(InvDirection::Inbound, 0, 10);
    assert!(rows.is_empty());
    assert_eq!(last, 10, "scan must stop after 10 dead rows");

    // 2. Pruned gap before dead rows must advance cursor to scanned row, never rewind.
    {
        let mut g = hub.inv_buckets.lock().unwrap();
        for _ in 0..4 {
            g.released_inbound.pop_first();
        }
    }
    let (last, rows) = hub.take_released_invs(InvDirection::Inbound, 0, 3);
    assert!(rows.is_empty());
    assert_eq!(
        last, 7,
        "scanning 3 dead rows starting at seq 5 must advance cursor to 7"
    );

    // 3. drain_inv_backlog drops at most INV_DEAD_CLEANUP_MAX dead entries per
    //    direction in both backlog and released log per call.
    hub.drain_inv_backlog(1_000_000);
    {
        let g = hub.inv_buckets.lock().unwrap();
        assert_eq!(
            g.backlog_len(InvDirection::Inbound),
            500,
            "backlog dead cleanup must be capped at INV_DEAD_CLEANUP_MAX"
        );
        assert_eq!(
            g.released_inbound.len(),
            total - 4 - INV_DEAD_CLEANUP_MAX,
            "released log dead cleanup must be capped at INV_DEAD_CLEANUP_MAX"
        );
    }
}

#[test]
fn package_eval_enforces_dynamic_mempool_min_fee() {
    let (_store, owned_q, owned_cbs) = pad_cbs(4);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let dir = tmp();
    let hub = MempoolHub::open_with_weight(&dir, Arc::clone(q), 50_000).unwrap();
    hub.set_relay_enabled(true);
    let heavy = ScriptBuf::from_bytes(vec![0x51; 9_000]);
    let filler = spend_true(cbs[0], 100_000, heavy.clone());
    let bumper = spend_true(cbs[1], 200_000, heavy);
    hub.admit(&filler).expect("filler");
    hub.admit(&bumper).expect("bumper");
    let floor = hub.mempool_min_fee_sat_kvb();
    assert!(
        floor > rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB,
        "eviction must raise the dynamic floor, got {floor}"
    );
    // Combined fee clears static min relay (0.1 sat/vB) but is far below the
    // raised dynamic mempool min fee.
    let parent = spend_true(cbs[2], 100, op_true_script());
    let child = tx_v2(
        vec![tx_in_rbf(parent.compute_txid(), 0)],
        vec![tx_out(50_0000_0000 - 200, op_true_script())],
    );
    let atomic = block_on_test(hub.accept_package_async(vec![parent.clone(), child.clone()]));
    assert!(
        atomic.is_err(),
        "accept_package_async must reject package below dynamic floor, got {atomic:?}"
    );
    let rpc =
        block_on_test(hub.submit_package_rpc_eval_async(vec![parent.clone(), child.clone()], true));
    assert!(
        rpc.rows.iter().all(|r| r.result.is_err()),
        "submit_package_rpc_eval_async must reject package below dynamic floor, got {:?}",
        rpc.rows
    );
    assert!(!hub.try_contains(&parent.compute_txid()));
    assert!(!hub.try_contains(&child.compute_txid()));
}
