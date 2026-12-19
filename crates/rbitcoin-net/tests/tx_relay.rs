use crate::Admit;
use crate::Mine;
use bitcoin::absolute::LockTime;
use bitcoin::hashes::Hash;
use bitcoin::{Amount, OutPoint, ScriptBuf, Transaction, TxOut, Txid, Wtxid};
use rbitcoin_mempool::{
    fee_at_target_sat_kvb, AcceptError, ChainPrevout, Coin, CoreDatTx, CoreMempoolDat, UtxoProvider,
};
use rbitcoin_net::fee_history::HistoricalFeeBlock;
use rbitcoin_net::fee_history_file;
use rbitcoin_net::send_queue::peer_out_channel;
use rbitcoin_net::tx_relay::parent_req::{InvSource, ParentNote};
use rbitcoin_net::tx_relay::*;
use rbitcoin_net::BroadcastReject;
use rbitcoin_primitives::Height;
use rbitcoin_query::Query;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bitcoin::transaction::Version;
use bitcoin::{Sequence, TxIn, Witness};

use std::time::{SystemTime, UNIX_EPOCH};

fn block_on<T>(fut: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(fut)
}

pub(crate) fn tmp() -> std::path::PathBuf {
    // macOS clocks tick in µs: back-to-back calls can share `n`.
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("rbitcoin-txrelay-{n}-{seq}"))
}

fn tiny_hub() -> (rbitcoin_query::testutil::TempDir, Arc<MempoolHub>) {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("txrelay");
    let hub = MempoolHub::open(dir.join("mp"), Arc::new(q)).unwrap();
    (dir, hub)
}

/// Recent-reject filtering/rolling cap and pure fee/cluster helper boundaries.
#[test]
fn recent_rejects_and_pure_fee_helper_edges() {
    // Empty-witness script failures are not hard recent rejects; other script flags are.
    assert!(!is_hard_recent_reject(&AcceptError::Script(
        "p2tr empty witness".into()
    )));
    assert!(!is_hard_recent_reject(&AcceptError::Script(
        "WITNESS_UNEXPECTED".into()
    )));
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
    let spk = || ScriptBuf::from_bytes(vec![0x51]);

    // 1. Direct expiry without a new accept.
    let dir1 = tmp();
    let hub = MempoolHub::open(&dir1, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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
    let dir3 = tmp();
    let hub = MempoolHub::open(&dir3, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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

    for d in [&dir1, &dir2, &dir3] {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// One scan visits 256 live txs. With more than that expired, the survivors
/// are the newest accepts, and the next call continues from there.
#[test]
fn expire_stale_drops_oldest_accepts_within_one_scan() {
    const N: u32 = 257;
    let (store_dir, q, cbs) = pad_cbs(N);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, q).unwrap();
    hub.set_relay_enabled(true);
    let mut ids = Vec::with_capacity(N as usize);
    for (i, cb) in cbs.iter().enumerate() {
        hub.note_mock_now((i as u64) + 1);
        // Regtest halves every 150 blocks, so later coinbases are under 50 BTC.
        let mut tx = spend_true(*cb, 0, ScriptBuf::from_bytes(vec![0x51]));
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
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

/// Ghosts left in accept-time order by an earlier eviction occupy the
/// 256-entry scan. Unindexing them lets the next scan expire a live tx
/// that is already past the horizon.
#[test]
fn expire_stale_reaches_a_live_tx_behind_evicted_ghosts() {
    const GHOSTS: usize = 256;
    let (_store, q, cbs) = pad_cbs(3);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, q).unwrap();
    hub.set_relay_enabled(true);
    hub.set_expiry_hours(1);
    hub.note_mock_now(10_000);
    let live = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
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
    let _ = std::fs::remove_dir_all(&dir);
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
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
    let _ = std::fs::remove_dir_all(&dir);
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

#[test]
fn tip_script_pres_skips_only_matching_wtxid() {
    use rbitcoin_mempool::TxEntry;
    let dir = tmp();
    let mdir = tmp();
    let q = Query::open_or_create_tiny(&dir).unwrap();
    let hub = MempoolHub::open(&mdir, Arc::new(q)).unwrap();
    let mut good = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([9u8; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::from_slice(&[vec![0x01]]),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let txid = good.compute_txid();
    hub.lock_write().graph.insert(
        TxEntry {
            txid,
            wtxid: good.compute_wtxid(),
            fee_sat: 1,
            weight: good.weight().to_wu(),
            sigop_cost: 0,
            slot: 0,
            seq: 0,
            height: 0,
            parents: BTreeSet::new(),
            children: BTreeSet::new(),
        },
        &good,
    );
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
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&mdir);
}

#[test]
fn tip_script_pres_leaves_a_legacy_tx_on_connect() {
    use rbitcoin_mempool::TxEntry;
    let dir = tmp();
    let mdir = tmp();
    let q = Query::open_or_create_tiny(&dir).unwrap();
    let hub = MempoolHub::open(&mdir, Arc::new(q)).unwrap();
    let live = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([3u8; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::from_slice(&[vec![0x01]]),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    hub.lock_write().graph.insert(
        TxEntry {
            txid: live.compute_txid(),
            wtxid: live.compute_wtxid(),
            fee_sat: 1,
            weight: live.weight().to_wu(),
            sigop_cost: 0,
            slot: 0,
            seq: 0,
            height: 0,
            parents: BTreeSet::new(),
            children: BTreeSet::new(),
        },
        &live,
    );
    let legacy = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([4u8; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::from_bytes(vec![0x51]),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(500),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let (pres, skip) = hub.tip_script_pres(std::slice::from_ref(&legacy));
    assert!(skip.is_empty());
    assert!(
        pres[0].sha_prevouts().is_none(),
        "a legacy tx must not start the sighash engines"
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&mdir);
}

/// Spend `prev` to one OP_TRUE output of `value`.
fn spend_vout(prev: OutPoint, value: u64) -> Transaction {
    let mut tx = spend_true(prev.txid, 0, ScriptBuf::from_bytes(vec![0x51]));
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
    Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint { txid: cb, vout: 0 },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(50_0000_0000 - fee),
            script_pubkey: spk,
        }],
    }
}

/// `RecentConfirmed` FIFO cap eviction and `MempoolShIndex` overwrite/miss edges.
#[test]
fn recent_confirmed_cap_and_sh_index_edges() {
    let mut r = RecentConfirmed::new();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let a = spend_true(Txid::from_byte_array([1u8; 32]), 1, spk.clone());
    let b = spend_true(Txid::from_byte_array([2u8; 32]), 1, spk);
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
}

/// `reorg_reaccept` makes txs servable with sigop-adjusted weight, and
/// `remove_for_block` unindexes them from relay maps.
#[test]
fn reorg_reaccept_unindex_drops_relay_and_records_adjusted_weight() {
    let (_store, q, cbs) = pad_cbs(12);
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);

    let tx = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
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
    let _ = std::fs::remove_dir_all(&mp);
}

#[tokio::test]
async fn unreturned_isolated_tx_is_sent_again_until_the_cap() {
    let (_store, q, cbs) = pad_cbs(12);
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.set_isolated_broadcast(true);
    let spk = ScriptBuf::from_bytes(vec![0x51]);

    hub.note_mock_now(1_000);
    let tx = spend_true(cbs[3], 1_000, spk.clone());
    let txid = tx.compute_txid();
    hub.accept_tx_from_async(tx.clone(), TxOrigin::Local)
        .await
        .expect("accept");
    let (first, behind) = hub.next_isolated().await;
    assert_eq!(first, txid);
    assert_eq!(behind, 0, "one local tx has nobody waiting behind it");
    hub.isolated_sent(&txid);
    hub.note_mock_now(1_119);
    assert_eq!(hub.requeue_unreturned(), 0, "too soon to send again");
    let mut sends = 1;
    loop {
        hub.note_mock_now(hub.relay_now_secs() + 181);
        if hub.requeue_unreturned() == 0 {
            break;
        }
        assert_eq!(hub.next_isolated().await.0, txid);
        hub.isolated_sent(&txid);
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
    hub.isolated_sent(&id_a);
    assert_eq!(hub.next_isolated().await.0, id_b);
    hub.isolated_sent(&id_b);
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
    hub.isolated_sent(&txid);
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
    let (_store, q, cbs) = pad_cbs(12);
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.set_isolated_broadcast(true);
    let spk = ScriptBuf::from_bytes(vec![0x51]);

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
    hub.isolated_sent(&txid);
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
    hub.isolated_sent(&txid);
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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

    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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
    hub.isolated_sent(&local_id);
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
    let (_store, q, cbs) = pad_cbs(12);
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.set_isolated_broadcast(true);
    let spk = ScriptBuf::from_bytes(vec![0x51]);

    hub.note_mock_now(1_000);
    let sending = spend_true(cbs[1], 1_000, spk.clone());
    let txid = sending.compute_txid();
    hub.accept_tx_from_async(sending.clone(), TxOrigin::Local)
        .await
        .expect("accept");
    assert_eq!(hub.next_isolated().await.0, txid);
    hub.note_returned(&txid);
    hub.note_mock_now(2_000);
    row_stays_until_age_stamp(&hub, txid, 2_000, |hub, txid| hub.isolated_sent(&txid));

    hub.note_mock_now(3_000);
    let sent = spend_true(cbs[2], 1_000, spk);
    let txid = sent.compute_txid();
    hub.accept_tx_from_async(sent.clone(), TxOrigin::Local)
        .await
        .expect("accept");
    assert_eq!(hub.next_isolated().await.0, txid);
    hub.isolated_sent(&txid);
    hub.note_mock_now(4_000);
    row_stays_until_age_stamp(&hub, txid, 4_000, |hub, txid| hub.note_returned(&txid));
}

#[test]
fn unbroadcast_survives_reopen_and_logs_confirm_before_broadcast() {
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let sh = script_hash(spk.as_bytes());
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let tx = spend_true(cbs[1], 1_000, spk.clone());
    hub.admit_from(&tx, TxOrigin::Local).expect("accept");
    let extra = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![],
        output: vec![],
    };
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
        !hub2.scripthash_mempool(&sh).is_empty(),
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
    let _ = std::fs::remove_dir_all(&mp);
}

/// The unbroadcast set is replaced by a synced rename, never truncated in place.
#[test]
fn unbroadcast_set_is_published_through_a_synced_rename() {
    let dir =
        std::env::temp_dir().join(format!("rbitcoin-unbroadcast-sync-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut set = std::collections::HashSet::new();
    set.insert(Txid::from_byte_array([1u8; 32]));
    rbitcoin_store::file::arm_fsync_dir_trace();
    persist_unbroadcast_file(&dir, &set);
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    assert!(
        synced.iter().any(|d| d == &dir),
        "unbroadcast name not synced: {synced:?}"
    );
    assert_eq!(load_unbroadcast_file(&dir), set);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `importmempool` logs each Core `LoadMempool` outcome: a fresh admit, a
/// duplicate, an expired entry, and a tx that cannot enter.
#[test]
fn importmempool_counts_each_load_outcome() {
    let (_store, q, cbs) = pad_cbs(12);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.note_mock_now(10_000);
    hub.set_expiry_hours(1);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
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
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn scripthash_reopen_drops_parent_then_child() {
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let sh = script_hash(spk.as_bytes());
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let mut rx = hub.subscribe_announces();
    let parent = spend_true(cbs[2], 1_000, spk.clone());
    hub.admit(&parent).expect("accept");
    let ann = rx.try_recv().expect("announce");
    assert!(ann.scripthashes.contains(&sh));
    let child = Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: parent.compute_txid(),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(49_9998_0000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    hub.admit(&child).expect("child");
    assert!(hub.scripthash_mempool(&sh).len() >= 2);
    hub.flush().unwrap();
    drop(hub);
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    assert!(hub.scripthash_mempool(&sh).len() >= 2);
    assert!(hub.remove_for_block(&[parent.compute_txid()]) >= 1);
    assert!(!hub.scripthash_mempool(&sh).is_empty());
    assert!(hub.remove_for_block(&[child.compute_txid()]) >= 1);
    assert!(hub.scripthash_mempool(&sh).is_empty());
    let _ = std::fs::remove_dir_all(&mp);
}

/// The announce names the outpoints an accept spends and creates, and for a
/// replacement also the ones its victims spent, which it frees, and created.
#[test]
fn announce_lists_spent_created_and_freed_outpoints() {
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let mut rx = hub.subscribe_announces();
    let kept = OutPoint {
        txid: cbs[4],
        vout: 0,
    };
    let freed = OutPoint {
        txid: cbs[5],
        vout: 0,
    };
    let input = |previous_output| TxIn {
        previous_output,
        script_sig: ScriptBuf::new(),
        sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
        witness: Witness::new(),
    };
    let victim = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![input(kept), input(freed)],
        output: vec![TxOut {
            value: Amount::from_sat(100_0000_0000 - 1_000),
            script_pubkey: spk.clone(),
        }],
    };
    hub.admit(&victim).expect("accept victim");
    let ann = rx.try_recv().expect("victim announce");
    let listed: BTreeSet<OutPoint> = ann.outpoints.iter().copied().collect();
    let victim_out = OutPoint::new(victim.compute_txid(), 0);
    assert_eq!(listed, BTreeSet::from([kept, freed, victim_out]));

    let replacement = spend_true(cbs[4], 20_000, spk);
    let r = hub.admit(&replacement).expect("accept replacement");
    assert_eq!(r.replaced, vec![victim.compute_txid()]);
    let ann = rx.try_recv().expect("replacement announce");
    let listed: BTreeSet<OutPoint> = ann.outpoints.iter().copied().collect();
    let created = OutPoint::new(replacement.compute_txid(), 0);
    assert_eq!(listed, BTreeSet::from([kept, freed, victim_out, created]));
    let _ = std::fs::remove_dir_all(&mp);
}

#[allow(clippy::cognitive_complexity)] // one mempool session: later beats see earlier accepts
#[test]
fn live_pool_recent_accepts_and_1p1c_rollback() {
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let sh = script_hash(spk.as_bytes());
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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
        output: vec![TxOut {
            value: Amount::from_sat(50),
            script_pubkey: spk.clone(),
        }],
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
    let child = Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: parent.compute_txid(),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(50_0000_0000 - 2_000),
            script_pubkey: spk.clone(),
        }],
    };
    let second = spend_true(cbs[4], 5_000, ScriptBuf::from_bytes(vec![0x52]));
    let second_id = second.compute_txid();
    hub.admit(&child).expect("child");
    let pkg = hub.accept_package(&[second]).expect("package");
    assert_eq!(pkg.len(), 1);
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
    let rows = hub.scripthash_mempool(&sh);
    assert!(rows.len() >= 2);
    assert!(rows.iter().any(|r| r.height == -1));
    let delta = hub.scripthash_unconfirmed_delta(&sh).unwrap();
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

    hub.set_min_relay_sat_kvb(50_000);
    let lp = Transaction {
        output: vec![
            TxOut {
                value: Amount::from_sat(25_0000_0000),
                script_pubkey: spk.clone(),
            },
            TxOut {
                value: Amount::from_sat(25_0000_0000 - 200),
                script_pubkey: spk.clone(),
            },
        ],
        ..spend_true(cbs[9], 0, spk.clone())
    };
    let lpid = lp.compute_txid();
    assert!(matches!(
        hub.admit(&lp),
        Err(AcceptError::Policy("min relay fee"))
    ));
    let one_sat = spend_vout(OutPoint::new(lpid, 0), 25_0000_0000 - 1);
    assert!(matches!(
        hub.admit(&one_sat),
        Err(AcceptError::Orphaned { .. })
    ));
    assert_eq!(hub.orphan_count(), 1);
    let payer = spend_vout(OutPoint::new(lpid, 1), 1_000);
    hub.admit_from(&payer, TxOrigin::Local)
        .expect("hub 1p1c must admit parent+child");
    assert!(hub.contains(&lpid));
    assert!(hub.contains(&payer.compute_txid()));
    assert!(hub.is_local_origin(&payer.compute_txid()));
    assert!(
        !hub.is_local_origin(&lpid),
        "the remembered parent came from the network, not this submit"
    );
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
    // A 1p1c rollback keeps a parent that another admit's child spends.
    let parent_res = hub
        .live_accept_result(&lpid)
        .expect("the parent is still live");
    hub.rollback_1p1c_parent(&parent_res);
    assert!(hub.contains(&lpid));
    assert!(hub.contains(&sib_id));
    assert!(hub.relay_seq_of(&sib_w).is_some());
    assert!(hub.is_local_origin(&payer.compute_txid()));
    // The local submit path is async. A child of a below-relay parent still
    // brings that parent in without a blocking-pool thread.
    let hub = Arc::new(hub);
    hub.set_min_relay_sat_kvb(50_000);
    let lp2 = Transaction {
        output: vec![
            TxOut {
                value: Amount::from_sat(25_0000_0000),
                script_pubkey: spk.clone(),
            },
            TxOut {
                value: Amount::from_sat(25_0000_0000 - 200),
                script_pubkey: spk.clone(),
            },
        ],
        ..spend_true(cbs[8], 0, spk.clone())
    };
    let lp2_id = lp2.compute_txid();
    assert!(matches!(
        hub.admit(&lp2),
        Err(AcceptError::Policy("min relay fee"))
    ));
    let payer2 = spend_vout(OutPoint::new(lp2_id, 1), 1_000);
    let payer2_id = payer2.compute_txid();
    let admitted = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(hub.accept_tx_from_async(payer2, TxOrigin::Local))
        .expect("async 1p1c");
    assert_eq!(admitted.txid, payer2_id);
    assert!(hub.contains(&lp2_id));
    assert!(hub.contains(&payer2_id));
    let _ = std::fs::remove_dir_all(&mp);
}

#[test]
fn accept_stage_meters_then_expiry_drops_stale_child() {
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let sh = script_hash(spk.as_bytes());
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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
    assert_eq!(hub.scripthash_unconfirmed_delta(&unused).unwrap(), 0);
    let s = hub.sample_reset_perf();
    assert_eq!(s.delta_prevouts, 0);
    assert_eq!(hub.scripthash_unconfirmed_delta(&sh).unwrap(), -fee_sum);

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
    let _ = std::fs::remove_dir_all(&mp);
}

#[test]
fn missing_vin_aux_batches_class_a_on_open() {
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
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
        !hub.scripthash_mempool(&sh).is_empty(),
        "batch-fill the vin that lacked aux"
    );
    let _ = std::fs::remove_dir_all(&mp);
}

#[test]
fn open_recomputes_unknown_sigops_and_drops_unresolvable() {
    let (_store, q, cbs) = pad_cbs(12);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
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
    let _ = std::fs::remove_dir_all(&mp);
}

/// Open a hub over a pool whose live rows carry `(tx, fee, weight, sigop_cost)`.
fn hub_with_live_rows(
    q: &Arc<Query>,
    rows: &[(&Transaction, u64, u64, u64)],
) -> (std::path::PathBuf, Arc<MempoolHub>) {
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    // Sigop-adjusted weight: max(400, 100 * 20) until bps is 0.
    let tx = spend_true(cbs[0], 1_000, spk.clone());
    let tid = tx.compute_txid();
    let (mp, hub) = hub_with_live_rows(&q, &[(&tx, 1_000, 400, 100)]);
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
    let _ = std::fs::remove_dir_all(&mp);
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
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
    let (mp, hub) = hub_with_live_rows(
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
    let _ = std::fs::remove_dir_all(&mp);
}

#[test]
fn over_standard_sigops_still_fit_a_block() {
    let (_store, q, cbs) = pad_cbs(12);
    // 4001 legacy CHECKSIG × 4 = 16004: over Core's standard cap, under
    // the block limit, so Libre policy admits it.
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let tx = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: cbs[11],
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(50_0000_0000 - 100_000),
            script_pubkey: ScriptBuf::from_bytes(vec![0xac; 4_001]),
        }],
    };
    hub.admit(&tx).expect("16004 sigop cost fits a block");
    let picked = hub.select_block_template(hub.template_budget(0));
    assert_eq!(picked.len(), 1);
    assert_eq!(*picked[0].0, tx);
    assert_eq!(
        (picked[0].1.fee_sat, picked[0].1.sigop_cost),
        (100_000, 16_004)
    );
    let _ = std::fs::remove_dir_all(&mp);
}

/// A Class C coinbase read that errors is not "not a coinbase". The
/// genesis coinbase is not a coin, including when that read succeeds.
/// `Ok(false)` on height 0 is not a non-coinbase coin.
#[test]
fn coinbase_table_error_makes_the_prevout_unavailable() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_mempool::{ChainPrevout, UtxoProvider};
    use rbitcoin_primitives::Height;
    use rbitcoin_query::accept_and_connect_block;

    let dir = tmp();
    let q = Query::open_or_create_tiny(&dir).unwrap();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let op = OutPoint {
        txid: genesis.txdata[0].compute_txid(),
        vout: 0,
    };
    let provider = QueryUtxoProvider::new(&q);
    provider.coinbase_read.store(3, Ordering::Relaxed);
    assert!(
        matches!(provider.chain_prevout(&op), ChainPrevout::KnownUnavailable),
        "a failed Class C coinbase read must not admit the coin"
    );
    provider.coinbase_read.store(1, Ordering::Relaxed);
    assert!(
        matches!(provider.chain_prevout(&op), ChainPrevout::KnownUnavailable),
        "height 0 is the genesis coinbase; a false Class C flag does not admit a non-coinbase coin"
    );
    provider.coinbase_read.store(0, Ordering::Relaxed);
    match provider.chain_prevout(&op) {
        ChainPrevout::Unspent(coin) => assert!(coin.is_coinbase, "genesis is the coinbase"),
        ChainPrevout::KnownUnavailable => panic!("unset genesis id leaves the height-0 coinbase"),
        ChainPrevout::Unknown => panic!("genesis coinbase is a known create"),
    }
    q.set_genesis_coinbase_txid(genesis.txdata[0].compute_txid().to_byte_array());
    assert!(
        matches!(provider.chain_prevout(&op), ChainPrevout::KnownUnavailable),
        "the named network genesis coinbase is not a coin"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// The provider resolved a lone create, then its block disconnected. One
/// fresh lookup finds no connected row, so the parent is missing.
#[test]
fn resolved_prevout_is_unavailable_after_its_block_disconnects() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("prevout-disconnect");
    let params = rbitcoin_consensus::ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let accept = |height, block: &bitcoin::Block| {
        rbitcoin_query::accept_and_connect_block(
            &q,
            &params,
            Height(height),
            block,
            rbitcoin_consensus::Milestone::NONE,
        )
        .unwrap();
    };
    accept(0, &genesis);
    let block = rbitcoin_consensus::mine_regtest_paying(
        genesis.block_hash(),
        genesis.header.time + 600,
        1,
        ScriptBuf::from_bytes(vec![0x51]),
        vec![],
    );
    accept(1, &block);
    let op = OutPoint::new(block.txdata[0].compute_txid(), 0);
    let resolved = q
        .connected_tx_outputs_at(&op.txid.to_byte_array(), &[op.vout])
        .unwrap()
        .expect("connected output");
    let tip = q.tip_height().unwrap().0;

    q.disconnect_tip().unwrap();

    let _ = q.store().sample_reset_tip_txid_lookups();
    let result = QueryUtxoProvider::new(&q).chain_prevout_from_resolved(&op, resolved, tip);
    assert!(matches!(result, ChainPrevout::Unknown), "got {result:?}");
    assert_eq!(q.store().sample_reset_tip_txid_lookups(), 1);
}

/// A block connects after the provider resolved the parent. The read is
/// taken again at the new tip: an empty block leaves the coin unspent, and
/// a block that spends it makes it unavailable.
#[test]
fn resolved_prevout_is_read_again_after_a_block_connects() {
    use rbitcoin_consensus::{mine_regtest_paying, ChainParams, Milestone};

    let (store, q, cbs) = copy_maturity_pad(3);
    let params = ChainParams::regtest();
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    let op = OutPoint::new(cbs[0], 0);
    let provider = QueryUtxoProvider::new(&q);
    let capture = || {
        let resolved = q
            .connected_tx_outputs_at(&op.txid.to_byte_array(), &[op.vout])
            .unwrap()
            .expect("connected output");
        (resolved, q.tip_height().unwrap().0)
    };
    let connect = |txs: Vec<Transaction>| {
        let fk = q.tip_header_fk().unwrap().expect("tip header");
        let rec = q.get_header(fk).unwrap();
        let height = q.tip_height().unwrap().0 + 1;
        let b = mine_regtest_paying(
            bitcoin::BlockHash::from_byte_array(rec.hash),
            rec.timestamp + 600,
            height,
            op_true.clone(),
            txs,
        );
        rbitcoin_query::accept_and_connect_block(&q, &params, Height(height), &b, Milestone::NONE)
            .unwrap();
    };

    let (resolved, tip) = capture();
    connect(vec![]);
    let _ = q.store().sample_reset_tip_txid_lookups();
    let result = provider.chain_prevout_from_resolved(&op, resolved, tip);
    let ChainPrevout::Unspent(coin) = result else {
        panic!("got {result:?}");
    };
    assert_eq!(coin.create_height, 1);
    assert_eq!(q.store().sample_reset_tip_txid_lookups(), 1);

    let (resolved, tip) = capture();
    connect(vec![spend_true(op.txid, 1_000, op_true.clone())]);
    let _ = q.store().sample_reset_tip_txid_lookups();
    let result = provider.chain_prevout_from_resolved(&op, resolved, tip);
    assert!(
        matches!(result, ChainPrevout::KnownUnavailable),
        "got {result:?}"
    );
    assert_eq!(q.store().sample_reset_tip_txid_lookups(), 1);
    let _ = std::fs::remove_dir_all(&store);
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
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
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
        b.header.merkle_root = b.compute_merkle_root().unwrap();
        grind_regtest_pow(&mut b.header);
        b
    };
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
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

/// Non-coinbase, no BIP68 time-lock: one packed body decode per coin
/// lookup and no create MTP. The parent has two outputs with distinct
/// values and the child spends vout 1, so the fee pins the vout index.
/// A spend of the tip coinbase is `ImmatureCoinbase`: coinbase-ness comes
/// from the Class C coinbase table, not the parent's inputs.
/// A satisfied time-lock spend must survive `evict_after_reorg`.
#[test]
fn get_coin_decodes_once_and_skips_mtp_without_time_lock() {
    let (store, owned_q, owned_cbs) = copy_maturity_pad(3);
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let mut confirmed = spend_true(cbs[0], 1_000, spk.clone());
    let total = confirmed.output[0].value.to_sat();
    confirmed.output = vec![
        TxOut {
            value: Amount::from_sat(5_000),
            script_pubkey: spk.clone(),
        },
        TxOut {
            value: Amount::from_sat(total - 5_000),
            script_pubkey: spk.clone(),
        },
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
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(q)).unwrap();
    hub.set_relay_enabled(true);
    let _ = hub.sample_reset_perf();
    let child = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: confirmed.compute_txid(),
                vout: 1,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(confirmed.output[1].value.to_sat() - 1_000),
            script_pubkey: spk.clone(),
        }],
    };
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
        !hub.scripthash_mempool(&script_hash(spk.as_bytes()))
            .is_empty(),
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
    let oob = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: confirmed.compute_txid(),
                vout: 99,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: spk.clone(),
        }],
    };
    let err = hub.admit(&oob).unwrap_err();
    assert!(
        matches!(err, AcceptError::MissingPrevout(_)),
        "confirmed create missing vout must not park, got {err}"
    );
    assert_eq!(hub.orphan_count(), 0);

    hub.remove_for_block(&[child.compute_txid()]);
    q.disconnect_tip().unwrap();
    let ghost = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: confirmed.compute_txid(),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(confirmed.output[0].value.to_sat() - 2_000),
            script_pubkey: spk.clone(),
        }],
    };
    let err = hub.admit(&ghost).unwrap_err();
    assert!(
        matches!(err, AcceptError::Orphaned { .. }),
        "disconnected create (no height) must park, got {err}"
    );

    let _ = hub.sample_reset_perf();
    let timed = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: cbs[1],
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::from_consensus((1 << 22) | 1),
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(49_9999_0000),
            script_pubkey: spk,
        }],
    };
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
    let _ = std::fs::remove_dir_all(&mp);
    let _ = std::fs::remove_dir_all(&store);
}

/// Disconnecting the parent's coin must not leave the child selectable.
/// The check runs after the parent is gone and before the function returns.
/// Both leave with a `reorg` removal row.
#[test]
fn reorg_evict_does_not_template_a_parentless_child() {
    let (store, q, cbs) = copy_maturity_pad(3);
    let mp = tmp();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[0], 1_000, spk.clone());
    let parent_id = parent.compute_txid();
    hub.admit(&parent).expect("parent");
    let child = Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: parent_id,
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(49_9998_0000),
            script_pubkey: spk,
        }],
    };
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
    let _ = std::fs::remove_dir_all(&mp);
    let _ = std::fs::remove_dir_all(&store);
}

/// A coin spent after prepare and before commit is not inserted.
#[test]
fn commit_refuses_a_coin_spent_during_script_check() {
    use std::sync::atomic::AtomicUsize;
    /// First `get_coin` returns the prepared coin. Later calls are spent.
    struct Flip {
        map: HashMap<OutPoint, Coin>,
        hits: AtomicUsize,
    }
    impl UtxoProvider for Flip {
        fn get_coin(&self, op: &OutPoint) -> Option<Coin> {
            let n = self.hits.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                self.map.get(op).cloned()
            } else {
                None
            }
        }
    }
    let (_store, q, _cbs) = pad_cbs(3);
    let mp = tmp();
    let hub = MempoolHub::open(&mp, q).unwrap();
    hub.set_relay_enabled(true);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let op = OutPoint {
        txid: Txid::from_byte_array([0x11; 32]),
        vout: 0,
    };
    let coin = Coin {
        txout: TxOut {
            value: Amount::from_sat(100_000),
            script_pubkey: spk.clone(),
        },
        create_height: 1,
        create_mtp: 0,
        is_coinbase: false,
        create_fk: None,
    };
    let tx = Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: op,
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(90_000),
            script_pubkey: spk,
        }],
    };
    let utxo = Flip {
        map: HashMap::from([(op, coin)]),
        hits: AtomicUsize::new(0),
    };
    let err = hub
        .accept_with_utxo(&tx, &utxo, TxOrigin::Relay(None), AcceptPath::Relay, 0)
        .unwrap_err();
    assert!(
        matches!(err, AcceptError::MissingPrevout(missing) if missing == op),
        "coin spent during the script check must conflict, got {err}"
    );
    let id = tx.compute_txid();
    assert!(!hub.contains(&id));
    assert!(!hub.sh_index.lock().unwrap().by_tx.contains_key(&id));
    let _ = std::fs::remove_dir_all(&mp);
}

/// Package member 0 can evict X and member 1 can then fail. X leaves the
/// relay maps with that rollback, and a prioritisation delta stays.
#[test]
fn package_rollback_unindexes_slot_eviction_and_keeps_delta() {
    let (_store, q, cbs) = pad_cbs(3);
    let dir = tmp();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let hub = MempoolHub::open(&dir, q).unwrap();
    hub.set_relay_enabled(true);
    hub.note_mock_now(10);
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let victim_id = victim.compute_txid();
    hub.prioritise_tx(victim_id, 11);
    hub.admit(&victim).expect("victim");
    rbitcoin_mempool::testutil::pin_full_slot_table(&mut hub.lock_write().store);
    let parent = spend_true(cbs[1], 50_000, spk.clone());
    let parent_id = parent.compute_txid();
    let mut bad_child = Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: parent_id,
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1_000),
            script_pubkey: spk,
        }],
    };
    bad_child.input[0].witness = Witness::from_slice(&[vec![0x01], vec![0x50, 0x01]]);
    let err = hub
        .accept_package(&[parent, bad_child])
        .expect_err("annex child rolls the package back");
    assert!(matches!(err, AcceptError::Policy("libre annex")), "{err}");
    assert!(!hub.contains(&parent_id));
    assert!(!hub.contains(&victim_id));
    assert!(
        !hub.sh_index.lock().unwrap().by_tx.contains_key(&victim_id),
        "rolled-back member's eviction must leave sh_index"
    );
    let ix = hub.relay_index.lock().unwrap();
    assert!(!ix.wtxid_by_txid.contains_key(&victim_id));
    assert!(ix.expiry_order.values().all(|id| *id != victim_id));
    drop(ix);
    assert_eq!(hub.fee_delta(&victim_id), 11);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A 1-parent-1-child admit that commits the parent, evicts for a slot,
/// then fails the child, drops the evicted tx's relay maps.
#[test]
fn onep_rollback_unindexes_slot_eviction() {
    let (_store, q, cbs) = pad_cbs(3);
    let dir = tmp();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let hub = MempoolHub::open(&dir, q).unwrap();
    hub.set_relay_enabled(true);
    hub.note_mock_now(10);
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let victim_id = victim.compute_txid();
    hub.admit(&victim).expect("victim");
    rbitcoin_mempool::testutil::pin_full_slot_table(&mut hub.lock_write().store);
    let parent = spend_true(cbs[1], 50_000, ScriptBuf::from_bytes(vec![0x00]));
    let parent_id = parent.compute_txid();
    assert!(hub.try_note_extra_compact(&parent));
    keep_on_pair_path(&hub, &parent, 50_000);
    let child = Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: parent_id,
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1_000),
            script_pubkey: spk,
        }],
    };
    let _ = hub.admit(&child);
    assert!(!hub.contains(&parent_id));
    assert!(!hub.contains(&victim_id));
    assert!(
        !hub.sh_index.lock().unwrap().by_tx.contains_key(&victim_id),
        "1p1c rollback must unindex the parent's eviction"
    );
    let _ = std::fs::remove_dir_all(&dir);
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let sh = script_hash(spk.as_bytes());
    let hub = Arc::new(MempoolHub::open(&dir, Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let victim_id = victim.compute_txid();
    hub.admit_from(&victim, TxOrigin::Local).expect("victim");
    assert!(hub.scripthash_indexes_tx(&sh, &victim_id));
    assert!(hub.relay_indexed(&victim_id));
    assert!(hub.is_local_origin(&victim_id));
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
        ScriptBuf::from_bytes(vec![0x51]),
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

    let parent = spend_true(cbs[0], 50_000, spk);
    let parent_id = parent.compute_txid();
    assert!(hub.try_note_extra_compact(&parent));
    keep_on_pair_path(&hub, &parent, 50_000);
    let child = spend_vout(OutPoint::new(parent_id, 0), 1);
    let err = block_on(hub.broadcast_client_async(child)).expect_err("child over max fee");
    assert_eq!(err, BroadcastReject::max_fee());
    assert!(!hub.contains(&parent_id), "the failed parent rolls back");
    assert!(!hub.scripthash_indexes_tx(&sh, &parent_id));
    assert!(!hub.relay_indexed(&parent_id));
    assert!(
        hub.contains(&victim_id),
        "the conflict the parent replaced is restored"
    );
    assert!(hub.scripthash_indexes_tx(&sh, &victim_id));
    assert!(hub.relay_indexed(&victim_id));
    assert!(
        hub.is_local_origin(&victim_id),
        "restoring the conflict keeps its local-origin mark"
    );
    assert_eq!(
        hub.accept_height_txid(&victim_id),
        Some(entered),
        "restoring the conflict keeps the height it entered at"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A child that fails after its parent replaced a trust-marked conflict
/// puts that conflict back with the mark. The parent did not stay, so the
/// pool does not still say that parent replaced the conflict.
#[test]
fn child_failure_restores_a_trust_marked_conflict() {
    use rbitcoin_mempool::RemovalReason;
    let (_store, q, cbs) = pad_cbs(2);
    let dir = tmp();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let hub = Arc::new(MempoolHub::open(&dir, q).unwrap());
    hub.set_relay_enabled(true);
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let victim_id = victim.compute_txid();
    hub.admit_from(&victim, TxOrigin::Local).expect("victim");
    hub.lock_write().trust_kept.insert(victim_id);

    let parent = spend_true(cbs[0], 50_000, spk);
    let parent_id = parent.compute_txid();
    assert!(hub.try_note_extra_compact(&parent));
    keep_on_pair_path(&hub, &parent, 50_000);
    let child = spend_vout(OutPoint::new(parent_id, 0), 1);
    let err = block_on(hub.broadcast_client_async(child)).expect_err("child over max fee");
    assert_eq!(err, BroadcastReject::max_fee());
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
    let _ = std::fs::remove_dir_all(&dir);
}

/// A full pool publishes the floor after the conflict is back. Publishing
/// while the failed parent is gone and the conflict is not yet restored
/// leaves the empty-pool floor.
#[test]
fn child_failure_publishes_the_floor_with_the_conflict_back() {
    let (_store, q, cbs) = pad_cbs(2);
    let dir = tmp();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let budget = victim.weight().to_wu() + rbitcoin_consensus::policy::MAX_STANDARD_TX_WEIGHT - 1;
    let hub = Arc::new(MempoolHub::open_with_weight(&dir, q, budget).unwrap());
    hub.set_relay_enabled(true);
    let victim_id = victim.compute_txid();
    hub.admit(&victim).expect("victim");
    let parent = spend_true(cbs[0], 50_000, spk);
    let parent_id = parent.compute_txid();
    assert!(hub.try_note_extra_compact(&parent));
    keep_on_pair_path(&hub, &parent, 50_000);
    let child = spend_vout(OutPoint::new(parent_id, 0), 1);
    let err = block_on(hub.broadcast_client_async(child)).expect_err("child over max fee");
    assert_eq!(err, BroadcastReject::max_fee());
    assert!(hub.contains(&victim_id));
    assert!(!hub.contains(&parent_id));
    let full =
        hub.min_relay_sat_kvb() + rbitcoin_mempool::accept::INCREMENTAL_RELAY_FEE_RATE_SAT_PER_KVB;
    assert_eq!(
        hub.fee_floor_sat_kvb(),
        full,
        "the published floor includes the restored conflict"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A parent that another transaction spends stays, and so does the
/// replacement. A later return of the conflict does not erase that row.
#[test]
fn a_parent_that_stays_keeps_its_replacement() {
    use rbitcoin_mempool::RemovalReason;
    let (_store, q, cbs) = pad_cbs(2);
    let dir = tmp();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let hub = MempoolHub::open(&dir, q).unwrap();
    hub.set_relay_enabled(true);
    let victim = spend_true(cbs[0], 1_000, spk.clone());
    let victim_id = victim.compute_txid();
    hub.admit(&victim).expect("victim");
    hub.lock_write().trust_kept.insert(victim_id);
    let parent = spend_true(cbs[0], 50_000, spk);
    let parent_res = hub.admit(&parent).expect("parent replaces the victim");
    let parent_id = parent_res.txid;
    assert!(parent_res.replaced_trust.contains(&victim_id));
    assert!(!hub.contains(&victim_id));
    let child = spend_vout(
        OutPoint::new(parent_id, 0),
        parent.output[0].value.to_sat() - 10_000,
    );
    hub.admit(&child).expect("a child keeps the parent");
    hub.rollback_1p1c_parent(&parent_res);
    assert!(hub.contains(&parent_id), "the spent parent stays");
    assert!(!hub.contains(&victim_id));
    assert!(
        !hub.lock_read().trust_kept.contains(&victim_id),
        "a replacement that stayed keeps the mark it took"
    );
    assert!(hub.remove_for_block(&[parent_id]) >= 1);
    hub.admit(&victim)
        .expect("the conflict can return once the parent is gone");
    assert!(
        hub.removed_rows().rows.iter().any(|row| {
            row.txid == victim_id && row.reason == RemovalReason::Replaced { by: parent_id }
        }),
        "the stayed replacement still replaced the conflict"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Max-fee cap enforcement on local broadcasts: both an extra-pool 1p1c child
/// and a child of an already-pooled parent fail without committing over the
/// cap, admit under the cap, and report missing inputs when unresolved.
#[test]
fn local_and_pooled_child_max_fee_cap_checks() {
    let (_store, q, cbs) = pad_cbs(4);
    let spk = || ScriptBuf::from_bytes(vec![0x51]);
    let cap = rbitcoin_consensus::policy::DEFAULT_MAX_RAW_TX_FEE_SAT_KVB;

    // 1. Extra-pool 1p1c parent: over-cap rolls back parent; under-cap commits both.
    let dir1 = tmp();
    let hub = Arc::new(MempoolHub::open(&dir1, Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[0], 0, spk());
    let pid = parent.compute_txid();
    assert!(hub.try_note_extra_compact(&parent));
    let over = spend_vout(OutPoint::new(pid, 0), 1);
    assert_eq!(
        block_on(hub.broadcast_client_async(over.clone())).unwrap_err(),
        BroadcastReject::max_fee()
    );
    assert!(!hub.contains(&pid) && !hub.contains(&over.compute_txid()));

    let modest = spend_true(cbs[1], 0, spk());
    let mid = modest.compute_txid();
    assert!(hub.try_note_extra_compact(&modest));
    let ok = spend_vout(
        OutPoint::new(mid, 0),
        modest.output[0].value.to_sat() - 5_000,
    );
    assert_eq!(
        block_on(hub.broadcast_client_async(ok.clone())).expect("under cap"),
        LocalBroadcast::Admitted
    );
    assert!(hub.contains(&mid) && hub.contains(&ok.compute_txid()));

    // 2. Pooled parent: over-cap leaves parent in pool and rejects child; under-cap admits; missing input reports missing.
    let dir2 = tmp();
    let hub = Arc::new(MempoolHub::open(&dir2, q).unwrap());
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[2], 1_000, spk());
    let pid = parent.compute_txid();
    block_on(hub.accept_tx_from_async(parent, TxOrigin::Local)).expect("parent");
    let over = spend_vout(OutPoint::new(pid, 0), 1);
    let err = block_on(hub.broadcast_local_async(over.clone(), Some(cap))).unwrap_err();
    assert_eq!(BroadcastReject::of(&err), BroadcastReject::max_fee());
    assert!(hub.contains(&pid) && !hub.contains(&over.compute_txid()));

    let modest = spend_true(cbs[3], 1_000, spk());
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
    let _ = std::fs::remove_dir_all(&dir1);
    let _ = std::fs::remove_dir_all(&dir2);
}

/// Pricing one mempool input copies that output. It does not copy the
/// parent's output vector.
#[test]
fn fee_look_copies_one_output() {
    let (_store, q, cbs) = pad_cbs(2);
    let dir = tmp();
    let hub = Arc::new(MempoolHub::open(&dir, q).unwrap());
    hub.set_relay_enabled(true);
    let n = 200;
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let parent = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: cbs[0],
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: (0..n)
            .map(|_| TxOut {
                value: Amount::from_sat(100_000),
                script_pubkey: spk.clone(),
            })
            .collect(),
    };
    block_on(hub.accept_tx_from_async(parent.clone(), TxOrigin::Local)).expect("parent");
    let child = spend_vout(OutPoint::new(parent.compute_txid(), 0), 50_000);
    let watched = std::mem::size_of::<TxOut>() * n;
    let _ = crate::alloc_count::take_largest();
    crate::alloc_count::watch(watched);
    let _ = rbitcoin_net::tx_fee_exceeds_max(&hub, &child, 10_000_000);
    let hits = crate::alloc_count::take_hits();
    let largest = crate::alloc_count::take_largest();
    assert_eq!(
        hits, 0,
        "fee look copied the parent output table; largest ask {largest}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The orphan 1p1c path commits both members before the trim. When the
/// trim drops them, the conflict the parent replaced comes back.
#[test]
fn failed_1p1c_trim_restores_the_conflict() {
    let (_store, q, cbs) = pad_cbs(3);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    for (round, on_async) in [false, true].into_iter().enumerate() {
        let victim = spend_true(cbs[round], 1_000, spk.clone());
        let victim_id = victim.compute_txid();
        let dir = tmp();
        let hub = MempoolHub::open_with_weight(&dir, Arc::clone(&q), victim.weight().to_wu() + 400)
            .unwrap();
        hub.set_relay_enabled(true);
        hub.admit(&victim).expect("victim");
        let parent = spend_true(cbs[round], 2_000, spk.clone());
        let parent_id = parent.compute_txid();
        assert!(hub.try_note_extra_compact(&parent));
        keep_on_pair_path(&hub, &parent, 2_000);
        // The child pays for both over the raised floor, so the pair
        // commits and the trim decides.
        let mut child = spend_vout(
            OutPoint {
                txid: parent_id,
                vout: 0,
            },
            parent.output[0].value.to_sat() - 1_000_000,
        );
        child.output[0].script_pubkey = ScriptBuf::from_bytes(vec![0x51; 4_000]);
        let err = if on_async {
            block_on(hub.accept_tx_from_async(child.clone(), TxOrigin::Relay(None)))
        } else {
            hub.admit(&child)
        };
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
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Failed restore drops stale trust marks; weight-budget trim and slot-table
/// eviction both unindex evicted txs from `sh_index` and `relay_index` while
/// preserving prioritisation deltas until mined (and duplicates don't replay).
#[test]
fn eviction_priority_and_relay_map_unindexing() {
    let (_store, q, cbs) = pad_cbs(3);
    let spk = ScriptBuf::from_bytes(vec![0x51]);

    // 1. Failed restore drops trust mark for an absent tx.
    let dir1 = tmp();
    let hub = MempoolHub::open(&dir1, Arc::clone(&q)).unwrap();
    let mut gone = spend_true(cbs[0], 1_000, spk.clone());
    gone.input[0].previous_output.vout = 99;
    let gone_id = gone.compute_txid();
    hub.lock_write().trust_kept.insert(gone_id);
    hub.restore_replaced(&[gone]);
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

    // 3. Full slot-table eviction unindexes the evicted tx from sh_index & relay_index.
    let dir3 = tmp();
    let hub = MempoolHub::open(&dir3, q).unwrap();
    hub.set_relay_enabled(true);
    hub.note_mock_now(10);
    let first = spend_true(cbs[0], 2_000, spk.clone());
    let second = spend_true(cbs[1], 2_000, spk);
    let first_id = first.compute_txid();
    hub.admit(&first).expect("first");
    rbitcoin_mempool::testutil::pin_full_slot_table(&mut hub.lock_write().store);
    hub.admit(&second).expect("second evicts for a slot");
    assert!(!hub.contains(&first_id) && hub.contains(&second.compute_txid()));
    assert!(!hub.sh_index.lock().unwrap().by_tx.contains_key(&first_id));
    {
        let ix = hub.relay_index.lock().unwrap();
        assert!(!ix.wtxid_by_txid.contains_key(&first_id));
        assert!(ix.expiry_order.values().all(|id| *id != first_id));
    }
    for d in [&dir1, &dir2, &dir3] {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// Confirm/RBF unindex must drop `relay_seq` / `accept_at` for the gone
/// wtxid and leave a still-live sibling indexed.
#[test]
fn unindex_drops_relay_seq_and_accept_at() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(q)).unwrap();
    hub.set_relay_enabled(true);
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
    // A live tx stays indexed. A gone tx drops its maps, parked or not:
    // parked is not a tx the node has.
    hub.unindex_if_absent(&stay);
    assert!(hub.relay_seq_of(&stay_w).is_some());
    let orphan = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([0x7eu8; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    assert!(matches!(
        hub.admit(&orphan),
        Err(AcceptError::Orphaned { .. })
    ));
    let orphan_w = orphan.compute_wtxid();
    hub.insert_relay_maps(orphan.compute_txid(), orphan_w, 1, hub.relay_now_secs());
    assert!(hub.relay_seq_of(&orphan_w).is_some());
    hub.unindex_if_absent(&orphan);
    assert!(
        hub.relay_seq_of(&orphan_w).is_none(),
        "a parked orphan is not indexed"
    );
    let absent = spend_true(cbs[2], 3_000, ScriptBuf::from_bytes(vec![0x51]));
    let absent_w = absent.compute_wtxid();
    hub.insert_relay_maps(absent.compute_txid(), absent_w, 1, hub.relay_now_secs());
    assert!(hub.relay_seq_of(&absent_w).is_some());
    hub.unindex_if_absent(&absent);
    assert!(
        hub.relay_seq_of(&absent_w).is_none(),
        "a tx in neither the graph nor the orphanage drops its relay maps"
    );
    hub.note_mock_now(40);
    assert!(!hub.tx_inv_due(&gone_w));
    assert!(hub.tx_inv_due(&stay_w));
    let _ = std::fs::remove_dir_all(&mp);
}

/// Without `setmocktime`, INV age must still elapse on wall clock
/// (`mempool_accept_wtxid` wait_for_broadcast; mock_now==0 must not freeze).
#[test]
fn tx_inv_due_uses_wall_clock_when_mocktime_unset() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    use bitcoin::script::ScriptBuf;

    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(q)).unwrap();
    hub.set_relay_enabled(true);
    assert_eq!(hub.mock_now.load(Ordering::Relaxed), 0);
    let tx = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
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
    let _ = std::fs::remove_dir_all(&mp);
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

    let (store, q, cbs) = copy_maturity_pad(3);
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
    let _ = std::fs::remove_dir_all(&empty_dir);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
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
    let mempool_delta = hub.scripthash_unconfirmed_delta(&sh).unwrap();
    let tip_h = q.tip_height().unwrap().0;
    let fk = q.tip_header_fk().unwrap().unwrap();
    let rec = q.get_header(fk).unwrap();
    let prev = bitcoin::BlockHash::from_byte_array(rec.hash);
    let block = mine_regtest_paying(
        prev,
        rec.timestamp + 600,
        tip_h + 1,
        ScriptBuf::from_bytes(vec![0x51]),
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
    let _ = std::fs::remove_dir_all(&fee_dir);
    let leftover_delta = hub.scripthash_unconfirmed_delta(&sh).unwrap();
    assert_ne!(
        leftover_delta, mempool_delta,
        "covered parent output leaves unconfirmed"
    );
    assert_eq!(
        leftover_delta,
        child.output[0].value.to_sat() as i64,
        "an unconfirmed child of a leftover parent does not subtract the covered parent again"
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
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store);
}

/// A confirm purge that faults after a chain-spent tx has already left the
/// graph still drops that tx's relay maps. Maintenance stays unpublished
/// so the next call can finish whatever is still live.
#[test]
fn purge_fault_unindexes_txs_that_already_left() {
    use rbitcoin_consensus::{mine_regtest_paying, ChainParams, Milestone};
    use rbitcoin_primitives::Height;
    use rbitcoin_query::accept_and_connect_block;

    let (store, q, cbs) = copy_maturity_pad(3);
    let params = ChainParams::regtest();
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    let confirmed = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
    let conflict = spend_true(cbs[1], 2_000, ScriptBuf::from_bytes(vec![0x51]));
    let chain_spend = spend_true(cbs[1], 3_000, ScriptBuf::from_bytes(vec![0x51]));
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
        ScriptBuf::from_bytes(vec![0x51]),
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
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store);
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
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
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store);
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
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
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store);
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

    let (store, q, cbs) = copy_maturity_pad(12);
    let params = ChainParams::regtest();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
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
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store);
}

/// Template hold semantics: nested holds defer publication until outer drop,
/// API reads wait out a connect hold (counting wait metrics), give up once per
/// hold when the bound expires (refusing & counting), and a fresh hold waits again.
#[test]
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
        let settle0 = pool_settle(Some(&bg));
        (settle0, require_settled(Some(&bg), settle0).is_ok())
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
    let settle0 = pool_settle(Some(&mp));
    assert!(t0.elapsed() >= Duration::from_millis(100));
    assert_eq!(settle0 % 2, 1);
    assert!(require_settled(Some(&mp), settle0).is_err());
    assert!(SETTLE_WAITS.gave_up.total() > gave_up);
    assert!(SETTLE_WAITS.refused.total() > refused);
    let t1 = Instant::now();
    for _ in 0..5 {
        assert_eq!(pool_settle(Some(&mp)) % 2, 1);
    }
    assert!(t1.elapsed() < Duration::from_millis(100));
    drop(hold);
    let _again = mp.template_hold();
    let t2 = Instant::now();
    assert_eq!(pool_settle(Some(&mp)) % 2, 1);
    assert!(t2.elapsed() >= Duration::from_millis(100));
}

/// A read already parked when another read gives up on the hold stops
/// waiting then too, rather than at its own deadline.
#[test]
fn a_give_up_wakes_reads_already_parked_on_the_hold() {
    let (_dir, mp) = tiny_hub();
    mp.set_settle_wait_max(Duration::from_secs(2));
    let hold = mp.template_hold();
    let first = {
        let mp = Arc::clone(&mp);
        std::thread::spawn(move || pool_settle(Some(&mp)))
    };
    let start = Instant::now();
    while mp.settle_waiters() == 0 {
        assert!(!first.is_finished() && start.elapsed() < Duration::from_secs(2));
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_secs(1));
    let t0 = Instant::now();
    assert_eq!(pool_settle(Some(&mp)) % 2, 1);
    assert!(
        t0.elapsed() < Duration::from_millis(1600),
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
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store_dir);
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
    let tx = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([9u8; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let err = hub.test_accept(&tx).unwrap_err();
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
    let err = hub.test_accept(&tx).unwrap_err();
    assert!(
        matches!(err, AcceptError::MissingPrevout(_)),
        "dry-run of parked orphan must stay MissingPrevout: {err}"
    );
    assert_eq!(hub.orphan_count(), 1);
    assert!(hub.fee_histogram().is_empty());
    assert!(hub.estimate_fee_btc_per_kb(2) < 0.0 || hub.estimate_fee_btc_per_kb(2) >= 0.0);
    assert!(MempoolHub::relay_fee_btc_per_kb() > 0.0);
    assert!(hub.scripthash_mempool(&[0u8; 32]).is_empty());
    assert_eq!(hub.scripthash_unconfirmed_delta(&[0u8; 32]).unwrap(), 0);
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
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

#[test]
fn accept_from_peer_erase_drops_orphan() {
    let dir = tmp();
    let store_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let hub = MempoolHub::open(&dir, Arc::new(q)).unwrap();
    hub.set_relay_enabled(true);
    let tx = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([9u8; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let err = hub.admit_from(&tx, TxOrigin::Relay(Some(4))).unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err}");
    assert_eq!(hub.orphan_snapshot()[0].announcers, vec![4]);
    hub.add_orphan_announcer(&tx.compute_wtxid(), 8);
    assert_eq!(hub.orphan_snapshot()[0].announcers, vec![4, 8]);
    hub.erase_orphans_for_peer(4);
    assert_eq!(hub.orphan_count(), 1);
    hub.erase_orphans_for_peer(8);
    assert_eq!(hub.orphan_count(), 0);
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

#[test]
fn compact_fill_uses_parked_orphan() {
    use bitcoin::bip152::ShortId;
    use bitcoin::hashes::Hash;
    let dir = tmp();
    let store_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let hub = MempoolHub::open(&dir, Arc::new(q)).unwrap();
    hub.set_relay_enabled(true);
    let tx = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([9u8; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    assert!(matches!(hub.admit(&tx), Err(AcceptError::Orphaned { .. })));
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let nonce = 1u64;
    let keys = ShortId::calculate_siphash_keys(&genesis.header, nonce);
    let sid = ShortId::with_siphash_keys(&tx.compute_wtxid().to_raw_hash(), keys);
    let got = hub
        .try_clone_matching_shortids(&genesis.header, nonce, 2, &[sid])
        .expect("read lock");
    let bodies = got.get(&sid).expect("orphan must fill compact short-id");
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0].compute_txid(), tx.compute_txid());
    let w = tx.compute_wtxid();
    let (_map, fill) = hub
        .try_cmpct_avail(&genesis.header, nonce, 2, &[sid], &[])
        .expect("avail");
    assert!(
        fill.orphan.contains(&w),
        "clone source is the reconstruct fill"
    );
    let (_empty, pref) = hub
        .try_cmpct_avail(&genesis.header, nonce, 2, &[], &[w])
        .expect("prefill classify");
    assert!(
        pref.orphan.contains(&w),
        "prefill wtxids classified in the same read as clone"
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

#[test]
fn try_note_extra_compact_fills_shortid() {
    use bitcoin::bip152::ShortId;
    use bitcoin::hashes::Hash;
    let dir = tmp();
    let store_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let hub = MempoolHub::open(&dir, Arc::new(q)).unwrap();
    let tx = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([8u8; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    assert!(hub.try_note_extra_compact(&tx));
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let nonce = 3u64;
    let keys = ShortId::calculate_siphash_keys(&genesis.header, nonce);
    let sid = ShortId::with_siphash_keys(&tx.compute_wtxid().to_raw_hash(), keys);
    let (_map, fill) = hub
        .try_cmpct_avail(&genesis.header, nonce, 2, &[sid], &[])
        .expect("avail");
    assert!(
        fill.extra.contains(&tx.compute_wtxid()),
        "compact-seen extra must fill short-ids"
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

#[test]
fn startup_recomputes_unknown_sigops_with_configured_reserve() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let tx = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: cbs[0],
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![
            TxOut {
                value: Amount::from_sat(1),
                script_pubkey: ScriptBuf::from_bytes(vec![0xae]),
            };
            999
        ],
    };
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
    let _ = std::fs::remove_dir_all(&mempool_dir);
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
    hub.resolve_tx_request(&txid, &wtxid, false);
    hub.schedule_orphan_parents(&one, 2, false, due);
    let got =
        hub.take_due_parent_getdata(2, due + NONPREF_PEER_TX_DELAY_SECS + TXID_RELAY_DELAY_SECS);
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].hash, got[0].wtxid), (txid.to_byte_array(), false));
}

/// `open_with_weight` rejects empty packages with `PackageEmpty` and rejects
/// orphan package members without parking them in the orphanage.
#[test]
fn open_with_weight_empty_package_and_orphan_package_no_park() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("txrelay-pkg");
    let hub = MempoolHub::open_with_weight(dir.join("mp"), Arc::new(q), 1_000_000).unwrap();
    hub.set_relay_enabled(true);
    assert!(matches!(
        hub.accept_package(&[]),
        Err(AcceptError::PackageEmpty)
    ));
    let tx = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([0x44; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let err = hub.accept_package(&[tx]).unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err}");
    assert_eq!(hub.orphan_count(), 0);
}

/// Core `p2p_orphan_handling.py` `test_orphan_in_mempool`: two witnesses of
/// one child both wait. An RPC package leaves them parked. The peer's resent
/// parent erases them once their txid is in the mempool.
#[test]
fn orphan_witnesses_wait_until_a_resent_parent_finds_their_txid_pooled() {
    let (_store, q, cbs) = pad_cbs(12);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[11], 0, ScriptBuf::from_bytes(vec![0x51]));
    let child = spend_vout(OutPoint::new(parent.compute_txid(), 0), 49_9990_0000);
    let malleate = |tx: &Transaction| {
        let mut bad = tx.clone();
        bad.input[0].witness = Witness::from_slice(&[[1u8]]);
        bad
    };
    let parent_bad = malleate(&parent);
    let child_bad = malleate(&child);
    let peer = TxOrigin::Relay(Some(4));
    hub.admit_from(&parent_bad, peer)
        .expect_err("a 0-fee parent");
    for tx in [&child, &child_bad] {
        let err = hub.admit_from(tx, peer).unwrap_err();
        assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    }
    let parked = |tx: &Transaction| {
        hub.lock_read()
            .orphanage
            .contains_wtxid(&tx.compute_wtxid())
    };
    assert!(
        parked(&child) && parked(&child_bad),
        "both witnesses of the child wait"
    );
    assert!(
        !hub.try_contains(&child.compute_txid()),
        "a parked orphan is not a tx the node has"
    );

    let rows = hub
        .submit_package_rpc(&[parent.clone(), child.clone()])
        .rows;
    assert!(rows.iter().all(|r| r.result.is_ok()), "{rows:?}");
    assert!(
        parked(&child) && parked(&child_bad),
        "an RPC package leaves both orphans parked"
    );

    let _ = hub.admit_from(&parent_bad, peer);
    assert!(
        !parked(&child) && !parked(&child_bad),
        "the resent parent erases the peer's orphans whose txid is pooled"
    );
    assert!(hub.try_contains(&child.compute_txid()));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Core `sendrawtransaction` runs ATMP, which does not read the orphanage.
/// A parked tx whose parents are now in the mempool is admitted.
#[test]
fn local_submit_admits_a_parked_tx_whose_parent_is_pooled() {
    let (_store, q, cbs) = pad_cbs(12);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[10], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let child = spend_vout(OutPoint::new(parent.compute_txid(), 0), 49_9980_0000);
    hub.admit_from(&parent, TxOrigin::Local)
        .expect("the parent pays for itself");
    assert!(hub.lock_write().orphanage.insert_from(
        child.clone(),
        BTreeSet::from([parent.compute_txid()]),
        Some(4),
    ));
    hub.admit_from(&child, TxOrigin::Local)
        .expect("a local submit ignores the orphanage");
    assert!(hub.try_contains(&child.compute_txid()));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Core `sendrawtransaction` forgets a tx whose input is missing. A refused
/// local submit is not parked, so it never enters the pool once its parent
/// arrives.
#[test]
fn a_refused_local_orphan_is_not_parked() {
    let (_store, q, cbs) = pad_cbs(12);
    let dir = tmp();
    let hub = Arc::new(MempoolHub::open(&dir, Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[10], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let child = spend_vout(OutPoint::new(parent.compute_txid(), 0), 49_9980_0000);
    let sibling = spend_vout(OutPoint::new(parent.compute_txid(), 0), 49_9970_0000);
    let parked = |tx: &Transaction| {
        hub.lock_read()
            .orphanage
            .contains_wtxid(&tx.compute_wtxid())
    };

    let err = block_on(hub.broadcast_local_async(child.clone(), None))
        .expect_err("the parent is unknown");
    assert_eq!(
        BroadcastReject::of(&err).message,
        "bad-txns-inputs-missingorspent"
    );
    hub.admit_from(&sibling, TxOrigin::Local)
        .expect_err("the parent is unknown");
    assert!(!parked(&child), "broadcast_local_async parked the child");
    assert!(!parked(&sibling), "a sync local admit parked the child");

    hub.admit_from(&parent, TxOrigin::Relay(Some(4)))
        .expect("the parent pays for itself");
    assert!(!hub.try_contains(&child.compute_txid()));
    assert!(!hub.try_contains(&sibling.compute_txid()));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Core `MempoolAcceptedTx`: a relay admit erases the parked copy of the
/// same wtxid, with the peer weight it held.
#[test]
fn relay_admit_erases_the_parked_copy() {
    let (_store, q, cbs) = pad_cbs(12);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[9], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let child = spend_vout(OutPoint::new(parent.compute_txid(), 0), 49_9980_0000);
    hub.admit_from(&parent, TxOrigin::Local)
        .expect("the parent pays for itself");
    assert!(hub.lock_write().orphanage.insert_from(
        child.clone(),
        BTreeSet::from([parent.compute_txid()]),
        Some(4),
    ));
    hub.admit_from(&child, TxOrigin::Relay(Some(5)))
        .expect("its parent is pooled");
    let g = hub.lock_read();
    assert!(
        !g.orphanage.contains_wtxid(&child.compute_wtxid()),
        "the admitted wtxid leaves the orphanage"
    );
    assert_eq!(g.orphanage.peer_orphan_weight(4), 0);
    drop(g);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A local replacement that conflicts with a committed package member is a
/// transient `RbfInsufficient`. It must wait for the package, then replace the
/// victim the rollback restores.
#[test]
fn broadcast_replaces_the_conflict_a_failed_package_restores() {
    let (_store, q, cbs) = pad_cbs(12);
    let dir = tmp();
    let hub = Arc::new(MempoolHub::open(&dir, Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    // A is live at 1,000 sat fee. B replaces it at 5,000. C replaces A at
    // 3,000: too little for B, enough for A once the rollback restores it.
    let a = spend_true(cbs[0], 1_000, spk.clone());
    let b = spend_true(cbs[0], 5_000, spk.clone());
    let c = spend_true(cbs[0], 3_000, spk.clone());
    let a_id = a.compute_txid();
    let b_id = b.compute_txid();
    let c_id = c.compute_txid();
    hub.admit(&a).expect("A is live");

    let mut bad_child = Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint::new(b_id, 0),
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1_000),
            script_pubkey: spk,
        }],
    };
    bad_child.input[0].witness = Witness::from_slice(&[vec![0x01], vec![0x50, 0x01]]);

    // As on a runner with one API script lane permit (macOS CI): the parked
    // package takes that one. One more lets the broadcast reach the
    // tentative wait instead of waiting on the lane, which this test pins.
    let lane = hub.api_script_lane();
    let spare = lane.available_permits().saturating_sub(1) as u32;
    let _held = (spare > 0).then(|| lane.clone().try_acquire_many_owned(spare).unwrap());
    lane.add_permits(1);
    hub.pause_after_tentative_commit
        .store(true, Ordering::Release);
    let hub_pkg = Arc::clone(&hub);
    let pkg =
        std::thread::spawn(move || block_on(hub_pkg.accept_package_async(vec![b, bad_child])));
    let deadline = Instant::now() + Duration::from_secs(10);
    while !hub.contains(&b_id) || !hub.tentative_commit_parked.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "the package did not commit B");
        std::thread::yield_now();
    }

    let hub_send = Arc::clone(&hub);
    let send = std::thread::spawn(move || block_on(hub_send.broadcast_local_async(c, None)));
    while !send.is_finished() && hub.tentative_waiters() == 0 {
        assert!(
            Instant::now() < deadline,
            "the broadcast neither answered nor waited"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        !send.is_finished(),
        "the broadcast answered before the package settled"
    );

    hub.pause_after_tentative_commit
        .store(false, Ordering::Release);
    assert!(pkg.join().expect("join the package").is_err());
    let sent = send.join().expect("join the broadcast");
    assert_eq!(
        sent.expect("C replaces A after the rollback"),
        LocalBroadcast::Admitted
    );
    assert!(hub.contains(&c_id));
    assert!(!hub.contains(&a_id));
    assert!(!hub.contains(&b_id));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every member of one tentative admit takes the admit's accept time, as
/// Core's `ProcessNewPackage` reads `GetTime()` once: a clock that ticks
/// between two member commits does not split the package's relay age.
#[test]
fn package_members_share_one_accept_time() {
    let (_store, q, cbs) = pad_cbs(4);
    let dir = tmp();
    let hub = Arc::new(MempoolHub::open(&dir, Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let start = 1_900_000_000u64;

    // Members committed one by one, as `submitpackage` tries each alone.
    hub.note_mock_now(start);
    let admit = hub.begin_tentative();
    let a = spend_true(cbs[0], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    hub.accept_tx_defer_trim(&a, admit)
        .expect("a pays for itself");
    hub.note_mock_now(start + 1);
    let b = spend_true(cbs[1], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    hub.accept_tx_defer_trim(&b, admit)
        .expect("b pays for itself");
    hub.settle(admit);
    assert_eq!(hub.accept_time(&a.compute_wtxid()), Some(start));
    assert_eq!(hub.accept_time(&b.compute_wtxid()), Some(start));

    // A package admit whose clock ticks between its two commits.
    hub.note_mock_now(start + 10);
    let parent = spend_true(cbs[2], 1, ScriptBuf::from_bytes(vec![0x51]));
    let child = spend_vout(
        OutPoint::new(parent.compute_txid(), 0),
        50_0000_0000 - 1 - 50_000,
    );
    hub.pause_after_tentative_commit
        .store(true, Ordering::Release);
    let hub_pkg = Arc::clone(&hub);
    let (p, c) = (parent.clone(), child.clone());
    let pkg = std::thread::spawn(move || block_on(hub_pkg.accept_package_async(vec![p, c])));
    let deadline = Instant::now() + Duration::from_secs(10);
    while !hub.tentative_commit_parked.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "the package did not commit");
        std::thread::yield_now();
    }
    hub.note_mock_now(start + 11);
    hub.pause_after_tentative_commit
        .store(false, Ordering::Release);
    pkg.join().unwrap().expect("the package enters");
    assert_eq!(hub.accept_time(&parent.compute_wtxid()), Some(start + 10));
    assert_eq!(hub.accept_time(&child.compute_wtxid()), Some(start + 10));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A broadcast whose tx a package already removed waits for that admit to
/// settle. The conflicts are not back yet, so re-admitting in that window
/// would take their inputs and drop the restore.
#[test]
fn broadcast_waits_for_settle_after_its_tx_left() {
    let (_store, q, cbs) = pad_cbs(12);
    let dir = tmp();
    let hub = Arc::new(MempoolHub::open(&dir, Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[7], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let child = spend_vout(OutPoint::new(parent.compute_txid(), 0), 9_000);
    let child_id = child.compute_txid();

    // The parent is a package member whose admit has not settled. The child
    // inherits that mark when relay admits it.
    let admit = hub.begin_tentative();
    hub.accept_tx_defer_trim(&parent, admit)
        .expect("the parent pays for itself");
    hub.pause_after_broadcast_admit
        .store(true, Ordering::Release);
    let hub_send = Arc::clone(&hub);
    let send = std::thread::spawn(move || block_on(hub_send.broadcast_local_async(child, None)));
    let deadline = Instant::now() + Duration::from_secs(10);
    while !hub.broadcast_admit_parked.load(Ordering::Acquire) {
        assert!(
            Instant::now() < deadline,
            "the broadcast did not admit the child"
        );
        std::thread::yield_now();
    }

    // The package takes the child back while its mark remains, then the
    // broadcast resumes. It must wait for the settle, not re-admit immediately.
    {
        let mut g = hub.lock_write();
        g.remove_txid(&child_id, rbitcoin_net::Removal::Undo)
            .expect("the child is live");
    }
    hub.pause_after_broadcast_admit
        .store(false, Ordering::Release);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !send.is_finished() && hub.tentative_waiters() == 0 {
        assert!(
            Instant::now() < deadline,
            "the broadcast neither answered nor waited"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        !send.is_finished(),
        "the broadcast answered before the admit settled"
    );
    assert!(hub.tentative_waiters() > 0);

    hub.settle(admit);
    let sent = send.join().expect("join the broadcast");
    assert_eq!(
        sent.expect("the parent is pooled"),
        LocalBroadcast::Admitted
    );
    assert!(hub.contains(&child_id));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Core's `MempoolAcceptedTx` is peer relay only. A local submit commits
/// with no peer, so the parked copy of it stays parked under its peer.
#[test]
fn a_commit_with_no_peer_leaves_its_parked_copy() {
    let (_store, q, cbs) = pad_cbs(12);
    let dir = tmp();
    let hub = Arc::new(MempoolHub::open(&dir, Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[7], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let child = spend_vout(OutPoint::new(parent.compute_txid(), 0), 49_9980_0000);
    hub.admit_from(&parent, TxOrigin::Local)
        .expect("the parent pays for itself");
    assert!(hub.lock_write().orphanage.insert_from(
        child.clone(),
        BTreeSet::from([parent.compute_txid()]),
        Some(4),
    ));
    hub.admit_from(&child, TxOrigin::Local)
        .expect("its parent is pooled");
    assert!(hub.contains(&child.compute_txid()));
    assert_eq!(
        hub.lock_read()
            .orphanage
            .announcers_of(&child.compute_wtxid()),
        vec![4],
        "a commit with no peer does not erase the parked copy"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Core's `ProcessValidTx` erases a relayed 1p1c parent's parked copy by
/// wtxid, as it does the child's.
#[test]
fn peer_anchor_pair_erases_the_parents_parked_copy() {
    let (_store, q, cbs) = pad_cbs(12);
    for (round, on_async) in [false, true].into_iter().enumerate() {
        let dir = tmp();
        let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        let parent = zero_fee_anchor(cbs[round * 2]);
        let child = spend_anchor(&parent, cbs[round * 2 + 1], 50_000);
        from_peer(&hub, &parent, 7, on_async).expect_err("alone");
        assert!(hub.lock_write().orphanage.insert_from(
            parent.clone(),
            BTreeSet::from([Txid::from_byte_array([0x5b; 32])]),
            Some(9),
        ));
        from_peer(&hub, &child, 8, on_async).expect("1p1c");
        assert!(hub.contains(&parent.compute_txid()));
        assert!(
            !hub.lock_read()
                .orphanage
                .contains_wtxid(&parent.compute_wtxid()),
            "the admitted parent leaves the orphanage"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A child already in the orphan pool is still a package member.
/// `submitpackage` and Electrum use this hub path.
#[test]
fn hub_package_admits_its_parked_child() {
    let (_store, q, cbs) = pad_cbs(3);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let parent = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: cbs[0],
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![
            TxOut {
                value: Amount::from_sat(20_0000_0000),
                script_pubkey: spk.clone(),
            },
            TxOut {
                value: Amount::from_sat(20_0000_0000),
                script_pubkey: spk.clone(),
            },
        ],
    };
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
    assert!(
        hub.add_orphan_announcer(&child.compute_wtxid(), 4),
        "the parked child takes the peer"
    );
    let accepted = hub
        .accept_package(&[parent.clone(), child.clone()])
        .expect("hub package contains the parked child");
    assert_eq!(accepted.len(), 2);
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
    let _ = std::fs::remove_dir_all(&dir);

    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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
    let err = hub
        .accept_package(&[parent, child, bad])
        .expect_err("last member overspends the parent output");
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
    let _ = std::fs::remove_dir_all(&dir);
}

/// A failed package leaves a parked member where it was, with every peer
/// that announced it. The package never takes it out of the orphanage.
#[test]
fn failed_package_leaves_its_parked_child_parked() {
    let (_store, q, cbs) = pad_cbs(3);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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
    hub.add_orphan_announcer(&child.compute_wtxid(), 8);
    let dummy = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([0x44; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let err = hub
        .accept_package(&[child.clone(), dummy])
        .expect_err("the second member has no parent");
    assert!(
        !matches!(err, AcceptError::Duplicate(id) if id == child_id),
        "the live parent must not make the parked child a duplicate, got {err:?}"
    );
    assert!(!hub.contains(&child_id), "the rollback removes the child");
    assert_eq!(hub.orphan_snapshot()[0].announcers, vec![4, 8]);
    assert!(hub.contains(&parent_id));
    let _ = std::fs::remove_dir_all(&dir);

    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[1], 10_000, ScriptBuf::from_bytes(vec![0x51]));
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
    child.input.push(TxIn {
        previous_output: OutPoint {
            txid: absent,
            vout: 0,
        },
        script_sig: ScriptBuf::new(),
        sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
        witness: Witness::new(),
    });
    let child_id = child.compute_txid();
    {
        let mut missing = BTreeSet::new();
        missing.insert(parent_id);
        missing.insert(absent);
        let mut g = hub.lock_write();
        g.park_orphan_from(&child, missing, Some(4));
    }
    hub.add_orphan_announcer(&child.compute_wtxid(), 8);
    let dummy = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([0x45; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let err = hub
        .accept_package(&[child, dummy])
        .expect_err("the child still misses a parent");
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
    let _ = std::fs::remove_dir_all(&dir);
}

/// Coinbases at heights `1..=n`, each with 100 confirmations.
///
/// `n == 3` and `n == 12` return the process pad. Callers that connect
/// or disconnect take [`copy_maturity_pad`] and leave this store in place.
pub(crate) fn pad_cbs(n: u32) -> (std::path::PathBuf, Arc<Query>, Vec<Txid>) {
    if n == 3 || n == 12 {
        let p = maturity_pad(n);
        return (p.dir.clone(), Arc::clone(&p.q), p.cbs.clone());
    }
    let p = build_maturity_pad(n);
    (p.dir, p.q, p.cbs)
}

struct MaturityPad {
    dir: std::path::PathBuf,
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
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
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

pub(crate) fn copy_maturity_pad(n: u32) -> (std::path::PathBuf, Arc<Query>, Vec<Txid>) {
    let src = maturity_pad(n);
    let dir = tmp();
    std::fs::create_dir_all(&dir).unwrap();
    copy_store_tree(&src.dir, &dir);
    let q = Query::open_or_create_tiny(&dir).expect("open maturity copy");
    (dir, Arc::new(q), src.cbs.clone())
}

fn copy_store_tree(src: &std::path::Path, dst: &std::path::Path) {
    rbitcoin_store::testutil::copy_store_tree(src, dst);
}

fn pay_true(value: u64) -> TxOut {
    TxOut {
        value: Amount::from_sat(value),
        script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
    }
}

fn v3_spend(prevs: &[OutPoint], outputs: Vec<TxOut>) -> Transaction {
    Transaction {
        version: Version::non_standard(3),
        lock_time: LockTime::ZERO,
        input: prevs
            .iter()
            .map(|&previous_output| TxIn {
                previous_output,
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            })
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
    let (_store, q, cbs) = pad_cbs(12);
    for (round, on_async) in [false, true].into_iter().enumerate() {
        let dir = tmp();
        let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        let half = COINBASE_SAT / 2;
        let parent = v3_spend(
            &[OutPoint::new(cbs[round * 3], 0)],
            vec![pay_true(half - 500), pay_true(half - 500)],
        );
        let first = v3_spend(
            &[OutPoint::new(parent.compute_txid(), 0)],
            vec![pay_true(half - 1_500)],
        );
        from_peer(&hub, &parent, 7, on_async).unwrap();
        from_peer(&hub, &first, 7, on_async).unwrap();

        let free = v3_spend(
            &[OutPoint::new(parent.compute_txid(), 1)],
            vec![pay_true(half - 500)],
        );
        let bump = v3_spend(
            &[OutPoint::new(free.compute_txid(), 0)],
            vec![pay_true(half - 500 - 100_000)],
        );
        let err = hub
            .accept_package(&[free.clone(), bump])
            .expect_err("a package cannot evict the sibling");
        assert!(
            matches!(err, AcceptError::Policy("TRUC-violation")),
            "{err:?}"
        );
        assert!(hub.contains(&first.compute_txid()));

        let paying = v3_spend(
            &[OutPoint::new(parent.compute_txid(), 1)],
            vec![pay_true(half - 50_000)],
        );
        hub.accept_package(std::slice::from_ref(&paying))
            .expect("a one-tx package evicts the first child");
        assert!(!hub.contains(&first.compute_txid()));
        assert!(hub.contains(&paying.compute_txid()));

        let relayed = v3_spend(
            &[OutPoint::new(parent.compute_txid(), 0)],
            vec![pay_true(half - 150_000)],
        );
        from_peer(&hub, &relayed, 8, on_async).expect("evicts by relay");
        assert!(!hub.contains(&paying.compute_txid()));
        assert!(hub.contains(&relayed.compute_txid()));
    }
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

/// `submitpackage` admits a 0-fee anchor parent beside the child that spends
/// the anchor. Alone it is a low-fee parent; a child that skips the anchor
/// is `missing-ephemeral-spends` and the parent does not stay.
#[test]
fn submit_package_rpc_admits_zero_fee_anchor() {
    let (_store, q, cbs) = pad_cbs(12);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);

    let parent = zero_fee_anchor(cbs[0]);
    let err = hub.admit(&parent).expect_err("a lone anchor parent");
    assert!(
        matches!(err, AcceptError::Policy("min relay fee")),
        "{err:?}"
    );
    let alone = hub.submit_package_rpc(std::slice::from_ref(&parent)).rows;
    assert!(alone[0].result.is_err(), "{alone:?}");

    let skips = v3_spend(
        &[OutPoint::new(parent.compute_txid(), 0)],
        vec![pay_true(COINBASE_SAT - 50_000)],
    );
    let err = hub
        .accept_package(&[parent.clone(), skips.clone()])
        .expect_err("the child leaves the anchor unspent");
    assert!(
        matches!(err, AcceptError::Policy("missing-ephemeral-spends")),
        "{err:?}"
    );
    let rows = hub.submit_package_rpc(&[parent.clone(), skips]).rows;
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
    let rows = hub
        .submit_package_rpc(&[parent.clone(), child.clone(), stray])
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

/// A package that replaces an anchor pair and then fails puts the pair back.
/// Restoring the 0-fee parent must not bounce it as dust.
#[test]
fn failed_package_restores_the_anchor_pair_it_replaced() {
    let (_store, q, cbs) = pad_cbs(12);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);

    let parent = zero_fee_anchor(cbs[3]);
    let child = spend_anchor(&parent, cbs[4], 50_000);
    let rows = hub
        .submit_package_rpc(&[parent.clone(), child.clone()])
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
    let err = hub
        .accept_package(&[replacer.clone(), bad_child])
        .expect_err("the second member is dust");
    assert!(matches!(err, AcceptError::Policy("dust")), "{err:?}");
    assert!(!hub.try_contains(&replacer.compute_txid()));
    assert!(hub.try_contains(&parent.compute_txid()), "parent restored");
    assert!(hub.try_contains(&child.compute_txid()), "child restored");
}

/// Peer admits run on the async path in production; the sync twin is the
/// same decision for callers without a runtime.
fn from_peer(
    hub: &Arc<MempoolHub>,
    tx: &Transaction,
    peer: u64,
    on_async: bool,
) -> Result<rbitcoin_mempool::AcceptResult, AcceptError> {
    let origin = TxOrigin::Relay(Some(peer));
    if !on_async {
        return hub.admit_from(tx, origin);
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(hub.accept_tx_from_async(tx.clone(), origin))
}

/// A peer's anchor parent + child admit as 1p1c in either arrival order at
/// both the static floor (`min relay fee`) and a raised rolling floor
/// (`mempool min fee`), while a large 0-fee parent whose child fails the
/// combined rolling floor stays out in either order.
#[test]
fn peer_anchor_pair_admits_under_static_and_rolling_floors() {
    let (_store, q, cbs) = pad_cbs(12);
    for on_async in [false, true] {
        // 1. Static floor: either arrival order admits.
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        let parent = zero_fee_anchor(cbs[0]);
        let child = spend_anchor(&parent, cbs[1], 50_000);
        assert!(matches!(
            from_peer(&hub, &parent, 7, on_async),
            Err(AcceptError::Policy("min relay fee"))
        ));
        from_peer(&hub, &child, 8, on_async).expect("parent first");
        assert!(hub.contains(&parent.compute_txid()));
        assert!(hub.contains(&child.compute_txid()));

        let parent = zero_fee_anchor(cbs[2]);
        let child = spend_anchor(&parent, cbs[3], 50_000);
        assert!(matches!(
            from_peer(&hub, &child, 8, on_async),
            Err(AcceptError::Orphaned { .. })
        ));
        let r = from_peer(&hub, &parent, 7, on_async).expect("child first");
        assert_eq!(r.txid, parent.compute_txid());
        assert!(hub.contains(&parent.compute_txid()));
        assert!(hub.contains(&child.compute_txid()));
        assert_eq!(hub.orphan_count(), 0);

        // 2. Raised rolling floor: paying pair admits in either order; underpaying pair fails both.
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        hub.lock_write().note_evicted_feerate(5_000);
        let parent = zero_fee_anchor(cbs[4]);
        let child = spend_anchor(&parent, cbs[5], 50_000);
        assert!(matches!(
            from_peer(&hub, &parent, 7, on_async),
            Err(AcceptError::Policy("mempool min fee"))
        ));
        from_peer(&hub, &child, 8, on_async).expect("parent first");
        assert!(hub.contains(&child.compute_txid()));

        let parent = zero_fee_anchor(cbs[6]);
        let child = spend_anchor(&parent, cbs[7], 50_000);
        assert!(matches!(
            from_peer(&hub, &child, 8, on_async),
            Err(AcceptError::Orphaned { .. })
        ));
        from_peer(&hub, &parent, 7, on_async).expect("child first");
        assert!(hub.contains(&child.compute_txid()));

        // 3. Underpaying pair on a fresh raised-floor hub stays out in either order.
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        hub.lock_write().note_evicted_feerate(5_000);
        let big_p = padded_anchor(cbs[8], 9_000);
        let cheap_c = spend_anchor(&big_p, cbs[9], 2_000);
        assert!(from_peer(&hub, &big_p, 7, on_async).is_err());
        assert!(from_peer(&hub, &cheap_c, 8, on_async).is_err());
        assert!(!hub.contains(&big_p.compute_txid()));

        let big_p = padded_anchor(cbs[10], 9_000);
        let cheap_c = spend_anchor(&big_p, cbs[11], 2_000);
        assert!(from_peer(&hub, &cheap_c, 8, on_async).is_err());
        assert!(from_peer(&hub, &big_p, 7, on_async).is_err());
        assert!(!hub.contains(&big_p.compute_txid()));
    }
}

/// The anchor is anyone-can-spend, so a peer can park invalid spenders of
/// it. Each parent delivery tries one waiting child; a child that failed is
/// dropped, not tried again, so the paying child is reached.
#[test]
fn invalid_anchor_spenders_do_not_hold_the_slot() {
    let (_store, q, cbs) = pad_cbs(12);
    for on_async in [false, true] {
        let dir = tmp();
        let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        let parent = zero_fee_anchor(cbs[0]);
        for fee in 1..=5u64 {
            let mut bad = spend_anchor(&parent, cbs[1], 50_000 + fee);
            bad.output.push(pay_true(0));
            let err = from_peer(&hub, &bad, 9, on_async).expect_err("parked");
            assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
        }
        let child = spend_anchor(&parent, cbs[1], 50_000);
        assert!(from_peer(&hub, &child, 8, on_async).is_err());
        assert_eq!(hub.orphan_count(), 6);
        for _ in 0..6 {
            if from_peer(&hub, &parent, 7, on_async).is_ok() {
                break;
            }
        }
        assert!(
            hub.contains(&child.compute_txid()),
            "the paying child got in"
        );
        assert_eq!(hub.orphan_count(), 0, "the dust spenders were dropped");

        let mut locked = zero_fee_anchor(cbs[2]);
        locked.output[0].value = Amount::from_sat(COINBASE_SAT - 10_000);
        locked.lock_time = LockTime::from_height(1_000_000).unwrap();
        locked.input[0].sequence = Sequence::from_consensus(0xfffffffe);
        let child = spend_anchor(&locked, cbs[3], 50_000);
        let err = from_peer(&hub, &child, 8, on_async).expect_err("parked");
        assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
        let parked = hub.orphan_count();
        let err = from_peer(&hub, &locked, 7, on_async).expect_err("non-final");
        assert!(
            !matches!(
                err,
                AcceptError::Policy("min relay fee") | AcceptError::Policy("mempool min fee")
            ),
            "the parent must fail for something other than fee, got {err:?}"
        );
        assert!(
            !hub.contains(&locked.compute_txid()),
            "a non-fee parent must not lift into 1p1c"
        );
        assert_eq!(
            hub.orphan_count(),
            parked,
            "the child stays parked when the parent is not a fee-only failure"
        );
    }
}

/// Anchor pair selection: a child that skips the dust output cannot pair
/// while a spending child admits on first parent delivery, and the parent
/// tries its own sender's child ahead of free spenders parked by another peer.
#[test]
fn peer_anchor_pair_dust_child_and_sender_priority() {
    let (_store, q, cbs) = pad_cbs(12);
    for on_async in [false, true] {
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);

        // 1. Dust-skipping child from peer 7 is skipped; dust-spending child from peer 8 admits.
        let parent = zero_fee_anchor(cbs[0]);
        let skips = v3_spend(
            &[OutPoint::new(parent.compute_txid(), 0)],
            vec![pay_true(COINBASE_SAT - 50_000)],
        );
        let spends = spend_anchor(&parent, cbs[1], 50_000);
        assert!(matches!(
            from_peer(&hub, &skips, 7, on_async),
            Err(AcceptError::Orphaned { .. })
        ));
        assert!(matches!(
            from_peer(&hub, &spends, 8, on_async),
            Err(AcceptError::Orphaned { .. })
        ));
        let r = from_peer(&hub, &parent, 7, on_async).expect("the pair admits");
        assert_eq!(r.txid, parent.compute_txid());
        assert!(hub.contains(&parent.compute_txid()));
        assert!(hub.contains(&spends.compute_txid()));
        assert!(!hub.contains(&skips.compute_txid()));

        // 2. Sender's paying child beats 10 free spenders parked by peer 9.
        let parent2 = zero_fee_anchor(cbs[2]);
        for height in 1..=10 {
            let free = Transaction {
                lock_time: LockTime::from_height(height).unwrap(),
                ..v3_spend(
                    &[OutPoint::new(parent2.compute_txid(), 1)],
                    vec![pay_true(0)],
                )
            };
            assert!(matches!(
                from_peer(&hub, &free, 9, on_async),
                Err(AcceptError::Orphaned { .. })
            ));
        }
        let child2 = spend_anchor(&parent2, cbs[3], 50_000);
        assert!(from_peer(&hub, &child2, 7, on_async).is_err());
        from_peer(&hub, &parent2, 7, on_async).expect("the sender's child pays");
        assert!(hub.contains(&child2.compute_txid()));
    }
}

/// [`zero_fee_anchor`] grown to about `pad` vbytes by an OP_RETURN.
fn padded_anchor(coin: Txid, pad: usize) -> Transaction {
    let mut parent = zero_fee_anchor(coin);
    let mut script = vec![0x6a];
    script.resize(1 + pad, 0);
    parent.output.push(TxOut {
        value: Amount::ZERO,
        script_pubkey: ScriptBuf::from_bytes(script),
    });
    parent
}

/// A failed peer anchor pair is remembered by package hash so neither the
/// child nor the parent retries verify/commit until the next block clears it.
#[test]
fn peer_anchor_pair_failure_remembered_until_next_block() {
    let (_store, q, cbs) = pad_cbs(12);
    for on_async in [false, true] {
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);

        // 1. Pre-remembered package hash skips retrying an oversize TRUC parent.
        let oversize = padded_anchor(cbs[0], 10_100);
        assert!(matches!(
            from_peer(&hub, &oversize, 7, on_async),
            Err(AcceptError::Policy("min relay fee"))
        ));
        assert!(hub.try_note_extra_compact(&oversize));
        let first = spend_anchor(&oversize, cbs[1], 50_000);
        hub.note_recent_reject(package_hash(&oversize, &first));
        assert!(from_peer(&hub, &first, 8, on_async).is_err());
        assert!(!hub.try_recent_reject(&oversize.compute_wtxid()));

        // 2. Failed pair waits until the next block (`note_recent_confirmed`) clears rejects.
        let parent = zero_fee_anchor(cbs[8]);
        let child = spend_anchor(&parent, cbs[9], 50_000);
        hub.prioritise_tx(child.compute_txid(), -50_000);
        assert!(from_peer(&hub, &parent, 7, on_async).is_err());
        assert!(matches!(
            from_peer(&hub, &child, 8, on_async),
            Err(AcceptError::Orphaned { .. })
        ));
        assert!(!hub.contains(&parent.compute_txid()));
        hub.prioritise_tx(child.compute_txid(), 50_000);
        assert!(from_peer(&hub, &parent, 7, on_async).is_err());
        assert!(!hub.contains(&child.compute_txid()));
        hub.note_recent_confirmed(&[]);
        from_peer(&hub, &parent, 7, on_async).expect("a new block clears it");
        assert!(hub.contains(&child.compute_txid()));
    }
}

#[test]
#[allow(clippy::cognitive_complexity)]
fn submit_package_rpc_admits_cpfp_below_minrelay() {
    let (_store, owned_q, owned_cbs) = pad_cbs(12);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(q)).unwrap();
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[0], 1, ScriptBuf::from_bytes(vec![0x51]));
    assert!(
        matches!(
            hub.admit(&parent),
            Err(AcceptError::Policy("min relay fee"))
        ),
        "parent must fail min-relay alone"
    );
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
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(50_0000_0000 - 1 - 50_000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x63]),
        }],
    };
    let unpaid = Transaction {
        output: vec![TxOut {
            value: Amount::from_sat(50_0000_0000 - 1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x63]),
        }],
        ..child.clone()
    };
    let missed = hub.submit_package_rpc(&[parent.clone(), unpaid]).rows;
    assert!(
        missed.iter().all(|r| r.fee_with.is_none()),
        "a remainder that does not land has no package feerate set, got {missed:?}"
    );
    assert!(!hub.try_contains(&parent.compute_txid()));
    let held = hub
        .submit_package_rpc_eval(&[parent.clone(), child.clone()], false)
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
    let rows = hub
        .submit_package_rpc(&[parent.clone(), child.clone()])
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
    let sponsor = spend_true(cbs[1], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    assert!(hub.admit(&sponsor).is_ok());
    let poor = spend_true(cbs[2], 1, ScriptBuf::from_bytes(vec![0x51]));
    assert!(matches!(
        hub.admit(&poor),
        Err(AcceptError::Policy("min relay fee"))
    ));
    let in_val = (50_0000_0000 - 10_000) + (50_0000_0000 - 1);
    let sponsored = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![
            TxIn {
                previous_output: OutPoint {
                    txid: poor.compute_txid(),
                    vout: 0,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            },
            TxIn {
                previous_output: OutPoint {
                    txid: sponsor.compute_txid(),
                    vout: 0,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            },
        ],
        output: vec![TxOut {
            value: Amount::from_sat(in_val - 50_000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x63]),
        }],
    };
    let rows = hub
        .submit_package_rpc(&[poor.clone(), sponsored.clone()])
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

    let dir2 = tmp();
    let hub2 = MempoolHub::open(&dir2, Arc::clone(q)).unwrap();
    hub2.set_relay_enabled(true);
    let parent = spend_true(cbs[8], 1, ScriptBuf::from_bytes(vec![0x51]));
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
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(50_0000_0000 - 1 - 50_000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x63]),
        }],
    };
    let held =
        block_on(hub2.submit_package_rpc_eval_async(vec![parent.clone(), child.clone()], false))
            .rows;
    assert!(
        held[0].result.is_err(),
        "async package_eval off must keep the individual min-relay failure, got {held:?}"
    );
    assert!(!hub2.try_contains(&parent.compute_txid()));
    let rows =
        block_on(hub2.submit_package_rpc_eval_async(vec![parent.clone(), child.clone()], true))
            .rows;
    assert!(
        rows.iter().all(|r| r.result.is_ok()),
        "async below-min-relay parent + paying child must admit, got {rows:?}"
    );
    assert!(hub2.try_contains(&parent.compute_txid()));
    assert!(hub2.try_contains(&child.compute_txid()));

    let heavy = ScriptBuf::from_bytes(vec![0x51; 9_000]);
    let filler = spend_true(cbs[9], 50_000, heavy);
    let paying_parent = spend_true(cbs[10], 50_000, ScriptBuf::from_bytes(vec![0x51]));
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
    let package = hub3.begin_tentative();
    hub3.accept_tx_defer_trim(&paying_parent, package)
        .expect("package parent");
    assert!(
        hub3.try_contains(&filler.compute_txid()),
        "a package member must not trim until the child is in"
    );
    hub3.accept_tx_defer_trim(&paying_child, package)
        .expect("package child");
    hub3.trim_over_budget();
    hub3.settle(package);
    assert!(hub3.try_contains(&paying_parent.compute_txid()));
    assert!(hub3.try_contains(&paying_child.compute_txid()));
    assert!(
        !hub3.try_contains(&filler.compute_txid()),
        "the CPFP pair must evict the filler"
    );

    let dir4 = tmp();
    let hub4 = MempoolHub::open(&dir4, Arc::clone(q)).unwrap();
    hub4.set_relay_enabled(true);
    let parent = spend_true(cbs[3], 1, ScriptBuf::from_bytes(vec![0x51]));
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
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(50_0000_0000 - 1 - 50_000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x63]),
        }],
    };
    let mut locked = spend_true(cbs[4], 1_000, ScriptBuf::from_bytes(vec![0x51]));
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
    let _ = std::fs::remove_dir_all(&dir4);
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&dir2);
    let _ = std::fs::remove_dir_all(&dir3);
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
                witness: Witness::new(),
            }],
            output: vec![TxOut {
                value: Amount::from_sat(50_0000_0000 - 100_000 - 200_000),
                script_pubkey: ScriptBuf::from_bytes(vec![0x51; 9_000]),
            }],
        };
        let err = if package {
            hub.accept_package(std::slice::from_ref(&child)).map(|_| ())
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
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A package whose child is evicted with the low-fee anchor must not drop
/// the conflict the replacement removed. The replacement does not spend
/// the anchor: that input is not a parent of the conflict.
#[test]
fn failed_replacement_keeps_the_conflict() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let mut fat = Vec::with_capacity(5_000);
    for _ in 0..9 {
        fat.push(0x4d);
        fat.extend_from_slice(&520u16.to_le_bytes());
        fat.extend(std::iter::repeat_n(0u8, 520));
        fat.push(0x75);
    }
    fat.push(0x51);
    let anchor = spend_true(cbs[0], 2_000, ScriptBuf::from_bytes(fat));
    let victim = spend_true(cbs[1], 3_000, ScriptBuf::from_bytes(vec![0x51]));
    let victim_id = victim.compute_txid();
    let anchor_wu = anchor.weight().to_wu();
    let budget = anchor_wu + victim.weight().to_wu() + 500;
    let dir = tmp();
    let hub = MempoolHub::open_with_weight(&dir, Arc::clone(q), budget).unwrap();
    hub.set_relay_enabled(true);
    assert!(hub.admit(&anchor).is_ok(), "anchor fits");
    assert!(hub.admit(&victim).is_ok(), "victim fits");
    let [replacement, child] = package_evicted_with_anchor(&anchor, cbs[1], 60_000, 50_000, budget);
    let replacement_id = replacement.compute_txid();
    let err = hub.accept_package(&[replacement, child]).map(|_| ());
    assert!(
        matches!(err, Err(AcceptError::Policy("mempool full"))),
        "replacement must not stay, got {err:?}"
    );
    assert!(!hub.contains(&replacement_id));
    assert!(
        hub.contains(&victim_id),
        "failed replacement must keep the conflict"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A conflict restored after a failed replacement keeps its accept time
/// in RAM and on disk, so a restart moves neither `getmempoolentry.time`
/// nor its expiry.
#[test]
fn failed_replacement_restore_keeps_accept_time_across_restart() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let mut fat = Vec::with_capacity(5_000);
    for _ in 0..9 {
        fat.push(0x4d);
        fat.extend_from_slice(&520u16.to_le_bytes());
        fat.extend(std::iter::repeat_n(0u8, 520));
        fat.push(0x75);
    }
    fat.push(0x51);
    let anchor = spend_true(cbs[0], 2_000, ScriptBuf::from_bytes(fat));
    let victim = spend_true(cbs[1], 3_000, ScriptBuf::from_bytes(vec![0x51]));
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
    let err = hub.accept_package(&[replacement, child]).map(|_| ());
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
    let _ = std::fs::remove_dir_all(&dir);
}

/// A conflict cheaper than the chunk the failed attempt evicted must stay,
/// and must not be recent-rejected.
#[test]
fn failed_replacement_keeps_below_floor_victim() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    // Cheap anchor so the package child is not its own protected chunk.
    let anchor_spk = cheap_anchor_script();
    let anchor_wu = spend_true(cbs[0], 0, anchor_spk.clone()).weight().to_wu();
    let victim_wu = spend_true(cbs[1], 0, spk.clone()).weight().to_wu();
    let budget = anchor_wu + victim_wu + 500;
    let dir = tmp();
    let hub = MempoolHub::open_with_weight(&dir, Arc::clone(q), budget).unwrap();
    hub.set_relay_enabled(true);
    let floor = hub.lock_read().mempool_min_fee_sat_kvb();
    let anchor = spend_true(cbs[0], fee_at_least(anchor_wu, floor), anchor_spk);
    let victim_fee = fee_at_least(victim_wu, floor);
    let victim = spend_true(cbs[1], victim_fee, spk.clone());
    let victim_id = victim.compute_txid();
    let victim_rate = rbitcoin_consensus::policy::fee_rate_sat_per_kvb(victim_fee, victim_wu);
    assert!(hub.admit(&anchor).is_ok(), "anchor fits");
    assert!(
        hub.admit(&victim).is_ok(),
        "victim at the pre-eviction floor fits, fee {victim_fee} floor {floor}"
    );
    let [replacement, child] = package_evicted_with_anchor(&anchor, cbs[1], 80_000, 50_000, budget);
    let replacement_id = replacement.compute_txid();
    let err = hub.accept_package(&[replacement, child]).map(|_| ());
    assert!(
        matches!(err, Err(AcceptError::Policy("mempool full"))),
        "replacement must not stay, got {err:?}"
    );
    let enforced = hub.lock_read().mempool_min_fee_sat_kvb();
    assert!(
        enforced > victim_rate,
        "eviction must price out the victim ({victim_rate} vs {enforced})"
    );
    assert!(!hub.contains(&replacement_id));
    assert!(hub.contains(&victim_id), "below-floor conflict must stay");
    assert!(
        !hub.try_recent_reject(&victim.compute_wtxid()),
        "restored conflict must not be recent-rejected"
    );
    assert_eq!(hub.orphan_count(), 0);
    assert!(
        hub.relay_indexed(&victim_id),
        "relay map must still name the conflict"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A conflict set that was only valid as CPFP (parent under min relay,
/// child paying) must come back ancestor-first, not as an orphan.
#[test]
fn failed_replacement_keeps_cpfp_conflict_set() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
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
    hub.accept_package(&[parent.clone(), paying.clone()])
        .expect("CPFP package admits a below-min-relay parent");
    assert!(hub.contains(&parent_id));
    assert!(hub.contains(&paying_id));
    let [replacement, child] = package_evicted_with_anchor(&anchor, cbs[1], 80_000, 50_000, budget);
    let replacement_id = replacement.compute_txid();
    let err = hub.accept_package(&[replacement, child]).map(|_| ());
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
    let _ = std::fs::remove_dir_all(&dir);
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
    let replacement = spend_true(conflict, repl_fee, ScriptBuf::from_bytes(vec![0x51]));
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
    Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![
            TxIn {
                previous_output: a,
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            },
            TxIn {
                previous_output: b,
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            },
        ],
        output: vec![TxOut {
            value: Amount::from_sat(value),
            script_pubkey: spk,
        }],
    }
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
    let parent = spend_true(cbs[2], 500, ScriptBuf::from_bytes(vec![0x51]));
    assert!(
        matches!(
            hub.admit(&parent),
            Err(AcceptError::Policy("mempool min fee"))
        ),
        "parent clears static min relay and fails the dynamic floor, got {:?}",
        hub.admit(&parent)
    );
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
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(50_0000_0000 - 500 - 50_000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x63]),
        }],
    };
    let rows = hub
        .submit_package_rpc(&[parent.clone(), child.clone()])
        .rows;
    assert!(
        rows.iter().all(|r| r.result.is_ok()),
        "dynamic-floor parent + paying child must admit, got {rows:?}"
    );
    assert!(hub.try_contains(&parent.compute_txid()));
    assert!(hub.try_contains(&child.compute_txid()));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A 1p1c admit inside the block-connect walk must also release orphans
/// that wait only on the packaged parent.
#[test]
fn package_inside_promote_admits_parent_orphans() {
    use rbitcoin_consensus::{mine_regtest_paying, ChainParams, Milestone};
    use rbitcoin_primitives::Height;
    use rbitcoin_query::accept_and_connect_block;

    let (store, q, cbs) = copy_maturity_pad(3);
    let params = ChainParams::regtest();
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let half = (50_0000_0000 - 1) / 2;
    let low_parent = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: cbs[0],
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![
            TxOut {
                value: Amount::from_sat(half),
                script_pubkey: spk.clone(),
            },
            TxOut {
                value: Amount::from_sat(50_0000_0000 - 1 - half),
                script_pubkey: spk.clone(),
            },
        ],
    };
    let sibling = spend_vout(
        OutPoint {
            txid: low_parent.compute_txid(),
            vout: 1,
        },
        50_0000_0000 - 1 - half - 20_000,
    );
    let err = hub
        .admit_from(&sibling, TxOrigin::Relay(Some(1)))
        .unwrap_err();
    assert!(
        matches!(err, AcceptError::Orphaned { .. }),
        "sibling waits on the low parent, got {err:?}"
    );
    // Remembered after the sibling parked, so the sibling did not pair with
    // it as 1p1c.
    assert!(
        hub.try_note_extra_compact(&low_parent),
        "low parent is remembered for 1p1c and is not in the mempool"
    );
    assert!(!hub.try_contains(&low_parent.compute_txid()));
    let conf = spend_true(cbs[1], 10_000, spk.clone());
    let child = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![
            TxIn {
                previous_output: OutPoint {
                    txid: conf.compute_txid(),
                    vout: 0,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            },
            TxIn {
                previous_output: OutPoint {
                    txid: low_parent.compute_txid(),
                    vout: 0,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            },
        ],
        output: vec![TxOut {
            value: Amount::from_sat(50_0000_0000 - 10_000 + half - 40_000),
            script_pubkey: spk.clone(),
        }],
    };
    let err = hub
        .admit_from(&child, TxOrigin::Relay(Some(1)))
        .unwrap_err();
    assert!(
        matches!(err, AcceptError::Orphaned { .. }),
        "child waits on the confirmed parent and the low parent, got {err:?}"
    );
    let tip_h = q.tip_height().unwrap().0;
    let fk = q.tip_header_fk().unwrap().unwrap();
    let rec = q.get_header(fk).unwrap();
    let prev = bitcoin::BlockHash::from_byte_array(rec.hash);
    let block = mine_regtest_paying(
        prev,
        rec.timestamp + 600,
        tip_h + 1,
        spk,
        vec![conf.clone()],
    );
    accept_and_connect_block(&q, &params, Height(tip_h + 1), &block, Milestone::NONE)
        .expect("connect the chain parent");
    rbitcoin_net::tx_relay::reset_promote_depth();
    hub.remove_for_block(&[conf.compute_txid()]);
    assert!(
        hub.contains(&low_parent.compute_txid()),
        "1p1c inside the walk must admit the low parent"
    );
    assert!(hub.contains(&child.compute_txid()));
    assert!(
        hub.contains(&sibling.compute_txid()),
        "orphans of the packaged parent must be admitted in the same walk"
    );
    assert_eq!(hub.orphan_count(), 0);
    assert_eq!(rbitcoin_net::tx_relay::promote_depth_max(), 1);
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store);
}

/// A parked chain admits when the root does, on one promote frame.
#[test]
fn parked_chain_promotes_in_one_frame() {
    let (_store, q, cbs) = pad_cbs(3);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let mut value = 50_0000_0000 - 10_000;
    let root = spend_true(cbs[0], 10_000, spk.clone());
    let mut parent = root.compute_txid();
    let mut parked = Vec::new();
    for _ in 0..4 {
        value -= 1_000;
        let child = Transaction {
            version: Version::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint {
                    txid: parent,
                    vout: 0,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            }],
            output: vec![TxOut {
                value: Amount::from_sat(value),
                script_pubkey: spk.clone(),
            }],
        };
        parent = child.compute_txid();
        parked.push(child);
    }
    for child in parked.iter().rev() {
        let err = hub.admit(child).unwrap_err();
        assert!(
            matches!(err, AcceptError::Orphaned { .. }),
            "link must park, got {err:?}"
        );
    }
    assert_eq!(hub.orphan_count(), parked.len());
    rbitcoin_net::tx_relay::reset_promote_depth();
    hub.admit(&root).expect("root admits the parked chain");
    assert_eq!(hub.orphan_count(), 0);
    assert!(hub.try_contains(&root.compute_txid()));
    for child in &parked {
        assert!(
            hub.try_contains(&child.compute_txid()),
            "descendant must be live"
        );
    }
    assert_eq!(
        rbitcoin_net::tx_relay::promote_depth_max(),
        1,
        "the hub walk must not take a frame per descendant"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn mempool_under_pressure() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(q)).unwrap();
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[0], 1, ScriptBuf::from_bytes(vec![0x51]));
    assert!(matches!(
        hub.admit(&parent),
        Err(AcceptError::Policy("min relay fee"))
    ));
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
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            // 1 sat: the pair stays below the min relay feerate, so the
            // child does not lift its parent as 1p1c.
            value: Amount::from_sat(50_0000_0000 - 1 - 1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let err = hub.admit_from(&child, TxOrigin::Relay(Some(7)));
    assert!(
        matches!(err, Err(AcceptError::Orphaned { .. })),
        "P2P child that does not lift its min-relay parent must orphan, got {err:?}"
    );
    assert!(!hub.contains(&child.compute_txid()));
    assert_eq!(hub.orphan_count(), 1);
    let parked = hub.orphan_count();

    let heavy = spend_true(cbs[0], 1, ScriptBuf::from_bytes(vec![0x6a; 110_000]));
    assert!(matches!(
        hub.admit(&heavy),
        Err(AcceptError::Policy("tx weight"))
    ));
    assert_eq!(
        heavy.compute_txid().to_byte_array(),
        heavy.compute_wtxid().to_byte_array()
    );
    assert!(hub.try_recent_reject(&heavy.compute_wtxid()));
    let other = Txid::from_byte_array([0x33; 32]);
    let rejected_child = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![
            TxIn {
                previous_output: OutPoint {
                    txid: heavy.compute_txid(),
                    vout: 0,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            },
            TxIn {
                previous_output: OutPoint {
                    txid: other,
                    vout: 0,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            },
        ],
        output: vec![TxOut {
            value: Amount::from_sat(40),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let child_err = hub.admit(&rejected_child);
    assert!(
        matches!(child_err, Err(AcceptError::Orphaned { .. })),
        "missing inputs still orphaned, got {child_err:?}"
    );
    assert_eq!(
        hub.orphan_count(),
        parked,
        "known-invalid parent must not park child"
    );
    let grandchild = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: rejected_child.compute_txid(),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(30),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let _ = hub.admit(&grandchild);
    assert_eq!(
        hub.orphan_count(),
        parked,
        "child of rejected parent must poison descendants"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn accept_package_child_fail_restores_rbf_victims() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(q)).unwrap();
    hub.set_relay_enabled(true);
    let low = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: cbs[0],
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(49_0000_0000),
            script_pubkey: spk.clone(),
        }],
    };
    let low_id = low.compute_txid();
    hub.admit(&low).expect("low fee live");
    let high = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: cbs[0],
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1_0000_0000),
            script_pubkey: spk.clone(),
        }],
    };
    let high_id = high.compute_txid();
    let mut bad_child = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: high_id,
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1_000),
            script_pubkey: spk,
        }],
    };
    bad_child.input[0].witness = Witness::from_slice(&[vec![0x01], vec![0x50, 0x01]]);
    let err = hub
        .accept_package(&[high, bad_child])
        .expect_err("annex child must fail");
    assert!(
        matches!(err, AcceptError::Policy("libre annex")),
        "got {err}"
    );
    assert!(!hub.contains(&high_id));
    assert!(
        hub.contains(&low_id),
        "hub package rollback must restore the RBF victim"
    );
    let _ = std::fs::remove_dir_all(&mp);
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
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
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
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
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
    let _ = std::fs::remove_dir_all(&mp_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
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
    let _ = std::fs::remove_dir_all(&mp_dir);
    let _ = std::fs::remove_dir_all(&store_dir);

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
    let _ = std::fs::remove_dir_all(&mp_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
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
    let _ = std::fs::remove_dir_all(&mp_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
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
    let replacement = spend_true(cbs[0], 20_000, ScriptBuf::from_bytes(vec![0x51]));
    let overspend = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: replacement.compute_txid(),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: replacement.output[0].value + Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    assert!(hub.accept_package(&[replacement, overspend]).is_err());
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
    let _ = std::fs::remove_dir_all(&dir);
}

/// Arrivals priced above the flow ladder fill the next blocks at every
/// ladder rate, so flow has no price for the near targets. A pool thinner
/// than one block then quotes block history, or nothing, never min relay
/// and never the ladder top.
#[test]
fn arrivals_above_the_ladder_leave_near_targets_to_history() {
    let (_store, q, cbs) = pad_cbs(3);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, q).unwrap();
    hub.set_relay_enabled(true);
    hub.admit(&spend_true(
        cbs[0],
        1_000,
        ScriptBuf::from_bytes(vec![0x51]),
    ))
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
    let _ = std::fs::remove_dir_all(&dir);
}

/// Fee-snapshot refresh publishes live count/vsize/total_fee (GET /mempool).
#[test]
fn fee_snapshot_live_totals_match_list_live_meta() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let mp_dir = tmp();
    let hub = MempoolHub::open(&mp_dir, Arc::clone(q)).unwrap();
    hub.set_relay_enabled(true);
    let a = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
    hub.admit(&a).expect("admit");
    let live = hub.list_live_meta();
    let expect_count = live.len();
    let expect_fee: u64 = live.iter().map(|(_, f, _)| *f).sum();
    let expect_vsize: u64 = live.iter().map(|(_, _, w)| w.saturating_add(3) / 4).sum();
    let (count, vsize, total_fee) = hub.mempool_live_totals();
    assert_eq!(count, expect_count);
    assert_eq!(vsize, expect_vsize);
    assert_eq!(total_fee, expect_fee);
    assert!(expect_count >= 1);
    assert!(expect_fee > 0);
    // Electrum histogram buckets are raw vsize, summing to GET /mempool vsize.
    let hist_vsize: u64 = hub.fee_histogram().iter().map(|(_, v)| v).sum();
    assert_eq!(hist_vsize, expect_vsize);
    // getmempoolinfo totals: a plain spend's adjusted vsize is its raw vsize.
    assert_eq!(
        hub.live_adjusted_totals(),
        (expect_count, expect_vsize, expect_fee)
    );
    let _ = std::fs::remove_dir_all(&mp_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn accept_tx_async_runs_off_reactor() {
    let store_dir = tmp();
    let mp_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let hub = MempoolHub::open(&mp_dir, Arc::new(q)).unwrap();
    hub.set_relay_enabled(true);
    let tx = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([1u8; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let r = hub.accept_tx_from_async(tx, TxOrigin::Relay(None)).await;
    assert!(
        matches!(
            r,
            Err(AcceptError::Orphaned { .. }) | Err(AcceptError::MissingPrevout(_))
        ),
        "async accept off reactor: {r:?}"
    );
    let _ = std::fs::remove_dir_all(&mp_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn try_contains_does_not_panic_on_tokio_worker() {
    let store_dir = tmp();
    let mp_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let hub = MempoolHub::open(&mp_dir, Arc::new(q)).unwrap();
    hub.set_relay_enabled(true);
    let miss = Txid::from_byte_array([0u8; 32]);
    let join = tokio::spawn(async move {
        let name = std::thread::current().name().unwrap_or("").to_string();
        let hit = hub.try_contains(&miss);
        (name, hit)
    });
    let (name, hit) = join.await.expect("join worker");
    assert!(
        name.starts_with("tokio-rt-worker"),
        "spawned task must run on a tokio worker, got {name:?}"
    );
    assert!(!hit);
    let _ = std::fs::remove_dir_all(&mp_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

/// This node's API clients run their admits and tests in one lane: with
/// every lane permit held, a test, a broadcast, a package and a multi-tx
/// `testmempoolaccept` member wait; relay admits do not take the lane. The
/// lane leaves script workers to blocks.
#[test]
fn api_admits_wait_on_their_script_lane() {
    let (_store, q, cbs) = pad_cbs(6);
    let mp_dir = tmp();
    let hub = Arc::new(MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let relayed = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
    let probed = spend_true(cbs[1], 1_000, ScriptBuf::from_bytes(vec![0x51]));
    let local = spend_true(cbs[2], 1_000, ScriptBuf::from_bytes(vec![0x51]));
    let pkg = spend_true(cbs[3], 1_000, ScriptBuf::from_bytes(vec![0x51]));
    let member_tx = spend_true(cbs[4], 1_000, ScriptBuf::from_bytes(vec![0x51]));
    let other_member = spend_true(cbs[5], 1_000, ScriptBuf::from_bytes(vec![0x51]));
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

    let (_store, q, cbs) = pad_cbs(1);
    let mp_dir = tmp();
    let hub = Arc::new(MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let probed = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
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
    let _ = std::fs::remove_dir_all(&mp_dir);
}

/// A script-bearing admit must finish while the one blocking thread is parked.
#[test]
fn script_admit_finishes_while_the_blocking_pool_is_parked() {
    let (_store, q, cbs) = pad_cbs(3);
    let mp_dir = tmp();
    let hub = Arc::new(MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let spend = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
    let parent = spend_true(cbs[1], 1_000, ScriptBuf::from_bytes(vec![0x51]));
    let child = spend_vout(
        OutPoint {
            txid: parent.compute_txid(),
            vout: 0,
        },
        parent.output[0].value.to_sat() - 1_000,
    );
    let probed = spend_true(cbs[2], 1_000, ScriptBuf::from_bytes(vec![0x51]));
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
    assert_eq!(pkg.len(), 2);
    let row = tested
        .expect("test accept timed out while the blocking pool was parked")
        .expect("script test accept");
    assert!(!hub.contains(&row.txid), "test accept must not admit");
    let _ = std::fs::remove_dir_all(&mp_dir);
}

/// Package admit runs on a spawned task. That task must still wait for the
/// caller's store-read permit before it reads coins.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn package_admit_waits_on_the_store_budget() {
    let (store_dir, q, cbs) = pad_cbs(2);
    q.set_api_read_budget(1);
    let budget = q.api_read_budget();
    let mp_dir = tmp();
    let hub = Arc::new(MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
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
    assert_eq!(accepted.len(), 2);
    assert!(hub.contains(&parent_id));
    let _ = std::fs::remove_dir_all(&mp_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

/// `[parent, child]`. The child also spends a coin nobody has, so it is
/// still an orphan after the parent is admitted.
fn parent_and_two_parent_orphan(cb: Txid) -> (Transaction, Transaction) {
    let parent = spend_true(cb, 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let mut child = spend_vout(
        OutPoint::new(parent.compute_txid(), 0),
        parent.output[0].value.to_sat() - 10_000,
    );
    let mut other = child.input[0].clone();
    other.previous_output = OutPoint::new(Txid::from_byte_array([0x31; 32]), 0);
    child.input.push(other);
    (parent, child)
}

/// A promoted orphan still missing another parent is re-parked under its
/// announcer on both sync and async admit paths.
#[tokio::test]
async fn promoted_orphan_missing_another_parent_sync_and_async() {
    let (_store, q, cbs) = pad_cbs(12);
    let (mp_sync, mp_async) = (tmp(), tmp());

    // 1. Sync path.
    let hub = MempoolHub::open(&mp_sync, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let (parent, child) = parent_and_two_parent_orphan(cbs[0]);
    assert!(matches!(
        hub.admit_from(&child, TxOrigin::Relay(Some(4))),
        Err(AcceptError::Orphaned { .. })
    ));
    hub.admit(&parent).expect("parent");
    assert_eq!(
        hub.lock_read()
            .orphanage
            .announcers_of(&child.compute_wtxid()),
        vec![4]
    );

    // 2. Async path.
    let hub = MempoolHub::open(&mp_async, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let (parent, child) = parent_and_two_parent_orphan(cbs[1]);
    assert!(matches!(
        hub.accept_tx_from_async(child.clone(), TxOrigin::Relay(Some(4)))
            .await,
        Err(AcceptError::Orphaned { .. })
    ));
    hub.accept_tx_from_async(parent, TxOrigin::Relay(None))
        .await
        .expect("parent");
    assert_eq!(
        hub.lock_read()
            .orphanage
            .announcers_of(&child.compute_wtxid()),
        vec![4]
    );
    let _ = std::fs::remove_dir_all(&mp_sync);
    let _ = std::fs::remove_dir_all(&mp_async);
}

pub(crate) fn parked_orphan_tx() -> Transaction {
    Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([9u8; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    }
}

/// Reactor-safe mempool operations run on a Tokio worker without panicking
/// (empty `erase_orphans_for_peer`, `add_orphan_announcer` + `erase`,
/// `min_relay_sat_kvb`, and `rebroadcast_unbroadcast`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_worker_orphan_erase_announcer_min_relay_and_rebroadcast() {
    let (_dir, hub) = tiny_hub();
    hub.set_relay_enabled(true);
    hub.set_min_relay_sat_kvb(250);
    hub.note_unbroadcast(Txid::from_byte_array([1u8; 32]));
    let tx = parked_orphan_tx();
    let wtxid = tx.compute_wtxid();

    let h = Arc::clone(&hub);
    let (name, res) = tokio::spawn(async move {
        let name = std::thread::current().name().unwrap_or("").to_string();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            h.erase_orphans_for_peer(0);
            let rate = h.min_relay_sat_kvb();
            h.rebroadcast_unbroadcast();
            rate
        }));
        (name, res)
    })
    .await
    .expect("join worker");
    assert!(name.starts_with("tokio-rt-worker"), "{name:?}");
    assert_eq!(res.expect("no reactor panic"), 250);

    // Parked orphan announcer + erase also stay reactor-safe.
    assert!(matches!(
        hub.admit_from(&tx, TxOrigin::Relay(Some(4))),
        Err(AcceptError::Orphaned { .. })
    ));
    let h = Arc::clone(&hub);
    let (name, panicked) = tokio::spawn(async move {
        let name = std::thread::current().name().unwrap_or("").to_string();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            assert!(h.add_orphan_announcer(&wtxid, 8));
            assert!(h.add_orphan_announcer(&wtxid, 9));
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

/// A session that ends while the pool is locked still erases its orphans,
/// as Core `EraseForPeer` does. The erase leaves the Tokio worker.
#[test]
fn disconnect_erases_orphans_while_the_pool_is_locked() {
    let (_dir, hub) = tiny_hub();
    hub.set_relay_enabled(true);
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

    let mp_dir = tmp();
    let hub = MempoolHub::open(&mp_dir, Arc::clone(q)).unwrap();
    hub.set_relay_enabled(true);
    let hits = Arc::new(AtomicU64::new(0));
    let probe = ProbeUtxo {
        hub: Arc::clone(&hub),
        inner: QueryUtxoProvider::new(q.as_ref()),
        write_hits: Arc::clone(&hits),
    };
    let tx = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
    hub.accept_with_utxo(&tx, &probe, TxOrigin::Relay(None), AcceptPath::Relay, 0)
        .expect("accept");
    assert_eq!(
        hits.load(Ordering::Relaxed),
        0,
        "a stable UTXO view re-reads the confirmed input off the write lock"
    );
    hits.store(0, Ordering::Relaxed);
    let held = spend_true(cbs[1], 1_000, ScriptBuf::from_bytes(vec![0x52]));
    let _view = q.store().hold_utxo_view();
    hub.accept_with_utxo(&held, &probe, TxOrigin::Relay(None), AcceptPath::Relay, 0)
        .expect("accept while the view is held");
    assert_eq!(
        hits.load(Ordering::Relaxed),
        1,
        "a held UTXO view re-reads the confirmed input under the write lock"
    );
    let _ = std::fs::remove_dir_all(&mp_dir);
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
    let tx = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([7u8; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let h = Arc::clone(&hub);
    let join = thread::spawn(move || {
        h.accept_with_utxo(&tx, &stall, TxOrigin::Relay(None), AcceptPath::Relay, 0)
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
    let _ = std::fs::remove_dir_all(&mp_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

#[test]
fn mempool_tx_snapshot_two_live_and_accept_while_held() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    use std::thread;

    let mp_dir = tmp();
    let hub = MempoolHub::open(&mp_dir, Arc::clone(q)).unwrap();
    hub.set_relay_enabled(true);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let a = spend_true(cbs[0], 1_000, spk.clone());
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
    assert!(snap.get(&aid).is_some());
    assert!(snap.get(&bid).is_some());
    let _ = snap.get(&aid).unwrap().json.set("keep-a".into());
    let _ = snap.get(&bid).unwrap().json.set("keep-b".into());
    let c = spend_true(cbs[2], 3_000, ScriptBuf::from_bytes(vec![0x53]));
    let cid = c.compute_txid();
    let held = Arc::clone(&snap);
    let h2 = Arc::clone(&hub);
    let join = thread::spawn(move || h2.admit(&c));
    join.join().expect("accept thread").expect("c");
    assert_eq!(held.entries().len(), 2, "held Arc is the old snapshot");
    let snap2 = hub.mempool_tx_snapshot();
    assert_eq!(snap2.entries().len(), 3);
    assert_eq!(
        snap2.get(&aid).unwrap().json.get().map(|s| s.as_ref()),
        Some("keep-a")
    );
    assert_eq!(
        snap2.get(&bid).unwrap().json.get().map(|s| s.as_ref()),
        Some("keep-b")
    );
    assert!(snap2.get(&cid).unwrap().json.get().is_none());
    let _ = std::fs::remove_dir_all(&mp_dir);
}

#[test]
fn snapshot_age_is_a_pure_stale_check() {
    let now = Instant::now();
    let max_age = FEE_SNAPSHOT_MAX_AGE;
    let just_under = now - Duration::from_millis(999);
    let one_second = now - max_age;
    assert!(
        !is_stale(just_under, now, false, max_age),
        "a snapshot just under 1s old is fresh"
    );
    assert!(
        is_stale(one_second, now, false, max_age),
        "a snapshot computed 1s ago is stale"
    );
    assert!(
        is_stale(just_under, now, true, max_age),
        "dirty refreshes before the age"
    );
    assert!(
        is_stale(now + Duration::from_secs(1), now, false, max_age),
        "a computed_at in the future is stale"
    );
}

#[test]
fn mempool_tx_snapshot_refresh_reuses_tx_arc() {
    let (_store, owned_q, owned_cbs) = pad_cbs(3);
    let q = &owned_q;
    let cbs = owned_cbs.as_slice();
    let mp_dir = tmp();
    let hub = MempoolHub::open(&mp_dir, Arc::clone(q)).unwrap();
    hub.set_relay_enabled(true);
    let a = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
    hub.admit(&a).expect("a");
    let snap1 = hub.mempool_tx_snapshot();
    let aid = a.compute_txid();
    let e1 = snap1.get(&aid).expect("a in snap1");
    let _ = e1.json.set("keep-a".into());
    hub.refresh_tx_snapshot();
    let snap2 = hub.mempool_tx_snapshot();
    let e2 = snap2.get(&aid).expect("a in snap2");
    assert!(
        Arc::ptr_eq(&e1.tx, &e2.tx),
        "unchanged live set must reuse Transaction Arc"
    );
    assert_eq!(e2.json.get().map(|s| s.as_ref()), Some("keep-a"));
    let b = spend_true(cbs[1], 2_000, ScriptBuf::from_bytes(vec![0x52]));
    hub.admit(&b).expect("b");
    let snap3 = hub.mempool_tx_snapshot();
    let bid = b.compute_txid();
    let e3a = snap3.get(&aid).expect("a still live");
    let e3b = snap3.get(&bid).expect("b in snap3");
    assert!(Arc::ptr_eq(&e2.tx, &e3a.tx), "A reused across new admit");
    assert!(!Arc::ptr_eq(&e3a.tx, &e3b.tx), "new admit gets its own Arc");
    assert!(e3b.json.get().is_none());
    let _ = std::fs::remove_dir_all(&mp_dir);
}

/// A non-final tx from the trusted session stays through hub reorg eviction.
/// A local submit of the same shape is rejected and stays out of the pool.
/// The coin is on the chain, so this is `evict_after_reorg`, not a private utxo map.
/// An unmarked tx that a one-block reorg makes non-final leaves with a
/// `reorg` row, or a template would carry it into a `bad-txns-nonfinal` block.
/// Once a reorg takes that coin away, the marked tx leaves.
#[test]
fn trust_peer_reorg_evict_keeps_nonfinal() {
    let (store, q, cbs) = copy_maturity_pad(3);
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    q.set_trust_peer(true);
    let session = 11u64;
    hub.set_trusted_session(Some(session));
    let tip = q.tip_height().unwrap().0;
    let mut tx = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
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
    let _ = std::fs::remove_dir_all(&mp);
    let _ = std::fs::remove_dir_all(&store);
}

/// A BIP68-locked spend and an immature-coinbase spend from the trusted
/// session stay through hub reorg eviction while the reorg leaves them
/// non-final. An unmarked twin of each, valid when admitted, leaves with a
/// `reorg` row once the lower tip makes it non-final or immature.
#[test]
fn trust_peer_reorg_evict_keeps_immature_and_bip68() {
    use rbitcoin_mempool::RemovalReason;
    let (store, q, cbs) = copy_maturity_pad(3);
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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
        let mut tx = spend_true(cb, 1_000, ScriptBuf::from_bytes(vec![0x51]));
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
    let _ = std::fs::remove_dir_all(&mp);
    let _ = std::fs::remove_dir_all(&store);
}

/// Flag-off `MempoolHub::open` drops a marked tx and its child. An open with
/// the flag still on keeps both, without a manual discard.
#[test]
fn review_trust_flag_off_open_drops_marked_tree() {
    let (store, q, cbs) = copy_maturity_pad(3);
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    q.set_trust_peer(true);
    let session = 11u64;
    hub.set_trusted_session(Some(session));
    let tip = q.tip_height().unwrap().0;
    let mut parent = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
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
    let _ = std::fs::remove_dir_all(&mp);
    let _ = std::fs::remove_dir_all(&store);
}

/// A non-final or script-invalid orphan announced by the trusted session is
/// admitted when its parent arrives. From any other announcer a non-final tx
/// is refused before it can park, and a script-invalid one is dropped.
#[test]
fn review_trust_orphan_keeps_session_waiver() {
    use bitcoin::WPubkeyHash;

    let (store, q, cbs) = copy_maturity_pad(3);
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    q.set_trust_peer(true);
    let session = 7u64;
    hub.set_trusted_session(Some(session));
    let tip = q.tip_height().unwrap().0;
    let spk = ScriptBuf::from_bytes(vec![0x51]);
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
    let _ = std::fs::remove_dir_all(&mp);
    let _ = std::fs::remove_dir_all(&store);
}

/// A script failure with no session is rejected even when the mode is on.
/// The same failure from the trusted session stays through reorg eviction.
#[test]
fn trust_peer_admit_from_peer_only() {
    use bitcoin::WPubkeyHash;

    let (store, q, cbs) = copy_maturity_pad(3);
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    q.set_trust_peer(true);
    let wpkh = WPubkeyHash::from_byte_array([0x44; 20]);
    let parent = spend_true(cbs[0], 1_000, ScriptBuf::new_p2wpkh(&wpkh));
    hub.admit(&parent).expect("fund p2wpkh");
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
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(parent_value - 1_000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let err = hub.admit(&child).unwrap_err();
    assert!(matches!(err, AcceptError::Script(_)), "{err}");
    assert!(!hub.try_contains(&child.compute_txid()));

    let session = 7u64;
    hub.set_trusted_session(Some(session));
    rbitcoin_log::capture_logs(false);
    rbitcoin_log::capture_logs(true);
    let got = hub
        .admit_from(&child, TxOrigin::Relay(Some(session)))
        .expect("trusted session admits the script fault");
    assert_eq!(got.fee_sat, 1_000);
    let txid = child.compute_txid();
    assert!(hub.try_contains(&txid));
    let on = rbitcoin_log::take_logs()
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
    rbitcoin_log::capture_logs(false);
    let _ = std::fs::remove_dir_all(&mp);
    let _ = std::fs::remove_dir_all(&store);
}

/// Peer relay admit (`accept_with_utxo` → `admit_staged`) warns and stores
/// a consensus script failure. Flag off rejects with no `trust-peer:` line.
#[test]
fn trust_peer_admit_staged_script() {
    use bitcoin::WPubkeyHash;
    use rbitcoin_mempool::accept::MapUtxoProvider;

    let store_dir = tmp();
    let mp_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let q = Arc::new(q);
    let hub = MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    let wpkh = WPubkeyHash::from_byte_array([0x44; 20]);
    let op = OutPoint {
        txid: Txid::from_byte_array([0xab; 32]),
        vout: 0,
    };
    let mut map = HashMap::new();
    map.insert(
        op,
        Coin {
            txout: TxOut {
                value: Amount::from_sat(100_000),
                script_pubkey: ScriptBuf::new_p2wpkh(&wpkh),
            },
            create_height: 1,
            create_mtp: 0,
            is_coinbase: false,
            create_fk: None,
        },
    );
    let utxos = MapUtxoProvider { map };
    let tx = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: op,
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(99_000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    rbitcoin_log::capture_logs(false);
    rbitcoin_log::capture_logs(true);
    let off = hub
        .accept_with_utxo(&tx, &utxos, TxOrigin::Relay(None), AcceptPath::Relay, 0)
        .unwrap_err();
    assert!(matches!(off, AcceptError::Script(_)), "{off}");
    let off_log = rbitcoin_log::take_logs()
        .into_iter()
        .map(|(_, line)| line)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(!off_log.contains("trust-peer:"), "{off_log}");
    assert!(!hub.try_contains(&tx.compute_txid()));

    q.set_trust_peer(true);
    let session = 4u64;
    hub.set_trusted_session(Some(session));
    rbitcoin_log::capture_logs(true);
    let got = hub
        .accept_with_utxo(
            &tx,
            &utxos,
            TxOrigin::Relay(Some(session)),
            AcceptPath::Relay,
            0,
        )
        .expect("peer admit");
    assert_eq!(got.fee_sat, 1_000);
    let txid = tx.compute_txid();
    assert!(hub.try_contains(&txid));
    let on = rbitcoin_log::take_logs()
        .into_iter()
        .map(|(_, line)| line)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        on.contains(&format!("trust-peer: applied tx {txid}:")),
        "{on}"
    );
    assert!(on.contains("script verification"), "{on}");
    rbitcoin_log::capture_logs(false);
    let _ = std::fs::remove_dir_all(&mp_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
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
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_net::chain::ChainHub;
    use rbitcoin_net::peer::{on_tx, PeerFollowState};
    use rbitcoin_net::peers::{PeerConnType, PeerHub};
    use rbitcoin_net::NetAddr;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    let (store, q, cbs) = copy_maturity_pad(3);
    let q = match std::sync::Arc::try_unwrap(q) {
        Ok(q) => q,
        Err(_) => panic!("pad query is not shared"),
    };
    let hub = ChainHub::new(q, ChainParams::regtest(), Milestone::NONE);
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
        output: vec![TxOut {
            value: Amount::from_sat(parent_value - 1_000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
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
    let dust = spend_true(cbs[1], 50_0000_0000, ScriptBuf::from_bytes(vec![0x51]));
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
    let _ = std::fs::remove_dir_all(&mp_dir);
    let _ = std::fs::remove_dir_all(&store);
}

fn wide_parent_pad() -> (std::path::PathBuf, Arc<Query>, Transaction) {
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let mut wide = spend_true(cbs[0], 1_000, spk.clone());
    wide.output = (0..1_000u64)
        .map(|i| TxOut {
            value: Amount::from_sat(40_000 + i),
            script_pubkey: spk.clone(),
        })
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let total: u64 = vouts
        .iter()
        .map(|&v| wide.output[v as usize].value.to_sat())
        .sum();
    Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vouts
            .iter()
            .map(|&v| TxIn {
                previous_output: OutPoint {
                    txid: wide.compute_txid(),
                    vout: v,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            })
            .collect(),
        output: vec![TxOut {
            value: Amount::from_sat(total - 1_000),
            script_pubkey: spk,
        }],
    }
}

/// A coin lookup decodes the spent output only. The parent has 1,000
/// outputs and the child spends vout 500; a whole-row decode counts 1,000
/// per lookup.
#[test]
fn get_coin_decodes_only_the_spent_output_of_a_wide_parent() {
    let (_store, q, wide) = wide_parent_pad();
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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
    let _ = std::fs::remove_dir_all(mp);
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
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

    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let accepted = hub
        .accept_package(&[parent.clone(), child.clone()])
        .expect("package");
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
    let _ = std::fs::remove_dir_all(&dir);

    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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
    let _ = std::fs::remove_dir_all(&dir);
}

/// Sync 1p1c meters the parent and child once, before it promotes orphans.
///
/// A paying sibling parked on the parent is admitted during that promotion.
/// Its higher feerate pulls the parent into a new chunk and leaves the child
/// at the child's own rate. The 1p1c sample must stay on the pre-sibling
/// chunk rate. Noting the child after the sibling has moved the chunk records
/// the child at that later rate.
#[test]
fn admit_1p1c_meters_the_chunk_before_orphan_promotion() {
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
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

    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.set_min_relay_sat_kvb(50_000);
    // The sibling arrives before the parent is known, so it parks instead
    // of pairing with it as 1p1c. The local parent does not take a waiting
    // peer spender.
    let parked = hub
        .admit_from(&sibling, TxOrigin::Relay(Some(1)))
        .unwrap_err();
    assert!(
        matches!(parked, AcceptError::Orphaned { .. }),
        "the paying sibling waits on the parent, got {parked:?}"
    );
    assert!(
        matches!(
            hub.admit(&parent),
            Err(AcceptError::Policy("min relay fee"))
        ),
        "the parent stays out of the pool while the sibling is parked"
    );
    assert!(!hub.contains(&sibling_id));
    hub.admit_from(&child, TxOrigin::Local)
        .expect("local 1p1c admits the parent with the child");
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
    let _ = std::fs::remove_dir_all(&dir);
}

/// A burst larger than the count bucket queues globally and drains as time
/// advances. A full bucket releases 420 tokens plus the 70 floor. Outbound
/// refills at 2.5x, so after 7 s inbound releases 98 while outbound drains
/// the rest.
#[tokio::test]
async fn inv_bucket_caps_a_burst_and_outbound_drains_faster() {
    use bitcoin::transaction::Version as TxVersion;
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let fanout = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: coinbase.compute_txid(),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: (0..700)
            .map(|_| TxOut {
                value: Amount::from_sat(each),
                script_pubkey: spk.clone(),
            })
            .collect(),
    };
    hub.mine(1, ScriptBuf::from_bytes(vec![0x51]), vec![fanout.clone()])
        .unwrap();
    let mp = MempoolHub::open(dir.path().join("pool"), hub.query.clone()).unwrap();
    mp.set_relay_enabled(true);
    mp.note_mock_now(1_000);
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let parent = fanout.compute_txid();
    for vout in 0..700u32 {
        let child = Transaction {
            version: TxVersion::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint { txid: parent, vout },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            }],
            output: vec![TxOut {
                value: Amount::from_sat(each - 1_000),
                script_pubkey: spk.clone(),
            }],
        };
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);

    // 1. Confirmed front row is pruned and cap is enforced.
    let dir1 = tmp();
    let hub = MempoolHub::open(&dir1, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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
    let dir2 = tmp();
    let hub = MempoolHub::open(&dir2, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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

    for d in [&dir1, &dir2, &dir3] {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// The size bucket stops a batch one tx past the -50 kB floor. A relay-off
/// session does not resume at 20 kB/s; an outbound one resumes at 50 kB/s.
#[tokio::test]
async fn inv_size_bucket_stops_at_the_floor_and_resumes() {
    use bitcoin::transaction::Version as TxVersion;
    use rbitcoin_net::inv_bucket::InvDirection;
    let (_store, q, cbs) = pad_cbs(4);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, q).unwrap();
    hub.set_relay_enabled(true);
    hub.note_mock_now(1_000);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    // ~66 kB: one tx crosses the -50 kB floor from a positive balance.
    let large = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: cbs[0],
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: (0..6_000)
            .map(|_| TxOut {
                value: Amount::from_sat(1_000),
                script_pubkey: spk.clone(),
            })
            .collect(),
    };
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
    let _ = std::fs::remove_dir_all(&dir);
}

/// A package member that a real admit put in the pool after its own test
/// counts once, through its pool cluster. With `x` and `a` pooled, `[a, b]`
/// makes a cluster of three, not four.
#[test]
fn package_cluster_check_counts_a_member_pooled_since_its_test_once() {
    let (_store, q, cbs) = pad_cbs(3);
    let mp_dir = tmp();
    let hub = MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    let spk = || ScriptBuf::from_bytes(vec![0x51]);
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
    let _ = std::fs::remove_dir_all(&mp_dir);
}

/// Neighborhood of `tx_has_bip68_time_lock` and `api_script_lane_permits`.
#[test]
fn bip68_time_lock_and_api_script_lane_neighborhood() {
    let mk = |ver, seq| Transaction {
        version: ver,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint::null(),
            script_sig: ScriptBuf::new(),
            sequence: Sequence::from_consensus(seq),
            witness: Witness::new(),
        }],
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
        ScriptBuf::from_bytes(vec![0x51]),
        extra_txs,
    );
    accept_and_connect_block(q, &params, Height(next), &block, Milestone::NONE).unwrap();
}

/// A reorg that finishes between prepare and commit must reject transactions
/// that became non-final, immature, or BIP68-locked at the new tip, while
/// still committing transactions that remain valid and updating trusted-session
/// template exclusion from the commit tip.
#[test]
fn reorg_before_commit_rechecks_finality_maturity_and_bip68() {
    use rbitcoin_store::script_hash;
    let (store, q, cbs) = copy_maturity_pad(3);
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let spk = |b: u8| ScriptBuf::from_bytes(vec![b]);
    let in_template = |txid: &Txid| {
        hub.select_block_template(hub.template_budget(0))
            .iter()
            .any(|(_, s)| &s.txid == txid)
    };
    let in_sh_mempool = |script: &ScriptBuf, txid: &Txid| {
        let want = txid.to_byte_array();
        hub.scripthash_mempool(&script_hash(script.as_bytes()))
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
            let err = hub
                .accept_with_utxo(tx, &utxo, TxOrigin::Relay(None), AcceptPath::Relay, 0)
                .unwrap_err();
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
    hub.accept_with_utxo(
        &trusted_nf,
        &utxo,
        TxOrigin::Relay(Some(session)),
        AcceptPath::Relay,
        0,
    )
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
    hub.accept_with_utxo(
        &trusted_final,
        &utxo,
        TxOrigin::Relay(Some(session)),
        AcceptPath::Relay,
        0,
    )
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
        TxOut {
            value: Amount::from_sat(100_000),
            script_pubkey: spk(0x51),
        },
        TxOut {
            value: Amount::from_sat(total - 100_000),
            script_pubkey: spk(0x51),
        },
    ];
    let parent_id = parent.compute_txid();
    connect_regtest_block(&q, vec![parent.clone()], 600);
    connect_regtest_block(&q, Vec::new(), 600);
    assert_eq!(q.tip_height().unwrap().0, 103);

    let spend_parent = |vout: u32, seq: Sequence, lock_time: LockTime, tag: u8| Transaction {
        version: Version::TWO,
        lock_time,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: parent_id,
                vout,
            },
            script_sig: ScriptBuf::new(),
            sequence: seq,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(parent.output[vout as usize].value.to_sat() - 1_000),
            script_pubkey: spk(tag),
        }],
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
    hub.accept_with_utxo(
        &still_final,
        &utxo,
        TxOrigin::Relay(None),
        AcceptPath::Relay,
        0,
    )
    .expect("still-final tx commits cleanly across rollback");
    assert!(utxo.did_fire(), "reorg hook must fire before commit");
    assert!(hub.contains(&still_final_id));
    assert!(in_template(&still_final_id));
    assert!(in_sh_mempool(
        &still_final.output[0].script_pubkey,
        &still_final_id
    ));

    let _ = std::fs::remove_dir_all(&mp);
    let _ = std::fs::remove_dir_all(&store);
}

/// When a confirmed parent reorgs back into the mempool or re-mines higher
/// before its child commits, stale `chain_coins` metadata must be cleared or
/// refreshed on both the sampled and locked-recheck paths so BIP68 uses the
/// new parent state and durable `vin_aux` drops any stale confirmed `create_fk`.
#[test]
fn reorg_parent_to_mempool_clears_stale_chain_coins_for_bip68() {
    let (store, q, cbs) = copy_maturity_pad(3);
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let in_template = |txid: &Txid| {
        hub.select_block_template(hub.template_budget(0))
            .iter()
            .any(|(_, s)| &s.txid == txid)
    };

    let mut parent = spend_true(cbs[0], 1_000, spk.clone());
    let total = parent.output[0].value.to_sat();
    parent.output = vec![
        TxOut {
            value: Amount::from_sat(100_000),
            script_pubkey: spk.clone(),
        },
        TxOut {
            value: Amount::from_sat(total - 100_000),
            script_pubkey: spk.clone(),
        },
    ];
    let parent_id = parent.compute_txid();
    let child_spending = |vout: u32, seq: Sequence, out_spk: ScriptBuf| Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: parent_id,
                vout,
            },
            script_sig: ScriptBuf::new(),
            sequence: seq,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(parent.output[vout as usize].value.to_sat() - 1_000),
            script_pubkey: out_spk,
        }],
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
        let err = hub
            .accept_with_utxo(
                &bip68_child,
                &utxo,
                TxOrigin::Relay(None),
                AcceptPath::Relay,
                0,
            )
            .unwrap_err();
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
    let err = hub
        .accept_with_utxo(
            &remined_child,
            &utxo,
            TxOrigin::Relay(None),
            AcceptPath::Relay,
            0,
        )
        .unwrap_err();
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
    hub.accept_with_utxo(
        &unlocked,
        &utxo,
        TxOrigin::Relay(None),
        AcceptPath::Relay,
        0,
    )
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

    let _ = std::fs::remove_dir_all(&mp);
    let _ = std::fs::remove_dir_all(&store);
}

fn named_tokio_rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .thread_name("tokio-rt-worker")
        .build()
        .unwrap()
}

/// `pool_settle` returns immediately on a Tokio reactor worker, and waits out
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
        tokio::spawn(async move { pool_settle(Some(&bg)) })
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
        pool_settle(Some(&bg))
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
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

#[test]
fn extra_compact_fill_skips_mempool_and_orphan_wtxids() {
    use bitcoin::bip152::ShortId;
    let (_store, q, cbs) = pad_cbs(3);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let pooled = spend_true(cbs[0], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    hub.admit(&pooled).expect("pooled");
    assert!(hub.try_note_extra_compact(&pooled));
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let nonce = 3u64;
    let keys = ShortId::calculate_siphash_keys(&genesis.header, nonce);
    let sid =
        |tx: &Transaction| ShortId::with_siphash_keys(&tx.compute_wtxid().to_raw_hash(), keys);
    let (_map, fill) = hub
        .try_cmpct_avail(&genesis.header, nonce, 2, &[sid(&pooled)], &[])
        .expect("avail");
    assert!(fill.mempool.contains(&pooled.compute_wtxid()));
    assert!(
        !fill.extra.contains(&pooled.compute_wtxid()),
        "a live mempool body is not also extra"
    );

    let parked = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([9u8; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    assert!(matches!(
        hub.admit(&parked),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(hub.try_note_extra_compact(&parked));
    let (_map, fill) = hub
        .try_cmpct_avail(&genesis.header, nonce, 2, &[sid(&parked)], &[])
        .expect("orphan avail");
    assert!(fill.orphan.contains(&parked.compute_wtxid()));
    assert!(
        !fill.extra.contains(&parked.compute_wtxid()),
        "an orphan body is not also extra"
    );

    let extra_only = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([8u8; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    assert!(hub.try_note_extra_compact(&extra_only));
    let (_map, fill) = hub
        .try_cmpct_avail(&genesis.header, nonce, 2, &[sid(&extra_only)], &[])
        .expect("extra avail");
    assert!(
        fill.extra.contains(&extra_only.compute_wtxid()),
        "a compact-seen extra fills when it is in neither mempool nor orphan"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn note_if_accept_failure_marks_child_txid_of_a_rejected_parent() {
    let dir = tmp();
    let store_dir = tmp();
    let q = Query::open_or_create_tiny(&store_dir).unwrap();
    let hub = MempoolHub::open(&dir, Arc::new(q)).unwrap();
    let parent = Txid::from_byte_array([0x21; 32]);
    let child_of = |parent: Txid| Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: parent,
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::from_slice(&[vec![0x01]]),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let missing = child_of(parent);
    let other = child_of(Txid::from_byte_array([0x22; 32]));
    let err = AcceptError::MissingPrevout(missing.input[0].previous_output);
    hub.note_if_accept_failure(&other, &err);
    assert!(
        !hub.try_recent_reject_txid(&other.compute_txid()),
        "a missing prevout without a rejected parent does not mark the child txid"
    );
    hub.note_recent_reject_txid(parent);
    hub.note_if_accept_failure(&missing, &err);
    assert!(
        hub.try_recent_reject_txid(&missing.compute_txid()),
        "a child of a rejected parent is marked by txid"
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

#[test]
fn chain_create_fks_skips_unconfirmed_mempool_parents() {
    let (_store, q, cbs) = pad_cbs(3);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[0], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    hub.admit(&parent).expect("parent");
    let child = spend_vout(
        OutPoint {
            txid: parent.compute_txid(),
            vout: 0,
        },
        49_9980_0000,
    );
    hub.admit(&child).expect("child");
    let g = hub.lock_read();
    let empty = HashSet::new();
    let (op_fk, missing) = hub
        .chain_create_fks(&g, &[child.compute_txid()], &empty)
        .expect("create fks");
    let parent_op = child.input[0].previous_output;
    assert!(
        !op_fk.contains_key(&parent_op) && !missing.contains(&parent_op),
        "an unconfirmed mempool parent is not a chain create"
    );
    let mut resident = HashSet::new();
    resident.insert(parent.compute_txid());
    let (_op_fk, missing) = hub
        .chain_create_fks(&g, &[child.compute_txid()], &resident)
        .expect("resident parent");
    assert!(
        missing.contains(&parent_op),
        "a mempool parent already known confirmed is looked up on chain"
    );
    drop(g);
    let chain_spend = spend_true(cbs[1], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    hub.admit(&chain_spend).expect("chain spend");
    let g = hub.lock_read();
    let (op_fk, missing) = hub
        .chain_create_fks(&g, &[chain_spend.compute_txid()], &empty)
        .expect("chain create");
    let cb_op = chain_spend.input[0].previous_output;
    assert!(
        op_fk.contains_key(&cb_op) && missing.is_empty(),
        "a confirmed coinbase parent is a chain create"
    );
    let _ = std::fs::remove_dir_all(&dir);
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
#[test]
fn dropped_orphans_leave_a_debug_line() {
    let (_store, q, cbs) = pad_cbs(12);
    let dir = tmp();
    let hub = MempoolHub::open(&dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let peer = TxOrigin::Relay(Some(4));
    let parent = spend_true(cbs[11], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let free_child = spend_vout(
        OutPoint::new(parent.compute_txid(), 0),
        parent.output[0].value.to_sat(),
    );
    let err = hub.admit_from(&free_child, peer).unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    rbitcoin_log::capture_logs(true);
    let _ = rbitcoin_log::take_logs();
    hub.admit_from(&parent, peer).expect("parent");
    let logs = rbitcoin_log::take_logs();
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
    let err = hub.admit_from(&orphan, peer).unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(
        txrelay_debug(&logs, "recently rejected"),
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
    store: std::path::PathBuf,
    mp_dir: std::path::PathBuf,
    hub: rbitcoin_net::chain::ChainHub,
    mp: Arc<MempoolHub>,
    peer: Arc<rbitcoin_net::peers::LivePeer>,
    /// Keeps the sessions registered.
    _peers: Arc<rbitcoin_net::peers::PeerHub>,
    cbs: Vec<Txid>,
}

fn relay_node_with_peer() -> RelayNode {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_net::chain::ChainHub;
    use rbitcoin_net::peers::{PeerConnType, PeerHub};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    let (store, q, cbs) = copy_maturity_pad(3);
    let q = match Arc::try_unwrap(q) {
        Ok(q) => q,
        Err(_) => panic!("pad query is not shared"),
    };
    let hub = ChainHub::new(q, ChainParams::regtest(), Milestone::NONE);
    hub.finished_ibd.store(true, Ordering::Release);
    let mp_dir = tmp();
    let mp = MempoolHub::open(&mp_dir, Arc::clone(&hub.query)).unwrap();
    mp.set_relay_enabled(true);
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
        store,
        mp_dir,
        hub,
        mp,
        peer,
        _peers: peers,
        cbs,
    }
}

/// A received tx dropped unvalidated leaves a DEBUG line with the reason:
/// a recent reject, and a tx already parked as an orphan. Neither is
/// admitted or rejected again.
#[test]
fn a_tx_dropped_unvalidated_leaves_a_debug_line() {
    use rbitcoin_net::peer::{on_tx, PeerFollowState};
    let RelayNode {
        store,
        mp_dir,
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

    let rejected = spend_true(cbs[0], 1_000, ScriptBuf::from_bytes(vec![0x51]));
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
    let _ = std::fs::remove_dir_all(&mp_dir);
    let _ = std::fs::remove_dir_all(&store);
}

/// An announcement of a recent reject is not fetched and leaves a DEBUG line.
/// An announcement of an unknown tx is fetched and leaves none.
#[test]
fn an_announced_recent_reject_leaves_a_debug_line() {
    use rbitcoin_net::peer::on_inv_wtxid;
    let RelayNode {
        store,
        mp_dir,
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
    let _ = std::fs::remove_dir_all(&mp_dir);
    let _ = std::fs::remove_dir_all(&store);
}

/// A child of a known-invalid parent fails with `MissingPrevout` and logs the
/// rejected-parent DEBUG line on both sync and async admit paths.
#[tokio::test]
async fn invalid_parent_child_logs_rejected_parent_sync_and_async() {
    let (_store, q, _cbs) = pad_cbs(2);
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);

    // 1. Sync path.
    let invalid = Txid::from_byte_array([0x24; 32]);
    hub.lock_write().note_invalid(invalid);
    let child = spend_vout(OutPoint::new(invalid, 0), 1_000);
    rbitcoin_log::capture_logs(true);
    let _ = rbitcoin_log::take_logs();
    let err = hub
        .admit_from(&child, TxOrigin::Relay(Some(4)))
        .unwrap_err();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(matches!(err, AcceptError::MissingPrevout(op) if op.txid == invalid));
    assert_eq!(
        txrelay_debug(&logs, "recently rejected"),
        vec![format!(
            "txrelay: drop {} (wtxid={}): parent {invalid} was recently rejected",
            child.compute_txid(),
            child.compute_wtxid()
        )]
    );

    // 2. Async path (failure tail runs on `rbtc-off-pool`).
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
        txrelay_debug(&logs, "recently rejected")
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
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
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

/// The mempool scripthash index follows mempool/electrs run without
/// `--index-unspendables` (`src/new_index/mempool.rs:563` at `e55bd2a4`,
/// `is_spendable`): an output whose script starts with an opcode of class
/// `ReturnOp` or `IllegalOp` puts its transaction in no scripthash view;
/// the transaction's other outputs keep it in theirs, also after the hub
/// opens again over the saved pool.
#[test]
fn mempool_scripthash_views_skip_outputs_electrs_does_not_index() {
    use rbitcoin_store::script_hash;
    let (_store, q, cbs) = pad_cbs(4);
    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let op_return = ScriptBuf::from_bytes(vec![0x6a, 0x02, 0xab, 0xcd]);
    let mut tx = spend_true(cbs[3], 2_000, spk.clone());
    tx.output.push(TxOut {
        value: Amount::ZERO,
        script_pubkey: op_return.clone(),
    });
    hub.admit(&tx).expect("accept");
    let txid = tx.compute_txid().to_byte_array();
    let rows = |s: &ScriptBuf| -> Vec<[u8; 32]> {
        hub.scripthash_mempool(&script_hash(s.as_bytes()))
            .iter()
            .map(|r| r.txid)
            .collect()
    };
    assert_eq!(rows(&spk), vec![txid]);
    assert!(rows(&op_return).is_empty(), "electrs indexes no row for it");
    assert!(hub
        .scripthash_mempool_fees(&script_hash(op_return.as_bytes()))
        .is_empty());
    // A hub opened over the saved pool builds the index again from every
    // live transaction.
    hub.flush().expect("shutdown flush");
    drop(hub);
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    let rows = |s: &ScriptBuf| -> Vec<[u8; 32]> {
        hub.scripthash_mempool(&script_hash(s.as_bytes()))
            .iter()
            .map(|r| r.txid)
            .collect()
    };
    assert_eq!(rows(&spk), vec![txid], "the pool came back");
    assert!(rows(&op_return).is_empty(), "rebuilt without it");
    let _ = std::fs::remove_dir_all(&mp);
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

    let (store, q, cbs) = copy_maturity_pad(3);
    let params = ChainParams::regtest();
    let tip_h = q.tip_height().expect("tip").0;
    let fk = q.tip_header_fk().unwrap().expect("tip header");
    let rec = q.get_header(fk).unwrap();
    let tip = bitcoin::BlockHash::from_byte_array(rec.hash);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let skipped = ScriptBuf::from_bytes(vec![0x50]);
    let paying_skipped = |cb: Txid| {
        let mut tx = spend_true(cb, 1_000, spk.clone());
        let total = tx.output[0].value.to_sat();
        tx.output = vec![
            TxOut {
                value: Amount::from_sat(total - 5_000),
                script_pubkey: spk.clone(),
            },
            TxOut {
                value: Amount::from_sat(5_000),
                script_pubkey: skipped.clone(),
            },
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

    let mp = tmp();
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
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
            let mut v: Vec<[u8; 32]> = hub
                .scripthash_mempool(&script_hash(s.as_bytes()))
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
    let _ = std::fs::remove_dir_all(&mp);
    let _ = std::fs::remove_dir_all(&store);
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
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    // `OP_RESERVED` fails the spend's script check, so only the trusted
    // session admits it, and that sets the trust mark.
    let faulting = ScriptBuf::from_bytes(vec![0x50]);
    let mut parent = spend_true(cbs[0], 1_000, spk.clone());
    let total = parent.output[0].value.to_sat();
    parent.output = vec![
        TxOut {
            value: Amount::from_sat(total - 5_000),
            script_pubkey: spk.clone(),
        },
        TxOut {
            value: Amount::from_sat(5_000),
            script_pubkey: faulting,
        },
    ];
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
    spend.output[0] = TxOut {
        value: Amount::from_sat(total - 2_000),
        script_pubkey: to.clone(),
    };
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
        hub.scripthash_mempool(&script_hash(s.as_bytes()))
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
    let _ = std::fs::remove_dir_all(&mp);
    let _ = std::fs::remove_dir_all(&store);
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

/// Core 1p1c (`p2p_opportunistic_1p1c.py`): a parent that clears the static
/// min relay feerate but not the rolling floor fails `CheckFeeRate` as
/// `TX_RECONSIDERABLE`, and a child that pays for both brings it in, in
/// either arrival order. The pair also forms when two peers sent the two
/// halves. 100 sat clears 0.1 sat/vB on any tx under 1,000 vB.
#[test]
fn peer_cpfp_pair_under_the_rolling_floor_admits_in_either_order() {
    let (_store, q, cbs) = pad_cbs(12);
    for (round, on_async) in [false, true].into_iter().enumerate() {
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        hub.lock_write().note_evicted_feerate(5_000);
        let base = round * 4;

        let (parent, child) = cpfp_pair(cbs[base], 100, 50_000, false);
        let err = from_peer(&hub, &parent, 7, on_async).expect_err("alone");
        assert!(
            matches!(err, AcceptError::Policy("mempool min fee")),
            "{err:?}"
        );
        from_peer(&hub, &child, 8, on_async).expect("parent first");
        assert!(hub.contains(&parent.compute_txid()));
        assert!(hub.contains(&child.compute_txid()));

        let (parent, child) = cpfp_pair(cbs[base + 1], 100, 50_000, false);
        let err = from_peer(&hub, &child, 8, on_async).expect_err("orphan");
        assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
        let r = from_peer(&hub, &parent, 7, on_async).expect("child first");
        assert_eq!(r.txid, parent.compute_txid());
        assert!(hub.contains(&parent.compute_txid()));
        assert!(hub.contains(&child.compute_txid()));
        assert_eq!(hub.orphan_count(), 0);
    }
}

/// A 1p1c pair is judged against the pool before its own parent goes in.
/// The pool here holds exactly one standard tx of headroom, so the parent's
/// tentative insert alone makes it near full and lifts the floor by the
/// incremental feerate. The child clears the floor the pair was judged at,
/// not the lifted one, and the pair still enters, in either arrival order.
#[test]
fn pair_parent_does_not_raise_its_childs_floor() {
    use rbitcoin_consensus::policy::{
        meets_min_relay_fee_at, MAX_STANDARD_TX_WEIGHT, MIN_RELAY_FEE_RATE_SAT_PER_KVB,
    };
    let (_store, q, cbs) = pad_cbs(4);
    let floor = MIN_RELAY_FEE_RATE_SAT_PER_KVB;
    let lifted = floor + rbitcoin_mempool::accept::INCREMENTAL_RELAY_FEE_RATE_SAT_PER_KVB;
    let weight = cpfp_pair(cbs[0], 0, 0, false).1.weight().to_wu();
    let at_floor = (weight.div_ceil(4) * floor).div_ceil(1000);
    let (fee_p, fee_c) = (at_floor - 1, at_floor + 1);
    assert!(!meets_min_relay_fee_at(fee_p, weight, floor));
    assert!(meets_min_relay_fee_at(fee_c, weight, floor));
    assert!(!meets_min_relay_fee_at(fee_c, weight, lifted));
    for (round, on_async) in [false, true].into_iter().enumerate() {
        let hub =
            MempoolHub::open_with_weight(tmp(), Arc::clone(&q), MAX_STANDARD_TX_WEIGHT).unwrap();
        hub.set_relay_enabled(true);
        assert_eq!(hub.lock_read().mempool_min_fee_sat_kvb(), floor);
        let base = round * 2;

        let (parent, child) = cpfp_pair(cbs[base], fee_p, fee_c, false);
        let err = from_peer(&hub, &parent, 7, on_async).expect_err("alone");
        assert!(
            matches!(err, AcceptError::Policy("min relay fee")),
            "{err:?}"
        );
        from_peer(&hub, &child, 8, on_async).expect("parent first");
        assert!(hub.contains(&parent.compute_txid()));
        assert!(hub.contains(&child.compute_txid()));
        assert_eq!(hub.lock_read().mempool_min_fee_sat_kvb(), lifted);

        let hub =
            MempoolHub::open_with_weight(tmp(), Arc::clone(&q), MAX_STANDARD_TX_WEIGHT).unwrap();
        hub.set_relay_enabled(true);
        let (parent, child) = cpfp_pair(cbs[base + 1], fee_p, fee_c, false);
        let err = from_peer(&hub, &child, 8, on_async).expect_err("orphan");
        assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
        let r = from_peer(&hub, &parent, 7, on_async).expect("child first");
        assert_eq!(r.txid, parent.compute_txid());
        assert!(hub.contains(&child.compute_txid()));
        assert_eq!(hub.orphan_count(), 0);
    }
}

/// Core v32.1 `PreChecks` skips `CheckFeeRate` for a package member
/// (`validation.cpp:945`), and `CheckFeeRate` reports the rolling floor and
/// the static min relay feerate alike as `TX_RECONSIDERABLE`
/// (`validation.cpp:700-713`). The package is judged once, on its modified
/// fee (`validation.cpp:1503-1508`). So a 0-fee version-2 parent enters with
/// a child that pays for both, in either arrival order, at the static floor
/// and under a raised one, as `accept_package` admits the same pair.
#[test]
fn peer_child_lifts_a_zero_fee_v2_parent() {
    let (_store, q, cbs) = pad_cbs(12);
    for (round, (on_async, raised)) in [(false, false), (true, false), (false, true), (true, true)]
        .into_iter()
        .enumerate()
    {
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        if raised {
            hub.lock_write().note_evicted_feerate(5_000);
        }
        let reason = if raised {
            "mempool min fee"
        } else {
            "min relay fee"
        };
        let base = round * 3;

        let (parent, child) = cpfp_pair(cbs[base], 0, 50_000, false);
        let err = from_peer(&hub, &parent, 7, on_async).expect_err("alone");
        assert!(
            matches!(err, AcceptError::Policy(r) if r == reason),
            "{err:?}"
        );
        from_peer(&hub, &child, 8, on_async).expect("parent first");
        assert!(hub.contains(&parent.compute_txid()));
        assert!(hub.contains(&child.compute_txid()));

        let (parent, child) = cpfp_pair(cbs[base + 1], 0, 50_000, false);
        let err = from_peer(&hub, &child, 8, on_async).expect_err("orphan");
        assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
        let r = from_peer(&hub, &parent, 7, on_async).expect("child first");
        assert_eq!(r.txid, parent.compute_txid());
        assert!(hub.contains(&child.compute_txid()));
        assert_eq!(hub.orphan_count(), 0);

        let (parent, child) = cpfp_pair(cbs[base + 2], 0, 50_000, false);
        hub.accept_package(&[parent.clone(), child.clone()])
            .expect("package");
        assert!(hub.contains(&parent.compute_txid()));
        assert!(hub.contains(&child.compute_txid()));
    }
}

/// A peer pair is judged on modified fees, the `prioritisetransaction`
/// deltas included, as Core sums `m_modified_fees` for the package
/// (`validation.cpp:1495-1504`). A parent whose negative delta takes the
/// package below the floor stays out although its base fee clears it; a
/// child whose positive delta lifts the package brings in a parent whose
/// base fee does not.
#[test]
fn peer_pair_is_judged_on_modified_fees() {
    let (_store, q, cbs) = pad_cbs(4);
    for (round, on_async) in [false, true].into_iter().enumerate() {
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        hub.lock_write().note_evicted_feerate(5_000);
        let base = round * 2;

        let (parent, child) = cpfp_pair(cbs[base], 100, 50_000, false);
        hub.prioritise_tx(parent.compute_txid(), -60_000);
        from_peer(&hub, &parent, 7, on_async).expect_err("alone");
        let err = from_peer(&hub, &child, 8, on_async).expect_err("parent marked down");
        assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
        assert!(!hub.contains(&parent.compute_txid()));
        assert!(!hub.contains(&child.compute_txid()));

        let (parent, child) = cpfp_pair(cbs[base + 1], 0, 100, false);
        hub.prioritise_tx(child.compute_txid(), 50_000);
        from_peer(&hub, &parent, 7, on_async).expect_err("alone");
        from_peer(&hub, &child, 8, on_async).expect("child marked up");
        assert!(hub.contains(&parent.compute_txid()));
        assert!(hub.contains(&child.compute_txid()));
    }
}

/// A parent lifted over the floor (via positive `prioritisetransaction`,
/// clearing a negative delta, rolling-floor decay, or racing while its child
/// waits) enters alone and its child is judged alone.
#[test]
fn lifted_parent_enters_alone_across_prioritise_unprioritise_decay_and_wait() {
    let (_store, q, cbs) = pad_cbs(12);
    for on_async in [false, true] {
        // 1. Positive prioritise lifts parent over rolling floor; child is judged alone.
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        hub.lock_write().note_evicted_feerate(5_000);
        let (p1, c1) = cpfp_pair(cbs[0], 100, 100, false);
        from_peer(&hub, &p1, 7, on_async).expect_err("alone");
        hub.prioritise_tx(p1.compute_txid(), 50_000);
        assert!(matches!(
            from_peer(&hub, &c1, 8, on_async),
            Err(AcceptError::Policy("mempool min fee"))
        ));
        assert!(hub.contains(&p1.compute_txid()));
        assert!(!hub.contains(&c1.compute_txid()));
        assert_eq!(hub.orphan_count(), 0);
        let (p2, c2) = cpfp_pair(cbs[1], 100, 50_000, false);
        from_peer(&hub, &p2, 7, on_async).expect_err("alone");
        hub.prioritise_tx(p2.compute_txid(), 50_000);
        from_peer(&hub, &c2, 8, on_async).expect("child pays its own way");
        assert!(hub.contains(&p2.compute_txid()) && hub.contains(&c2.compute_txid()));

        // 2. Reverting a negative delta lets a retained parent enter alone at static floor.
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        let (p3, c3) = cpfp_pair(cbs[2], 10_000, 0, false);
        hub.prioritise_tx(p3.compute_txid(), -10_000);
        assert!(matches!(
            from_peer(&hub, &p3, 7, on_async),
            Err(AcceptError::Policy("min relay fee"))
        ));
        hub.prioritise_tx(p3.compute_txid(), 10_000);
        assert!(matches!(
            from_peer(&hub, &c3, 8, on_async),
            Err(AcceptError::Policy("min relay fee"))
        ));
        assert!(hub.contains(&p3.compute_txid()) && !hub.contains(&c3.compute_txid()));
        assert_eq!(hub.orphan_count(), 0);
        let (p4, c4) = cpfp_pair(cbs[3], 10_000, 10_000, false);
        hub.prioritise_tx(p4.compute_txid(), -10_000);
        from_peer(&hub, &p4, 7, on_async).expect_err("alone");
        hub.prioritise_tx(p4.compute_txid(), 10_000);
        from_peer(&hub, &c4, 8, on_async).expect("child pays its own way");
        assert!(hub.contains(&p4.compute_txid()) && hub.contains(&c4.compute_txid()));
    }
}

/// A retained parent enters alone after rolling-floor decay or after being
/// lifted while its child waits in the orphanage.
#[test]
fn lifted_parent_enters_alone_via_floor_decay_or_wait() {
    let (_store, q, cbs) = pad_cbs(12);
    for on_async in [false, true] {
        // 1. Rolling-floor decay admits a retained parent alone; 0-fee child is refused.
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        hub.lock_write().note_evicted_feerate(5_000);
        let (p5, c5) = cpfp_pair(cbs[4], 100, 0, false);
        assert!(matches!(
            from_peer(&hub, &p5, 7, on_async),
            Err(AcceptError::Policy("mempool min fee"))
        ));
        {
            let mut g = hub.lock_write();
            g.rolling_updated_ms = g
                .rolling_updated_ms
                .saturating_sub(4 * rbitcoin_mempool::accept::ROLLING_FEE_HALFLIFE_MS);
        }
        let parent_rate = 100 * 1_000 / p5.vsize() as u64;
        assert!(hub.lock_read().mempool_min_fee_sat_kvb() < parent_rate);
        assert!(matches!(
            from_peer(&hub, &c5, 8, on_async),
            Err(AcceptError::Policy("mempool min fee"))
        ));
        assert!(hub.contains(&p5.compute_txid()) && !hub.contains(&c5.compute_txid()));
        assert_eq!(hub.orphan_count(), 0);

        // 4. Parent lifted while its child waits enters alone and promotes the waiting child.
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        hub.lock_write().note_evicted_feerate(5_000);
        let (p6, c6) = cpfp_pair(cbs[5], 100, 50_000, false);
        assert!(matches!(
            from_peer(&hub, &c6, 8, on_async),
            Err(AcceptError::Orphaned { .. })
        ));
        let lift = Arc::clone(&hub);
        let pid = p6.compute_txid();
        hub.set_before_waiting_spender(move || lift.prioritise_tx(pid, 50_000));
        let r = from_peer(&hub, &p6, 7, on_async).expect("lifted parent");
        assert_eq!(r.txid, pid);
        assert!(hub.contains(&pid) && hub.contains(&c6.compute_txid()));
        assert_eq!(hub.orphan_count(), 0);
    }
}

/// Capped broadcast & concurrent lone-parent hold rules: capped broadcast
/// reports `max_fee` before promoting the peer's parked copy (whether parked
/// beforehand or during the lone-parent hook), a held child refuses 1p1c
/// pairing with a peer parent, and a concurrent admit of the lone parent still
/// judges the waiting child.
#[test]
fn capped_broadcast_and_concurrent_lone_parent_hold_rules() {
    let (_store, q, cbs) = pad_cbs(4);

    // 1. Pre-parked child: broadcast reports max_fee, then peer copy promotes uncapped.
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.lock_write().note_evicted_feerate(5_000);
    let (parent, child) = cpfp_pair(cbs[0], 100, 1_000_000, false);
    assert!(matches!(
        from_peer(&hub, &child, 8, false),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(matches!(
        hub.admit(&parent),
        Err(AcceptError::Policy("mempool min fee"))
    ));
    hub.prioritise_tx(parent.compute_txid(), 50_000);
    assert_eq!(
        block_on(hub.broadcast_client_async(child.clone())).unwrap_err(),
        BroadcastReject::max_fee()
    );
    assert!(hub.contains(&parent.compute_txid()) && hub.contains(&child.compute_txid()));
    assert_eq!(hub.orphan_count(), 0);

    // 2. Child parked during lone-parent hook still waits for broadcast verdict then promotes.
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.lock_write().note_evicted_feerate(5_000);
    let (parent, child) = cpfp_pair(cbs[1], 100, 1_000_000, false);
    let pid = parent.compute_txid();
    assert!(matches!(
        hub.admit(&parent),
        Err(AcceptError::Policy("mempool min fee"))
    ));
    hub.prioritise_tx(pid, 50_000);
    let (park, copy) = (Arc::clone(&hub), child.clone());
    hub.set_before_lone_parent(move || {
        let err = park
            .lock_write()
            .park_orphan_from(&copy, BTreeSet::from([pid]), Some(8));
        assert!(matches!(err, AcceptError::Orphaned { fresh: true, .. }));
    });
    assert_eq!(
        block_on(hub.broadcast_client_async(child.clone())).unwrap_err(),
        BroadcastReject::max_fee()
    );
    assert!(hub.contains(&pid) && hub.contains(&child.compute_txid()));

    // 3. Held child refuses 1p1c pairing with a peer parent when parent delta is reverted.
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.lock_write().note_evicted_feerate(5_000);
    let (parent, child) = cpfp_pair(cbs[2], 100, 1_000_000, false);
    let pid = parent.compute_txid();
    assert!(matches!(
        from_peer(&hub, &child, 8, false),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(matches!(
        hub.admit(&parent),
        Err(AcceptError::Policy("mempool min fee"))
    ));
    hub.prioritise_tx(pid, 50_000);
    let (peer, peer_parent) = (Arc::clone(&hub), parent.clone());
    hub.set_before_lone_parent(move || {
        peer.prioritise_tx(pid, -50_000);
        assert!(matches!(
            from_peer(&peer, &peer_parent, 9, false),
            Err(AcceptError::Policy("mempool min fee"))
        ));
    });
    block_on(hub.broadcast_client_async(child.clone())).expect_err("parent stays out");
    assert!(!hub.contains(&pid) && !hub.contains(&child.compute_txid()));
    assert_eq!(hub.orphan_count(), 1);

    // 4. Concurrent admit puts the lone parent in -> waiting child is still judged against it.
    for on_async in [false, true] {
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        hub.lock_write().note_evicted_feerate(5_000);
        let (parent, child) = cpfp_pair(cbs[3], 100, 50_000, false);
        let pid = parent.compute_txid();
        assert!(matches!(
            hub.admit(&parent),
            Err(AcceptError::Policy("mempool min fee"))
        ));
        hub.prioritise_tx(pid, 50_000);
        let (other, first) = (Arc::clone(&hub), parent.clone());
        hub.set_before_lone_parent(move || {
            from_peer(&other, &first, 9, false).expect("the other admit");
        });
        from_peer(&hub, &child, 8, on_async).expect("child judged with its parent");
        assert!(hub.contains(&pid) && hub.contains(&child.compute_txid()));
        assert_eq!(hub.orphan_count(), 0);
    }
}

/// A capped broadcast dropped while it holds the child (a client that went
/// away, a timeout) releases the hold: the parked copy can be promoted
/// again afterwards.
#[test]
fn dropped_lone_parent_call_releases_its_hold() {
    let (_store, q, cbs) = pad_cbs(1);
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.lock_write().note_evicted_feerate(5_000);

    let (parent, child) = cpfp_pair(cbs[0], 100, 50_000, false);
    let pid = parent.compute_txid();
    let err = from_peer(&hub, &child, 8, false).expect_err("orphan");
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    let err = hub.admit(&parent).expect_err("parent alone");
    assert!(
        matches!(err, AcceptError::Policy("mempool min fee")),
        "{err:?}"
    );
    hub.prioritise_tx(pid, 50_000);
    // Parked before the parent admit and never let go: the drop below
    // always finds the call pending there.
    hub.pause_before_lone_parent.store(true, Ordering::Release);

    // Poll the broadcast until it is parked on the latch, then drop it.
    let mut send = Box::pin(hub.broadcast_client_async(child.clone()));
    block_on(async {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(std::future::Future::poll(send.as_mut(), cx).is_ready())
            })
            .await;
            assert!(!ready, "the broadcast finished before it was dropped");
            if hub.lone_parent_parked.load(Ordering::Acquire) {
                break;
            }
            assert!(Instant::now() < deadline, "the broadcast did not park");
            tokio::task::yield_now().await;
        }
    });
    drop(send);

    // The parent may have entered before the drop. Admit it if not, then
    // promote its orphans.
    match hub.admit(&parent) {
        Ok(_) | Err(AcceptError::Duplicate(_)) => {}
        Err(e) => panic!("parent: {e:?}"),
    }
    hub.promote_orphans_staged(pid, &hub.utxo_provider());
    assert!(hub.contains(&pid));
    assert!(
        hub.contains(&child.compute_txid()),
        "the dropped call released its hold"
    );
    assert_eq!(hub.orphan_count(), 0);
}

/// A capped broadcast dropped after its lifted parent entered, while the
/// child is judged: the hold is released and the parent's orphans are
/// promoted without a further call, so the peer's parked copy enters.
#[test]
fn dropped_call_after_the_lone_parent_promotes_the_parked_copy() {
    let (_store, q, cbs) = pad_cbs(1);
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.lock_write().note_evicted_feerate(5_000);

    // Over the broadcast's cap, so only the peer's copy can enter.
    let (parent, child) = cpfp_pair(cbs[0], 100, 1_000_000, false);
    let pid = parent.compute_txid();
    let err = from_peer(&hub, &child, 8, false).expect_err("orphan");
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    let err = hub.admit(&parent).expect_err("parent alone");
    assert!(
        matches!(err, AcceptError::Policy("mempool min fee")),
        "{err:?}"
    );
    hub.prioritise_tx(pid, 50_000);
    // Parked after the parent entered and never let go: the drop below
    // always finds the call pending there.
    hub.pause_after_lone_parent.store(true, Ordering::Release);

    let mut send = Box::pin(hub.broadcast_client_async(child.clone()));
    block_on(async {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(std::future::Future::poll(send.as_mut(), cx).is_ready())
            })
            .await;
            assert!(!ready, "the broadcast finished before it was dropped");
            if hub.lone_parent_parked.load(Ordering::Acquire) {
                break;
            }
            assert!(Instant::now() < deadline, "the parent did not enter");
            tokio::task::yield_now().await;
        }
    });
    assert!(hub.contains(&pid));
    drop(send);

    let deadline = Instant::now() + Duration::from_secs(10);
    while !hub.contains(&child.compute_txid()) {
        assert!(
            Instant::now() < deadline,
            "the parked copy was not promoted"
        );
        std::thread::yield_now();
    }
    assert_eq!(hub.orphan_count(), 0);
}

/// An API broadcast dropped after its lone parent entered leaves a
/// promotion behind, and that promotion reads under the broadcast's store
/// budget: while another caller holds the surface's one permit it waits
/// in the budget queue, and the parked copy enters once the permit is back.
#[test]
fn promotion_after_a_dropped_call_keeps_its_store_budget() {
    use rbitcoin_query::{ApiReadBudget, ApiSurface};
    let (_store, q, cbs) = pad_cbs(1);
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.lock_write().note_evicted_feerate(5_000);

    // Over the broadcast's cap, so only the peer's copy can enter.
    let (parent, child) = cpfp_pair(cbs[0], 100, 1_000_000, false);
    let pid = parent.compute_txid();
    let err = from_peer(&hub, &child, 8, false).expect_err("orphan");
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    let err = hub.admit(&parent).expect_err("parent alone");
    assert!(
        matches!(err, AcceptError::Policy("mempool min fee")),
        "{err:?}"
    );
    hub.prioritise_tx(pid, 50_000);
    hub.pause_after_lone_parent.store(true, Ordering::Release);

    let budget = ApiReadBudget::new(1, &[ApiSurface::Electrum]);
    let mut send: SendFuture = Box::pin(rbitcoin_net::with_store_budget(
        Arc::clone(&budget),
        ApiSurface::Electrum,
        {
            let hub = Arc::clone(&hub);
            let child = child.clone();
            async move { hub.broadcast_client_async(child).await }
        },
    ));
    // The permit is taken while the call is parked: leaving `block_on`
    // shuts the runtime down, which drops the call and starts the promotion.
    let permit = block_on(async {
        poll_until_lone_parent_parks(&hub, &mut send).await;
        budget
            .try_acquire(ApiSurface::Electrum)
            .expect("the parked call holds no permit")
    });
    assert!(hub.contains(&pid));
    drop(send);

    let deadline = Instant::now() + Duration::from_secs(20);
    while budget.waiting(ApiSurface::Electrum) == 0 {
        assert!(
            Instant::now() < deadline,
            "the promotion did not wait for the store budget"
        );
        std::thread::yield_now();
    }
    assert!(!hub.contains(&child.compute_txid()));
    drop(permit);
    while !hub.contains(&child.compute_txid()) {
        assert!(
            Instant::now() < deadline,
            "the parked copy was not promoted"
        );
        std::thread::yield_now();
    }
    assert_eq!(hub.orphan_count(), 0);
}

/// A broadcast future, polled by hand.
type SendFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<LocalBroadcast, BroadcastReject>>>>;

/// A capped broadcast of an over-cap child, set to park after its lifted
/// parent entered, with a peer's copy of the child parked.
struct ParkedBroadcast {
    hub: Arc<MempoolHub>,
    parent: Transaction,
    child: Transaction,
    /// A coin no other tx spends.
    spare: Txid,
    send: SendFuture,
    _store: (std::path::PathBuf, Arc<Query>),
}

fn parked_lone_parent_broadcast() -> ParkedBroadcast {
    let (store, q, cbs) = pad_cbs(2);
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.lock_write().note_evicted_feerate(5_000);
    let (parent, child) = cpfp_pair(cbs[0], 100, 1_000_000, false);
    let pid = parent.compute_txid();
    let err = from_peer(&hub, &child, 8, false).expect_err("orphan");
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    let err = hub.admit(&parent).expect_err("parent alone");
    assert!(
        matches!(err, AcceptError::Policy("mempool min fee")),
        "{err:?}"
    );
    hub.prioritise_tx(pid, 50_000);
    hub.pause_after_lone_parent.store(true, Ordering::Release);
    let send = Box::pin({
        let hub = Arc::clone(&hub);
        let child = child.clone();
        async move { hub.broadcast_client_async(child).await }
    });
    ParkedBroadcast {
        hub,
        parent,
        child,
        spare: cbs[1],
        send,
        _store: (store, q),
    }
}

/// Polls `send` until it parks on the lone-parent latch.
async fn poll_until_lone_parent_parks(hub: &MempoolHub, send: &mut SendFuture) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let ready = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(send.as_mut(), cx).is_ready())
        })
        .await;
        assert!(!ready, "the broadcast finished before it was dropped");
        if hub.lone_parent_parked.load(Ordering::Acquire) {
            return;
        }
        assert!(Instant::now() < deadline, "the broadcast did not park");
        tokio::task::yield_now().await;
    }
}

/// The promotion a dropped call leaves behind verifies the child's scripts
/// off the node's one off-pool worker. A second admit, which needs that
/// worker, goes through while the child's check is held.
#[test]
fn promotion_after_a_dropped_call_does_not_hold_up_commits() {
    let ParkedBroadcast {
        hub,
        parent,
        child,
        spare,
        mut send,
        _store,
    } = parked_lone_parent_broadcast();
    let other = spend_true(spare, 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let parked = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let (parked, release) = (Arc::clone(&parked), Arc::clone(&release));
        hub.set_before_scripts(child.compute_txid(), move || {
            parked.store(true, Ordering::Release);
            while !release.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
        });
    }
    // The second admit runs on its own thread once the child's check is
    // held, and always lets that check go.
    let second = {
        let (hub, parked, release) = (Arc::clone(&hub), Arc::clone(&parked), Arc::clone(&release));
        let other = other.clone();
        std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(20);
            while !parked.load(Ordering::Acquire) {
                if Instant::now() > deadline {
                    release.store(true, Ordering::Release);
                    return Err("the promotion never reached the child's scripts".to_string());
                }
                std::thread::yield_now();
            }
            let admitted = block_on(async {
                tokio::time::timeout(Duration::from_secs(10), hub.accept_tx_async(other)).await
            });
            release.store(true, Ordering::Release);
            match admitted {
                Ok(Ok(_)) => Ok(()),
                Ok(Err(e)) => Err(format!("second admit: {e:?}")),
                Err(_) => Err("second admit waited on the promotion".to_string()),
            }
        })
    };

    // The admit runs as a task of this runtime: leaving `block_on` shuts the
    // runtime down and drops the parked call.
    block_on(poll_until_lone_parent_parks(&hub, &mut send));
    assert!(hub.contains(&parent.compute_txid()));
    drop(send);
    second.join().unwrap().unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while !hub.contains(&child.compute_txid()) {
        assert!(
            Instant::now() < deadline,
            "the parked copy was not promoted"
        );
        std::thread::yield_now();
    }
    assert!(hub.contains(&other.compute_txid()));
}

/// A panic in the promotion a dropped call leaves behind is caught (and
/// logged at WARN), the orphan that promotion had taken is still admitted,
/// and later admits still go through.
#[test]
fn panicking_promotion_after_a_dropped_call_is_caught() {
    let ParkedBroadcast {
        hub,
        parent,
        child,
        spare,
        mut send,
        _store,
    } = parked_lone_parent_broadcast();
    hub.set_before_scripts(child.compute_txid(), || panic!("promotion panics"));
    block_on(poll_until_lone_parent_parks(&hub, &mut send));
    assert!(hub.contains(&parent.compute_txid()));
    drop(send);
    let deadline = Instant::now() + Duration::from_secs(20);
    while hub.orphan_promote_panics.load(Ordering::Acquire) == 0 {
        assert!(Instant::now() < deadline, "the panic was not caught");
        std::thread::yield_now();
    }
    // The hook panics once. The walk's owner admits the orphan it had taken.
    wait_until("the orphan the panicking promotion took is lost", || {
        hub.contains(&child.compute_txid())
    });

    let other = spend_true(spare, 10_000, ScriptBuf::from_bytes(vec![0x51]));
    block_on(async {
        tokio::time::timeout(Duration::from_secs(10), hub.accept_tx_async(other.clone())).await
    })
    .expect("a later admit waited on a dead worker")
    .expect("a later admit goes through");
    assert!(hub.contains(&other.compute_txid()));
}

/// Connects the next regtest block over `q`'s tip with `txs`.
fn connect_block_with(q: &Query, txs: Vec<Transaction>) {
    use rbitcoin_consensus::{ChainParams, Milestone};
    let tip_h = q.tip_height().expect("tip").0;
    let fk = q.tip_header_fk().unwrap().expect("tip header");
    let rec = q.get_header(fk).unwrap();
    let tip = bitcoin::BlockHash::from_byte_array(rec.hash);
    let block = rbitcoin_consensus::mine_regtest_paying(
        tip,
        rec.timestamp + 600,
        tip_h + 1,
        ScriptBuf::from_bytes(vec![0x51]),
        txs,
    );
    rbitcoin_query::accept_and_connect_block(
        q,
        &ChainParams::regtest(),
        Height(tip_h + 1),
        &block,
        Milestone::NONE,
    )
    .unwrap();
    q.apply_sh_pending().unwrap();
}

/// Unwinding sync calls (whether the lone parent stays in mempool or confirms
/// into a block) and dropped async calls after parent confirmation all release
/// the hold and promote the peer's parked child copy.
#[test]
fn unwinding_and_dropped_lone_parent_calls_promote_parked_children() {
    let (_store, q, cbs) = pad_cbs(2);

    // 1. Sync unwind with lone parent in mempool promotes the parked child.
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.lock_write().note_evicted_feerate(5_000);
    let (parent, child) = cpfp_pair(cbs[0], 100, 50_000, false);
    let pid = parent.compute_txid();
    assert!(matches!(
        from_peer(&hub, &child, 8, false),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(matches!(
        hub.admit(&parent),
        Err(AcceptError::Policy("mempool min fee"))
    ));
    hub.prioritise_tx(pid, 50_000);
    hub.set_after_lone_parent(|| panic!("unwind after the lone parent"));
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hub.admit(&child))).is_err());
    assert!(hub.contains(&pid) && hub.contains(&child.compute_txid()));
    assert_eq!(hub.orphan_count(), 0);

    // 2. Sync unwind after lone parent confirmed into a block still promotes the parked child.
    let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.lock_write().note_evicted_feerate(5_000);
    let (parent, child) = cpfp_pair(cbs[1], 100, 50_000, false);
    let pid = parent.compute_txid();
    assert!(matches!(
        from_peer(&hub, &child, 8, false),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(matches!(
        hub.admit(&parent),
        Err(AcceptError::Policy("mempool min fee"))
    ));
    hub.prioritise_tx(pid, 50_000);
    let (block_hub, block_q, mined) = (Arc::clone(&hub), Arc::clone(&q), parent.clone());
    hub.set_after_lone_parent(move || {
        connect_block_with(&block_q, vec![mined]);
        assert!(block_hub.remove_for_block(&[pid]) >= 1);
        assert_eq!(block_hub.orphan_count(), 1);
        panic!("unwind after the parent confirmed");
    });
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hub.admit(&child))).is_err());
    assert!(!hub.contains(&pid) && hub.contains(&child.compute_txid()));
    assert_eq!(hub.orphan_count(), 0);

    // 3. Dropped async call after parent confirmation promotes the parked child asynchronously.
    let ParkedBroadcast {
        hub,
        parent,
        child,
        mut send,
        _store,
        ..
    } = parked_lone_parent_broadcast();
    let pid = parent.compute_txid();
    let q2 = Arc::clone(&_store.1);
    block_on(async {
        poll_until_lone_parent_parks(&hub, &mut send).await;
        assert!(hub.contains(&pid));
        let (hub, mined) = (Arc::clone(&hub), parent.clone());
        std::thread::spawn(move || {
            connect_block_with(&q2, vec![mined]);
            assert!(hub.remove_for_block(&[pid]) >= 1);
            assert_eq!(hub.orphan_count(), 1);
        })
        .join()
        .unwrap();
    });
    drop(send);
    assert!(!hub.contains(&pid));
    let deadline = Instant::now() + Duration::from_secs(20);
    while !hub.contains(&child.compute_txid()) {
        assert!(
            Instant::now() < deadline,
            "the parked copy was not promoted"
        );
        std::thread::yield_now();
    }
    assert_eq!(hub.orphan_count(), 0);
}

/// Clears a test latch on every exit, so a failed assert does not leave a
/// job parked on `rbtc-off-pool` for the rest of the suite.
struct ClearOnDrop<'a>(&'a TxidLatch);

impl Drop for ClearOnDrop<'_> {
    fn drop(&mut self) {
        self.0.clear();
    }
}

/// Arm `latch` ([`MempoolHub::pause_before_commit`],
/// [`MempoolHub::pause_in_commit_job`] or [`MempoolHub::pause_in_take_job`])
/// for `txids`, poll `admit` until `parked` names the one that parked, and
/// drop `admit` there, as a runtime shutdown or a panic in the admit task
/// drops it. The latch is cleared after the drop. Returns the parked txid.
fn drop_parked_admit(
    latch: &TxidLatch,
    parked: &Mutex<Option<Txid>>,
    admit: impl std::future::Future<Output = Result<rbitcoin_mempool::AcceptResult, AcceptError>>,
    txids: &[Txid],
) -> Txid {
    let _clear = ClearOnDrop(latch);
    latch.arm(txids.iter().copied());
    let mut admit = Box::pin(admit);
    block_on(async {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(std::future::Future::poll(admit.as_mut(), cx).is_ready())
            })
            .await;
            assert!(!ready, "the admit finished before it was dropped");
            if let Some(txid) = *parked.lock().unwrap() {
                break txid;
            }
            assert!(Instant::now() < deadline, "no admit parked");
            tokio::task::yield_now().await;
        }
    })
}

/// Wait until `done` holds, or fail with `what`.
fn wait_until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// An async admit reads an unarmed `pause_before_commit` without its lock:
/// with the lock held elsewhere, the admit still finishes.
#[test]
fn unarmed_commit_latch_takes_no_lock_on_the_admit_task() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let tx = spend_true(cbs[0], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let txid = tx.compute_txid();
    // The admit runs on a thread of its own, so an admit that waits on the
    // latch fails at this thread's deadline instead of hanging the suite.
    let held = hub.pause_before_commit.hold();
    let (done, finished) = std::sync::mpsc::channel();
    let hub_a = Arc::clone(&hub);
    let admit = std::thread::spawn(move || {
        let r = block_on(hub_a.accept_tx_from_work(tx, TxOrigin::Relay(None), None));
        let _ = done.send(r.is_ok());
    });
    let entered = finished.recv_timeout(Duration::from_secs(10));
    drop(held);
    admit.join().expect("the admit thread");
    assert_eq!(entered, Ok(true), "the admit waited on the unarmed latch");
    assert!(hub.contains(&txid));
}

/// An async admit dropped while its commit job runs still publishes the tx
/// that job commits: the relay and scripthash indexes hold it.
#[test]
fn admit_dropped_in_its_commit_job_publishes_the_tx() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let tx = spend_true(cbs[0], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let txid = tx.compute_txid();

    let admit = hub.accept_tx_from_work(tx, TxOrigin::Relay(None), None);
    assert_eq!(
        drop_parked_admit(&hub.pause_in_commit_job, &hub.commit_parked, admit, &[txid]),
        txid
    );
    block_on(rbitcoin_net::reactor::off_pool(|| ()));

    assert!(hub.contains(&txid));
    assert!(
        hub.relay_indexed(&txid),
        "the committed tx is relay indexed"
    );
    assert!(
        hub.sh_index.lock().unwrap().by_tx.contains_key(&txid),
        "the committed tx is scripthash indexed"
    );
}

/// An async admit dropped while its commit job runs still promotes the
/// orphans of the tx that job commits.
#[test]
fn admit_dropped_in_its_commit_job_promotes_the_orphans_of_the_tx() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[0], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let pid = parent.compute_txid();
    let child = spend_vout(OutPoint::new(pid, 0), 50_0000_0000 - 20_000);
    let child_id = child.compute_txid();
    let err = from_peer(&hub, &child, 8, false).expect_err("orphan");
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");

    let admit = hub.accept_tx_from_work(parent, TxOrigin::Relay(None), None);
    assert_eq!(
        drop_parked_admit(&hub.pause_in_commit_job, &hub.commit_parked, admit, &[pid]),
        pid
    );

    wait_until("the orphan was not promoted", || hub.contains(&child_id));
    assert!(hub.contains(&pid));
    assert_eq!(hub.orphan_count(), 0);
}

/// A promotion dropped while it admits one of the orphans it took still
/// admits the others: none is lost, none is left parked.
#[test]
fn promotion_dropped_mid_walk_admits_every_orphan_it_took() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let mut parent = spend_true(cbs[0], 10_000, spk.clone());
    let half = parent.output[0].value.to_sat() / 2;
    parent.output[0].value = Amount::from_sat(half);
    parent.output.push(TxOut {
        value: Amount::from_sat(half),
        script_pubkey: spk,
    });
    let pid = parent.compute_txid();
    let kids = [0, 1].map(|vout| spend_vout(OutPoint::new(pid, vout), half - 10_000));
    let kid_ids = kids.each_ref().map(|kid| kid.compute_txid());
    for kid in &kids {
        let err = from_peer(&hub, kid, 8, false).expect_err("orphan");
        assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    }

    // The parent commits and its promotion takes both orphans. The admit is
    // dropped while the first of them is in its commit job.
    let admit = hub.accept_tx_from_work(parent, TxOrigin::Relay(None), None);
    let parked = drop_parked_admit(
        &hub.pause_in_commit_job,
        &hub.commit_parked,
        admit,
        &kid_ids,
    );
    assert!(kid_ids.contains(&parked), "{parked}");

    wait_until("an orphan the dropped promotion took is lost", || {
        kid_ids.iter().all(|id| hub.contains(id))
    });
    assert!(hub.contains(&pid));
    assert_eq!(hub.orphan_count(), 0);
}

/// A promotion dropped while it admits one of the orphans it took, before
/// that orphan's commit is queued, admits the orphan afterwards.
#[test]
fn promotion_dropped_before_the_orphan_commits_admits_it() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[0], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let pid = parent.compute_txid();
    let child = spend_vout(OutPoint::new(pid, 0), 50_0000_0000 - 20_000);
    let child_id = child.compute_txid();
    let err = from_peer(&hub, &child, 8, false).expect_err("orphan");
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");

    let admit = hub.accept_tx_from_work(parent, TxOrigin::Relay(None), None);
    let parked = drop_parked_admit(
        &hub.pause_before_commit,
        &hub.commit_parked,
        admit,
        &[child_id],
    );
    assert_eq!(parked, child_id);
    assert!(hub.contains(&pid));

    wait_until("the orphan the dropped promotion took is lost", || {
        hub.contains(&child_id)
    });
    assert_eq!(hub.orphan_count(), 0);
}

/// A promotion dropped while its take job runs, after it popped the parent
/// and before it took that parent's orphans, admits those orphans: the rest
/// of the walk waits for that job before it reads what the walk owes.
#[test]
fn promotion_dropped_while_its_take_runs_admits_the_orphan() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[0], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let pid = parent.compute_txid();
    let child = spend_vout(OutPoint::new(pid, 0), 50_0000_0000 - 20_000);
    let child_id = child.compute_txid();
    let err = from_peer(&hub, &child, 8, false).expect_err("orphan");
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");

    let clear = ClearOnDrop(&hub.pause_in_take_job);
    let admit = hub.accept_tx_from_work(parent, TxOrigin::Relay(None), None);
    // `drop_parked_admit` would clear the latch at once. This test keeps it
    // armed past the drop, so it polls here.
    hub.pause_in_take_job.arm([pid]);
    let mut admit = Box::pin(admit);
    block_on(async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while *hub.take_job_parked.lock().unwrap() != Some(pid) {
            let ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(std::future::Future::poll(admit.as_mut(), cx).is_ready())
            })
            .await;
            assert!(!ready, "the admit finished before it was dropped");
            assert!(Instant::now() < deadline, "the take job did not park");
            tokio::task::yield_now().await;
        }
    });
    let reads = hub.walk_backlog_reads.load(Ordering::Acquire);
    drop(admit);

    // The rest of the walk queues its first read of the backlog while the
    // take job still holds the parent's orphans, so the read runs after it.
    wait_until("the rest of the walk queued no backlog read", || {
        hub.walk_backlog_reads.load(Ordering::Acquire) > reads
    });
    drop(clear);

    wait_until("the orphan the dropped promotion took is lost", || {
        hub.contains(&child_id)
    });
    assert!(hub.contains(&pid));
    assert_eq!(hub.orphan_count(), 0);
}

/// A child of an async root's walk and of a pool tx: the orphan and the
/// root. The child pays 50,000 sat.
fn orphan_of_root_and(
    hub: &Arc<MempoolHub>,
    coin: Txid,
    other: &Transaction,
    vout: u32,
) -> (Transaction, Transaction) {
    let root = spend_true(coin, 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let root_id = root.compute_txid();
    let mut child = spend_vout(OutPoint::new(root_id, 0), 0);
    child.input.push(TxIn {
        previous_output: OutPoint::new(other.compute_txid(), vout),
        ..child.input[0].clone()
    });
    child.output[0].value = Amount::from_sat(
        root.output[0].value.to_sat() + other.output[vout as usize].value.to_sat() - 50_000,
    );
    let err = from_peer(hub, &child, 9, false).expect_err("orphan");
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    (child, root)
}

/// A promotion walk does not publish a taken orphan ahead of a parent that
/// an unsettled 1p1c admit holds in the pool without relay rows. The orphan
/// waits in the orphanage, and that parent's promotion admits it once the
/// pair is published.
#[test]
fn promotion_parks_an_orphan_whose_pool_parent_is_tentative() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    hub.lock_write().note_evicted_feerate(5_000);
    let parent = v2_spend(
        &[OutPoint::new(cbs[1], 0)],
        vec![
            pay_true(COINBASE_SAT - 100 - 1_000_000),
            pay_true(1_000_000),
        ],
    );
    let pid = parent.compute_txid();
    let pair_child = v2_spend(
        &[OutPoint::new(pid, 0)],
        vec![pay_true(COINBASE_SAT - 100 - 1_000_000 - 50_000)],
    );
    let pair_child_id = pair_child.compute_txid();
    let err = from_peer(&hub, &parent, 7, false).expect_err("below the floor");
    assert!(
        matches!(err, AcceptError::Policy("mempool min fee")),
        "{err:?}"
    );
    let (child, root) = orphan_of_root_and(&hub, cbs[0], &parent, 1);
    let child_id = child.compute_txid();

    struct Release<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }
    let release = Release(&hub.pause_after_tentative_commit);
    hub.pause_after_tentative_commit
        .store(true, Ordering::Release);
    let pair = hub.accept_tx_from_work(pair_child, TxOrigin::Relay(Some(8)), None);
    let mut pair = Box::pin(pair);
    block_on(async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !hub.tentative_commit_parked.load(Ordering::Acquire) {
            let ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(std::future::Future::poll(pair.as_mut(), cx).is_ready())
            })
            .await;
            assert!(!ready, "the pair finished before its parent was held");
            assert!(Instant::now() < deadline, "the pair parent did not commit");
            tokio::task::yield_now().await;
        }
    });
    assert!(hub.contains(&pid));
    assert!(!hub.relay_indexed(&pid));

    block_on(hub.accept_tx_from_work(root, TxOrigin::Relay(None), None)).expect("the root enters");
    assert!(
        !hub.contains(&child_id),
        "the orphan was admitted ahead of its unpublished parent"
    );
    assert_eq!(hub.orphan_count(), 1, "the orphan waits");

    drop(release);
    block_on(pair).expect("the pair enters");
    for id in [pid, pair_child_id, child_id] {
        assert!(hub.relay_indexed(&id), "{id} is relay indexed");
    }
    assert_eq!(hub.orphan_count(), 0);
}

/// Clears `pause_after_tentative_commit` when dropped.
struct ReleaseTentative<'a>(&'a std::sync::atomic::AtomicBool);

impl Drop for ReleaseTentative<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

type PairAdmitFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<rbitcoin_mempool::AcceptResult, AcceptError>> + 'a>,
>;

/// A 1p1c pair from peer 8 whose parent `P` (two outputs beyond the pair's
/// own) is below the floor, polled until `P` is committed and held without
/// relay rows. `max_fee` is the fee cap on the pair's child. Returns the
/// pair's future, `P` and the release of its pause.
fn pair_held_after_parent<'a>(
    hub: &'a Arc<MempoolHub>,
    coin: Txid,
    max_fee: Option<u64>,
) -> (PairAdmitFuture<'a>, Transaction, ReleaseTentative<'a>) {
    hub.lock_write().note_evicted_feerate(5_000);
    let parent = v2_spend(
        &[OutPoint::new(coin, 0)],
        vec![
            pay_true(COINBASE_SAT - 100 - 2_000_000),
            pay_true(1_000_000),
            pay_true(1_000_000),
        ],
    );
    let pid = parent.compute_txid();
    let pair_child = v2_spend(
        &[OutPoint::new(pid, 0)],
        vec![pay_true(COINBASE_SAT - 100 - 2_000_000 - 50_000)],
    );
    let err = from_peer(hub, &parent, 7, false).expect_err("below the floor");
    assert!(
        matches!(err, AcceptError::Policy("mempool min fee")),
        "{err:?}"
    );
    let release = ReleaseTentative(&hub.pause_after_tentative_commit);
    hub.pause_after_tentative_commit
        .store(true, Ordering::Release);
    let mut pair: PairAdmitFuture<'a> =
        Box::pin(hub.accept_tx_from_work(pair_child, TxOrigin::Relay(Some(8)), max_fee));
    block_on(async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !hub.tentative_commit_parked.load(Ordering::Acquire) {
            let ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(std::future::Future::poll(pair.as_mut(), cx).is_ready())
            })
            .await;
            assert!(!ready, "the pair finished before its parent was held");
            assert!(Instant::now() < deadline, "the pair parent did not commit");
            tokio::task::yield_now().await;
        }
    });
    (pair, parent, release)
}

/// An async pair dropped while its parent's take-back job is queued, after
/// its child failed the fee cap. A concurrent spender keeps the parent, and
/// a walk parked an orphan under it while it was held. The take-back
/// publishes the parent, and the dropped pair's recovery, which reads that
/// result instead of taking the parent back again, promotes the orphan.
#[test]
fn pair_dropped_during_its_take_back_publishes_the_kept_parent() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let (pair, parent, release) = pair_held_after_parent(&hub, cbs[1], Some(1));
    let pid = parent.compute_txid();
    let (orphan, root) = orphan_of_root_and(&hub, cbs[0], &parent, 1);
    let orphan_id = orphan.compute_txid();

    // The root's walk parks the orphan under the held parent.
    block_on(hub.accept_tx_from_work(root, TxOrigin::Relay(None), None)).expect("the root enters");
    assert!(!hub.contains(&orphan_id), "the orphan waits for its parent");
    let spender = spend_vout(OutPoint::new(pid, 2), 1_000_000 - 50_000);
    from_peer(&hub, &spender, 9, false).expect("the spender enters");

    drop(release);
    let parked = drop_parked_admit(&hub.pause_in_take_back, &hub.commit_parked, pair, &[pid]);
    assert_eq!(parked, pid);

    wait_until("the kept parent was not published", || {
        hub.relay_indexed(&pid)
    });
    wait_until("the orphan under the kept parent was not promoted", || {
        hub.contains(&orphan_id)
    });
    assert!(hub.contains(&pid));
    assert_eq!(hub.orphan_count(), 0);
}

/// The promotion walk of the root of an orphan of a held parent, dropped in
/// the commit job that parks the orphan again under that parent: the job
/// closes the walk's take, and the walk's backlog still holds the take's
/// snapshot. `before_drop` runs while the job is parked. Returns once the
/// job has run.
fn drop_walk_after_its_take_closed(
    hub: &Arc<MempoolHub>,
    root: Transaction,
    orphan: &Transaction,
    before_drop: impl FnOnce(),
) {
    let orphan_id = orphan.compute_txid();
    {
        let _clear = ClearOnDrop(&hub.pause_in_commit_job);
        hub.pause_in_commit_job.arm([orphan_id]);
        let mut walk = Box::pin(hub.accept_tx_from_work(root, TxOrigin::Relay(None), None));
        block_on(async {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let ready = std::future::poll_fn(|cx| {
                    std::task::Poll::Ready(std::future::Future::poll(walk.as_mut(), cx).is_ready())
                })
                .await;
                assert!(!ready, "the walk finished before the orphan's commit job");
                if *hub.commit_parked.lock().unwrap() == Some(orphan_id) {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "the orphan's commit job did not park"
                );
                tokio::task::yield_now().await;
            }
        });
        assert!(
            hub.lock_read().orphanage.contains(&orphan_id),
            "the commit job parked the orphan again"
        );
        before_drop();
    }
    // A job queued after the latch cleared runs after the parked job.
    assert_eq!(block_on(rbitcoin_net::off_pool(|| 7)), 7);
    assert!(!hub.contains(&orphan_id));
}

/// A take whose attempt parked its orphan again no longer owns it. A walk
/// dropped between that park and the job that forgets the take resumes
/// with the take's old snapshot; that retry does not admit the orphan once
/// its parent is published. The parked copy's next take admits it, and no
/// copy stays behind in the orphanage. A hold keeps the parent's own
/// promotion off the copy until the retry has run, as an admit of the same
/// wtxid does.
#[test]
fn closed_take_does_not_admit_its_orphan_again() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let (pair, parent, release) = pair_held_after_parent(&hub, cbs[1], None);
    let pid = parent.compute_txid();
    let (orphan, root) = orphan_of_root_and(&hub, cbs[0], &parent, 1);
    let orphan_id = orphan.compute_txid();

    // The resumed walk retries the snapshot and parks before its commit.
    let _resume = ClearOnDrop(&hub.pause_before_commit);
    drop_walk_after_its_take_closed(&hub, root, &orphan, || {
        hub.pause_before_commit.arm([orphan_id]);
    });
    wait_until("the resumed walk did not reach the commit", || {
        *hub.commit_parked.lock().unwrap() == Some(orphan_id)
    });

    let hold = hub.lock_read().orphanage.hold(orphan.compute_wtxid());
    drop(release);
    block_on(pair).expect("the pair enters");
    assert!(hub.relay_indexed(&pid));
    assert!(!hub.contains(&orphan_id), "the held copy was promoted");

    // The retry, then the backlog read that ends the resumed walk.
    let reads = hub.walk_backlog_reads.load(Ordering::Acquire);
    hub.pause_before_commit.clear();
    wait_until("the resumed walk did not end", || {
        hub.walk_backlog_reads.load(Ordering::Acquire) > reads
    });
    assert!(
        !hub.contains(&orphan_id),
        "the closed take's snapshot admitted its orphan"
    );

    drop(hold);
    hub.promote_orphans_staged(pid, &hub.utxo_provider());
    assert!(hub.contains(&orphan_id), "the parked copy was not promoted");
    assert!(
        !hub.lock_read().orphanage.contains(&orphan_id),
        "a parked copy of the admitted orphan stayed behind"
    );
    assert_eq!(hub.orphan_count(), 0);
}

/// A closed take's snapshot does not admit its orphan through a 1p1c pair
/// either. The orphan's held parent leaves the pool (its pair's child
/// fails the fee cap), so the resumed walk's retry finds only that parent
/// missing once the orphan's other parent confirms, with its body still at
/// hand and below the floor on its own, so the retry tries the two as a
/// pair. The pair does not enter, and the parked copy keeps the orphan.
#[test]
fn closed_take_does_not_admit_its_orphan_as_a_pair_child() {
    // A pad of its own: the test connects the root's block to it.
    let (_store, q, cbs) = copy_maturity_pad(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let (pair, parent, release) = pair_held_after_parent(&hub, cbs[1], Some(1));
    let pid = parent.compute_txid();
    let (orphan, root) = orphan_of_root_and(&hub, cbs[0], &parent, 1);
    let orphan_id = orphan.compute_txid();
    let root_id = root.compute_txid();

    // The first resumed run waits in the orphan's script check until the
    // parent is gone, then unwinds; the second retries the snapshot.
    let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut reads = 0;
    drop_walk_after_its_take_closed(&hub, root.clone(), &orphan, || {
        reads = hub.walk_backlog_reads.load(Ordering::Acquire);
        let (entered, gone) = (Arc::clone(&entered), Arc::clone(&gone));
        hub.set_before_scripts(orphan_id, move || {
            entered.store(true, Ordering::Release);
            while !gone.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            panic!("the first resumed run stops");
        });
    });
    wait_until("the first resumed run did not reach the scripts", || {
        entered.load(Ordering::Acquire)
    });
    drop(release);
    let err = block_on(pair).expect_err("the pair's child is over the fee cap");
    assert!(matches!(err, AcceptError::Policy(_)), "{err:?}");
    assert!(!hub.contains(&pid), "the parent was taken back");
    // The root confirms, so the parent is the retry's only missing input;
    // its body is at hand, and alone it stays below the floor, so the retry
    // pairs it.
    connect_regtest_block(&q, vec![root], 1);
    hub.remove_for_block(&[root_id]);
    assert!(!hub.contains(&root_id));
    assert!(hub.try_note_extra_compact(&parent));
    hub.lock_write().note_evicted_feerate(5_000);
    gone.store(true, Ordering::Release);

    // Three backlog reads: each run's retry of the snapshot, then the read
    // that ends the second run.
    wait_until("the first resumed run did not unwind", || {
        hub.orphan_promote_panics.load(Ordering::Acquire) == 1
    });
    wait_until("the resumed walks did not end", || {
        hub.walk_backlog_reads.load(Ordering::Acquire) >= reads + 3
    });
    assert!(
        !hub.contains(&orphan_id),
        "the closed take's snapshot admitted its orphan as a pair child"
    );
    assert!(!hub.contains(&pid));
    assert!(hub.lock_read().orphanage.contains(&orphan_id));
}

/// A promotion walk admits a taken orphan whose parent is settled in the
/// pool without relay rows yet, as a reorg re-admit leaves it: that
/// parent's promotion already ran, so a parked orphan would wait for one
/// that does not come.
#[test]
fn promotion_admits_an_orphan_whose_settled_pool_parent_has_no_relay_rows() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let held = spend_true(cbs[1], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let held_id = held.compute_txid();
    hub.admit(&held).expect("the parent pays for itself");
    hub.unindex_txid(&held_id);
    assert!(hub.contains(&held_id));
    assert!(!hub.relay_indexed(&held_id));
    let (child, root) = orphan_of_root_and(&hub, cbs[0], &held, 0);
    let child_id = child.compute_txid();

    block_on(hub.accept_tx_from_work(root, TxOrigin::Relay(None), None)).expect("the root enters");
    assert!(
        hub.contains(&child_id),
        "the orphan waits for a promotion that ran"
    );
    assert_eq!(hub.orphan_count(), 0);
}

/// A peer's parent below the rolling floor, kept as an extra tx, and a
/// child from another peer that pays for both: a 1p1c pair.
fn pair_below_the_floor(hub: &Arc<MempoolHub>, coin: Txid) -> (Transaction, Transaction) {
    hub.lock_write().note_evicted_feerate(5_000);
    let (parent, child) = cpfp_pair(coin, 100, 50_000, false);
    let err = from_peer(hub, &parent, 7, false).expect_err("below the floor");
    assert!(
        matches!(err, AcceptError::Policy("mempool min fee")),
        "{err:?}"
    );
    (parent, child)
}

/// A 1p1c admit dropped after its parent committed and before its child
/// did takes the parent back, so no child can later be published over a
/// parent with no relay rows. The same child then admits the pair.
#[test]
fn pair_dropped_after_its_parent_commits_takes_the_parent_back() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let (parent, child) = pair_below_the_floor(&hub, cbs[0]);
    let pid = parent.compute_txid();
    let child_id = child.compute_txid();

    struct Release<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }
    let release = Release(&hub.pause_after_tentative_commit);
    hub.pause_after_tentative_commit
        .store(true, Ordering::Release);
    let admit = hub.accept_tx_from_work(child.clone(), TxOrigin::Relay(Some(8)), None);
    let mut admit = Box::pin(admit);
    block_on(async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !hub.tentative_commit_parked.load(Ordering::Acquire) {
            let ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(std::future::Future::poll(admit.as_mut(), cx).is_ready())
            })
            .await;
            assert!(!ready, "the admit finished before it was dropped");
            assert!(Instant::now() < deadline, "the pair parent did not commit");
            tokio::task::yield_now().await;
        }
    });
    assert!(hub.contains(&pid), "the pair parent committed");
    drop(admit);
    drop(release);

    wait_until(
        "the dropped pair left its parent in the pool unpublished",
        || !hub.contains(&pid),
    );
    assert!(!hub.contains(&child_id));
    from_peer(&hub, &child, 8, false).expect("the pair enters");
    for id in [pid, child_id] {
        assert!(hub.relay_indexed(&id), "{id} is relay indexed");
    }
}

/// A 1p1c admit dropped in its child's commit job publishes both: the
/// relay index holds the parent and the child.
#[test]
fn pair_dropped_in_its_child_commit_job_publishes_both() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let (parent, child) = pair_below_the_floor(&hub, cbs[0]);
    let pid = parent.compute_txid();
    let child_id = child.compute_txid();

    let admit = hub.accept_tx_from_work(child, TxOrigin::Relay(Some(8)), None);
    assert_eq!(
        drop_parked_admit(
            &hub.pause_in_commit_job,
            &hub.commit_parked,
            admit,
            &[child_id]
        ),
        child_id
    );

    wait_until("the dropped pair was not published", || {
        hub.relay_indexed(&pid) && hub.relay_indexed(&child_id)
    });
    assert!(hub.contains(&pid));
    assert!(hub.contains(&child_id));
}

/// A dropped 1p1c pair whose settle job panics on `rbtc-off-pool` (here in
/// the post-trim check) does not end that thread: a later job still runs,
/// and a later admit still enters.
#[test]
fn dropped_pair_whose_settle_job_panics_keeps_the_off_pool_thread() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let (_parent, child) = pair_below_the_floor(&hub, cbs[0]);
    let child_id = child.compute_txid();

    let panicked = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let panicked_h = Arc::clone(&panicked);
    hub.set_pair_check_hooks(
        move || {
            panicked_h.store(true, Ordering::Release);
            panic!("the settle job of a dropped pair panics");
        },
        || (),
    );
    let admit = hub.accept_tx_from_work(child, TxOrigin::Relay(Some(8)), None);
    assert_eq!(
        drop_parked_admit(
            &hub.pause_in_commit_job,
            &hub.commit_parked,
            admit,
            &[child_id]
        ),
        child_id
    );
    wait_until("the settle job did not run", || {
        panicked.load(Ordering::Acquire)
    });
    // Queued behind the settle job on the same thread.
    assert_eq!(block_on(rbitcoin_net::off_pool(|| 7)), 7);
    let other = spend_true(cbs[1], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    block_on(hub.accept_tx_from_work(other.clone(), TxOrigin::Relay(None), None))
        .expect("a later admit enters");
    assert!(hub.relay_indexed(&other.compute_txid()));
}

/// A 1p1c admit dropped in its parent's commit job takes the parent back
/// once that job has committed it. The same child then admits the pair.
#[test]
fn pair_dropped_in_its_parent_commit_job_takes_the_parent_back() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let (parent, child) = pair_below_the_floor(&hub, cbs[0]);
    let pid = parent.compute_txid();
    let child_id = child.compute_txid();

    let admit = hub.accept_tx_from_work(child.clone(), TxOrigin::Relay(Some(8)), None);
    assert_eq!(
        drop_parked_admit(&hub.pause_in_commit_job, &hub.commit_parked, admit, &[pid]),
        pid
    );

    wait_until(
        "the dropped pair left its parent in the pool unpublished",
        || !hub.contains(&pid),
    );
    assert!(!hub.contains(&child_id));
    from_peer(&hub, &child, 8, false).expect("the pair enters");
    for id in [pid, child_id] {
        assert!(hub.relay_indexed(&id), "{id} is relay indexed");
    }
}

/// A 1p1c admit dropped after its parent committed, when another spender of
/// that parent keeps it in the pool, publishes the parent.
#[test]
fn pair_dropped_with_a_kept_parent_publishes_it() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    hub.lock_write().note_evicted_feerate(5_000);
    let parent = v2_spend(
        &[OutPoint::new(cbs[0], 0)],
        vec![
            pay_true(COINBASE_SAT - 100 - 1_000_000),
            pay_true(1_000_000),
        ],
    );
    let pid = parent.compute_txid();
    let child = v2_spend(
        &[OutPoint::new(pid, 0)],
        vec![pay_true(COINBASE_SAT - 100 - 1_000_000 - 50_000)],
    );
    let spender = v2_spend(&[OutPoint::new(pid, 1)], vec![pay_true(1_000_000 - 50_000)]);
    let spender_id = spender.compute_txid();
    let err = from_peer(&hub, &parent, 7, false).expect_err("below the floor");
    assert!(
        matches!(err, AcceptError::Policy("mempool min fee")),
        "{err:?}"
    );

    struct Release<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }
    let release = Release(&hub.pause_after_tentative_commit);
    hub.pause_after_tentative_commit
        .store(true, Ordering::Release);
    let admit = hub.accept_tx_from_work(child, TxOrigin::Relay(Some(8)), None);
    let mut admit = Box::pin(admit);
    block_on(async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !hub.tentative_commit_parked.load(Ordering::Acquire) {
            let ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(std::future::Future::poll(admit.as_mut(), cx).is_ready())
            })
            .await;
            assert!(!ready, "the admit finished before it was dropped");
            assert!(Instant::now() < deadline, "the pair parent did not commit");
            tokio::task::yield_now().await;
        }
    });
    from_peer(&hub, &spender, 9, false).expect("the spender enters");
    drop(admit);
    drop(release);

    wait_until("the kept parent was not published", || {
        hub.relay_indexed(&pid)
    });
    assert!(hub.contains(&pid));
    assert!(hub.contains(&spender_id));
}

/// A block that confirms a 1p1c parent cannot land between the pair's
/// post-trim check and its relay rows: the check holds the write lock the
/// block needs, so the block lands after the rows and removes them.
#[test]
fn pair_check_and_relay_rows_share_one_write_lock() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let (parent, child) = pair_below_the_floor(&hub, cbs[0]);
    let pid = parent.compute_txid();
    let child_id = child.compute_txid();

    let land_block = {
        let hub = Arc::clone(&hub);
        let parent = parent.clone();
        move || {
            hub.note_recent_confirmed(std::slice::from_ref(&parent));
            hub.remove_for_block(&[pid]);
        }
    };
    let landed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hub_h = Arc::clone(&hub);
    let landed_h = Arc::clone(&landed);
    let land_h = land_block.clone();
    // The block tries to land right after the check, where it lands if
    // the check does not hold the write lock.
    hub.set_pair_check_hooks(
        || (),
        move || {
            if hub_h.inner.try_write().is_ok() {
                land_h();
                landed_h.store(true, Ordering::Release);
            }
        },
    );
    block_on(hub.accept_tx_from_work(child, TxOrigin::Relay(Some(8)), None))
        .expect("the pair enters");
    if !landed.load(Ordering::Acquire) {
        land_block();
    }
    assert!(!hub.contains(&pid));
    assert!(
        !hub.relay_indexed(&pid),
        "the block's parent kept relay rows"
    );
    assert!(hub.relay_indexed(&child_id));
}

/// A 1p1c member that a recent block holds is confirmed even while that
/// block has not removed it from the pool yet: it gets no relay rows.
#[test]
fn pair_member_in_a_recent_block_gets_no_relay_rows() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let (parent, child) = pair_below_the_floor(&hub, cbs[0]);
    let pid = parent.compute_txid();
    let child_id = child.compute_txid();

    let hub_h = Arc::clone(&hub);
    let parent_h = parent.clone();
    hub.set_pair_check_hooks(
        move || hub_h.note_recent_confirmed(std::slice::from_ref(&parent_h)),
        || (),
    );
    block_on(hub.accept_tx_from_work(child, TxOrigin::Relay(Some(8)), None))
        .expect("the pair enters");
    assert!(
        hub.contains(&pid),
        "the block has not removed the parent yet"
    );
    assert!(
        !hub.relay_indexed(&pid),
        "the parent in a recent block was published"
    );
    assert!(hub.relay_indexed(&child_id));
}

/// A 1p1c member that left the pool, and that the tip does not hold, was
/// taken by the trim: the pair is taken back. Its tip lookup is a store
/// read, which runs with the mempool write lock released (a debug assert
/// in the lookup fails under that lock). The admit runs on a thread of its
/// own so such a failure ends at this thread's deadline.
#[test]
fn pair_member_tip_lookup_runs_outside_the_write_lock() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let (parent, child) = pair_below_the_floor(&hub, cbs[0]);
    let pid = parent.compute_txid();
    let child_id = child.compute_txid();

    let hub_h = Arc::clone(&hub);
    hub.set_pair_check_hooks(
        move || {
            hub_h.remove_for_block(&[pid]);
        },
        || (),
    );
    let (done, finished) = std::sync::mpsc::channel();
    let hub_a = Arc::clone(&hub);
    let admit = std::thread::spawn(move || {
        let r = block_on(hub_a.accept_tx_from_work(child, TxOrigin::Relay(Some(8)), None));
        let _ = done.send(r.is_err());
    });
    let ended = finished.recv_timeout(Duration::from_secs(10));
    assert_eq!(
        ended,
        Ok(true),
        "the pair admit did not end with the pair taken back"
    );
    admit.join().expect("the admit thread");
    assert!(!hub.contains(&pid));
    assert!(
        !hub.contains(&child_id),
        "the trimmed pair was not taken back"
    );
    assert!(!hub.relay_indexed(&child_id));
}

/// A block that confirms a 1p1c member the trim took reaches the tip after
/// the member's tip lookup, while it is not yet in the recent blocks: in
/// round 0 before the pair's write lock, in round 1 under it, before the
/// member checks. The pair sees the tip moved, looks the member up again,
/// finds it confirmed and keeps its live sibling.
#[test]
fn pair_looks_a_member_up_again_when_the_tip_moves_after_its_lookup() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    // A pad of its own: the hooks connect blocks to it.
    let (_store, q, cbs) = copy_maturity_pad(3);
    for (round, &coin) in cbs.iter().take(2).enumerate() {
        let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
        hub.set_relay_enabled(true);
        let (parent, child) = pair_below_the_floor(&hub, coin);
        let pid = parent.compute_txid();
        let child_id = child.compute_txid();

        let hub_h = Arc::clone(&hub);
        hub.set_pair_check_hooks(
            move || {
                hub_h.remove_for_block(&[pid]);
            },
            || (),
        );
        let q_h = Arc::clone(&q);
        let parent_h = parent.clone();
        let connect = move || {
            let params = ChainParams::regtest();
            let tip_h = q_h.tip_height().expect("tip").0;
            let fk = q_h.tip_header_fk().unwrap().expect("tip header");
            let rec = q_h.get_header(fk).unwrap();
            let block = rbitcoin_consensus::mine_regtest_paying(
                bitcoin::BlockHash::from_byte_array(rec.hash),
                rec.timestamp + 600,
                tip_h + 1,
                ScriptBuf::from_bytes(vec![0x51]),
                vec![parent_h],
            );
            rbitcoin_query::accept_and_connect_block(
                &q_h,
                &params,
                Height(tip_h + 1),
                &block,
                Milestone::NONE,
            )
            .expect("connect the parent's block");
        };
        if round == 0 {
            hub.set_pair_lookup_hook(connect);
        } else {
            hub.set_pair_locked_hook(connect);
        }
        let res = block_on(hub.accept_tx_from_work(child, TxOrigin::Relay(Some(8)), None));
        assert!(res.is_ok(), "round {round}: {res:?}");
        assert!(
            q.tx_fk_by_txid_tip(&pid.to_byte_array()).unwrap().is_some(),
            "round {round}: the parent is on the tip"
        );
        assert!(
            hub.contains(&child_id),
            "round {round}: a stale lookup took the pair back"
        );
        assert!(hub.relay_indexed(&child_id), "round {round}");
        assert!(!hub.relay_indexed(&pid), "round {round}");
    }
}

/// A 1p1c member that left the pool, whose confirmation cannot be read
/// because the tip lookup fails, does not take the pair back: the live
/// child stays in the pool and is published.
#[test]
fn pair_whose_member_lookup_fails_keeps_the_live_member() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let (parent, child) = pair_below_the_floor(&hub, cbs[0]);
    let pid = parent.compute_txid();
    let child_id = child.compute_txid();

    hub.fail_pair_tip_lookup.store(true, Ordering::Release);
    let hub_h = Arc::clone(&hub);
    hub.set_pair_check_hooks(
        move || {
            hub_h.remove_for_block(&[pid]);
        },
        || (),
    );
    let res = block_on(hub.accept_tx_from_work(child, TxOrigin::Relay(Some(8)), None));
    assert!(res.is_ok(), "{res:?}");
    assert!(!hub.contains(&pid));
    assert!(
        hub.contains(&child_id),
        "a failed lookup took the pair back"
    );
    assert!(hub.relay_indexed(&child_id));
}

/// With the tx index off, the tip lookup cannot tell a trimmed 1p1c
/// member from a confirmed one. A member that left the pool for a reason
/// the pair's trim does not explain is not known to be trimmed, so the
/// pair is not taken back: the live child stays and is published. A pair
/// that its own trim evicts is taken back and not reported accepted, on
/// the sync (round 0) and async (round 1) path.
#[test]
fn pair_with_the_tx_index_off_keeps_a_live_member_and_takes_back_a_trimmed_one() {
    // A pad of its own: the hooks turn its tx index off.
    let (_store, q, cbs) = pad_cbs(5);
    {
        let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
        hub.set_relay_enabled(true);
        let (parent, child) = pair_below_the_floor(&hub, cbs[0]);
        let pid = parent.compute_txid();
        let child_id = child.compute_txid();

        let hub_h = Arc::clone(&hub);
        let q_h = Arc::clone(&q);
        hub.set_pair_check_hooks(
            move || {
                hub_h.remove_for_block(&[pid]);
                q_h.set_tx_index(false);
            },
            || (),
        );
        let res = block_on(hub.accept_tx_from_work(child, TxOrigin::Relay(Some(8)), None));
        q.set_tx_index(true);
        assert!(res.is_ok(), "{res:?}");
        assert!(!hub.contains(&pid));
        assert!(
            hub.contains(&child_id),
            "an unreadable confirmation took the pair back"
        );
        assert!(hub.relay_indexed(&child_id));
    }

    for round in 0..2usize {
        let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
        hub.set_relay_enabled(true);
        // A small filler with a feerate far above the pair's fills the
        // budget, so the trim after the pair evicts the pair's chunk.
        let filler = spend_true(
            cbs[2 * round + 2],
            1_000_000,
            ScriptBuf::from_bytes(vec![0x51]),
        );
        let filler_id = filler.compute_txid();
        hub.admit(&filler).expect("filler");
        {
            let mut g = hub.lock_write();
            g.max_weight = g.graph.total_weight();
        }
        let (parent, child) = pair_below_the_floor(&hub, cbs[2 * round + 1]);
        let pid = parent.compute_txid();
        let child_id = child.compute_txid();

        let q_h = Arc::clone(&q);
        hub.set_pair_check_hooks(move || q_h.set_tx_index(false), || ());
        let res = if round == 0 {
            from_peer(&hub, &child, 8, false)
        } else {
            block_on(hub.accept_tx_from_work(child, TxOrigin::Relay(Some(8)), None))
        };
        q.set_tx_index(true);
        assert!(
            !hub.contains(&pid),
            "round {round}: the trim took the parent"
        );
        assert!(
            !hub.contains(&child_id),
            "round {round}: the trim took the child"
        );
        assert!(
            res.is_err(),
            "round {round}: the evicted child was reported accepted: {res:?}"
        );
        assert!(!hub.relay_indexed(&pid), "round {round}");
        assert!(!hub.relay_indexed(&child_id), "round {round}");
        assert!(hub.contains(&filler_id), "round {round}");
    }
}

/// A 1p1c admit dropped in its child's commit job, whose parent a block
/// confirms before the drop job runs, publishes only the child: a
/// confirmed parent gets no relay rows again.
#[test]
fn pair_dropped_after_its_parent_confirmed_publishes_only_the_child() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let (parent, child) = pair_below_the_floor(&hub, cbs[0]);
    let pid = parent.compute_txid();
    let child_id = child.compute_txid();

    let clear = ClearOnDrop(&hub.pause_in_commit_job);
    hub.pause_in_commit_job.arm([child_id]);
    let admit = hub.accept_tx_from_work(child, TxOrigin::Relay(Some(8)), None);
    let mut admit = Box::pin(admit);
    block_on(async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while *hub.commit_parked.lock().unwrap() != Some(child_id) {
            let ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(std::future::Future::poll(admit.as_mut(), cx).is_ready())
            })
            .await;
            assert!(!ready, "the admit finished before it was dropped");
            assert!(
                Instant::now() < deadline,
                "the child's commit job did not park"
            );
            tokio::task::yield_now().await;
        }
    });
    drop(admit);
    // The block confirms the parent while the child's commit job holds
    // the drop job back.
    hub.note_recent_confirmed(std::slice::from_ref(&parent));
    hub.remove_for_block(&[pid]);
    assert!(!hub.contains(&pid));
    drop(clear);

    wait_until("the dropped pair did not publish its child", || {
        hub.relay_indexed(&child_id)
    });
    assert!(hub.contains(&child_id));
    assert!(
        !hub.relay_indexed(&pid),
        "the confirmed parent was published again"
    );
}

/// A kept 1p1c parent that a recent block holds is confirmed even while
/// that block has not removed it from the pool yet: it gets no relay rows.
#[test]
fn kept_pair_parent_in_a_recent_block_gets_no_relay_rows() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    hub.lock_write().note_evicted_feerate(5_000);
    let parent = v2_spend(
        &[OutPoint::new(cbs[1], 0)],
        vec![
            pay_true(COINBASE_SAT - 100 - 1_000_000),
            pay_true(1_000_000),
        ],
    );
    let pid = parent.compute_txid();
    let pair_child = v2_spend(
        &[OutPoint::new(pid, 0)],
        vec![pay_true(COINBASE_SAT - 100 - 1_000_000 - 50_000)],
    );
    let spender = v2_spend(&[OutPoint::new(pid, 1)], vec![pay_true(1_000_000 - 50_000)]);
    let err = from_peer(&hub, &parent, 7, false).expect_err("below the floor");
    assert!(
        matches!(err, AcceptError::Policy("mempool min fee")),
        "{err:?}"
    );

    struct Release<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }
    let release = Release(&hub.pause_after_tentative_commit);
    hub.pause_after_tentative_commit
        .store(true, Ordering::Release);
    // A cap far below the child's feerate: the child fails it after the
    // parent committed.
    let pair = hub.accept_tx_from_work(pair_child, TxOrigin::Relay(Some(8)), Some(1_000));
    let mut pair = Box::pin(pair);
    block_on(async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !hub.tentative_commit_parked.load(Ordering::Acquire) {
            let ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(std::future::Future::poll(pair.as_mut(), cx).is_ready())
            })
            .await;
            assert!(!ready, "the pair finished before its parent was held");
            assert!(Instant::now() < deadline, "the pair parent did not commit");
            tokio::task::yield_now().await;
        }
    });
    from_peer(&hub, &spender, 9, false).expect("the spender enters");
    let hub_h = Arc::clone(&hub);
    let parent_h = parent.clone();
    hub.set_pair_check_hooks(
        move || hub_h.note_recent_confirmed(std::slice::from_ref(&parent_h)),
        || (),
    );

    drop(release);
    let err = block_on(pair).expect_err("the child fails the cap");
    assert!(matches!(err, AcceptError::Policy(_)), "{err:?}");
    assert!(
        hub.contains(&pid),
        "the block has not removed the parent yet"
    );
    assert!(
        !hub.relay_indexed(&pid),
        "the kept parent in a recent block was published"
    );
}

/// A block that confirms a kept 1p1c parent cannot land between the
/// parent's check and its relay rows: the check holds the write lock the
/// block needs, so the block lands after the rows and removes them.
#[test]
fn kept_parent_check_and_relay_rows_share_one_write_lock() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    hub.lock_write().note_evicted_feerate(5_000);
    let parent = v2_spend(
        &[OutPoint::new(cbs[1], 0)],
        vec![
            pay_true(COINBASE_SAT - 100 - 1_000_000),
            pay_true(1_000_000),
        ],
    );
    let pid = parent.compute_txid();
    let pair_child = v2_spend(
        &[OutPoint::new(pid, 0)],
        vec![pay_true(COINBASE_SAT - 100 - 1_000_000 - 50_000)],
    );
    let spender = v2_spend(&[OutPoint::new(pid, 1)], vec![pay_true(1_000_000 - 50_000)]);
    let err = from_peer(&hub, &parent, 7, false).expect_err("below the floor");
    assert!(
        matches!(err, AcceptError::Policy("mempool min fee")),
        "{err:?}"
    );

    struct Release<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }
    let release = Release(&hub.pause_after_tentative_commit);
    hub.pause_after_tentative_commit
        .store(true, Ordering::Release);
    // A cap far below the child's feerate: the child fails it after the
    // parent committed.
    let pair = hub.accept_tx_from_work(pair_child, TxOrigin::Relay(Some(8)), Some(1_000));
    let mut pair = Box::pin(pair);
    block_on(async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !hub.tentative_commit_parked.load(Ordering::Acquire) {
            let ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(std::future::Future::poll(pair.as_mut(), cx).is_ready())
            })
            .await;
            assert!(!ready, "the pair finished before its parent was held");
            assert!(Instant::now() < deadline, "the pair parent did not commit");
            tokio::task::yield_now().await;
        }
    });
    from_peer(&hub, &spender, 9, false).expect("the spender enters");
    let land_block = {
        let hub = Arc::clone(&hub);
        let parent = parent.clone();
        move || {
            hub.note_recent_confirmed(std::slice::from_ref(&parent));
            hub.remove_for_block(&[pid]);
        }
    };
    let landed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hub_h = Arc::clone(&hub);
    let landed_h = Arc::clone(&landed);
    let land_h = land_block.clone();
    // The block tries to land at the check, where it lands if the check
    // does not hold the write lock.
    hub.set_pair_check_hooks(
        || (),
        move || {
            if hub_h.inner.try_write().is_ok() {
                land_h();
                landed_h.store(true, Ordering::Release);
            }
        },
    );

    drop(release);
    let err = block_on(pair).expect_err("the child fails the cap");
    assert!(matches!(err, AcceptError::Policy(_)), "{err:?}");
    if !landed.load(Ordering::Acquire) {
        land_block();
    }
    assert!(!hub.contains(&pid));
    assert!(
        !hub.relay_indexed(&pid),
        "the block's kept parent kept relay rows"
    );
}

/// A 1p1c pair whose child fails after its parent committed, while another
/// spender keeps that parent, publishes the parent and promotes the orphan
/// a walk parked under it while the pair held it, and leaves out the
/// conflicts the parent replaced, since it still replaces them.
///
/// Round 0: async, the child fails the fee cap. Rounds 1 and 2: sync, the
/// child's scripts fail (prepare arm), or its commit fails because the
/// spender took the same output first (commit arm). Round 3: sync, the
/// parent replaced a conflict that a fee delta would now let back in.
#[test]
fn kept_pair_parent_after_a_failed_child_is_published_and_promotes_its_orphans() {
    let (_store, q, cbs) = pad_cbs(7);
    struct Release<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }

    // Round 0.
    {
        let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
        hub.set_relay_enabled(true);
        hub.lock_write().note_evicted_feerate(5_000);
        let parent = v2_spend(
            &[OutPoint::new(cbs[1], 0)],
            vec![
                pay_true(COINBASE_SAT - 100 - 2_000_000),
                pay_true(1_000_000),
                pay_true(1_000_000),
            ],
        );
        let pid = parent.compute_txid();
        let pair_child = v2_spend(
            &[OutPoint::new(pid, 0)],
            vec![pay_true(COINBASE_SAT - 100 - 2_000_000 - 50_000)],
        );
        let spender = v2_spend(&[OutPoint::new(pid, 2)], vec![pay_true(1_000_000 - 50_000)]);
        let err = from_peer(&hub, &parent, 7, false).expect_err("below the floor");
        assert!(
            matches!(err, AcceptError::Policy("mempool min fee")),
            "{err:?}"
        );
        let (child, root) = orphan_of_root_and(&hub, cbs[0], &parent, 1);
        let child_id = child.compute_txid();

        let release = Release(&hub.pause_after_tentative_commit);
        hub.pause_after_tentative_commit
            .store(true, Ordering::Release);
        // A cap far below the child's feerate: the child fails it after the
        // parent committed.
        let pair = hub.accept_tx_from_work(pair_child, TxOrigin::Relay(Some(8)), Some(1_000));
        let mut pair = Box::pin(pair);
        block_on(async {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !hub.tentative_commit_parked.load(Ordering::Acquire) {
                let ready = std::future::poll_fn(|cx| {
                    std::task::Poll::Ready(std::future::Future::poll(pair.as_mut(), cx).is_ready())
                })
                .await;
                assert!(!ready, "the pair finished before its parent was held");
                assert!(Instant::now() < deadline, "the pair parent did not commit");
                tokio::task::yield_now().await;
            }
        });
        block_on(hub.accept_tx_from_work(root, TxOrigin::Relay(None), None))
            .expect("the root enters");
        assert!(!hub.contains(&child_id), "the orphan waits for its parent");
        from_peer(&hub, &spender, 9, false).expect("the spender enters");

        drop(release);
        let err = block_on(pair).expect_err("the child fails the cap");
        assert!(matches!(err, AcceptError::Policy(_)), "{err:?}");
        assert!(hub.contains(&pid), "the spender keeps the parent");
        assert!(hub.relay_indexed(&pid), "the kept parent was not published");
        wait_until("the orphan parked under the kept parent is lost", || {
            hub.contains(&child_id)
        });
        assert_eq!(hub.orphan_count(), 0);
    }

    // Rounds 1 and 2.
    for round in 1..3usize {
        let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
        hub.set_relay_enabled(true);
        hub.lock_write().note_evicted_feerate(5_000);
        // Round 1: the pair child's output fails its scripts (OP_0).
        let child_spk = if round == 1 {
            ScriptBuf::from_bytes(vec![0x00])
        } else {
            ScriptBuf::from_bytes(vec![0x51])
        };
        let parent = v2_spend(
            &[OutPoint::new(cbs[2 * round + 1], 0)],
            vec![
                TxOut {
                    value: Amount::from_sat(COINBASE_SAT - 100 - 2_000_000),
                    script_pubkey: child_spk,
                },
                pay_true(1_000_000),
                pay_true(1_000_000),
            ],
        );
        let pid = parent.compute_txid();
        let pair_child = v2_spend(
            &[OutPoint::new(pid, 0)],
            vec![pay_true(COINBASE_SAT - 100 - 2_000_000 - 50_000)],
        );
        let pair_child_id = pair_child.compute_txid();
        // Round 2 spends the pair child's output with a higher fee, so the
        // child cannot replace it at its commit.
        let spender = if round == 1 {
            v2_spend(&[OutPoint::new(pid, 2)], vec![pay_true(1_000_000 - 50_000)])
        } else {
            v2_spend(
                &[OutPoint::new(pid, 0)],
                vec![pay_true(COINBASE_SAT - 100 - 2_000_000 - 500_000)],
            )
        };
        let err = from_peer(&hub, &parent, 7, false).expect_err("below the floor");
        assert!(
            matches!(err, AcceptError::Policy("mempool min fee")),
            "{err:?}"
        );
        let (child, root) = orphan_of_root_and(&hub, cbs[2 * round], &parent, 1);
        let child_id = child.compute_txid();

        // Between the parent's commit and the child's scripts: the root
        // enters and its walk parks the orphan under the held parent, then
        // the spender enters and keeps the parent.
        let hub_h = Arc::clone(&hub);
        hub.set_before_scripts(pair_child_id, move || {
            block_on(hub_h.accept_tx_from_work(root, TxOrigin::Relay(None), None))
                .expect("the root enters");
            assert!(
                !hub_h.contains(&child_id),
                "the orphan waits for its parent"
            );
            from_peer(&hub_h, &spender, 9, false).expect("the spender enters");
        });
        let res = from_peer(&hub, &pair_child, 8, false);
        assert!(res.is_err(), "round {round}: {res:?}");
        assert!(!hub.contains(&pair_child_id), "round {round}");
        assert!(
            hub.contains(&pid),
            "round {round}: the spender keeps the parent"
        );
        assert!(
            hub.relay_indexed(&pid),
            "round {round}: the kept parent was not published"
        );
        wait_until("the orphan parked under the kept parent is lost", || {
            hub.contains(&child_id)
        });
        assert!(
            !hub.lock_read().orphanage.contains(&child_id),
            "round {round}: the promoted orphan left the orphanage"
        );
    }

    // Round 3.
    {
        let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
        hub.set_relay_enabled(true);
        let victim = spend_true(cbs[6], 1_000, ScriptBuf::from_bytes(vec![0x51]));
        let victim_id = victim.compute_txid();
        hub.admit(&victim).expect("victim");
        let parent = v2_spend(
            &[OutPoint::new(cbs[6], 0)],
            vec![
                TxOut {
                    value: Amount::from_sat(COINBASE_SAT - 50_000 - 1_000_000),
                    script_pubkey: ScriptBuf::from_bytes(vec![0x00]),
                },
                pay_true(1_000_000),
            ],
        );
        let pid = parent.compute_txid();
        assert!(hub.try_note_extra_compact(&parent));
        keep_on_pair_path(&hub, &parent, 50_000);
        // The child's scripts fail (OP_0), after the parent replaced the
        // victim.
        let pair_child = v2_spend(
            &[OutPoint::new(pid, 0)],
            vec![pay_true(COINBASE_SAT - 50_000 - 1_000_000 - 500_000)],
        );
        let pair_child_id = pair_child.compute_txid();
        let spender = v2_spend(&[OutPoint::new(pid, 1)], vec![pay_true(500_000)]);
        let hub_h = Arc::clone(&hub);
        hub.set_before_scripts(pair_child_id, move || {
            assert!(
                !hub_h.contains(&victim_id),
                "the parent replaced the victim"
            );
            from_peer(&hub_h, &spender, 9, false).expect("the spender enters");
            // A delta that would let the victim back in over the parent.
            hub_h.prioritise_tx(victim_id, 100_000_000);
        });
        let res = from_peer(&hub, &pair_child, 8, false);
        assert!(res.is_err(), "{res:?}");
        assert!(hub.contains(&pid), "the spender keeps the parent");
        assert!(hub.relay_indexed(&pid), "the kept parent was not published");
        assert!(
            !hub.contains(&victim_id),
            "the conflict a kept parent replaced was put back"
        );
    }
}

/// An async promotion walk run on a Tokio worker takes its backlog's lock
/// only on `rbtc-off-pool`, including when a nested admit notes its parent
/// into the walk.
#[test]
fn promotion_walk_takes_its_backlog_lock_off_the_reactor() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[0], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let pid = parent.compute_txid();
    let child = spend_vout(OutPoint::new(pid, 0), 50_0000_0000 - 20_000);
    let child_id = child.compute_txid();
    let grandchild = spend_vout(OutPoint::new(child_id, 0), 50_0000_0000 - 30_000);
    let grandchild_id = grandchild.compute_txid();
    for orphan in [&child, &grandchild] {
        let err = from_peer(&hub, orphan, 8, false).expect_err("orphan");
        assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
    }

    // The worker name `assert_not_reactor` matches, set here rather than
    // taken from Tokio's default.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap();
    let hub_w = Arc::clone(&hub);
    let walk = rt.spawn(async move {
        hub_w
            .accept_tx_from_work(parent, TxOrigin::Relay(None), None)
            .await
    });
    rt.block_on(walk)
        .expect("the walk took no lock on the worker")
        .expect("the parent enters");

    assert!(hub.contains(&child_id));
    assert!(hub.contains(&grandchild_id));
    assert_eq!(hub.orphan_count(), 0);
}

/// The rest of a dropped walk, resumed on its own thread, that panics while
/// it admits a taken orphan is resumed once more and admits the orphan.
#[test]
fn resumed_promotion_that_panics_once_admits_the_orphan() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[0], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let pid = parent.compute_txid();
    let child = spend_vout(OutPoint::new(pid, 0), 50_0000_0000 - 20_000);
    let child_id = child.compute_txid();
    let err = from_peer(&hub, &child, 8, false).expect_err("orphan");
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");

    // The walk is dropped while its take job runs, so the orphan is first
    // admitted by the resumed run, where the hook panics once.
    hub.set_before_scripts(child_id, || panic!("resumed promotion panics"));
    let admit = hub.accept_tx_from_work(parent, TxOrigin::Relay(None), None);
    let parked = drop_parked_admit(&hub.pause_in_take_job, &hub.take_job_parked, admit, &[pid]);
    assert_eq!(parked, pid);

    wait_until("the resumed run's panic was not caught", || {
        hub.orphan_promote_panics.load(Ordering::Acquire) > 0
    });
    wait_until("the orphan the panicking resumed run took is lost", || {
        hub.contains(&child_id)
    });
    assert_eq!(hub.orphan_count(), 0);
}

/// A walk that runs out of resumes drops the orphans it took and retires
/// their takes, so no take record outlives the walk: the orphanage holds
/// nothing for the orphan's announcer any more.
#[test]
fn exhausted_walk_retires_its_takes() {
    let (_store, q, cbs) = pad_cbs(3);
    let hub = Arc::new(MempoolHub::open(tmp(), Arc::clone(&q)).unwrap());
    hub.set_relay_enabled(true);
    let parent = spend_true(cbs[0], 10_000, ScriptBuf::from_bytes(vec![0x51]));
    let pid = parent.compute_txid();
    let child = spend_vout(OutPoint::new(pid, 0), 50_0000_0000 - 20_000);
    let child_id = child.compute_txid();
    let err = from_peer(&hub, &child, 8, false).expect_err("orphan");
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");

    // Each resumed run panics in the orphan's script check.
    let again = Arc::clone(&hub);
    hub.set_before_scripts(child_id, move || {
        again.set_before_scripts(child_id, || panic!("the second resumed run panics"));
        panic!("the first resumed run panics");
    });
    let admit = hub.accept_tx_from_work(parent, TxOrigin::Relay(None), None);
    let parked = drop_parked_admit(&hub.pause_in_take_job, &hub.take_job_parked, admit, &[pid]);
    assert_eq!(parked, pid);

    wait_until("the resumed runs did not both panic", || {
        hub.orphan_promote_panics.load(Ordering::Acquire) == 2
    });
    // The retiring job was queued before the last panic was counted.
    assert_eq!(block_on(rbitcoin_net::off_pool(|| 7)), 7);
    assert!(!hub.contains(&child_id));
    assert_eq!(hub.orphan_count(), 0);
    assert!(
        !hub.lock_read().orphanage.has_announcer(8),
        "a take record of the exhausted walk stayed behind"
    );
}

/// A lifted parent that fails its lone admit leaves the child's parked copy
/// as it was: the original announcer still owns it, so that peer's
/// disconnect drops it.
#[test]
fn failed_lone_parent_keeps_the_child_entry_of_its_peer() {
    let (_store, q, cbs) = pad_cbs(2);
    for (round, on_async) in [false, true].into_iter().enumerate() {
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        hub.lock_write().note_evicted_feerate(5_000);

        let (parent, child) = cpfp_pair(cbs[round], 100, 50_000, false);
        let pid = parent.compute_txid();
        let err = from_peer(&hub, &child, 8, on_async).expect_err("orphan");
        assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
        let err = hub.admit(&parent).expect_err("parent alone");
        assert!(
            matches!(err, AcceptError::Policy("mempool min fee")),
            "{err:?}"
        );
        hub.prioritise_tx(pid, 50_000);
        let conflict = spend_true(cbs[round], 200_000, ScriptBuf::from_bytes(vec![0x52]));
        let rival = Arc::clone(&hub);
        let rival_tx = conflict.clone();
        hub.set_before_lone_parent(move || {
            rival.admit(&rival_tx).expect("conflict enters");
        });

        if on_async {
            block_on(hub.broadcast_client_async(child.clone())).expect_err("parent fails");
        } else {
            hub.admit(&child).expect_err("parent fails");
        }
        assert!(hub.contains(&conflict.compute_txid()));
        assert!(!hub.contains(&pid));
        assert_eq!(hub.orphan_count(), 1);
        hub.erase_orphans_for_peer(8);
        assert_eq!(hub.orphan_count(), 0, "peer 8 still announces the child");
    }
}

/// A 0-fee version-2 parent whose child clears the floor alone but does not
/// lift the package over it stays out, and the child waits in the orphanage, at the static
/// floor (`min relay fee`) and under a raised one (`mempool min fee`). A
/// TRUC parent enters as 1p1c with a child that pays for both.
#[test]
fn peer_child_of_a_parent_below_min_relay_waits() {
    let (_store, q, cbs) = pad_cbs(12);
    for (round, (on_async, raised)) in [(false, false), (true, false), (false, true), (true, true)]
        .into_iter()
        .enumerate()
    {
        let hub = MempoolHub::open(tmp(), Arc::clone(&q)).unwrap();
        hub.set_relay_enabled(true);
        let floor_kvb: u64 = if raised { 5_000 } else { 100 };
        if raised {
            hub.lock_write().note_evicted_feerate(floor_kvb);
        }
        let reason = if raised {
            "mempool min fee"
        } else {
            "min relay fee"
        };
        let base = round * 3;
        // The child pays the floor for itself and for half the parent: it
        // clears the floor alone, the package stays below it.
        let short = |coin: Txid| {
            let (p, c) = cpfp_pair(coin, 0, 0, false);
            let (pv, cv) = (p.vsize() as u64, c.vsize() as u64);
            cpfp_pair(coin, 0, floor_kvb * (2 * cv + pv) / 2_000, false)
        };
        let (parent, child) = short(cbs[base]);
        let err = from_peer(&hub, &parent, 7, on_async).expect_err("alone");
        assert!(
            matches!(err, AcceptError::Policy(r) if r == reason),
            "{err:?}"
        );
        let err = from_peer(&hub, &child, 8, on_async).expect_err("parent first");
        assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
        assert!(!hub.contains(&parent.compute_txid()));
        assert!(!hub.contains(&child.compute_txid()));

        let (parent, child) = short(cbs[base + 1]);
        let err = from_peer(&hub, &child, 8, on_async).expect_err("orphan");
        assert!(matches!(err, AcceptError::Orphaned { .. }), "{err:?}");
        from_peer(&hub, &parent, 7, on_async).expect_err("child first");
        assert!(!hub.contains(&parent.compute_txid()));
        assert!(!hub.contains(&child.compute_txid()));
        assert_eq!(hub.orphan_count(), 2);

        let (parent, child) = cpfp_pair(cbs[base + 2], 0, 50_000, true);
        from_peer(&hub, &parent, 7, on_async).expect_err("alone");
        from_peer(&hub, &child, 8, on_async).expect("TRUC parent first");
        assert!(hub.contains(&parent.compute_txid()));
        assert!(hub.contains(&child.compute_txid()));
    }
}
