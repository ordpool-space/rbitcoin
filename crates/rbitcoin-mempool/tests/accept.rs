use bitcoin::absolute::LockTime;
use bitcoin::hashes::Hash;
use bitcoin::transaction::Version;
use bitcoin::{Amount, ScriptBuf, Sequence, TxIn, Witness};
use bitcoin::{OutPoint, Transaction, TxOut, Txid};
use rbitcoin_consensus::policy::{self};
use rbitcoin_mempool::accept::*;
use rbitcoin_mempool::error::MempoolError;
use rbitcoin_mempool::graph::{MAX_CLUSTER_COUNT, MAX_CLUSTER_VSIZE, MAX_CLUSTER_WEIGHT};
use rbitcoin_mempool::{Removal, RemovalReason};
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

fn tmp_dir() -> rbitcoin_store::testutil::TempDir {
    rbitcoin_store::testutil::TempDir::labeled("mempool-accept").unwrap()
}

/// Tip high enough that maturity/finality/BIP68 do not block normal test txs.
const TIP_OK: ChainTipCtx = ChainTipCtx {
    height: 1_000_000,
    mtp: u32::MAX,
};

const BLOCK: Removal = Removal::Committed(RemovalReason::Block);

fn coin(txout: TxOut) -> Coin {
    Coin {
        txout,
        // Height 0 is the genesis coinbase. A resolved non-coinbase is later.
        create_height: 1,
        create_mtp: 0,
        is_coinbase: false,
        create_fk: None,
    }
}

fn chain_utxo(value: u64) -> (OutPoint, TxOut, MapUtxoProvider) {
    let op = OutPoint {
        txid: Txid::from_byte_array([0xab; 32]),
        vout: 0,
    };
    let txout = rbitcoin_consensus::testutil::op_true_out(value);
    let mut map = HashMap::new();
    map.insert(op, coin(txout.clone()));
    (op, txout, MapUtxoProvider { map })
}

/// Several chain coins in one map. `chain_utxo` always uses vout 0, so a
/// second call is the same outpoint.
fn chain_coins(values: &[u64]) -> (Vec<OutPoint>, MapUtxoProvider) {
    let mut map = HashMap::new();
    let mut ops = Vec::with_capacity(values.len());
    for (i, &value) in values.iter().enumerate() {
        let op = OutPoint {
            txid: Txid::from_byte_array([0xab; 32]),
            vout: i as u32,
        };
        let txout = rbitcoin_consensus::testutil::op_true_out(value);
        map.insert(op, coin(txout));
        ops.push(op);
    }
    (ops, MapUtxoProvider { map })
}

fn custom_coin(value: u64, create_height: u32, create_mtp: u32, is_coinbase: bool) -> Coin {
    Coin {
        txout: rbitcoin_consensus::testutil::op_true_out(value),
        create_height,
        create_mtp,
        is_coinbase,
        create_fk: None,
    }
}

fn prepare_opts(report_orphans: bool) -> PrepareOpts {
    PrepareOpts {
        fee_delta: 0,
        report_orphans,
        min_relay: None,
        waive: false,
        sibling_eviction: SiblingEviction::Off,
        tested: None,
        allow_replacement: true,
    }
}

/// Finding 011: absolute nLockTime finality (checked before parent lookup),
/// coinbase maturity, and Core's ordering of BIP68 before coinbase maturity.
#[test]
fn finality_coinbase_maturity_and_bip68_ordering() {
    let dir = tmp_dir();
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

    // Non-final height lock: need block_height > 500; tip 100 -> next 101 fails, tip 500 -> 501 ok.
    let (op, _, utxos) = chain_utxo(100_000);
    let mut tx = spend_tx(op, 99_000);
    tx.lock_time = LockTime::from_height(500).unwrap();
    tx.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    let err = mp
        .accept_tx(
            &tx,
            &utxos,
            ChainTipCtx {
                height: 100,
                mtp: u32::MAX,
            },
        )
        .unwrap_err();
    assert!(matches!(err, AcceptError::NotFinal), "got {err}");
    mp.accept_tx(
        &tx,
        &utxos,
        ChainTipCtx {
            height: 500,
            mtp: u32::MAX,
        },
    )
    .expect("final at tip 500");

    // Non-final tx with unknown parent is refused as NotFinal before input lookup (not orphan).
    let unknown = OutPoint {
        txid: Txid::from_byte_array([0x33; 32]),
        vout: 0,
    };
    let mut non_final_unknown = spend_tx(unknown, 49_000);
    non_final_unknown.lock_time = LockTime::from_height(1_000).unwrap();
    let empty_utxos = MapUtxoProvider {
        map: HashMap::new(),
    };
    let err = mp
        .accept_tx(
            &non_final_unknown,
            &empty_utxos,
            ChainTipCtx {
                height: 20,
                mtp: 1_000_000,
            },
        )
        .unwrap_err();
    assert!(matches!(err, AcceptError::NotFinal), "got {err}");

    // Immature coinbase rejected at tip 100 (create 50, need 150), mature at tip 149 (next 150).
    let cb_op = OutPoint {
        txid: Txid::from_byte_array([0x11; 32]),
        vout: 0,
    };
    let cb_utxos = MapUtxoProvider {
        map: HashMap::from([(cb_op, custom_coin(50_0000_0000, 50, 0, true))]),
    };
    let cb_tx = spend_tx(cb_op, 49_0000_0000);
    let err = mp
        .accept_tx(
            &cb_tx,
            &cb_utxos,
            ChainTipCtx {
                height: 100,
                mtp: u32::MAX,
            },
        )
        .unwrap_err();
    assert!(matches!(err, AcceptError::ImmatureCoinbase), "got {err}");
    mp.accept_tx(
        &cb_tx,
        &cb_utxos,
        ChainTipCtx {
            height: 149,
            mtp: u32::MAX,
        },
    )
    .expect("mature at tip 149 (next=150)");

    // Core asks BIP68 before coinbase maturity: failing both reports NonBip68Final.
    let both_op = OutPoint {
        txid: Txid::from_byte_array([0x44; 32]),
        vout: 0,
    };
    let both_utxos = MapUtxoProvider {
        map: HashMap::from([(both_op, custom_coin(50_000, 10, 1_000_000, true))]),
    };
    let mut both_tx = spend_tx(both_op, 49_000);
    both_tx.input[0].sequence = Sequence::from_consensus(50);
    let err = mp
        .accept_tx(
            &both_tx,
            &both_utxos,
            ChainTipCtx {
                height: 20,
                mtp: 1_000_000,
            },
        )
        .unwrap_err();
    assert!(matches!(err, AcceptError::NonBip68Final), "got {err}");
}

/// BIP68 time-lock uses `create_mtp`, a disabled sequence on one input does not
/// skip a relative lock on another, and a lowered `-minrelaytxfee` sets the
/// advertised floor until eviction raises the rolling floor above it.
#[test]
fn bip68_time_lock_and_min_relay_floor() {
    let dir = tmp_dir();
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let tip_early = ChainTipCtx {
        height: 20,
        mtp: 1_001_000,
    };
    let tip_late = ChainTipCtx {
        height: 20,
        mtp: 1_002_000,
    };

    // Single-input time-type relative lock of 2 units (2 << 9 = 1024s).
    let op = OutPoint {
        txid: Txid::from_byte_array([0x22; 32]),
        vout: 0,
    };
    let utxos = MapUtxoProvider {
        map: HashMap::from([(op, custom_coin(50_000, 10, 1_000_000, false))]),
    };
    let mut tx = spend_tx(op, 49_000);
    tx.version = Version::TWO;
    tx.input[0].sequence = Sequence::from_consensus((1 << 22) | 2);
    let err = mp.accept_tx(&tx, &utxos, tip_early).unwrap_err();
    assert!(matches!(err, AcceptError::NonBip68Final), "got {err}");
    mp.accept_tx(&tx, &utxos, tip_late)
        .expect("time lock satisfied");

    // Disabled sequence on input 0 does not skip relative lock on input 1.
    let open = OutPoint {
        txid: Txid::from_byte_array([0x31; 32]),
        vout: 0,
    };
    let locked = OutPoint {
        txid: Txid::from_byte_array([0x32; 32]),
        vout: 0,
    };
    let utxos2 = MapUtxoProvider {
        map: HashMap::from([
            (open, custom_coin(50_000, 10, 1_000_000, false)),
            (locked, custom_coin(50_000, 10, 1_000_000, false)),
        ]),
    };
    let mut multi = spend_tx(open, 90_000);
    multi.version = Version::TWO;
    multi.input[0].sequence = Sequence::MAX;
    multi.input.push(rbitcoin_consensus::testutil::tx_in_out(
        locked,
        Sequence::from_consensus((1 << 22) | 2),
    ));
    let err = mp.accept_tx(&multi, &utxos2, tip_early).unwrap_err();
    assert!(matches!(err, AcceptError::NonBip68Final), "got {err}");
    mp.accept_tx(&multi, &utxos2, tip_late)
        .expect("the locking input is final at this median");

    // Rolling floor starts at configured minimum, lowers with minrelay, stays raised after eviction.
    assert_eq!(
        mp.mempool_min_fee_sat_kvb(),
        policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB
    );
    mp.set_min_relay_sat_kvb(10);
    assert_eq!(mp.mempool_min_fee_sat_kvb(), 10);
    mp.rolling_min_sat_kvb = 5_000;
    mp.set_min_relay_sat_kvb(10);
    assert_eq!(mp.mempool_min_fee_sat_kvb(), 5_000);
}

#[test]
fn mempool_under_pressure() {
    assert_eq!(decayed_relay_floor(5_000, 100, 0), 5_000);
    assert_eq!(
        decayed_relay_floor(5_000, 100, ROLLING_FEE_HALFLIFE_MS),
        100 + ((5_000 - 100) >> 1)
    );
    assert_eq!(
        relay_floor(100, 5_000, 0, ROLLING_FEE_HALFLIFE_MS, true),
        5_000
    );
    assert_eq!(
        relay_floor(100, 5_000, 0, ROLLING_FEE_HALFLIFE_MS, false),
        100 + ((5_000 - 100) >> 1)
    );
    assert_eq!(
        decayed_relay_floor(5_000, 100, 2 * ROLLING_FEE_HALFLIFE_MS),
        100 + ((5_000 - 100) >> 2)
    );
    assert_eq!(
        decayed_relay_floor(u64::MAX, 100, 63 * ROLLING_FEE_HALFLIFE_MS),
        100
    );
    assert_eq!(ROLLING_FEE_HALFLIFE_MS, 43_200_000);
    assert!(unix_ms() > 1_700_000_000_000);

    let dir = tmp_dir();
    let (op, _, utxos) = chain_utxo(10_000_000);
    let mut mp = ActiveMempool::open_or_create_with_limit(&dir, 800).unwrap();
    let before = mp.mempool_min_fee_sat_kvb();
    assert!(before > policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB);
    for i in 0u8..8 {
        let spend = OutPoint {
            txid: Txid::from_byte_array([i.wrapping_add(1); 32]),
            vout: 0,
        };
        let mut map = HashMap::new();
        map.insert(
            spend,
            coin(rbitcoin_consensus::testutil::op_true_out(100_000)),
        );
        let out = 99_000u64 - u64::from(i) * 100;
        mp.accept_tx(&spend_tx(spend, out), &MapUtxoProvider { map }, TIP_OK)
            .unwrap_or_else(|e| panic!("i={i}: {e}"));
    }
    let after = mp.mempool_min_fee_sat_kvb();
    assert!(
        after > before,
        "eviction must raise the floor above the static bump ({before} -> {after})"
    );
    let probe_op = OutPoint {
        txid: Txid::from_byte_array([0xee; 32]),
        vout: 0,
    };
    let probe = spend_tx(probe_op, 99_000);
    let vsize = bitcoin::Weight::from_wu(probe.weight().to_wu()).to_vbytes_ceil();
    let fee = vsize.saturating_mul(before).div_ceil(1_000);
    let tx = spend_tx(probe_op, 100_000 - fee);
    let mut map = HashMap::new();
    map.insert(
        probe_op,
        coin(rbitcoin_consensus::testutil::op_true_out(100_000)),
    );
    let err = mp
        .accept_tx(&tx, &MapUtxoProvider { map }, TIP_OK)
        .expect_err("same static-bump rate must not re-enter");
    assert!(
        matches!(
            err,
            AcceptError::Policy("mempool min fee") | AcceptError::Policy("min relay fee")
        ),
        "{err}"
    );

    mp.max_weight = mp
        .graph
        .total_weight()
        .saturating_add(policy::MAX_STANDARD_TX_WEIGHT);
    mp.rolling_min_sat_kvb = 5_000;
    mp.rolling_updated_ms = 0;
    mp.min_relay_sat_kvb = 100;
    assert_eq!(
        mp.mempool_min_fee_sat_kvb(),
        100,
        "one more standard tx exactly filling must let the floor decay"
    );
    // The pool refills with cheap txs. The old spike stays decayed.
    let refill = OutPoint {
        txid: Txid::from_byte_array([0xed; 32]),
        vout: 0,
    };
    let coin = coin(rbitcoin_consensus::testutil::op_true_out(100_000));
    let refill_utxos = MapUtxoProvider {
        map: HashMap::from([(refill, coin)]),
    };
    mp.accept_tx(&spend_tx(refill, 99_900), &refill_utxos, TIP_OK)
        .expect("pays the decayed floor");
    assert_eq!(
        mp.mempool_min_fee_sat_kvb(),
        100 + INCREMENTAL_RELAY_FEE_RATE_SAT_PER_KVB,
        "a near-full pool must not bring the decayed spike back"
    );

    mp.max_weight = policy::MAX_STANDARD_TX_WEIGHT.saturating_mul(64);
    // 4001 legacy CHECKSIG × witness scale 4 = 16004, over Core's 16000
    // standard cap. The tx fits the mempool's block-template sigop budget.
    let sigops = rbitcoin_consensus::testutil::tx_v2(
        vec![rbitcoin_consensus::testutil::tx_in_out_rbf(op)],
        vec![rbitcoin_consensus::testutil::tx_out(
            50_000,
            ScriptBuf::from_bytes(vec![0xac; 4_001]),
        )],
    );
    mp.accept_tx(&sigops, &utxos, TIP_OK)
        .expect("16004 sigop cost fits a block");
    assert_eq!(
        mp.graph
            .get(&sigops.compute_txid())
            .map(|entry| entry.sigop_cost),
        Some(16_004)
    );

    mp.set_cluster_limits(Some(50), Some(1));
    let mut wide = spend_tx(op, 9_000_000);
    wide.output[0].script_pubkey = ScriptBuf::from_bytes(vec![0x51; 4_000]);
    let err = mp.accept_tx(&wide, &utxos, TIP_OK).unwrap_err();
    assert!(matches!(err, AcceptError::ClusterTooLarge { .. }), "{err}");

    mp.set_cluster_limits(Some(2), None);
    let tx1 = spend_tx(op, 9_000_000);
    mp.accept_tx(&tx1, &utxos, TIP_OK).unwrap();
    let tx2 = spend_tx(
        OutPoint {
            txid: tx1.compute_txid(),
            vout: 0,
        },
        8_000_000,
    );
    mp.accept_tx(&tx2, &utxos, TIP_OK).unwrap();
    let tx3 = spend_tx(
        OutPoint {
            txid: tx2.compute_txid(),
            vout: 0,
        },
        7_000_000,
    );
    let err = mp.accept_tx(&tx3, &utxos, TIP_OK).unwrap_err();
    assert!(
        matches!(err, AcceptError::ClusterTooLarge { count: 3, .. }),
        "{err}"
    );
}

fn spend_tx(op: OutPoint, out_value: u64) -> Transaction {
    rbitcoin_consensus::testutil::tx_v2(
        vec![rbitcoin_consensus::testutil::tx_in_out_rbf(op)],
        vec![rbitcoin_consensus::testutil::op_true_out(out_value)],
    )
}

#[test]
fn prepare_admit_rejects_bad_outputs_fees_vouts_and_dry_run_conflicts() {
    let dir = tmp_dir();
    let (op, _, utxos) = chain_utxo(100_000);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

    // Overflowing output sum reports CheckTransaction, not panic.
    let half = (u64::MAX / 2) + 2;
    let overflow_tx = rbitcoin_consensus::testutil::tx_v2(
        vec![rbitcoin_consensus::testutil::tx_in_out_rbf(op)],
        vec![
            rbitcoin_consensus::testutil::op_true_out(half),
            rbitcoin_consensus::testutil::op_true_out(half),
        ],
    );
    let err = mp
        .prepare_admit(&overflow_tx, &utxos, TIP_OK, prepare_opts(false))
        .expect_err("overflowing output sum");
    assert_eq!(
        err,
        AcceptError::CheckTransaction("bad-txns-vout-negative".into())
    );

    // Negative fee rejected.
    let err = mp
        .prepare_admit(&spend_tx(op, 100_001), &utxos, TIP_OK, prepare_opts(false))
        .expect_err("outputs exceed inputs");
    assert!(matches!(err, AcceptError::Policy("negative fee")));

    // Vout past a tested member's outputs is MissingPrevout, not an orphan.
    let parent = spend_tx(op, 99_000);
    let mut tested = TestedMembers::default();
    tested.push(Arc::new(parent.clone()));
    let past = OutPoint::new(parent.compute_txid(), 1);
    let err = mp
        .prepare_admit(
            &spend_tx(past, 98_000),
            &utxos,
            TIP_OK,
            PrepareOpts {
                tested: Some(Arc::new(tested)),
                allow_replacement: false,
                ..prepare_opts(true)
            },
        )
        .expect_err("no such output");
    assert_eq!(err, AcceptError::MissingPrevout(past));

    // A package dry-run member refuses a conflict that enters the pool during scripts.
    let high = spend_tx(op, 50_000);
    let prep = mp
        .prepare_admit(
            &high,
            &utxos,
            TIP_OK,
            PrepareOpts {
                tested: Some(Arc::new(TestedMembers::default())),
                allow_replacement: false,
                ..prepare_opts(true)
            },
        )
        .expect("no conflict yet");
    mp.accept_tx(&parent, &utxos, TIP_OK).unwrap();
    let err = mp
        .evaluate_after_script(&high, prep)
        .expect_err("a dry-run member may not replace");
    assert_eq!(err, AcceptError::Policy("bip125-replacement-disallowed"));
}

/// Consensus script check rejects empty-witness P2WPKH while Libre admits ACS
/// and non-standard nVersion outside 1/2.
#[test]
fn script_validation_and_nonstandard_version() {
    use bitcoin::WPubkeyHash;

    let dir = tmp_dir();
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let wpkh = WPubkeyHash::from_byte_array([0x11; 20]);
    let op = OutPoint {
        txid: Txid::from_byte_array([0xab; 32]),
        vout: 0,
    };
    let utxos = MapUtxoProvider {
        map: HashMap::from([(
            op,
            coin(rbitcoin_consensus::testutil::tx_out(
                100_000,
                ScriptBuf::new_p2wpkh(&wpkh),
            )),
        )]),
    };
    let err = mp
        .accept_tx(&spend_tx(op, 99_000), &utxos, TIP_OK)
        .unwrap_err();
    assert!(matches!(err, AcceptError::Script(_)), "got {err}");
    assert_eq!(mp.live_count(), 0);

    let (ops, utxos2) = chain_coins(&[50_000, 100_000]);
    mp.accept_tx(&spend_tx(ops[0], 49_000), &utxos2, TIP_OK)
        .expect("ACS still ok");
    let mut nonstd = spend_tx(ops[1], 50_000);
    nonstd.version = Version::non_standard(0xffff_ffffu32 as i32);
    mp.accept_tx(&nonstd, &utxos2, TIP_OK)
        .expect("Libre P2P admits nVersion outside 1/2");
}

#[test]
fn dust_and_op_true_allowed() {
    let dir = tmp_dir();
    let (op, _, utxos) = chain_utxo(100_000);
    // 1-sat output is dust under Core; Libre allows it.
    let tx = spend_tx(op, 1);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    mp.accept_tx(&tx, &utxos, TIP_OK).expect("dust ok");
    let _ = std::fs::remove_dir_all(&dir);

    let dir = tmp_dir();
    let (op, _, utxos) = chain_utxo(100_000);
    let tx = spend_tx(op, 0);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let err = mp.accept_tx(&tx, &utxos, TIP_OK).unwrap_err();
    assert!(
        matches!(err, AcceptError::Policy("dust")),
        "0-value spendable must be dust, got {err}"
    );
    let _ = std::fs::remove_dir_all(&dir);

    let dir = tmp_dir();
    let (op, _, utxos) = chain_utxo(100_000);
    let mut tx = spend_tx(op, 0);
    tx.output[0].script_pubkey = ScriptBuf::from_bytes(vec![0x6a, 0x01, 0x00]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    mp.accept_tx(&tx, &utxos, TIP_OK)
        .expect("0-value OP_RETURN ok");
}

fn ver_tx(inputs: &[OutPoint], version: i32, outputs: Vec<TxOut>) -> Transaction {
    Transaction {
        version: Version::non_standard(version),
        lock_time: LockTime::ZERO,
        input: inputs
            .iter()
            .map(|&previous_output| rbitcoin_consensus::testutil::tx_in_out_rbf(previous_output))
            .collect(),
        output: outputs,
    }
}

fn pay(value: u64) -> TxOut {
    rbitcoin_consensus::testutil::op_true_out(value)
}

fn out_of(tx: &Transaction, vout: u32) -> OutPoint {
    OutPoint {
        txid: tx.compute_txid(),
        vout,
    }
}

/// A 0-value `OP_RETURN` padded to `n` script bytes, to grow a tx's size.
fn return_pad(n: usize) -> TxOut {
    let mut script = vec![0x6a];
    script.resize(1 + n, 0);
    TxOut {
        value: Amount::ZERO,
        script_pubkey: ScriptBuf::from_bytes(script),
    }
}

fn assert_truc_violation(r: Result<AcceptResult, AcceptError>) {
    let err = r.unwrap_err();
    assert!(
        matches!(err, AcceptError::Policy("TRUC-violation")),
        "{err}"
    );
}

/// BIP 431: a version-3 tx has at most one unconfirmed parent and one
/// unconfirmed child, both version 3, and its size caps apply.
#[test]
fn truc_topology_and_sizes() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[
        500_000, 500_000, 500_000, 500_000, 500_000, 500_000, 500_000,
    ]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

    let v2_parent = ver_tx(&[ops[0]], 2, vec![pay(200_000), pay(200_000)]);
    mp.accept_tx(&v2_parent, &utxos, TIP_OK).unwrap();
    let onto_v2 = ver_tx(&[out_of(&v2_parent, 0)], 3, vec![pay(150_000)]);
    assert_truc_violation(mp.accept_tx(&onto_v2, &utxos, TIP_OK));

    let v3_parent = ver_tx(&[ops[1]], 3, vec![pay(200_000), pay(200_000)]);
    mp.accept_tx(&v3_parent, &utxos, TIP_OK)
        .expect("version 3 spending a confirmed output");
    let v2_child = ver_tx(&[out_of(&v3_parent, 0)], 2, vec![pay(150_000)]);
    assert_truc_violation(mp.accept_tx(&v2_child, &utxos, TIP_OK));

    let child = ver_tx(&[out_of(&v3_parent, 0)], 3, vec![pay(150_000)]);
    mp.accept_tx(&child, &utxos, TIP_OK)
        .expect("one version-3 child");
    // A second child is a sibling eviction; at the same fee it pays too little.
    let sibling = ver_tx(&[out_of(&v3_parent, 1)], 3, vec![pay(150_000)]);
    let err = mp.accept_tx(&sibling, &utxos, TIP_OK).unwrap_err();
    assert!(matches!(err, AcceptError::RbfInsufficientSibling), "{err}");
    let grandchild = ver_tx(&[out_of(&child, 0)], 3, vec![pay(100_000)]);
    assert_truc_violation(mp.accept_tx(&grandchild, &utxos, TIP_OK));
    let left = ver_tx(&[ops[3]], 3, vec![pay(400_000)]);
    let right = ver_tx(&[ops[4]], 3, vec![pay(400_000)]);
    mp.accept_tx(&left, &utxos, TIP_OK).unwrap();
    mp.accept_tx(&right, &utxos, TIP_OK).unwrap();
    let two_parents = ver_tx(
        &[out_of(&left, 0), out_of(&right, 0)],
        3,
        vec![pay(700_000)],
    );
    assert_truc_violation(mp.accept_tx(&two_parents, &utxos, TIP_OK));

    let replacement = ver_tx(&[out_of(&v3_parent, 0)], 3, vec![pay(100_000)]);
    mp.accept_tx(&replacement, &utxos, TIP_OK)
        .expect("replacing the only child is not a second child");
    assert!(!mp.graph.contains(&child.compute_txid()));
    assert!(mp.graph.contains(&replacement.compute_txid()));

    let huge = ver_tx(&[ops[2]], 3, vec![pay(100_000), return_pad(40_100)]);
    assert_truc_violation(mp.accept_tx(&huge, &utxos, TIP_OK));
    let v3_lone = ver_tx(&[ops[2]], 3, vec![pay(450_000)]);
    mp.accept_tx(&v3_lone, &utxos, TIP_OK).unwrap();
    let wide_child = ver_tx(
        &[out_of(&v3_lone, 0)],
        3,
        vec![pay(300_000), return_pad(4_100)],
    );
    assert_truc_violation(mp.accept_tx(&wide_child, &utxos, TIP_OK));
    let wide_v2 = ver_tx(
        &[out_of(&v2_parent, 1)],
        2,
        vec![pay(100_000), return_pad(4_100)],
    );
    mp.accept_tx(&wide_v2, &utxos, TIP_OK)
        .expect("the TRUC child cap is only for version 3");

    // Each size cap admits a transaction sitting exactly on it.
    let at_cap = v3_of_vsize(&[ops[5]], 450_000, policy::TRUC_MAX_VSIZE);
    mp.accept_tx(&at_cap, &utxos, TIP_OK)
        .expect("truc cap: a version-3 tx of exactly 10,000 vB is admitted");
    let small_parent = ver_tx(&[ops[6]], 3, vec![pay(450_000)]);
    mp.accept_tx(&small_parent, &utxos, TIP_OK).unwrap();
    let child_at_cap = v3_of_vsize(
        &[out_of(&small_parent, 0)],
        400_000,
        policy::TRUC_CHILD_MAX_VSIZE,
    );
    mp.accept_tx(&child_at_cap, &utxos, TIP_OK)
        .expect("truc cap: a version-3 child of exactly 1,000 vB is admitted");
}

/// A version-3 tx paying `value` whose vsize is exactly `vsize`.
fn v3_of_vsize(inputs: &[OutPoint], value: u64, vsize: u64) -> Transaction {
    let pad = |n| ver_tx(inputs, 3, vec![pay(value), return_pad(n)]);
    // The script length prefix grows by two bytes past 252, so start a
    // little under the unpadded gap.
    let gap = vsize.saturating_sub(pad(0).vsize() as u64);
    (gap.saturating_sub(4) as usize..=gap as usize)
        .map(pad)
        .find(|tx| tx.vsize() as u64 == vsize)
        .expect("a padding that lands on the vsize")
}

/// BIP 431 sibling eviction (Core `SingleTRUCChecks`): a second child of a
/// version-3 parent replaces the first when it pays the replacement fee.
#[test]
fn truc_sibling_eviction() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[500_000, 500_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let parent = ver_tx(&[ops[0]], 3, vec![pay(200_000), pay(200_000)]);
    mp.accept_tx(&parent, &utxos, TIP_OK).unwrap();
    let first = ver_tx(&[out_of(&parent, 0)], 3, vec![pay(190_000)]);
    mp.accept_tx(&first, &utxos, TIP_OK).unwrap();

    // A package child cannot pay to evict its parent's sibling: a member
    // that needs the package feerate is `TRUC-violation`, as in Core.
    let free = ver_tx(&[out_of(&parent, 1)], 3, vec![pay(200_000)]);
    let bump = ver_tx(&[out_of(&free, 0)], 3, vec![pay(100_000)]);
    assert_truc_violation(
        mp.accept_package(&[free, bump], &utxos, TIP_OK)
            .map(|mut r| r.remove(0)),
    );
    assert!(mp.graph.contains(&first.compute_txid()));

    let cheap = ver_tx(&[out_of(&parent, 1)], 3, vec![pay(190_000)]);
    let err = mp.accept_tx(&cheap, &utxos, TIP_OK).unwrap_err();
    assert!(matches!(err, AcceptError::RbfInsufficientSibling), "{err}");
    assert!(mp.graph.contains(&first.compute_txid()));

    // A member that pays its own way evicts, as Core's per-tx pass does.
    let paying = ver_tx(&[out_of(&parent, 1)], 3, vec![pay(150_000)]);
    let r = mp
        .accept_package(std::slice::from_ref(&paying), &utxos, TIP_OK)
        .expect("a sibling that pays more evicts the first child")
        .remove(0);
    assert!(
        r.replaced.contains(&first.compute_txid()),
        "{:?}",
        r.replaced
    );
    assert!(!mp.graph.contains(&first.compute_txid()));
    assert!(mp.graph.contains(&paying.compute_txid()));

    // A sibling eviction and an ordinary replacement in one tx.
    let unrelated = ver_tx(&[ops[1]], 3, vec![pay(490_000)]);
    mp.accept_tx(&unrelated, &utxos, TIP_OK).unwrap();
    let both = ver_tx(&[out_of(&parent, 0), ops[1]], 3, vec![pay(400_000)]);
    let r = mp
        .accept_tx(&both, &utxos, TIP_OK)
        .expect("evicts the sibling and replaces the conflict");
    assert!(
        r.replaced.contains(&paying.compute_txid()),
        "{:?}",
        r.replaced
    );
    assert!(
        r.replaced.contains(&unrelated.compute_txid()),
        "{:?}",
        r.replaced
    );
}

/// Sibling eviction requires Core's absolute replacement fee (not RBFR), and a
/// failed package put-back must not re-evict the restored sibling.
#[test]
fn truc_sibling_eviction_fee_and_failed_package_putback() {
    let dir = tmp_dir();
    let (ops, mut utxos) = chain_coins(&[500_000, 500_000, 500_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

    // Smaller sibling at >1.25x feerate but lower absolute fee is rejected.
    let parent1 = ver_tx(&[ops[0]], 3, vec![pay(200_000), pay(200_000)]);
    mp.accept_tx(&parent1, &utxos, TIP_OK).unwrap();
    let first1 = ver_tx(
        &[out_of(&parent1, 0)],
        3,
        vec![pay(199_000), return_pad(130)],
    );
    mp.accept_tx(&first1, &utxos, TIP_OK).unwrap();
    let smaller = ver_tx(&[out_of(&parent1, 1)], 3, vec![pay(199_400)]);
    let err = mp.accept_tx(&smaller, &utxos, TIP_OK).unwrap_err();
    assert!(matches!(err, AcceptError::RbfInsufficientSibling), "{err}");
    assert!(mp.graph.contains(&first1.compute_txid()));

    // Failed package puts back its replaced sibling without re-evicting it.
    let parent2 = ver_tx(&[ops[1]], 3, vec![pay(200_000), pay(200_000)]);
    mp.accept_tx(&parent2, &utxos, TIP_OK).unwrap();
    let first2 = ver_tx(&[out_of(&parent2, 0)], 3, vec![pay(199_000)]);
    mp.accept_tx(&first2, &utxos, TIP_OK).unwrap();
    let late = OutPoint {
        txid: Txid::from_byte_array([0xcd; 32]),
        vout: 0,
    };
    let sibling = ver_tx(&[out_of(&parent2, 1), late], 3, vec![pay(250_000)]);
    let _ = mp.park_orphan_from(&sibling, BTreeSet::from([late.txid]), None);
    utxos.map.insert(late, coin(pay(100_000)));
    let bad = ver_tx(&[ops[2]], 2, vec![pay(0), pay(0)]);
    assert!(mp
        .accept_package(&[sibling.clone(), bad], &utxos, TIP_OK)
        .is_err());
    assert!(mp.graph.contains(&first2.compute_txid()));
    assert!(!mp.graph.contains(&sibling.compute_txid()));
}

/// Staged TRUC commits: sibling eviction survives a floor rise between prepare
/// and commit, and two staged children still obey the one-child limit.
#[test]
fn truc_staged_sibling_eviction_and_child_limit() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[500_000, 500_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

    // Two staged children before either commits: the second sees the first.
    let p_limit = ver_tx(&[ops[0]], 3, vec![pay(200_000), pay(200_000)]);
    mp.accept_tx(&p_limit, &utxos, TIP_OK).unwrap();
    let a = ver_tx(&[out_of(&p_limit, 0)], 3, vec![pay(150_000)]);
    let b = ver_tx(&[out_of(&p_limit, 1)], 3, vec![pay(150_000)]);
    let prep_a = mp
        .prepare_admit(&a, &utxos, TIP_OK, prepare_opts(false))
        .unwrap();
    let prep_b = mp
        .prepare_admit(&b, &utxos, TIP_OK, prepare_opts(false))
        .unwrap();
    mp.commit_after_script(Arc::new(a), prep_a).unwrap();
    assert_truc_violation(mp.commit_after_script(Arc::new(b.clone()), prep_b));
    assert!(!mp.graph.contains(&b.compute_txid()));

    // A prepared sibling eviction still commits after the rolling floor rises.
    let p_evict = ver_tx(&[ops[1]], 3, vec![pay(200_000), pay(200_000)]);
    mp.accept_tx(&p_evict, &utxos, TIP_OK).unwrap();
    let first = ver_tx(&[out_of(&p_evict, 0)], 3, vec![pay(199_000)]);
    mp.accept_tx(&first, &utxos, TIP_OK).unwrap();
    let paying = ver_tx(&[out_of(&p_evict, 1)], 3, vec![pay(190_000)]);
    let prep = mp
        .prepare_admit(
            &paying,
            &utxos,
            TIP_OK,
            PrepareOpts {
                sibling_eviction: SiblingEviction::On,
                ..prepare_opts(false)
            },
        )
        .unwrap();
    mp.note_evicted_feerate(1_000_000);
    let r = mp
        .commit_after_script(Arc::new(paying), prep)
        .expect("the sibling eviction still commits");
    assert!(
        r.replaced.contains(&first.compute_txid()),
        "{:?}",
        r.replaced
    );
}

fn anchor_out() -> TxOut {
    TxOut {
        value: Amount::ZERO,
        script_pubkey: rbitcoin_consensus::testutil::op_true_script(),
    }
}

/// Core ephemeral dust: one 0-value output on a 0-fee tx, and a child that
/// spends it. Alone, that tx is only a low-fee parent.
#[test]
fn zero_value_anchor_enters_with_the_child_that_spends_it() {
    let dir = tmp_dir();
    let (op, _, utxos) = chain_utxo(100_000);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

    let parent = ver_tx(&[op], 3, vec![pay(100_000), anchor_out()]);
    let alone = mp.accept_tx(&parent, &utxos, TIP_OK).unwrap_err();
    assert!(
        matches!(alone, AcceptError::Policy("min relay fee")),
        "{alone}"
    );
    let paying = ver_tx(&[op], 3, vec![pay(99_000), anchor_out()]);
    let err = mp.accept_tx(&paying, &utxos, TIP_OK).unwrap_err();
    assert!(matches!(err, AcceptError::Policy("dust")), "{err}");
    let two = ver_tx(&[op], 3, vec![pay(100_000), anchor_out(), anchor_out()]);
    let err = mp
        .accept_package(
            &[
                two.clone(),
                ver_tx(&[out_of(&two, 1), out_of(&two, 2)], 3, vec![pay(1)]),
            ],
            &utxos,
            TIP_OK,
        )
        .unwrap_err();
    assert!(matches!(err, AcceptError::Policy("dust")), "{err}");

    let skips = ver_tx(&[out_of(&parent, 0)], 3, vec![pay(99_000)]);
    let err = mp
        .accept_package(&[parent.clone(), skips], &utxos, TIP_OK)
        .unwrap_err();
    assert!(
        matches!(err, AcceptError::Policy("missing-ephemeral-spends")),
        "{err}"
    );
    assert!(
        mp.graph.is_empty(),
        "a failed package leaves nothing behind"
    );

    let child = ver_tx(
        &[out_of(&parent, 0), out_of(&parent, 1)],
        3,
        vec![pay(99_000)],
    );
    mp.accept_package(&[parent.clone(), child.clone()], &utxos, TIP_OK)
        .expect("the anchor enters with its spender");
    assert!(mp.graph.contains(&parent.compute_txid()));
    assert!(mp.graph.contains(&child.compute_txid()));

    let replace_skips = ver_tx(&[out_of(&parent, 0)], 3, vec![pay(90_000)]);
    let err = mp.accept_tx(&replace_skips, &utxos, TIP_OK).unwrap_err();
    assert!(
        matches!(err, AcceptError::Policy("missing-ephemeral-spends")),
        "{err}"
    );
}

fn package_live_set(mp: &ActiveMempool) -> BTreeSet<Txid> {
    mp.graph.iter().map(|(id, _)| *id).collect()
}

/// A package cannot contain two members spending one outpoint. Before, the
/// first was admitted, the second replaced it, and a failed package rolled
/// the member back.
#[test]
fn package_rejects_members_that_conflict_with_each_other() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let first = spend_tx(ops[0], 99_000);
    let second = spend_tx(ops[0], 50_000);
    let err = mp
        .accept_package(&[first.clone(), second.clone()], &utxos, TIP_OK)
        .expect_err("conflicting package members");
    assert_eq!(err.to_string(), "conflict-in-package");
    assert!(
        package_live_set(&mp).is_empty(),
        "{:?}",
        package_live_set(&mp)
    );
}

/// A package member cannot evict an earlier member as its TRUC sibling.
#[test]
fn package_member_cannot_evict_its_truc_sibling_member() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[500_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let parent = ver_tx(&[ops[0]], 3, vec![pay(200_000), pay(200_000)]);
    mp.accept_tx(&parent, &utxos, TIP_OK).unwrap();
    let first = ver_tx(&[out_of(&parent, 0)], 3, vec![pay(190_000)]);
    let second = ver_tx(&[out_of(&parent, 1)], 3, vec![pay(150_000)]);
    let err = mp
        .accept_package(&[first.clone(), second.clone()], &utxos, TIP_OK)
        .expect_err("sibling member eviction");
    assert_eq!(err.to_string(), "conflict-in-package");
    assert_eq!(
        package_live_set(&mp),
        BTreeSet::from([parent.compute_txid()])
    );
}

/// A later member that replaces a pool parent also evicts that parent's
/// descendants. One of those descendants is an earlier package member, so
/// the later member is refused and rollback restores the replaced pool tx.
#[test]
fn package_member_cannot_replace_a_parent_of_an_earlier_member() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let parent = spend_tx(ops[0], 90_000);
    mp.accept_tx(&parent, &utxos, TIP_OK).unwrap();
    let child = spend_tx(out_of(&parent, 0), 89_000);
    mp.accept_tx(&child, &utxos, TIP_OK).unwrap();
    let replace_child = spend_tx(out_of(&parent, 0), 50_000);
    let replace_parent = spend_tx(ops[0], 30_000);
    let unpaid = spend_tx(ops[1], 100_000);
    let err = mp
        .accept_package(
            &[
                replace_child.clone(),
                replace_parent.clone(),
                unpaid.clone(),
            ],
            &utxos,
            TIP_OK,
        )
        .expect_err("descendant member eviction");
    assert_eq!(err.to_string(), "conflict-in-package");
    assert_eq!(
        package_live_set(&mp),
        BTreeSet::from([parent.compute_txid(), child.compute_txid()])
    );
}

/// A package extends a pooled chain past the live limit. The trim drops its
/// last member, the tail of the chain, so the package fails and the parent
/// stays.
#[test]
fn a_package_over_the_live_limit_leaves_its_pool_parent() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let parent = spend_tx(ops[0], 99_000);
    mp.accept_tx(&parent, &utxos, TIP_OK).unwrap();
    mp.store.live_limit = 2;
    // Equal feerates keep each tx in a chunk of its own.
    let first = spend_tx(out_of(&parent, 0), 98_000);
    let second = spend_tx(out_of(&first, 0), 97_000);
    let err = mp
        .accept_package(&[first.clone(), second.clone()], &utxos, TIP_OK)
        .expect_err("the trim drops the last member");
    assert_eq!(err.to_string(), "policy: mempool full");
    assert_eq!(
        package_live_set(&mp),
        BTreeSet::from([parent.compute_txid()])
    );
}

/// A member that pays no more than its pool parent is the tail of the chain,
/// so it is what the trim drops. The parent stays.
#[test]
fn package_cannot_evict_its_own_pool_parent_for_a_slot() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let parent = spend_tx(ops[0], 99_000);
    mp.accept_tx(&parent, &utxos, TIP_OK).unwrap();
    rbitcoin_mempool::testutil::pin_live_limit(&mut mp.store);
    let member = spend_tx(out_of(&parent, 0), 98_000);
    let err = mp
        .accept_package(std::slice::from_ref(&member), &utxos, TIP_OK)
        .expect_err("member cannot evict the parent it spends");
    assert_eq!(err.to_string(), "policy: mempool full");
    assert_eq!(
        package_live_set(&mp),
        BTreeSet::from([parent.compute_txid()])
    );
}

/// Two slots cannot hold a package of three. It fails whole, and as in a trim
/// for weight, what paid less than the member that left is gone.
#[test]
fn a_package_that_loses_a_member_for_a_slot_fails_whole() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000; 5]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let first_resident = spend_tx(ops[0], 99_000);
    let second_resident = spend_tx(ops[1], 97_000);
    mp.accept_tx(&first_resident, &utxos, TIP_OK).unwrap();
    mp.accept_tx(&second_resident, &utxos, TIP_OK).unwrap();
    rbitcoin_mempool::testutil::pin_live_limit(&mut mp.store);
    let first = spend_tx(ops[2], 98_000);
    let second = spend_tx(ops[3], 96_000);
    let third = spend_tx(ops[4], 95_000);
    let err = mp
        .accept_package(
            &[first.clone(), second.clone(), third.clone()],
            &utxos,
            TIP_OK,
        )
        .expect_err("the trim drops the first member");
    assert_eq!(err.to_string(), "policy: mempool full");
    assert!(package_live_set(&mp).is_empty());
}

/// A package that would take a resident's slot and then drop the new member
/// at the weight trim is refused before the resident is evicted.
#[test]
fn package_trim_refuses_before_evicting_a_resident() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000, 100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let residents = [
        spend_tx(ops[0], 90_000),
        spend_tx(ops[1], 80_000),
        spend_tx(ops[2], 70_000),
    ];
    for tx in &residents {
        mp.accept_tx(tx, &utxos, TIP_OK).unwrap();
    }
    rbitcoin_mempool::testutil::pin_live_limit(&mut mp.store);
    mp.max_weight = mp.graph.total_weight();
    let cheap = ver_tx(&[ops[3]], 2, vec![pay(49_500), pay(49_500)]);
    assert!(cheap.weight().to_wu() > residents[0].weight().to_wu());
    let err = mp
        .accept_package(std::slice::from_ref(&cheap), &utxos, TIP_OK)
        .expect_err("package would only trade a resident for a trimmed member");
    assert_eq!(err.to_string(), "policy: mempool full");
    for tx in &residents {
        assert!(mp.graph.contains(&tx.compute_txid()), "resident stays");
    }
    assert!(!mp.graph.contains(&cheap.compute_txid()));
    assert!(mp.take_failed_evictions().is_empty());
}

/// The operator takes a delta back between the fee snapshot and the commit.
/// The trim ranks the tx without it, so the tx takes no resident's slot. With
/// a delta that still stands, a tx of the same base fee takes the cheaper one's.
#[test]
fn a_stale_fee_delta_does_not_cost_a_resident_its_slot() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000; 4]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let residents = [spend_tx(ops[0], 80_000), spend_tx(ops[1], 70_000)];
    for tx in &residents {
        mp.accept_tx(tx, &utxos, TIP_OK).unwrap();
    }
    rbitcoin_mempool::testutil::pin_live_limit(&mut mp.store);
    mp.max_weight = mp.graph.total_weight();
    let admit = |mp: &mut ActiveMempool, tx: &Transaction| {
        let lifted = HashMap::from([(tx.compute_txid(), 1_000_000)]);
        let incoming = IncomingDelta::FromSnapshot;
        let opts = prepare_opts(false);
        let prep = mp.prepare_admit_with_deltas(tx, &utxos, TIP_OK, opts, incoming, &lifted)?;
        mp.commit_after_script_with_deltas(Arc::new(tx.clone()), prep, &lifted)
    };
    let stale = spend_tx(ops[2], 99_000);
    let err = admit(&mut mp, &stale).unwrap_err();
    assert_eq!(err.to_string(), "policy: mempool full");
    for tx in &residents {
        assert!(mp.graph.contains(&tx.compute_txid()), "resident stays");
    }

    let standing = spend_tx(ops[3], 99_000);
    mp.graph.set_fee_delta(standing.compute_txid(), 1_000_000);
    admit(&mut mp, &standing).unwrap();
    let paid = BTreeSet::from([residents[1].compute_txid(), standing.compute_txid()]);
    assert_eq!(package_live_set(&mp), paid);
}

/// Every slot is taken and a package fails at its second member. The first
/// had not cost the resident its place.
#[test]
fn a_failed_package_costs_no_resident_its_slot() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let resident = spend_tx(ops[0], 99_000);
    let only = BTreeSet::from([resident.compute_txid()]);
    mp.accept_tx(&resident, &utxos, TIP_OK).unwrap();
    rbitcoin_mempool::testutil::pin_live_limit(&mut mp.store);
    let first = spend_tx(ops[1], 50_000);
    let second = spend_tx(ops[2], 100_000);
    let err = mp
        .accept_package(&[first.clone(), second.clone()], &utxos, TIP_OK)
        .expect_err("second member fails min relay");
    assert!(
        matches!(
            err,
            AcceptError::Policy("mempool min fee") | AcceptError::Policy("min relay fee")
        ),
        "{err}"
    );
    assert_eq!(package_live_set(&mp), only);
    assert!(mp.take_failed_evictions().is_empty());
}

/// A later member's trim dropping an earlier independent member fails the
/// package instead of returning its results.
#[test]
fn package_later_trim_dropping_member_rolls_back() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let first = spend_tx(ops[0], 99_000);
    let second = spend_tx(ops[1], 50_000);
    mp.max_weight = first.weight().to_wu();
    let err = mp
        .accept_package(&[first.clone(), second.clone()], &utxos, TIP_OK)
        .expect_err("second member trims the first");
    assert_eq!(err.to_string(), "policy: mempool full");
    assert!(
        package_live_set(&mp).is_empty(),
        "{:?}",
        package_live_set(&mp)
    );
    assert!(mp.take_failed_evictions().is_empty());
}

/// `n` bare `OP_CHECKMULTISIG` outputs: legacy cost `n × 20 × 4`.
fn multisig_outputs_tx(op: OutPoint, n: usize) -> Transaction {
    let mut tx = spend_tx(op, 1);
    tx.output = vec![rbitcoin_consensus::testutil::tx_out(1, ScriptBuf::from_bytes(vec![0xae])); n];
    tx
}

/// Chain coins at P2SH and P2WSH of `0 <pk> <pk> 2 CHECKMULTISIG` (2 accurate
/// sigops, zero-sig so it verifies) plus a spend of each. Legacy ×4 is 0 for
/// both; full cost is 8 (P2SH ×4) and 2 (witness ×1).
fn p2sh_p2wsh_multisig_spends() -> (MapUtxoProvider, Transaction, Transaction) {
    use bitcoin::opcodes::all::{OP_CHECKMULTISIG, OP_PUSHNUM_2};
    use bitcoin::opcodes::OP_0;
    let pk = [0x02u8; 33];
    let redeem = bitcoin::script::Builder::new()
        .push_opcode(OP_0)
        .push_slice(pk)
        .push_slice(pk)
        .push_opcode(OP_PUSHNUM_2)
        .push_opcode(OP_CHECKMULTISIG)
        .into_script();
    let p2sh_op = OutPoint {
        txid: Txid::from_byte_array([0xa1; 32]),
        vout: 0,
    };
    let p2wsh_op = OutPoint {
        txid: Txid::from_byte_array([0xa2; 32]),
        vout: 0,
    };
    let mut map = HashMap::new();
    for (op, spk) in [
        (p2sh_op, ScriptBuf::new_p2sh(&redeem.script_hash())),
        (p2wsh_op, ScriptBuf::new_p2wsh(&redeem.wscript_hash())),
    ] {
        map.insert(op, coin(rbitcoin_consensus::testutil::tx_out(100_000, spk)));
    }
    let mut p2sh = spend_tx(p2sh_op, 90_000);
    p2sh.input[0].script_sig = bitcoin::script::Builder::new()
        .push_opcode(OP_0)
        .push_slice(<&bitcoin::script::PushBytes>::try_from(redeem.as_bytes()).unwrap())
        .into_script();
    let mut p2wsh = spend_tx(p2wsh_op, 90_000);
    p2wsh.input[0].witness = Witness::from_slice(&[&[][..], redeem.as_bytes()]);
    (MapUtxoProvider { map }, p2sh, p2wsh)
}

fn live_sigops(mp: &ActiveMempool, tx: &Transaction) -> u64 {
    mp.graph.get(&tx.compute_txid()).unwrap().sigop_cost
}

#[test]
fn package_and_single_admits_record_sigop_cost() {
    let dir = tmp_dir();
    let (utxos, parent, _) = p2sh_p2wsh_multisig_spends();
    let pid = parent.compute_txid();
    let mut child = spend_tx(OutPoint { txid: pid, vout: 0 }, 80_000);
    child.output.push(rbitcoin_consensus::testutil::tx_out(
        1,
        ScriptBuf::from_bytes(vec![0xae]),
    ));
    let pkg = [parent.clone(), child.clone()];
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    mp.accept_package(&pkg, &utxos, TIP_OK).expect("package");
    assert_eq!(live_sigops(&mp, &parent), 8);
    assert_eq!(live_sigops(&mp, &child), 80);

    mp.remove_for_block(&[pid, child.compute_txid()]).unwrap();
    assert_eq!(mp.live_count(), 0);
    for tx in &pkg {
        mp.accept_tx(tx, &utxos, TIP_OK).expect("single admit");
    }
    assert_eq!(live_sigops(&mp, &parent), 8);
    assert_eq!(live_sigops(&mp, &child), 80);
}

/// Schema-2 pool: costs unknown after migrate; the open-time pass recomputes
/// from live parents + chain coins, evicts unresolvable / over-budget
/// entries, and writes costs back so the next open needs no pass.
#[test]
fn schema2_pool_recomputes_sigops_after_open() {
    let dir = tmp_dir();
    let (mut utxos, p2sh, p2wsh) = p2sh_p2wsh_multisig_spends();
    let mut child = spend_tx(
        OutPoint {
            txid: p2sh.compute_txid(),
            vout: 0,
        },
        80_000,
    );
    child.output.push(rbitcoin_consensus::testutil::tx_out(
        1,
        ScriptBuf::from_bytes(vec![0xae]),
    ));
    let (gone_op, _, extra) = chain_utxo(100_000);
    utxos.map.extend(extra.map);
    let gone = spend_tx(gone_op, 90_000);
    let probe_op = OutPoint {
        txid: Txid::from_byte_array([0xa3; 32]),
        vout: 0,
    };
    utxos.map.insert(probe_op, utxos.map[&gone_op].clone());
    let probe = multisig_outputs_tx(probe_op, 1001);
    {
        let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
        for tx in [&p2sh, &p2wsh, &child, &gone] {
            mp.accept_tx(tx, &utxos, TIP_OK).unwrap();
        }
        // Admitted by a pre-sigop-check build.
        let (pid, pw) = (probe.compute_txid(), probe.compute_wtxid());
        mp.store
            .append_live_tx(
                &probe,
                &pid,
                &pw,
                1_000,
                probe.weight().to_wu(),
                0,
                1_700_000_000,
                &[],
            )
            .unwrap();
        mp.flush().unwrap();
    }
    crate::store_tests::downgrade_to_schema2(dir.as_ref());
    utxos.map.remove(&gone_op);

    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    assert_eq!(mp.live_count(), 5);
    assert!(mp.graph.iter().all(|(_, e)| e.sigop_cost == u64::MAX));
    mp.recompute_missing_sigops(&utxos);
    assert_eq!(mp.live_count(), 3);
    assert!(!mp.graph.contains(&gone.compute_txid()), "prevout gone");
    assert!(!mp.graph.contains(&probe.compute_txid()), "over budget");
    assert_eq!(live_sigops(&mp, &p2sh), 8);
    assert_eq!(live_sigops(&mp, &p2wsh), 2);
    assert_eq!(live_sigops(&mp, &child), 80);
    drop(mp);

    let mp = ActiveMempool::open_or_create(&dir).unwrap();
    assert_eq!(mp.live_count(), 3);
    assert_eq!(live_sigops(&mp, &p2sh), 8, "written back");
    assert_eq!(live_sigops(&mp, &child), 80);
}

#[test]
fn prepare_evaluate_and_commit_after_script_contracts() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

    // prepare_admit stashes txid/wtxid and commit_after_script uses prep.chain_coins.
    let tx = spend_tx(ops[0], 99_000);
    let prep = mp
        .prepare_admit(&tx, &utxos, TIP_OK, prepare_opts(true))
        .unwrap();
    assert_eq!(prep.txid, tx.compute_txid());
    assert_eq!(prep.wtxid, tx.compute_wtxid());
    mp.commit_after_script(Arc::new(tx.clone()), prep)
        .expect("commit uses prep.chain_coins");
    assert!(mp.graph.contains(&tx.compute_txid()));

    // evaluate_after_script RBF preview leaves the conflict in place.
    let low = spend_tx(ops[1], 99_000);
    let high = spend_tx(ops[1], 50_000);
    let low_id = low.compute_txid();
    mp.accept_tx(&low, &utxos, TIP_OK).unwrap();
    let prep = mp
        .prepare_admit(&high, &utxos, TIP_OK, prepare_opts(true))
        .unwrap();
    let r = mp.evaluate_after_script(&high, prep).expect("preview");
    assert!(r.replaced.contains(&low_id));
    assert!(mp.graph.contains(&low_id));
    assert!(!mp.graph.contains(&high.compute_txid()));

    // commit_after_script reports Durable("parent body missing") if parent body vanished.
    let parent = spend_tx(ops[2], 90_000);
    let pid = parent.compute_txid();
    let child = spend_tx(OutPoint { txid: pid, vout: 0 }, 80_000);
    mp.accept_tx(&parent, &utxos, TIP_OK).unwrap();
    let prep = mp
        .prepare_admit(&child, &utxos, TIP_OK, prepare_opts(true))
        .unwrap();
    mp.bodies.remove(&pid);
    let err = mp.commit_after_script(Arc::new(child), prep).unwrap_err();
    assert!(
        matches!(err, AcceptError::Durable(ref s) if s == "parent body missing"),
        "got {err}"
    );
}

/// testmempoolaccept preview enforces cluster count and raw-weight vsize
/// limits at prepare, before scripts (only the accept path re-checks after
/// insert): exactly at each limit previews Ok, one past is ClusterTooLarge
/// with exact totals.
#[test]
fn prepare_and_preview_enforce_cluster_limits() {
    let (op, _, utxos) = chain_utxo(100_000);
    let parent = spend_tx(op, 99_000);
    let pw = parent.weight().to_wu();
    let pad_child = |total_w: u64| {
        let mut c = spend_tx(
            OutPoint {
                txid: parent.compute_txid(),
                vout: 0,
            },
            98_000,
        );
        while pw + c.weight().to_wu() < total_w {
            c.output[0]
                .script_pubkey
                .push_opcode(bitcoin::opcodes::OP_TRUE);
        }
        assert_eq!(pw + c.weight().to_wu(), total_w);
        c
    };
    let preview = |count: u32, child: &Transaction| {
        let dir = tmp_dir();
        let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
        mp.set_cluster_limits(Some(count), Some(1)); // 1 kvB = 4_000 WU
        mp.accept_tx(&parent, &utxos, TIP_OK).unwrap();
        let prep = mp.prepare_admit(child, &utxos, TIP_OK, prepare_opts(true))?;
        let r = mp
            .evaluate_after_script(child, prep)
            .expect("prepare ran the same plan");
        Ok::<_, AcceptError>(r.txid)
    };
    let at = pad_child(4_000);
    assert_eq!(preview(2, &at).unwrap(), at.compute_txid());
    let over = pad_child(4_004);
    assert!(matches!(
        preview(2, &over),
        Err(AcceptError::ClusterTooLarge {
            count: 2,
            weight: 4_004
        })
    ));
    assert!(matches!(
        preview(1, &at),
        Err(AcceptError::ClusterTooLarge {
            count: 2,
            weight: 4_000
        })
    ));
}

#[test]
fn rbf_and_pure_rbfr_fee_rules() {
    assert!(rbf_pays_for_replacement(10_000, 4000, 1000, 4000));
    assert!(!rbf_pays_for_replacement(1000, 4000, 10_000, 4000));
    assert!(!rbf_pays_for_replacement(1000, 4000, 1000, 4000));
    // Exact incremental ceiling even when truncated sat/kvB rates tie.
    assert!(rbf_pays_for_replacement(100_101, 4004, 100_000, 4000));
    assert!(!rbf_pays_for_replacement(100_099, 4000, 100_000, 4000));
    assert!(!rbf_pays_for_replacement(1, 0, 0, 4000));
    // Large fee * vsize exceeding u64::MAX under MAX_MONEY (ceiling 10_100 sat).
    let old_fee = 200_000_000_000_000u64;
    let weight = 404_000u64;
    assert!(rbf_pays_for_replacement(
        old_fee + 10_100,
        weight,
        old_fee,
        weight
    ));
    assert!(!rbf_pays_for_replacement(
        old_fee + 10_099,
        weight,
        old_fee,
        weight
    ));

    // Pure RBFR 1.25x ratio, zero/overflow edge cases, and fat conflict set bypass.
    assert!(pure_rbfr_pays(1_250, 4000, 1_000, 4000));
    assert!(!pure_rbfr_pays(1_249, 4000, 1_000, 4000));
    assert!(!pure_rbfr_pays(0, 4000, 0, 4000));
    assert!(!pure_rbfr_pays(0, 4000, 0, 8000));
    assert!(!rbf_allows_replacement(0, 4000, 0, 4000, 0, 4000));
    assert!(!pure_rbfr_pays(1_250, 0, 1_000, 4000));
    assert!(!pure_rbfr_pays(1_250, 4000, 1_000, 0));
    assert!(!rbf_pays_for_replacement(2_000, 4000, 50_000, 40_000));
    assert!(pure_rbfr_pays(2_000, 4000, 1_000, 4000));
    assert!(rbf_allows_replacement(
        2_000, 4000, 50_000, 40_000, 1_000, 4000
    ));
    let near = u64::MAX / 4 + 1;
    assert!(!pure_rbfr_pays(near, 4000, near, 4000));
}

#[test]
fn compact_reclaims_dead_and_preserves_live_and_cluster_overlay() {
    let dir = tmp_dir();
    let (op, _, utxos) = chain_utxo(100_000);
    let tx = spend_tx(op, 90_000);
    let txid = tx.compute_txid();
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    mp.set_cluster_limits(None, Some(10));
    assert_eq!(mp.graph.cluster_vsize_limit(), 10_000);
    mp.accept_tx(&tx, &utxos, TIP_OK).unwrap();
    let body_before = mp.store.body_logical_len().unwrap();
    // Confirm-remove leaves a DEAD slot, then re-accept produces live + dead body history.
    mp.remove_for_block(&[txid]).unwrap();
    mp.accept_tx(&tx, &utxos, TIP_OK).unwrap();
    let (_f, live, _dead) = mp.store.slot_stats();
    assert_eq!(live, 1);
    let (live_after, body_after) = mp.compact().unwrap();
    assert_eq!(live_after, 1);
    assert!(body_after <= body_before + 256);
    assert_eq!(body_after, mp.store.body_logical_len().unwrap());
    assert_eq!(mp.live_count(), 1);
    assert_eq!(mp.graph.cluster_vsize_limit(), 10_000);
    mp.flush().unwrap();
    let mut mp2 = ActiveMempool::open_or_create(&dir).unwrap();
    assert_eq!(mp2.live_count(), 1);
    // Mining the pool empty and running maybe_compact preserves the cluster size overlay.
    mp2.set_cluster_limits(None, Some(10));
    mp2.remove_for_block(&[txid]).unwrap();
    let _ = mp2.maybe_compact().unwrap();
    assert_eq!(
        mp2.graph.cluster_vsize_limit(),
        10_000,
        "compact must keep -limitclustersize overlay"
    );
}

#[allow(clippy::cognitive_complexity)] // one fixture, many reject arms
#[test]
fn accept_error_display_and_reject_paths() {
    use std::error::Error;
    let errs = [
        AcceptError::Policy("x"),
        AcceptError::MissingPrevout(OutPoint {
            txid: Txid::from_byte_array([1; 32]),
            vout: 0,
        }),
        AcceptError::Orphaned {
            txid: Txid::from_byte_array([4; 32]),
            missing: BTreeSet::new(),
            fresh: true,
        },
        AcceptError::Duplicate(Txid::from_byte_array([2; 32])),
        AcceptError::ClusterTooLarge {
            count: 3,
            weight: 9,
        },
        AcceptError::PackageTooLarge {
            count: 2,
            weight: 8,
        },
        AcceptError::PackageEmpty,
        AcceptError::PackageNotTopo,
        AcceptError::RbfInsufficient,
        AcceptError::Coinbase,
        AcceptError::NotFound(Txid::from_byte_array([3; 32])),
        AcceptError::Durable("d".into()),
        AcceptError::Script("s".into()),
    ];
    for e in &errs {
        assert!(!e.to_string().is_empty());
        let _ = e as &dyn Error;
    }
    let from_io: AcceptError = MempoolError::BadMagic.into();
    assert!(from_io.to_string().contains("durable"));
    let from_full: AcceptError = MempoolError::Full.into();
    assert!(matches!(from_full, AcceptError::Policy("mempool full")));

    let dir = tmp_dir();
    let (op, _, utxos) = chain_utxo(100_000);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

    let cb = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint::null(),
            script_sig: ScriptBuf::from_bytes(vec![0x51; 2]),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![rbitcoin_consensus::testutil::op_true_out(50)],
    };
    assert!(matches!(
        mp.accept_tx(&cb, &utxos, TIP_OK),
        Err(AcceptError::Coinbase)
    ));
    // Core `CheckTransaction` asks a coinbase's scriptSig length first.
    let mut short_cb = cb.clone();
    short_cb.input[0].script_sig = ScriptBuf::new();
    let err = mp.accept_tx(&short_cb, &utxos, TIP_OK).unwrap_err();
    assert!(
        matches!(&err, AcceptError::CheckTransaction(r) if r == "bad-cb-length"),
        "{err}"
    );

    assert!(matches!(
        mp.accept_package(&[], &utxos, TIP_OK),
        Err(AcceptError::PackageEmpty)
    ));
    let many: Vec<Transaction> = (0..MAX_PACKAGE_COUNT + 1)
        .map(|i| {
            spend_tx(
                OutPoint {
                    txid: Txid::from_byte_array({
                        let mut b = [0u8; 32];
                        b[0] = i as u8;
                        b
                    }),
                    vout: 0,
                },
                1,
            )
        })
        .collect();
    assert!(matches!(
        mp.accept_package(&many, &utxos, TIP_OK),
        Err(AcceptError::PackageTooLarge { .. })
    ));

    let tx = spend_tx(op, 99_000);
    mp.accept_tx(&tx, &utxos, TIP_OK).unwrap();
    assert!(matches!(
        mp.accept_tx(&tx, &utxos, TIP_OK),
        Err(AcceptError::Duplicate(_))
    ));

    let (_op2, _, empty) = chain_utxo(50_000);
    let missing = spend_tx(
        OutPoint {
            txid: Txid::from_byte_array([0xcd; 32]),
            vout: 0,
        },
        1,
    );
    let missing_id = missing.compute_txid();
    assert!(matches!(
        mp.accept_tx(&missing, &empty, TIP_OK),
        Err(AcceptError::Orphaned { .. })
    ));
    assert!(mp.orphanage.contains(&missing_id));
    assert_eq!(mp.orphan_count(), 1);

    assert!(mp.maybe_compact().unwrap().is_none());

    assert!(matches!(
        mp.accept_package(&[cb], &utxos, TIP_OK),
        Err(AcceptError::Coinbase)
    ));
    let a = spend_tx(op, 98_000);
    let b = spend_tx(
        OutPoint {
            txid: a.compute_txid(),
            vout: 0,
        },
        97_000,
    );
    assert!(matches!(
        mp.accept_package(&[b.clone(), a.clone()], &utxos, TIP_OK),
        Err(AcceptError::PackageNotTopo)
    ));
    assert!(matches!(
        mp.accept_package(&[a.clone(), a.clone()], &utxos, TIP_OK),
        Err(AcceptError::Duplicate(_))
    ));

    assert!(matches!(
        mp.remove_txid(&Txid::from_byte_array([0xee; 32]), BLOCK),
        Err(AcceptError::NotFound(_))
    ));

    // Negative fee.
    let fat = spend_tx(op, 200_000);
    assert!(matches!(
        mp.accept_tx(&fat, &utxos, TIP_OK),
        Err(AcceptError::Policy(_))
    ));
}

/// Core `SpendsNonAnchorWitnessProg`: a failed tx with no witness may be a
/// stripped copy when any input spends a witness program other than
/// pay-to-anchor, whatever the script error says. Only a failure that no
/// witness can mend records the txid as invalid.
#[test]
fn stripped_witness_is_told_from_the_spent_outputs() {
    use rbitcoin_consensus::testutil::{op_true_out, tx_in_rbf, tx_out, tx_v2};
    let program = |version: u8, len: u8| {
        let mut spk = vec![version, len];
        spk.resize(2 + usize::from(len), 0x11);
        ScriptBuf::from_bytes(spk)
    };
    let push = |script: &ScriptBuf| {
        let mut sig = vec![u8::try_from(script.len()).unwrap()];
        sig.extend_from_slice(script.as_bytes());
        ScriptBuf::from_bytes(sig)
    };
    let v0 = program(0x00, 20);
    let legacy = ScriptBuf::from_bytes(vec![0x00]);
    let p2sh = |redeem: &ScriptBuf| ScriptBuf::new_p2sh(&redeem.script_hash());
    let none = ScriptBuf::new();
    let p2a = ScriptBuf::from_bytes(rbitcoin_primitives::P2A_SCRIPT.to_vec());
    let cut_push = ScriptBuf::from_bytes(vec![0x4c]);
    for (name, spk, script_sig, stripped) in [
        ("p2wpkh", v0.clone(), none.clone(), true),
        ("p2wsh", program(0x00, 32), none.clone(), true),
        ("p2tr", program(0x51, 32), none.clone(), true),
        ("undefined version", program(0x60, 2), none.clone(), true),
        ("nested", p2sh(&v0), push(&v0), true),
        ("pay to anchor", p2a, none.clone(), false),
        ("legacy", legacy.clone(), none.clone(), false),
        ("p2sh", p2sh(&legacy), push(&legacy), false),
        ("p2sh, no push", p2sh(&v0), none.clone(), false),
        ("p2sh, cut push", p2sh(&v0), cut_push, false),
    ] {
        let vin = |n| tx_in_rbf(Txid::from_byte_array([n; 32]), 0);
        let mut tx = tx_v2(vec![vin(8), vin(9)], vec![op_true_out(1)]);
        tx.input[1].script_sig = script_sig;
        let prevouts = [op_true_out(1), tx_out(1, spk)];
        let fault = rbitcoin_consensus::ConsensusError::Script("any reason".into());
        let err = AcceptError::script(&tx, &prevouts, &fault);
        assert_eq!(err.is_witness_stripped(), stripped, "{name}");
        assert_eq!(
            matches!(
                ActiveMempool::accept_failure_record(&tx, &err),
                Some(AcceptFailureRecord::Invalid(_))
            ),
            !stripped,
            "{name}: txid invalid"
        );
        tx.input[0].witness.push([1u8]);
        let err = AcceptError::script(&tx, &prevouts, &fault);
        assert!(!err.is_witness_stripped(), "{name}: has a witness");
        assert!(
            ActiveMempool::accept_failure_record(&tx, &err).is_none(),
            "{name}: a witness failure is not the txid's"
        );
    }
}

/// A durable removal whose death mark fails reports the failure. The graph
/// entry is already gone and the death stays queued for the next persist.
#[cfg(debug_assertions)]
#[test]
fn remove_txid_reports_a_failed_death_publication() {
    let dir = tmp_dir();
    let (op, txout, utxos) = chain_utxo(100_000);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let tx = spend_tx(op, txout.value.to_sat() - 1_000);
    let txid = tx.compute_txid();
    mp.accept_tx(&tx, &utxos, TIP_OK).unwrap();
    mp.flush().unwrap();
    {
        use rbitcoin_store::io_handle::{arm_fail_pwrite, FaultGuard, IoHandle};
        let slots = IoHandle::from_file(&mp.store.slots_file);
        let meta = IoHandle::from_file(&mp.store.meta_file);
        let _gs = FaultGuard::handle(slots);
        let _gm = FaultGuard::handle(meta);
        arm_fail_pwrite(slots, 1);
        arm_fail_pwrite(meta, 1);
        assert!(
            mp.remove_txid(&txid, BLOCK).is_err(),
            "the death mark failed but the removal returned Ok"
        );
    }
    let mark = dir.join("guard/flush");
    assert!(mark.is_file(), "the failed death left no armed mark");
    // A death-only retry: a full flush would publish the slot DEAD from RAM
    // whether or not the death stayed queued.
    mp.store.sync_deaths().unwrap();
    // Open would replay the armed mark's DEAD image without any retry.
    assert!(!mark.exists(), "the retry did not settle the armed mark");
    // The process dies here: nothing flushes on the way out.
    std::mem::forget(mp);
    let mp = ActiveMempool::open_or_create(&dir).unwrap();
    assert_eq!(mp.live_count(), 0, "the retried death must reach disk");
}

#[test]
fn removals_note_extra_compact_and_deaths_survive_reopen() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[50_000; 7]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let txs: Vec<Transaction> = ops.iter().map(|&op| spend_tx(op, 40_000)).collect();
    let ids: Vec<Txid> = txs.iter().map(|tx| tx.compute_txid()).collect();
    for tx in &txs {
        mp.accept_tx(tx, &utxos, TIP_OK).unwrap();
    }
    mp.flush().unwrap();

    // remove_txid notes extra_compact for compact block fill.
    mp.remove_txid(&ids[0], BLOCK).unwrap();
    assert!(mp.extra_compact_txs().any(|t| t.compute_txid() == ids[0]));

    // remove_live_txids deaths survive reopen.
    assert_eq!(mp.remove_live_txids(&ids[1..3], BLOCK).unwrap(), 2);
    assert_eq!(mp.live_count(), 4);
    drop(mp);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    assert_eq!(mp.live_count(), 4, "flushed strip must not resurrect");

    // remove_block_txids deaths survive reopen.
    let (n, conflicts) = mp.remove_block_txids(&ids[3..5], &[]).unwrap();
    assert_eq!(n, 2);
    assert!(conflicts.is_empty());
    assert_eq!(mp.live_count(), 2);
    drop(mp);
    let mp = ActiveMempool::open_or_create(&dir).unwrap();
    assert_eq!(
        mp.live_count(),
        2,
        "mined txs must not resurrect on restart"
    );
}

fn padded_spend(tag: u8, script_len: usize) -> Transaction {
    let mut tx = spend_tx(
        OutPoint {
            txid: Txid::from_byte_array([tag; 32]),
            vout: 0,
        },
        1_000,
    );
    tx.input[0].script_sig = ScriptBuf::from_bytes(vec![0x00; script_len]);
    tx
}

fn serialized_len(tx: &Transaction) -> usize {
    bitcoin::consensus::encode::serialize(tx).len()
}

fn spend_with_serialized_len(tag: u8, len: usize) -> Transaction {
    // 70_000 keeps the script-length varint in the same width as a
    // multi-megabyte body, so the overhead stays fixed.
    let overhead = serialized_len(&padded_spend(tag, 70_000)) - 70_000;
    let tx = padded_spend(tag, len - overhead);
    assert_eq!(serialized_len(&tx), len);
    assert_eq!(tx.total_size(), len);
    tx
}

fn witness_body(tag: u8, witness_len: usize) -> Transaction {
    let mut tx = padded_spend(tag, 0);
    tx.input[0].witness = Witness::from_slice(&[vec![0u8; witness_len]]);
    tx
}

/// Extra compact pool skips coinbase, enforces `EXTRA_COMPACT_BYTES` (evicting
/// oldest, ignoring oversized, deduplicating re-remember), and accepts exact cap
/// and exact sum-to-cap pairs.
#[test]
fn extra_compact_coinbase_skip_and_byte_cap_bounds() {
    let dir = tmp_dir();
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let cb = Transaction {
        version: Version::ONE,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint::null(),
            script_sig: ScriptBuf::from_bytes(vec![0x01, 0x01]),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![rbitcoin_consensus::testutil::op_true_out(50_0000_0000)],
    };
    assert!(cb.is_coinbase());
    mp.remember_extra_compact(&cb);
    assert_eq!(mp.extra_compact_txs().count(), 0);
    mp.remember_extra_compact(&padded_spend(0x11, 0));
    assert_eq!(mp.extra_compact_txs().count(), 1);

    let first = padded_spend(0x21, 2_000_000);
    let second = padded_spend(0x22, 2_000_000);
    let huge = padded_spend(0x23, EXTRA_COMPACT_BYTES);
    mp.remember_extra_compact(&first);
    mp.remember_extra_compact(&second);
    let held: usize = mp.extra_compact_txs().map(serialized_len).sum();
    assert!(held <= EXTRA_COMPACT_BYTES);
    assert!(mp.extra_by_txid(second.compute_txid()).is_some());
    assert!(mp.extra_by_txid(first.compute_txid()).is_none());
    let kept = mp.extra_compact_txs().count();
    mp.remember_extra_compact(&huge);
    assert!(mp.extra_by_txid(huge.compute_txid()).is_none());
    assert_eq!(mp.extra_compact_txs().count(), kept);
    assert_eq!(
        mp.extra_compact_bytes,
        mp.extra_compact_txs().map(serialized_len).sum::<usize>()
    );
    mp.remember_extra_compact(&second);
    assert_eq!(mp.extra_compact_txs().count(), 1);
    assert_eq!(mp.extra_compact_bytes, serialized_len(&second));

    // Exact byte cap kept, cap+1 rejected, and two bodies summing to cap both kept.
    let exact = spend_with_serialized_len(0x31, EXTRA_COMPACT_BYTES);
    mp.remember_extra_compact(&exact);
    assert!(mp.extra_by_txid(exact.compute_txid()).is_some());
    assert_eq!(mp.extra_compact_bytes, EXTRA_COMPACT_BYTES);
    let over = spend_with_serialized_len(0x32, EXTRA_COMPACT_BYTES + 1);
    mp.remember_extra_compact(&over);
    assert!(mp.extra_by_txid(over.compute_txid()).is_none());
    assert_eq!(mp.extra_compact_bytes, EXTRA_COMPACT_BYTES);

    let left = spend_with_serialized_len(0x41, 1_500_000);
    let right = spend_with_serialized_len(0x42, EXTRA_COMPACT_BYTES - 1_500_000);
    mp.remember_extra_compact(&left);
    mp.remember_extra_compact(&right);
    assert_eq!(mp.extra_compact_txs().count(), 2);
    assert_eq!(mp.extra_compact_bytes, EXTRA_COMPACT_BYTES);
}

/// Extra compact pool evicts oldest at `EXTRA_COMPACT_CAP` and counts witness
/// bytes (`total_size`, not `base_size`) toward the byte cap.
#[test]
fn extra_compact_count_cap_and_witness_bytes() {
    let dir = tmp_dir();
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let over = witness_body(0x71, EXTRA_COMPACT_BYTES);
    assert!(over.total_size() > over.base_size());
    assert!(over.total_size() > EXTRA_COMPACT_BYTES);
    assert!(over.base_size() < EXTRA_COMPACT_BYTES);
    assert_eq!(over.total_size(), serialized_len(&over));
    mp.remember_extra_compact(&over);
    assert!(mp.extra_by_txid(over.compute_txid()).is_none());
    assert_eq!(mp.extra_compact_bytes, 0);

    let kept = witness_body(0x72, 10_000);
    assert!(kept.total_size() > kept.base_size());
    assert!(kept.total_size() <= EXTRA_COMPACT_BYTES);
    mp.remember_extra_compact(&kept);
    assert_eq!(mp.extra_compact_bytes, kept.total_size());

    let dir2 = tmp_dir();
    let mut mp2 = ActiveMempool::open_or_create(&dir2).unwrap();
    let txs: Vec<Transaction> = (0..EXTRA_COMPACT_CAP + 1)
        .map(|i| padded_spend(i as u8, 0))
        .collect();
    for tx in &txs {
        mp2.remember_extra_compact(tx);
    }
    assert_eq!(mp2.extra_compact_txs().count(), EXTRA_COMPACT_CAP);
    assert!(mp2.extra_by_txid(txs[0].compute_txid()).is_none());
    assert!(mp2.extra_by_txid(txs[1].compute_txid()).is_some());
    assert!(mp2
        .extra_by_txid(txs[EXTRA_COMPACT_CAP].compute_txid())
        .is_some());
}

/// Slot table growth under accept: legacy tiny sidecar must not fail as Durable corrupt.
#[test]
fn accept_grows_legacy_tiny_slot_table() {
    use std::fs;
    let dir = tmp_dir();
    fs::create_dir_all(&dir).unwrap();
    // 4-slot meta/slots/body (same layout as store unit test).
    {
        let mut meta = [0u8; 64];
        meta[0..4].copy_from_slice(b"rBMP");
        meta[4..6].copy_from_slice(&2u16.to_le_bytes());
        meta[16..20].copy_from_slice(&4u32.to_le_bytes());
        fs::write(dir.join("meta"), meta).unwrap();
        let mut slots = vec![0u8; 16 + 4 * 48];
        slots[0..4].copy_from_slice(b"rBMP");
        slots[4..6].copy_from_slice(&2u16.to_le_bytes());
        slots[8..12].copy_from_slice(&4u32.to_le_bytes());
        fs::write(dir.join("slots"), &slots).unwrap();
        let mut body = vec![0u8; 16];
        body[0..4].copy_from_slice(b"rBMP");
        body[4..6].copy_from_slice(&2u16.to_le_bytes());
        body[8..16].copy_from_slice(&16u64.to_le_bytes());
        fs::write(dir.join("tx.body"), &body).unwrap();
    }
    // Large weight budget so eviction is not the free-slot path.
    let mut mp = ActiveMempool::open_or_create_with_limit(&dir, 300_000_000).unwrap();
    assert_eq!(mp.store.meta().slot_cap, 4);
    for i in 0..4u8 {
        let op = OutPoint {
            txid: Txid::from_byte_array({
                let mut b = [0xab; 32];
                b[0] = i;
                b
            }),
            vout: 0,
        };
        let mut map = HashMap::new();
        map.insert(op, coin(rbitcoin_consensus::testutil::op_true_out(100_000)));
        let utxos = MapUtxoProvider { map };
        let tx = spend_tx(op, 99_000);
        mp.accept_tx(&tx, &utxos, TIP_OK)
            .unwrap_or_else(|e| panic!("accept {i}: {e}"));
    }
    assert_eq!(mp.live_count(), 4);
    // Fifth must grow slots, not Durable(corrupt: slot table full).
    let op = OutPoint {
        txid: Txid::from_byte_array([0xcd; 32]),
        vout: 0,
    };
    let mut map = HashMap::new();
    map.insert(op, coin(rbitcoin_consensus::testutil::op_true_out(100_000)));
    let utxos = MapUtxoProvider { map };
    let tx = spend_tx(op, 99_000);
    let r = mp.accept_tx(&tx, &utxos, TIP_OK);
    assert!(
        r.is_ok(),
        "expected grow (weight budget has headroom), got {:?}",
        r.err().map(|e| e.to_string())
    );
    assert!(
        mp.store.meta().slot_cap > 4,
        "a full slot table grows before a trim evicts"
    );
    assert_eq!(mp.live_count(), 5);
    let _ = fs::remove_dir_all(&dir);
}

/// P2WSH spend whose witness script holds `n` unexecuted sigops, output an
/// OP_RETURN push of `pad` bytes (Core `mempool_sigoplimit.py` fixture).
fn witness_sigops_spend(n: usize, pad: usize) -> (MapUtxoProvider, Transaction) {
    use bitcoin::opcodes::all::{
        OP_CHECKMULTISIG, OP_CHECKSIG, OP_ENDIF, OP_IF, OP_PUSHNUM_1, OP_RETURN,
    };
    use bitcoin::opcodes::OP_FALSE;
    let mut b = bitcoin::script::Builder::new()
        .push_opcode(OP_FALSE)
        .push_opcode(OP_IF);
    for _ in 0..n / 20 {
        b = b.push_opcode(OP_CHECKMULTISIG);
    }
    for _ in 0..n % 20 {
        b = b.push_opcode(OP_CHECKSIG);
    }
    let ws = b
        .push_opcode(OP_ENDIF)
        .push_opcode(OP_PUSHNUM_1)
        .into_script();
    let op = OutPoint {
        txid: Txid::from_byte_array([0xa3; 32]),
        vout: 0,
    };
    let spk = ScriptBuf::new_p2wsh(&ws.wscript_hash());
    let map = HashMap::from([(
        op,
        coin(rbitcoin_consensus::testutil::tx_out(1_000_000, spk)),
    )]);
    let mut tx = spend_tx(op, 0);
    tx.input[0].witness = Witness::from_slice(&[ws.as_bytes()]);
    let data = bitcoin::script::PushBytesBuf::try_from(vec![b'X'; pad]).unwrap();
    tx.output[0].script_pubkey = bitcoin::script::Builder::new()
        .push_opcode(OP_RETURN)
        .push_slice(data)
        .into_script();
    (MapUtxoProvider { map }, tx)
}

fn vsize_of(tx: &Transaction) -> u64 {
    bitcoin::Weight::from_wu(tx.weight().to_wu()).to_vbytes_ceil()
}

/// Zero-fee parent + heavy-sigop child: 200 sat pays the raw package
/// vsize, not the sigop-adjusted one.
fn cpfp_heavy_child(op: OutPoint) -> (Transaction, Transaction) {
    let parent = spend_tx(op, 100_000);
    let mut child = multisig_outputs_tx(
        OutPoint {
            txid: parent.compute_txid(),
            vout: 0,
        },
        10,
    );
    child.output[0].value = Amount::from_sat(100_000 - 200 - 9);
    (parent, child)
}

/// A parent-then-child package must admit a child that was already parked
/// on that parent, and a failed package must leave that child parked. The
/// admitted child stays parked too, as Core's RPC package leaves it.
#[test]
fn package_admits_its_parked_child() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let parent = rbitcoin_consensus::testutil::tx_v2(
        vec![rbitcoin_consensus::testutil::tx_in_out_rbf(ops[0])],
        vec![
            rbitcoin_consensus::testutil::op_true_out(40_000),
            rbitcoin_consensus::testutil::op_true_out(40_000),
        ],
    );
    let parent_id = parent.compute_txid();
    let child = spend_tx(
        OutPoint {
            txid: parent_id,
            vout: 0,
        },
        39_000,
    );
    let sibling = spend_tx(
        OutPoint {
            txid: parent_id,
            vout: 1,
        },
        39_000,
    );
    let child_id = child.compute_txid();
    let sibling_id = sibling.compute_txid();
    for tx in [&child, &sibling] {
        let err = mp.accept_tx(tx, &utxos, TIP_OK).unwrap_err();
        assert!(
            matches!(err, AcceptError::Orphaned { .. }),
            "spend of the missing parent must park, got {err}"
        );
    }
    let accepted = mp
        .accept_package(&[parent.clone(), child.clone()], &utxos, TIP_OK)
        .expect("package contains the parked child");
    assert_eq!(accepted.len(), 2);
    assert!(mp.graph.contains(&parent_id));
    assert!(mp.graph.contains(&child_id));
    assert!(
        mp.graph.contains(&sibling_id),
        "a parked sibling that is not in the package must still be admitted"
    );
    assert!(mp.orphanage.contains_wtxid(&child.compute_wtxid()));
    assert_eq!(mp.orphan_count(), 1, "only the package member stays parked");
    let _ = std::fs::remove_dir_all(&dir);

    let dir = tmp_dir();
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let parent = spend_tx(ops[1], 99_000);
    let child = spend_tx(
        OutPoint {
            txid: parent.compute_txid(),
            vout: 0,
        },
        98_000,
    );
    let child_id = child.compute_txid();
    let err = mp.accept_tx(&child, &utxos, TIP_OK).unwrap_err();
    assert!(matches!(err, AcceptError::Orphaned { .. }), "{err}");
    let bad = spend_tx(ops[1], 100_000);
    let err = mp
        .accept_package(&[parent, bad], &utxos, TIP_OK)
        .expect_err("second member overspends");
    assert!(
        !matches!(err, AcceptError::Duplicate(id) if id == child_id),
        "a failed package must not report the parked child as a duplicate, got {err}"
    );
    assert!(
        mp.orphanage.contains(&child_id),
        "a failed package must leave the parked child in the orphanage"
    );
    assert!(!mp.graph.contains(&child_id));
}

/// One parent arriving must leave an orphan that still misses the other.
#[test]
fn promote_keeps_orphan_that_still_misses_a_parent() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let parent_a = spend_tx(ops[0], 99_000);
    let parent_b = spend_tx(ops[1], 99_000);
    let child = rbitcoin_consensus::testutil::tx_v2(
        vec![
            rbitcoin_consensus::testutil::tx_in_rbf(parent_a.compute_txid(), 0),
            rbitcoin_consensus::testutil::tx_in_rbf(parent_b.compute_txid(), 0),
        ],
        vec![rbitcoin_consensus::testutil::op_true_out(197_000)],
    );
    let child_id = child.compute_txid();
    let err = mp.accept_tx(&child, &utxos, TIP_OK).unwrap_err();
    assert!(
        matches!(err, AcceptError::Orphaned { .. }),
        "child waits on both parents, got {err}"
    );
    mp.accept_tx(&parent_a, &utxos, TIP_OK)
        .expect("first parent");
    assert!(
        mp.orphanage.contains(&child_id),
        "child still missing the second parent must stay parked"
    );
    assert!(!mp.graph.contains(&child_id));
    mp.accept_tx(&parent_b, &utxos, TIP_OK)
        .expect("second parent");
    assert!(
        mp.graph.contains(&child_id),
        "both parents present must admit the parked child"
    );
    assert_eq!(mp.orphan_count(), 0);
}

/// Conflicts removed by a replacement come back after that replacement's
/// package child is evicted, even when the rolling floor now prices them
/// out. Includes a CPFP parent that cannot pay min relay alone.
///
/// The child spends the low-fee anchor. The replacement does not: the
/// anchor is not a parent of the conflict.
#[test]
fn failed_replacement_restores_below_floor_and_cpfp_set() {
    let value = 50_000_000u64;
    let dir = tmp_dir();
    let utxos = coins(&[(0x11, value), (0x22, value)]);
    let anchor_op = OutPoint {
        txid: Txid::from_byte_array([0x11; 32]),
        vout: 0,
    };
    let low_op = OutPoint {
        txid: Txid::from_byte_array([0x22; 32]),
        vout: 0,
    };
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let anchor_wu = fat_spend(anchor_op, value, 0).weight().to_wu();
    let victim_wu = spend_tx_fee(low_op, value, 0).weight().to_wu();
    mp.max_weight = anchor_wu + victim_wu + 500;
    let floor = mp.mempool_min_fee_sat_kvb();
    let anchor = fat_spend(anchor_op, value, fee_at_least(anchor_wu, floor));
    let victim_fee = fee_at_least(victim_wu, floor);
    let victim = spend_tx_fee(low_op, value, victim_fee);
    let victim_id = victim.compute_txid();
    let victim_rate = policy::fee_rate_sat_per_kvb(victim_fee, victim_wu);
    mp.accept_tx(&anchor, &utxos, TIP_OK).expect("anchor");
    mp.accept_tx(&victim, &utxos, TIP_OK)
        .expect("victim at the pre-eviction floor");
    let replacement = spend_tx_fee(low_op, value, 30_000);
    let replacement_id = replacement.compute_txid();
    let held = anchor_wu + replacement.weight().to_wu();
    assert!(
        held <= mp.max_weight,
        "replacement must fit beside the anchor"
    );
    let child = child_evicted_with_anchor(&replacement, &anchor, 50_000, mp.max_weight - held);
    let err = mp
        .accept_package(&[replacement, child], &utxos, TIP_OK)
        .expect_err("child over budget");
    assert!(matches!(err, AcceptError::Policy("mempool full")), "{err}");
    let enforced = mp.mempool_min_fee_sat_kvb();
    assert!(
        enforced > victim_rate,
        "eviction must price out the victim ({victim_rate} vs {enforced})"
    );
    assert!(!mp.graph.contains(&replacement_id));
    assert!(
        mp.graph.contains(&victim_id),
        "below-floor conflict must stay"
    );
    // The child left with the anchor before it committed, and the victim is
    // back. Only the anchor left for good.
    let left: Vec<(Txid, RemovalReason)> = mp
        .removed_rows()
        .rows
        .iter()
        .map(|r| (r.txid, r.reason))
        .collect();
    assert_eq!(
        left,
        vec![(anchor.compute_txid(), RemovalReason::SizeLimit)]
    );
    assert_eq!(mp.orphan_count(), 0);
    let _ = std::fs::remove_dir_all(&dir);

    let dir = tmp_dir();
    let utxos = coins(&[(0x41, value), (0x42, value)]);
    let anchor_op = OutPoint {
        txid: Txid::from_byte_array([0x41; 32]),
        vout: 0,
    };
    let parent_op = OutPoint {
        txid: Txid::from_byte_array([0x42; 32]),
        vout: 0,
    };
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let (parent, child) = cpfp_child_sorts_first(parent_op, value);
    assert!(child.compute_txid() < parent.compute_txid());
    let anchor_wu = fat_spend(anchor_op, value, 0).weight().to_wu();
    mp.max_weight = anchor_wu + parent.weight().to_wu() + child.weight().to_wu() + 500;
    let floor = mp.mempool_min_fee_sat_kvb();
    let anchor = fat_spend(anchor_op, value, fee_at_least(anchor_wu, floor));
    mp.accept_tx(&anchor, &utxos, TIP_OK).expect("anchor");
    mp.accept_package(&[parent.clone(), child.clone()], &utxos, TIP_OK)
        .expect("CPFP package");
    let replacement = spend_tx_fee(parent_op, value, 90_000);
    let held = anchor.weight().to_wu() + replacement.weight().to_wu();
    assert!(
        held <= mp.max_weight,
        "replacement must fit beside the anchor"
    );
    let over = child_evicted_with_anchor(&replacement, &anchor, 50_000, mp.max_weight - held);
    let err = mp
        .accept_package(&[replacement, over], &utxos, TIP_OK)
        .expect_err("child over budget");
    assert!(matches!(err, AcceptError::Policy("mempool full")), "{err}");
    assert!(
        mp.graph.contains(&parent.compute_txid()),
        "below-min-relay parent must stay"
    );
    assert!(
        mp.graph.contains(&child.compute_txid()),
        "paying child must stay"
    );
    assert_eq!(mp.orphan_count(), 0);
}

/// A conflict put back after a failed replacement keeps the accept time it
/// was admitted with. The sidecar must not take the restore instant.
#[test]
fn failed_replacement_restore_keeps_accept_time_on_disk() {
    let value = 50_000_000u64;
    let dir = tmp_dir();
    let utxos = coins(&[(0x11, value), (0x22, value)]);
    let anchor_op = OutPoint {
        txid: Txid::from_byte_array([0x11; 32]),
        vout: 0,
    };
    let low_op = OutPoint {
        txid: Txid::from_byte_array([0x22; 32]),
        vout: 0,
    };
    let clock = Arc::new(AtomicU64::new(0));
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    mp.set_node_clock(Arc::clone(&clock));
    let anchor_wu = fat_spend(anchor_op, value, 0).weight().to_wu();
    let victim_wu = spend_tx_fee(low_op, value, 0).weight().to_wu();
    mp.max_weight = anchor_wu + victim_wu + 500;
    let floor = mp.mempool_min_fee_sat_kvb();
    let anchor = fat_spend(anchor_op, value, fee_at_least(anchor_wu, floor));
    let victim = spend_tx_fee(low_op, value, fee_at_least(victim_wu, floor));
    let victim_id = victim.compute_txid();
    let t0 = 1_700_000_000u64;
    clock.store(t0, Ordering::Relaxed);
    mp.accept_tx(&anchor, &utxos, TIP_OK).expect("anchor");
    mp.accept_tx(&victim, &utxos, TIP_OK).expect("victim");
    clock.store(t0 + 600, Ordering::Relaxed);
    let replacement = spend_tx_fee(low_op, value, 30_000);
    let held = anchor_wu + replacement.weight().to_wu();
    assert!(
        held <= mp.max_weight,
        "replacement must fit beside the anchor"
    );
    let child = child_evicted_with_anchor(&replacement, &anchor, 50_000, mp.max_weight - held);
    let err = mp
        .accept_package(&[replacement, child], &utxos, TIP_OK)
        .expect_err("child over budget");
    assert!(matches!(err, AcceptError::Policy("mempool full")), "{err}");
    assert!(mp.graph.contains(&victim_id), "conflict restored");
    mp.store.flush().unwrap();
    drop(mp);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let loaded = mp.take_loaded_accept_times();
    let at = loaded
        .iter()
        .find(|(t, _, _)| *t == victim_id)
        .map(|(_, _, s)| *s);
    assert_eq!(at, Some(t0), "restored conflict keeps its accept time");
}

/// A package member that replaced a conflict, followed by a member that
/// fails, rolls back. The restored conflict keeps its own accept time.
#[test]
fn package_rollback_restore_keeps_accept_time_on_disk() {
    let value = 50_000_000u64;
    let dir = tmp_dir();
    let utxos = coins(&[(0x33, value)]);
    let op = OutPoint {
        txid: Txid::from_byte_array([0x33; 32]),
        vout: 0,
    };
    let clock = Arc::new(AtomicU64::new(0));
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    mp.set_node_clock(Arc::clone(&clock));
    let low = spend_tx_fee(op, value, 1_000);
    let low_id = low.compute_txid();
    let high = spend_tx_fee(op, value, 100_000);
    let mut bad_child = spend_tx_fee(
        OutPoint {
            txid: high.compute_txid(),
            vout: 0,
        },
        high.output[0].value.to_sat(),
        10_000,
    );
    bad_child.input[0].witness = Witness::from_slice(&[vec![0x01], vec![0x50, 0x01]]);
    let t0 = 1_700_000_000u64;
    clock.store(t0, Ordering::Relaxed);
    mp.accept_tx(&low, &utxos, TIP_OK).expect("low");
    clock.store(t0 + 600, Ordering::Relaxed);
    mp.accept_package(&[high.clone(), bad_child], &utxos, TIP_OK)
        .expect_err("annex child fails");
    assert!(!mp.graph.contains(&high.compute_txid()));
    assert!(mp.graph.contains(&low_id), "victim restored");
    mp.store.flush().unwrap();
    drop(mp);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let at = mp
        .take_loaded_accept_times()
        .iter()
        .find(|(t, _, _)| *t == low_id)
        .map(|(_, _, s)| *s);
    assert_eq!(at, Some(t0), "restored victim keeps its accept time");
}

fn coins(specs: &[(u8, u64)]) -> MapUtxoProvider {
    let mut map = HashMap::new();
    for &(tag, value) in specs {
        let op = OutPoint {
            txid: Txid::from_byte_array([tag; 32]),
            vout: 0,
        };
        map.insert(op, coin(rbitcoin_consensus::testutil::op_true_out(value)));
    }
    MapUtxoProvider { map }
}

fn spend_tx_fee(op: OutPoint, input_value: u64, fee: u64) -> Transaction {
    spend_tx(op, input_value - fee)
}

fn fat_spend(op: OutPoint, input_value: u64, fee: u64) -> Transaction {
    let mut fat = Vec::new();
    for _ in 0..6 {
        fat.push(0x4d);
        fat.extend_from_slice(&520u16.to_le_bytes());
        fat.extend(std::iter::repeat_n(0u8, 520));
        fat.push(0x75);
    }
    fat.push(0x51);
    let mut tx = spend_tx_fee(op, input_value, fee);
    tx.output[0].script_pubkey = ScriptBuf::from_bytes(fat);
    tx
}

fn fee_at_least(weight: u64, sat_kvb: u64) -> u64 {
    let vsize = weight.div_ceil(4);
    vsize.saturating_mul(sat_kvb).div_ceil(1000).max(1)
}

/// Package child of `replacement` that also spends `anchor`.
///
/// Weight above `over_wu` (the room left after the replacement sits beside
/// the anchor) makes eviction drop this child with the anchor.
fn child_evicted_with_anchor(
    replacement: &Transaction,
    anchor: &Transaction,
    fee: u64,
    over_wu: u64,
) -> Transaction {
    let input_value = replacement.output[0].value.to_sat() + anchor.output[0].value.to_sat();
    let mut n = 1usize;
    loop {
        let tx = rbitcoin_consensus::testutil::tx_v2(
            vec![
                rbitcoin_consensus::testutil::tx_in_rbf(replacement.compute_txid(), 0),
                rbitcoin_consensus::testutil::tx_in_rbf(anchor.compute_txid(), 0),
            ],
            vec![rbitcoin_consensus::testutil::tx_out(
                input_value - fee,
                ScriptBuf::from_bytes(vec![0x51; n]),
            )],
        );
        if tx.weight().to_wu() > over_wu {
            return tx;
        }
        n += 32;
        assert!(n < 10_000, "package child never got heavy enough");
    }
}

fn cpfp_child_sorts_first(parent_op: OutPoint, input_value: u64) -> (Transaction, Transaction) {
    for n in 0..10_000u32 {
        let mut parent = spend_tx_fee(parent_op, input_value, 1);
        parent.lock_time = LockTime::from_consensus(n);
        let child = spend_tx(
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
fn relay_floor_generation_and_sidecar_persist_are_the_stored_values() {
    let dir = tmp_dir();
    let (op, _, utxos) = chain_utxo(100_000);
    let tx = spend_tx(op, 90_000);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    assert_eq!(
        mp.min_relay_sat_kvb(),
        rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB
    );
    mp.set_min_relay_sat_kvb(50_000);
    assert_eq!(mp.min_relay_sat_kvb(), 50_000);
    mp.store.set_now_ms(0);
    mp.flush().unwrap();
    mp.flush().unwrap();
    assert_eq!(mp.generation(), 2);
    let txid = tx.compute_txid();
    mp.accept_tx(&tx, &utxos, TIP_OK).unwrap();
    mp.store
        .set_now_ms(rbitcoin_mempool::store::PERSIST_INTERVAL_MS);
    mp.persist_due().unwrap();
    drop(mp);
    let mp = ActiveMempool::open_or_create(&dir).unwrap();
    assert_eq!(mp.live_count(), 1, "persist_due wrote {txid}");
    let _ = std::fs::remove_dir_all(&dir);

    let dir = tmp_dir();
    let (op, _, utxos) = chain_utxo(100_000);
    let tx = spend_tx(op, 90_000);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    mp.store.set_now_ms(0);
    mp.accept_tx(&tx, &utxos, TIP_OK).unwrap();
    mp.store
        .set_now_ms(rbitcoin_mempool::store::PERSIST_INTERVAL_MS);
    mp.persist_if_dirty().unwrap();
    drop(mp);
    let mp = ActiveMempool::open_or_create(&dir).unwrap();
    assert_eq!(mp.live_count(), 1, "persist_if_dirty wrote the admit");
}

/// Dead-slot quarter of the slot cap. Compacting or not leaves the same
/// live txs a client reads back. A session runs this when dead slots
/// reach a quarter of the table; the pin uses a 4-slot and a 5-slot cap
/// because the default table never gets there in a journey.
#[test]
fn maybe_compact_runs_when_dead_catches_live_or_nothing_live_remains() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 80_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let _a = mp
        .accept_tx(&spend_tx(ops[0], 90_000), &utxos, TIP_OK)
        .unwrap();
    let b = mp
        .accept_tx(&spend_tx(ops[1], 70_000), &utxos, TIP_OK)
        .unwrap();
    mp.store.mark_slot_dead(b.slot).unwrap();
    let (_f, live, dead) = mp.store.slot_stats();
    assert_eq!((live, dead), (1, 1));
    assert!(mp.maybe_compact().unwrap().is_some());
    let _ = std::fs::remove_dir_all(&dir);

    let dir = tmp_dir();
    let (op, _, utxos) = chain_utxo(100_000);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let a = mp.accept_tx(&spend_tx(op, 90_000), &utxos, TIP_OK).unwrap();
    mp.store.mark_slot_dead(a.slot).unwrap();
    let (_f, live, dead) = mp.store.slot_stats();
    assert_eq!((live, dead), (0, 1));
    assert!(mp.maybe_compact().unwrap().is_some());
    let _ = std::fs::remove_dir_all(&dir);

    // Quarter of a cap of 4 is one dead slot, still under the live count.
    // `dead * 4 >= cap` compacts; `dead / 4 >= cap` does not.
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 90_000, 80_000, 70_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let mut slots = Vec::new();
    for (op, value) in ops.iter().zip([90_000, 80_000, 70_000, 60_000]) {
        slots.push(
            mp.accept_tx(&spend_tx(*op, value), &utxos, TIP_OK)
                .unwrap()
                .slot,
        );
    }
    mp.store.testing_set_slot_cap(mp.store.live_count());
    mp.store.mark_slot_dead(slots[0]).unwrap();
    let (_f, live, dead) = mp.store.slot_stats();
    assert_eq!((mp.store.meta().slot_cap, live, dead), (4, 3, 1));
    assert!(
        mp.maybe_compact().unwrap().is_some(),
        "one dead slot is a quarter of a 4-slot table"
    );
    let _ = std::fs::remove_dir_all(&dir);

    // Cap 5, one dead, three live: `dead * 4 >= cap` is false and dead is
    // still under live. `dead + 4 >= cap` would compact.
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 90_000, 80_000, 70_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let mut slots = Vec::new();
    for (op, value) in ops.iter().zip([90_000, 80_000, 70_000, 60_000]) {
        slots.push(
            mp.accept_tx(&spend_tx(*op, value), &utxos, TIP_OK)
                .unwrap()
                .slot,
        );
    }
    mp.store.testing_set_slot_cap(5);
    mp.store.mark_slot_dead(slots[0]).unwrap();
    let (_f, live, dead) = mp.store.slot_stats();
    assert_eq!((mp.store.meta().slot_cap, live, dead), (5, 3, 1));
    assert!(
        mp.maybe_compact().unwrap().is_none(),
        "one dead slot is under a quarter of a 5-slot table and under the live count"
    );
}

/// The pool is at its live limit and its weight limit. A new tx that pays
/// less than every resident is the one the trim drops.
#[test]
fn a_tx_that_pays_less_than_every_resident_takes_no_slot() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000, 100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let residents = [
        spend_tx(ops[0], 90_000),
        spend_tx(ops[1], 80_000),
        spend_tx(ops[2], 70_000),
    ];
    for tx in &residents {
        mp.accept_tx(tx, &utxos, TIP_OK).unwrap();
    }
    rbitcoin_mempool::testutil::pin_live_limit(&mut mp.store);
    mp.max_weight = mp.graph.total_weight();
    let cheap = ver_tx(&[ops[3]], 2, vec![pay(49_500), pay(49_500)]);
    assert!(cheap.weight().to_wu() > residents[0].weight().to_wu());
    let err = mp.accept_tx(&cheap, &utxos, TIP_OK).unwrap_err();
    assert!(matches!(err, AcceptError::Policy("mempool full")), "{err}");
    for tx in &residents {
        assert!(mp.graph.contains(&tx.compute_txid()), "resident stays");
    }
}

/// A pool saved with every slot taken is over its live limit when it loads.
/// The next admit makes room before it needs a slot, and says what left. A
/// reorg starts with the same room.
#[test]
fn a_pool_with_no_slot_left_makes_room_for_the_next_tx() {
    let full = || {
        let dir = tmp_dir();
        let (ops, utxos) = chain_coins(&[100_000; 5]);
        let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
        let ids = [90_000, 80_000, 70_000, 60_000].map(|value| {
            let op = ops[(90_000 - value) as usize / 10_000];
            mp.accept_tx(&spend_tx(op, value), &utxos, TIP_OK)
                .unwrap()
                .txid
        });
        mp.store.testing_set_slot_cap(4);
        mp.store.slot_max = 4;
        mp.store.live_limit = 2;
        (dir, mp, ids, spend_tx(ops[4], 50_000), utxos)
    };
    let (_dir, mut mp, ids, new, utxos) = full();
    let new_op = new.input[0].previous_output;
    let r = mp.accept_tx(&new, &utxos, TIP_OK).expect("it pays most");
    assert_eq!(
        BTreeSet::from_iter(r.evicted),
        BTreeSet::from_iter(ids[..3].to_vec())
    );
    assert_eq!(package_live_set(&mp), BTreeSet::from([ids[3], r.txid]));

    let (_dir, mut mp, ids, new, utxos) = full();
    let low = ver_tx(&[new.input[0].previous_output], 2, vec![pay(99_900)]);
    mp.accept_tx(&low, &utxos, TIP_OK).unwrap_err();
    assert_eq!(
        BTreeSet::from_iter(mp.take_failed_evictions()),
        BTreeSet::from_iter(ids[..2].to_vec())
    );

    // The room it makes can cost the new tx its own parent.
    let (_dir, mut mp, ids, _, utxos) = full();
    let orphaned = spend_tx(OutPoint::new(ids[0], 0), 10_000);
    mp.accept_tx(&orphaned, &utxos, TIP_OK).unwrap_err();
    assert_eq!(package_live_set(&mp), BTreeSet::from([ids[2], ids[3]]));

    // A package makes room too, before its first member.
    let (_dir, mut mp, ids, new, utxos) = full();
    mp.accept_package(std::slice::from_ref(&new), &utxos, TIP_OK)
        .expect("it pays most");
    assert_eq!(
        package_live_set(&mp),
        BTreeSet::from([ids[3], new.compute_txid()])
    );

    // It says what left for it when a later member is refused.
    let (_dir, mut mp, ids, new, utxos) = full();
    let bad = spend_tx(OutPoint::new(new.compute_txid(), 0), 60_000);
    mp.accept_package(&[new, bad], &utxos, TIP_OK).unwrap_err();
    assert_eq!(
        BTreeSet::from_iter(mp.take_failed_evictions()),
        BTreeSet::from_iter(ids[..2].to_vec())
    );

    // A member that leaves for a later one is not among those.
    let (_dir, mut mp, ids, _, utxos) = full();
    mp.store.live_limit = 3;
    let cheap = spend_tx(new_op, 85_000);
    let child = spend_tx(OutPoint::new(cheap.compute_txid(), 0), 10_000);
    mp.accept_package(&[cheap, child], &utxos, TIP_OK)
        .unwrap_err();
    assert_eq!(mp.take_failed_evictions(), vec![ids[0]]);

    let (_dir, mut mp, ids, _, _) = full();
    assert_eq!(
        BTreeSet::from_iter(mp.begin_reorg()),
        BTreeSet::from_iter(ids[..2].to_vec())
    );
    assert_eq!(mp.end_reorg(), Vec::new());
}

/// A pool at its live limit reuses the slot the last trim freed, so the dead
/// payload that slot named stays in the body while the new admit appends.
/// One slot is dead after every admit, so a body that only compacts on dead
/// slots grows with the churn. Sustained admission must
/// compact the orphaned bytes too.
#[test]
fn sustained_slot_reuse_compacts_the_dead_body() {
    let dir = tmp_dir();
    let values = [10_000_000u64; 64];
    let (ops, utxos) = chain_coins(&values);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let pad = ScriptBuf::from_bytes(vec![0x51; 9_000]);
    let padded_spend = |op: OutPoint, fee: u64| {
        let mut tx = spend_tx(op, 10_000_000 - fee - 10_000);
        for _ in 0..10 {
            tx.output.push(bitcoin::TxOut {
                value: Amount::from_sat(1_000),
                script_pubkey: pad.clone(),
            });
        }
        tx
    };
    for op in &ops[..16] {
        mp.accept_tx(&padded_spend(*op, 10_000), &utxos, TIP_OK)
            .unwrap();
    }
    rbitcoin_mempool::testutil::pin_live_limit(&mut mp.store);
    let live_body = mp.store.body_logical_len().unwrap();
    assert!(
        live_body as u64 >= rbitcoin_mempool::store::Mempool::MIN_COMPACT_ORPHAN_BYTES,
        "live body must exceed orphan floor so slot-reuse compaction is exercised, got {live_body}"
    );
    for (i, op) in ops[16..].iter().enumerate() {
        // Each admit raises the evicted-rate floor, so the next one pays more
        // than the chunk the last admit evicted.
        let fee = 12_000 + i as u64 * 1_500;
        mp.accept_tx(&padded_spend(*op, fee), &utxos, TIP_OK)
            .unwrap();
    }
    let (_free, live, dead) = mp.store.slot_stats();
    assert_eq!((live, dead), (16, 1), "each admit reused a slot");
    let body = mp.store.body_logical_len().unwrap();
    assert!(
        body <= live_body * 5 / 2 + 512,
        "48 slot reuses grew the body from {live_body} to {body}"
    );
    mp.flush().unwrap();
    let on_disk = std::fs::metadata(dir.join("tx.body")).unwrap().len() as u64;
    assert!(
        on_disk <= live_body as u64 * 5 / 2 + 512,
        "48 slot reuses grew the on-disk body to {on_disk} (live was {live_body})"
    );
    let mp = ActiveMempool::open_or_create(&dir).unwrap();
    assert_eq!(mp.live_count(), 16, "the compacted live set reopens");
}

/// A package rollback re-inserts each replaced tx's trust mark after unlinking
/// it, then re-accepts the victims one at a time. A compact between two
/// re-accepts sees the still-dead victim only in the old set; its mark must
/// survive or the warn-and-applied tx fails its restore.
#[test]
fn restored_victims_keep_their_trust_across_a_compaction() {
    let dir = tmp_dir();
    let tip = ChainTipCtx {
        height: 100,
        mtp: u32::MAX,
    };
    let (ops, utxos) = chain_coins(&[100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let mut victims = Vec::new();
    for op in ops {
        let mut tx = spend_tx(op, 90_000);
        tx.lock_time = LockTime::from_height(500).unwrap();
        tx.input[0].sequence = Sequence::from_consensus(0xffff_fffe);
        let txid = tx.compute_txid();
        let wtxid = tx.compute_wtxid();
        let slot = mp
            .store
            .append_live_tx(&tx, &txid, &wtxid, 10_000, tx.weight().to_wu(), 0, 1, &[])
            .unwrap();
        mp.store.mark_slot_dead(slot).unwrap();
        mp.trust_kept.insert(txid);
        victims.push(tx);
    }
    // Add orphaned bytes past MIN_COMPACT_ORPHAN_BYTES so the first restore
    // triggers body compaction while the victims stay standard-sized.
    let pad = ScriptBuf::from_bytes(vec![0x51; 9_000]);
    let mut big_dead = victims[0].clone();
    for _ in 0..10 {
        big_dead.output.push(bitcoin::TxOut {
            value: Amount::from_sat(1_000),
            script_pubkey: pad.clone(),
        });
    }
    let mut nonce = 1u32;
    while !mp.store.body_compaction_due().unwrap() {
        let mut t = big_dead.clone();
        t.lock_time = LockTime::from_height(nonce).unwrap();
        nonce += 1;
        let slot = mp
            .store
            .append_live_tx(
                &t,
                &t.compute_txid(),
                &t.compute_wtxid(),
                1_000,
                t.weight().to_wu(),
                0,
                1,
                &[],
            )
            .unwrap();
        mp.store.mark_slot_dead(slot).unwrap();
    }
    assert!(
        mp.store.body_compaction_due().unwrap(),
        "the rollback left dead payloads that the first restore reclaims"
    );
    let restored = mp.restore_victims(
        &victims,
        &HashMap::new(),
        &utxos,
        tip,
        RestoreOrphans::Defer,
    );
    assert_eq!(restored.len(), 2, "both warn-and-applied victims restored");
    for tx in &victims {
        assert!(mp.graph.contains(&tx.compute_txid()));
    }
}

/// Prepare/commit duplicate gap, Core `IsChildWithParentsTree`, and recent-reject/extra caps.
#[test]
fn duplicate_commit_package_tree_and_recent_reject_caps() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 50_000, 40_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

    // Duplicate commit after prepare returns Duplicate.
    let tx = spend_tx(ops[0], 90_000);
    let prep = mp
        .prepare_admit(&tx, &utxos, TIP_OK, prepare_opts(false))
        .unwrap();
    mp.accept_tx(&tx, &utxos, TIP_OK).unwrap();
    let err = mp
        .commit_after_script(Arc::new(tx.clone()), prep)
        .unwrap_err();
    assert!(matches!(err, AcceptError::Duplicate(_)), "got {err}");

    // Core `IsChildWithParentsTree` shape checks.
    let child = spend_tx(OutPoint::new(tx.compute_txid(), 0), 80_000);
    assert!(!ActiveMempool::package_is_child_with_parents_tree(
        std::slice::from_ref(&tx)
    ));
    assert!(ActiveMempool::package_is_child_with_parents_tree(&[
        tx.clone(),
        child.clone()
    ]));
    assert!(!ActiveMempool::package_is_child_with_parents_tree(&[
        child.clone(),
        tx.clone()
    ]));
    let mut grandchild = child.clone();
    grandchild.input.push(TxIn {
        previous_output: OutPoint::new(child.compute_txid(), 0),
        ..child.input[0].clone()
    });
    assert!(!ActiveMempool::package_is_child_with_parents_tree(&[
        tx, child, grandchild
    ]));

    // Extra-txn map + recent_invalid cap keeps oldest and ignores past-cap ids.
    let t1 = spend_tx(ops[1], 40_000);
    let t2 = spend_tx(ops[2], 30_000);
    mp.note_extra(&t1);
    mp.note_extra(&t2);
    assert!(mp.extra_by_txid(t1.compute_txid()).is_some());
    assert!(mp.extra_by_txid(t2.compute_txid()).is_some());

    let first = Txid::from_byte_array({
        let mut b = [0u8; 32];
        b[0] = 1;
        b
    });
    let second = Txid::from_byte_array([0x22; 32]);
    mp.note_invalid(first);
    mp.note_invalid(second);
    assert!(mp.recent_invalid.contains(&first));
    assert!(mp.recent_invalid.contains(&second));
    for i in 2..4_097u32 {
        let mut b = [0u8; 32];
        b[0..4].copy_from_slice(&i.to_le_bytes());
        mp.note_invalid(Txid::from_byte_array(b));
    }
    let extra = Txid::from_byte_array([0xff; 32]);
    mp.note_invalid(extra);
    assert!(mp.recent_invalid.contains(&first));
    assert!(!mp.recent_invalid.contains(&extra));
    assert_eq!(mp.recent_invalid.len(), RECENT_INVALID_CAP);
}

/// Issue #1923: a parent and child at the same feerate are two chunks, as in
/// Core, and the child is the worst one. With room for the parent alone, the
/// child's admit evicts the child itself, as Core `TrimToSize` does: the
/// parent stays, the child is refused as `mempool full`, and the pool is back
/// within the cap. Sparing the new tx would keep it over the cap.
#[test]
fn equal_feerate_chain_evicts_only_the_tail_chunk() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let parent = spend_tx(ops[0], 95_000);
    let child = spend_tx(out_of(&parent, 0), 90_000);
    assert_eq!(parent.weight(), child.weight(), "same fee and weight");
    let (p, c) = (parent.compute_txid(), child.compute_txid());

    // The chunking at equal feerate: two chunks, the child last and worst.
    let roomy_dir = tmp_dir();
    let mut roomy = ActiveMempool::open_or_create(&roomy_dir).unwrap();
    roomy.accept_tx(&parent, &utxos, TIP_OK).unwrap();
    roomy.accept_tx(&child, &utxos, TIP_OK).unwrap();
    let chunks: Vec<Vec<Txid>> = roomy
        .graph
        .cluster_of(&p)
        .unwrap()
        .chunks
        .iter()
        .map(|ch| ch.txids.clone())
        .collect();
    assert_eq!(chunks, vec![vec![p], vec![c]]);
    assert_eq!(roomy.graph.worst_chunk().unwrap().1.txids, vec![c]);

    mp.max_weight = parent.weight().to_wu();
    mp.accept_tx(&parent, &utxos, TIP_OK).unwrap();
    let err = mp.accept_tx(&child, &utxos, TIP_OK).unwrap_err();
    assert!(
        matches!(err, AcceptError::Policy("mempool full")),
        "{err:?}"
    );
    assert!(mp.graph.contains(&p), "parent stays");
    assert!(!mp.graph.contains(&c), "the tail chunk is evicted");
    assert!(
        mp.graph.total_weight() <= mp.max_weight,
        "back within the cap"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A replacement that is the worst chunk alone in a full pool is not refused
/// by its own trim. Its conflict is already unlinked by then, and a refusal
/// would leave neither tx in the pool. The trim goes on past it and drops
/// the next worst chunk, so the pool ends within its cap.
#[test]
fn replacement_is_spared_by_its_own_trim() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let better = spend_tx(ops[1], 50_000);
    let old = spend_tx(ops[0], 99_000);
    mp.accept_tx(&better, &utxos, TIP_OK).unwrap();
    mp.accept_tx(&old, &utxos, TIP_OK).unwrap();

    // Heavier than `old`, at a feerate above `old` and below `better`, so it
    // is the worst chunk. The cap fits it alone but not beside `better`.
    let fat_wu = fat_spend(ops[0], 100_000, 0).weight().to_wu();
    let replacement = fat_spend(ops[0], 100_000, fee_at_least(fat_wu, 20_000));
    assert!(replacement.weight().to_wu() > old.weight().to_wu());
    mp.max_weight = replacement.weight().to_wu() + better.weight().to_wu() - 1;
    let r = mp
        .accept_tx(&replacement, &utxos, TIP_OK)
        .expect("the replacement is not refused by its own trim");
    assert_eq!(r.replaced, vec![old.compute_txid()]);
    assert_eq!(r.evicted, vec![better.compute_txid()]);
    assert!(mp.graph.contains(&replacement.compute_txid()));
    assert!(!mp.graph.contains(&old.compute_txid()));
    assert!(!mp.graph.contains(&better.compute_txid()));
    assert!(mp.graph.total_weight() <= mp.max_weight, "within the cap");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A conflict a failed replacement put back is spared by the weight trim
/// when it is the worst chunk alone, so admissions that ran while it was out
/// cannot cost it its place. The same tx as a new admit is trimmed, as in
/// Core.
#[test]
fn restored_conflict_is_spared_by_the_weight_trim() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let better = spend_tx(ops[1], 90_000);
    let restored = spend_tx(ops[0], 99_000);
    mp.accept_tx(&better, &utxos, TIP_OK).unwrap();
    mp.max_weight = better.weight().to_wu();

    // A new admit in the same state is the worst chunk and is refused.
    let fresh_dir = tmp_dir();
    let mut fresh = ActiveMempool::open_or_create(&fresh_dir).unwrap();
    fresh.accept_tx(&better, &utxos, TIP_OK).unwrap();
    fresh.max_weight = better.weight().to_wu();
    let err = fresh.accept_tx(&restored, &utxos, TIP_OK).unwrap_err();
    assert!(
        matches!(err, AcceptError::Policy("mempool full")),
        "{err:?}"
    );
    assert!(!fresh.graph.contains(&restored.compute_txid()));

    // Spared, it stays and the trim drops the next worst chunk instead.
    mp.reaccept_already_admitted(&restored, None, &utxos, TIP_OK)
        .expect("a restored conflict is not trimmed");
    assert!(
        mp.graph.contains(&restored.compute_txid()),
        "restored stays"
    );
    assert!(!mp.graph.contains(&better.compute_txid()), "better goes");
    assert!(mp.graph.total_weight() <= mp.max_weight, "within the cap");

    // When nothing else is left to drop and it is still over the cap, it
    // goes too.
    let tight_dir = tmp_dir();
    let mut tight = ActiveMempool::open_or_create(&tight_dir).unwrap();
    tight.accept_tx(&better, &utxos, TIP_OK).unwrap();
    tight.max_weight = restored.weight().to_wu() - 1;
    let err = tight
        .reaccept_already_admitted(&restored, None, &utxos, TIP_OK)
        .unwrap_err();
    assert!(
        matches!(err, AcceptError::Policy("mempool full")),
        "{err:?}"
    );
    assert!(!tight.graph.contains(&restored.compute_txid()));
    assert!(
        tight.graph.total_weight() <= tight.max_weight,
        "within the cap"
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&fresh_dir);
    let _ = std::fs::remove_dir_all(&tight_dir);
}

/// A restored child that is its cluster's tail is spared, and the index
/// holds only that tail. Its sibling, an earlier chunk of the same cluster
/// at 10 sat/vB, is still the next victim, not an unrelated 20 sat/vB tx.
#[test]
fn spared_tail_trim_takes_its_lower_feerate_sibling() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let wu = spend_tx(OutPoint::null(), 0).weight().to_wu();
    let parent = fan_out(ops[0], &[40_000, 40_000]);
    let sibling = spend_tx(out_of(&parent, 0), 40_000 - fee_at_least(wu, 10_000));
    let restored = spend_tx(out_of(&parent, 1), 40_000 - fee_at_least(wu, 5_000));
    let other = spend_tx(ops[1], 100_000 - fee_at_least(wu, 20_000));
    for tx in [&parent, &sibling, &other] {
        mp.accept_tx(tx, &utxos, TIP_OK).unwrap();
    }
    mp.max_weight = mp.graph.total_weight() + restored.weight().to_wu() - 1;

    mp.reaccept_already_admitted(&restored, None, &utxos, TIP_OK)
        .expect("a restored conflict is not trimmed");
    assert!(
        mp.graph.contains(&restored.compute_txid()),
        "restored stays"
    );
    assert!(
        !mp.graph.contains(&sibling.compute_txid()),
        "the lower-feerate sibling goes"
    );
    assert!(
        mp.graph.contains(&other.compute_txid()),
        "the 20 sat/vB tx stays"
    );
    assert!(
        mp.graph.contains(&parent.compute_txid()),
        "the parent stays"
    );
    assert!(mp.graph.total_weight() <= mp.max_weight, "within the cap");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A session reaches the live limit only with close to a million txs, so the
/// pin lowers it. Weight-budget eviction is the full-pool journey; this is
/// the stop at the live limit.
#[test]
fn a_pool_at_its_live_limit_evicts_one_chunk_then_stops() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 90_000, 80_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let cheap = spend_tx(ops[0], 70_000);
    let mid = spend_tx(ops[1], 60_000);
    let incoming = spend_tx(ops[2], 50_000);
    mp.accept_tx(&cheap, &utxos, TIP_OK).unwrap();
    mp.accept_tx(&mid, &utxos, TIP_OK).unwrap();
    rbitcoin_mempool::testutil::pin_live_limit(&mut mp.store);
    mp.accept_tx(&incoming, &utxos, TIP_OK).unwrap();
    assert_eq!(mp.live_count(), 2, "one eviction is enough");
    assert!(mp.graph.contains(&incoming.compute_txid()));
}

fn trust_logs() -> String {
    rbitcoin_log::take_logs()
        .into_iter()
        .map(|(_, line)| line)
        .collect::<Vec<_>>()
        .join("\n")
}

fn waive_opts() -> PrepareOpts {
    PrepareOpts {
        fee_delta: 0,
        report_orphans: true,
        min_relay: None,
        waive: true,
        sibling_eviction: SiblingEviction::Off,
        tested: None,
        allow_replacement: true,
    }
}

/// The session bit is `PrepareOpts::waive`. Script faults are stashed the
/// same way `accept_tx_with` stashes them, then logged only after commit.
fn prepare_waived(
    mp: &ActiveMempool,
    tx: &Transaction,
    utxos: &MapUtxoProvider,
    tip: ChainTipCtx,
) -> Result<PreparedAdmit, AcceptError> {
    let mut prep = mp.prepare_admit(tx, utxos, tip, waive_opts())?;
    if let Err(e) = verify_tx_scripts(tx, &prep.prevouts, prep.rules) {
        let reason = e.mempool_reject_reason();
        if !rbitcoin_consensus::reason_is_warn_and_apply(&reason) {
            return Err(e);
        }
        prep.trust_warn.get_or_insert_with(Vec::new).push(reason);
    }
    Ok(prep)
}

fn admit_waived(
    mp: &mut ActiveMempool,
    tx: &Transaction,
    utxos: &MapUtxoProvider,
    tip: ChainTipCtx,
) -> Result<AcceptResult, AcceptError> {
    let prep = prepare_waived(mp, tx, utxos, tip)?;
    mp.commit_after_script(std::sync::Arc::new(tx.clone()), prep)
}

/// A failed replacement puts a warned tx back with its mark. A discard drops
/// the mark, and the next reopen does not load it.
#[test]
fn trust_kept_survives_failed_replacement_and_restart() {
    let dir = tmp_dir();
    let op = OutPoint {
        txid: Txid::from_byte_array([0x61; 32]),
        vout: 0,
    };
    let mut map = HashMap::new();
    map.insert(op, coin(rbitcoin_consensus::testutil::op_true_out(100_000)));
    let utxos = MapUtxoProvider { map };
    let mut victim = spend_tx(op, 99_000);
    victim.lock_time = LockTime::from_height(500).unwrap();
    victim.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    let tip = ChainTipCtx {
        height: 100,
        mtp: u32::MAX,
    };
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let id = admit_waived(&mut mp, &victim, &utxos, tip)
        .expect("nonfinal")
        .txid;
    assert!(mp.trust_kept.contains(&id));

    mp.store.fail_next_append = true;
    let err = mp
        .accept_tx(&spend_tx(op, 90_000), &utxos, tip)
        .expect_err("replacement insert fails");
    assert!(matches!(err, AcceptError::Policy("mempool full")), "{err}");
    assert!(
        mp.graph.contains(&id),
        "failed replacement dropped the warned tx"
    );
    assert!(mp.trust_kept.contains(&id), "trust mark was not restored");

    mp.flush().unwrap();
    drop(mp);
    let mut again = ActiveMempool::open_or_create(&dir).unwrap();
    assert!(
        again.trust_kept.contains(&id),
        "flag-on open keeps the mark"
    );
    again.discard_trust_marks().unwrap();
    drop(again);
    let off = ActiveMempool::open_or_create(&dir).unwrap();
    assert!(
        !off.trust_kept.contains(&id),
        "flag-off reopen reloaded the mark"
    );
}

/// A script-invalid tx is not put back once the mode is off.
#[test]
fn review_trust_flag_off_does_not_restore_bad_script() {
    use bitcoin::WPubkeyHash;

    let dir = tmp_dir();
    let wpkh = WPubkeyHash::from_byte_array([0x21; 20]);
    let op = OutPoint {
        txid: Txid::from_byte_array([0x62; 32]),
        vout: 0,
    };
    let mut map = HashMap::new();
    map.insert(
        op,
        coin(rbitcoin_consensus::testutil::tx_out(
            100_000,
            ScriptBuf::new_p2wpkh(&wpkh),
        )),
    );
    let utxos = MapUtxoProvider { map };
    let mut bad = spend_tx(op, 99_000);
    bad.input[0].witness = Witness::from_slice(&[vec![0x01]]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let id = admit_waived(&mut mp, &bad, &utxos, TIP_OK)
        .expect("script warns")
        .txid;
    assert!(mp.trust_kept.contains(&id));
    let child = spend_tx(OutPoint { txid: id, vout: 0 }, 80_000);
    let child_id = mp
        .accept_tx(&child, &utxos, TIP_OK)
        .expect("child of marked")
        .txid;
    mp.flush().unwrap();
    drop(mp);
    let mut again = ActiveMempool::open_or_create(&dir).unwrap();
    again.discard_trust_marks().unwrap();
    assert!(!again.graph.contains(&id), "discard left the marked body");
    assert!(
        !again.graph.contains(&child_id),
        "discard left a descendant"
    );
    assert!(!again.trust_kept.contains(&id));
    drop(again);
    let mut off = ActiveMempool::open_or_create(&dir).unwrap();
    assert!(!off.graph.contains(&id), "flag-off open reloaded the body");
    assert!(!off.graph.contains(&child_id));
    assert!(!off.trust_kept.contains(&id));
    let picked = off.select_block_template(off.template_budget(0), |_| 0);
    assert!(
        picked
            .iter()
            .all(|(_, s)| s.txid != id && s.txid != child_id),
        "a dropped tx was selected"
    );
    let err = off.accept_tx(&bad, &utxos, TIP_OK).unwrap_err();
    assert!(matches!(err, AcceptError::Script(_)), "{err}");
    assert!(!off.graph.contains(&id));
    assert!(!off.trust_kept.contains(&id), "absent tx still marked");
}

/// A missing body makes unlink fail. The mark stays, and a reopen does not
/// load the body as an ordinary pool transaction.
#[test]
fn review_trust_flag_off_unlink_failure_keeps_the_mark() {
    use bitcoin::WPubkeyHash;

    let dir = tmp_dir();
    let wpkh = WPubkeyHash::from_byte_array([0x31; 20]);
    let op = OutPoint {
        txid: Txid::from_byte_array([0x63; 32]),
        vout: 0,
    };
    let mut map = HashMap::new();
    map.insert(
        op,
        coin(rbitcoin_consensus::testutil::tx_out(
            100_000,
            ScriptBuf::new_p2wpkh(&wpkh),
        )),
    );
    let utxos = MapUtxoProvider { map };
    let mut bad = spend_tx(op, 99_000);
    bad.input[0].witness = Witness::from_slice(&[vec![0x01]]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let id = admit_waived(&mut mp, &bad, &utxos, TIP_OK)
        .expect("script warns")
        .txid;
    mp.flush().unwrap();
    mp.bodies.remove(&id);
    let err = mp.discard_trust_marks().unwrap_err();
    assert!(
        mp.trust_kept.contains(&id),
        "failed removal cleared the mark: {err}"
    );
    assert!(mp.graph.contains(&id), "failed removal dropped the entry");
    drop(mp);
    let off = ActiveMempool::open_or_create(&dir).unwrap();
    assert!(off.trust_kept.contains(&id), "reopen lost the mark");
    let picked = off.select_block_template(off.template_budget(0), |_| 0);
    assert!(
        picked.iter().all(|(_, s)| s.txid != id),
        "a marked body was selected"
    );
}

/// A missing child body fails before the parent is unlinked. The mark stays
/// and the child stays in the graph, also after reopen.
#[test]
fn review_trust_flag_off_child_unlink_keeps_the_mark() {
    use bitcoin::WPubkeyHash;

    let dir = tmp_dir();
    let wpkh = WPubkeyHash::from_byte_array([0x33; 20]);
    let op = OutPoint {
        txid: Txid::from_byte_array([0x65; 32]),
        vout: 0,
    };
    let mut map = HashMap::new();
    map.insert(
        op,
        coin(rbitcoin_consensus::testutil::tx_out(
            100_000,
            ScriptBuf::new_p2wpkh(&wpkh),
        )),
    );
    let utxos = MapUtxoProvider { map };
    let mut bad = spend_tx(op, 99_000);
    bad.input[0].witness = Witness::from_slice(&[vec![0x01]]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let id = admit_waived(&mut mp, &bad, &utxos, TIP_OK)
        .expect("script warns")
        .txid;
    let child = spend_tx(OutPoint { txid: id, vout: 0 }, 80_000);
    let child_id = mp
        .accept_tx(&child, &utxos, TIP_OK)
        .expect("child of marked")
        .txid;
    mp.flush().unwrap();
    mp.bodies.remove(&child_id);
    let err = mp.discard_trust_marks().unwrap_err();
    assert!(
        mp.trust_kept.contains(&id),
        "failed child removal cleared the mark: {err}"
    );
    assert!(
        mp.graph.contains(&id),
        "failed child removal dropped the parent"
    );
    assert!(
        mp.graph.contains(&child_id),
        "failed child removal dropped the child"
    );
    drop(mp);
    let off = ActiveMempool::open_or_create(&dir).unwrap();
    assert!(off.trust_kept.contains(&id), "reopen lost the parent mark");
    assert!(off.graph.contains(&child_id), "reopen lost the child");
}

/// Two LIVE slots for one warned txid. Flag-off open must not leave the
/// leftover slot as an unmarked body a template can select.
#[test]
fn review_trust_flag_off_duplicate_live_slot_is_not_ordinary() {
    use bitcoin::WPubkeyHash;

    let dir = tmp_dir();
    let wpkh = WPubkeyHash::from_byte_array([0x32; 20]);
    let op = OutPoint {
        txid: Txid::from_byte_array([0x64; 32]),
        vout: 0,
    };
    let mut map = HashMap::new();
    map.insert(
        op,
        coin(rbitcoin_consensus::testutil::tx_out(
            100_000,
            ScriptBuf::new_p2wpkh(&wpkh),
        )),
    );
    let utxos = MapUtxoProvider { map };
    let mut bad = spend_tx(op, 99_000);
    bad.input[0].witness = Witness::from_slice(&[vec![0x01]]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let id = admit_waived(&mut mp, &bad, &utxos, TIP_OK)
        .expect("script warns")
        .txid;
    mp.flush().unwrap();
    duplicate_live_trust_slot(&mut mp);
    mp.flush().unwrap();
    drop(mp);
    let mut again = ActiveMempool::open_or_create(&dir).unwrap();
    assert!(again.graph.contains(&id));
    assert!(again.trust_kept.contains(&id));
    again.discard_trust_marks().unwrap();
    drop(again);
    let off = ActiveMempool::open_or_create(&dir).unwrap();
    assert!(!off.graph.contains(&id), "duplicate slot reloaded the body");
    assert!(!off.trust_kept.contains(&id));
    let picked = off.select_block_template(off.template_budget(0), |_| 0);
    assert!(
        picked.iter().all(|(_, s)| s.txid != id),
        "an unmarked leftover was selected"
    );
}

/// Copy one LIVE trust slot onto a free index. The node never writes this.
fn duplicate_live_trust_slot(mp: &mut ActiveMempool) {
    use rbitcoin_mempool::store::{SLOTS_HEADER, SLOT_FREE, SLOT_LIVE, SLOT_REC};

    let cap = mp.store.slot_cap as usize;
    let mut src = None;
    let mut dst = None;
    for slot in 0..cap {
        let off = SLOTS_HEADER + slot * SLOT_REC;
        match mp.store.slots[off] {
            SLOT_LIVE if src.is_none() => src = Some(off),
            SLOT_FREE if dst.is_none() => dst = Some(off),
            _ => {}
        }
    }
    let src = src.expect("live slot");
    let dst = dst.expect("free slot");
    let rec = mp.store.slots[src..src + SLOT_REC].to_vec();
    mp.store.slots[dst..dst + SLOT_REC].copy_from_slice(&rec);
    mp.store.set_live_count(mp.store.live_count + 1);
}

/// Clean waived admits are never marked; a warned tx put back while valid keeps
/// its trust mark across flush and restart.
#[test]
fn review_trust_clean_admit_and_restored_mark_survive_restart() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000]);
    let lock_tx = |op| {
        let mut tx = spend_tx(op, 99_000);
        tx.lock_time = LockTime::from_height(500).unwrap();
        tx.input[0].sequence = Sequence::from_consensus(0xfffffffe);
        tx
    };
    let low = ChainTipCtx {
        height: 100,
        mtp: u32::MAX,
    };
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

    let clean_id = admit_waived(&mut mp, &lock_tx(ops[0]), &utxos, TIP_OK)
        .expect("final at TIP_OK")
        .txid;
    assert!(!mp.trust_kept.contains(&clean_id));

    let warned_id = admit_waived(&mut mp, &lock_tx(ops[1]), &utxos, low)
        .expect("nonfinal")
        .txid;
    assert!(mp.trust_kept.contains(&warned_id));
    mp.store.fail_next_append = true;
    let err = mp
        .accept_tx(&spend_tx(ops[1], 90_000), &utxos, TIP_OK)
        .expect_err("replacement insert fails");
    assert!(matches!(err, AcceptError::Policy("mempool full")), "{err}");
    assert!(mp.graph.contains(&warned_id));
    assert!(mp.trust_kept.contains(&warned_id));

    mp.flush().unwrap();
    drop(mp);
    let again = ActiveMempool::open_or_create(&dir).unwrap();
    assert!(again.graph.contains(&clean_id));
    assert!(!again.trust_kept.contains(&clean_id));
    assert!(again.graph.contains(&warned_id));
    assert!(again.trust_kept.contains(&warned_id));
}

/// Package rollback preserves a warned victim's mark, a failed restore drops
/// it, and a failed victim re-accept restores the pool tx it replaced.
#[test]
fn review_trust_rollback_failed_restore_and_victim_reaccept() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000, 100_000]);
    let lock_tx = |op, val| {
        let mut tx = spend_tx(op, val);
        tx.lock_time = LockTime::from_height(500).unwrap();
        tx.input[0].sequence = Sequence::from_consensus(0xfffffffe);
        tx
    };
    let low = ChainTipCtx {
        height: 100,
        mtp: u32::MAX,
    };
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

    // Failed package puts back warned victim with mark intact.
    let id1 = admit_waived(&mut mp, &lock_tx(ops[0], 99_000), &utxos, low)
        .expect("nonfinal")
        .txid;
    let repl1 = spend_tx(ops[0], 90_000);
    let child = lock_tx(OutPoint::new(repl1.compute_txid(), 0), 80_000);
    let err = mp
        .accept_package(&[repl1.clone(), child], &utxos, low)
        .unwrap_err();
    assert!(matches!(err, AcceptError::NotFinal), "{err}");
    assert!(!mp.graph.contains(&repl1.compute_txid()));
    assert!(mp.graph.contains(&id1));
    assert!(mp.trust_kept.contains(&id1));

    // Victim that cannot be restored drops its mark.
    let id2 = admit_waived(&mut mp, &lock_tx(ops[1], 99_000), &utxos, low)
        .expect("nonfinal")
        .txid;
    let repl2 = spend_tx(ops[1], 90_000);
    let prep = mp
        .prepare_admit(
            &repl2,
            &utxos,
            TIP_OK,
            PrepareOpts {
                min_relay: Some(0),
                ..prepare_opts(false)
            },
        )
        .expect("replacement prepares");
    mp.store.fail_next_append = true;
    assert!(mp.commit_after_script(Arc::new(repl2), prep).is_err());
    let empty = MapUtxoProvider {
        map: HashMap::new(),
    };
    mp.restore_undone(&empty, low);
    assert!(!mp.graph.contains(&id2));
    assert!(!mp.trust_kept.contains(&id2), "absent tx still marked");

    // Failed victim re-accept restores the pool tx it replaced.
    let pool_id = mp
        .accept_tx(&spend_tx(ops[2], 90_000), &utxos, TIP_OK)
        .unwrap()
        .txid;
    let victim = spend_tx(ops[2], 50_000);
    let victim_id = victim.compute_txid();
    mp.store.fail_next_append = true;
    let noted = mp.restore_victims(
        &[victim],
        &HashMap::new(),
        &utxos,
        TIP_OK,
        RestoreOrphans::Defer,
    );
    assert!(!mp.graph.contains(&victim_id));
    assert!(mp.graph.contains(&pool_id));
    assert_eq!(noted, vec![pool_id]);
    assert!(mp.undone_replacements.is_empty());
}

/// A marked tx is not mined, and neither is a child that needs it.
/// A clean tx in the same pool still is.
#[test]
fn review_trust_template_skips_marked_chunk() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000]);
    let clean = spend_tx(ops[0], 90_000);
    let mut bad = spend_tx(ops[1], 90_000);
    bad.lock_time = LockTime::from_height(500).unwrap();
    bad.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    let low = ChainTipCtx {
        height: 100,
        mtp: u32::MAX,
    };
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let clean_id = mp.accept_tx(&clean, &utxos, TIP_OK).expect("clean").txid;
    let bad_id = admit_waived(&mut mp, &bad, &utxos, low)
        .expect("nonfinal")
        .txid;
    assert!(mp.trust_kept.contains(&bad_id));
    let child = spend_tx(
        OutPoint {
            txid: bad_id,
            vout: 0,
        },
        80_000,
    );
    let child_id = mp
        .accept_tx(&child, &utxos, TIP_OK)
        .expect("child of marked")
        .txid;
    let picked = mp.select_block_template(mp.template_budget(0), |_| 0);
    let ids: Vec<_> = picked.iter().map(|(_, s)| s.txid).collect();
    assert!(ids.contains(&clean_id), "clean tx was skipped");
    assert!(!ids.contains(&bad_id), "marked tx was selected");
    assert!(
        !ids.contains(&child_id),
        "child of a marked tx was selected"
    );
}

/// Script, non-final, immature, and BIP68 faults admit when the session
/// waive bit is set, and are marked. `accept_tx` stays strict even when the
/// process flag is on. Policy drops.
#[test]
fn trust_peer_admit_keeps_fee_and_marks() {
    use bitcoin::WPubkeyHash;

    let dir = tmp_dir();
    let wpkh = WPubkeyHash::from_byte_array([0x11; 20]);
    let spk = ScriptBuf::new_p2wpkh(&wpkh);
    let op = OutPoint {
        txid: Txid::from_byte_array([0xab; 32]),
        vout: 0,
    };
    let txout = rbitcoin_consensus::testutil::tx_out(100_000, spk);
    let mut map = HashMap::new();
    map.insert(op, coin(txout));
    let utxos = MapUtxoProvider { map };
    let mut parent = spend_tx(op, 99_000);
    parent.output[0].script_pubkey = rbitcoin_consensus::testutil::op_true_script();
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

    rbitcoin_log::capture_logs(false);
    rbitcoin_log::capture_logs(true);
    let off = mp.accept_tx(&parent, &utxos, TIP_OK).unwrap_err();
    assert!(matches!(off, AcceptError::Script(_)), "{off}");
    assert_eq!(mp.live_count(), 0);
    let off_log = trust_logs();
    assert!(!off_log.contains("trust-peer:"), "{off_log}");

    rbitcoin_log::capture_logs(true);
    let local = mp.accept_tx(&parent, &utxos, TIP_OK).unwrap_err();
    assert!(matches!(local, AcceptError::Script(_)), "{local}");
    assert_eq!(mp.live_count(), 0);
    let local_log = trust_logs();
    assert!(!local_log.contains("trust-peer:"), "{local_log}");

    rbitcoin_log::capture_logs(true);
    let got = admit_waived(&mut mp, &parent, &utxos, TIP_OK).expect("script warns");
    assert_eq!(got.fee_sat, 1_000);
    let parent_id = parent.compute_txid();
    let entry = mp.graph.get(&parent_id).expect("stored");
    assert_eq!(entry.fee_sat, 1_000);
    let on = trust_logs();
    assert!(
        on.contains(&format!("trust-peer: applied tx {parent_id}:")),
        "{on}"
    );
    assert!(on.contains("script verification"), "{on}");

    let child = spend_tx(
        OutPoint {
            txid: parent_id,
            vout: 0,
        },
        98_000,
    );
    let child_got = mp.accept_tx(&child, &utxos, TIP_OK).expect("child");
    assert_eq!(child_got.fee_sat, 1_000);
    let child_id = child.compute_txid();
    assert!(mp
        .graph
        .get(&child_id)
        .expect("child stored")
        .parents
        .contains(&parent_id));

    let mut dusty = spend_tx(op, 0);
    dusty.lock_time = LockTime::from_height(500).unwrap();
    dusty.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    dusty.output[0].script_pubkey = rbitcoin_consensus::testutil::op_true_script();
    rbitcoin_log::capture_logs(true);
    let policy = mp.accept_tx(&dusty, &utxos, TIP_OK).unwrap_err();
    assert!(matches!(policy, AcceptError::Policy("dust")), "{policy}");
    let policy_log = trust_logs();
    assert!(!policy_log.contains("trust-peer:"), "{policy_log}");

    let (op_n, nutxos) = waived_lock_faults_are_marked(&mut mp);
    rbitcoin_log::capture_logs(false);
    assert_duplicate_inputs_not_applied(&mut mp, &nutxos, op_n);
}

/// Non-final, immature, and BIP68 admits are marked for reorg eviction to keep.
fn waived_lock_faults_are_marked(mp: &mut ActiveMempool) -> (OutPoint, MapUtxoProvider) {
    let op_n = OutPoint {
        txid: Txid::from_byte_array([0x22; 32]),
        vout: 0,
    };
    let mut nmap = HashMap::new();
    nmap.insert(
        op_n,
        coin(rbitcoin_consensus::testutil::op_true_out(100_000)),
    );
    let nutxos = MapUtxoProvider { map: nmap };
    let mut nonfinal = spend_tx(op_n, 99_000);
    nonfinal.lock_time = LockTime::from_height(500).unwrap();
    nonfinal.input[0].sequence = Sequence::from_consensus(0xfffffffe);
    let tip = ChainTipCtx {
        height: 100,
        mtp: u32::MAX,
    };
    rbitcoin_log::capture_logs(true);
    let nf = admit_waived(mp, &nonfinal, &nutxos, tip).expect("nonfinal");
    let nf_id = nonfinal.compute_txid();
    assert_eq!(nf.fee_sat, 1_000);
    let nf_log = trust_logs();
    assert!(
        nf_log.contains(&format!("trust-peer: applied tx {nf_id}:")),
        "{nf_log}"
    );
    assert!(nf_log.contains("not final"), "{nf_log}");
    assert!(mp.graph.contains(&nf_id));
    assert!(mp.trust_kept.contains(&nf_id), "the warned fault is marked");

    let op_i = OutPoint {
        txid: Txid::from_byte_array([0x33; 32]),
        vout: 0,
    };
    let mut imap = HashMap::new();
    imap.insert(
        op_i,
        Coin {
            txout: rbitcoin_consensus::testutil::op_true_out(50_0000_0000),
            create_height: 50,
            create_mtp: 0,
            is_coinbase: true,
            create_fk: None,
        },
    );
    let iutxos = MapUtxoProvider { map: imap };
    let immature = spend_tx(op_i, 49_0000_0000);
    admit_waived(mp, &immature, &iutxos, tip).expect("immature");
    let im_id = immature.compute_txid();
    assert!(mp.graph.contains(&im_id));
    assert!(mp.trust_kept.contains(&im_id));

    let op_b = OutPoint {
        txid: Txid::from_byte_array([0x44; 32]),
        vout: 0,
    };
    let mut bmap = HashMap::new();
    bmap.insert(
        op_b,
        Coin {
            txout: rbitcoin_consensus::testutil::op_true_out(50_000),
            create_height: 10,
            create_mtp: 1_000_000,
            is_coinbase: false,
            create_fk: None,
        },
    );
    let butxos = MapUtxoProvider { map: bmap };
    let mut bip68 = spend_tx(op_b, 49_000);
    bip68.version = Version::TWO;
    bip68.input[0].sequence = Sequence::from_consensus((1 << 22) | 2);
    let btip = ChainTipCtx {
        height: 20,
        mtp: 1_001_000,
    };
    admit_waived(mp, &bip68, &butxos, btip).expect("bip68");
    let b_id = bip68.compute_txid();
    assert!(mp.graph.contains(&b_id));
    assert!(mp.trust_kept.contains(&b_id));
    (op_n, nutxos)
}

fn assert_duplicate_inputs_not_applied(
    mp: &mut ActiveMempool,
    utxos: &MapUtxoProvider,
    op: OutPoint,
) {
    let mut dup = spend_tx(op, 50_000);
    dup.input.push(dup.input[0].clone());
    rbitcoin_log::capture_logs(true);
    let dup_err = mp.accept_tx(&dup, utxos, TIP_OK).unwrap_err();
    assert!(matches!(dup_err, AcceptError::InputsDuplicate), "{dup_err}");
    let dup_id = dup.compute_txid();
    let local_log = trust_logs();
    assert!(!local_log.contains("trust-peer:"), "{local_log}");
    rbitcoin_log::capture_logs(true);
    let waived = mp
        .prepare_admit(&dup, utxos, TIP_OK, waive_opts())
        .unwrap_err();
    assert!(matches!(waived, AcceptError::InputsDuplicate), "{waived}");
    let dup_log = trust_logs();
    assert!(
        dup_log.contains(&format!("trust-peer: not applied tx {dup_id}:")),
        "{dup_log}"
    );
    assert!(dup_log.contains("inputs-duplicate"), "{dup_log}");
    assert!(!mp.graph.contains(&dup_id));
}

/// A waived script is logged only after the tx is in the pool. A script
/// fault that then loses the cluster limit logs nothing and stays out.
#[test]
fn review_trust_applied_tx_logs_after_commit() {
    use bitcoin::WPubkeyHash;

    let dir = tmp_dir();
    let wpkh = WPubkeyHash::from_byte_array([0x11; 20]);
    let spk = ScriptBuf::new_p2wpkh(&wpkh);
    let op = OutPoint {
        txid: Txid::from_byte_array([0xab; 32]),
        vout: 0,
    };
    let mut map = HashMap::new();
    map.insert(op, coin(rbitcoin_consensus::testutil::tx_out(100_000, spk)));
    let utxos = MapUtxoProvider { map };
    let mut bad = spend_tx(op, 99_000);
    bad.input[0].witness = Witness::from_slice(&[vec![0x01]]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

    rbitcoin_log::capture_logs(false);
    rbitcoin_log::capture_logs(true);
    let local = mp.accept_tx(&bad, &utxos, TIP_OK).unwrap_err();
    assert!(matches!(local, AcceptError::Script(_)), "{local}");
    assert!(!mp.graph.contains(&bad.compute_txid()));
    let local_log = trust_logs();
    assert!(!local_log.contains("trust-peer:"), "{local_log}");

    rbitcoin_log::capture_logs(true);
    let got = admit_waived(&mut mp, &bad, &utxos, TIP_OK).expect("script warns");
    let txid = bad.compute_txid();
    assert_eq!(got.txid, txid);
    assert!(mp.graph.contains(&txid));
    let on = trust_logs();
    let needle = format!("trust-peer: applied tx {txid}:");
    assert_eq!(on.matches(&needle).count(), 1, "{on}");
    assert!(on.contains("script verification"), "{on}");

    let op2 = OutPoint {
        txid: Txid::from_byte_array([0xcd; 32]),
        vout: 0,
    };
    let mut map2 = HashMap::new();
    map2.insert(
        op2,
        coin(rbitcoin_consensus::testutil::tx_out(
            100_000,
            ScriptBuf::new_p2wpkh(&wpkh),
        )),
    );
    let utxos2 = MapUtxoProvider { map: map2 };
    let mut crowded = spend_tx(op2, 99_000);
    crowded.input[0].witness = Witness::from_slice(&[vec![0x01]]);
    let prep = prepare_waived(&mp, &crowded, &utxos2, TIP_OK).expect("script stashed");
    assert!(prep.trust_warn.is_some());
    mp.set_cluster_limits(None, Some(0));
    rbitcoin_log::capture_logs(true);
    let err = mp
        .commit_after_script(std::sync::Arc::new(crowded.clone()), prep)
        .unwrap_err();
    assert!(matches!(err, AcceptError::ClusterTooLarge { .. }), "{err}");
    let crowded_id = crowded.compute_txid();
    assert!(!mp.graph.contains(&crowded_id));
    let lost = trust_logs();
    assert!(
        !lost.contains("trust-peer:"),
        "a waived script that does not commit must not log: {lost}"
    );
    rbitcoin_log::capture_logs(false);
}

/// Core `MAX_REPLACEMENT_CANDIDATES`: a replacement whose direct conflicts
/// sit in more than 100 distinct clusters is refused before the conflict
/// set is walked. 100 clusters is still allowed.
#[test]
fn replacement_of_more_than_100_clusters_is_refused() {
    let coins: Vec<OutPoint> = (0..101u32)
        .map(|i| {
            let mut id = [0xcd; 32];
            id[..4].copy_from_slice(&i.to_le_bytes());
            OutPoint {
                txid: Txid::from_byte_array(id),
                vout: 0,
            }
        })
        .collect();
    let txout = rbitcoin_consensus::testutil::op_true_out(100_000);
    let utxos = MapUtxoProvider {
        map: coins.iter().map(|op| (*op, coin(txout.clone()))).collect(),
    };
    let mut replacement = spend_tx(coins[0], 101 * 100_000 - 500_000);
    replacement.input = coins
        .iter()
        .map(|op| rbitcoin_consensus::testutil::tx_in_out_rbf(*op))
        .collect();
    for victims in [100usize, 101] {
        let dir = tmp_dir();
        let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
        for op in &coins[..victims] {
            mp.accept_tx(&spend_tx(*op, 99_000), &utxos, TIP_OK)
                .expect("one cluster per coin");
        }
        let r = mp.accept_tx(&replacement, &utxos, TIP_OK);
        if victims == 100 {
            assert_eq!(r.expect("100 clusters").replaced.len(), 100);
        } else {
            assert!(
                matches!(
                    r,
                    Err(AcceptError::Policy("too many potential replacements"))
                ),
                "{r:?}"
            );
            assert_eq!(mp.graph.len(), 101);
        }
    }
}

/// The cap counts clusters, not conflicts: 102 direct conflicts that sit in
/// two clusters (a root and its 50 children each, every one spending its own
/// chain coin) are replaced. A per-conflict count would refuse this.
#[test]
fn replacement_of_many_conflicts_in_few_clusters_is_allowed() {
    let coin_at = |i: u32| {
        let mut id = [0xce; 32];
        id[..4].copy_from_slice(&i.to_le_bytes());
        OutPoint {
            txid: Txid::from_byte_array(id),
            vout: 0,
        }
    };
    let coins: Vec<OutPoint> = (0..102u32).map(coin_at).collect();
    let txout = rbitcoin_consensus::testutil::op_true_out(100_000);
    let utxos = MapUtxoProvider {
        map: coins.iter().map(|op| (*op, coin(txout.clone()))).collect(),
    };
    let input = |op: OutPoint| rbitcoin_consensus::testutil::tx_in_out_rbf(op);
    let dir = tmp_dir();
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    for cluster in coins.chunks(51) {
        let mut root = spend_tx(cluster[0], 1_000);
        root.output = vec![rbitcoin_consensus::testutil::op_true_out(1_000); 50];
        mp.accept_tx(&root, &utxos, TIP_OK).expect("root");
        for (k, op) in cluster[1..].iter().enumerate() {
            let mut child = spend_tx(*op, 100_000);
            child.input.push(input(OutPoint {
                txid: root.compute_txid(),
                vout: k as u32,
            }));
            mp.accept_tx(&child, &utxos, TIP_OK).expect("child");
        }
    }
    assert_eq!(mp.graph.len(), 102);
    let mut replacement = spend_tx(coins[0], 102 * 100_000 - 1_000_000);
    replacement.input = coins.iter().copied().map(input).collect();
    let r = mp
        .accept_tx(&replacement, &utxos, TIP_OK)
        .expect("two clusters");
    assert_eq!(r.replaced.len(), 102);
}

include!("accept_life_journey.rs");

#[test]
fn promote_keeps_the_announcer_of_a_multi_parent_orphan() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let parent_a = spend_tx(ops[0], 99_000);
    let parent_b = spend_tx(ops[1], 99_000);
    let child = rbitcoin_consensus::testutil::tx_v2(
        vec![
            rbitcoin_consensus::testutil::tx_in_rbf(parent_a.compute_txid(), 0),
            rbitcoin_consensus::testutil::tx_in_rbf(parent_b.compute_txid(), 0),
        ],
        vec![rbitcoin_consensus::testutil::op_true_out(197_000)],
    );
    let child_id = child.compute_txid();
    let mut missing = BTreeSet::new();
    missing.insert(parent_a.compute_txid());
    missing.insert(parent_b.compute_txid());
    mp.park_orphan_from(&child, missing, Some(4));
    mp.accept_tx(&parent_a, &utxos, TIP_OK)
        .expect("first parent");
    assert_eq!(
        mp.orphanage.announcers_of(&child.compute_wtxid()),
        vec![4],
        "the repark must keep the announcing peer"
    );
    mp.orphanage.erase_for_peer(4);
    assert!(
        !mp.orphanage.contains(&child_id),
        "a disconnect of the only announcer must drop the orphan"
    );
}

#[test]
fn disconnect_while_the_orphan_is_out_is_not_reparked() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let parent_a = spend_tx(ops[0], 99_000);
    let parent_b = spend_tx(ops[1], 99_000);
    let child = rbitcoin_consensus::testutil::tx_v2(
        vec![
            rbitcoin_consensus::testutil::tx_in_rbf(parent_a.compute_txid(), 0),
            rbitcoin_consensus::testutil::tx_in_rbf(parent_b.compute_txid(), 0),
        ],
        vec![rbitcoin_consensus::testutil::op_true_out(197_000)],
    );
    let child_id = child.compute_txid();
    let mut missing = BTreeSet::new();
    missing.insert(parent_a.compute_txid());
    missing.insert(parent_b.compute_txid());
    mp.park_orphan_from(&child, missing.clone(), Some(4));
    mp.orphanage.add_announcer(&child.compute_wtxid(), 8);
    let claimed = mp.claim_orphan_children(parent_a.compute_txid());
    assert_eq!(claimed.len(), 1);
    mp.orphanage.erase_for_peer(4);
    assert!(mp
        .finish_promote_orphan(
            &child.compute_wtxid(),
            claimed[0].claim,
            rbitcoin_mempool::PromoteOutcome::StillMissing(BTreeSet::from([
                parent_b.compute_txid()
            ])),
        )
        .is_none());
    assert_eq!(
        mp.orphanage.announcers_of(&child.compute_wtxid()),
        vec![8],
        "only the peer that is still connected remains"
    );
    let claimed = mp.claim_orphan_children(parent_b.compute_txid());
    assert_eq!(claimed.len(), 1);
    mp.orphanage.erase_for_peer(8);
    assert!(mp
        .finish_promote_orphan(
            &child.compute_wtxid(),
            claimed[0].claim,
            rbitcoin_mempool::PromoteOutcome::StillMissing(missing),
        )
        .is_none());
    assert!(
        !mp.orphanage.contains(&child_id),
        "the last live announcer disconnecting while in flight drops it"
    );
    let _ = utxos;
}

/// Package admit, rollback, and script-reject all leave parked members under
/// their peer with no lingering in-flight record.
#[test]
fn package_outcomes_leave_orphan_parked_without_inflight_row() {
    use bitcoin::WPubkeyHash;

    let check_parked_no_inflight = |mp: &mut ActiveMempool, child: &Transaction| {
        let wtxid = child.compute_wtxid();
        assert_eq!(mp.orphanage.announcers_of(&wtxid), vec![4]);
        mp.orphanage.remove_wtxid(&wtxid);
        assert!(!mp.orphanage.has_announcer(4));
    };

    // Admit drops in-flight row while leaving parked child under peer 4.
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[100_000, 100_000, 50_000, 100_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let p_ok = spend_tx(ops[0], 99_000);
    let c_ok = spend_tx(OutPoint::new(p_ok.compute_txid(), 0), 98_000);
    mp.park_orphan_from(&c_ok, BTreeSet::from([p_ok.compute_txid()]), Some(4));
    mp.accept_package(&[p_ok, c_ok.clone()], &utxos, TIP_OK)
        .expect("package admits the parked child");
    assert!(mp.graph.contains(&c_ok.compute_txid()));
    check_parked_no_inflight(&mut mp, &c_ok);

    // Rollback after overspend removes child from graph and leaves it parked.
    let p_rb = spend_tx(ops[1], 99_000);
    mp.accept_tx(&p_rb, &utxos, TIP_OK).unwrap();
    let c_rb = spend_tx(OutPoint::new(p_rb.compute_txid(), 0), 98_000);
    mp.park_orphan_from(&c_rb, BTreeSet::from([p_rb.compute_txid()]), Some(4));
    let bad = spend_tx(ops[2], 60_000);
    mp.accept_package(&[c_rb.clone(), bad], &utxos, TIP_OK)
        .expect_err("the overspend fails the package");
    assert!(!mp.graph.contains(&c_rb.compute_txid()));
    check_parked_no_inflight(&mut mp, &c_rb);

    // Script reject leaves orphanage untouched and peer not in flight.
    let spk = ScriptBuf::new_p2wpkh(&WPubkeyHash::from_byte_array([0x11; 20]));
    let p_rej = rbitcoin_consensus::testutil::tx_v2(
        vec![rbitcoin_consensus::testutil::tx_in_out_rbf(ops[3])],
        vec![rbitcoin_consensus::testutil::tx_out(99_000, spk)],
    );
    mp.accept_tx(&p_rej, &utxos, TIP_OK).unwrap();
    let c_rej = spend_tx(OutPoint::new(p_rej.compute_txid(), 0), 98_000);
    mp.park_orphan_from(&c_rej, BTreeSet::from([p_rej.compute_txid()]), Some(4));
    let err = mp
        .accept_package(std::slice::from_ref(&c_rej), &utxos, TIP_OK)
        .expect_err("empty witness cannot spend the parent");
    assert!(matches!(err, AcceptError::Script(_)), "got {err}");
    assert!(!mp.graph.contains(&c_rej.compute_txid()));
    check_parked_no_inflight(&mut mp, &c_rej);
}

#[cfg(test)]
mod accept_mutant_pins {
    use super::*;

    fn tx_spending(parent: Txid, seed: u8) -> Transaction {
        rbitcoin_consensus::testutil::tx_v2(
            vec![rbitcoin_consensus::testutil::tx_in_out_max(OutPoint::new(
                parent, 0,
            ))],
            vec![rbitcoin_consensus::testutil::tx_out(
                1_000,
                ScriptBuf::from_bytes(vec![0x51, seed]),
            )],
        )
    }

    fn padded(script_len: usize, value: u64) -> Transaction {
        let mut tx = tx_spending(Txid::from_byte_array([0x44; 32]), 1);
        tx.output[0].value = Amount::from_sat(value);
        tx.output[0].script_pubkey = ScriptBuf::from_bytes(vec![0x51; script_len.max(1)]);
        tx
    }

    fn tx_at_weight(target: u64) -> Transaction {
        let mut lo = 1usize;
        let mut hi = target as usize;
        while lo < hi {
            let mid = (lo + hi) / 2;
            if padded(mid, 1_000).weight().to_wu() < target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let tx = padded(lo, 1_000);
        assert_eq!(tx.weight().to_wu(), target);
        tx
    }

    /// Package ordering, sibling eviction mode, weight cap, trust structural
    /// classification, map stamp, failure record, and 2p1c min-relay.
    #[test]
    fn package_and_policy_helper_invariants() {
        let external = Txid::from_byte_array([0x11; 32]);
        let parent = tx_spending(external, 1);
        let child = tx_spending(parent.compute_txid(), 2);
        let grand = tx_spending(child.compute_txid(), 3);
        assert_eq!(
            ActiveMempool::ancestor_first_order(&[parent, grand, child]),
            vec![0, 2, 1]
        );

        assert_eq!(SiblingEviction::for_package(1), SiblingEviction::On);
        assert_eq!(
            SiblingEviction::for_package(2),
            SiblingEviction::IfPaysFloor
        );

        let at = tx_at_weight(MAX_PACKAGE_WEIGHT);
        assert!(ActiveMempool::check_package_shape(&[at]).is_ok());
        let over = tx_at_weight(MAX_PACKAGE_WEIGHT + 4);
        assert!(matches!(
            ActiveMempool::check_package_shape(&[over]),
            Err(AcceptError::PackageTooLarge { .. })
        ));

        assert!(trust_keeps_structural(true, &AcceptError::NotFinal));
        assert!(trust_keeps_structural(true, &AcceptError::ImmatureCoinbase));
        assert!(trust_keeps_structural(true, &AcceptError::NonBip68Final));
        assert!(!trust_keeps_structural(false, &AcceptError::NotFinal));
        assert!(!trust_keeps_structural(
            true,
            &AcceptError::Policy("not final")
        ));

        let empty = MapUtxoProvider {
            map: HashMap::new(),
        };
        assert_eq!(empty.utxo_view_stamp(), Some(0));

        let dust = padded(1, 0);
        let paid = padded(1, 1_000);
        let err = AcceptError::Policy("mempool min fee");
        assert_eq!(
            ActiveMempool::accept_failure_record(&dust, &err),
            Some(AcceptFailureRecord::Extra)
        );
        assert_eq!(
            ActiveMempool::accept_failure_record(&paid, &err),
            Some(AcceptFailureRecord::Extra)
        );
        assert_eq!(
            ActiveMempool::accept_failure_record(&paid, &AcceptError::Policy("mempool full")),
            None
        );

        // Two parents + one child meets package min relay.
        let dir = tmp_dir();
        let mp = ActiveMempool::open_or_create(&dir).unwrap();
        let (ops, utxos) = chain_coins(&[100_000, 100_000]);
        let pa = spend_tx(ops[0], 99_000);
        let pb = spend_tx(ops[1], 99_000);
        let mut c2 = spend_tx(OutPoint::new(pa.compute_txid(), 0), 150_000);
        c2.input.push(TxIn {
            previous_output: OutPoint::new(pb.compute_txid(), 0),
            ..c2.input[0].clone()
        });
        let pkg = [pa, pb, c2];
        assert!(ActiveMempool::package_is_child_with_parents(&pkg));
        assert!(mp.package_meets_min_relay(
            &pkg,
            &utxos,
            policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB,
            0
        ));
    }

    /// Failed-commit take helpers, IO-error sidecar preservation, failed-restore
    /// trust cleanup, empty-conflict no-compact, slot-count compaction, and
    /// two-missing-parent 1p1c exclusion.
    #[test]
    fn mempool_recovery_compaction_and_pair_child_invariants() {
        let dir = tmp_dir();
        let mut mp = ActiveMempool::open_or_create(&dir).unwrap();

        let id = Txid::from_byte_array([0x91; 32]);
        mp.last_evicted = vec![id];
        assert_eq!(mp.take_failed_evictions(), vec![id]);
        assert!(mp.last_evicted.is_empty());

        let tx2 = tx_spending(Txid::from_byte_array([0x92; 32]), 2);
        mp.undone_replacements = vec![tx2.clone()];
        mp.undone_accept_secs.insert(tx2.compute_txid(), 4);
        assert_eq!(mp.take_undone_replacements(), vec![tx2]);
        assert!(mp.undone_replacements.is_empty());
        assert!(mp.undone_accept_secs.is_empty());

        // Only a torn sidecar is moved aside; an IO error leaves meta in place.
        let io_dir = tmp_dir();
        std::fs::create_dir(io_dir.join("meta")).unwrap();
        assert!(ActiveMempool::open_with_limit_persist(&io_dir, 400_000, true).is_err());
        assert!(io_dir.join("meta").is_dir());

        // Failed restore drops the trust mark.
        let tx3 = tx_spending(Txid::from_byte_array([0x93; 32]), 3);
        let id3 = tx3.compute_txid();
        mp.trust_kept.insert(id3);
        let empty = MapUtxoProvider {
            map: HashMap::new(),
        };
        mp.restore_victims(
            &[tx3],
            &HashMap::new(),
            &empty,
            ChainTipCtx::default(),
            RestoreOrphans::Defer,
        );
        assert!(!mp.graph.contains(&id3));
        assert!(!mp.trust_kept.contains(&id3));

        // Empty conflict list / empty block removal does not compact dead slots.
        let tx4 = tx_spending(Txid::from_byte_array([0x94; 32]), 4);
        let slot = mp
            .store
            .append_live_tx(
                &tx4,
                &tx4.compute_txid(),
                &tx4.compute_wtxid(),
                0,
                tx4.weight().to_wu(),
                0,
                0,
                &[],
            )
            .unwrap();
        mp.store.mark_slot_dead(slot).unwrap();
        let dead = mp.store.slot_stats().2;
        assert!(dead >= 1);
        assert!(mp.evict_conflicts_with(&[]).is_empty());
        assert_eq!(mp.store.slot_stats().2, dead);
        mp.remove_block_txids(&[], &[]).unwrap();
        assert_eq!(mp.store.slot_stats().2, dead);

        // Orphan missing two parents is not a 1p1c pair_child.
        let mut parent = tx_spending(Txid::from_byte_array([8; 32]), 8);
        parent.version = Version::non_standard(3);
        parent.output[0].value = Amount::ZERO;
        parent.output[0].script_pubkey = rbitcoin_consensus::testutil::op_true_script();
        let unknown = Txid::from_byte_array([0xcd; 32]);
        let mut child = tx_spending(parent.compute_txid(), 9);
        child.version = Version::non_standard(3);
        child.input.push(TxIn {
            previous_output: OutPoint::new(unknown, 0),
            ..child.input[0].clone()
        });
        let err = mp.accept_tx(&child, &empty, TIP_OK).unwrap_err();
        let both = BTreeSet::from([parent.compute_txid(), unknown]);
        assert!(
            matches!(&err, AcceptError::Orphaned { missing, fresh: true, .. } if *missing == both),
            "{err}"
        );
        assert!(mp.pair_child(&parent, 1, |_, _| false).is_none());
        assert_pair_child_and_floor_checks(&mut mp);

        // One dead slot vs one live slot compacts on slot count even when dead bytes < live bytes.
        let slot_dir = tmp_dir();
        let (ops, utxos) = chain_coins(&[100_000, 80_000]);
        let mut mp_slot = ActiveMempool::open_or_create(&slot_dir).unwrap();
        let mut big = spend_tx(ops[0], 75_000);
        for _ in 0..20 {
            big.output
                .push(rbitcoin_consensus::testutil::op_true_out(1_000));
        }
        mp_slot.accept_tx(&big, &utxos, TIP_OK).unwrap();
        let small = mp_slot
            .accept_tx(&spend_tx(ops[1], 70_000), &utxos, TIP_OK)
            .unwrap();
        mp_slot.store.mark_slot_dead(small.slot).unwrap();
        let (_f, live, dead) = mp_slot.store.slot_stats();
        assert_eq!((live, dead), (1, 1));
        assert!(mp_slot.store.meta().slot_cap >= 8);
        assert!(!mp_slot.store.body_compaction_due().unwrap());
        assert!(mp_slot.maybe_compact().unwrap().is_some());
    }

    fn assert_pair_child_and_floor_checks(mp: &mut ActiveMempool) {
        let (p_ops, p_utxos) = chain_coins(&[100_000, 100_000]);
        let gp = spend_tx(p_ops[0], 90_000);
        mp.accept_tx(&gp, &p_utxos, TIP_OK).unwrap();
        let lp = spend_tx(OutPoint::new(gp.compute_txid(), 0), 90_000);
        let lpid = lp.compute_txid();
        let c_old = spend_tx(OutPoint::new(lpid, 0), 80_000);
        let c_new = spend_tx(OutPoint::new(lpid, 0), 70_000);
        let c_other_peer = spend_tx(OutPoint::new(lpid, 0), 60_000);
        mp.park_orphan_from(&c_old, BTreeSet::from([lpid]), Some(7));
        mp.park_orphan_from(&c_new, BTreeSet::from([lpid]), Some(7));
        mp.park_orphan_from(&c_other_peer, BTreeSet::from([lpid]), Some(8));
        assert_eq!(
            mp.pair_child(&lp, 7, |_, _| false)
                .map(|t| t.compute_txid()),
            Some(c_new.compute_txid())
        );
        assert_eq!(
            mp.pair_child(&lp, 7, |w, _| *w == c_new.compute_wtxid())
                .map(|t| t.compute_txid()),
            Some(c_old.compute_txid())
        );
        assert!(mp.pair_child(&lp, 9, |_, _| false).is_none());
        assert_eq!(
            mp.package_clears_floor(&lp, &c_new, &p_utxos, (0, 0)),
            rbitcoin_mempool::PackageFloorCheck::Clears
        );
        assert_eq!(
            mp.package_clears_floor(&lp, &c_new, &p_utxos, (0, i64::MAX)),
            rbitcoin_mempool::PackageFloorCheck::Clears
        );
        assert_eq!(
            mp.package_clears_floor(&lp, &c_new, &p_utxos, (0, -100_000)),
            rbitcoin_mempool::PackageFloorCheck::BelowFloor
        );
        let neg_child = spend_tx(OutPoint::new(lpid, 0), 95_000);
        assert_eq!(
            mp.package_clears_floor(&lp, &neg_child, &p_utxos, (0, 0)),
            rbitcoin_mempool::PackageFloorCheck::NegativeFee
        );
        let oob_child = spend_tx(OutPoint::new(lpid, 5), 50_000);
        assert_eq!(
            mp.package_clears_floor(&lp, &oob_child, &p_utxos, (0, 0)),
            rbitcoin_mempool::PackageFloorCheck::MissingPrevout(OutPoint::new(lpid, 5))
        );
        assert!(!mp.parent_clears_floor(&lp, &p_utxos, 0));
        assert!(mp.parent_clears_floor(&lp, &p_utxos, 10_000));
        let mut dust_p = spend_tx(p_ops[1], 100_000);
        dust_p
            .output
            .push(rbitcoin_consensus::testutil::op_true_out(0));
        assert!(!mp.parent_clears_floor(&dust_p, &p_utxos, 50_000));
        let claimed = mp.orphanage.claim_children_of(&lpid, |_| false);
        assert_eq!(claimed.len(), 3);
        assert!(mp.pair_child(&lp, 7, |_, _| false).is_none());
    }
}

/// An admit reads the slot table from the lowest slot that can be free, not
/// from slot 0, and still takes the lowest free slot once a removal (block,
/// size-limit eviction) frees one below the slots in use.
#[cfg(debug_assertions)]
#[test]
fn admit_takes_the_lowest_free_slot_without_rescanning() {
    const N: u32 = 40;
    let dir = tmp_dir();
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let mut map = HashMap::new();
    let mut spends = Vec::new();
    for i in 0..N + 3 {
        let op = OutPoint {
            txid: Txid::from_byte_array([0x70; 32]),
            vout: i,
        };
        map.insert(op, coin(rbitcoin_consensus::testutil::op_true_out(50_000)));
        // Slot 12 pays the lowest fee, so it is the worst chunk.
        let out = if i == 12 { 45_000 } else { 40_000 };
        spends.push(spend_tx(op, out));
    }
    let utxos = MapUtxoProvider { map };
    let slot_of =
        |mp: &ActiveMempool, tx: &Transaction| mp.graph.get(&tx.compute_txid()).expect("live").slot;
    let _ = mp.store.sample_reset_slots_scanned();
    let mut scanned = Vec::new();
    for (i, tx) in spends[..N as usize].iter().enumerate() {
        mp.accept_tx(tx, &utxos, TIP_OK).unwrap();
        assert_eq!(slot_of(&mp, tx), i as u32);
        scanned.push(mp.store.sample_reset_slots_scanned());
    }
    // The first admit reads slot 0 only; every later one reads the slot it
    // last took (LIVE) and the next one.
    let mut want = vec![1];
    want.resize(N as usize, 2);
    assert_eq!(scanned, want, "status bytes read per admit");

    let mined = spends[30].compute_txid();
    let (n, _) = mp.remove_block_txids(&[mined], &[]).unwrap();
    assert_eq!(n, 1);
    let evicted = mp.evict_worst_chunk_once();
    assert_eq!(evicted, vec![spends[12].compute_txid()]);

    let mut taken = Vec::new();
    for tx in &spends[N as usize..] {
        mp.accept_tx(tx, &utxos, TIP_OK).unwrap();
        taken.push(slot_of(&mp, tx));
    }
    assert_eq!(taken, vec![12, 30, N], "evicted, mined, then a new slot");
}

#[test]
fn rbf_uses_prioritised_conflict_modified_fees() {
    let (ops, utxos) = chain_coins(&[
        500_000, 500_000, 500_000, 500_000, 500_000, 500_000, 500_000, 500_000, 500_000, 500_000,
    ]);
    let dir = tmp_dir();
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    let mut deltas: HashMap<Txid, i64> = HashMap::new();
    let opts = || PrepareOpts {
        fee_delta: 0,
        report_orphans: false,
        min_relay: None,
        waive: false,
        sibling_eviction: SiblingEviction::On,
        tested: None,
        allow_replacement: true,
    };
    let admit_with = |mp: &mut ActiveMempool,
                      tx: &Transaction,
                      incoming: IncomingDelta,
                      deltas: &HashMap<Txid, i64>|
     -> Result<AcceptResult, AcceptError> {
        let prep = mp.prepare_admit_with_deltas(tx, &utxos, TIP_OK, opts(), incoming, deltas)?;
        mp.commit_after_script_with_deltas(Arc::new(tx.clone()), prep, deltas)
    };

    // 1. Positive fee delta on the live conflict blocks a higher base-fee replacement.
    let a_pos = spend_tx(ops[0], 499_000);
    mp.accept_tx(&a_pos, &utxos, TIP_OK).unwrap();
    deltas.insert(a_pos.compute_txid(), 1_000_000);
    let b_pos = spend_tx(ops[0], 495_000);
    let err = admit_with(&mut mp, &b_pos, IncomingDelta::FromSnapshot, &deltas).unwrap_err();
    assert!(matches!(err, AcceptError::RbfInsufficient), "got {err}");
    assert!(mp.graph.contains(&a_pos.compute_txid()));

    // 2. Negative fee delta lowers the conflict's modified fee and allows replacement.
    let a_neg = spend_tx(ops[1], 400_000);
    mp.accept_tx(&a_neg, &utxos, TIP_OK).unwrap();
    deltas.insert(a_neg.compute_txid(), -99_000);
    let b_neg = spend_tx(ops[1], 495_000);
    let r = admit_with(&mut mp, &b_neg, IncomingDelta::FromSnapshot, &deltas).unwrap();
    assert!(r.replaced.contains(&a_neg.compute_txid()));
    assert!(!mp.graph.contains(&a_neg.compute_txid()));

    // 3. Descendant positive delta adds to the full conflict set modified fee
    // (direct conflict alone is not enough to win via pure RBFR).
    let parent = ver_tx(&[ops[2]], 2, vec![pay(490_000)]);
    let child = ver_tx(&[out_of(&parent, 0)], 2, vec![pay(489_000)]);
    mp.accept_tx(&parent, &utxos, TIP_OK).unwrap();
    mp.accept_tx(&child, &utxos, TIP_OK).unwrap();
    deltas.insert(child.compute_txid(), 5_000);
    let rep_desc = ver_tx(&[ops[2]], 2, vec![pay(488_000), return_pad(20)]);
    let err = admit_with(&mut mp, &rep_desc, IncomingDelta::FromSnapshot, &deltas).unwrap_err();
    assert!(matches!(err, AcceptError::RbfInsufficient), "got {err}");

    // 4. Negative modified fee below zero clamps to 0 instead of underflowing.
    let a_clamp = spend_tx(ops[3], 499_000);
    mp.accept_tx(&a_clamp, &utxos, TIP_OK).unwrap();
    deltas.insert(a_clamp.compute_txid(), -50_000);
    let b_clamp = spend_tx(ops[3], 499_500);
    let r = admit_with(&mut mp, &b_clamp, IncomingDelta::FromSnapshot, &deltas).unwrap();
    assert!(r.replaced.contains(&a_clamp.compute_txid()));

    // 5. TRUC sibling eviction pays against the prioritised sibling's modified fee.
    let truc_parent = ver_tx(&[ops[4]], 3, vec![pay(200_000), pay(200_000)]);
    let truc_first = ver_tx(&[out_of(&truc_parent, 0)], 3, vec![pay(199_000)]);
    mp.accept_tx(&truc_parent, &utxos, TIP_OK).unwrap();
    mp.accept_tx(&truc_first, &utxos, TIP_OK).unwrap();
    deltas.insert(truc_first.compute_txid(), 50_000);
    let truc_second = ver_tx(&[out_of(&truc_parent, 1)], 3, vec![pay(195_000)]);
    let err = admit_with(&mut mp, &truc_second, IncomingDelta::FromSnapshot, &deltas).unwrap_err();
    assert!(
        matches!(err, AcceptError::RbfInsufficientSibling),
        "got {err}"
    );

    // 6. Incoming FromSnapshot reads the same snapshot for the incoming tx.
    deltas.insert(b_pos.compute_txid(), 1_000_000);
    let r = admit_with(&mut mp, &b_pos, IncomingDelta::FromSnapshot, &deltas).unwrap();
    assert!(r.replaced.contains(&a_pos.compute_txid()));
    assert_eq!(r.modified_fee_sat, 1_005_000);

    // 7. i64::MAX / multi-tx sum above i64::MAX must not clamp conflict fees below incoming u64 modified fee.
    let hi_a = spend_tx(ops[5], 490_000);
    mp.accept_tx(&hi_a, &utxos, TIP_OK).unwrap();
    deltas.insert(hi_a.compute_txid(), i64::MAX);
    let hi_b = spend_tx(ops[5], 499_000);
    deltas.insert(hi_b.compute_txid(), i64::MAX);
    let err = admit_with(&mut mp, &hi_b, IncomingDelta::FromSnapshot, &deltas).unwrap_err();
    assert!(matches!(err, AcceptError::RbfInsufficient), "got {err}");

    let hi_p = ver_tx(&[ops[6]], 2, vec![pay(490_000)]);
    let hi_c = ver_tx(&[out_of(&hi_p, 0)], 2, vec![pay(480_000)]);
    mp.accept_tx(&hi_p, &utxos, TIP_OK).unwrap();
    mp.accept_tx(&hi_c, &utxos, TIP_OK).unwrap();
    deltas.insert(hi_p.compute_txid(), 6_000_000_000_000_000_000);
    deltas.insert(hi_c.compute_txid(), 6_000_000_000_000_000_000);
    let hi_b2 = ver_tx(&[ops[6]], 2, vec![pay(499_000), return_pad(40)]);
    deltas.insert(hi_b2.compute_txid(), i64::MAX);
    let err = admit_with(&mut mp, &hi_b2, IncomingDelta::FromSnapshot, &deltas).unwrap_err();
    assert!(matches!(err, AcceptError::RbfInsufficient), "got {err}");

    assert_rbf_snapshot_consistency(&mut mp, &ops[7..10], &utxos);
}

fn assert_rbf_snapshot_consistency(
    mp: &mut ActiveMempool,
    ops: &[OutPoint],
    utxos: &MapUtxoProvider,
) {
    let opts = || PrepareOpts {
        fee_delta: 0,
        report_orphans: false,
        min_relay: None,
        waive: false,
        sibling_eviction: SiblingEviction::On,
        tested: None,
        allow_replacement: true,
    };

    // 8. Mixed-snapshot race: incoming boost withdrawn and conflict lowered between
    // prepare and final check; final check uses the single t1 snapshot for both sides.
    let race_b = spend_tx(ops[0], 499_000);
    let mut deltas_t0 = HashMap::new();
    deltas_t0.insert(race_b.compute_txid(), 20_000);
    let prep_race = mp
        .prepare_admit_with_deltas(
            &race_b,
            utxos,
            TIP_OK,
            opts(),
            IncomingDelta::FromSnapshot,
            &deltas_t0,
        )
        .unwrap();
    let race_a = spend_tx(ops[0], 450_000);
    mp.accept_tx(&race_a, utxos, TIP_OK).unwrap();
    let mut deltas_t1 = HashMap::new();
    deltas_t1.insert(race_a.compute_txid(), -40_000);
    let eval_err = mp
        .evaluate_after_script_with_deltas(&race_b, prep_race.clone(), &deltas_t1)
        .unwrap_err();
    assert!(
        matches!(eval_err, AcceptError::RbfInsufficient),
        "got {eval_err}"
    );
    let commit_err = mp
        .commit_after_script_with_deltas(Arc::new(race_b), prep_race, &deltas_t1)
        .unwrap_err();
    assert!(
        matches!(commit_err, AcceptError::RbfInsufficient),
        "got {commit_err}"
    );
    assert!(mp.graph.contains(&race_a.compute_txid()));

    // 9. IncomingDelta::Fixed(0) ignores incoming priority entries in deltas.
    let fixed_a = spend_tx(ops[1], 490_000);
    mp.accept_tx(&fixed_a, utxos, TIP_OK).unwrap();
    let fixed_b = spend_tx(ops[1], 499_000);
    let mut fixed_deltas = HashMap::new();
    fixed_deltas.insert(fixed_b.compute_txid(), 1_000_000);
    let prep_fixed = mp
        .prepare_admit_with_deltas(
            &fixed_b,
            utxos,
            TIP_OK,
            opts(),
            IncomingDelta::Fixed(0),
            &fixed_deltas,
        )
        .unwrap_err();
    assert!(
        matches!(prep_fixed, AcceptError::RbfInsufficient),
        "got {prep_fixed}"
    );
    assert!(mp.graph.contains(&fixed_a.compute_txid()));

    // 10. Withdrawing an incoming boost mid-script on a 0-fee non-RBF tx rejects on min relay fee.
    let zero_fee = spend_tx(ops[2], 500_000);
    let mut zero_t0 = HashMap::new();
    zero_t0.insert(zero_fee.compute_txid(), 20_000);
    let prep_zero = mp
        .prepare_admit_with_deltas(
            &zero_fee,
            utxos,
            TIP_OK,
            opts(),
            IncomingDelta::FromSnapshot,
            &zero_t0,
        )
        .unwrap();
    let empty_deltas = HashMap::new();
    let err = mp
        .commit_after_script_with_deltas(Arc::new(zero_fee), prep_zero, &empty_deltas)
        .unwrap_err();
    assert!(
        matches!(err, AcceptError::Policy("min relay fee")),
        "got {err}"
    );
}

#[test]
fn accept_package_enforces_dynamic_mempool_min_fee() {
    let dir = tmp_dir();
    let (ops, utxos) = chain_coins(&[1_000_000, 1_000_000, 1_000_000]);
    let mut mp = ActiveMempool::open_or_create(&dir).unwrap();
    mp.max_weight = 50_000;
    let heavy = ScriptBuf::from_bytes(vec![0x51; 9_000]);
    let mut filler = spend_tx(ops[0], 900_000);
    filler.output[0].script_pubkey = heavy.clone();
    let mut bumper = spend_tx(ops[1], 800_000);
    bumper.output[0].script_pubkey = heavy;
    mp.accept_tx(&filler, &utxos, TIP_OK).unwrap();
    mp.accept_tx(&bumper, &utxos, TIP_OK).unwrap();
    let floor = mp.mempool_min_fee_sat_kvb();
    assert!(
        floor > policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB,
        "expected raised dynamic floor, got {floor}"
    );
    // Parent + child together clear static min relay (0.1 sat/vB) but sit below
    // the raised dynamic mempool min fee.
    let parent = spend_tx(ops[2], 1_000_000 - 100);
    let child = spend_tx(OutPoint::new(parent.compute_txid(), 0), 1_000_000 - 200);
    let err = mp
        .accept_package(&[parent, child], &utxos, TIP_OK)
        .unwrap_err();
    assert!(
        matches!(err, AcceptError::Policy("mempool min fee")),
        "package below dynamic mempool min fee must be rejected, got {err}"
    );
}
