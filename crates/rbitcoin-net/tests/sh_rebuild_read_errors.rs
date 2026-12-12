//! The mempool scripthash rebuild at open fails on a store read error.
//! The test injects the error with `io_handle::arm_fail_preads`, which fires
//! in `IoHandle::pread` only, so it pins the process-wide read backend to
//! pread (`bulk_io::URING_MODE`). This binary is alone so that setting does
//! not change the backend of the rest of the suite.
#![cfg(debug_assertions)]

use bitcoin::absolute::LockTime;
use bitcoin::hashes::Hash;
use bitcoin::transaction::Version;
use bitcoin::{Amount, OutPoint, ScriptBuf, Sequence, Transaction, TxIn, TxOut, Txid, Witness};
use rbitcoin_consensus::{ChainParams, Milestone};
use rbitcoin_net::tx_relay::MempoolHub;
use rbitcoin_primitives::Height;
use rbitcoin_query::{accept_and_connect_block, Query};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn tmp() -> std::path::PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("rbitcoin-shrebuild-{n}-{seq}"))
}

/// A regtest store with `n` mature coinbases paying `OP_TRUE`.
fn pad(n: u32) -> (std::path::PathBuf, Arc<Query>, Vec<Txid>) {
    let dir = tmp();
    let q = Query::open_or_create_tiny(&dir).unwrap();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let (_tip, _t, cbs) = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        n + params.coinbase_maturity(),
        n,
    );
    assert_eq!(cbs.len(), n as usize);
    (dir, Arc::new(q), cbs)
}

/// Spend `prev` to one `OP_TRUE` output of `value`.
fn spend_vout(prev: OutPoint, value: u64) -> Transaction {
    Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: prev,
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(value),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    }
}

/// Open rebuilds the mempool scripthash index. A pool input without a stored
/// prevout scripthash is read from the chain store. A prevout with no row
/// (an unknown txid, or a vout past the outputs) is not an error and adds no
/// hash. A failed store read fails the open, so no index without that
/// prevout is published.
#[test]
fn open_fails_on_a_store_read_error_in_the_scripthash_rebuild() {
    use rbitcoin_store::io_backend::{read_io_backend, ReadIoBackend};
    use rbitcoin_store::script_hash;

    // Before the first store open, so the process-wide backend resolves to
    // pread on every OS.
    rbitcoin_store::bulk_io::URING_MODE.store(2, Ordering::Relaxed);
    assert_eq!(read_io_backend(), ReadIoBackend::Pread);
    let (store, q, cbs) = pad(3);
    let params = ChainParams::regtest();
    let tip_h = q.tip_height().expect("tip").0;
    let fk = q.tip_header_fk().unwrap().expect("tip header");
    let rec = q.get_header(fk).unwrap();
    let tip = bitcoin::BlockHash::from_byte_array(rec.hash);
    let paid = ScriptBuf::from_bytes(vec![0x51]);
    let mut confirmed = spend_vout(
        OutPoint {
            txid: cbs[0],
            vout: 0,
        },
        0,
    );
    confirmed.output[0].value = Amount::from_sat(50_0000_0000 - 1_000);
    let b = rbitcoin_consensus::mine_regtest_paying(
        tip,
        rec.timestamp + 600,
        tip_h + 1,
        paid.clone(),
        vec![confirmed.clone()],
    );
    accept_and_connect_block(&q, &params, Height(tip_h + 1), &b, Milestone::NONE).unwrap();

    let to_known = ScriptBuf::from_bytes(vec![0x52]);
    let to_unknown = ScriptBuf::from_bytes(vec![0x53]);
    let mut known = spend_vout(
        OutPoint {
            txid: confirmed.compute_txid(),
            vout: 0,
        },
        1_000,
    );
    known.output[0].script_pubkey = to_known.clone();
    let mut unknown = spend_vout(
        OutPoint {
            txid: Txid::from_byte_array([7; 32]),
            vout: 0,
        },
        1_000,
    );
    unknown.input.push(TxIn {
        previous_output: OutPoint {
            txid: confirmed.compute_txid(),
            vout: 5,
        },
        ..unknown.input[0].clone()
    });
    unknown.output[0].script_pubkey = to_unknown.clone();
    let mp = tmp();
    {
        let mut pool = rbitcoin_mempool::Mempool::open_or_create(&mp).unwrap();
        for tx in [&known, &unknown] {
            let vins: Vec<rbitcoin_mempool::VinAux> = tx
                .input
                .iter()
                .map(|i| rbitcoin_mempool::VinAux {
                    prev_txid: i.previous_output.txid,
                    vout: i.previous_output.vout,
                    script_hash: None,
                    create_fk: None,
                })
                .collect();
            pool.append_live_tx(
                tx,
                &tx.compute_txid(),
                &tx.compute_wtxid(),
                1_000,
                tx.weight().to_wu(),
                0,
                0,
                &vins,
            )
            .unwrap();
        }
        pool.flush().unwrap();
    }

    let hub = MempoolHub::open(&mp, Arc::clone(&q)).expect("open reads the prevouts");
    let rows = |hub: &MempoolHub, s: &ScriptBuf| -> Vec<[u8; 32]> {
        hub.scripthash_mempool(&script_hash(s.as_bytes()))
            .iter()
            .map(|r| r.txid)
            .collect()
    };
    let known_id = known.compute_txid().to_byte_array();
    assert_eq!(
        rows(&hub, &paid),
        vec![known_id],
        "prevout read from the store"
    );
    assert_eq!(rows(&hub, &to_known), vec![known_id]);
    assert_eq!(
        rows(&hub, &to_unknown),
        vec![unknown.compute_txid().to_byte_array()],
        "a prevout with no row is not an error"
    );
    drop(hub);

    // One failed pread on the file each read needs: `txid.body` for the
    // txid batch resolve, the tx body for the output itself.
    let stores = [
        ("txid batch", q.store().txs.txid_sidefile().file.read_fd()),
        ("output read", q.store().txs.body.body.read_fd()),
    ];
    for (beat, fd) in stores {
        rbitcoin_store::io_handle::arm_fail_preads(fd, 1);
        let err = MempoolHub::open(&mp, Arc::clone(&q));
        rbitcoin_store::io_handle::arm_fail_preads(fd, 0);
        let err = match err {
            Ok(_) => panic!("{beat}: open published an index without the failed prevout"),
            Err(e) => e,
        };
        assert!(
            err.starts_with("mempool open: scripthash index: "),
            "{beat}: {err}"
        );
    }
    let hub = MempoolHub::open(&mp, Arc::clone(&q)).expect("open once the store reads");
    assert_eq!(rows(&hub, &paid), vec![known_id]);
    drop(hub);
    drop(q);
    let _ = std::fs::remove_dir_all(&mp);
    let _ = std::fs::remove_dir_all(&store);
}
