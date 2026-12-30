use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::testutil::FixtureChain;
use rbitcoin_query::{Query, TxApply};
use rbitcoin_store::scripthash::{mark_sh_v3_upgrade, sh_v3_upgrade_needed};
use rbitcoin_store::testutil::TempDir;
use rbitcoin_store::{
    materialize_sh_unsorted_from_class_a, script_hash, HeaderRecord, InputParent, InputRecord,
    OutputRecord, TxRecord,
};

const MEGA_SCRIPT: &[u8] = &[0x51];
const OTHER_SCRIPT: &[u8] = &[0x52];
const MEGA_CREATES: u32 = 260;

fn header_for(h: u32, prev: Fk, parent: [u8; 32], merkle: [u8; 32]) -> HeaderRecord {
    let version = 1;
    let timestamp = h + 1;
    let bits = 0x207fffff;
    let nonce = h;
    let hash = rbitcoin_store::block_header_hash(version, &parent, &merkle, timestamp, bits, nonce);
    HeaderRecord {
        prev_fk: prev,
        version,
        timestamp,
        bits,
        nonce,
        merkle_root: merkle,
        hash,
        size: 0,
        weight: 0,
    }
}

fn coinbase_tx(h: u32, script: &[u8], value: u64) -> TxApply {
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&h.to_le_bytes());
    txid[31] = 0xcb;
    TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![h as u8, (h >> 8) as u8],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(value, script.to_vec())],
    }
}

fn spend_tx(seq: u32, create_fk: Fk, prev_txid: [u8; 32], value: u64, script: &[u8]) -> TxApply {
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&seq.to_le_bytes());
    txid[31] = 0x5d;
    TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid,
            parent: InputParent::Prevout { create_fk, vout: 0 },
            sequence: u32::MAX,
            script_sig: vec![0x01],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(value, script.to_vec())],
    }
}

struct MegaChain {
    _dir: TempDir,
    q: Query,
    mega_sh: [u8; 32],
    last_hfk: Fk,
    last_hash: [u8; 32],
    next_h: u32,
    first_mega_txid: [u8; 32],
    first_mega_fk: Fk,
}

fn seed_direct_mega_chain(label: &str) -> MegaChain {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    q.enter_direct_index_mode().unwrap();
    q.set_utxo_track_max(2048);

    // Genesis at height 0 pays OTHER_SCRIPT so all MEGA_CREATES are post-genesis.
    let g_tx = coinbase_tx(0, OTHER_SCRIPT, 1000);
    let g_hdr = header_for(0, Fk::NULL, [0u8; 32], g_tx.tx.txid);
    let mut prev_hfk = q.connect_block(Height(0), &g_hdr, &[g_tx]).unwrap();
    let mut prev_hash = g_hdr.hash;
    let mut first_mega_txid = [0u8; 32];

    for h in 1..=MEGA_CREATES {
        let cb = coinbase_tx(h, MEGA_SCRIPT, 1000);
        if h == 1 {
            first_mega_txid = cb.tx.txid;
        }
        let hdr = header_for(h, prev_hfk, prev_hash, cb.tx.txid);
        prev_hfk = q.connect_block(Height(h), &hdr, &[cb]).unwrap();
        prev_hash = hdr.hash;
    }

    let first_mega_fk = q
        .store
        .get_fk_by_txid_tip(&first_mega_txid)
        .unwrap()
        .expect("first mega coinbase fk");
    MegaChain {
        _dir: dir,
        q,
        mega_sh: script_hash(MEGA_SCRIPT),
        last_hfk: prev_hfk,
        last_hash: prev_hash,
        next_h: MEGA_CREATES + 1,
        first_mega_txid,
        first_mega_fk,
    }
}

#[test]
fn cold_bulk_v3_then_tail_backfill_applies_create_and_spend() {
    let c = seed_direct_mega_chain("q-cold-v3-tail");
    c.q.finalize_sh_runs_cancellable(None).unwrap();
    assert!(c.q.sh_is_tip_ready());

    let before =
        c.q.store
            .scripthash
            .history_stats(&c.mega_sh)
            .unwrap()
            .expect("megakey must pack directly as ver=3 during cold bulk build");
    assert_eq!(before.funded_txo_count, MEGA_CREATES);
    assert_eq!(before.funded_txo_sum, i64::from(MEGA_CREATES) * 1000);
    assert_eq!(before.spent_txo_count, 0);
    assert_eq!(before.tx_count, MEGA_CREATES);

    // Connect a tail block that BOTH pays and spends the megakey.
    let cb = coinbase_tx(c.next_h, MEGA_SCRIPT, 1000);
    let sp = spend_tx(
        c.next_h,
        c.first_mega_fk,
        c.first_mega_txid,
        900,
        OTHER_SCRIPT,
    );
    let merkle = cb.tx.txid;
    let hdr = header_for(c.next_h, c.last_hfk, c.last_hash, merkle);
    c.q.connect_block(Height(c.next_h), &hdr, &[cb, sp])
        .unwrap();
    assert!(!c.q.sh_is_tip_ready());

    c.q.backfill_sh_creates_from_class_a().unwrap();
    assert!(c.q.sh_is_tip_ready());

    let after =
        c.q.store
            .scripthash
            .history_stats(&c.mega_sh)
            .unwrap()
            .expect("megakey remains ver=3 after tail backfill");
    assert_eq!(after.funded_txo_count, MEGA_CREATES + 1);
    assert_eq!(after.funded_txo_sum, i64::from(MEGA_CREATES + 1) * 1000);
    assert_eq!(after.spent_txo_count, 1);
    assert_eq!(after.spent_txo_sum, 1000);
    assert_eq!(after.tx_count, MEGA_CREATES + 2);
}

#[test]
fn v3_upgrade_gates_tip_ready_and_recovers_watermark_under_lock() {
    let c = seed_direct_mega_chain("q-v3-upgrade-gate");
    materialize_sh_unsorted_from_class_a(&c.q.store, 1, 1, None).unwrap();
    let max_fk = c.q.store.fence_max_connected_fk();
    c.q.store.scripthash.flush().unwrap();
    c.q.store.scripthash.note_include_hwm(max_fk).unwrap();
    c.q.sh_run.publish_seal_watermark(max_fk).unwrap();
    assert!(c.q.sh_is_tip_ready());
    assert_eq!(
        c.q.store.scripthash.history_stats(&c.mega_sh).unwrap(),
        None
    );

    mark_sh_v3_upgrade(c.q.store.path()).unwrap();
    assert!(sh_v3_upgrade_needed(c.q.store.path()).unwrap());
    assert!(
        !c.q.sh_is_tip_ready(),
        "sh_is_tip_ready must be false while scripthash.v3_upgrade is set"
    );

    let report = c.q.upgrade_sh_megakeys_to_v3_cancellable(None).unwrap();
    assert_eq!(report.candidates, 1);
    assert_eq!(report.upgraded, 1);
    assert_eq!(report.disordered_skipped, 0);
    assert!(!sh_v3_upgrade_needed(c.q.store.path()).unwrap());
    assert!(c.q.sh_is_tip_ready());

    let stats =
        c.q.store
            .scripthash
            .history_stats(&c.mega_sh)
            .unwrap()
            .expect("megakey upgraded to ver=3");
    assert_eq!(stats.funded_txo_count, MEGA_CREATES);
    assert_eq!(stats.funded_txo_sum, i64::from(MEGA_CREATES) * 1000);
    assert_eq!(stats.tx_count, MEGA_CREATES);
}

#[test]
fn cold_bulk_v3_terminates_with_unconnected_class_a_rows_above_tip() {
    let c = seed_direct_mega_chain("q-cold-v3-above-tip");
    let max_conn = c.q.store.fence_max_connected_fk();
    let orphan = coinbase_tx(c.next_h, OTHER_SCRIPT, 500);
    let _ =
        c.q.store
            .put_tx_full_batch_indexed(&[(orphan.tx, orphan.inputs, orphan.outputs)], true)
            .unwrap();
    assert!(c.q.store.txs.settled_count() > max_conn);

    c.q.finalize_sh_runs_cancellable(None).unwrap();
    assert!(c.q.sh_is_tip_ready());
    assert_eq!(c.q.store.scripthash.include_hwm(), max_conn);
    assert!(c
        .q
        .store
        .scripthash
        .history_stats(&c.mega_sh)
        .unwrap()
        .is_some());
}
