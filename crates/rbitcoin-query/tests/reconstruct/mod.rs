mod encode_witness_tests;
mod reorg_pin_tests;
mod witness_commitment_on_serve_tests;

use bitcoin::hashes::Hash;
use rbitcoin_consensus::witness_commitment_script;
use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::testutil::{
    header_with_merkle_marker, tiny_query_labeled, tx_apply_to_tx, FixtureChain,
};
use rbitcoin_query::{Query, TxApply};
use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, StoreError, TxRecord, TxStatRow};

/// A contiguous fk run starts at the first id and ends at the last. A hole
/// or a zero first id is not a run.
#[test]
fn contiguous_fk_run_neighborhood() {
    assert_eq!(Query::contiguous_fk_run(&[]), None);
    assert_eq!(Query::contiguous_fk_run(&[Fk(0)]), None);
    assert_eq!(Query::contiguous_fk_run(&[Fk(1)]), Some((1, 1)));
    assert_eq!(
        Query::contiguous_fk_run(&[Fk(3), Fk(4), Fk(5)]),
        Some((3, 5))
    );
    assert_eq!(Query::contiguous_fk_run(&[Fk(3), Fk(5)]), None);
    assert_eq!(Query::contiguous_fk_run(&[Fk(3), Fk(4), Fk(4)]), None);
}

fn coinbase_at(
    h: u32,
    prev: Fk,
    parent_hash: Option<[u8; 32]>,
    marker: u8,
) -> (HeaderRecord, TxApply) {
    let header = header_with_merkle_marker(h, prev, parent_hash, marker);
    let mut txid = [0u8; 32];
    txid[0] = marker;
    txid[31] = 0xcb;
    let ta = TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord::coinbase(u32::MAX, vec![marker], Vec::new())],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    };
    (header, ta)
}

/// A zero `txstat` cell is unstamped. The block still has its hash and its
/// cell bytes, and the fee rows stay absent.
#[test]
fn reconstruct_pin_unstamped_txstat_hides_rows() {
    let (_dir, q) = tiny_query_labeled("reconstruct-txstat-none");
    let (header, coinbase) = coinbase_at(0, Fk::NULL, None, 0x31);
    q.connect_block(Height(0), &header, &[coinbase]).unwrap();
    let fk = q.block_tx_fks(Height(0)).unwrap()[0];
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
    let got = q.block_txstat_rows(Height(0)).unwrap().expect("block");
    assert_eq!(got.hash, header.hash);
    assert_eq!(got.txstat_bytes, 8);
    assert!(got.rows.is_none(), "a zero txstat cell is unstamped");
}

/// Prune is off, so a witness read that misses is `NotFound`, not `Pruned`.
#[test]
fn reconstruct_pin_witness_miss_without_prune_is_not_found() {
    let (_dir, q) = tiny_query_labeled("reconstruct-witness-miss");
    let (header, coinbase) = coinbase_at(0, Fk::NULL, None, 0x41);
    q.connect_block(Height(0), &header, &[coinbase]).unwrap();
    let fk = q.block_tx_fks(Height(0)).unwrap()[0];
    q.clear_seqsigwit_ram_window();
    assert!(!q.prune_seqsigwit());
    q.store().set_prune_seqsigwit_mode(true);
    let err = q.load_body_from_store(fk).expect_err("witness read misses");
    assert!(
        matches!(err, StoreError::NotFound),
        "prune is off, so a miss stays NotFound: {err:?}"
    );
}

/// Prune mode answers a witness miss with `Pruned`. An archived create has
/// no fence height, so the height in that error is zero.
#[test]
fn reconstruct_pin_unconnected_witness_miss_is_pruned() {
    let (_dir, q) = tiny_query_labeled("reconstruct-unconnected-pruned");
    let (header, coinbase) = coinbase_at(0, Fk::NULL, None, 0x53);
    let header_fk = q.commit_class_a_only(&header, &[coinbase]).unwrap();
    let fk = q.header_tx_fks(header_fk, None).unwrap().expect("body")[0];
    q.set_pruneheight(Some(Height(0))).unwrap();
    q.store().set_prune_seqsigwit_mode(true);
    q.clear_seqsigwit_ram_window();
    assert!(q.store().tx_height_get(fk).unwrap().is_none());
    let err = q
        .load_body_from_store(fk)
        .expect_err("prune mode misses the witness");
    assert!(
        matches!(err, StoreError::Pruned { height: 0 }),
        "an unconnected create has no fence height: {err:?}"
    );
}

/// An extra stack item is not the single 32-byte reserved value, so a
/// mismatched commitment script is still served.
#[test]
fn reconstruct_pin_extra_witness_item_serves() {
    let (_dir, q) = tiny_query_labeled("reconstruct-extra-wit");
    let reserved = [0u8; 32];
    let mut script = witness_commitment_script(std::iter::empty::<[u8; 32]>(), &reserved);
    let last = script.len() - 1;
    script[last] ^= 0x01;
    let mut ta = TxApply {
        tx: TxRecord {
            txid: [0u8; 32],
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: 2,
        },
        inputs: vec![InputRecord::coinbase(
            u32::MAX,
            vec![0x01],
            vec![reserved.to_vec(), vec![0xab]],
        )],
        outputs: vec![
            OutputRecord::unspent(50_0000_0000, vec![0x51]),
            OutputRecord::unspent(0, script),
        ],
    };
    ta.tx.txid = tx_apply_to_tx(&ta).compute_txid().to_byte_array();
    let header = header_with_merkle_marker(0, Fk::NULL, None, 0x96);
    q.commit_class_a_only(&header, &[ta]).unwrap();
    let bytes = q.witness_block_bytes_by_hash(&header.hash).expect("encode");
    assert!(
        bytes.is_some(),
        "an extra witness item skips the commitment check"
    );
}

/// The prune check follows the confirmed header at the indexed height. A
/// different header stored at that same index is still served.
#[test]
fn reconstruct_pin_other_header_at_pruned_height_serves() {
    let (_dir, q) = tiny_query_labeled("reconstruct-other-header");
    let (active, active_cb) = coinbase_at(0, Fk::NULL, None, 0x61);
    q.connect_block(Height(0), &active, &[active_cb]).unwrap();
    let (other, other_cb) = coinbase_at(0, Fk::NULL, None, 0x62);
    q.commit_class_a_only(&other, &[other_cb]).unwrap();
    assert_eq!(q.height_of_hash(&active.hash).unwrap(), Some(Height(0)));
    q.with_height_index(|index| {
        index.tip = Some(0);
        index.map.insert(other.hash, 0);
    });
    q.set_pruneheight(Some(Height(0))).unwrap();
    let served = q
        .reconstruct_archived_block(&other.hash)
        .expect("the other header is not the confirmed one");
    assert!(served.is_some(), "prune applies to the confirmed header");
}

#[test]
fn has_reconstructable_archived_body_respects_prune_seqsigwit() {
    let (_dir, q) = tiny_query_labeled("has-reconstructable-prune");
    assert!(!q.has_reconstructable_archived_body(&[0xff; 32]).unwrap());

    let (h0, cb0) = coinbase_at(0, Fk::NULL, None, 0x71);
    let h0_fk = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let (h1, cb1) = coinbase_at(1, h0_fk, Some(h0.hash), 0x72);
    let h1_fk = q.connect_block(Height(1), &h1, &[cb1]).unwrap();
    assert!(q.has_reconstructable_archived_body(&h0.hash).unwrap());
    assert!(q.has_reconstructable_archived_body(&h1.hash).unwrap());

    q.set_prune_seqsigwit(true).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    // Connect a block with pruning enabled so seqsigwit_ram_inputs is populated.
    let (h2, cb2) = coinbase_at(2, h1_fk, Some(h1.hash), 0x74);
    q.connect_block(Height(2), &h2, &[cb2]).unwrap();
    let h2_first = q.block_tx_fks(Height(2)).unwrap()[0];
    assert!(q.seqsigwit_ram_inputs(h2_first).is_some());
    assert!(q.has_reconstructable_archived_body(&h2.hash).unwrap());

    // An unconnected archived block has no tx height, so in pruned mode after
    // clearing RAM it is not reconstructable.
    let (unconn, unconn_cb) = coinbase_at(1, h0_fk, Some(h0.hash), 0x73);
    q.commit_class_a_only(&unconn, &[unconn_cb]).unwrap();
    q.set_pruneheight(Some(Height(0))).unwrap();
    q.clear_seqsigwit_ram_window();
    assert!(!q.has_reconstructable_archived_body(&h0.hash).unwrap());
    assert!(q.has_reconstructable_archived_body(&h1.hash).unwrap());
    assert!(q.has_reconstructable_archived_body(&h2.hash).unwrap());
    assert!(!q.has_reconstructable_archived_body(&unconn.hash).unwrap());
}
