use rbitcoin_primitives::Fk;
use rbitcoin_store::tx_table::{
    class_a_skew_assert_aligned, ClassASkewStems, InputRecord, OutputRecord, TxRecord,
};
use rbitcoin_store::StoreError;

use super::{create_tiny, tempfile_dir};

fn one_out(txid: u8) -> (TxRecord, Vec<InputRecord>, Vec<OutputRecord>) {
    (
        TxRecord {
            txid: [txid; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![InputRecord::coinbase(u32::MAX, vec![0x01], vec![])],
        vec![OutputRecord::unspent(7, vec![0x51])],
    )
}

fn stems_of(t: &rbitcoin_store::tx_table::TxTable) -> ClassASkewStems<'_> {
    ClassASkewStems {
        create_loc: &t.create_loc,
        seqsigwit_loc: &t.seqsigwit_loc,
        body: &t.body,
        spent: &t.spent,
        seqsigwit: &t.seqsigwit,
        txids: &t.txids,
        txstat: &t.txstat,
        input: &t.input,
    }
}

/// A repeated spend leaves the single spender in place. A later spend with
/// the same vin and a different transaction keeps both, newest first.
#[test]
fn second_spend_keeps_both_spenders_and_a_repeat_does_not_append() {
    let dir = tempfile_dir("spend-chain");
    let t = create_tiny(&dir);
    let spenders = rbitcoin_store::spender_table::SpenderTable::create(&dir).unwrap();
    let fks = t.put_full_batch_indexed(&[one_out(1)], true).unwrap();
    let (off, len) = t.spent_range(fks[0]).unwrap();
    let first = Fk(100);
    let second = Fk(200);
    let vin = 4u32;
    t.put_spends_on_create_at(&spenders, off, len, &[(0, first, vin)])
        .unwrap();
    let (multi, field, got_vin) = t.get_output_spender_meta_at(off, len, 0).unwrap();
    assert!(!multi && field == first && got_vin == vin);
    assert_eq!(spenders.count(), 0);

    t.put_spends_on_create_at(&spenders, off, len, &[(0, first, vin)])
        .unwrap();
    let (multi, field, got_vin) = t.get_output_spender_meta_at(off, len, 0).unwrap();
    assert!(!multi && field == first && got_vin == vin);
    assert_eq!(spenders.count(), 0, "repeat must not append a list node");

    t.put_spends_on_create_at(&spenders, off, len, &[(0, second, vin)])
        .unwrap();
    let (multi, field, got_vin) = t.get_output_spender_meta_at(off, len, 0).unwrap();
    assert!(multi && got_vin == 0);
    let (tx, node_vin, next) = spenders.get(field).unwrap();
    assert_eq!((tx, node_vin), (second, vin));
    let (tx, node_vin, end) = spenders.get(next).unwrap();
    assert_eq!((tx, node_vin), (first, vin));
    assert!(end.is_null());
    assert_eq!(spenders.count(), 2);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Body and txid counts can disagree while the locator still matches the txids.
#[test]
fn repair_refuses_when_only_the_body_count_is_long() {
    let dir = tempfile_dir("skew-body");
    let t = create_tiny(&dir);
    t.put_full_batch_indexed(&[one_out(1), one_out(2)], true)
        .unwrap();
    t.txids.truncate_to_count(1).unwrap();
    t.create_loc_truncate_to_count(1).unwrap();
    assert_eq!(t.body.count(), 2);
    assert_eq!(t.txids.count(), 1);
    assert_eq!(t.create_loc.count(), 1);
    let stems = stems_of(&t);
    // The create was not pruned, so seqsigwit.loc still has two rows.
    // true drops that count. false would reject `||` replaced with `&&`
    // through the locator, and this assert would stay green.
    match class_a_skew_assert_aligned(&stems, true).unwrap_err() {
        StoreError::Corrupt(msg) => {
            assert_eq!(
                msg,
                "Class A stem counts still mismatch after repair (reindex required)"
            );
        }
        other => panic!("aligned stems returned {other}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A stamped input count that disagrees with `input.loc` is refused.
#[test]
fn overlay_refuses_an_input_count_that_disagrees() {
    let dir = tempfile_dir("n-in");
    let t = create_tiny(&dir);
    let fks = t.put_full_batch_indexed(&[one_out(1)], true).unwrap();
    let (mut tx, _, _) = t.get_full(fks[0]).unwrap();
    assert_eq!(tx.input_count, 1);
    tx.input_count = 2;
    match t.overlay_stamped_n_in(fks[0], &mut tx).unwrap_err() {
        StoreError::Corrupt(msg) => assert_eq!(msg, "input n_in mismatch txout"),
        other => panic!("overlay returned {other}"),
    }
    assert_eq!(tx.input_count, 2);
    let _ = std::fs::remove_dir_all(&dir);
}
