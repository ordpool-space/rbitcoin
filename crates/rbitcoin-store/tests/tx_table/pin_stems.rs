use std::sync::Arc;

use rbitcoin_store::file::FILE_HEADER_LEN;
use rbitcoin_store::tx_table::{InputRecord, OutputRecord, TxRecord};
use rbitcoin_store::StoreError;

use super::{create_tiny, tempfile_dir};

fn item(txid: u8) -> (Arc<(TxRecord, Vec<OutputRecord>)>, Vec<InputRecord>) {
    let tx = TxRecord {
        txid: [txid; 32],
        version: 1,
        locktime: 0,
        input_count: 1,
        output_count: 1,
    };
    let ins = vec![InputRecord::coinbase(u32::MAX, vec![0x01], vec![])];
    let outs = vec![OutputRecord::unspent(7, vec![0x51])];
    (Arc::new((tx, outs)), ins)
}

fn assert_stem_mismatch(t: &rbitcoin_store::tx_table::TxTable) {
    let (pin, ins) = item(2);
    match t.put_full_batch_from_pins(&[(pin, ins)], true).unwrap_err() {
        StoreError::Corrupt(msg) => assert_eq!(msg, "Class A stem count mismatch on append"),
        other => panic!("stem skew returned {other}"),
    }
}

/// Creates written without a head index come back as two head rows.
#[test]
fn backfill_inserts_creates_the_head_does_not_hold() {
    let dir = tempfile_dir("backfill-head");
    let t = create_tiny(&dir);
    let (pin, ins) = item(1);
    let (tx, outs) = &*pin;
    let (pin2, ins2) = item(2);
    let (tx2, outs2) = &*pin2;
    t.put_full_batch_indexed(
        &[
            (tx.clone(), ins, outs.clone()),
            (tx2.clone(), ins2, outs2.clone()),
        ],
        false,
    )
    .unwrap();
    let n = t.backfill_head_inner(false, |_, _, _| {}).unwrap();
    assert_eq!(n, 2);
    assert_eq!(t.backfill_head_inner(false, |_, _, _| {}).unwrap(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A packed-create append refuses when one Class A stem has fallen behind the body.
#[test]
fn pin_append_refuses_when_one_class_a_stem_is_short() {
    let header = FILE_HEADER_LEN as u64;

    let dir = tempfile_dir("pin-skew-seq");
    let t = create_tiny(&dir);
    let (pin, ins) = item(1);
    t.put_full_batch_from_pins(&[(pin, ins)], true).unwrap();
    t.seqsigwit.truncate_body_to(0, header).unwrap();
    assert_stem_mismatch(&t);
    let _ = std::fs::remove_dir_all(&dir);

    let dir = tempfile_dir("pin-skew-spent");
    let t = create_tiny(&dir);
    let (pin, ins) = item(1);
    t.put_full_batch_from_pins(&[(pin, ins)], true).unwrap();
    t.spent.truncate_body_to(0, header).unwrap();
    assert_stem_mismatch(&t);
    let _ = std::fs::remove_dir_all(&dir);

    let dir = tempfile_dir("pin-skew-txstat");
    let t = create_tiny(&dir);
    let (pin, ins) = item(1);
    t.put_full_batch_from_pins(&[(pin, ins)], true).unwrap();
    t.txstat.truncate_to_count(0).unwrap();
    assert_stem_mismatch(&t);
    let _ = std::fs::remove_dir_all(&dir);

    let dir = tempfile_dir("pin-skew-input");
    let t = create_tiny(&dir);
    let (pin, ins) = item(1);
    t.put_full_batch_from_pins(&[(pin, ins)], true).unwrap();
    t.input.truncate_to_count(0).unwrap();
    assert_stem_mismatch(&t);
    let _ = std::fs::remove_dir_all(&dir);
}
