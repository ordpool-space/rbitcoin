use rbitcoin_primitives::{write_uleb128, Fk};
use rbitcoin_store::file::FILE_HEADER_LEN;
use rbitcoin_store::tx_table::{
    class_a_skew_apply_truncate, decode_body_meta_v17, ClassASkewStems, OutputRecord, TxRecord,
    BODY_META_V17_LAYOUT17, BODY_META_V17_LOCKTIME_ZERO, BODY_META_V17_VER_1,
};
use rbitcoin_store::{IdxBodyJob, StoreError};

use super::{create_tiny, tempfile_dir};

fn one_tx(
    txid: u8,
) -> (
    TxRecord,
    Vec<rbitcoin_store::tx_table::InputRecord>,
    Vec<OutputRecord>,
) {
    (
        TxRecord {
            txid: [txid; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![rbitcoin_store::tx_table::InputRecord::coinbase(
            u32::MAX,
            vec![0x01],
            vec![],
        )],
        vec![OutputRecord::unspent(7, vec![0x51])],
    )
}

/// Empty queue is empty. A later note for the same txid is the one lookup returns.
#[test]
fn pending_inserts_report_empty_and_the_latest_fk() {
    use rbitcoin_store::tx_table::pending_head::PendingHeadInserts;
    let q = PendingHeadInserts::new();
    assert!(q.is_empty());
    let first = [1u8; 32];
    let second = [2u8; 32];
    q.note(&[(first, Fk(7)), (second, Fk(9)), (first, Fk(11))]);
    assert!(!q.is_empty());
    assert_eq!(q.queued_fk(&first), Some(Fk(11)));
    assert_eq!(q.queued_fk(&second), Some(Fk(9)));
    assert_eq!(q.queued_fk(&[3u8; 32]), None);
}

fn v17_input_count(nin: u64) -> Vec<u8> {
    let mut buf = vec![BODY_META_V17_LAYOUT17 | BODY_META_V17_VER_1 | BODY_META_V17_LOCKTIME_ZERO];
    write_uleb128(&mut buf, nin);
    buf
}

/// A 16-bit head has 65536 slots. With no segment, the first unsynced create
/// is 1, and the pending insert list is not full.
#[test]
fn tiny_head_reports_slots_unsynced_fk_and_an_open_pending_list() {
    let dir = tempfile_dir("head-bounds");
    let t = create_tiny(&dir);
    assert_eq!(t.head_slots(), 65_536);
    assert_eq!(t.head_unsynced_first_fk(), 1);
    assert!(!t.pending_head_is_full());
    let snap = t.head_resize_size_snapshot();
    assert_eq!(snap.primary_bits, 16);
    assert_eq!(snap.primary_slots, 65_536);
    let _ = std::fs::remove_dir_all(&dir);
}

/// One create leaves a witness input and a txstat row. Clear drops the
/// witness. A fill does not replace a range the job already holds. Skew to
/// zero drops the txstat row. Input count 2^32−1 decodes; one past that does not.
#[test]
fn witness_clear_fill_and_v17_input_count_follow_the_create() {
    let dir = tempfile_dir("witness-clear");
    let t = create_tiny(&dir);
    let fks = t.put_full_batch_indexed(&[one_tx(1)], true).unwrap();
    assert_eq!(fks, vec![Fk(1)]);
    assert_eq!(t.seqsigwit_inputs_from_stem(Fk(1)).unwrap().len(), 1);
    assert_eq!(t.txstat.count(), 1);

    let mut jobs = [IdxBodyJob::new(1, None), IdxBodyJob::new(1, Some((1, 1)))];
    t.fill_seqsigwit_job_ranges(&mut jobs).unwrap();
    let real = jobs[0].range.expect("loc row");
    assert_ne!(real, (1, 1));
    assert_eq!(jobs[1].range, Some((1, 1)));

    t.clear_durable_seqsigwit().unwrap();
    assert!(t.seqsigwit_inputs_from_stem(Fk(1)).is_err());

    let stems = ClassASkewStems {
        create_loc: &t.create_loc,
        seqsigwit_loc: &t.seqsigwit_loc,
        body: &t.body,
        spent: &t.spent,
        seqsigwit: &t.seqsigwit,
        txids: &t.txids,
        txstat: &t.txstat,
        input: &t.input,
    };
    let header = FILE_HEADER_LEN as u64;
    class_a_skew_apply_truncate(&stems, 0, 0, header, header, header, false).unwrap();
    assert_eq!(t.txstat.count(), 0);

    let ok = decode_body_meta_v17(&v17_input_count(u64::from(u32::MAX))).unwrap();
    assert_eq!(ok.0.input_count, u32::MAX);
    assert!(decode_body_meta_v17(&v17_input_count(u64::from(u32::MAX) + 1)).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

fn table_with_one(label: &str) -> (std::path::PathBuf, rbitcoin_store::tx_table::TxTable) {
    let dir = tempfile_dir(label);
    let t = create_tiny(&dir);
    t.put_full_batch_indexed(&[one_tx(1)], true).unwrap();
    (dir, t)
}

fn assert_stem_mismatch(t: &rbitcoin_store::tx_table::TxTable) {
    match t.put_full_batch_indexed(&[one_tx(2)], true).unwrap_err() {
        StoreError::Corrupt(msg) => assert_eq!(msg, "Class A stem count mismatch on append"),
        other => panic!("stem skew returned {other}"),
    }
}

/// The next append refuses when one Class A stem has fallen behind the body.
#[test]
fn append_refuses_when_one_class_a_stem_is_short() {
    let header = FILE_HEADER_LEN as u64;
    let (dir, t) = table_with_one("skew-seq");
    t.seqsigwit.truncate_body_to(0, header).unwrap();
    assert_stem_mismatch(&t);
    let _ = std::fs::remove_dir_all(&dir);

    let (dir, t) = table_with_one("skew-spent");
    t.spent.truncate_body_to(0, header).unwrap();
    assert_stem_mismatch(&t);
    let _ = std::fs::remove_dir_all(&dir);

    let (dir, t) = table_with_one("skew-txstat");
    t.txstat.truncate_to_count(0).unwrap();
    assert_stem_mismatch(&t);
    let _ = std::fs::remove_dir_all(&dir);

    let (dir, t) = table_with_one("skew-input");
    t.input.truncate_to_count(0).unwrap();
    assert_stem_mismatch(&t);
    let _ = std::fs::remove_dir_all(&dir);
}
