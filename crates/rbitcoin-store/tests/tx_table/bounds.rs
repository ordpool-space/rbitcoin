use rbitcoin_primitives::Fk;
use rbitcoin_store::file::FILE_HEADER_LEN;
use rbitcoin_store::tx_table::{class_a_body_occupied, InputRecord, OutputRecord, TxRecord};

use super::{create_tiny, tempfile_dir};

fn one_tx(txid: u8) -> (TxRecord, Vec<InputRecord>, Vec<OutputRecord>) {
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

/// An empty body is the 16-byte header. Two creates leave two locator rows
/// and a real body length. A zero create id is not a body range. One create
/// id is that create's range.
#[test]
fn tx_table_lengths_and_body_ranges_follow_the_creates() {
    let dir = tempfile_dir("lengths");
    let t = create_tiny(&dir);
    assert_eq!(t.body_logical_len(), FILE_HEADER_LEN as u64);
    assert!(t.body_ranges(0, 1).unwrap().is_empty());

    let fks = t
        .put_full_batch_indexed(&[one_tx(1), one_tx(2)], true)
        .unwrap();
    assert_eq!(fks, vec![Fk(1), Fk(2)]);
    assert_eq!(t.create_loc_count(), 2);
    assert!(t.body_logical_len() > FILE_HEADER_LEN as u64);
    let one = t.body_ranges(1, 1).unwrap();
    assert_eq!(one.len(), 1);
    assert_eq!(one[0], t.body_range(Fk(1)).unwrap());
    assert!(t.body_ranges(2, 1).unwrap().is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The encode bound is 20 bytes plus the script. A missing body file and a
/// header-sized body are empty. One byte past the header is occupied.
#[test]
fn output_len_bound_and_body_occupied_use_the_header_floor() {
    let script = vec![0x51];
    let rec = OutputRecord::unspent(7, script.clone());
    assert_eq!(rec.encoded_len(), 20 + script.len());
    assert_eq!(
        OutputRecord::encoded_len_for_script(script.len()),
        20 + script.len()
    );

    let dir = tempfile_dir("occupied");
    assert!(!class_a_body_occupied(&dir, "txout"));
    let path = dir.join("txout.body");
    std::fs::write(&path, vec![0u8; FILE_HEADER_LEN]).unwrap();
    assert!(!class_a_body_occupied(&dir, "txout"));
    std::fs::write(&path, vec![0u8; FILE_HEADER_LEN + 1]).unwrap();
    assert!(class_a_body_occupied(&dir, "txout"));
    let _ = std::fs::remove_dir_all(&dir);
}
