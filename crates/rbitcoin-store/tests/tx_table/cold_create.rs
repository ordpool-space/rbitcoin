use rbitcoin_store::hashhead::HeadOpenOpts;
use rbitcoin_store::tx_table::{InputRecord, OutputRecord, TxRecord, TxTable};

use super::{tempfile_dir, tiny_layout};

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

/// A witness directory that does not exist yet is created with the stems.
#[test]
fn create_makes_a_missing_witness_directory() {
    let hot = tempfile_dir("cold-create");
    let cold = hot.join("witness");
    let t =
        TxTable::create_with_head_layout_seqsigwit(&hot, &cold, tiny_layout(), HeadOpenOpts::TINY)
            .unwrap();
    assert!(cold.is_dir());
    let fks = t.put_full_batch_indexed(&[one_out(1)], true).unwrap();
    assert_eq!(fks.len(), 1);
    assert_eq!(t.seqsigwit_inputs_from_stem(fks[0]).unwrap().len(), 1);
    drop(t);
    let _ = std::fs::remove_dir_all(&hot);
}
