use rbitcoin_store::hashhead::HeadOpenOpts;
use rbitcoin_store::tx_table::{InputRecord, OutputRecord, TxRecord, TxTable};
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

fn open_cold(hot: &std::path::Path, cold: &std::path::Path) -> Result<TxTable, StoreError> {
    TxTable::open_seqsigwit(hot, cold, HeadOpenOpts::TINY, None)
}

fn drop_class_c_names(dir: &std::path::Path) {
    for name in [
        "txstat.body",
        "txstat.ovf",
        "txstat.blk",
        "input.loc",
        "input.off",
        "input.body",
    ] {
        let _ = std::fs::remove_file(dir.join(name));
    }
}

/// A missing cold directory is created. An empty cold directory opens.
/// A hot table refuses to leave its input stem behind.
#[test]
fn cold_witness_dir_is_created_and_refuses_a_split_input_stem() {
    let hot = tempfile_dir("cold-missing");
    drop(create_tiny(&hot));
    drop_class_c_names(&hot);
    let cold = hot.join("witness");
    let opened = open_cold(&hot, &cold).unwrap();
    assert!(cold.is_dir());
    drop(opened);
    let _ = std::fs::remove_dir_all(&hot);

    let hot = tempfile_dir("cold-empty");
    drop(create_tiny(&hot));
    drop_class_c_names(&hot);
    let cold = tempfile_dir("cold-empty-witness");
    let opened = open_cold(&hot, &cold).unwrap();
    drop(opened);
    let _ = std::fs::remove_dir_all(&hot);
    let _ = std::fs::remove_dir_all(&cold);

    let hot = tempfile_dir("cold-split");
    let t = create_tiny(&hot);
    t.put_full_batch_indexed(&[one_out(1)], true).unwrap();
    drop(t);
    let cold = tempfile_dir("cold-split-witness");
    for ent in std::fs::read_dir(&hot).unwrap().flatten() {
        let name = ent.file_name();
        let Some(name) = name.to_str() else { continue };
        if name.starts_with("seqsigwit") {
            std::fs::copy(ent.path(), cold.join(name)).unwrap();
        }
    }
    let err = match open_cold(&hot, &cold) {
        Ok(_) => panic!("split stem opened"),
        Err(err) => err,
    };
    match err {
        StoreError::Layout(msg) => {
            assert!(msg.contains("txstat.body"), "split stem returned {msg}")
        }
        other => panic!("split stem returned {other}"),
    }
    let _ = std::fs::remove_dir_all(&hot);
}
