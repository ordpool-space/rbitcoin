use bitcoin::Network;
use rbitcoin_esplora::tx_json::*;
use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::Query;

use rbitcoin_query::testutil::FixtureChain;
#[test]
fn last_push_data_direct_and_pushdata() {
    assert!(last_push_data(&[0x51]).is_none());
    assert_eq!(last_push_data(&[0x02, 0xaa, 0xbb]), Some(&[0xaa, 0xbb][..]));
    assert!(last_push_data(&[0x03, 0xaa]).is_none());
    assert_eq!(
        last_push_data(&[0x4c, 0x02, 0x11, 0x22]),
        Some(&[0x11, 0x22][..])
    );
    assert!(last_push_data(&[0x4c]).is_none()); // missing length
    assert!(last_push_data(&[0x4c, 0x05, 0x01]).is_none()); // truncated body
                                                            // OP_PUSHDATA2
    assert_eq!(
        last_push_data(&[0x4d, 0x02, 0x00, 0x33, 0x44]),
        Some(&[0x33, 0x44][..])
    );
    assert!(last_push_data(&[0x4d, 0x01]).is_none()); // short len field
    assert!(last_push_data(&[0x4d, 0x03, 0x00, 0x01]).is_none()); // short body
                                                                  // Non-push after push clears last.
    assert!(last_push_data(&[0x01, 0xaa, 0x51]).is_none());
    assert_eq!(last_push_data(&[0x00, 0x01, 0xee]), Some(&[0xee][..]));
    // OP_PUSHDATA4
    assert_eq!(
        last_push_data(&[0x4e, 0x02, 0x00, 0x00, 0x00, 0x33, 0x44]),
        Some(&[0x33, 0x44][..])
    );
    assert_eq!(
        last_push_data(&[0x4e, 0x01, 0x00, 0x00, 0x00, 0x4b, 0x01, 0xdd]),
        Some(&[0xdd][..])
    );
    assert!(last_push_data(&[0x4e, 0x01, 0x00, 0x00]).is_none()); // short len field
    assert!(last_push_data(&[0x4e, 0x03, 0x00, 0x00, 0x00, 0x01]).is_none()); // short body
                                                                              // `last_push_data`: direct `n == len`, PUSHDATA1 of one byte, the cursor after that push, PUSHDATA2 of length 0.
    assert!(last_push_data(&[0x02, 0xaa]).is_none());
    assert_eq!(last_push_data(&[0x4c, 0x01]), None);
    assert_eq!(last_push_data(&[0x4c, 0x01, 0x11]), Some(&[0x11][..]));
    assert_eq!(
        last_push_data(&[0x4c, 0x03, 0xaa, 0xbb, 0xcc, 0x01, 0xdd]),
        Some(&[0xdd][..])
    );
    assert_eq!(last_push_data(&[0x4d, 0x00, 0x00]), Some(&[][..]));
    assert_eq!(
        last_push_data(&[0x4d, 0x03, 0x00, 0xaa, 0xbb, 0xcc, 0x01, 0xdd]),
        Some(&[0xdd][..])
    );
}

#[test]
fn vin_inner_scripts_follow_prevout_type() {
    use bitcoin::hashes::Hash;
    use bitcoin::{
        absolute::LockTime, transaction::Version, OutPoint, ScriptBuf, Sequence, Transaction, TxIn,
        Witness,
    };
    use rbitcoin_primitives::{Fk, Height};
    use rbitcoin_query::testutil::FixtureChain;
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let p2pkh = ScriptBuf::from_bytes(vec![
        0x76, 0xa9, 0x14, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11,
        0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x88, 0xac,
    ]);
    let p2sh = ScriptBuf::from_bytes(vec![
        0xa9, 0x14, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22,
        0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x87,
    ]);
    let p2wpkh = ScriptBuf::from_bytes({
        let mut v = vec![0x00, 0x14];
        v.extend_from_slice(&[0x33; 20]);
        v
    });
    let witness_script = rbitcoin_consensus::testutil::op_true_script();
    let p2wsh = ScriptBuf::new_p2wsh(&witness_script.wscript_hash());
    let p2tr =
        ScriptBuf::new_p2tr_tweaked(bitcoin::key::TweakedPublicKey::dangerous_assume_tweaked(
            bitcoin::XOnlyPublicKey::from_slice(&[0x44; 32]).unwrap(),
        ));
    let spks = [p2pkh, p2sh, p2wpkh, p2wsh, p2tr];

    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("inner-scripts");
    let mut txid = [0u8; 32];
    txid[31] = 0xcb;
    let parent = TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: spks.len() as u32,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![0x01],
            witness: vec![],
        }],
        outputs: spks
            .iter()
            .map(|s| OutputRecord::unspent(10_000, s.to_bytes()))
            .collect(),
    };
    let header = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: [1u8; 32],
        hash: [1u8; 32],
        size: 0,
        weight: 0,
    };
    q.connect_block(Height(0), &header, &[parent]).unwrap();

    let prev = bitcoin::Txid::from_byte_array(txid);
    let mut child = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![
            TxIn {
                previous_output: OutPoint {
                    txid: prev,
                    vout: 0,
                },
                script_sig: ScriptBuf::from_bytes(vec![0x01, 0x51]),
                sequence: Sequence::MAX,
                witness: Witness::new(),
            },
            TxIn {
                previous_output: OutPoint {
                    txid: prev,
                    vout: 1,
                },
                script_sig: ScriptBuf::from_bytes(vec![0x01, 0x51]),
                sequence: Sequence::MAX,
                witness: Witness::new(),
            },
            TxIn {
                previous_output: OutPoint {
                    txid: prev,
                    vout: 2,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::from_slice(&[&[0x30, 0x01][..], &[0x02, 0x55][..]]),
            },
            TxIn {
                previous_output: OutPoint {
                    txid: prev,
                    vout: 3,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::from_slice(&[&[0x00][..], witness_script.as_bytes()]),
            },
            TxIn {
                previous_output: OutPoint {
                    txid: prev,
                    vout: 4,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::from_slice(&[
                    &[0x01][..],
                    &[0x51][..],
                    &{
                        let mut c = vec![0xc0];
                        c.extend_from_slice(&[0x44; 32]);
                        c
                    }[..],
                ]),
            },
        ],
        output: vec![rbitcoin_consensus::testutil::tx_out(
            1_000,
            ScriptBuf::new(),
        )],
    };
    let v = build_tx_json_from_tx(&q, &child, Network::Regtest, None, None).unwrap();
    let vin = v["vin"].as_array().unwrap();
    assert!(vin[0].get("witness").is_none(), "p2pkh {}", vin[0]);
    assert!(vin[0].get("inner_redeemscript_asm").is_none(), "{}", vin[0]);
    assert!(
        vin[0].get("inner_witnessscript_asm").is_none(),
        "{}",
        vin[0]
    );
    assert!(
        vin[1]["inner_redeemscript_asm"]
            .as_str()
            .unwrap()
            .contains("OP_1")
            || vin[1]["inner_redeemscript_asm"]
                .as_str()
                .unwrap()
                .contains('1'),
        "p2sh {}",
        vin[1]
    );
    assert!(
        vin[1].get("inner_witnessscript_asm").is_none(),
        "{}",
        vin[1]
    );
    assert!(vin[2].get("witness").is_some(), "{}", vin[2]);
    assert!(
        vin[2].get("inner_witnessscript_asm").is_none(),
        "p2wpkh {}",
        vin[2]
    );
    let wsh = vin[3]["inner_witnessscript_asm"].as_str().unwrap();
    assert!(wsh.contains("OP_1") || wsh.contains('1'), "p2wsh {wsh}");
    let tr = vin[4]["inner_witnessscript_asm"].as_str().unwrap();
    assert!(
        tr.contains("OP_PUSHNUM_1") || tr == "OP_1",
        "tapscript {tr}"
    );
    assert!(
        !tr.contains("OP_UNKNOWN"),
        "control block must not be the leaf: {tr}"
    );

    child.input[4].witness = Witness::from_slice(&[&[0x22; 64][..]]);
    let keypath = build_tx_json_from_tx(&q, &child, Network::Regtest, None, None).unwrap();
    assert!(
        keypath["vin"][4].get("inner_witnessscript_asm").is_none(),
        "key path {}",
        keypath["vin"][4]
    );

    // BIP342 has no script size limit: a leaf of 10,001 bytes is shown whole.
    let control = [&[0xc0][..], &[0x44; 32][..]].concat();
    child.input[4].witness = Witness::from_slice(&[&vec![0x51; 10_001][..], &control[..]]);
    // BIP341 leaves a v1 program wrapped in P2SH unencumbered: its witness has
    // no leaf script.
    let wrapped = [&[0x22][..], spks[4].as_bytes()].concat();
    child.input[1].script_sig = ScriptBuf::from_bytes(wrapped);
    child.input[1].witness = Witness::from_slice(&[&[0x51][..], &control[..]]);
    let v = build_tx_json_from_tx(&q, &child, Network::Regtest, None, None).unwrap();
    assert_eq!(
        v["vin"][4]["inner_witnessscript_asm"],
        vec!["OP_PUSHNUM_1"; 10_001].join(" ")
    );
    assert_eq!(
        v["vin"][1]["inner_redeemscript_asm"],
        format!("OP_PUSHNUM_1 OP_PUSHBYTES_32 {}", "44".repeat(32))
    );
    assert!(
        v["vin"][1].get("inner_witnessscript_asm").is_none(),
        "p2sh-wrapped v1 {}",
        v["vin"][1]
    );
    // A P2WSH program in P2SH does have a witness script.
    let wrapped = [&[0x22][..], spks[3].as_bytes()].concat();
    child.input[1].script_sig = ScriptBuf::from_bytes(wrapped);
    child.input[1].witness = Witness::from_slice(&[witness_script.as_bytes()]);
    let v = build_tx_json_from_tx(&q, &child, Network::Regtest, None, None).unwrap();
    assert_eq!(v["vin"][1]["inner_witnessscript_asm"], "OP_PUSHNUM_1");
}

#[test]
fn script_asm_drops_only_empty() {
    // `script_asm`: empty, length 10_000, length 10_001. Inner scripts call this.
    assert!(script_asm(&[]).is_none());
    assert!(script_asm(&vec![0x51; 10_000]).is_some());
    assert!(script_asm(&vec![0x51; 10_001]).is_some());
}

#[test]
fn tapscript_leaf_is_the_script_before_the_control() {
    // `tapscript_leaf`: annex, a two-item witness, and a five-item witness. Vin JSON calls this.
    let leaf = vec![0x51];
    let control = {
        let mut c = vec![0xc0];
        c.extend_from_slice(&[0x44; 32]);
        c
    };
    assert!(tapscript_leaf(&[]).is_none());
    assert_eq!(
        tapscript_leaf(&[leaf.clone(), control.clone()]),
        Some(leaf.as_slice())
    );
    assert_eq!(
        tapscript_leaf(&[leaf.clone(), control.clone(), vec![0x50, 0x01]]),
        Some(leaf.as_slice())
    );
    let wide = [
        vec![0x01],
        vec![0x02],
        vec![0x03],
        leaf.clone(),
        control.clone(),
    ];
    assert_eq!(tapscript_leaf(&wide), Some(leaf.as_slice()));
    let plain = [vec![0x01], leaf.clone(), control];
    assert_eq!(tapscript_leaf(&plain), Some(leaf.as_slice()));
}

#[test]
fn prevout_json_uses_the_stored_create() {
    use bitcoin::hashes::Hash;
    use bitcoin::Txid;
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("esplora-prevout-fk");
    let mut txid = [0u8; 32];
    txid[31] = 0xcb;
    let header = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: [1u8; 32],
        hash: [1u8; 32],
        size: 0,
        weight: 0,
    };
    let parent = TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord::coinbase(u32::MAX, vec![0], vec![])],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    };
    q.connect_block(Height(0), &header, &[parent]).unwrap();
    let fk = q.tx_fk_by_txid(&txid).unwrap().unwrap();
    let tin = rbitcoin_consensus::testutil::tx_in_max(Txid::from_byte_array([0x99; 32]), 0);
    let stored = rbitcoin_store::InputParent::Prevout {
        create_fk: fk,
        vout: 0,
    };
    let (prev, _value, _spk) = prevout_json(&q, &[stored], 0, &tin, Network::Regtest, None)
        .unwrap()
        .expect("stored create");
    assert_eq!(prev["value"], serde_json::json!(50_0000_0000u64));
}

#[test]
fn block_hash_hex_reverses_bytes() {
    let mut h = [0u8; 32];
    h[0] = 0xab;
    h[31] = 0xcd;
    let s = block_hash_hex(&h);
    assert_eq!(s.len(), 64);
    assert!(s.starts_with("cd"));
    assert!(s.ends_with("ab"));
}

/// The `/utxo` body of `list` as JSON, after checking its bytes are the
/// ones the sorted-key `Value` of the same JSON encodes to.
fn utxo_json(q: &Query, list: Vec<rbitcoin_query::ScriptHashUtxo>) -> serde_json::Value {
    let body = rbitcoin_esplora::tx_json::utxo_list_body(q, list).unwrap();
    let bytes = serde_json::to_vec(&body).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        serde_json::to_string(&v).unwrap(),
        "the body keeps the key order of the Value encoding"
    );
    v
}

#[test]
fn utxo_list_body_status_from_join_height_without_tx_head() {
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{script_hash, HeaderRecord, InputRecord, OutputRecord, TxRecord};
    use std::time::{SystemTime, UNIX_EPOCH};

    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-esplora-utxo-json-{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let q = Query::open_or_create_tiny(dir.join("store")).unwrap();

    let mut prev = Fk::NULL;
    let mut parent_hash: Option<[u8; 32]> = None;
    for h in 0..2u32 {
        let version = 1;
        let timestamp = h + 1;
        let bits = 0x207fffff;
        let nonce = h;
        let mut merkle = [0u8; 32];
        merkle[0..4].copy_from_slice(&h.to_le_bytes());
        merkle[5] = 0xab;
        let hash = match parent_hash {
            None => merkle,
            Some(ph) => {
                rbitcoin_store::block_header_hash(version, &ph, &merkle, timestamp, bits, nonce)
            }
        };
        let header = HeaderRecord {
            prev_fk: prev,
            version,
            timestamp,
            bits,
            nonce,
            merkle_root: merkle,
            hash,
            size: 0,
            weight: 0,
        };
        let mut txid = [0u8; 32];
        txid[0..4].copy_from_slice(&h.to_le_bytes());
        txid[31] = 0xcb;
        let outputs = if h == 1 {
            vec![
                OutputRecord::unspent(50_0000_0000, vec![0x51]),
                OutputRecord::unspent(1_0000_0000, vec![0x51]),
            ]
        } else {
            vec![OutputRecord::unspent(50_0000_0000, vec![0x51])]
        };
        let ta = TxApply {
            tx: TxRecord {
                txid,
                version: 1,
                locktime: 0,
                input_count: 1,
                output_count: outputs.len() as u32,
            },
            inputs: vec![InputRecord {
                prev_txid: [0u8; 32],
                parent: rbitcoin_store::InputParent::Coinbase,
                sequence: u32::MAX,
                script_sig: vec![h as u8],
                witness: vec![],
            }],
            outputs,
        };
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
        parent_hash = Some(hash);
    }

    let sh = script_hash(&[0x51]);
    let list = q.scripthash_listunspent(&sh).unwrap();
    assert_eq!(list.len(), 3);
    let at0 = list.iter().filter(|u| u.height == 0).count();
    let at1 = list.iter().filter(|u| u.height == 1).count();
    assert_eq!(at0, 1);
    assert_eq!(at1, 2);

    let arr = utxo_json(&q, list.clone());
    let rows = arr.as_array().unwrap();
    assert_eq!(rows.len(), 3);
    for u in &list {
        let row = rows
            .iter()
            .find(|r| {
                r["vout"] == u.tx_pos
                    && r["status"]["block_height"].as_u64() == Some(u.height as u64)
                    && r["value"] == u.value
            })
            .expect("row");
        let (_fk, rec) = q
            .header_at_height(Height(u.height as u32))
            .unwrap()
            .unwrap();
        assert_eq!(row["status"]["confirmed"], true);
        assert_eq!(row["status"]["block_hash"], block_hash_hex(&rec.hash));
        assert_eq!(row["status"]["block_time"], rec.timestamp);
        assert_eq!(row["txid"], block_hash_hex(&u.tx_hash));
    }

    // Status comes from join height, not tx.head: a txid that is not in the
    // store still gets block_hash / block_time from header_at_height.
    let orphan = rbitcoin_query::ScriptHashUtxo {
        tx_hash: [0xee; 32],
        tx_pos: 7,
        height: 1,
        value: 42,
        create_tx_fk: Fk(1),
    };
    let miss = utxo_json(&q, vec![orphan]);
    let row = &miss.as_array().unwrap()[0];
    let (_fk, rec1) = q.header_at_height(Height(1)).unwrap().unwrap();
    assert_eq!(row["status"]["confirmed"], true);
    assert_eq!(row["status"]["block_height"], 1);
    assert_eq!(row["status"]["block_hash"], block_hash_hex(&rec1.hash));
    assert_eq!(row["status"]["block_time"], rec1.timestamp);
    assert_eq!(row["txid"], block_hash_hex(&[0xee; 32]));
    assert_eq!(row["vout"], 7);

    let mempool_row = rbitcoin_query::ScriptHashUtxo {
        tx_hash: [0x11; 32],
        tx_pos: 0,
        height: 0,
        value: 99,
        create_tx_fk: Fk::NULL,
    };
    let mem = utxo_json(&q, vec![mempool_row]);
    let mrow = &mem.as_array().unwrap()[0];
    assert_eq!(mrow["status"]["confirmed"], false);
    assert!(mrow["status"].get("block_height").is_none());
    assert!(mrow["status"].get("block_hash").is_none());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn build_tx_json_prevout_is_outs_only_and_txid_from_body() {
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};
    use std::time::{SystemTime, UNIX_EPOCH};

    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-esplora-prevout-{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let q = Query::open_or_create_tiny(dir.join("store")).unwrap();

    let mut merkle0 = [0u8; 32];
    merkle0[0] = 0xaa;
    let h0 = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: merkle0,
        hash: merkle0,
        size: 0,
        weight: 0,
    };
    let mut create_txid = [0u8; 32];
    create_txid[31] = 0xcb;
    let ta0 = TxApply {
        tx: TxRecord {
            txid: create_txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![0],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    };
    let hfk0 = q.connect_block(Height(0), &h0, &[ta0]).unwrap();
    let create_fk = q.block_tx_fks(Height(0)).unwrap()[0];

    let hash1 = rbitcoin_store::block_header_hash(1, &h0.hash, &[0x11; 32], 2, 0x207fffff, 1);
    let h1 = HeaderRecord {
        prev_fk: hfk0,
        version: 1,
        timestamp: 2,
        bits: 0x207fffff,
        nonce: 1,
        merkle_root: [0x11; 32],
        hash: hash1,
        size: 0,
        weight: 0,
    };
    let mut spend1_txid = [0u8; 32];
    spend1_txid[0] = 0x11;
    spend1_txid[31] = 0xcd;
    let ta1 = TxApply {
        tx: TxRecord {
            txid: spend1_txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: create_txid,
            parent: rbitcoin_store::InputParent::Prevout { create_fk, vout: 0 },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(49_0000_0000, vec![0x51])],
    };
    let hfk1 = q.connect_block(Height(1), &h1, &[ta1]).unwrap();
    let spend1_fk = q.block_tx_fks(Height(1)).unwrap()[0];

    let hash2 = rbitcoin_store::block_header_hash(1, &h1.hash, &[0x22; 32], 3, 0x207fffff, 2);
    let h2 = HeaderRecord {
        prev_fk: hfk1,
        version: 1,
        timestamp: 3,
        bits: 0x207fffff,
        nonce: 2,
        merkle_root: [0x22; 32],
        hash: hash2,
        size: 0,
        weight: 0,
    };
    let mut spend2_txid = [0u8; 32];
    spend2_txid[0] = 0x22;
    spend2_txid[31] = 0xce;
    let ta2 = TxApply {
        tx: TxRecord {
            txid: spend2_txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: spend1_txid,
            parent: rbitcoin_store::InputParent::Prevout {
                create_fk: spend1_fk,
                vout: 0,
            },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(48_0000_0000, vec![0xac])],
    };
    q.connect_block(Height(2), &h2, &[ta2]).unwrap();
    let spend2_fk = q.block_tx_fks(Height(2)).unwrap()[0];

    let v = build_tx_json(&q, spend2_fk, Network::Regtest, None).unwrap();
    assert_eq!(v["txid"], block_hash_hex(&spend2_txid));
    assert_eq!(v["vin"][0]["prevout"]["value"].as_i64(), Some(49_0000_0000));
    assert_eq!(v["sigops"], 4, "OP_CHECKSIG output scaled: {v}");
    assert_eq!(q.store().txs.body_txid(spend2_fk).unwrap(), spend2_txid);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn pruned_tx_json_has_fee_from_txstat() {
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord, TxStatRow};

    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("esplora-pruned-txstat");
    let mut merkle = [0u8; 32];
    merkle[0] = 0xaa;
    let h0 = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: merkle,
        hash: merkle,
        size: 0,
        weight: 0,
    };
    let mut txid = [0u8; 32];
    txid[31] = 0xcb;
    let ta0 = TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord::coinbase(u32::MAX, vec![0], vec![])],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    };
    let hfk0 = q.connect_block(Height(0), &h0, &[ta0]).unwrap();
    let fk = q.block_tx_fks(Height(0)).unwrap()[0];
    q.store()
        .write_txstat_row(
            fk,
            &TxStatRow {
                fee_sat: 0,
                base: 81,
                wit_extra: 0,
            },
        )
        .unwrap();
    let mut spend_txid = [0u8; 32];
    spend_txid[31] = 0xee;
    let h1_hash = rbitcoin_store::block_header_hash(1, &merkle, &spend_txid, 2, 0x207fffff, 0);
    let h1 = HeaderRecord {
        prev_fk: hfk0,
        version: 1,
        timestamp: 2,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: spend_txid,
        hash: h1_hash,
        size: 0,
        weight: 0,
    };
    let spend = TxApply {
        tx: TxRecord {
            txid: spend_txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: txid,
            parent: rbitcoin_store::InputParent::Prevout {
                create_fk: fk,
                vout: 0,
            },
            sequence: u32::MAX,
            script_sig: vec![0x51],
            witness: vec![vec![0xab]],
        }],
        outputs: vec![OutputRecord::unspent(49_0000_0000, vec![0x51])],
    };
    q.connect_block(Height(1), &h1, &[spend]).unwrap();
    let spend_fk = q.block_tx_fks(Height(1)).unwrap()[0];
    q.set_pruneheight(Some(Height(1))).unwrap();
    let v = build_tx_json(&q, fk, Network::Regtest, None).unwrap();
    assert_eq!(v["pruned"], true);
    assert_eq!(v["vin"][0]["is_coinbase"], true);
    assert!(v["vin"][0].get("witness").is_none(), "{v}");
    assert!(v["vin"][0].get("scriptsig").is_none(), "{v}");
    let sv = build_tx_json(&q, spend_fk, Network::Regtest, None).unwrap();
    assert_eq!(sv["pruned"], true, "{sv}");
    assert_eq!(sv["vin"][0]["txid"], block_hash_hex(&txid));
    assert_eq!(sv["vin"][0]["vout"], 0);
    assert_eq!(sv["vin"][0]["is_coinbase"], false);
    assert!(sv["vin"][0].get("witness").is_none(), "{sv}");
    assert_eq!(sv["vin"][0]["prevout"]["value"], 5_000_000_000i64);
    q.set_pruneheight(Some(Height(0))).unwrap();
    assert_eq!(v["fee"], 0);
    assert_eq!(v["size"], 81);
    assert_eq!(v["weight"], 324);
    assert!(v.get("sigops").is_none(), "pruned JSON omits sigops: {v}");
    assert_eq!(v["vout"].as_array().unwrap().len(), 1);
    assert_eq!(v["txid"], block_hash_hex(&txid));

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
    let raw = build_tx_json(&q, fk, Network::Regtest, None).unwrap();
    assert_eq!(raw["pruned"], true);
    assert_eq!(raw["vin"][0]["is_coinbase"], true, "{raw}");
    assert!(raw.get("fee").is_none(), "unstamped omits fee: {raw}");
    assert!(raw.get("size").is_none(), "{raw}");
    assert!(raw.get("weight").is_none(), "{raw}");
    assert!(raw.get("sigops").is_none(), "{raw}");
}

/// Prune mode is on and this height is still served. The JSON is the full
/// transaction, not a pruned stub and not a missing witness.
#[test]
fn kept_pruned_tx_json_serves_the_witness() {
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("esplora-kept-prune");
    q.set_prune_seqsigwit(true).unwrap();
    let mut merkle = [0u8; 32];
    merkle[0] = 0xab;
    let h0 = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: merkle,
        hash: merkle,
        size: 0,
        weight: 0,
    };
    let mut txid = [0u8; 32];
    txid[31] = 0xcb;
    let ta0 = TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord::coinbase(
            u32::MAX,
            vec![0x11, 0x22],
            vec![vec![0x33]],
        )],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    };
    q.connect_block(Height(0), &h0, &[ta0]).unwrap();
    let fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let v = build_tx_json(&q, fk, Network::Regtest, None).unwrap();
    assert!(v.get("pruned").is_none(), "{v}");
    assert_eq!(v["vin"][0]["is_coinbase"], true);
    assert_eq!(v["vin"][0]["scriptsig"], "1122");
}

#[test]
fn tx_version_prints_unsigned() {
    use bitcoin::absolute::LockTime;
    use bitcoin::transaction::Version;
    use bitcoin::{Amount, OutPoint, ScriptBuf, Transaction, TxOut};
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("tx-version-unsigned");
    let wire = Transaction {
        version: Version::non_standard(-1),
        lock_time: LockTime::ZERO,
        input: vec![rbitcoin_consensus::testutil::tx_in_out_max(OutPoint::null())],
        output: vec![TxOut {
            value: Amount::ZERO,
            script_pubkey: ScriptBuf::new(),
        }],
    };
    let from_tx = build_tx_json_from_tx(&q, &wire, Network::Regtest, None, None).unwrap();
    assert_eq!(from_tx["version"], 4294967295u32, "{from_tx}");

    let mut txid = [0u8; 32];
    txid[31] = 0xcb;
    let header = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: [1u8; 32],
        hash: [1u8; 32],
        size: 0,
        weight: 0,
    };
    let stored = TxApply {
        tx: TxRecord {
            txid,
            version: -1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord::coinbase(u32::MAX, vec![0], vec![])],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    };
    q.connect_block(Height(0), &header, &[stored]).unwrap();
    let fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let pruned = build_tx_json_pruned(&q, fk, Network::Regtest, None).unwrap();
    assert_eq!(pruned["version"], 4294967295u32, "{pruned}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A tx spending three outputs of one parent (one of them twice), one of a
/// second parent and a vout past the first parent's outputs. Its prevouts
/// read each parent body once, by stored create fk and by txid alike, and
/// every input gets what [`prevout_json`] gives it alone.
#[cfg(debug_assertions)]
#[test]
fn tx_json_reads_each_parent_body_once() {
    use bitcoin::hashes::Hash;
    use bitcoin::Txid;
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputParent, InputRecord, OutputRecord, TxRecord};

    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("esplora-prevout-parents");
    let header = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: [1u8; 32],
        hash: [1u8; 32],
        size: 0,
        weight: 0,
    };
    let parent = |tag: u8, outs: Vec<OutputRecord>| {
        let mut txid = [0u8; 32];
        txid[0] = tag;
        txid[31] = 0xcb;
        TxApply {
            tx: TxRecord {
                txid,
                version: 1,
                locktime: 0,
                input_count: 1,
                output_count: outs.len() as u32,
            },
            inputs: vec![InputRecord::coinbase(u32::MAX, vec![tag], vec![])],
            outputs: outs,
        }
    };
    let p1_outs: Vec<OutputRecord> = (0..4u8)
        .map(|v| OutputRecord::unspent(1_000 + u64::from(v), vec![0x01, v, 0x75, 0x51]))
        .collect();
    let p1 = parent(1, p1_outs.clone());
    let p2 = parent(2, vec![OutputRecord::unspent(7_000, vec![0x52])]);
    let (id1, id2) = (p1.tx.txid, p2.tx.txid);
    q.connect_block(Height(0), &header, &[p1, p2]).unwrap();
    let fk1 = q.tx_fk_by_txid(&id1).unwrap().unwrap();
    let fk2 = q.tx_fk_by_txid(&id2).unwrap().unwrap();
    let spent = [
        (id1, fk1, 0),
        (id1, fk1, 2),
        (id1, fk1, 2),
        (id2, fk2, 0),
        (id1, fk1, 9),
    ];
    let wire = rbitcoin_consensus::testutil::tx_v2(
        spent
            .iter()
            .map(|(txid, _, vout)| {
                rbitcoin_consensus::testutil::tx_in_max(Txid::from_byte_array(*txid), *vout)
            })
            .collect(),
        vec![rbitcoin_consensus::testutil::op_true_out(500)],
    );
    let stored: Vec<InputParent> = spent
        .iter()
        .map(|(_, fk, vout)| InputParent::Prevout {
            create_fk: *fk,
            vout: *vout,
        })
        .collect();
    let txid = wire.compute_txid().to_byte_array();
    for (path, inputs) in [("stored fk", &stored[..]), ("txid", &[][..])] {
        let _ = q.store().txs.sample_reset_body_decodes();
        let obj = tx_json_from_wire(
            &q,
            &wire,
            Network::Regtest,
            serde_json::json!({"confirmed": false}),
            inputs,
            txid,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            q.store().txs.sample_reset_body_decodes(),
            2,
            "body reads by {path}"
        );
        let vin = obj["vin"].as_array().unwrap();
        for (i, tin) in wire.input.iter().enumerate() {
            let alone = prevout_json(&q, inputs, i, tin, Network::Regtest, None).unwrap();
            assert_eq!(
                vin[i].get("prevout"),
                Some(
                    alone
                        .as_ref()
                        .map_or(&serde_json::Value::Null, |(prev, _, _)| prev)
                ),
                "input {i} by {path}"
            );
        }
        let values: Vec<Option<u64>> = vin.iter().map(|v| v["prevout"]["value"].as_u64()).collect();
        assert_eq!(
            values,
            vec![Some(1_000), Some(1_002), Some(1_002), Some(7_000), None],
            "by {path}"
        );
        assert_eq!(
            vin[1]["prevout"]["scriptpubkey"],
            serde_json::json!(rbitcoin_primitives::hex_encode(&p1_outs[2].script)),
            "by {path}"
        );
        assert!(
            obj.get("fee").is_none(),
            "an input without prevout leaves the fee out"
        );
    }
}

/// A store whose block 0 holds one parent per entry of `outs`, each paying
/// those (value, script) outputs. Returns the parent txids.
#[cfg(debug_assertions)]
fn parents_store(
    label: &str,
    outs: &[Vec<(u64, Vec<u8>)>],
) -> (rbitcoin_query::testutil::TempDir, Query, Vec<[u8; 32]>) {
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    let header = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: [1u8; 32],
        hash: [1u8; 32],
        size: 0,
        weight: 0,
    };
    let parents: Vec<TxApply> = outs
        .iter()
        .enumerate()
        .map(|(p, outs)| {
            let mut txid = [0u8; 32];
            txid[..2].copy_from_slice(&(p as u16).to_le_bytes());
            txid[31] = 0xcb;
            TxApply {
                tx: TxRecord {
                    txid,
                    version: 1,
                    locktime: 0,
                    input_count: 1,
                    output_count: outs.len() as u32,
                },
                inputs: vec![InputRecord::coinbase(
                    u32::MAX,
                    (p as u16).to_le_bytes().to_vec(),
                    vec![],
                )],
                outputs: outs
                    .iter()
                    .map(|(v, s)| OutputRecord::unspent(*v, s.clone()))
                    .collect(),
            }
        })
        .collect();
    let ids = parents.iter().map(|p| p.tx.txid).collect();
    q.connect_block(Height(0), &header, &parents).unwrap();
    (dir, q, ids)
}

/// A wire tx spending `spent` (txid, vout), paying one output.
#[cfg(debug_assertions)]
fn wire_spending(spent: &[([u8; 32], u32)]) -> bitcoin::Transaction {
    use bitcoin::hashes::Hash;
    rbitcoin_consensus::testutil::tx_v2(
        spent
            .iter()
            .map(|(txid, vout)| {
                rbitcoin_consensus::testutil::tx_in_max(
                    bitcoin::Txid::from_byte_array(*txid),
                    *vout,
                )
            })
            .collect(),
        vec![rbitcoin_consensus::testutil::tx_out(
            500,
            bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        )],
    )
}

/// The JSON of `wire` with `stored` inputs, the parent reads it took (calls
/// and body decodes), and a check that every input's prevout equals
/// [`prevout_json`]'s for that input alone.
#[cfg(debug_assertions)]
fn json_and_reads(
    q: &Query,
    wire: &bitcoin::Transaction,
    stored: &[rbitcoin_store::InputParent],
) -> (serde_json::Value, u64, u64) {
    use bitcoin::hashes::Hash;
    let _ = q.store().txs.sample_reset_outputs_at_calls();
    let _ = q.store().txs.sample_reset_body_decodes();
    let obj = tx_json_from_wire(
        q,
        wire,
        Network::Regtest,
        serde_json::json!({"confirmed": false}),
        stored,
        wire.compute_txid().to_byte_array(),
        None,
        None,
    )
    .unwrap();
    let calls = q.store().txs.sample_reset_outputs_at_calls();
    let decodes = q.store().txs.sample_reset_body_decodes();
    let vin = obj["vin"].as_array().unwrap();
    for (i, tin) in wire.input.iter().enumerate() {
        let alone = prevout_json(q, stored, i, tin, Network::Regtest, None).unwrap();
        assert_eq!(
            vin[i].get("prevout"),
            Some(
                alone
                    .as_ref()
                    .map_or(&serde_json::Value::Null, |(prev, _, _)| prev)
            ),
            "input {i}"
        );
    }
    (obj, calls, decodes)
}

/// A tx spending two outputs each of 40 parents reads each parent once, by
/// stored create fk and by txid, and every input gets its own prevout.
#[cfg(debug_assertions)]
#[test]
fn tx_json_reads_many_parents_once_each() {
    const PARENTS: u32 = 40;
    let outs: Vec<Vec<(u64, Vec<u8>)>> = (0..PARENTS)
        .map(|p| {
            (0..2u32)
                .map(|v| {
                    (
                        10_000 + u64::from(p * 2 + v),
                        vec![0x01, p as u8, 0x75, 0x51],
                    )
                })
                .collect()
        })
        .collect();
    let (_dir, q, ids) = parents_store("esplora-prevout-many", &outs);
    let spent: Vec<([u8; 32], u32)> = ids.iter().flat_map(|id| [(*id, 1), (*id, 0)]).collect();
    let wire = wire_spending(&spent);
    let stored: Vec<rbitcoin_store::InputParent> = spent
        .iter()
        .map(|(id, vout)| rbitcoin_store::InputParent::Prevout {
            create_fk: q.tx_fk_by_txid(id).unwrap().unwrap(),
            vout: *vout,
        })
        .collect();
    for (path, inputs) in [("stored fk", &stored[..]), ("txid", &[][..])] {
        let (obj, calls, decodes) = json_and_reads(&q, &wire, inputs);
        assert_eq!((calls, decodes), (40, 40), "parent reads by {path}");
        let values: Vec<u64> = obj["vin"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["prevout"]["value"].as_u64().unwrap())
            .collect();
        let want: Vec<u64> = (0..PARENTS)
            .flat_map(|p| [10_000 + u64::from(p * 2 + 1), 10_000 + u64::from(p * 2)])
            .collect();
        assert_eq!(values, want, "by {path}");
    }
}

/// A parent whose read fails is read once, not once more per vout: its
/// inputs get no prevout (as a read of each vout alone gives) and the fee
/// is left out, while the other parent's input keeps its prevout. Shown
/// with a stored create fk the store does not hold, and with a held parent
/// whose read the store refuses.
#[cfg(debug_assertions)]
#[test]
fn tx_json_failed_parent_read_is_read_once() {
    use rbitcoin_store::InputParent;
    let outs = vec![
        vec![
            (5_000, vec![0x51]),
            (5_001, vec![0x52]),
            (5_002, vec![0x53]),
        ],
        vec![(9_000, vec![0x54])],
    ];
    let (_dir, q, ids) = parents_store("esplora-prevout-failed-read", &outs);
    let fk0 = q.tx_fk_by_txid(&ids[0]).unwrap().unwrap();
    let fk1 = q.tx_fk_by_txid(&ids[1]).unwrap().unwrap();

    // Stored fks the store does not hold, of a txid it does not hold.
    let unknown_txid = [0xee; 32];
    let unknown_fk = Fk(fk1.0 + 1_000);
    let wire = wire_spending(&[
        (unknown_txid, 0),
        (unknown_txid, 1),
        (unknown_txid, 2),
        (ids[1], 0),
    ]);
    let stored: Vec<InputParent> = [(unknown_fk, 0), (unknown_fk, 1), (unknown_fk, 2), (fk1, 0)]
        .iter()
        .map(|(fk, vout)| InputParent::Prevout {
            create_fk: *fk,
            vout: *vout,
        })
        .collect();
    let (obj, calls, decodes) = json_and_reads(&q, &wire, &stored);
    assert_eq!((calls, decodes), (2, 1), "unknown fk read once");
    let has_prevout: Vec<bool> = obj["vin"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| !v["prevout"].is_null())
        .collect();
    assert_eq!(has_prevout, vec![false, false, false, true]);
    assert!(obj.get("fee").is_none());

    // A held parent whose read fails, reached by stored fk and then by txid.
    let wire = wire_spending(&[(ids[0], 0), (ids[0], 1), (ids[0], 2), (ids[1], 0)]);
    let stored: Vec<InputParent> = [(fk0, 0), (fk0, 1), (fk0, 2), (fk1, 0)]
        .iter()
        .map(|(fk, vout)| InputParent::Prevout {
            create_fk: *fk,
            vout: *vout,
        })
        .collect();
    let refuse = &q.store().txs.refuse_outputs_at_fk;
    refuse.store(fk0.0, std::sync::atomic::Ordering::Relaxed);
    for (path, inputs) in [("stored fk", &stored[..]), ("txid", &[][..])] {
        let (obj, calls, decodes) = json_and_reads(&q, &wire, inputs);
        assert_eq!(
            (calls, decodes),
            (2, 1),
            "refused parent read once by {path}"
        );
        let values: Vec<Option<u64>> = obj["vin"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["prevout"]["value"].as_u64())
            .collect();
        assert_eq!(values, vec![None, None, None, Some(9_000)], "by {path}");
        assert!(obj.get("fee").is_none());
    }
    refuse.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// `vin[].prevout` is always present and `null` when there is no spent output
/// to show: a coinbase input and a parent the node does not know. electrs serializes
/// `TxInValue.prevout` as `Option<TxOutValue>` without `skip_serializing_if`
/// (mempool/electrs e55bd2a `src/rest.rs:272`, Blockstream/electrs a5e1bd6
/// `src/rest.rs:227`), and `extract_tx_prevouts` skips coinbase inputs, so
/// every `vin` object carries the key. Covers the wire path (mempool body,
/// reconstructed block txs) and the pruned partial.
#[test]
fn vin_prevout_is_null_for_coinbase_and_unknown_parent() {
    use bitcoin::hashes::Hash;

    use bitcoin::{OutPoint, Sequence, Transaction, TxIn, Witness};
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("vin-prevout-null");
    let input = |previous_output| TxIn {
        previous_output,
        script_sig: rbitcoin_consensus::testutil::op_true_script(),
        sequence: Sequence::MAX,
        witness: Witness::new(),
    };
    let coinbase = rbitcoin_consensus::testutil::tx_v2(
        vec![input(OutPoint::null())],
        vec![rbitcoin_consensus::testutil::op_true_out(50)],
    );
    let v = build_tx_json_from_tx(&q, &coinbase, Network::Regtest, None, None).unwrap();
    assert_eq!(
        v["vin"][0].get("prevout"),
        Some(&serde_json::Value::Null),
        "coinbase: {v}"
    );

    let unknown = Transaction {
        input: vec![input(OutPoint {
            txid: bitcoin::Txid::from_byte_array([0xee; 32]),
            vout: 3,
        })],
        ..coinbase.clone()
    };
    let v = build_tx_json_from_tx(&q, &unknown, Network::Regtest, None, None).unwrap();
    assert_eq!(
        v["vin"][0].get("prevout"),
        Some(&serde_json::Value::Null),
        "unknown parent: {v}"
    );

    // Pruned: a stored coinbase, and a spend of its output 0.
    let mut cb_txid = [0u8; 32];
    cb_txid[31] = 0xc1;
    let h0 = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: cb_txid,
        hash: cb_txid,
        size: 0,
        weight: 0,
    };
    let cb = TxApply {
        tx: TxRecord {
            txid: cb_txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord::coinbase(u32::MAX, vec![0], vec![])],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    };
    let hfk0 = q.connect_block(Height(0), &h0, &[cb]).unwrap();
    let cb_fk = q.block_tx_fks(Height(0)).unwrap()[0];

    let mut spend_txid = [0u8; 32];
    spend_txid[31] = 0xc2;
    let h1 = HeaderRecord {
        prev_fk: hfk0,
        version: 1,
        timestamp: 2,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: spend_txid,
        hash: rbitcoin_store::block_header_hash(1, &cb_txid, &spend_txid, 2, 0x207fffff, 0),
        size: 0,
        weight: 0,
    };
    let spend = TxApply {
        tx: TxRecord {
            txid: spend_txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: cb_txid,
            parent: rbitcoin_store::InputParent::Prevout {
                create_fk: cb_fk,
                vout: 0,
            },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(49_0000_0000, vec![0x51])],
    };
    q.connect_block(Height(1), &h1, &[spend]).unwrap();
    let spend_fk = q.block_tx_fks(Height(1)).unwrap()[0];

    let pruned = build_tx_json_pruned(&q, cb_fk, Network::Regtest, None).unwrap();
    assert_eq!(pruned["vin"][0]["is_coinbase"], true, "{pruned}");
    assert_eq!(
        pruned["vin"][0].get("prevout"),
        Some(&serde_json::Value::Null),
        "pruned coinbase: {pruned}"
    );
    let pruned = build_tx_json_pruned(&q, spend_fk, Network::Regtest, None).unwrap();
    assert_eq!(
        pruned["vin"][0]["prevout"]["value"], 50_0000_0000u64,
        "pruned stored output: {pruned}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A page of more than 25 full transactions is built up to one block's
/// bytes; past them it is refused at the row that goes over. A page of 25
/// is answered whatever its size.
#[test]
fn a_page_of_full_transactions_stops_at_a_block_of_bytes() {
    use rbitcoin_query::testutil::{fixture_header, fixture_pay, tiny_query_labeled};
    let (_dir, q) = tiny_query_labeled("esplora-page-bytes");
    let script = vec![0x51u8; 9_000];
    let mut txs = Vec::new();
    for i in 0..40u32 {
        let mut tx = fixture_pay(i + 1, &script);
        tx.outputs = vec![tx.outputs[0].clone(); 20];
        tx.tx.output_count = 20;
        txs.push(tx);
    }
    let header = fixture_header(0, 0, Fk::NULL, None, &txs);
    q.connect_block(Height(0), &header, &txs).unwrap();
    q.apply_sh_pending().unwrap();
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let items: Vec<_> = txs
        .iter()
        .enumerate()
        .map(|(i, tx)| rbitcoin_query::ScriptHashHistoryItem {
            txid: tx.tx.txid,
            fee: None,
            height: 0,
            tx_fk: Fk(i as u64 + 1),
        })
        .collect();
    let page = |n: usize| {
        history_items_to_tx_json(&q, &[], &items[..n], Network::Regtest, &view)
            .unwrap()
            .map(|rows| rows.len())
    };
    assert_eq!(page(25), Some(25));
    assert_eq!(page(40), None, "40 transactions of 180 kB");
}

/// The bytes of a page are those of its reply, prevouts included: small
/// transactions that spend outputs with long scripts fill it.
#[test]
fn a_page_counts_the_prevouts_it_holds() {
    use rbitcoin_query::testutil::{fixture_header, fixture_pay, tiny_query_labeled};
    let (_dir, q) = tiny_query_labeled("esplora-page-prevouts");
    let mut parent = fixture_pay(1, &[0x51u8; 9_000]);
    parent.outputs = vec![parent.outputs[0].clone(); 600];
    parent.tx.output_count = 600;
    let mut txs = vec![parent];
    for i in 0..30u32 {
        let mut tx = fixture_pay(i + 2, &[0x51]);
        let input = tx.inputs[0].clone();
        tx.inputs = (0..20)
            .map(|n| rbitcoin_store::InputRecord {
                prev_txid: txs[0].tx.txid,
                parent: rbitcoin_store::InputParent::Prevout {
                    create_fk: Fk(1),
                    vout: i * 20 + n,
                },
                ..input.clone()
            })
            .collect();
        tx.tx.input_count = 20;
        txs.push(tx);
    }
    let header = fixture_header(0, 0, Fk::NULL, None, &txs);
    q.connect_block(Height(0), &header, &txs).unwrap();
    q.apply_sh_pending().unwrap();
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let items: Vec<_> = (1..=30u64)
        .map(|i| rbitcoin_query::ScriptHashHistoryItem {
            txid: txs[i as usize].tx.txid,
            fee: None,
            height: 0,
            tx_fk: Fk(i + 1),
        })
        .collect();
    let page = |n: usize| {
        history_items_to_tx_json(&q, &[], &items[..n], Network::Regtest, &view)
            .unwrap()
            .map(|rows| rows.len())
    };
    assert_eq!(page(25), Some(25));
    assert_eq!(page(30), None, "600 prevouts of 9 kB");
}
