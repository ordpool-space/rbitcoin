use rbitcoin_primitives::{Fk, Height, SCHEMA_VERSION, STORE_MAGIC};
use rbitcoin_store::error::StoreError;
use rbitcoin_store::hashhead::HeadScale;
use rbitcoin_store::head_resolve_pick::LeftoverMissOn;
use rbitcoin_store::header_table::HeaderRecord;
use rbitcoin_store::point_table::{self};
use rbitcoin_store::store::*;
use rbitcoin_store::tx_table::{InputRecord, OutputRecord, TxRecord};
use std::path::Path;

mod legacy_rename_tests;

fn tmp() -> rbitcoin_store::testutil::TempDir {
    rbitcoin_store::testutil::TempDir::labeled("store").unwrap()
}

/// A `tx.head` snapshot that runs out of space at stop fails the shutdown
/// flush, so the node does not report a clean exit (issue 2370).
#[cfg(debug_assertions)]
#[test]
fn shutdown_snapshot_out_of_space_fails_the_shutdown_flush() {
    use rbitcoin_store::address_head::{clear_snapshot_full, set_snapshot_full};
    let dir = tmp();
    let s = Store::open_or_create_tiny(&dir).unwrap();
    let create = coinbase_item([7u8; 32], vec![OutputRecord::unspent(10, vec![0x51])]);
    s.put_tx_full_batch_indexed(&[create], true).unwrap();
    let oa = dir.join("tx.head").join("000000");
    set_snapshot_full(&oa);
    assert!(s.flush_for_shutdown(true).is_err());
    clear_snapshot_full(&oa);
}

fn sh_put_create(s: &Store, rec: rbitcoin_store::scripthash::ScriptHashRecord) {
    s.scripthash
        .put_create_batch_append(std::slice::from_ref(&rec))
        .unwrap();
}

#[test]
fn datadir_bytes_cache_skips_the_walk_inside_thirty_seconds() {
    use std::time::{Duration, Instant};
    let t0 = Instant::now();
    let ttl = Duration::from_secs(30);
    let mut walks = 0u32;
    let (at, n) = cached_dir_bytes(None, t0, ttl, || {
        walks += 1;
        10
    });
    assert_eq!((at, n, walks), (t0, 10, 1));
    let (at2, n2) = cached_dir_bytes(Some((at, n)), t0 + Duration::from_secs(29), ttl, || {
        walks += 1;
        99
    });
    assert_eq!(at2, at);
    assert_eq!(n2, 10);
    assert_eq!(walks, 1, "a new file inside the ttl must not be walked");
    let (at3, n3) = cached_dir_bytes(Some((at2, n2)), t0 + ttl, ttl, || {
        walks += 1;
        99
    });
    assert_eq!(at3, t0 + ttl);
    assert_eq!(n3, 99);
    assert_eq!(walks, 2);
}

#[test]
fn publish_dir_bytes_keeps_the_newer_sample() {
    use std::time::{Duration, Instant};
    let t0 = Instant::now();
    let later = t0 + Duration::from_millis(1);
    let mut slot = None;
    assert_eq!(publish_dir_bytes(&mut slot, t0, 10), 10);
    assert_eq!(publish_dir_bytes(&mut slot, later, 40), 40);
    assert_eq!(
        publish_dir_bytes(&mut slot, t0, 10),
        40,
        "a slower walk must not replace a newer total"
    );
    assert_eq!(slot, Some((later, 40)));
}

#[test]
fn spindle_wait_blocks_only_while_datadir_hdd_is_held() {
    use std::sync::mpsc;
    use std::time::Duration;
    let dir = tmp();
    let store = Store::create_tiny(&dir).unwrap();
    for hdd in [false, true] {
        store.set_datadir_hdd(hdd);
        let (tx, rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let _hold = store.spindle_hold();
            scope.spawn(|| {
                store.spindle_wait();
                let _ = tx.send(());
            });
            let early = rx.recv_timeout(Duration::from_millis(300));
            drop(_hold);
            if hdd {
                assert!(early.is_err(), "wait returned while the hold was alive");
                rx.recv_timeout(Duration::from_secs(2))
                    .expect("waiter finishes after the hold drops");
            } else {
                early.expect("flag off does not block");
            }
        });
    }
}

#[test]
fn open_tiny_reopen_still_works() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    let s = Store::open_tiny(&dir).unwrap();
    drop(s);
}

#[test]
fn occupied_schema23_header_body_opens_as_24() {
    use rbitcoin_store::file::{TableFile, FILE_HEADER_LEN};
    use rbitcoin_store::header_table::HeaderRecord;
    let dir = tmp();
    let hash = [0x44u8; 32];
    {
        let s = Store::create_tiny(&dir).unwrap();
        let hdr = HeaderRecord {
            prev_fk: Fk::NULL,
            version: 1,
            timestamp: 1,
            bits: 0x1d00ffff,
            nonce: 1,
            merkle_root: [1u8; 32],
            hash,
            size: 0,
            weight: 0,
        };
        s.put_header(&hdr).unwrap();
        s.flush().unwrap();
    }
    {
        let body_path = dir.join("header.body");
        let src = TableFile::open(&body_path, rbitcoin_primitives::TableKind::Header).unwrap();
        let rec = HeaderRecord::decode(&{
            let mut b = [0u8; rbitcoin_store::header_table::HEADER_RECORD_LEN];
            src.read_at(FILE_HEADER_LEN as u64, &mut b).unwrap();
            b
        })
        .unwrap();
        drop(src);
        let dst = TableFile::create(
            dir.join("header.body.v23tmp"),
            rbitcoin_primitives::TableKind::Header,
        )
        .unwrap();
        dst.write_at(FILE_HEADER_LEN as u64, &rec.encode()).unwrap();
        dst.set_logical_len(
            FILE_HEADER_LEN as u64 + rbitcoin_store::header_table::HEADER_RECORD_LEN as u64,
        )
        .unwrap();
        dst.flush().unwrap();
        drop(dst);
        std::fs::rename(dir.join("header.body.v23tmp"), dir.join("header.body")).unwrap();
        let mut meta = STORE_MAGIC.to_vec();
        meta.extend_from_slice(&23u16.to_le_bytes());
        std::fs::write(dir.join("meta"), meta).unwrap();
    }
    let s = Store::open_tiny(&dir).unwrap();
    let got = s.headers.get_by_hash(&hash).unwrap().unwrap().1;
    assert_eq!(got.hash, hash);
    assert_eq!(got.size, 0);
    assert_eq!(got.weight, 0);
    drop(s);
    let meta = std::fs::read(dir.join("meta")).unwrap();
    assert_eq!(u16::from_le_bytes([meta[4], meta[5]]), SCHEMA_VERSION);
}

#[test]
fn open_refuses_shared_file_scripthash_body() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    let body = dir.join("scripthash.body");
    std::fs::remove_dir_all(&body).unwrap();
    rbitcoin_store::file::TableFile::create(&body, rbitcoin_primitives::TableKind::ScriptHash)
        .unwrap();
    match Store::open_tiny(&dir) {
        Err(StoreError::Corrupt(m)) => {
            assert_eq!(m, rbitcoin_store::scripthash::INDEX_REFUSE_SHARED_SH_BODY);
            assert!(m.contains("Class A kept"), "{m}");
        }
        Ok(_) => panic!("Shared scripthash.body must refuse Store::open"),
        Err(other) => panic!("expected INDEX_REFUSE_SHARED_SH_BODY, got {other}"),
    }
    assert!(dir.join("txout.body").exists());
}

#[test]
fn open_refuses_pack8_paged_mode_10() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        sh_put_create(
            &s,
            rbitcoin_store::scripthash::ScriptHashRecord::from_fk([0x11u8; 32], Fk(1)),
        );
        s.flush().unwrap();
    }
    let ingest = dir.join("scripthash.ovf").join("ingest");
    let mut bytes = std::fs::read(&ingest).unwrap();
    let hdr = rbitcoin_store::file::FILE_HEADER_LEN;
    let slot = rbitcoin_store::scripthash_layout::SH_HEAD_SLOT_SIZE;
    let key_len = rbitcoin_store::scripthash_layout::SH_HEAD_KEY_LEN;
    let mode10 = ((2u64 << 62) | 4096u64).to_le_bytes();
    let mut i = hdr;
    while i + slot <= bytes.len() {
        let val = &bytes[i + key_len..i + slot];
        if val.iter().any(|&b| b != 0) {
            bytes[i + key_len..i + slot].copy_from_slice(&mode10);
        }
        i += slot;
    }
    std::fs::write(&ingest, &bytes).unwrap();
    match Store::open_tiny(&dir) {
        Err(StoreError::Corrupt(m)) => {
            assert_eq!(m, rbitcoin_store::scripthash_layout::INDEX_REFUSE_PAGED_SH);
            assert!(m.contains("Class A kept"), "{m}");
        }
        Ok(_) => panic!("Paged pack8 must refuse Store::open"),
        Err(other) => panic!("expected INDEX_REFUSE_PAGED_SH, got {other}"),
    }
    assert!(dir.join("txout.body").exists());
}

#[test]
fn shared_tiny_store_fixture_is_tiny_unique_and_drop_cleans() {
    let path;
    {
        let (dir, store) = rbitcoin_store::testutil::tiny_store();
        path = dir.path().to_path_buf();
        assert!(path.is_dir(), "fixture must create {path:?}");
        assert_eq!(store.headers.head_target_slots(), 64);
        assert_eq!(store.head_scale(), HeadScale::Tiny);
        let (dir2, store2) = rbitcoin_store::testutil::tiny_store();
        assert_ne!(dir.path(), dir2.path(), "each open must be a unique path");
        assert_eq!(store2.headers.head_target_slots(), 64);
    }
    assert!(
        !path.exists(),
        "drop must remove the Tiny store directory {path:?}"
    );
}

#[test]
fn open_time_scale_is_explicit_not_env_or_cargo_test_sniff() {
    // Production constructors are Mainnet even under `cargo test`.
    let mainnet = StoreLayout::single("/tmp/rbitcoin-scale-unused");
    assert_eq!(mainnet.head_scale, HeadScale::Mainnet);
    assert_eq!(mainnet.header_slots(), 1 << 22);
    assert_eq!(mainnet.sh_shard_count(), 64);
    assert_eq!(
        mainnet.tx_head_bits(),
        rbitcoin_store::address_head::MAINNET_BITS
    );
    // Do not create those files in the default suite.

    let tiny_layout = StoreLayout::tiny("/tmp/rbitcoin-scale-unused-tiny");
    assert_eq!(tiny_layout.head_scale, HeadScale::Tiny);
    assert_eq!(tiny_layout.header_slots(), 64);
    assert_eq!(tiny_layout.sh_shard_count(), 1);
    assert_eq!(
        tiny_layout.tx_head_bits(),
        rbitcoin_store::address_head::TINY_BITS
    );

    let dir = tmp();
    let s = Store::create_layout(StoreLayout::tiny(&dir)).unwrap();
    assert_eq!(s.head_scale(), HeadScale::Tiny);
    assert_eq!(s.headers.head_target_slots(), 64);
    assert_eq!(s.scripthash.head_shard_count(), 1);
    assert_eq!(s.txs.head_bits(), rbitcoin_store::address_head::TINY_BITS);
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);

    let still_mainnet = StoreLayout::single("/tmp/rbitcoin-scale-unused-2");
    assert_eq!(
        still_mainnet.head_scale,
        HeadScale::Mainnet,
        "explicit Mainnet open keeps the mainnet scale"
    );
    assert_eq!(still_mainnet.header_slots(), 1 << 22);
}

fn coinbase_item(
    txid: [u8; 32],
    outs: Vec<OutputRecord>,
) -> (TxRecord, Vec<InputRecord>, Vec<OutputRecord>) {
    let n_out = outs.len() as u32;
    (
        TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: n_out,
        },
        vec![InputRecord::coinbase(u32::MAX, vec![0x01], vec![])],
        outs,
    )
}

/// Class C only: coinbase fk at height is header_txs first — no body.
#[test]
fn coinbase_fk_at_heights_matches_first_tx() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    let hdr = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x1d00ffff,
        nonce: 1,
        merkle_root: [1u8; 32],
        hash: [2u8; 32],
        size: 0,
        weight: 0,
    };
    let hfk = s.put_header(&hdr).unwrap();
    // Two txs: coinbase + one non-cb (contiguous Class A ids).
    let (cb_tx, cb_in, cb_out) = coinbase_item(
        [10u8; 32],
        vec![OutputRecord {
            value: 50_0000_0000,
            script: vec![0x51],
            spender_field: Fk::NULL,
            multi_spender: false,
        }],
    );
    let cb_fks = s
        .put_tx_full_batch_indexed(&[(cb_tx, cb_in, cb_out)], false)
        .unwrap();
    let non_tx = TxRecord {
        txid: [11u8; 32],
        version: 1,
        locktime: 0,
        input_count: 1,
        output_count: 1,
    };
    let non_in = vec![InputRecord {
        prev_txid: [10u8; 32],
        parent: rbitcoin_store::InputParent::Prevout {
            create_fk: cb_fks[0],
            vout: 0,
        },
        script_sig: vec![],
        sequence: 0xffff_ffff,
        witness: vec![],
    }];
    let non_out = vec![OutputRecord {
        value: 1,
        script: vec![0x51],
        spender_field: Fk::NULL,
        multi_spender: false,
    }];
    let non_fks = s
        .put_tx_full_batch_indexed(&[(non_tx, non_in, non_out)], false)
        .unwrap();
    let fks = [cb_fks[0], non_fks[0]];
    assert_eq!(fks.len(), 2);
    s.header_txs
        .put_range(&rbitcoin_store::ClassCWrite::for_test(), hfk, fks[0], 2)
        .unwrap();
    s.confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), hfk)
        .unwrap();
    s.rebuild_height_fence().unwrap();

    let map = s.coinbase_fk_at_heights(&[0, 1, 99]).unwrap();
    assert_eq!(map.get(&0).copied(), Some(fks[0]));
    assert!(!map.contains_key(&1)); // no confirmed height 1
    assert!(!map.contains_key(&99));
    assert_ne!(map.get(&0).copied().unwrap(), fks[1]);
}

#[allow(clippy::cognitive_complexity)] // one fixture, many error arms
#[test]
fn store_create_open_archive_spend_and_meta_errors() {
    let dir = tmp();
    assert!(matches!(
        Store::open_tiny(dir.join("missing")),
        Err(StoreError::NotDirectory(_))
    ));
    {
        let file = dir.join("open-file-not-dir");
        std::fs::write(&file, b"x").unwrap();
        assert!(matches!(
            Store::open_tiny(&file),
            Err(StoreError::NotDirectory(_))
        ));
    }

    let s = Store::create_tiny(&dir).unwrap();
    assert_eq!(s.path(), dir.as_path());
    assert!(s.tip_height().is_none());
    assert_eq!(s.header_count(), 0);
    assert_eq!(s.archived_block_count().unwrap(), 0);
    assert_eq!(s.spender_list_count(), 0);

    let hdr = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x1d00ffff,
        nonce: 1,
        merkle_root: [3u8; 32],
        hash: [4u8; 32],
        size: 0,
        weight: 0,
    };
    let hfk = s.put_header(&hdr).unwrap();
    assert_eq!(s.get_header(hfk).unwrap().hash, [4u8; 32]);
    assert_eq!(s.get_header_by_hash(&[4u8; 32]).unwrap().unwrap().0, hfk);

    let create = coinbase_item(
        [10u8; 32],
        vec![
            OutputRecord::unspent(50, vec![0x51]),
            OutputRecord::unspent(25, vec![0x51]),
        ],
    );
    let fks = s.put_tx_full_batch_indexed(&[create], true).unwrap();
    let create_fk = fks[0];
    let _ = s.txs.sample_reset_body_decodes();
    let (meta, outs) = s.get_tx_meta_and_outputs(create_fk).unwrap();
    assert_eq!(meta.txid, [10u8; 32]);
    assert_eq!(outs.len(), 2);
    assert_eq!(
        s.txs.sample_reset_body_decodes(),
        1,
        "one packed body decode"
    );
    assert_eq!(s.get_tx(create_fk).unwrap().txid, [10u8; 32]);
    assert_eq!(
        s.txs.sample_reset_body_decodes(),
        1,
        "get_tx is the same packed decode with the outs dropped"
    );
    let full = s.get_tx_full(create_fk).unwrap();
    assert_eq!(full.2.len(), 2);
    let (m2, prevs) = s.get_tx_meta_and_prevouts(create_fk).unwrap();
    assert_eq!(m2.txid, [10u8; 32]);
    assert_eq!(prevs.len(), 1);
    assert_eq!(s.get_tx_full(create_fk).unwrap().0.txid, [10u8; 32]);
    assert_eq!(s.get_tx_meta_and_prevouts(create_fk).unwrap().1.len(), 1);
    assert_eq!(s.get_tx_meta_and_outputs(create_fk).unwrap().1.len(), 2);
    assert_eq!(
        s.txs.sample_reset_body_decodes(),
        1,
        "one outs read decodes; full and prevout reads are not outs decodes"
    );
    let mut span_hashes = Vec::new();
    s.for_each_create_script_hashes_in_fk_span(create_fk.0, create_fk.0, |_fk, sh| {
        span_hashes.push(sh);
        Ok(())
    })
    .unwrap();
    let expect: Vec<[u8; 32]> = outs
        .iter()
        .map(|o| rbitcoin_store::scripthash::script_hash(&o.script))
        .collect();
    assert_eq!(
        span_hashes, expect,
        "fk-span script hashes must match per-fk decode"
    );
    assert_eq!(s.get_fk_by_txid(&[10u8; 32]).unwrap(), Some(create_fk));
    assert_eq!(
        s.txs.sample_reset_body_decodes(),
        0,
        "fk resolve verifies txid.body only"
    );
    assert_eq!(s.get_tx_by_txid(&[10u8; 32]).unwrap().unwrap().0, create_fk);
    assert_eq!(
        s.txs.sample_reset_body_decodes(),
        1,
        "one decode for the returned record"
    );

    let spend = (
        TxRecord {
            txid: [11u8; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![InputRecord {
            prev_txid: [10u8; 32],
            parent: rbitcoin_store::InputParent::Prevout { create_fk, vout: 0 },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        vec![OutputRecord::unspent(49, vec![0x51])],
    );
    let spend_fk = s.put_tx_full_batch_indexed(&[spend], true).unwrap()[0];
    s.put_spend_create(create_fk, 0, spend_fk, 0).unwrap();
    s.put_spend_create(create_fk, 0, spend_fk, 0).unwrap();
    let spend2 = (
        TxRecord {
            txid: [12u8; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![InputRecord {
            prev_txid: [10u8; 32],
            parent: rbitcoin_store::InputParent::Prevout { create_fk, vout: 0 },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        vec![OutputRecord::unspent(1, vec![0x51])],
    );
    let spend2_fk = s.put_tx_full_batch_indexed(&[spend2], true).unwrap()[0];
    s.put_spend_create(create_fk, 0, spend2_fk, 0).unwrap();
    assert!(s.spender_list_count() >= 2);

    // Third spender prepends multi list.
    let spend3 = (
        TxRecord {
            txid: [13u8; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![InputRecord {
            prev_txid: [10u8; 32],
            parent: rbitcoin_store::InputParent::Prevout { create_fk, vout: 0 },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        vec![OutputRecord::unspent(1, vec![0x51])],
    );
    let spend3_fk = s.put_tx_full_batch_indexed(&[spend3], true).unwrap()[0];
    let _ = s.txs.sample_reset_body_decodes();
    s.put_spend(&[10u8; 32], 0, spend3_fk, 0).unwrap();
    assert_eq!(
        s.txs.sample_reset_body_decodes(),
        0,
        "put_spend resolves the create by head probe only"
    );
    s.put_spend_batch(&[([10u8; 32], 1, spend_fk, 0)]).unwrap();
    s.put_spend_create(create_fk, 1, spend2_fk, 0).unwrap();
    let (soff, slen) = s.tx_spent_range(create_fk).unwrap();
    point_table::put_spend_on_create_at(
        &s.txs,
        &s.spenders,
        create_fk,
        1,
        spend3_fk,
        0,
        Some((soff, slen)),
    )
    .unwrap();
    point_table::put_spend_on_create_at(
        &s.txs,
        &s.spenders,
        create_fk,
        1,
        spend_fk,
        0,
        Some((soff, slen)),
    )
    .unwrap();

    // Class C: confirm spenders + heights. Body list must include spend_fk
    // (membership is part of is_confirmed_strong).
    s.confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), hfk)
        .unwrap();
    // Contiguous body covering create..spend (sequential put order).
    let body_first = create_fk.0.min(spend_fk.0);
    let body_last = create_fk.0.max(spend_fk.0);
    s.header_txs
        .put_range(
            &rbitcoin_store::ClassCWrite::for_test(),
            hfk,
            Fk(body_first),
            (body_last - body_first + 1) as u32,
        )
        .unwrap();
    s.strong_tx
        .set_strong(&rbitcoin_store::ClassCWrite::for_test(), spend_fk, hfk)
        .unwrap();
    s.rebuild_height_fence().unwrap();
    assert!(s.is_confirmed_strong(spend_fk).unwrap());
    assert!(!s.is_confirmed_strong(spend2_fk).unwrap());
    assert!(s
        .has_confirmed_strong_spender_create(create_fk, 0, Some((soff, slen)))
        .unwrap());
    let _ = s.txs.sample_reset_body_decodes();
    assert!(s.has_confirmed_strong_spender(&[10u8; 32], 0).unwrap());
    assert_eq!(
        s.txs.sample_reset_body_decodes(),
        0,
        "the spentness probe resolves the create by head probe only"
    );
    let unspent = s
        .unspent_create_vouts(create_fk, &[0, 1], Some((soff, slen)))
        .unwrap();
    // vout 0 has confirmed strong spender; vout1 multi without strong may still be unspent
    assert!(!unspent.contains(&0));
    let raw = s.spenders_raw(&[10u8; 32], 0).unwrap();
    assert!(raw.len() >= 2);
    let strong_sp = s.spenders(&[10u8; 32], 0).unwrap();
    assert_eq!(strong_sp.len(), 1);
    assert_eq!(strong_sp[0].spending_tx_fk, spend_fk);
    assert_eq!(
        s.txs.sample_reset_body_decodes(),
        0,
        "spender walks resolve the create by head probe only"
    );

    let ranges = s.tx_body_range_batch(&[create_fk, spend_fk]).unwrap();
    assert_eq!(ranges.len(), 2);
    let full_b = s.get_tx_full(create_fk).unwrap();
    assert_eq!(full_b.0.txid, [10u8; 32]);
    let outs_b = s.get_tx_meta_and_outputs(create_fk).unwrap();
    assert_eq!(outs_b.1.len(), 2);
    let heights = s.tx_height_get_batch(&[spend_fk, create_fk]).unwrap();
    assert_eq!(heights[0], Some(0));

    assert_eq!(s.archived_block_count().unwrap(), 1);
    s.flush_header_archive().unwrap();
    s.flush_for_shutdown(true).unwrap();

    // repair: strong not on the fence
    s.strong_tx
        .set_strong(&rbitcoin_store::ClassCWrite::for_test(), spend2_fk, hfk)
        .unwrap();
    let cleared = s.repair_class_c_above_tip().unwrap();
    assert!(cleared >= 1);
    assert!(!s.is_confirmed_strong(spend2_fk).unwrap());

    s.flush().unwrap();
    drop(s);

    let s = Store::open_tiny(&dir).unwrap();
    assert_eq!(s.header_count(), 1);
    let s2 = Store::open_or_create_tiny(&dir).unwrap();
    assert_eq!(s2.header_count(), 1);
    drop(s2);

    let dir2 = tmp();
    let s3 = Store::open_or_create_tiny(&dir2).unwrap();
    assert_eq!(s3.header_count(), 0);
    drop(s3);

    assert!(matches!(
        check_meta(std::path::Path::new("/no/such")),
        Err(StoreError::Io { .. })
    ));
    {
        let bad = tmp();
        std::fs::create_dir_all(&bad).unwrap();
        std::fs::write(bad.join("meta"), b"xx").unwrap();
        match check_meta(&bad) {
            Err(StoreError::Corrupt(m)) => assert_eq!(m, "meta too short"),
            other => panic!("short meta: {other:?}"),
        }
    }
}

#[test]
fn open_refuses_legacy_ahead_sidecars() {
    for name in [
        "confirmed.body.ahead",
        "header_txs_first.body.ahead",
        "header_txs_count.body.ahead",
        "header.head.ahead",
    ] {
        let dir = tmp();
        {
            let s = Store::create_tiny(&dir).unwrap();
            s.flush().unwrap();
        }
        let ahead = dir.join(name);
        std::fs::write(&ahead, b"legacy").unwrap();
        match Store::open_tiny(&dir) {
            Err(StoreError::Corrupt(m)) => assert!(m.contains(name), "{name}: {m}"),
            Ok(_) => panic!("{name} opened"),
            Err(other) => panic!("{name}: {other}"),
        }
        assert!(ahead.is_file(), "{name} must stay");
    }
}

/// The base binary wrote one `.ahead` per `header.head` generation. Open
/// refuses a leftover generation sidecar the way it refuses the base one.
#[test]
fn open_refuses_a_legacy_generation_ahead_sidecar() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    std::fs::copy(dir.join("header.head"), dir.join("header.head.g1")).unwrap();
    let ahead = dir.join("header.head.g1.ahead");
    std::fs::write(&ahead, b"legacy").unwrap();
    match Store::open_tiny(&dir) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("header.head.gN.ahead"), "{m}"),
        Ok(_) => panic!("header.head.g1.ahead opened"),
        Err(other) => panic!("header.head.g1.ahead: {other}"),
    }
    assert!(ahead.is_file(), "header.head.g1.ahead must stay");
}

/// A header row on disk that `header.head` does not name is the crash after
/// the body length is durable and before the head insert. Open indexes that
/// tail with no mark, so the next put finds the row instead of appending a
/// second one.
#[test]
fn open_indexes_header_rows_the_head_does_not_name() {
    use rbitcoin_store::file::FILE_HEADER_LEN;
    use rbitcoin_store::header_table::HEADER_RECORD_LEN;
    let header = |hash: [u8; 32]| HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x1d00ffff,
        nonce: 1,
        merkle_root: [1u8; 32],
        hash,
        size: 0,
        weight: 0,
    };
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.put_header(&header([0x63u8; 32])).unwrap();
        s.flush().unwrap();
    }
    let late = header([0x64u8; 32]);
    append_header_row(&dir, FILE_HEADER_LEN + HEADER_RECORD_LEN, &late);
    assert!(!dir.join("guard").join("header.body").exists());
    let s = Store::open_tiny(&dir).unwrap();
    assert_eq!(s.header_count(), 2);
    let found = s.get_header_by_hash(&late.hash).unwrap().map(|(fk, _)| fk);
    assert_eq!(found, Some(Fk(2)), "the unnamed row is not in header.head");
    assert_eq!(s.put_header(&late).unwrap(), Fk(2));
    assert_eq!(s.header_count(), 2, "a second row for one hash");
    drop(s);
}

/// The schema-24 header conversion writes a temp file and renames it. It
/// arms no mark: the live body is untouched until the rename, and meta may
/// still be below 31.
#[test]
fn v24_header_conversion_publishes_no_mark() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        let hdr = HeaderRecord {
            prev_fk: Fk::NULL,
            version: 1,
            timestamp: 1,
            bits: 0x1d00ffff,
            nonce: 1,
            merkle_root: [1u8; 32],
            hash: [0x65u8; 32],
            size: 0,
            weight: 0,
        };
        s.put_header(&hdr).unwrap();
        s.flush().unwrap();
    }
    widen_header_body_to_96(&dir);
    let _ = std::fs::remove_dir_all(dir.join("guard"));
    rbitcoin_store::header_table::HeaderTable::rewrite_v24_body_to_88(&dir).unwrap();
    assert!(
        !dir.join("guard").exists(),
        "the conversion armed a mark over its temp file"
    );
}

/// A store with no chain yet but with a guard mark is not an incomplete
/// first creation. An unreadable mark is refused, not wiped with the store.
#[test]
fn an_unreadable_mark_is_not_an_incomplete_creation() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    std::fs::create_dir_all(dir.join("guard")).unwrap();
    std::fs::write(dir.join("guard/class_c"), b"not a guard file").unwrap();
    assert!(
        Store::open_or_create_tiny(&dir).is_err(),
        "an unreadable mark was replaced as an incomplete creation"
    );
    assert!(dir.join("guard/class_c").is_file());
}

/// A crash during the very first header append can leave that row on disk
/// with an empty `header.head`. The `guard/header.body` flag tells open to
/// index it, not refuse the store as one whose head was lost.
#[test]
fn open_indexes_a_first_header_row_the_head_does_not_name() {
    let dir = tmp();
    let first = arm_first_header_row_mark(&dir);
    let s = Store::open_tiny(&dir).expect("the first unindexed row was refused");
    assert_first_header_row_indexed(&s, &first);
    drop(s);
}

/// An open that stops after it reads the flag and before the head names the
/// row must leave the flag. The next open then still indexes the row instead
/// of refusing an empty head with no flag.
#[test]
fn open_keeps_the_header_body_mark_until_the_head_names_the_row() {
    let dir = tmp();
    let first = arm_first_header_row_mark(&dir);
    let stop = dir.join("header.head.ahead");
    std::fs::write(&stop, b"stop the open after the body replay").unwrap();
    assert!(
        Store::open_tiny(&dir).is_err(),
        "the planted refusal did not stop open"
    );
    std::fs::remove_file(&stop).unwrap();
    assert!(dir
        .join(rbitcoin_store::page_guard::HEADER_BODY_MARK)
        .exists());
    let s = Store::open_tiny(&dir).expect("the second open refused the unindexed row");
    assert_first_header_row_indexed(&s, &first);
    drop(s);
    assert!(!dir
        .join(rbitcoin_store::page_guard::HEADER_BODY_MARK)
        .exists());
}

/// An empty store with one first header row durable in `header.body`, its
/// length published, and the `guard/header.body` flag, as a crash before
/// the head insert leaves it.
fn arm_first_header_row_mark(dir: &Path) -> HeaderRecord {
    use rbitcoin_store::file::FILE_HEADER_LEN;
    let first = loose_header(0x66);
    {
        let s = Store::create_tiny(dir).unwrap();
        s.flush().unwrap();
    }
    let flag = dir.join(rbitcoin_store::page_guard::HEADER_BODY_MARK);
    std::fs::create_dir_all(flag.parent().unwrap()).unwrap();
    std::fs::write(&flag, b"").unwrap();
    append_header_row(dir, FILE_HEADER_LEN, &first);
    first
}

/// Write `row` at `at` in `header.body` and publish the length past it.
fn append_header_row(dir: &Path, at: usize, row: &HeaderRecord) {
    use rbitcoin_store::header_table::HEADER_RECORD_LEN;
    let body = dir.join("header.body");
    let mut bytes = std::fs::read(&body).unwrap();
    bytes.truncate(at);
    bytes.extend_from_slice(&row.encode());
    let len = (at + HEADER_RECORD_LEN) as u64;
    bytes[8..16].copy_from_slice(&len.to_le_bytes());
    std::fs::write(&body, &bytes).unwrap();
}

fn assert_first_header_row_indexed(s: &Store, first: &HeaderRecord) {
    let found = s.get_header_by_hash(&first.hash).unwrap().map(|(fk, _)| fk);
    assert_eq!(found, Some(Fk(1)));
    assert_eq!(s.put_header(first).unwrap(), Fk(1));
    assert_eq!(s.header_count(), 1);
}

/// A `guard/sh-*` mark that does not parse is scripthash damage, not
/// Class A damage. Open marks the index dirty, drops the scripthash marks,
/// and opens; the decodable index stays for the operator to rebuild.
#[test]
fn open_marks_scripthash_dirty_on_a_corrupt_sh_mark() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    std::fs::create_dir_all(dir.join("guard")).unwrap();
    std::fs::write(dir.join("guard/sh-ovf"), b"not a guard file").unwrap();
    let s = Store::open_tiny(&dir).expect("a corrupt sh mark stopped open");
    drop(s);
    assert!(rbitcoin_store::scripthash::sh_dirty_marked(&dir));
    assert!(!dir
        .join(rbitcoin_store::scripthash::SH_REBUILD_NAME)
        .exists());
    assert!(!dir.join("guard/sh-ovf").exists());
}

/// A crash inside a scripthash write can leave bytes the index open cannot
/// decode. With `scripthash.dirty` present the index is untrusted anyway, so
/// open requests a rebuild and starts from an empty index instead of
/// failing before the rebuild could run.
#[test]
fn open_rebuilds_a_dirty_scripthash_index_it_cannot_decode() {
    use std::io::{Seek, SeekFrom, Write};
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    std::fs::write(dir.join(rbitcoin_store::scripthash::SH_DIRTY_NAME), [1u8]).unwrap();
    let body = rbitcoin_store::scripthash::ShFiles::CREATES.ovf_body(&dir);
    let mut f = std::fs::OpenOptions::new().write(true).open(&body).unwrap();
    f.seek(SeekFrom::Start(
        rbitcoin_store::file::FILE_HEADER_LEN as u64,
    ))
    .unwrap();
    f.write_all(&[0xff; 4]).unwrap();
    drop(f);
    let s = Store::open_tiny(&dir).expect("a torn dirty scripthash index stopped open");
    drop(s);
    assert!(dir
        .join(rbitcoin_store::scripthash::SH_REBUILD_NAME)
        .is_file());
}

/// A torn first sector fails the scripthash open with `BadMagic`, not
/// `Corrupt`. Under `scripthash.dirty` that is the same cut write, so open
/// rebuilds the same way.
#[test]
fn open_rebuilds_a_dirty_scripthash_index_with_torn_magic() {
    use std::io::{Seek, SeekFrom, Write};
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    std::fs::write(dir.join(rbitcoin_store::scripthash::SH_DIRTY_NAME), [1u8]).unwrap();
    let body = rbitcoin_store::scripthash::ShFiles::CREATES.ovf_body(&dir);
    let mut f = std::fs::OpenOptions::new().write(true).open(&body).unwrap();
    f.seek(SeekFrom::Start(0)).unwrap();
    f.write_all(&[0u8; 4]).unwrap();
    drop(f);
    let s = Store::open_tiny(&dir).expect("a torn-magic dirty scripthash index stopped open");
    drop(s);
    assert!(dir
        .join(rbitcoin_store::scripthash::SH_REBUILD_NAME)
        .is_file());
}

/// A corrupt sh mark beside a torn scripthash alloc header still opens. The
/// rebuild request comes before any scripthash file is decoded.
#[test]
fn open_rebuilds_scripthash_on_a_corrupt_sh_mark_and_a_torn_body() {
    use std::io::{Seek, SeekFrom, Write};
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    std::fs::create_dir_all(dir.join("guard")).unwrap();
    std::fs::write(dir.join("guard/sh-ovf"), b"not a guard file").unwrap();
    let body = rbitcoin_store::scripthash::ShFiles::CREATES.ovf_body(&dir);
    let mut f = std::fs::OpenOptions::new().write(true).open(&body).unwrap();
    f.seek(SeekFrom::Start(
        rbitcoin_store::file::FILE_HEADER_LEN as u64,
    ))
    .unwrap();
    f.write_all(&[0xff; 4]).unwrap();
    drop(f);
    let s = Store::open_tiny(&dir).expect("a torn scripthash body stopped open");
    drop(s);
    assert!(dir
        .join(rbitcoin_store::scripthash::SH_REBUILD_NAME)
        .is_file());
}

/// Meta 31 beside a 96-byte `header.body` is not a schema-24 store. Only
/// meta 24/25 names the old width, so open refuses the length and does not
/// rewrite the body.
#[test]
fn open_refuses_a_96_byte_header_body_when_meta_is_31() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.put_header(&loose_header(0x61)).unwrap();
        s.flush().unwrap();
    }
    widen_header_body_to_96(&dir);
    write_store_meta_ver(&dir, 31);
    let before = std::fs::read(dir.join("header.body")).unwrap();
    assert_refuses_header_body_size(&dir);
    assert_eq!(std::fs::read(dir.join("header.body")).unwrap(), before);
    assert_eq!(read_store_meta_ver(&dir), 31);
}

/// A corrupt length that reads as one 96-byte row must not send a modern
/// body through the schema-24 conversion, which would keep one row of two.
#[test]
fn open_does_not_convert_a_modern_header_body_by_its_length() {
    use rbitcoin_store::file::FILE_HEADER_LEN;
    use rbitcoin_store::header_table::HEADER_RECORD_LEN_V24;
    for ver in [30u16, 31] {
        let dir = tmp();
        {
            let s = Store::create_tiny(&dir).unwrap();
            s.put_header(&loose_header(0x71)).unwrap();
            s.put_header(&loose_header(0x72)).unwrap();
            s.flush().unwrap();
        }
        write_store_meta_ver(&dir, ver);
        let body = dir.join("header.body");
        let mut bytes = std::fs::read(&body).unwrap();
        let forged = FILE_HEADER_LEN as u64 + HEADER_RECORD_LEN_V24 as u64;
        bytes[8..16].copy_from_slice(&forged.to_le_bytes());
        std::fs::write(&body, &bytes).unwrap();
        assert_refuses_header_body_size(&dir);
        assert_eq!(std::fs::read(&body).unwrap(), bytes, "meta {ver}");
    }
}

fn loose_header(byte: u8) -> HeaderRecord {
    HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x1d00ffff,
        nonce: 1,
        merkle_root: [1u8; 32],
        hash: [byte; 32],
        size: 0,
        weight: 0,
    }
}

fn assert_refuses_header_body_size(dir: &Path) {
    match Store::open_tiny(dir) {
        Err(StoreError::Corrupt(m)) => assert_eq!(m, "header body size"),
        Err(other) => panic!("wrong refusal: {other}"),
        Ok(_) => panic!("open accepted a header body length that is not 88-byte rows"),
    }
}

fn widen_header_body_to_96(dir: &Path) {
    use rbitcoin_store::file::FILE_HEADER_LEN;
    use rbitcoin_store::header_table::{HEADER_RECORD_LEN, HEADER_RECORD_LEN_V24};
    let path = dir.join("header.body");
    let bytes = std::fs::read(&path).unwrap();
    let logical = u64::from_le_bytes(bytes[8..16].try_into().unwrap()) as usize;
    assert!(logical <= bytes.len() && logical >= FILE_HEADER_LEN);
    let body = &bytes[FILE_HEADER_LEN..logical];
    assert_eq!(body.len() % HEADER_RECORD_LEN, 0);
    let n = body.len() / HEADER_RECORD_LEN;
    let mut out = bytes[..FILE_HEADER_LEN].to_vec();
    for i in 0..n {
        let start = i * HEADER_RECORD_LEN;
        out.extend_from_slice(&body[start..start + HEADER_RECORD_LEN]);
        out.extend_from_slice(&[0u8; HEADER_RECORD_LEN_V24 - HEADER_RECORD_LEN]);
    }
    let new_logical = (FILE_HEADER_LEN + n * HEADER_RECORD_LEN_V24) as u64;
    out[8..16].copy_from_slice(&new_logical.to_le_bytes());
    std::fs::write(&path, &out).unwrap();
}

#[test]
fn open_schema24_occupied_creates_zero_txstat() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        let item = coinbase_item([0x25u8; 32], vec![OutputRecord::unspent(50, vec![0x51])]);
        s.put_tx_full_batch_indexed(&[item], true).unwrap();
        // A durable record names these creates, or open cuts them.
        s.txs.sync_class_a_named(s.txs.count()).unwrap();
        s.flush().unwrap();
    }
    std::fs::remove_file(dir.join("txstat.body")).unwrap();
    write_store_meta_ver(&dir, 24);
    let s = Store::open_tiny(&dir).unwrap();
    assert_eq!(s.txs.txstat.count(), 1);
    assert_eq!(s.txs.txstat.get_cell(Fk(1)).unwrap(), [0u8; 8]);
    drop(s);
    assert_eq!(read_store_meta_ver(&dir), SCHEMA_VERSION);
    assert!(dir.join("txstat.body").is_file());
}

fn poke_logical_len(path: &Path, logical: u64) {
    let mut f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    use std::io::{Seek, SeekFrom, Write};
    f.seek(SeekFrom::Start(8)).unwrap();
    f.write_all(&logical.to_le_bytes()).unwrap();
}

/// Schema 27 is master without the spend log. Opening it here rewrites meta
/// to the current schema so that build refuses the directory instead of writing under the log.
#[test]
fn schema_27_rewrites_meta_so_an_older_build_refuses() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    write_store_meta_ver(&dir, 27);
    let s = Store::open_tiny(&dir).unwrap();
    drop(s);
    assert_eq!(read_store_meta_ver(&dir), SCHEMA_VERSION);
}

/// Every `RBT1` stamp under `dir`, as (file, offset, version).
fn store_stamps(dir: &Path) -> Vec<(std::path::PathBuf, usize, u16)> {
    let mut out = Vec::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        for ent in std::fs::read_dir(&d).unwrap() {
            let p = ent.unwrap().path();
            if p.is_dir() {
                todo.push(p);
                continue;
            }
            let raw = std::fs::read(&p).unwrap();
            for at in 0..raw.len().saturating_sub(5) {
                if raw[at..at + 4] == STORE_MAGIC {
                    out.push((
                        p.clone(),
                        at,
                        u16::from_le_bytes([raw[at + 4], raw[at + 5]]),
                    ));
                }
            }
        }
    }
    out
}

/// Rewrite every stamp under `dir` to `ver`, as a store that binary wrote.
fn restamp_store(dir: &Path, ver: u16) {
    let mut by_file: std::collections::HashMap<std::path::PathBuf, Vec<usize>> =
        std::collections::HashMap::new();
    for (p, at, _) in store_stamps(dir) {
        by_file.entry(p).or_default().push(at);
    }
    for (p, ats) in by_file {
        let mut raw = std::fs::read(&p).unwrap();
        for at in ats {
            raw[at + 4..at + 6].copy_from_slice(&ver.to_le_bytes());
        }
        std::fs::write(&p, raw).unwrap();
    }
}

/// A plain open of a schema-30 store rewrites `meta` to 31, so a 0.9 binary
/// refuses a datadir this binary has opened, even one it wrote no mark into.
#[test]
fn plain_open_of_meta_30_rewrites_meta_to_31() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    restamp_store(&dir, 30);
    assert_eq!(read_store_meta_ver(&dir), 30);
    drop(Store::open_tiny(&dir).unwrap());
    assert_eq!(read_store_meta_ver(&dir), SCHEMA_VERSION);
    assert_eq!(SCHEMA_VERSION, 31);
}

/// Open moves a schema-30 `meta` to 31 before anything else it writes, so
/// no page-guard mark is ever on disk beside a `meta` a 30 binary opens. An
/// open that fails after that point leaves 31.
#[test]
fn open_of_meta_30_writes_31_before_a_later_failure() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    write_store_meta_ver(&dir, 30);
    let delta = dir.join("spent.delta");
    std::fs::remove_dir_all(&delta).unwrap();
    std::fs::write(&delta, b"x").unwrap();
    assert!(Store::open_tiny(&dir).is_err());
    assert_eq!(read_store_meta_ver(&dir), SCHEMA_VERSION);
}

/// A 26 datadir whose witness locator is already the finished cut must open,
/// keep the creates, and rewrite meta to the current schema. A 26 binary
/// wipes that layout.
#[test]
fn pruned_schema_26_rewrites_meta_before_the_creates_are_read() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        let item = coinbase_item([0x27u8; 32], vec![OutputRecord::unspent(50, vec![0x51])]);
        s.put_tx_full_batch_indexed(&[item], true).unwrap();
        // A durable record names these creates, or open cuts them.
        s.txs.sync_class_a_named(s.txs.count()).unwrap();
        s.flush().unwrap();
    }
    write_store_meta_ver(&dir, 26);
    let header = rbitcoin_store::file::FILE_HEADER_LEN as u64;
    for name in [
        "seqsigwit.loc",
        "seqsigwit.off",
        "seqsigwit.loc.ovf",
        "seqsigwit.body",
    ] {
        poke_logical_len(&dir.join(name), header);
    }
    std::fs::write(dir.join("seqsigwit.prune"), u32::MAX.to_le_bytes()).unwrap();
    rbitcoin_store::file::arm_fsync_dir_trace();
    let s = Store::open_tiny(&dir).unwrap();
    assert_eq!(s.txs.count(), 1, "schema 26 prune open must keep creates");
    drop(s);
    assert_eq!(read_store_meta_ver(&dir), SCHEMA_VERSION);
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    assert!(
        synced.iter().any(|p| p == dir.path()),
        "the meta rewrite must be durable before the witness cut; synced {synced:?}"
    );
}

#[test]
fn check_meta_refuses_schema_past_this_binary() {
    let dir = tmp();
    std::fs::create_dir_all(&dir).unwrap();
    let mut bytes = STORE_MAGIC.to_vec();
    bytes.extend_from_slice(&(SCHEMA_VERSION + 1).to_le_bytes());
    std::fs::write(dir.join("meta"), bytes).unwrap();
    assert!(matches!(
        check_meta(&dir),
        Err(StoreError::BadSchema(v)) if v == SCHEMA_VERSION + 1
    ));
}

fn write_store_meta_ver(dir: &Path, ver: u16) {
    let mut bytes = STORE_MAGIC.to_vec();
    bytes.extend_from_slice(&ver.to_le_bytes());
    std::fs::write(dir.join("meta"), bytes).unwrap();
}

fn read_store_meta_ver(dir: &Path) -> u16 {
    let bytes = std::fs::read(dir.join("meta")).unwrap();
    u16::from_le_bytes([bytes[4], bytes[5]])
}

#[test]
fn open_schema_before_22_refuses_wipe_and_ibd() {
    for ver in [21u16, 13u16] {
        let dir = tmp();
        {
            let s = Store::create_tiny(&dir).unwrap();
            s.flush().unwrap();
        }
        write_store_meta_ver(&dir, ver);
        match Store::open_tiny(&dir) {
            Err(StoreError::Corrupt(m)) => {
                assert_eq!(m, PRE22_WIPE, "meta {ver}");
                eprintln!("meta {ver} StoreError::Corrupt: {m}");
            }
            Ok(_) => panic!("meta {ver} opened"),
            Err(other) => panic!("meta {ver}: {other}"),
        }
        assert_eq!(
            read_store_meta_ver(&dir),
            ver,
            "meta {ver} must not rewrite"
        );
    }
}

fn ovf_data_len(dir: &Path) -> u64 {
    let bytes = std::fs::read(dir.join("create.loc.ovf")).unwrap();
    let logical = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
    logical - rbitcoin_store::file::FILE_HEADER_LEN as u64
}

fn write_legacy_create_ovf_v22(dir: &Path, rows: &[(u64, u16, u16)]) {
    use rbitcoin_primitives::TableKind;
    use rbitcoin_store::file::FILE_HEADER_LEN;
    let mut payload = Vec::new();
    for &(fk, st, n) in rows {
        payload.extend_from_slice(&fk.to_le_bytes());
        payload.extend_from_slice(&st.to_le_bytes());
        payload.extend_from_slice(&n.to_le_bytes());
    }
    let logical = FILE_HEADER_LEN as u64 + payload.len() as u64;
    let mut blob = vec![0u8; FILE_HEADER_LEN];
    blob[0..4].copy_from_slice(&STORE_MAGIC);
    blob[4..6].copy_from_slice(&22u16.to_le_bytes());
    blob[6..8].copy_from_slice(&TableKind::DeltaLoc.as_u16().to_le_bytes());
    blob[8..16].copy_from_slice(&logical.to_le_bytes());
    blob.extend_from_slice(&payload);
    std::fs::write(dir.join("create.loc.ovf"), blob).unwrap();
}

fn snapshot_create_ovf_as_v22_12b(dir: &Path) {
    use rbitcoin_store::file::FILE_HEADER_LEN;
    let bytes = std::fs::read(dir.join("create.loc.ovf")).unwrap();
    let logical = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
    let data = &bytes[FILE_HEADER_LEN..logical as usize];
    let mut rows = Vec::new();
    if data.len().is_multiple_of(16)
        && (!data.len().is_multiple_of(12) || { data.len() >= 16 && data[10..12] == [0, 0] })
    {
        for chunk in data.as_chunks::<16>().0 {
            let fk = u64::from_le_bytes(chunk[0..8].try_into().unwrap());
            let st = u32::from_le_bytes(chunk[8..12].try_into().unwrap());
            let n = u32::from_le_bytes(chunk[12..16].try_into().unwrap());
            rows.push((fk, st as u16, n as u16));
        }
    } else {
        for chunk in data.as_chunks::<12>().0 {
            let fk = u64::from_le_bytes(chunk[0..8].try_into().unwrap());
            let st = u16::from_le_bytes(chunk[8..10].try_into().unwrap());
            let n = u16::from_le_bytes(chunk[10..12].try_into().unwrap());
            rows.push((fk, st, n));
        }
    }
    write_legacy_create_ovf_v22(dir, &rows);
}

#[test]
fn put_full_fat_txout_past_u16_strides() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    let script = vec![0u8; 524_288];
    let item = coinbase_item([0x89u8; 32], vec![OutputRecord::unspent(0, script.clone())]);
    let fk = s.put_tx_full_batch_indexed(&[item], true).unwrap()[0];
    // A durable record names these creates, or open cuts them.
    s.txs.sync_class_a_named(s.txs.count()).unwrap();
    let (tx, _ins, outs) = s.get_tx_full(fk).unwrap();
    assert_eq!(tx.output_count, 1);
    assert_eq!(outs[0].script.len(), 524_288);
    drop(s);
    let s = Store::open_tiny(&dir).unwrap();
    let (_tx, _ins, outs) = s.get_tx_full(fk).unwrap();
    assert_eq!(outs[0].script.len(), 524_288);
}

#[test]
fn open_schema22_occupied_rewrites_create_ovf_12_to_16() {
    let dir = tmp();
    let n_out = 256u32;
    {
        let s = Store::create_tiny(&dir).unwrap();
        let outs = vec![OutputRecord::unspent(1, vec![0x51]); n_out as usize];
        let item = coinbase_item([0x22u8; 32], outs);
        s.put_tx_full_batch_indexed(&[item], true).unwrap();
        // A durable record names these creates, or open cuts them.
        s.txs.sync_class_a_named(s.txs.count()).unwrap();
        s.flush().unwrap();
    }
    snapshot_create_ovf_as_v22_12b(&dir);
    write_store_meta_ver(&dir, 22);
    assert_eq!(ovf_data_len(&dir), 12);
    let s = Store::open_tiny(&dir).unwrap();
    let (tx, _ins, outs) = s.get_tx_full(Fk(1)).unwrap();
    assert_eq!(tx.output_count, n_out);
    assert_eq!(outs.len(), n_out as usize);
    drop(s);
    assert_eq!(read_store_meta_ver(&dir), SCHEMA_VERSION);
    assert_eq!(ovf_data_len(&dir), 16);
}

#[test]
fn put_full_and_seqsigwit_prevouts_at() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    let item = (
        TxRecord {
            txid: [8u8; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![InputRecord::coinbase(u32::MAX, vec![0x01], vec![])],
        vec![OutputRecord::unspent(1, vec![0x51])],
    );
    let fk = s.put_tx_full_batch_indexed(&[item], true).unwrap()[0];
    let (m, prevs) = s.get_tx_meta_and_prevouts(fk).unwrap();
    assert_eq!(m.input_count, 1);
    assert_eq!(prevs.len(), 1);
    assert!(s.tx_seqsigwit_range(fk).unwrap().1 > 0);
}

#[test]
fn open_unlinks_scripthash_run_leftovers_and_keeps_seal() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    let runs = dir.join("scripthash.runs");
    std::fs::create_dir_all(&runs).unwrap();
    std::fs::write(runs.join("000001.run"), b"not a catalog").unwrap();
    std::fs::write(runs.join("SEAL"), b"seal").unwrap();
    Store::open_tiny(&dir).unwrap();
    assert!(
        !runs.join("000001.run").exists(),
        "leftover run must be unlinked"
    );
    assert_eq!(std::fs::read(runs.join("SEAL")).unwrap(), b"seal");
    let dir2 = tmp();
    {
        let s = Store::create_tiny(&dir2).unwrap();
        s.flush().unwrap();
    }
    assert!(!dir2.join("scripthash.runs").exists());
    Store::open_tiny(&dir2).unwrap();
}

#[test]
fn open_fails_when_scripthash_runs_cannot_be_read() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    let runs = dir.join("scripthash.runs");
    std::fs::write(&runs, b"not a directory").unwrap();
    let msg = match Store::open_tiny(&dir) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("open must fail when leftovers cannot be read"),
    };
    assert!(
        msg.contains("scripthash.runs"),
        "open must fail when leftovers cannot be read: {msg}"
    );
}

#[test]
fn class_a_v17_roundtrip_templates() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    let p2pkh = {
        let mut sc = vec![0x76, 0xa9, 0x14];
        sc.extend_from_slice(&[0x11u8; 20]);
        sc.extend_from_slice(&[0x88, 0xac]);
        sc
    };
    let p2tr = {
        let mut sc = vec![0x51, 0x20];
        sc.extend_from_slice(&[0x55u8; 32]);
        sc
    };
    let p2wsh = {
        let mut sc = vec![0x00, 0x20];
        sc.extend_from_slice(&[0x44u8; 32]);
        sc
    };
    let opreturn = {
        let data = [0xdeu8, 0xad, 0xbe, 0xef];
        let mut sc = vec![0x6a, data.len() as u8];
        sc.extend_from_slice(&data);
        sc
    };
    let p2a = vec![0x51, 0x02, 0x4e, 0x73];
    let high_ver = i32::from_le_bytes([0x00, 0x00, 0x00, 0x80]);

    let v1 = (
        TxRecord {
            txid: [1u8; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![InputRecord::coinbase(u32::MAX, vec![0x01], vec![])],
        vec![OutputRecord::unspent(1, p2pkh.clone())],
    );
    let v2 = (
        TxRecord {
            txid: [2u8; 32],
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: 2,
        },
        vec![InputRecord::coinbase(u32::MAX, vec![0x01], vec![])],
        vec![
            OutputRecord::unspent(2, p2tr.clone()),
            OutputRecord::unspent(3, p2wsh.clone()),
        ],
    );
    let v3 = (
        TxRecord {
            txid: [3u8; 32],
            version: 3,
            locktime: 0,
            input_count: 1,
            output_count: 2,
        },
        vec![InputRecord::coinbase(u32::MAX, vec![0x01], vec![])],
        vec![
            OutputRecord::unspent(0, opreturn.clone()),
            OutputRecord::unspent(4, p2a.clone()),
        ],
    );
    let hi = (
        TxRecord {
            txid: [4u8; 32],
            version: high_ver,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![InputRecord::coinbase(u32::MAX, vec![0x01], vec![])],
        vec![OutputRecord::unspent(5, vec![0x51])],
    );
    let fks = s
        .put_tx_full_batch_indexed(&[v1, v2, v3, hi], true)
        .unwrap();
    // A durable record names these creates, or open cuts them.
    s.txs.sync_class_a_named(s.txs.count()).unwrap();
    assert_eq!(fks.len(), 4);

    let (off, len) = s.txs.body_range(fks[0]).unwrap();
    let raw = s.txs.with_body_span(off, len, |b| Ok(b.to_vec())).unwrap();
    assert_eq!(raw[0] & 0x80, 0x80, "LAYOUT17 on first create");
    let (rec1, outs1) = s.get_tx_meta_and_outputs(fks[0]).unwrap();
    assert_eq!(rec1.version, 1);
    assert_eq!(outs1[0].script, p2pkh);

    let (rec2, outs2) = s.get_tx_meta_and_outputs(fks[1]).unwrap();
    assert_eq!(rec2.version, 2);
    assert_eq!(outs2[0].script, p2tr);
    assert_eq!(outs2[1].script, p2wsh);
    let (off2, len2) = s.txs.body_range(fks[1]).unwrap();
    let raw2 = s
        .txs
        .with_body_span(off2, len2, |b| Ok(b.to_vec()))
        .unwrap();
    let (_, meta_n) = TxRecord::decode_body_meta(&raw2).unwrap();
    assert_eq!(
        raw2[meta_n] & 0x0f,
        rbitcoin_store::compact::SCRIPT_KIND_V17_P2TR
    );

    let (rec3, outs3) = s.get_tx_meta_and_outputs(fks[2]).unwrap();
    assert_eq!(rec3.version, 3);
    assert_eq!(outs3[0].script, opreturn);
    assert_eq!(outs3[1].script, p2a);

    let (rec4, outs4) = s.get_tx_meta_and_outputs(fks[3]).unwrap();
    assert_eq!(rec4.version, high_ver);
    assert_eq!(outs4[0].script, vec![0x51]);

    let (soff, slen) = s.tx_spent_range(fks[1]).unwrap();
    assert_eq!(slen, 2 * OutputRecord::SPENT_SLOT_LEN as u64);
    assert_eq!(
        s.txs.get_output_spender_meta_at(soff, slen, 0).unwrap().1,
        Fk::NULL
    );

    s.flush().unwrap();
    drop(s);
    let s2 = Store::open_tiny(&dir).unwrap();
    let (_, outs) = s2.get_tx_meta_and_outputs(fks[1]).unwrap();
    assert_eq!(outs[0].script, p2tr);
}

/// Mid-barrier kill: pre-tip flush only must not advance durable tip.
///
/// Simulates kill after strong/height durable but before confirmed flush.
/// Reopen: tip stays old; strong above tip is repaired; no permanent unstrong tip.
#[test]
fn class_c_barrier_pre_tip_only_does_not_advance_tip() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        // Genesis tip: height 0 → header fk 1, one strong tx.
        s.confirmed
            .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), Fk(1))
            .unwrap();
        s.header_txs
            .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1), 1)
            .unwrap();
        s.strong_tx
            .set_strong(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1))
            .unwrap();
        s.rebuild_height_fence().unwrap();
        s.flush_class_c_tip().unwrap();
        assert_eq!(s.confirmed.tip_height(), Some(Height(0)));

        // In-RAM tip extension (height 1) + strong for new txs — no full barrier.
        s.strong_tx
            .set_strong_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(2), 3, Fk(2))
            .unwrap();
        s.header_txs
            .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(2), Fk(2), 3)
            .unwrap();
        s.confirmed
            .set(&rbitcoin_store::ClassCWrite::for_test(), Height(1), Fk(2))
            .unwrap();
        // Mid-barrier: strong/height durable, confirmed still unflushed.
        s.flush_class_c_pre_tip().unwrap();
        assert_eq!(s.confirmed.tip_height(), Some(Height(1)));
        // Drop without flushing confirmed (kill mid-barrier).
    }
    let s = Store::open_tiny(&dir).unwrap();
    // Durable tip must remain 0 — confirmed was not in pre_tip flush.
    assert_eq!(
        s.confirmed.tip_height(),
        Some(Height(0)),
        "mid-barrier kill must not leave tip ahead of last full barrier"
    );
    assert!(s.strong_tx.is_strong(Fk(1)).unwrap());
    // New strong may be durable above tip; repair clears them.
    let cleared = s.repair_class_c_above_tip().unwrap();
    assert!(
        cleared >= 1,
        "strong/height above tip should be repairable (got cleared={cleared})"
    );
    assert!(!s.is_confirmed_strong(Fk(2)).unwrap());
    assert!(!s.is_confirmed_strong(Fk(3)).unwrap());
    assert!(s.is_confirmed_strong(Fk(1)).unwrap());
}

/// Full barrier: tip + strong both durable; reopen matches.
#[test]
fn class_c_barrier_full_flush_reopen_tip_with_strong() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.confirmed
            .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), Fk(1))
            .unwrap();
        s.header_txs
            .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1), 1)
            .unwrap();
        s.strong_tx
            .set_strong(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1))
            .unwrap();
        s.rebuild_height_fence().unwrap();
        s.flush_class_c_tip().unwrap();

        s.strong_tx
            .set_strong_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(2), 2, Fk(2))
            .unwrap();
        s.confirmed
            .set(&rbitcoin_store::ClassCWrite::for_test(), Height(1), Fk(2))
            .unwrap();
        s.header_txs
            .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(2), Fk(2), 2)
            .unwrap();
        s.rebuild_height_fence().unwrap();
        s.flush_class_c_tip().unwrap();
    }
    let s = Store::open_tiny(&dir).unwrap();
    assert_eq!(s.confirmed.tip_height(), Some(Height(1)));
    assert_eq!(s.confirmed.get(Height(1)).unwrap(), Some(Fk(2)));
    assert!(s.is_confirmed_strong(Fk(1)).unwrap());
    assert!(s.is_confirmed_strong(Fk(2)).unwrap());
    assert!(s.is_confirmed_strong(Fk(3)).unwrap());
    assert_eq!(s.repair_class_c_above_tip().unwrap(), 0);
}

/// RPC TipOnly misses write-behind until drain. Confirm leftover is load-owned.
#[test]
fn get_fk_by_txid_tip_hits_pending_before_head_drain() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    s.confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), Fk(1))
        .unwrap();
    s.header_txs
        .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1), 1)
        .unwrap();
    s.strong_tx
        .set_strong(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1))
        .unwrap();
    let item = coinbase_item([0x51; 32], vec![OutputRecord::unspent(1, vec![0x51])]);
    let fks = s
        .put_tx_full_batch_indexed(&[item], /*index=*/ false)
        .unwrap();
    s.txs.head_note_pending(&[([0x51; 32], fks[0])]);
    s.rebuild_height_fence().unwrap();
    assert_eq!(
        s.get_fk_by_txid_tip(&[0x51; 32]).unwrap(),
        None,
        "pre-drain TipOnly is durable head only"
    );
    assert_eq!(s.txs.head_drain_pending().unwrap(), 1);
    assert_eq!(s.get_fk_by_txid_tip(&[0x51; 32]).unwrap(), Some(fks[0]));
}

/// `confirmed.set` publishes tip HWM; fence stays at the last extend.
/// In-flight prune must use [`Store::fence_tip_height`], not tip HWM
/// (mainnet 945952: leftover TipOnly wiped open-head parents).
#[test]
fn fence_tip_height_lags_unextended_confirmed() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    s.confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), Fk(1))
        .unwrap();
    s.header_txs
        .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1), 1)
        .unwrap();
    s.rebuild_height_fence().unwrap();
    assert_eq!(s.tip_height(), Some(Height(0)));
    assert_eq!(s.fence_tip_height(), Some(0));

    s.confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(1), Fk(2))
        .unwrap();
    s.header_txs
        .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(2), Fk(2), 2)
        .unwrap();
    assert_eq!(
        s.tip_height(),
        Some(Height(1)),
        "set_many/set publishes tip"
    );
    assert_eq!(
        s.fence_tip_height(),
        Some(0),
        "fence stays at last extend until height_fence_extend"
    );
    assert_eq!(s.tx_height_get(Fk(2)).unwrap(), None);

    s.height_fence_extend(Height(1), Fk(2)).unwrap();
    assert_eq!(s.fence_tip_height(), Some(1));
    assert_eq!(s.tx_height_get(Fk(2)).unwrap(), Some(1));
}

/// Confirmed tip + missing `header_txs` range: extend must not return `Ok`
/// and leave `height_of` None (live TipOnly hole; restart rebuild heals).
#[test]
fn height_fence_extend_missing_header_txs_is_not_ok_hole() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    s.confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), Fk(1))
        .unwrap();
    s.header_txs
        .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1), 1)
        .unwrap();
    s.rebuild_height_fence().unwrap();

    s.confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(1), Fk(2))
        .unwrap();
    let err = s
        .height_fence_extend(Height(1), Fk(2))
        .expect_err("missing header_txs must not silently skip");
    let msg = err.to_string();
    assert!(
        msg.contains("header_txs"),
        "shipped error must name the missing range: {msg}"
    );
    assert_eq!(
        s.tx_height_get(Fk(2)).unwrap(),
        None,
        "must not invent a connected height"
    );
    assert_eq!(s.fence_tip_height(), Some(0));
}

/// Unknown prev_txid: no probe cands → leftover miss is `head`, not body/idx.
#[test]
fn tiponly_unknown_txid_miss_on_head() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    let miss = [0x11u8; 32];
    let hits = s.get_fk_by_txid_batch(&[miss]).unwrap();
    assert!(hits[0].1.is_none());
    let (on, cands) = rbitcoin_store::head_resolve_stats::take_leftover_miss().expect("classified");
    assert_eq!(on, LeftoverMissOn::Head);
    assert_eq!(cands, 0);
}

/// Head + txid.body exist, no fence run → TipOnly leftover miss is `fence`.
#[test]
fn tiponly_unconnected_identity_miss_on_fence() {
    use rbitcoin_store::tx_table::OutputRecord;
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    let txid = [0x22u8; 32];
    let rec = TxRecord {
        txid,
        version: 1,
        locktime: 0,
        input_count: 0,
        output_count: 1,
    };
    let _fk = s
        .put_tx_full_batch_indexed(
            &[(rec, vec![], vec![OutputRecord::unspent(1, vec![0x51])])],
            true,
        )
        .unwrap()[0];
    let hits = s.get_fk_by_txid_batch(&[txid]).unwrap();
    assert!(
        hits[0].1.is_none(),
        "TipOnly must drop unconnected identity"
    );
    let (on, cands) = rbitcoin_store::head_resolve_stats::take_leftover_miss().expect("classified");
    assert_eq!(on, LeftoverMissOn::Fence);
    assert!(
        cands >= 1,
        "open-head probe must have produced the create fk"
    );
}

/// Same-page foreigner: leftover TipOnly miss is `body`, and the shipped
/// miss path records a hop dump (A's fk, no body match, empty stop).
#[test]
fn tiponly_same_page_foreigner_records_probe_diag() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    let a = [0xAAu8; 32];
    let rec = TxRecord {
        txid: a,
        version: 1,
        locktime: 0,
        input_count: 0,
        output_count: 1,
    };
    let a_fk = s
        .put_tx_full_batch_indexed(
            &[(rec, vec![], vec![OutputRecord::unspent(1, vec![0x51])])],
            true,
        )
        .unwrap()[0];
    let bits = s.txs.head.bits();
    let mix_a = s.txs.secret.mix_txid(&a);
    let page_a = rbitcoin_store::address_head::page_base_for_txid(&mix_a, bits);
    let h1_a = rbitcoin_store::address_head::h1_in_page(&mix_a, bits);
    let mut b = [0xBBu8; 32];
    let mut found = false;
    // Tiny heads take page and h1 from 16 mixed bits (1 in 65536).
    // Half a million draws misses often enough to fail CI; the cap is
    // many times the mean, and the loop stops at the first hit.
    for i in 0u64..8_000_000 {
        b[24..32].copy_from_slice(&i.to_le_bytes());
        let mix_b = s.txs.secret.mix_txid(&b);
        if rbitcoin_store::address_head::page_base_for_txid(&mix_b, bits) == page_a
            && rbitcoin_store::address_head::h1_in_page(&mix_b, bits) == h1_a
        {
            found = true;
            break;
        }
    }
    assert!(found, "need a same-slot miss key (page+h1)");
    rbitcoin_log::capture_logs(true);
    let hits = s.get_fk_by_txid_batch(&[b]).unwrap();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(hits[0].1.is_none(), "B is not in the head");
    assert!(
        !logs.iter().any(|(_, l)| l.contains("leftover probe diag")),
        "resolve must not dump this key; leftover caller does: {logs:?}"
    );
    // A sits on B's chain but carries another fingerprint, so the probe
    // drops it before identity: the miss is on the head, with no cands.
    let (on, n_cands) =
        rbitcoin_store::head_resolve_stats::take_leftover_miss().expect("classified");
    assert_eq!(on, LeftoverMissOn::Head);
    assert_eq!(n_cands, 0, "fingerprint must skip A, n_cands={n_cands}");
    rbitcoin_log::capture_logs(true);
    s.diagnose_leftover_probe(&b);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let b_hex = rbitcoin_primitives::hex_encode(b);
    assert!(
        logs.iter()
            .any(|(level, l)| *level == rbitcoin_log::Level::Warn
                && l.contains("leftover probe diag")
                && l.contains(&b_hex)),
        "leftover caller must WARN the dump for B: {logs:?}"
    );
    let diag = rbitcoin_store::head_resolve_stats::take_leftover_probe_diag()
        .expect("leftover miss path must record a probe dump");
    assert_eq!(diag.txid, b);
    assert_eq!(diag.page_base, page_a);
    assert!(diag.hit_empty, "hop must stop at empty");
    assert!(
        diag.cands
            .iter()
            .any(|c| c.abs_fk == a_fk.0 && !c.body_match),
        "dump must list A's fk with body≠B, cands={:?}",
        diag.cands
            .iter()
            .map(|c| (c.abs_fk, c.body_match))
            .collect::<Vec<_>>()
    );
}

/// Open `tx.head` page is `page_base_for_txid(mix_txid(txid))`, not raw txid.
#[test]
fn open_head_page_uses_mix_txid_not_raw() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    let bits = s.txs.head.bits();
    let mut txid = [0x11u8; 32];
    let mut found = false;
    for i in 0u64..100_000 {
        txid[24..32].copy_from_slice(&i.to_le_bytes());
        let mixed = s.txs.secret.mix_txid(&txid);
        let raw_page = rbitcoin_store::address_head::page_base_for_txid(&txid, bits);
        let mix_page = rbitcoin_store::address_head::page_base_for_txid(&mixed, bits);
        if raw_page != mix_page {
            s.diagnose_leftover_probe(&txid);
            let diag =
                rbitcoin_store::head_resolve_stats::take_leftover_probe_diag().expect("probe dump");
            assert_eq!(diag.page_base, mix_page);
            assert_ne!(diag.page_base, raw_page);
            found = true;
            break;
        }
    }
    assert!(found, "need a txid whose mix moves the open-head page");
}

/// Lookup / BQ-ahead also use TipOnly `get_fk_by_txid_batch`. A miss there
/// is routine (parent not published yet): it logs no leftover probe dump,
/// which only the leftover miss path WARNs.
#[test]
fn tiponly_resolve_miss_does_not_dump_probe_diag() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    let miss = [0xCCu8; 32];
    rbitcoin_log::capture_logs(true);
    let hits = s.get_fk_by_txid_batch(&[miss]).unwrap();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(hits[0].1.is_none(), "unknown txid must miss");
    assert!(
        !logs.iter().any(|(_, l)| l.contains("leftover probe diag")),
        "resolve TipOnly miss must not log a hop dump: {logs:?}"
    );
}

/// Kill after the tip shrink, before unstrong, is repairable.
#[test]
fn class_c_disconnect_tip_first_mid_barrier_is_repairable() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        // Tip 0 + tip 1 fully durable.
        s.confirmed
            .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), Fk(1))
            .unwrap();
        s.header_txs
            .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1), 1)
            .unwrap();
        s.strong_tx
            .set_strong(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1))
            .unwrap();
        s.confirmed
            .set(&rbitcoin_store::ClassCWrite::for_test(), Height(1), Fk(2))
            .unwrap();
        s.header_txs
            .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(2), Fk(2), 2)
            .unwrap();
        s.strong_tx
            .set_strong_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(2), 2, Fk(2))
            .unwrap();
        s.rebuild_height_fence().unwrap();
        s.flush_class_c_tip().unwrap();
        assert_eq!(s.confirmed.tip_height(), Some(Height(1)));

        // Disconnect tip-first: shrink tip + flush confirmed only (kill before unstrong).
        s.confirmed
            .disconnect_tip(&rbitcoin_store::ClassCWrite::for_test(), Height(1))
            .unwrap();
        s.flush_confirmed_only().unwrap();
        // Do not unstrong — simulate kill mid-disconnect.
    }
    let s = Store::open_tiny(&dir).unwrap();
    assert_eq!(
        s.confirmed.tip_height(),
        Some(Height(0)),
        "tip shrink must be durable after flush_confirmed_only"
    );
    // Strong may still mark height-1 txs; they are not on the new fence.
    assert!(s.strong_tx.is_strong(Fk(2)).unwrap());
    let cleared = s.repair_class_c_above_tip().unwrap();
    assert!(
        cleared >= 1,
        "strong/height above new tip must be repairable (cleared={cleared})"
    );
    assert!(s.is_confirmed_strong(Fk(1)).unwrap());
    assert!(!s.is_confirmed_strong(Fk(2)).unwrap());
}

/// Full disconnect barrier sequence (tip shrink → unstrong/height → flush).
#[test]
fn class_c_disconnect_full_sequence_reopen_clean() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.confirmed
            .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), Fk(1))
            .unwrap();
        s.header_txs
            .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1), 1)
            .unwrap();
        s.strong_tx
            .set_strong(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1))
            .unwrap();
        s.confirmed
            .set(&rbitcoin_store::ClassCWrite::for_test(), Height(1), Fk(2))
            .unwrap();
        s.header_txs
            .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(2), Fk(2), 2)
            .unwrap();
        s.strong_tx
            .set_strong_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(2), 2, Fk(2))
            .unwrap();
        s.rebuild_height_fence().unwrap();
        s.flush_class_c_tip().unwrap();

        // Production disconnect order (store half).
        s.confirmed
            .disconnect_tip(&rbitcoin_store::ClassCWrite::for_test(), Height(1))
            .unwrap();
        s.flush_confirmed_only().unwrap();
        s.strong_tx
            .set_unstrong_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(2), 2)
            .unwrap();
        s.height_fence_pop_tip(Height(1));
        s.flush_class_c_after_disconnect_tip().unwrap();
    }
    let s = Store::open_tiny(&dir).unwrap();
    assert_eq!(s.confirmed.tip_height(), Some(Height(0)));
    assert!(s.is_confirmed_strong(Fk(1)).unwrap());
    assert!(!s.strong_tx.is_strong(Fk(2)).unwrap());
    assert_eq!(s.tx_height_get(Fk(2)).unwrap(), None);
    assert_eq!(s.repair_class_c_above_tip().unwrap(), 0);
}

#[test]
fn orphan_class_c_at_tip_height_not_confirmed_strong_and_repairable() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    // Real tip body: txs 1..=2 under header 1.
    s.confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), Fk(1))
        .unwrap();
    s.header_txs
        .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1), 2)
        .unwrap();
    s.strong_tx
        .set_strong_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), 2, Fk(1))
        .unwrap();
    s.rebuild_height_fence().unwrap();
    // Orphan second copy: txs 3..=4 strong, not in header_txs.
    s.strong_tx
        .set_strong_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(3), 2, Fk(99))
        .unwrap();
    s.flush_class_c_tip().unwrap();

    assert!(s.is_confirmed_strong(Fk(1)).unwrap());
    assert!(s.is_confirmed_strong(Fk(2)).unwrap());
    assert!(
        !s.is_confirmed_strong(Fk(3)).unwrap(),
        "orphan at tip height must not be confirmed-strong"
    );
    assert!(!s.is_confirmed_strong(Fk(4)).unwrap());

    let n = s.repair_class_c_above_tip().unwrap();
    assert!(n >= 2, "cleared={n}");
    assert!(!s.strong_tx.is_strong(Fk(3)).unwrap());
    assert_eq!(s.tx_height_get(Fk(3)).unwrap(), None);
    assert!(s.is_confirmed_strong(Fk(1)).unwrap());
    assert_eq!(s.repair_class_c_above_tip().unwrap(), 0);
}

/// No tip → repair is a no-op; gapped orphans clear as separate runs.
#[test]
fn repair_class_c_above_tip_empty_tip_and_gapped_orphans() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        rbitcoin_log::capture_logs(true);
        assert_eq!(s.repair_class_c_above_tip().unwrap(), 0);
        let logs = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        let text = logs
            .iter()
            .map(|(_, line)| line.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            text.contains("rbitcoin: class_c repair cleared=0 ranges="),
            "{text}"
        );
        // Tip body 1..=2; orphans 5 and 10 (non-adjacent → two clear runs).
        s.confirmed
            .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), Fk(1))
            .unwrap();
        s.header_txs
            .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1), 2)
            .unwrap();
        s.strong_tx
            .set_strong_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), 2, Fk(1))
            .unwrap();
        s.rebuild_height_fence().unwrap();
        s.strong_tx
            .set_strong(&rbitcoin_store::ClassCWrite::for_test(), Fk(5), Fk(99))
            .unwrap();
        s.strong_tx
            .set_strong(&rbitcoin_store::ClassCWrite::for_test(), Fk(10), Fk(99))
            .unwrap();
        s.flush_class_c_tip().unwrap();
        let n = s.repair_class_c_above_tip().unwrap();
        assert_eq!(n, 2, "cleared gapped orphans");
        assert!(!s.strong_tx.is_strong(Fk(5)).unwrap());
        assert!(!s.strong_tx.is_strong(Fk(10)).unwrap());
        assert!(s.is_confirmed_strong(Fk(1)).unwrap());
        // Strong not on the fence (same repair as above-tip leftovers).
        s.strong_tx
            .set_strong(&rbitcoin_store::ClassCWrite::for_test(), Fk(20), Fk(1))
            .unwrap();
        assert_eq!(s.repair_class_c_above_tip().unwrap(), 1);
        assert!(!s.strong_tx.is_strong(Fk(20)).unwrap());
    }
}

/// Upgrade open paths: missing optional tables recreated; unspent without range.
#[test]
fn store_open_upgrade_missing_tables_and_unspent_no_range() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        let create = coinbase_item([20u8; 32], vec![OutputRecord::unspent(10, vec![0x51])]);
        let fk = s.put_tx_full_batch_indexed(&[create], true).unwrap()[0];
        // A durable record names these creates, or open cuts them.
        s.txs.sync_class_a_named(s.txs.count()).unwrap();
        s.flush().unwrap();
        drop(s);
        // Remove optional tables so open recreate branches run.
        let _ = std::fs::remove_file(dir.join("scripthash.body"));
        let _ = std::fs::remove_dir_all(dir.join("scripthash.body"));
        let _ = std::fs::remove_dir_all(dir.join("scripthash.ovf"));
        let _ = std::fs::remove_dir_all(dir.join("scripthash.head"));
        let _ = std::fs::remove_file(dir.join("scripthash.head"));
        let _ = std::fs::remove_file(dir.join("header_txs_first.body"));
        let _ = std::fs::remove_file(dir.join("header_txs_count.body"));
        let _ = std::fs::remove_file(dir.join("tx_height.body"));
        let s = Store::open_tiny(&dir).unwrap();
        assert_eq!(s.get_tx(fk).unwrap().txid, [20u8; 32]);
        let u = s.unspent_create_vouts(fk, &[0], None).unwrap();
        assert_eq!(u, vec![0]);
        assert!(s.unspent_create_vouts(fk, &[], None).unwrap().is_empty());
        let batch = s
            .unspent_create_vouts_batch(&[(fk, vec![0u32]), (fk, vec![])])
            .unwrap();
        assert_eq!(batch[0], vec![0]);
        assert!(batch[1].is_empty());
        assert!(!s.has_confirmed_strong_spender_create(fk, 0, None).unwrap());
        assert!(!s.has_confirmed_strong_spender(&[20u8; 32], 0).unwrap());
        assert!(s.spenders_raw(&[20u8; 32], 0).unwrap().is_empty());
        assert!(s.spenders(&[9u8; 32], 0).unwrap().is_empty());
        assert_eq!(s.repair_class_c_above_tip().unwrap(), 0);
        drop(s);
    }
}

#[test]
fn unspent_create_vouts_batch_matches_serial() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    let mut fks = Vec::new();
    for i in 1u8..=4 {
        let item = coinbase_item(
            [i; 32],
            vec![
                OutputRecord::unspent(10, vec![0x51]),
                OutputRecord::unspent(11, vec![0x51]),
            ],
        );
        fks.push(s.put_tx_full_batch_indexed(&[item], true).unwrap()[0]);
    }
    s.flush().unwrap();
    let items: Vec<(Fk, Vec<u32>)> = fks.iter().map(|fk| (*fk, vec![0, 1])).collect();
    let batch = s.unspent_create_vouts_batch(&items).unwrap();
    assert_eq!(batch.len(), 4);
    for (i, fk) in fks.iter().enumerate() {
        assert_eq!(
            batch[i],
            s.unspent_create_vouts(*fk, &[0, 1], None).unwrap(),
            "fk {fk:?}"
        );
    }
    assert!(s.unspent_create_vouts_batch(&[]).unwrap().is_empty());
    // A create with no locator fails in spent_range. The None arm must
    // return that error, not a later spent-body metas error.
    let missing = Fk(9_000_001);
    let err = s.unspent_create_vouts(missing, &[0, 1], None).unwrap_err();
    let range_err = s.txs.spent_range(missing).unwrap_err();
    assert!(
        matches!(
            (&err, &range_err),
            (StoreError::NotFound, StoreError::NotFound)
        ),
        "missing create is the spent_range error, not a metas error: {err:?} vs {range_err:?}"
    );
}

#[test]
fn keep_unspent_vout_subsequence_keeps_in_order_subset() {
    let mut v = vec![0u32, 1, 2, 3];
    keep_unspent_vout_subsequence(&mut v, &[0, 2], |x| *x);
    assert_eq!(v, vec![0, 2]);

    let mut all = vec![5u32, 7];
    keep_unspent_vout_subsequence(&mut all, &[5, 7], |x| *x);
    assert_eq!(all, vec![5, 7]);

    let mut none = vec![1u32, 2];
    keep_unspent_vout_subsequence(&mut none, &[], |x| *x);
    assert!(none.is_empty());
}

/// Two Class A rows for one txid, the older connected and the newer not
/// (a competing block at the same height, archived and then reorged
/// away): the tip resolvers pick the connected row and the any-row
/// resolve the newest. The last beat stamps a connected spender on the
/// connected row's vout 0 at height 1; the newer row has no spenders, so
/// the spentness probe and the spender walk must read the connected row.
/// A store unit, not a journey: the result is pure (which row each reader
/// picks), and reaching two rows for one txid through a session needs a
/// competing stale block, a fixture cost with no extra observation.
#[test]
fn resolve_txid_prefers_connected_over_newer_unconnected() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    let txid = [0xABu8; 32];
    let rec = |lock| TxRecord {
        txid,
        version: 1,
        locktime: lock,
        input_count: 0,
        output_count: 1,
    };
    let out = vec![OutputRecord::unspent(1, vec![0x51])];
    let old = s
        .put_tx_full_batch_indexed(&[(rec(1), vec![], out.clone())], true)
        .unwrap()[0];
    let new = s
        .put_tx_full_batch_indexed(&[(rec(2), vec![], out)], true)
        .unwrap()[0];
    assert_ne!(old, new);
    assert_eq!(s.get_fk_by_txid(&txid).unwrap(), Some(new));
    assert_eq!(s.get_fk_by_txid_tip(&txid).unwrap(), None);
    s.header_txs
        .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), old, 1)
        .unwrap();
    s.confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), Fk(1))
        .unwrap();
    s.rebuild_height_fence().unwrap();
    assert_eq!(
        s.get_fk_by_txid_tip(&txid).unwrap(),
        Some(old),
        "connected older row must win"
    );
    assert_eq!(s.get_fk_by_txid(&txid).unwrap(), Some(old));
    let batch_tip = s
        .get_fk_by_txid_batch_mode(&[txid], TxidResolveMode::TipOnly)
        .unwrap();
    assert_eq!(batch_tip[0].1.map(|(f, _)| f), Some(old));
    let batch_any = s
        .get_fk_by_txid_batch_mode(&[txid], TxidResolveMode::TipThenAny)
        .unwrap();
    assert_eq!(batch_any[0].1.map(|(f, _)| f), Some(old));

    let spender = s
        .put_tx_full_batch_indexed(
            &[(
                TxRecord {
                    txid: [0xBAu8; 32],
                    version: 1,
                    locktime: 0,
                    input_count: 1,
                    output_count: 1,
                },
                vec![InputRecord {
                    prev_txid: txid,
                    parent: rbitcoin_store::InputParent::Prevout {
                        create_fk: old,
                        vout: 0,
                    },
                    sequence: u32::MAX,
                    script_sig: vec![],
                    witness: vec![],
                }],
                vec![OutputRecord::unspent(1, vec![0x51])],
            )],
            true,
        )
        .unwrap()[0];
    s.header_txs
        .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(2), spender, 1)
        .unwrap();
    s.confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(1), Fk(2))
        .unwrap();
    s.strong_tx
        .set_strong(&rbitcoin_store::ClassCWrite::for_test(), spender, Fk(2))
        .unwrap();
    s.rebuild_height_fence().unwrap();
    s.put_spend_create(old, 0, spender, 0).unwrap();
    assert!(
        s.has_confirmed_strong_spender(&txid, 0).unwrap(),
        "spentness is probed on the connected create, not the newest row"
    );
    assert_eq!(
        s.spenders(&txid, 0).unwrap()[0].spending_tx_fk,
        spender,
        "spenders walk the connected create"
    );
}

/// Connected sibling in a **cold** sealed age must beat a newer unconnected
/// hot hit (`TipThenAny` and `TipOnly`). Stopping after the unconnected
/// newer cand would regress to that row.
#[test]
fn tip_then_any_connected_in_cold_beats_unconnected_hot() {
    use rbitcoin_store::address_head::HeadLayout;
    use rbitcoin_store::head_resolve_stats::sealed_age_for_fk;
    use rbitcoin_store::tx_table::OutputRecord;
    use std::sync::Arc;

    fn put_one(s: &Store, txid: [u8; 32], lock: u32) -> Fk {
        let rec = TxRecord {
            txid,
            version: 1,
            locktime: lock,
            input_count: 0,
            output_count: 1,
        };
        let out = vec![OutputRecord::unspent(1, vec![0x51])];
        s.put_tx_full_batch_indexed(&[(rec, vec![], out)], true)
            .unwrap()[0]
    }

    let dir = tmp();
    // bits=8 → 256 slots, seal ~204 keys. Five segments ⇒ oldest age ≥4.
    let layout = HeadLayout::new(8).unwrap();
    let s = Arc::new(Store::create_layout_with_head(StoreLayout::tiny(&dir), layout).unwrap());
    let txid = [0xCDu8; 32];
    let old = put_one(&s, txid, 1);
    let n = 204u32.saturating_mul(5);
    let mut items = Vec::with_capacity(n as usize);
    for i in 0..n {
        let mut dummy = [0u8; 32];
        dummy[0..8].copy_from_slice(&(u64::from(i) + 10).to_le_bytes());
        dummy[15] = 0xee;
        items.push((
            TxRecord {
                txid: dummy,
                version: 1,
                locktime: i,
                input_count: 0,
                output_count: 1,
            },
            vec![],
            vec![OutputRecord::unspent(1, vec![0x51])],
        ));
    }
    s.put_tx_full_batch_indexed(&items, true).unwrap();
    s.txs.flush_head().unwrap();
    let first = s.txs.head.first_fks_snapshot();
    let age = sealed_age_for_fk(&first, old.0).unwrap_or(0);
    assert!(
        s.txs.head.sealed_segment_count() >= 4,
        "oldest must sit behind newer sealed segments age={age} segs={} sealed={}",
        s.txs.head.segment_count(),
        s.txs.head.sealed_segment_count()
    );
    let sealed = put_one(&s, txid, 2);
    items.truncate(rbitcoin_store::segmented_head::max_keys_for_layout(layout) as usize);
    for (record, _, _) in &mut items {
        record.txid[15] = 0xef;
    }
    s.put_tx_full_batch_indexed(&items, true).unwrap();
    s.txs.flush_head().unwrap();
    let new = put_one(&s, txid, 3);
    assert_ne!(old, new);
    let first = s.txs.head.first_fks_snapshot();
    let age_old = sealed_age_for_fk(&first, old.0).unwrap();
    let age_new = sealed_age_for_fk(&first, new.0).unwrap();
    let age_sealed = sealed_age_for_fk(&first, sealed.0).unwrap();
    assert_eq!(age_new, 0, "newest row must be in the open tail");
    assert!(
        age_old > age_sealed && age_sealed > age_new,
        "the middle row must be in a newer sealed segment"
    );

    // Neither connected yet: newest unconnected row for TipThenAny.
    assert_eq!(s.get_fk_by_txid(&txid).unwrap(), Some(new));
    assert_eq!(
        s.get_fk_by_txid_batch_mode(&[txid], TxidResolveMode::TipThenAny)
            .unwrap()[0]
            .1
            .map(|(f, _)| f),
        Some(new),
        "batch TipThenAny must keep newer unconnected when cold has no connected"
    );
    assert_eq!(
        s.get_fk_by_txid_batch_mode(&[txid], TxidResolveMode::TipOnly)
            .unwrap()[0]
            .1,
        None
    );

    s.header_txs
        .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), old, 1)
        .unwrap();
    s.confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), Fk(1))
        .unwrap();
    s.rebuild_height_fence().unwrap();

    assert_eq!(s.get_fk_by_txid_tip(&txid).unwrap(), Some(old));
    assert_eq!(s.get_fk_by_txid(&txid).unwrap(), Some(old));
    let batch_tip = s
        .get_fk_by_txid_batch_mode(&[txid], TxidResolveMode::TipOnly)
        .unwrap();
    assert_eq!(
        batch_tip[0].1.map(|(f, _)| f),
        Some(old),
        "TipOnly must take connected cold sibling, not unconnected hot"
    );
    let batch_any = s
        .get_fk_by_txid_batch_mode(&[txid], TxidResolveMode::TipThenAny)
        .unwrap();
    assert_eq!(
        batch_any[0].1.map(|(f, _)| f),
        Some(old),
        "TipThenAny must take connected cold sibling over newer unconnected hot"
    );
    assert_eq!(s.get_fk_by_txid_tip_height(&[0; 32]).unwrap(), None);

    #[cfg(debug_assertions)]
    {
        use rbitcoin_store::segmented_head::arm_sealed_tip_probe;

        let arm_connect = |fk| {
            let store = Arc::clone(&s);
            arm_sealed_tip_probe(0, move || {
                std::thread::scope(|scope| {
                    scope
                        .spawn(|| {
                            store
                                .height_fence
                                .try_write()
                                .expect("lookup must release the fence before probing the index")
                                .extend(1, fk, 1);
                        })
                        .join()
                        .unwrap();
                });
            });
        };
        arm_connect(new);
        assert_eq!(
            s.get_fk_by_txid_tip_height(&txid).unwrap(),
            Some((new, 1)),
            "a newly connected newer row must beat an already connected older row"
        );
        s.height_fence_pop_tip(Height(1));

        let tail_only_txid = [0xCE; 32];
        let tail_only = put_one(&s, tail_only_txid, 4);
        arm_connect(tail_only);
        assert_eq!(
            s.get_fk_by_txid_tip_height(&tail_only_txid).unwrap(),
            Some((tail_only, 1)),
            "the final miss must recheck a newer row that connected during the lookup"
        );
        s.height_fence_pop_tip(Height(1));
    }

    // Connect all three rows. A hit in either the open tail or the newer
    // sealed segment must skip the oldest pack, which is unreadable.
    let write = rbitcoin_store::ClassCWrite::for_test();
    s.header_txs.put_range(&write, Fk(2), sealed, 1).unwrap();
    s.header_txs.put_range(&write, Fk(3), new, 1).unwrap();
    s.confirmed
        .set_many(&write, &[(Height(1), Fk(2)), (Height(2), Fk(3))])
        .unwrap();
    s.rebuild_height_fence().unwrap();
    let old_pack = dir.join("tx.head").join("000000.mphf");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&old_pack)
        .unwrap()
        .set_len(0)
        .unwrap();
    assert_eq!(s.get_fk_by_txid_tip_height(&txid).unwrap(), Some((new, 2)));
    assert_eq!(
        s.get_fk_by_txid_tip_height_at(&txid, Some(1)).unwrap(),
        Some((sealed, 1)),
        "a newer duplicate above max_height must not hide the older live instance"
    );

    s.height_fence_pop_tip(Height(2));
    assert_eq!(
        s.get_fk_by_txid_tip_height(&txid).unwrap(),
        Some((sealed, 1)),
        "a verified hit in a newer sealed segment must skip the unreadable oldest pack"
    );
    s.height_fence_pop_tip(Height(1));
    assert!(matches!(
        s.get_fk_by_txid_tip_height(&txid),
        Err(StoreError::Corrupt("bdz mphf: short pread"))
    ));
}

#[test]
fn create_does_not_write_archive_epoch() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    assert!(
        !dir.join("archive_epoch").exists(),
        "unread leftover must not be created"
    );
    assert!(dir.join("spent.ovf").exists());
    assert!(!dir.join("spenders.body").exists());
    assert!(!dir.join("tx.body").exists());
    assert!(!dir.join("wire").exists());
    s.flush().unwrap();
    drop(s);
    std::fs::write(dir.join("archive_epoch"), b"junk").unwrap();
    std::fs::create_dir_all(dir.join("wire")).unwrap();
    std::fs::write(dir.join("wire").join("leftover"), b"x").unwrap();
    std::fs::write(dir.join("sp_tweaks.idx"), b"old-idx").unwrap();
    std::fs::write(dir.join("sp_tweaks.body"), b"old-body").unwrap();
    rbitcoin_log::capture_logs(true);
    let s = Store::open_tiny(&dir).unwrap();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let warned = |needle: &str| {
        logs.iter()
            .any(|(level, line)| *level == rbitcoin_log::Level::Warn && line.contains(needle))
    };
    assert!(warned("dropping leftover archive_epoch"), "{logs:?}");
    assert!(warned("dropping leftover store/wire"), "{logs:?}");
    // The hint names the flag the node parses; `--sptweaks` exits 2.
    assert!(
        warned("dropping leftover sp_tweaks.idx/body files")
            && warned("--sp-tweaks backfill regenerates"),
        "{logs:?}"
    );
    assert!(!dir.join("archive_epoch").exists());
    assert!(!dir.join("wire").exists());
    assert!(!dir.join("sp_tweaks.idx").is_file());
    assert!(!dir.join("sp_tweaks.body").is_file());
    drop(s);
}

#[test]
fn create_does_not_write_tx_height_and_fence_has_reorg_holes() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    assert!(
        !dir.join("tx_height.body").exists(),
        "live create must not write tx_height.body"
    );
    s.header_txs
        .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(1), Fk(1), 2)
        .unwrap();
    s.confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(0), Fk(1))
        .unwrap();
    // Discarded block used fks 3..=5 under header 2 (not confirmed).
    s.header_txs
        .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(2), Fk(3), 3)
        .unwrap();
    s.header_txs
        .put_range(&rbitcoin_store::ClassCWrite::for_test(), Fk(3), Fk(6), 2)
        .unwrap();
    s.confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(1), Fk(3))
        .unwrap();
    s.rebuild_height_fence().unwrap();
    assert_eq!(s.tx_height_get(Fk(1)).unwrap(), Some(0));
    assert_eq!(s.tx_height_get(Fk(3)).unwrap(), None);
    assert_eq!(s.tx_height_get(Fk(5)).unwrap(), None);
    assert_eq!(s.tx_height_get(Fk(6)).unwrap(), Some(1));
    s.flush().unwrap();
    drop(s);
    assert!(!dir.join("tx_height.body").exists());
    // Leftover 15 file is unlinked on open.
    std::fs::write(dir.join("tx_height.body"), b"junk").unwrap();
    let s = Store::open_tiny(&dir).unwrap();
    assert!(!dir.join("tx_height.body").exists());
    assert_eq!(s.tx_height_get(Fk(5)).unwrap(), None);
    assert_eq!(s.tx_height_get(Fk(6)).unwrap(), Some(1));
}

#[test]
fn open_renames_legacy_inwit_stem() {
    let dir = tmp();
    Store::create_tiny(&dir).unwrap();
    std::fs::rename(dir.join("seqsigwit.body"), dir.join("inwit.body")).unwrap();
    std::fs::rename(dir.join("seqsigwit.loc"), dir.join("inwit.loc")).unwrap();
    Store::open_tiny(&dir).unwrap();
    assert!(dir.join("seqsigwit.body").is_file());
    assert!(dir.join("seqsigwit.loc").is_file());
    assert!(!dir.join("inwit.body").exists());
}

#[test]
fn open_renames_legacy_inputs_stem() {
    let dir = tmp();
    Store::create_tiny(&dir).unwrap();
    std::fs::rename(dir.join("input.loc"), dir.join("inputs.loc")).unwrap();
    std::fs::rename(dir.join("input.off"), dir.join("inputs.off")).unwrap();
    std::fs::rename(dir.join("input.body"), dir.join("inputs.body")).unwrap();
    Store::open_tiny(&dir).unwrap();
    assert!(dir.join("input.loc").is_file());
    assert!(dir.join("input.body").is_file());
    assert!(!dir.join("inputs.loc").exists());
}

#[test]
fn split_create_puts_seqsigwit_only_on_cold() {
    let root = tmp();
    let hot = root.join("hot");
    let cold = root.join("cold");
    let s = Store::create_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)).unwrap();
    assert_eq!(s.path(), hot.as_path());
    assert_eq!(s.cold_path(), Some(cold.as_path()));
    assert!(hot.join("txout.body").is_file());
    assert!(hot.join("spent.body").is_file());
    assert!(!hot.join("seqsigwit.body").exists());
    assert!(!hot.join("seqsigwit.loc").exists());
    assert!(cold.join("seqsigwit.body").is_file());
    assert!(cold.join("seqsigwit.loc").is_file());
    assert!(!hot.join("txstat.body").exists());
    assert!(!hot.join("input.loc").exists());
    assert!(cold.join("txstat.body").is_file());
    assert!(cold.join("input.loc").is_file());
    assert!(cold.join("input.body").is_file());
    assert!(hot.join(SEQSIGWIT_RELOC_NAME).is_file());
    drop(s);
    let s = Store::open_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)).unwrap();
    assert_eq!(s.cold_path(), Some(cold.as_path()));
    let hot_n = dir_file_bytes(&hot);
    let cold_n = dir_file_bytes(&cold);
    assert!(hot_n > 0 && cold_n > 0);
    assert_eq!(s.datadir_bytes(), hot_n.saturating_add(cold_n));
}

#[test]
fn split_open_without_cold_flag_refuses_reloc() {
    let root = tmp();
    let hot = root.join("hot");
    let cold = root.join("cold");
    Store::create_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)).unwrap();
    match Store::open_tiny(&hot) {
        Ok(_) => panic!("must refuse when seqsigwit.reloc is present"),
        Err(err) => {
            let msg = err.to_string();
            assert!(msg.contains("datadir-cold"), "{msg}");
            assert!(msg.contains(SEQSIGWIT_RELOC_NAME), "{msg}");
        }
    }
}

#[test]
fn seqsigwit_one_filename_is_present() {
    // `split_refuses_seqsigwit_left_in_hot` and
    // `split_refuses_seqsigwit_in_both_dirs` see a full stem or a copied
    // body. They never leave exactly one of these names.
    let dir = tmp();
    assert!(!seqsigwit_files_present(&dir));
    for name in ["seqsigwit.body", "seqsigwit.loc", "seqsigwit.idx"] {
        let only = tmp();
        std::fs::write(only.join(name), []).unwrap();
        assert!(seqsigwit_files_present(&only), "{name}");
        let _ = std::fs::remove_dir_all(&only);
    }
    for name in ["seqsigwit.body", "seqsigwit.loc", "seqsigwit.idx"] {
        std::fs::write(dir.join(name), []).unwrap();
    }
    assert!(seqsigwit_files_present(&dir));
}

#[test]
fn split_refuses_seqsigwit_left_in_hot() {
    let root = tmp();
    let hot = root.join("hot");
    let cold = root.join("cold");
    Store::create_tiny(&hot).unwrap();
    std::fs::create_dir_all(&cold).unwrap();
    match Store::open_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)) {
        Ok(_) => panic!("must refuse leftover seqsigwit in hot"),
        Err(err) => {
            let msg = err.to_string();
            assert!(msg.contains("move seqsigwit.body"), "{msg}");
            assert!(msg.contains("seqsigwit.loc"), "{msg}");
        }
    }
}

#[test]
fn split_refuses_seqsigwit_in_both_dirs() {
    let root = tmp();
    let hot = root.join("hot");
    let cold = root.join("cold");
    Store::create_tiny(&hot).unwrap();
    std::fs::create_dir_all(&cold).unwrap();
    std::fs::copy(hot.join("seqsigwit.body"), cold.join("seqsigwit.body")).unwrap();
    match Store::open_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)) {
        Ok(_) => panic!("must refuse dual seqsigwit copies"),
        Err(err) => {
            let msg = err.to_string();
            assert!(msg.contains("both"), "{msg}");
        }
    }
}

#[test]
fn split_refuses_blockfilter_left_in_hot() {
    let root = tmp();
    let hot = root.join("hot");
    let cold = root.join("cold");
    Store::create_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)).unwrap();
    std::fs::create_dir_all(hot.join("blockfilter.idx")).unwrap();
    match Store::open_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)) {
        Ok(_) => panic!("must refuse blockfilter left on the hot store"),
        Err(err) => {
            let msg = err.to_string();
            assert!(msg.contains("blockfilter.idx"), "{msg}");
            assert!(msg.contains("move"), "{msg}");
            assert!(msg.contains(cold.to_str().unwrap()), "{msg}");
        }
    }
}

#[test]
fn split_refuses_sp_tweaks_in_both_dirs() {
    let root = tmp();
    let hot = root.join("hot");
    let cold = root.join("cold");
    Store::create_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)).unwrap();
    std::fs::create_dir_all(hot.join("sp_tweaks.body")).unwrap();
    std::fs::create_dir_all(cold.join("sp_tweaks.body")).unwrap();
    match Store::open_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)) {
        Ok(_) => panic!("must refuse sp_tweaks in both stores"),
        Err(err) => {
            let msg = err.to_string();
            assert!(msg.contains("sp_tweaks.body"), "{msg}");
            assert!(msg.contains("both"), "{msg}");
        }
    }
}

#[test]
fn split_roundtrip_create_fk_and_seqsigwit_range() {
    let root = tmp();
    let hot = root.join("hot");
    let cold = root.join("cold");
    let s = Store::create_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)).unwrap();
    let item = coinbase_item([9u8; 32], vec![OutputRecord::unspent(1, vec![0x51])]);
    let fks = s
        .txs
        .put_full_batch_indexed(std::slice::from_ref(&item), true)
        .unwrap();
    // A durable record names these creates, or open cuts them.
    s.txs.sync_class_a_named(s.txs.count()).unwrap();
    assert_eq!(fks.len(), 1);
    let range = s.tx_seqsigwit_range(fks[0]).unwrap();
    assert!(range.1 > 0);
    s.flush().unwrap();
    drop(s);
    let s = Store::open_or_create_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)).unwrap();
    assert_eq!(s.txs.count(), 1);
    let range = s.tx_seqsigwit_range(fks[0]).unwrap();
    assert!(range.1 > 0);
    assert!(!hot.join("seqsigwit.body").exists());
}

/// One output of a wide transaction is read without decoding its siblings:
/// one body read, and only the requested outputs materialized.
#[test]
fn get_tx_outputs_at_decodes_only_the_requested_outputs() {
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    let outs: Vec<OutputRecord> = (0..1_000u64)
        .map(|i| OutputRecord::unspent(i + 1, vec![0x51, (i % 251) as u8, (i / 251) as u8]))
        .collect();
    let fks = s
        .put_tx_full_batch_indexed(&[coinbase_item([12u8; 32], outs)], true)
        .unwrap();
    let fk = fks[0];
    let _ = s.txs.sample_reset_body_decodes();
    let _ = s.txs.sample_reset_outputs_decoded();
    let (_, all) = s.get_tx_meta_and_outputs(fk).unwrap();
    assert_eq!(all.len(), 1_000);
    assert_eq!(s.txs.sample_reset_outputs_decoded(), 1_000);
    let _ = s.txs.sample_reset_body_decodes();
    let got = s.get_tx_outputs_at(fk, &[997, 3]).unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].0, 3);
    assert_eq!(got[0].1.value, all[3].value);
    assert_eq!(got[0].1.script, all[3].script);
    assert_eq!(got[1].0, 997);
    assert_eq!(got[1].1.value, all[997].value);
    assert_eq!(got[1].1.script, all[997].script);
    assert_eq!(
        s.txs.sample_reset_outputs_decoded(),
        2,
        "two outputs decoded"
    );
    assert_eq!(s.txs.sample_reset_body_decodes(), 1, "one body read");
    assert!(
        s.get_tx_outputs_at(fk, &[1_000]).unwrap().is_empty(),
        "a vout past the output count is left out"
    );
}

/// A two-output row whose second output's kind byte says `OP_RETURN_PUSH`
/// over a 256-byte payload: corrupt for a full decode.
fn corrupt_sibling_row(dir: &Path) -> (Store, Fk) {
    use rbitcoin_store::compact::SCRIPT_KIND_V17_OP_RETURN_PUSH;
    let s = Store::create_tiny(dir).unwrap();
    let outs = vec![
        OutputRecord::unspent(7, vec![0x51]),
        OutputRecord::unspent(9, vec![0x6a; 256]),
    ];
    let fk = s
        .put_tx_full_batch_indexed(&[coinbase_item([13u8; 32], outs)], true)
        .unwrap()[0];
    assert_eq!(s.get_tx_outputs_at(fk, &[0]).unwrap().len(), 1);
    let pair = s.txs.create_loc_range_batch(&[fk]).unwrap()[0].expect("loc");
    let body = dir.join("txout.body");
    let raw = std::fs::read(&body).unwrap();
    let span = &raw[pair.txout.0 as usize..(pair.txout.0 + pair.txout.1) as usize];
    let (_meta, meta_len) = TxRecord::decode_body_meta(span).unwrap();
    let first_len = OutputRecord::skip_at(&span[meta_len..]).unwrap();
    let flags_at = pair.txout.0 as usize + meta_len + first_len;
    let flags = raw[flags_at];
    let mut f = std::fs::OpenOptions::new().write(true).open(&body).unwrap();
    std::io::Seek::seek(&mut f, std::io::SeekFrom::Start(flags_at as u64)).unwrap();
    std::io::Write::write_all(&mut f, &[(flags & 0xf0) | SCRIPT_KIND_V17_OP_RETURN_PUSH]).unwrap();
    drop(f);
    assert!(
        matches!(s.get_tx_meta_and_outputs(fk), Err(StoreError::Corrupt(_))),
        "a full decode rejects the sibling"
    );
    (s, fk)
}

/// A read of one output still walks its siblings with the decoder's own
/// length rules, so the corrupt sibling fails the row as a full decode does.
#[test]
fn get_tx_outputs_at_rejects_a_corrupt_sibling_output() {
    let dir = tmp();
    let (s, fk) = corrupt_sibling_row(&dir);
    assert!(
        matches!(s.get_tx_outputs_at(fk, &[0]), Err(StoreError::Corrupt(_))),
        "the single-output read rejects the row too"
    );
}

/// A read of only past-end vouts decodes nothing but still walks the row,
/// so the corrupt sibling is `Corrupt`, not a clean empty miss that a
/// prevout reader would turn into a sticky missing-input reject.
#[test]
fn get_tx_outputs_at_past_end_read_still_rejects_a_corrupt_row() {
    let dir = tmp();
    let (s, fk) = corrupt_sibling_row(&dir);
    assert!(
        matches!(s.get_tx_outputs_at(fk, &[2]), Err(StoreError::Corrupt(_))),
        "a past-end read of a corrupt row is corrupt, not empty"
    );
}

fn shard_mphf_val(head: &Path) -> (std::path::PathBuf, std::path::PathBuf) {
    let mut mphf = None;
    let mut val = None;
    for ent in std::fs::read_dir(head).unwrap() {
        let p = ent.unwrap().path();
        match p.extension().and_then(|e| e.to_str()) {
            Some("mphf") => mphf = Some(p),
            Some("val") => val = Some(p),
            _ => {}
        }
    }
    (
        mphf.expect("packed shard mphf"),
        val.expect("packed shard val"),
    )
}

fn empty_header() -> HeaderRecord {
    HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x1d00ffff,
        nonce: 1,
        merkle_root: [1u8; 32],
        hash: [2u8; 32],
        size: 0,
        weight: 0,
    }
}

/// A store with no `meta` but a published guard mark is not an untouched
/// first creation. Open must refuse it and leave the mark and files.
#[test]
fn missing_meta_with_guard_mark_is_kept() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    std::fs::remove_file(dir.join("meta")).unwrap();
    std::fs::create_dir_all(dir.join("guard")).unwrap();
    std::fs::write(dir.join("guard").join("class_c"), b"mark").unwrap();
    assert!(
        Store::open_or_create_tiny(&dir).is_err(),
        "a guard mark without meta must not be replaced by a fresh store"
    );
    assert_eq!(
        std::fs::read(dir.join("guard").join("class_c")).unwrap(),
        b"mark"
    );
    assert!(!dir.join("meta").exists());
}

/// A `guard` that cannot be listed may hold a mark. Open must return that
/// error, not treat the directory as empty and create a store over it.
#[test]
fn missing_meta_with_an_unlistable_guard_is_kept() {
    let dir = tmp();
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("guard"), b"not a directory").unwrap();
    assert!(
        Store::open_or_create_tiny(&dir).is_err(),
        "a guard that cannot be read must not be replaced by a fresh store"
    );
    assert_eq!(
        std::fs::read(dir.join("guard")).unwrap(),
        b"not a directory"
    );
    assert!(!dir.join("meta").exists());
}

#[test]
fn kill_first_start_interrupted_creation_reopens_empty_chain() {
    let torn = tmp();
    std::fs::create_dir_all(&torn).unwrap();
    let mut meta = STORE_MAGIC.to_vec();
    meta.extend_from_slice(&SCHEMA_VERSION.to_le_bytes());
    std::fs::write(torn.join("meta"), &meta).unwrap();
    std::fs::create_dir_all(torn.join("scripthash.body")).unwrap();
    std::fs::write(torn.join("scripthash.body").join("00"), b"torn").unwrap();
    let s = Store::open_or_create_tiny(&torn).unwrap();
    assert_eq!(s.header_count(), 0);
    assert!(s.tip_height().is_none());
    let hdr = empty_header();
    let hfk = s.put_header(&hdr).unwrap();
    s.flush().unwrap();
    drop(s);
    let s = Store::open_or_create_tiny(&torn).unwrap();
    assert_eq!(s.headers.get(hfk).unwrap().hash, hdr.hash);
    assert!(s.tip_height().is_none());
    drop(s);
    let _ = std::fs::remove_dir_all(&torn);

    let mid = tmp();
    {
        let s = Store::create_tiny(&mid).unwrap();
        s.flush().unwrap();
    }
    std::fs::remove_file(mid.join("confirmed.body")).unwrap();
    let s = Store::open_or_create_tiny(&mid).unwrap();
    assert!(s.tip_height().is_none());
    assert_eq!(s.header_count(), 0);
    drop(s);
    let s = Store::open_or_create_tiny(&mid).unwrap();
    assert!(s.tip_height().is_none());
    drop(s);
    let _ = std::fs::remove_dir_all(&mid);

    let ingest = tmp();
    {
        let s = Store::create_tiny(&ingest).unwrap();
        s.flush().unwrap();
    }
    // A finished create leaves no ingest file. A short one is still a torn create.
    let ingest_path = ingest.join("scripthash.ovf").join("ingest");
    std::fs::write(&ingest_path, [0u8; 8]).unwrap();
    let s = Store::open_or_create_tiny(&ingest).unwrap();
    assert!(s.tip_height().is_none());
    drop(s);
    Store::open_or_create_tiny(&ingest).unwrap();
    let _ = std::fs::remove_dir_all(&ingest);

    let root = tmp();
    let hot = root.join("hot");
    let cold = root.join("cold");
    {
        let s = Store::create_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)).unwrap();
        s.flush().unwrap();
    }
    std::fs::remove_file(hot.join("meta")).unwrap();
    let s = Store::open_or_create_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)).unwrap();
    assert!(s.tip_height().is_none());
    assert!(cold.join("seqsigwit.body").is_file());
    drop(s);
    let s = Store::open_or_create_layout(StoreLayout::tiny(&hot).with_cold_dir(&cold)).unwrap();
    assert!(s.tip_height().is_none());
}

/// A finished empty store whose table is unreadable is not an incomplete
/// create. Replacing it would delete `store.secret`.
#[cfg(unix)]
#[test]
fn kill_first_start_unreadable_empty_store_is_not_replaced() {
    use std::os::unix::fs::PermissionsExt;
    let locked = tmp();
    {
        let s = Store::create_tiny(&locked).unwrap();
        s.flush().unwrap();
    }
    let confirmed = locked.join("confirmed.body");
    let secret = locked.join("store.secret");
    assert!(secret.is_file());
    std::fs::set_permissions(&confirmed, std::fs::Permissions::from_mode(0o000)).unwrap();
    match Store::open_or_create_tiny(&locked) {
        Err(StoreError::Io { source, .. })
            if source.kind() == std::io::ErrorKind::PermissionDenied => {}
        Ok(_) => panic!("permission denied must not replace the datadir"),
        Err(other) => panic!("permission denied must not replace the datadir: {other}"),
    }
    assert!(locked.join("meta").is_file());
    assert!(secret.is_file());
    assert!(confirmed.is_file());
    std::fs::set_permissions(&confirmed, std::fs::Permissions::from_mode(0o644)).unwrap();
}

/// Hot meta and hot chain bodies are gone. The cold directory already holds
/// a prior chain, so that cold store stays.
#[test]
fn kill_first_start_cold_chain_without_hot_meta_is_kept() {
    let chained = tmp();
    let hot_chain = chained.join("hot");
    let cold_chain = chained.join("cold");
    let layout = StoreLayout::tiny(&hot_chain).with_cold_dir(&cold_chain);
    {
        let s = Store::create_layout(layout.clone()).unwrap();
        let item = coinbase_item([12u8; 32], vec![OutputRecord::unspent(50, vec![0x53])]);
        s.put_tx_full_batch_indexed(std::slice::from_ref(&item), false)
            .unwrap();
        s.flush().unwrap();
    }
    let seq_path = cold_chain.join("seqsigwit.body");
    let seq_bytes = std::fs::read(&seq_path).unwrap();
    assert!(
        seq_bytes.len() > rbitcoin_store::file::FILE_HEADER_LEN,
        "the cold chain must already hold seqsigwit payload"
    );
    std::fs::remove_file(hot_chain.join("meta")).unwrap();
    for name in [
        "txid.body",
        "txout.body",
        "header.body",
        "confirmed.body",
        "spent.body",
    ] {
        let path = hot_chain.join(name);
        if path.exists() {
            std::fs::remove_file(path).unwrap();
        }
    }
    match Store::open_or_create_layout(layout) {
        Err(StoreError::Corrupt("store meta missing")) => {}
        Ok(_) => panic!("a cold chain with no hot meta must stay closed"),
        Err(other) => panic!("a cold chain with no hot meta stays closed: {other}"),
    }
    assert_eq!(std::fs::read(&seq_path).unwrap(), seq_bytes);
    assert!(hot_chain.join("store.secret").is_file());
}

/// Every chain body fails to open, and each file is still one small create.
/// Bytes past the header are the chain. Open must not replace the directory.
#[test]
fn kill_first_start_torn_small_chain_bodies_stay() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        let item = coinbase_item([14u8; 32], vec![OutputRecord::unspent(50, vec![0x55])]);
        s.put_tx_full_batch_indexed(std::slice::from_ref(&item), false)
            .unwrap();
        s.flush().unwrap();
    }
    let header_len = rbitcoin_store::file::FILE_HEADER_LEN;
    let names = [
        "txid.body",
        "txout.body",
        "header.body",
        "confirmed.body",
        "seqsigwit.body",
        "spent.body",
        "input.body",
    ];
    let mut saw_payload = false;
    let mut snapshots = Vec::new();
    for name in names {
        let path = dir.join(name);
        if !path.is_file() {
            continue;
        }
        let mut bytes = std::fs::read(&path).unwrap();
        assert!(
            bytes.len() <= 4096,
            "{name} is {} bytes; this pin is the small torn body",
            bytes.len()
        );
        let header = if name == "txid.body" { 32 } else { header_len };
        if bytes.len() > header && bytes[header..].iter().any(|b| *b != 0) {
            saw_payload = true;
        }
        assert!(bytes.len() >= 4, "{name} has no magic to tear");
        bytes[..4].copy_from_slice(b"XXXX");
        std::fs::write(&path, &bytes).unwrap();
        snapshots.push((path, bytes));
    }
    assert!(
        saw_payload,
        "one published create must leave a non-zero byte past a chain header"
    );
    match Store::open_or_create_tiny(&dir) {
        Err(_) => {}
        Ok(_) => panic!("torn chain bodies must not reopen as an empty store"),
    }
    for (path, bytes) in &snapshots {
        assert_eq!(
            std::fs::read(path).unwrap(),
            *bytes,
            "{} was replaced",
            path.display()
        );
    }
    assert!(dir.join("meta").is_file());
    assert!(dir.join("store.secret").is_file());
}

/// Empty-create slack is zeros past the header. A torn magic on that file
/// is still an incomplete first create.
#[test]
fn kill_first_start_torn_empty_txid_still_reopens() {
    let dir = tmp();
    {
        let s = Store::create_tiny(&dir).unwrap();
        s.flush().unwrap();
    }
    let txid_path = dir.join("txid.body");
    let mut bytes = std::fs::read(&txid_path).unwrap();
    assert!(bytes.len() <= 4096);
    assert!(bytes.len() > 32);
    assert!(
        bytes[32..].iter().all(|b| *b == 0),
        "an empty txid create is zeros past the header"
    );
    bytes[..4].copy_from_slice(b"XXXX");
    std::fs::write(&txid_path, &bytes).unwrap();
    let s = Store::open_or_create_tiny(&dir).unwrap();
    assert_eq!(s.header_count(), 0);
    drop(s);
}

/// `txid.body` fails to open, but `txout.body` already has a create.
#[test]
fn kill_first_start_torn_txid_keeps_txout() {
    let torn_txid = tmp();
    {
        let s = Store::create_tiny(&torn_txid).unwrap();
        let item = coinbase_item([13u8; 32], vec![OutputRecord::unspent(50, vec![0x54])]);
        s.put_tx_full_batch_indexed(std::slice::from_ref(&item), false)
            .unwrap();
        s.flush().unwrap();
    }
    let txout_path = torn_txid.join("txout.body");
    let txout_bytes = std::fs::read(&txout_path).unwrap();
    let txid_path = torn_txid.join("txid.body");
    let mut txid_bytes = std::fs::read(&txid_path).unwrap();
    txid_bytes[..4].copy_from_slice(b"XXXX");
    std::fs::write(&txid_path, &txid_bytes).unwrap();
    let opened = Store::open_or_create_tiny(&torn_txid);
    assert_eq!(
        std::fs::read(&txout_path).unwrap(),
        txout_bytes,
        "a torn txid must not delete the published txout body"
    );
    assert_eq!(std::fs::read(&txid_path).unwrap(), txid_bytes);
    assert!(torn_txid.join("meta").is_file());
    assert!(torn_txid.join("store.secret").is_file());
    assert!(
        opened.is_err(),
        "a torn txid beside a published txout is not a fresh empty chain"
    );
}

#[test]
fn kill_first_start_leftover_oa_without_flag_opens_and_with_flag_materializes() {
    let dir = tmp();
    let txid = [10u8; 32];
    let script = vec![0x51];
    let fk = {
        let s = Store::create_tiny(&dir).unwrap();
        let item = coinbase_item(txid, vec![OutputRecord::unspent(50, script.clone())]);
        let fks = s
            .put_tx_full_batch_indexed(std::slice::from_ref(&item), true)
            .unwrap();
        // A durable record names these creates, or open cuts them.
        s.txs.sync_class_a_named(s.txs.count()).unwrap();
        s.flush().unwrap();
        fks[0]
    };
    let txid_bytes = std::fs::read(dir.join("txid.body")).unwrap();
    std::fs::write(dir.join("scripthash.head"), b"leftover-oa").unwrap();
    std::fs::write(dir.join("scripthash.ovf").join("000000"), b"not-shsr").unwrap();

    let s = Store::open_or_create_tiny(&dir).unwrap();
    assert_eq!(std::fs::read(dir.join("txid.body")).unwrap(), txid_bytes);
    assert_eq!(s.get_tx_full(fk).unwrap().0.txid, txid);
    assert!(dir.join("scripthash.body").is_dir());
    assert!(!dir.join("scripthash.head").exists());
    assert!(!dir.join("scripthash.ovf").join("000000").exists());
    drop(s);
    let s = Store::open_or_create_tiny(&dir).unwrap();
    assert_eq!(s.get_tx_full(fk).unwrap().0.txid, txid);
    assert_eq!(std::fs::read(dir.join("txid.body")).unwrap(), txid_bytes);

    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 1, 1, None).unwrap();
    let sh = rbitcoin_store::script_hash(&script);
    assert!(!s.scripthash.entries(&sh).unwrap().is_empty());
    assert_eq!(std::fs::read(dir.join("txid.body")).unwrap(), txid_bytes);
    s.flush().unwrap();
    drop(s);
    let s = Store::open_or_create_tiny(&dir).unwrap();
    assert_eq!(s.get_tx_full(fk).unwrap().0.txid, txid);
    assert_eq!(std::fs::read(dir.join("txid.body")).unwrap(), txid_bytes);
    assert!(!s.scripthash.entries(&sh).unwrap().is_empty());
}

#[test]
fn kill_first_start_finished_index_survives_reopen() {
    let dir = tmp();
    let txid = [11u8; 32];
    let script = vec![0x52];
    let fk = {
        let s = Store::create_tiny(&dir).unwrap();
        let item = coinbase_item(txid, vec![OutputRecord::unspent(50, script.clone())]);
        let fks = s
            .put_tx_full_batch_indexed(std::slice::from_ref(&item), true)
            .unwrap();
        s.flush().unwrap();
        rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 1, 1, None).unwrap();
        assert!(s.scripthash.has_durable_index());
        s.flush().unwrap();
        fks[0]
    };
    let txid_bytes = std::fs::read(dir.join("txid.body")).unwrap();
    let head = dir.join("scripthash.head");
    let (mphf_path, val_path) = shard_mphf_val(&head);
    let mphf = std::fs::read(&mphf_path).unwrap();
    let val = std::fs::read(&val_path).unwrap();
    std::fs::write(dir.join("scripthash.ovf").join("000001"), b"not-shsr").unwrap();

    let s = Store::open_or_create_tiny(&dir).unwrap();
    assert_eq!(std::fs::read(dir.join("txid.body")).unwrap(), txid_bytes);
    assert_eq!(std::fs::read(&mphf_path).unwrap(), mphf);
    assert_eq!(std::fs::read(&val_path).unwrap(), val);
    assert!(!dir.join("scripthash.ovf").join("000001").exists());
    assert_eq!(s.get_tx_full(fk).unwrap().0.txid, txid);
    assert!(s.scripthash.has_durable_index());
    let sh = rbitcoin_store::script_hash(&script);
    assert!(!s.scripthash.entries(&sh).unwrap().is_empty());
    drop(s);
    let s = Store::open_or_create_tiny(&dir).unwrap();
    assert_eq!(std::fs::read(dir.join("txid.body")).unwrap(), txid_bytes);
    assert_eq!(std::fs::read(&mphf_path).unwrap(), mphf);
    assert_eq!(std::fs::read(&val_path).unwrap(), val);
    assert_eq!(s.get_tx_full(fk).unwrap().0.txid, txid);
}

/// Neighborhood of store fence / unsynced-head / prune / seqsigwit-present cells.
#[test]
fn store_fence_and_seqsigwit_cells() {
    let empty = tmp();
    assert!(!seqsigwit_files_present(empty.path()));
    std::fs::write(empty.path().join("seqsigwit.body"), b"x").unwrap();
    assert!(seqsigwit_files_present(empty.path()));
    let dir = tmp();
    let s = Store::create_tiny(&dir).unwrap();
    assert_eq!(s.fence_max_connected_fk(), 0);
    assert!(s.height_fence_snapshot().is_empty());
    assert_eq!(s.height_fence_run_count(), 0);
    assert!(!s.prune_seqsigwit_mode());
    s.set_prune_seqsigwit_mode(true);
    assert!(s.prune_seqsigwit_mode());
    s.set_prune_seqsigwit_mode(false);
    s.clear_durable_seqsigwit().unwrap();
    let recs = [
        TxRecord {
            txid: [0x11; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        TxRecord {
            txid: [0x22; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
    ];
    let coin = vec![InputRecord::coinbase(u32::MAX, vec![], vec![])];
    let out = vec![OutputRecord::unspent(1, vec![0x51])];
    let fks = s
        .put_tx_full_batch_indexed(
            &[
                (recs[0].clone(), coin.clone(), out.clone()),
                (recs[1].clone(), coin, out),
            ],
            true,
        )
        .unwrap();
    let hdr = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: [0u8; 32],
        hash: [2u8; 32],
        size: 0,
        weight: 0,
    };
    let hfk = s.put_header(&hdr).unwrap();
    s.header_txs
        .put_range(&rbitcoin_store::ClassCWrite::for_test(), hfk, fks[0], 2)
        .unwrap();
    s.height_fence_extend(Height(0), hfk).unwrap();
    assert_eq!(s.height_fence_run_count(), 1);
    assert!(!s.height_fence_snapshot().is_empty());
    assert_eq!(s.fence_max_connected_fk(), fks[1].0);
    let mut keys = [[0x11; 32], [0x22; 32], [0x33; 32]];
    keys.sort();
    let hits = s.connected_in_unsynced_head(1, &keys, || false).unwrap();
    assert_eq!(hits.len(), 2);
}

#[test]
fn shutdown_flush_and_tip_trim_release_slab_prealloc() {
    let dir = tmp();
    let s = Store::open_or_create_tiny(&dir).unwrap();
    let create = coinbase_item([0x33u8; 32], vec![OutputRecord::unspent(50, vec![0x51])]);
    let fks = s.put_tx_full_batch_indexed(&[create], true).unwrap();
    let hdr = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: [0u8; 32],
        hash: [0x44u8; 32],
        size: 0,
        weight: 0,
    };
    let hfk = s.put_header(&hdr).unwrap();
    let w = rbitcoin_store::ClassCWrite::for_test();
    s.header_txs.put_range(&w, hfk, fks[0], 1).unwrap();
    s.confirmed.set(&w, Height(0), hfk).unwrap();
    s.strong_tx.set_strong(&w, fks[0], hfk).unwrap();
    s.flush_class_c_tip().unwrap();

    // Pre-grow representative Slab files past their logical end.
    let slab = 4 * 1024 * 1024u64;
    for tf in [
        &s.txs.body.body,
        &s.txs.seqsigwit.body,
        &s.txs.txids.file,
        &s.txs.input.body,
        &s.txs.txstat.body,
        &s.headers.body,
        &s.spenders.body,
        &s.confirmed.arr.file,
        &s.header_txs.first.file,
        &s.header_txs.count.file,
        &s.strong_tx.table.file,
    ] {
        tf.ensure_capacity_grow(slab).unwrap();
    }
    *s.datadir_bytes_cache.lock().unwrap() = Some((std::time::Instant::now(), 999));

    // Unsealed shutdown does not trim preallocated tails.
    s.flush_for_shutdown(false).unwrap();
    assert_eq!(
        std::fs::metadata(dir.path().join("txout.body"))
            .unwrap()
            .len(),
        slab
    );

    // Sealed shutdown trims every Slab file and clears datadir_bytes_cache.
    s.flush_for_shutdown(true).unwrap();
    assert!(s.datadir_bytes_cache.lock().unwrap().is_none());
    // A second shutdown flush with nothing left to trim is a clean no-op.
    s.flush_for_shutdown(true).unwrap();
    for name in [
        "txout.body",
        "seqsigwit.body",
        "txid.body",
        "input.body",
        "txstat.body",
        "header.body",
        "spent.ovf",
        "confirmed.body",
        "header_txs_first.body",
        "header_txs_count.body",
        "strong_tx.body",
    ] {
        let len = std::fs::metadata(dir.path().join(name)).unwrap().len();
        assert!(len < 64 * 1024, "{name} was not trimmed: {len}");
        assert_eq!(len % 4096, 0, "{name} trim not 4 KiB aligned: {len}");
    }

    // Tip tightening keeps future growth on Slab files tight (+1 MiB, not doubling).
    let four = 4 * 1024 * 1024u64;
    s.txs.seqsigwit.body.ensure_capacity_grow(four).unwrap();
    let released = s.trim_prealloc(true).unwrap();
    assert!(released > 3 * 1024 * 1024, "released={released}");
    s.txs.seqsigwit.body.ensure_capacity_grow(four).unwrap();
    let tight_len = std::fs::metadata(dir.path().join("seqsigwit.body"))
        .unwrap()
        .len();
    assert_eq!(tight_len, four + (1 << 20));
    s.trim_prealloc(true).unwrap();
    drop(s);

    // Store reopens cleanly with every record intact.
    let reopened = Store::open_tiny(&dir).unwrap();
    assert_eq!(reopened.header_count(), 1);
    assert_eq!(reopened.get_tx_full(fks[0]).unwrap().0.txid, [0x33u8; 32]);
    assert!(reopened.is_confirmed_strong(fks[0]).unwrap());
}

#[test]
fn trim_prealloc_partial_failure_still_tightens_and_invalidates_cache() {
    let dir = tmp();
    let s = Store::open_or_create_tiny(&dir).unwrap();
    let slab = 4 * 1024 * 1024u64;
    s.txs.body.body.ensure_capacity_grow(slab).unwrap();
    s.confirmed.arr.file.ensure_capacity_grow(slab).unwrap();
    *s.datadir_bytes_cache.lock().unwrap() = Some((std::time::Instant::now(), 999));

    // Poison a file mid-way through Class A so trim hits an error after
    // trimming `txout.body` and before reaching `confirmed.body`.
    s.txs.txids.file.poison();
    assert!(s.trim_prealloc(true).is_err());

    // Earlier and later unpoisoned files still trimmed, switched to Tight1MiB,
    // and invalidated `datadir_bytes_cache`.
    assert!(
        std::fs::metadata(dir.path().join("txout.body"))
            .unwrap()
            .len()
            < 64 * 1024
    );
    assert!(
        std::fs::metadata(dir.path().join("confirmed.body"))
            .unwrap()
            .len()
            < 64 * 1024
    );
    assert!(s.datadir_bytes_cache.lock().unwrap().is_none());

    s.confirmed.arr.file.ensure_capacity_grow(slab).unwrap();
    assert_eq!(
        std::fs::metadata(dir.path().join("confirmed.body"))
            .unwrap()
            .len(),
        slab + (1 << 20)
    );
}

#[test]
fn trim_prealloc_serializes_with_concurrent_txstat_overflow_stamps() {
    let dir = tmp();
    let s = std::sync::Arc::new(Store::open_or_create_tiny(&dir).unwrap());
    let wide = rbitcoin_store::TxStatRow {
        fee_sat: u64::MAX / 4,
        base: 2_000_000,
        wit_extra: 3_000_000,
    };
    assert!(rbitcoin_store::txstat::pack_cell(&wide)
        .unwrap()
        .1
        .is_some());
    // Keep the block stamp inside sector 0 (`32..432` = 400 B for 50 rows) so
    // the write-probe sector rule stays `ONE_SECTOR`, while 80 repeated stamps
    // append ~40 KiB of overflow blobs across ~10 4 KiB boundaries in `txstat.ovf`.
    let n_tx = 50usize;
    let items: Vec<_> = (0..n_tx)
        .map(|i| {
            let mut txid = [0x44u8; 32];
            txid[0] = (i & 0xff) as u8;
            txid[1] = ((i >> 8) & 0xff) as u8;
            coinbase_item(txid, vec![OutputRecord::unspent(50, vec![0x51])])
        })
        .collect();
    let fks = s.put_tx_full_batch_indexed(&items, true).unwrap();
    let hdr = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: [0u8; 32],
        hash: [0x55u8; 32],
        size: 0,
        weight: 0,
    };
    let hfk = s.put_header(&hdr).unwrap();
    let w = rbitcoin_store::ClassCWrite::for_test();
    s.header_txs
        .put_range(&w, hfk, fks[0], n_tx as u32)
        .unwrap();
    s.confirmed.set(&w, Height(0), hfk).unwrap();
    s.flush_class_c_tip().unwrap();

    let rows = vec![wide; n_tx];
    let s_bg = std::sync::Arc::clone(&s);
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_bg = std::sync::Arc::clone(&stop);
    let started = std::sync::Arc::new(std::sync::Barrier::new(2));
    let started_bg = std::sync::Arc::clone(&started);
    let trims = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let trims_bg = std::sync::Arc::clone(&trims);
    let trimmer = std::thread::spawn(move || {
        started_bg.wait();
        while !stop_bg.load(std::sync::atomic::Ordering::Acquire) {
            s_bg.trim_prealloc(false).unwrap();
            trims_bg.fetch_add(1, std::sync::atomic::Ordering::Release);
        }
    });
    started.wait();
    for _ in 0..80 {
        s.write_txstat_block(hfk, fks[0].0, &rows).unwrap();
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while trims.load(std::sync::atomic::Ordering::Acquire) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "trimmer thread never ran during concurrent stamps"
        );
        s.write_txstat_block(hfk, fks[0].0, &rows).unwrap();
    }
    stop.store(true, std::sync::atomic::Ordering::Release);
    trimmer.join().unwrap();
    assert!(trims.load(std::sync::atomic::Ordering::Acquire) > 0);

    s.flush_for_shutdown(true).unwrap();
    drop(s);
    let reopened = Store::open_tiny(&dir).unwrap();
    let got = reopened
        .txstat_range(hfk, fks[0].0, fks[n_tx - 1].0)
        .unwrap();
    assert_eq!(got.len(), n_tx);
    assert!(got.iter().all(|r| *r == Some(wide)));
}

#[test]
fn publish_dir_bytes_for_gen_discards_stale_walk_after_invalidation() {
    let t0 = std::time::Instant::now();
    let mut slot = None;
    assert_eq!(
        rbitcoin_store::store::publish_dir_bytes_for_gen(&mut slot, 0, 1, t0, 100),
        100
    );
    assert!(
        slot.is_none(),
        "sample from an earlier generation must not populate the cache"
    );
    assert_eq!(
        rbitcoin_store::store::publish_dir_bytes_for_gen(&mut slot, 1, 1, t0, 42),
        42
    );
    assert_eq!(slot, Some((t0, 42)));
}
