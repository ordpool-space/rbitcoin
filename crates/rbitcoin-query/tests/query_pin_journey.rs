fn encoded_coinbase(q: &Query, witness: &[u8]) -> Vec<u8> {
    let ins = [InputRecord {
        prev_txid: [0u8; 32],
        parent: rbitcoin_store::InputParent::Coinbase,
        sequence: u32::MAX,
        script_sig: vec![],
        witness: vec![witness.to_vec()],
    }];
    let mut enc = Vec::new();
    rbitcoin_store::encode_seqsigwit_with_secret(
        &ins,
        &mut enc,
        Some(q.store().txs.store_secret()),
    );
    enc
}

fn write_image(dir: &std::path::Path, name: &str, image: &[u8]) -> std::path::PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, image).unwrap();
    path
}

fn roundtrip_slots(q: &Query, payloads: &[Vec<u8>], slot: u64) -> Vec<InputRecord> {
    let hash = [0x11u8; 32];
    let image = rbitcoin_query::build_image(&hash, payloads).unwrap();
    let path = write_image(q.store().path(), "image-roundtrip.ssw", &image);
    let n_tx = u32::try_from(payloads.len()).unwrap();
    rbitcoin_query::arm_retained_read_trace();
    let got = rbitcoin_query::read_slots(
        &path,
        &hash,
        n_tx,
        &[(slot, 1)],
        Some(q.store().txs.store_secret()),
    )
    .unwrap()
    .unwrap();
    let _ = std::fs::remove_file(path);
    got.into_iter().next().unwrap()
}

/// Locator boundaries: empty record, u16 stride, and the overflow stride.
#[test]
fn seqsigwit_pin_image_stride_boundaries_roundtrip() {
    let (dir, q) = temp_query("pin-image-stride");
    let secret_payload = encoded_coinbase(&q, b"pin-image");
    let mut exact = secret_payload.clone();
    let fit = 512 * 1024 - 8;
    let overflow = 512 * 1024;
    exact.resize(fit, 0);
    let hash = [0x22u8; 32];
    for (len, expect_ovf) in [(fit, 0u32), (overflow, 1), (overflow + 8, 1)] {
        let mut payload = secret_payload.clone();
        payload.resize(len, 0);
        let image = rbitcoin_query::build_image(&hash, &[payload]).unwrap();
        assert_eq!(
            u32::from_le_bytes(image[12..16].try_into().unwrap()),
            expect_ovf
        );
        assert_eq!(u32::from_le_bytes(image[8..12].try_into().unwrap()), 1);
        let path = write_image(q.store().path(), "boundary.ssw", &image);
        let got = rbitcoin_query::read_slots(
            &path,
            &hash,
            1,
            &[(0, 1)],
            Some(q.store().txs.store_secret()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(got[0][0].witness, vec![b"pin-image".to_vec()]);
        let _ = std::fs::remove_file(path);
    }
    let empty = rbitcoin_query::build_image(&hash, &[Vec::new()]).unwrap();
    assert_eq!(&empty[64..66], &1u16.to_le_bytes());
    assert_eq!(&empty[empty.len() - 8..], &[0u8; 8]);
    assert!(!empty.windows(8).any(|w| w == 7u64.to_le_bytes()));
    let path = write_image(q.store().path(), "empty.ssw", &empty);
    let got = rbitcoin_query::read_slots(
        &path,
        &hash,
        1,
        &[(0, 0)],
        Some(q.store().txs.store_secret()),
    )
    .unwrap()
    .unwrap();
    assert!(got[0].is_empty());
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_dir_all(dir);
}

/// 1024, 1025, and 2049 transactions. One slot does not pread the whole body.
#[test]
fn seqsigwit_pin_locator_windows_and_one_tx_pread() {
    let (dir, q) = temp_query("pin-image-windows");
    let small = encoded_coinbase(&q, b"a");
    let large = encoded_coinbase(&q, b"bbbb-larger-witness");
    let hash = [0x33u8; 32];
    for n in [1024usize, 1025, 2049] {
        let mut payloads = vec![small.clone(); n];
        payloads[n - 1] = large.clone();
        let image = rbitcoin_query::build_image(&hash, &payloads).unwrap();
        assert_eq!(
            u32::from_le_bytes(image[8..12].try_into().unwrap()) as usize,
            n
        );
        let path = write_image(q.store().path(), "windows.ssw", &image);
        rbitcoin_query::arm_retained_read_trace();
        let one = rbitcoin_query::read_slots(
            &path,
            &hash,
            n as u32,
            &[(n as u64 - 1, 1)],
            Some(q.store().txs.store_secret()),
        )
        .unwrap()
        .unwrap();
        let preads = rbitcoin_query::take_retained_body_preads();
        assert_eq!(one[0][0].witness, vec![b"bbbb-larger-witness".to_vec()]);
        let body_len = u64::from_le_bytes(image[16..24].try_into().unwrap());
        assert_eq!(preads.len(), 1);
        assert!(
            preads[0] < body_len,
            "one tx pread {preads:?} body {body_len}"
        );
        let _ = std::fs::remove_file(path);
    }
    let two = vec![small, large];
    let got = roundtrip_slots(&q, &two, 0);
    assert_eq!(got[0].witness, vec![b"a".to_vec()]);
    let _ = std::fs::remove_dir_all(dir);
}

/// A header `n_tx` that is not the block, including `u32::MAX`, allocates no locator.
#[test]
fn seqsigwit_pin_bad_n_tx_does_not_allocate_the_locator() {
    let (dir, q) = temp_query("pin-bad-ntx");
    let payload = encoded_coinbase(&q, b"n");
    let hash = [0x44u8; 32];
    let image = rbitcoin_query::build_image(&hash, &[payload]).unwrap();
    let path = write_image(q.store().path(), "bad-ntx.ssw", &image);
    rbitcoin_query::arm_retained_read_trace();
    let err = rbitcoin_query::read_slots(&path, &hash, 2, &[(0, 1)], None).unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");
    assert_eq!(rbitcoin_query::take_retained_loc_alloc_bytes(), 0);

    let mut huge = [0u8; 64];
    huge[0..8].copy_from_slice(b"rbtcssw1");
    huge[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
    huge[24..56].copy_from_slice(&hash);
    let huge_path = write_image(q.store().path(), "huge-ntx.ssw", &huge);
    rbitcoin_query::arm_retained_read_trace();
    let err = rbitcoin_query::read_slots(&huge_path, &hash, u32::MAX, &[(0, 1)], None).unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");
    assert_eq!(rbitcoin_query::take_retained_loc_alloc_bytes(), 0);
    let _ = std::fs::remove_dir_all(dir);
}

/// A zero-transaction image has no locator checkpoint. `n_tx == 0` must not
/// read checkpoint index `u32::MAX`.
#[test]
fn read_slots_empty_image_skips_checkpoint_zero() {
    let hash = [0x71u8; 32];
    let image = rbitcoin_query::build_image(&hash, &[]).unwrap();
    let dir = rbitcoin_query::testutil::TempDir::labeled("ssw-empty-pin").unwrap();
    let path = dir.path().join("empty.ssw");
    std::fs::write(&path, &image).unwrap();
    let got = rbitcoin_query::read_slots(&path, &hash, 0, &[], None).unwrap();
    assert_eq!(got, Some(Vec::new()));
}

/// Slots 0 and 2 leave a body gap. The second slot must not use the first span.
#[test]
fn read_slots_gapped_slots_do_not_take_the_earlier_span() {
    let hash = [0x72u8; 32];
    let payloads: Vec<Vec<u8>> = [b"gap-a".as_slice(), b"gap-b".as_slice(), b"gap-c".as_slice()]
        .into_iter()
        .map(|witness| {
            let ins = [InputRecord {
                prev_txid: [0u8; 32],
                parent: rbitcoin_store::InputParent::Coinbase,
                sequence: u32::MAX,
                script_sig: vec![],
                witness: vec![witness.to_vec()],
            }];
            let mut enc = Vec::new();
            rbitcoin_store::encode_seqsigwit_with_secret(&ins, &mut enc, None);
            enc
        })
        .collect();
    let image = rbitcoin_query::build_image(&hash, &payloads).unwrap();
    let dir = rbitcoin_query::testutil::TempDir::labeled("ssw-gap-pin").unwrap();
    let path = dir.path().join("gap.ssw");
    std::fs::write(&path, &image).unwrap();
    let got = rbitcoin_query::read_slots(&path, &hash, 3, &[(0, 1), (2, 1)], None)
        .unwrap()
        .unwrap();
    assert_eq!(got[0][0].witness, vec![b"gap-a".to_vec()]);
    assert_eq!(got[1][0].witness, vec![b"gap-c".to_vec()]);
}

fn legacy_bin(q: &Query, height: u32) -> Vec<u8> {
    let mut raw = Vec::new();
    for fk in q.block_tx_fks(Height(height)).unwrap() {
        let (_tx, ins, _outs) = q.store().get_tx_full(fk).unwrap();
        let mut enc = Vec::new();
        rbitcoin_store::encode_seqsigwit_with_secret(
            &ins,
            &mut enc,
            Some(q.store().txs.store_secret()),
        );
        raw.extend_from_slice(&fk.get().unwrap().to_le_bytes());
        raw.extend_from_slice(&(enc.len() as u32).to_le_bytes());
        raw.extend_from_slice(&enc);
    }
    raw
}

/// A `seqsigwit.window` datadir migrates to `.ssw` and serves the same inputs.
#[test]
fn seqsigwit_pin_migrates_a_secret_window() {
    let (dir, q) = temp_query("pin-migrate");
    let witness: &[u8] = b"migrated-witness";
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 8, witness, &mut hashes);
    let fk = q.block_tx_fks(Height(1)).unwrap()[0];
    let tip = q.tip_height().unwrap().0;
    for h in 0..=tip {
        let path = q.store().path().join(format!("seqsigwit.window/{h}.bin"));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, legacy_bin(&q, h)).unwrap();
    }
    q.store().sync_spend_durable(tip).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(!q.store().path().join("seqsigwit.window").exists());
    let path = q.store().path().join("seqsigwit.keep/1.ssw");
    assert!(path.is_file());
    let got = rbitcoin_query::read_slots(
        &path,
        &hashes[1],
        1,
        &[(0, 1)],
        Some(q.store().txs.store_secret()),
    )
    .unwrap()
    .unwrap();
    assert_eq!(got[0][0].witness, vec![witness.to_vec()]);
    let (_tx, ins, _outs) = q.store().get_tx_full(fk).unwrap();
    assert_eq!(ins[0].witness, vec![witness.to_vec()]);
    let _ = std::fs::remove_dir_all(dir);
}

/// An old datadir can still hold `{tip+1}.bin` after a disconnect. The
/// stem is already cut, so open has to copy that file before it removes
/// the window directory. The next confirm reads the copy.
#[test]
fn reopen_migrates_a_disconnected_legacy_window() {
    let (dir, q) = temp_query("pin-migrate-disconnected");
    let witness: &[u8] = b"migrate-disconnected";
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 9, witness, &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(8)));
    let hash = hashes[8];
    let bin = q.store().path().join("seqsigwit.window/8.bin");
    std::fs::create_dir_all(bin.parent().unwrap()).unwrap();
    std::fs::write(&bin, legacy_bin(&q, 8)).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(q.store().txs.seqsigwit_loc.count(), 0);
    std::fs::remove_file(q.store().path().join("seqsigwit.keep/8.ssw")).unwrap();
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(7)));
    assert!(bin.is_file(), "disconnect leaves the legacy window");
    q.store().sync_spend_durable(7).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.tip_height(), Some(Height(7)));
    let kept = q.store().path().join("seqsigwit.keep/8.ssw");
    assert!(
        kept.is_file(),
        "open copies a disconnected legacy window"
    );
    assert!(!q.store().path().join("seqsigwit.window").exists());
    q.confirm_block(Height(8), &hash).unwrap();
    q.clear_seqsigwit_ram_window();
    let fk = q.block_tx_fks(Height(8)).unwrap()[0];
    assert_eq!(witness_of(&q, fk), vec![witness.to_vec()]);
    let _ = std::fs::remove_dir_all(dir);
}

/// An input with an empty script and an empty witness reads the same with
/// or without the store secret. It must not make the next secret row look
/// like a different encoding.
#[test]
fn seqsigwit_pin_migrates_a_secret_window_with_an_empty_input() {
    let (dir, q) = temp_query("pin-migrate-empty");
    let mut hashes = Vec::new();
    let prev = connect_range(&q, Fk::NULL, None, 7, b"pad", &mut hashes);
    let parent = hashes[6];
    let create_fk = Fk(q.store().txs.count() + 1);
    let (mut header, mut coinbase) = coinbase_block(7, prev, Some(parent));
    coinbase.inputs[0].script_sig = b"marked-script".to_vec();
    coinbase.inputs[0].witness = vec![b"marked-witness".to_vec()];
    bind_fixture_txid(&mut coinbase);
    let mut spend = coinbase.clone();
    spend.inputs = vec![InputRecord {
        prev_txid: coinbase.tx.txid,
        parent: rbitcoin_store::InputParent::Prevout {
            create_fk,
            vout: 0,
        },
        sequence: u32::MAX,
        script_sig: vec![],
        witness: vec![],
    }];
    spend.outputs = vec![OutputRecord::unspent(49_0000_0000, vec![0x00])];
    bind_fixture_txid(&mut spend);
    header.merkle_root =
        rbitcoin_store::merkle_root_from_txids(&[coinbase.tx.txid, spend.tx.txid]);
    header.hash = rbitcoin_store::block_header_hash(
        header.version,
        &parent,
        &header.merkle_root,
        header.timestamp,
        header.bits,
        header.nonce,
    );
    q.connect_block(Height(7), &header, &[coinbase, spend])
        .unwrap();
    hashes.push(header.hash);
    let path = q.store().path().join("seqsigwit.window/7.bin");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, legacy_bin(&q, 7)).unwrap();
    q.store().sync_spend_durable(7).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    let got = rbitcoin_query::read_slots(
        &q.store().path().join("seqsigwit.keep/7.ssw"),
        &hashes[7],
        2,
        &[(0, 1)],
        Some(q.store().txs.store_secret()),
    )
    .unwrap()
    .unwrap();
    assert_eq!(got[0][0].witness, vec![b"marked-witness".to_vec()]);
    assert_eq!(got[0][0].script_sig, b"marked-script");
    let _ = std::fs::remove_dir_all(dir);
}

/// Two secret rows agree. An empty input does not vote, so this test is
/// the one that compares the two votes.
#[test]
fn seqsigwit_pin_migrates_two_secret_rows_that_agree() {
    let (dir, q) = temp_query("pin-migrate-two-secret");
    let mut hashes = Vec::new();
    let prev = connect_range(&q, Fk::NULL, None, 7, b"pad", &mut hashes);
    let parent = hashes[6];
    let create_fk = Fk(q.store().txs.count() + 1);
    let (mut header, mut coinbase) = coinbase_block(7, prev, Some(parent));
    coinbase.inputs[0].script_sig = b"row-a-script".to_vec();
    coinbase.inputs[0].witness = vec![b"row-a-witness".to_vec()];
    bind_fixture_txid(&mut coinbase);
    let mut spend = coinbase.clone();
    spend.inputs = vec![InputRecord {
        prev_txid: coinbase.tx.txid,
        parent: rbitcoin_store::InputParent::Prevout {
            create_fk,
            vout: 0,
        },
        sequence: u32::MAX,
        script_sig: b"row-b-script".to_vec(),
        witness: vec![b"row-b-witness".to_vec()],
    }];
    spend.outputs = vec![OutputRecord::unspent(49_0000_0000, vec![0x00])];
    bind_fixture_txid(&mut spend);
    header.merkle_root =
        rbitcoin_store::merkle_root_from_txids(&[coinbase.tx.txid, spend.tx.txid]);
    header.hash = rbitcoin_store::block_header_hash(
        header.version,
        &parent,
        &header.merkle_root,
        header.timestamp,
        header.bits,
        header.nonce,
    );
    q.connect_block(Height(7), &header, &[coinbase, spend])
        .unwrap();
    hashes.push(header.hash);
    let path = q.store().path().join("seqsigwit.window/7.bin");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, legacy_bin(&q, 7)).unwrap();
    q.store().sync_spend_durable(7).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    let got = rbitcoin_query::read_slots(
        &q.store().path().join("seqsigwit.keep/7.ssw"),
        &hashes[7],
        2,
        &[(1, 1)],
        Some(q.store().txs.store_secret()),
    )
    .unwrap()
    .unwrap();
    assert_eq!(got[0][0].script_sig, b"row-b-script");
    assert_eq!(got[0][0].witness, vec![b"row-b-witness".to_vec()]);
    let _ = std::fs::remove_dir_all(dir);
}

fn write_clear_legacy_bin(q: &Query, height: u32) {
    let mut raw = Vec::new();
    for fk in q.block_tx_fks(Height(height)).unwrap() {
        let (_tx, ins, _outs) = q.store().get_tx_full(fk).unwrap();
        let mut enc = Vec::new();
        rbitcoin_store::encode_seqsigwit_with_secret(&ins, &mut enc, None);
        raw.extend_from_slice(&fk.get().unwrap().to_le_bytes());
        raw.extend_from_slice(&(enc.len() as u32).to_le_bytes());
        raw.extend_from_slice(&enc);
    }
    let path = q
        .store()
        .path()
        .join(format!("seqsigwit.window/{height}.bin"));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, raw).unwrap();
}

/// A clear window whose coinbase is not a BIP34 height, with the stem
/// already cut, still serves the witness.
#[test]
fn seqsigwit_pin_migrates_a_clear_window_after_the_stem_cut() {
    let (dir, q) = temp_query("pin-migrate-clear");
    let witness: &[u8] = b"clear-window-witness";
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 8, witness, &mut hashes);
    let height = 7u32;
    write_clear_legacy_bin(&q, height);
    q.store().txs.cut_seqsigwit_stem_to_header().unwrap();
    assert_eq!(q.store().txs.seqsigwit_loc.count(), 0);
    q.persist_pruneheight(height - 1).unwrap();
    q.store().sync_spend_durable(height).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(!q.store().path().join("seqsigwit.window").exists());
    q.clear_seqsigwit_ram_window();
    let fk = q.block_tx_fks(Height(height)).unwrap()[0];
    assert_eq!(witness_of(&q, fk), vec![witness.to_vec()]);
    let _ = std::fs::remove_dir_all(dir);
}

/// A tiny query whose `store.secret` starts with zero. That is the value
/// that makes a one-byte coinbase script read the same clear and
/// secret-encoded, so a legacy-window fixture has to outgrow it.
fn temp_query_with_zero_secret(label: &str) -> (rbitcoin_query::testutil::TempDir, Query) {
    let dir = rbitcoin_query::testutil::TempDir::labeled(label).expect("create temp dir");
    drop(Query::open_or_create_tiny(dir.path()).expect("create store"));
    let mut secret = [0x5au8; 32];
    secret[0] = 0;
    std::fs::write(
        rbitcoin_store::store_secret::secret_path(dir.path()),
        secret,
    )
    .expect("write store.secret");
    let q = Query::open_or_create_tiny(dir.path()).expect("reopen store");
    assert_eq!(q.store().txs.store_secret().as_bytes()[0], 0);
    (dir, q)
}

/// The fixture coinbase script spans the secret cycle, so a clear legacy
/// window still picks the clear reading when the first secret byte is zero.
#[test]
fn seqsigwit_pin_migrates_a_clear_window_with_a_zero_first_secret_byte() {
    let (dir, q) = temp_query_with_zero_secret("pin-migrate-clear-zero");
    let witness: &[u8] = b"clear-window-witness";
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 8, witness, &mut hashes);
    let height = 7u32;
    write_clear_legacy_bin(&q, height);
    q.store().txs.cut_seqsigwit_stem_to_header().unwrap();
    assert_eq!(q.store().txs.seqsigwit_loc.count(), 0);
    q.persist_pruneheight(height - 1).unwrap();
    q.store().sync_spend_durable(height).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.store().txs.store_secret().as_bytes()[0], 0);
    assert!(!q.store().path().join("seqsigwit.window").exists());
    q.clear_seqsigwit_ram_window();
    let fk = q.block_tx_fks(Height(height)).unwrap()[0];
    assert_eq!(witness_of(&q, fk), vec![witness.to_vec()]);
}

fn write_wrong_script_legacy_bin(q: &Query, height: u32) {
    let mut raw = Vec::new();
    for fk in q.block_tx_fks(Height(height)).unwrap() {
        let (_tx, mut ins, _outs) = q.store().get_tx_full(fk).unwrap();
        ins[0].script_sig = vec![0x04, 1, 2, 3, 4];
        let mut enc = Vec::new();
        rbitcoin_store::encode_seqsigwit_with_secret(&ins, &mut enc, None);
        raw.extend_from_slice(&fk.get().unwrap().to_le_bytes());
        raw.extend_from_slice(&(enc.len() as u32).to_le_bytes());
        raw.extend_from_slice(&enc);
    }
    let path = q
        .store()
        .path()
        .join(format!("seqsigwit.window/{height}.bin"));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, raw).unwrap();
}

/// A window whose script is neither the stored coinbase nor the secret
/// encoding of it, and whose stem is already gone, is not copied.
#[test]
fn seqsigwit_pin_refuses_a_window_whose_encoding_is_unknown() {
    let (dir, q) = temp_query("pin-migrate-unknown");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 8, b"unknown-window", &mut hashes);
    let height = 7u32;
    write_wrong_script_legacy_bin(&q, height);
    q.store().txs.cut_seqsigwit_stem_to_header().unwrap();
    q.persist_pruneheight(height - 1).unwrap();
    q.store().sync_spend_durable(height).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let opened = Query::open_or_create_tiny(dir.path());
    let err = match opened {
        Ok(_) => panic!("open copied a window whose encoding is unknown"),
        Err(err) => err,
    };
    assert!(err.to_string().contains("window miss"), "{err}");
    let _ = std::fs::remove_dir_all(dir);
}

/// In-window and below-window pins use the keep file. An unpinned height stays pruned.
#[test]
fn seqsigwit_pin_serves_below_the_window_and_unpin_drops_it() {
    let (dir, q) = temp_query("pin-serve");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, b"pinned-witness", &mut hashes);
    let loc_before = q.store().txs.seqsigwit_loc.count();
    let head = q.store().path().join("tx.head");
    let head_before = std::fs::metadata(&head).ok().map(|m| m.len());
    let low = q.block_tx_fks(Height(0)).unwrap()[0];
    let high = q.block_tx_fks(Height(1)).unwrap()[0];
    let low_tx = q.get_tx(low).unwrap();
    let served = vec![q.tx_input_at_fk(low, &low_tx, 0).unwrap()];
    let (stats_h, stats_f, stats_b, stats_e) = q.seqsigwit_ram_window_stats();
    q.set_pruneheight(Some(Height(0))).unwrap();
    q.persist_seqsigwit_spill_height(Height(0), &[(low, served.as_slice())])
        .unwrap();
    q.publish_seqsigwit_pin(0, hashes[0]).unwrap();
    q.publish_seqsigwit_pin(0, hashes[0]).unwrap();
    assert_eq!(q.seqsigwit_pin_count(), 1);
    q.publish_seqsigwit_pin(1, hashes[1]).unwrap();
    assert_eq!(q.seqsigwit_pin_count(), 2);
    assert_eq!(q.seqsigwit_pin_hashes(), vec![hashes[0], hashes[1]]);
    let after = q.seqsigwit_ram_window_stats();
    assert_eq!(after.0, stats_h);
    assert_eq!(after.1, stats_f);
    assert_eq!(after.2, stats_b);
    assert_eq!(after.3, stats_e);
    assert_eq!(q.store().txs.seqsigwit_loc.count(), loc_before);
    assert_eq!(std::fs::metadata(&head).ok().map(|m| m.len()), head_before);
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, low), vec![b"pinned-witness".to_vec()]);
    assert_eq!(witness_of(&q, high), vec![b"pinned-witness".to_vec()]);
    q.require_seqsigwit_at(Height(0)).unwrap();
    assert!(q.unpin_seqsigwit_height(0).unwrap());
    assert!(!q.store().path().join("seqsigwit.keep/0.ssw").exists());
    assert!(q.store().path().join("seqsigwit.keep/1.ssw").is_file());
    let err = q.tx_input_at_fk(low, &low_tx, 0).unwrap_err();
    assert!(matches!(err, StoreError::Pruned { .. }), "{err:?}");
    assert!(!q.unpin_seqsigwit_height(0).unwrap());
    let err = q.require_seqsigwit_at(Height(0)).unwrap_err();
    assert!(matches!(err, StoreError::Pruned { .. }), "{err:?}");
    let _ = std::fs::remove_dir_all(dir);
}

/// A keep deeper than 288 still evicts the decoded cache at 288.
#[test]
fn seqsigwit_pin_depth_above_288_still_evicts_at_288() {
    let (dir, q) = temp_query("pin-ram-cap");
    q.set_prune_seqsigwit(true).unwrap();
    q.set_seqsigwit_keep_heights(576).unwrap();
    q.set_seqsigwit_ram_threshold_bytes(1 << 30).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 300, &[0x71], &mut hashes);
    let (heights, _, _, evictions) = q.seqsigwit_ram_window_stats();
    assert!(
        heights <= Query::SEQSIGWIT_KEEP_HEIGHTS as usize,
        "{heights}"
    );
    assert!(evictions > 0, "the cache must evict before the keep depth");
    let _ = std::fs::remove_dir_all(dir);
}

/// A height with no pin is not found, even when a tweak unpin would refuse it.
#[test]
fn seqsigwit_pin_missing_unpin_is_not_a_tweak_error() {
    let (dir, q) = temp_query("pin-missing-unpin");
    q.set_prune_seqsigwit(true).unwrap();
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    q.set_pruneheight(Some(Height(0))).unwrap();
    assert!(!q.seqsigwit_pin_contains(0));
    assert!(!q.unpin_seqsigwit_height(0).unwrap());
    let _ = std::fs::remove_dir_all(dir);
}

/// Every height in the tweak gap has to be pinned. One pin leaves the hole.
#[test]
fn seqsigwit_pin_covers_a_tweak_gap_only_when_every_height_is_pinned() {
    let (dir, q) = temp_query("pin-tweak-gap");
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    let n = Query::SEQSIGWIT_KEEP_HEIGHTS + 2;
    connect_range(&q, Fk::NULL, None, n, &[0x72], &mut hashes);
    let tip = n - 1;
    let drop = tip - Query::SEQSIGWIT_KEEP_HEIGHTS;
    assert_eq!(drop, 1);
    assert_eq!(q.pruneheight(), None);
    let err = q.refuse_prune_advance_past_tweaks().unwrap_err();
    assert!(err.to_string().contains("does not cover"), "{err}");
    q.publish_seqsigwit_pin(1, hashes[1]).unwrap();
    let err = q.refuse_prune_advance_past_tweaks().unwrap_err();
    assert!(err.to_string().contains("does not cover"), "{err}");
    q.publish_seqsigwit_pin(0, hashes[0]).unwrap();
    q.refuse_prune_advance_past_tweaks()
        .expect("both heights in the drop are pinned");
    q.apply_prune_seqsigwit_tip().unwrap();
    assert_eq!(q.pruneheight(), Some(Height(drop)));
    let err = q.unpin_seqsigwit_height(0).unwrap_err();
    assert!(err.to_string().contains("has not sealed"), "{err}");
    assert!(q.seqsigwit_pin_contains(0));
    assert!(q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    let _ = std::fs::remove_dir_all(dir);
}

/// A directory left in the old spill dir is not a height. Open still removes
/// the directory and finishes the migration.
#[test]
fn seqsigwit_pin_migrates_past_a_legacy_directory() {
    let (dir, q) = temp_query("pin-legacy-dir");
    let legacy = q.store().path().join("seqsigwit.window");
    std::fs::create_dir_all(legacy.join("0.bin.tmp")).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(!legacy.exists());
    drop(q);
    let _ = std::fs::remove_dir_all(dir);
}

fn plant_garbage_bin(q: &Query, height: u32) {
    let path = q
        .store()
        .path()
        .join(format!("seqsigwit.window/{height}.bin"));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"not-a-legacy-window").unwrap();
}

fn reopen_after_flush(
    dir: &rbitcoin_query::testutil::TempDir,
    q: Query,
) -> Result<Query, QueryError> {
    let tip = q.tip_height().unwrap().0;
    q.store().sync_spend_durable(tip).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    Query::open_or_create_tiny(dir.path())
}

/// Height 4 is the prune fence, not above it. The revalidate window stays
/// above genesis. Copying that garbage file would fail open.
#[test]
fn legacy_window_skips_a_file_at_the_prune_height() {
    let (dir, q) = temp_query("legacy-at-prune");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 9, b"legacy-fence", &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(8)));
    q.persist_pruneheight(4).unwrap();
    plant_garbage_bin(&q, 4);
    let q = reopen_after_flush(&dir, q).expect("a file at the fence is not copied");
    assert_eq!(q.tip_height(), Some(Height(8)));
    assert_eq!(q.pruneheight(), Some(Height(4)));
    assert!(!q.store().path().join("seqsigwit.window").exists());
    assert!(!q.store().path().join("seqsigwit.keep/4.ssw").exists());
    let _ = std::fs::remove_dir_all(dir);
}

/// The fence sits above the tip. Height 9 is above the tip and not above
/// the fence. Height 10 is the fence. Neither is a disconnected copy.
/// Garbage would fail that copy.
#[test]
fn legacy_window_skips_files_at_and_under_a_fence_above_the_tip() {
    let (dir, q) = temp_query("legacy-under-fence");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 9, b"legacy-under", &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(8)));
    q.persist_pruneheight(10).unwrap();
    plant_garbage_bin(&q, 9);
    plant_garbage_bin(&q, 10);
    let q = reopen_after_flush(&dir, q).expect("a fenced height above the tip is not copied");
    assert_eq!(q.tip_height(), Some(Height(8)));
    assert_eq!(q.pruneheight(), Some(Height(10)));
    assert!(!q.store().path().join("seqsigwit.window").exists());
    assert!(!q.store().path().join("seqsigwit.keep/9.ssw").exists());
    assert!(!q.store().path().join("seqsigwit.keep/10.ssw").exists());
    let _ = std::fs::remove_dir_all(dir);
}

/// A disconnected file strictly above the prune fence is copied. The chain
/// is tall enough that open revalidates above genesis.
#[test]
fn legacy_window_copies_a_file_above_the_tip_and_the_fence() {
    let (dir, q) = temp_query("legacy-above-fence");
    let witness: &[u8] = b"above-fence";
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 9, witness, &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(8)));
    let bin = q.store().path().join("seqsigwit.window/8.bin");
    std::fs::create_dir_all(bin.parent().unwrap()).unwrap();
    std::fs::write(&bin, legacy_bin(&q, 8)).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    std::fs::remove_file(q.store().path().join("seqsigwit.keep/8.ssw")).unwrap();
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(7)));
    // The in-memory fence is unset. The sidecar is what open reads.
    q.persist_pruneheight(1).unwrap();
    let q = reopen_after_flush(&dir, q).expect("open copies a file above the fence");
    assert_eq!(q.tip_height(), Some(Height(7)));
    assert_eq!(q.pruneheight(), Some(Height(1)));
    assert!(q.store().path().join("seqsigwit.keep/8.ssw").is_file());
    assert!(!q.store().path().join("seqsigwit.window").exists());
    let _ = std::fs::remove_dir_all(dir);
}

/// Planting a keep file for a height that is not confirmed is an error.
/// A zero hash would make every later read miss.
#[test]
fn seqsigwit_pin_persist_without_a_header_is_an_error() {
    let (dir, q) = temp_query("pin-persist-no-header");
    q.set_prune_seqsigwit(true).unwrap();
    let err = q
        .persist_seqsigwit_spill_height(Height(3), &[])
        .unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");
    assert!(!q.store().path().join("seqsigwit.keep/3.ssw").exists());
    let _ = std::fs::remove_dir_all(dir);
}

/// A file whose header hash is not the block is not served.
#[test]
fn seqsigwit_pin_wrong_header_hash_is_not_served() {
    let (dir, q) = temp_query("pin-wrong-hash");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 1, b"real-witness", &mut hashes);
    let path = q.store().path().join("seqsigwit.keep/0.ssw");
    let mut raw = std::fs::read(&path).unwrap();
    raw[24] ^= 0xff;
    std::fs::write(&path, &raw).unwrap();
    q.clear_seqsigwit_ram_window();
    let fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let tx = q.get_tx(fk).unwrap();
    let err = q.tx_input_at_fk(fk, &tx, 0).unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");
    assert!(!err.to_string().contains("real-witness"));
    let _ = std::fs::remove_dir_all(dir);
}

/// With no confirm-write channel the request does not publish. Tip mode
/// calls `publish_seqsigwit_pin` on the tip-accept thread. IBD sends the
/// same publish to the confirm-write thread and waits for it.
#[test]
fn seqsigwit_pin_request_uses_the_confirm_write_channel() {
    let (dir, q) = temp_query("pin-request-channel");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 1, &[0x41], &mut hashes);
    let hash = hashes[0];
    assert!(!q.confirm_write_attached());
    let err = q.request_seqsigwit_pin(0, hash).unwrap_err();
    assert!(matches!(err, StoreError::Cancelled(_)), "{err}");
    assert_eq!(q.seqsigwit_pin_count(), 0);
    q.publish_seqsigwit_pin(0, hash).unwrap();
    assert_eq!(q.seqsigwit_pin_count(), 1);
    let err = q.request_seqsigwit_unpin(0).unwrap_err();
    assert!(matches!(err, StoreError::Cancelled(_)), "{err}");
    assert_eq!(q.seqsigwit_pin_count(), 1);
    assert!(q.unpin_seqsigwit_height(0).unwrap());
    assert_eq!(q.seqsigwit_pin_count(), 0);

    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    q.attach_confirm_write(tx);
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| q.request_seqsigwit_pin(0, hash).unwrap());
        let msg = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("pin is a confirm-write item");
        let rbitcoin_query::ConfirmWriteMsg::Pin {
            height,
            hash: got,
            reply,
        } = msg
        else {
            panic!("pin request arrived as another confirm-write item");
        };
        assert_eq!((height, got), (0, hash));
        reply.send(q.publish_seqsigwit_pin(height, got)).unwrap();
        worker.join().unwrap();
    });
    assert_eq!(q.seqsigwit_pin_count(), 1);
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| q.request_seqsigwit_unpin(0).unwrap());
        let msg = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("unpin is a confirm-write item");
        let rbitcoin_query::ConfirmWriteMsg::Unpin { height, reply } = msg else {
            panic!("unpin request arrived as another confirm-write item");
        };
        assert_eq!(height, 0);
        reply.send(q.unpin_seqsigwit_height(height)).unwrap();
        assert!(worker.join().unwrap());
    });
    assert_eq!(q.seqsigwit_pin_count(), 0);
    q.detach_confirm_write();
    let _ = std::fs::remove_dir_all(dir);
}

/// Two overflow rows at slots k and k+1. A repeated slot stays corrupt.
#[test]
fn seqsigwit_pin_consecutive_overflow_slots_roundtrip() {
    let (dir, q) = temp_query("pin-ovf-pair");
    let mut first = encoded_coinbase(&q, b"ovf-a");
    let mut second = encoded_coinbase(&q, b"ovf-b");
    let overflow = 512 * 1024;
    first.resize(overflow, 0);
    second.resize(overflow, 0);
    let hash = [0x55u8; 32];
    let image = rbitcoin_query::build_image(&hash, &[first, second]).unwrap();
    assert_eq!(u32::from_le_bytes(image[12..16].try_into().unwrap()), 2);
    let path = write_image(q.store().path(), "ovf-pair.ssw", &image);
    let secret = q.store().txs.store_secret();
    let got = rbitcoin_query::read_slots(&path, &hash, 2, &[(0, 1), (1, 1)], Some(secret))
        .unwrap()
        .unwrap();
    assert_eq!(got[0][0].witness, vec![b"ovf-a".to_vec()]);
    assert_eq!(got[1][0].witness, vec![b"ovf-b".to_vec()]);

    let mut dup = image;
    let row1 = 64 + 2 * 2 + 12;
    dup[row1..row1 + 8].copy_from_slice(&0u64.to_le_bytes());
    std::fs::write(&path, &dup).unwrap();
    let err = rbitcoin_query::read_slots(&path, &hash, 2, &[(0, 1)], Some(secret)).unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");
    let _ = std::fs::remove_dir_all(dir);
}

/// A torn file or a header for another block is not a pin. The sidecar stays.
#[test]
fn seqsigwit_pin_publish_refuses_a_bad_keep_header() {
    let (dir, q) = temp_query("pin-publish-header");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 1, b"publish-header", &mut hashes);
    let path = q.store().path().join("seqsigwit.keep/0.ssw");
    let original = std::fs::read(&path).unwrap();
    let pins_path = q.store().path().join("seqsigwit.pins");
    assert!(!pins_path.exists());

    let mut torn = original.clone();
    torn.truncate(32);
    std::fs::write(&path, &torn).unwrap();
    let err = q.publish_seqsigwit_pin(0, hashes[0]).unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");
    assert!(!pins_path.exists());
    assert_eq!(q.seqsigwit_pin_count(), 0);

    let mut wrong = original.clone();
    wrong[24] ^= 0xff;
    std::fs::write(&path, &wrong).unwrap();
    let err = q.publish_seqsigwit_pin(0, hashes[0]).unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");
    assert!(!pins_path.exists());

    std::fs::write(&path, &original).unwrap();
    q.publish_seqsigwit_pin(0, hashes[0]).unwrap();
    assert_eq!(q.seqsigwit_pin_count(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

/// The header-read hook is this thread. Another thread can still read that height.
#[test]
fn seqsigwit_pin_header_read_hook_stays_on_one_thread() {
    struct Clear;
    impl Drop for Clear {
        fn drop(&mut self) {
            Query::fail_header_reads_at_height(None);
        }
    }
    let _clear = Clear;
    let (dir, q) = temp_query("pin-header-hook-thread");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 1, b"hook", &mut hashes);
    Query::fail_header_reads_at_height(Some(0));
    let err = q.header_at_height(Height(0)).unwrap_err();
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    std::thread::scope(|scope| {
        scope.spawn(|| {
            q.header_at_height(Height(0))
                .expect("another thread still reads the header");
        });
    });
    Query::fail_header_reads_at_height(None);
    q.header_at_height(Height(0)).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// A header read error at open is not a stale pin. The sweep must not run.
#[test]
fn seqsigwit_pin_open_keeps_a_pin_when_the_header_read_fails() {
    struct ClearHeaderFail;
    impl Drop for ClearHeaderFail {
        fn drop(&mut self) {
            Query::fail_header_reads_at_height(None);
        }
    }

    let (dir, q) = temp_query("pin-open-header-io");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 8, b"open-pin", &mut hashes);
    q.publish_seqsigwit_pin(0, hashes[0]).unwrap();
    q.set_pruneheight(Some(Height(0))).unwrap();
    let root = q.store().path().to_path_buf();
    let pins_path = root.join("seqsigwit.pins");
    let keep = root.join("seqsigwit.keep/0.ssw");
    assert!(keep.is_file());
    let pins_before = std::fs::read(&pins_path).unwrap();
    let tip = q.tip_height().unwrap().0;
    q.store().sync_spend_durable(tip).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);

    let _clear = ClearHeaderFail;
    Query::fail_header_reads_at_height(Some(0));
    let opened = Query::open_or_create_tiny(dir.path());
    Query::fail_header_reads_at_height(None);
    let err = match opened {
        Ok(_) => panic!("open treated the header read error as a stale pin"),
        Err(err) => err,
    };
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    assert_eq!(std::fs::read(&pins_path).unwrap(), pins_before);
    assert!(keep.is_file());

    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(q.seqsigwit_pin_contains(0));
    assert!(keep.is_file());
    let _ = std::fs::remove_dir_all(dir);
}

/// An overflow stride past the body is corrupt before any body allocation.
#[test]
fn seqsigwit_pin_overflow_stride_past_the_body_is_corrupt() {
    let (dir, q) = temp_query("pin-ovf-stride");
    let mut payload = encoded_coinbase(&q, b"ovf-bound");
    payload.resize(512 * 1024, 0);
    let hash = [0x66u8; 32];
    let mut image = rbitcoin_query::build_image(&hash, &[payload]).unwrap();
    assert_eq!(u32::from_le_bytes(image[12..16].try_into().unwrap()), 1);
    let body_len = u64::from_le_bytes(image[16..24].try_into().unwrap());
    let strides_at = 64 + 2 + 8;
    let too_far = u32::try_from(body_len / 8).unwrap() + 1;
    image[strides_at..strides_at + 4].copy_from_slice(&too_far.to_le_bytes());
    let path = write_image(q.store().path(), "ovf-stride.ssw", &image);
    let secret = q.store().txs.store_secret();
    rbitcoin_query::arm_retained_read_trace();
    let err = rbitcoin_query::read_slots(&path, &hash, 1, &[(0, 1)], Some(secret)).unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");
    assert!(rbitcoin_query::take_retained_body_preads().is_empty());

    image[strides_at..strides_at + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    std::fs::write(&path, &image).unwrap();
    rbitcoin_query::arm_retained_read_trace();
    let err = rbitcoin_query::read_slots(&path, &hash, 1, &[(0, 1)], Some(secret)).unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");
    assert!(rbitcoin_query::take_retained_body_preads().is_empty());
    let _ = std::fs::remove_dir_all(dir);
}

/// Prune is off, so availability does not touch the height fence.
#[test]
fn seqsigwit_pin_unpruned_availability_skips_the_height_fence() {
    let (dir, q) = temp_query("pin-avail-unpruned");
    assert!(q.pruneheight().is_none());
    assert!(q.seqsigwit_available(Fk::NULL).unwrap());
    let _ = std::fs::remove_dir_all(dir);
}

/// A pin does not let a reorg pass the prune height.
#[test]
fn seqsigwit_pin_does_not_disconnect_at_or_below_the_prune_height() {
    let (dir, q) = temp_query("pin-disconnect-prune");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, b"pinned-reorg", &mut hashes);
    let tip = q.tip_height().unwrap();
    let fk = q.block_tx_fks(tip).unwrap()[0];
    let tx = q.get_tx(fk).unwrap();
    let served = vec![q.tx_input_at_fk(fk, &tx, 0).unwrap()];
    q.set_pruneheight(Some(tip)).unwrap();
    q.persist_seqsigwit_spill_height(tip, &[(fk, served.as_slice())])
        .unwrap();
    q.publish_seqsigwit_pin(tip.0, hashes[tip.0 as usize]).unwrap();
    let err = q.disconnect_tip().unwrap_err();
    assert!(matches!(err, StoreError::Pruned { height } if height == tip.0), "{err:?}");
    assert_eq!(q.tip_height(), Some(tip));
    assert!(q.seqsigwit_pin_contains(tip.0));
    assert!(q.store().path().join(format!("seqsigwit.keep/{}.ssw", tip.0)).is_file());
    let _ = std::fs::remove_dir_all(dir);
}

/// A failed pin sidecar during disconnect still leaves the seal at the new tip.
#[test]
fn seqsigwit_pin_disconnect_shrinks_the_seal_when_the_sidecar_rename_fails() {
    let (dir, q) = temp_query("pin-disconnect-seal");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, b"disconnect-pin", &mut hashes);
    let tip = q.tip_height().unwrap();
    assert_eq!(q.sealed_tip.get(), Some(tip));
    q.publish_seqsigwit_pin(tip.0, hashes[tip.0 as usize]).unwrap();
    let fk = q.block_tx_fks(tip).unwrap()[0];
    let pins = q.store().path().join("seqsigwit.pins");
    std::fs::remove_file(&pins).unwrap();
    std::fs::create_dir(&pins).unwrap();
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(tip.0 - 1)));
    assert_eq!(q.sealed_tip.get(), q.tip_height());
    assert!(q.was_disconnected(&hashes[tip.0 as usize]));
    assert!(!q.store().is_confirmed_strong(fk).unwrap());
    assert!(
        !q.seqsigwit_pin_contains(tip.0),
        "a disconnected pin stays listed after the sidecar write fails"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// The live pin is gone once the tip shrinks, before the later disconnect
/// steps. A sidecar write that then fails still leaves that map clear.
#[cfg(debug_assertions)]
#[test]
fn seqsigwit_pin_drops_when_the_tip_shrinks() {
    let (dir, q) = temp_query("pin-drop-early");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, b"drop-early", &mut hashes);
    let tip = q.tip_height().unwrap();
    q.publish_seqsigwit_pin(tip.0, hashes[tip.0 as usize]).unwrap();
    let lost = tip.0;
    rbitcoin_query::set_sh_rebuild_hook_for_test(Some(Box::new(move |stage, q| {
        if stage == "before_unstrong" {
            assert!(
                !q.seqsigwit_pin_contains(lost),
                "pin still listed after the tip moved"
            );
            let pins = q.store().path().join("seqsigwit.pins");
            std::fs::remove_file(&pins).unwrap();
            std::fs::create_dir(&pins).unwrap();
        }
        Ok(())
    })));
    q.disconnect_tip().unwrap();
    rbitcoin_query::set_sh_rebuild_hook_for_test(None);
    assert!(!q.seqsigwit_pin_contains(lost));
    let _ = std::fs::remove_dir_all(dir);
}

/// A failed sidecar write forgets the live pin and leaves the old file.
/// Reconnecting that block and pruning it must not revive the pin over a
/// deleted keep file.
#[test]
fn seqsigwit_pin_stale_sidecar_does_not_fail_open_after_reconnect() {
    let (dir, q) = temp_query("pin-stale-sidecar");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, b"stale-pin", &mut hashes);
    let lost = q.tip_height().unwrap();
    let hash = hashes[lost.0 as usize];
    q.publish_seqsigwit_pin(lost.0, hash).unwrap();
    let pins = q.store().path().join("seqsigwit.pins");
    let saved = std::fs::read(&pins).unwrap();
    std::fs::remove_file(&pins).unwrap();
    std::fs::create_dir(&pins).unwrap();
    q.disconnect_tip().unwrap();
    assert!(!q.seqsigwit_pin_contains(lost.0));
    std::fs::remove_dir_all(&pins).unwrap();
    std::fs::write(&pins, &saved).unwrap();
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 1, b"stale-pin", &mut hashes);
    assert_eq!(hashes[lost.0 as usize], hash);
    assert_eq!(q.tip_height(), Some(lost));
    assert!(!q.seqsigwit_pin_contains(lost.0));
    q.set_pruneheight(Some(lost)).unwrap();
    let rewritten = std::fs::read(&pins).unwrap();
    assert_ne!(
        rewritten, saved,
        "prune left the disconnected pin in the sidecar"
    );
    assert!(
        !q.store()
            .path()
            .join(format!("seqsigwit.keep/{}.ssw", lost.0))
            .exists()
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// A tip shrink that lowers the chain and then fails still drops the pin.
#[cfg(debug_assertions)]
#[test]
fn seqsigwit_pin_drops_when_the_tip_shrink_flush_fails() {
    let (dir, q) = temp_query("pin-shrink-flush");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, b"shrink-flush", &mut hashes);
    let tip = q.tip_height().unwrap();
    q.publish_seqsigwit_pin(tip.0, hashes[tip.0 as usize])
        .unwrap();
    rbitcoin_store::io_handle::arm_fail_flush(q.store().confirmed.arr.file.io_handle(), 1);
    let err = q.disconnect_tip().unwrap_err();
    assert_ne!(q.tip_height(), Some(tip), "{err}");
    assert!(
        !q.seqsigwit_pin_contains(tip.0),
        "pin listed after the tip moved: {err}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// The sidecar rename lands, then the directory sync fails. RAM still has
/// the pin, and the next flush writes that map back over the file.
#[cfg(debug_assertions)]
#[test]
fn seqsigwit_pin_dir_sync_failure_rewrites_the_sidecar_from_ram() {
    let (dir, q) = temp_query("pin-dir-sync");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, b"dir-sync-pin", &mut hashes);
    q.publish_seqsigwit_pin(0, hashes[0]).unwrap();
    q.set_pruneheight(Some(Height(0))).unwrap();
    let pins = q.store().path().join("seqsigwit.pins");
    let saved = std::fs::read(&pins).unwrap();
    rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(1);
    let err = q.unpin_seqsigwit_height(0).unwrap_err();
    rbitcoin_store::io_handle::disarm_thread_writes();
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    assert!(q.seqsigwit_pin_contains(0));
    assert_ne!(
        std::fs::read(&pins).unwrap(),
        saved,
        "the rename should already have dropped the pin"
    );
    q.flush_for_shutdown().unwrap();
    assert_eq!(
        std::fs::read(&pins).unwrap(),
        saved,
        "a directory sync failure left the pin out of the sidecar"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Unlink fails and the rollback write fails. The live pin stays, and the
/// next flush puts it back in the sidecar.
#[cfg(debug_assertions)]
#[test]
fn seqsigwit_pin_rollback_failure_keeps_the_sidecar_pin() {
    let (dir, q) = temp_query("pin-rollback-dirty");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, b"rollback-pin", &mut hashes);
    q.publish_seqsigwit_pin(0, hashes[0]).unwrap();
    q.set_pruneheight(Some(Height(0))).unwrap();
    let pins = q.store().path().join("seqsigwit.pins");
    let saved = std::fs::read(&pins).unwrap();
    let keep = q.store().path().join("seqsigwit.keep/0.ssw");
    std::fs::remove_file(&keep).unwrap();
    std::fs::create_dir(&keep).unwrap();
    rbitcoin_query::set_seqsigwit_pin_rollback_hook_for_test(Some(|q| {
        let tmp = q.store().path().join("seqsigwit.pins.tmp");
        std::fs::create_dir(&tmp).unwrap();
    }));
    let err = q.unpin_seqsigwit_height(0).unwrap_err();
    rbitcoin_query::set_seqsigwit_pin_rollback_hook_for_test(None);
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    assert!(q.seqsigwit_pin_contains(0));
    let tmp = q.store().path().join("seqsigwit.pins.tmp");
    std::fs::remove_dir_all(&tmp).unwrap();
    q.flush_for_shutdown().unwrap();
    assert_eq!(
        std::fs::read(&pins).unwrap(),
        saved,
        "a failed rollback left the pin out of the sidecar"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Unpin between the retention check and the keep open is absence, not damage.
/// A missing file at a height that is still pinned stays corrupt.
#[cfg(debug_assertions)]
#[test]
fn seqsigwit_pin_spill_read_after_unpin_is_absent() {
    let (dir, q) = temp_query("pin-spill-race");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, b"race-witness", &mut hashes);
    q.set_prune_seqsigwit(true).unwrap();
    let low = q.block_tx_fks(Height(0)).unwrap()[0];
    let tx = q.get_tx(low).unwrap();
    q.publish_seqsigwit_pin(0, hashes[0]).unwrap();
    q.set_pruneheight(Some(Height(0))).unwrap();
    q.clear_seqsigwit_ram_window();
    let path = q.store().path().join("seqsigwit.keep/0.ssw");
    let ins = q
        .seqsigwit_spill_inputs_with_count(low, tx.input_count)
        .unwrap()
        .expect("pinned keep row");
    std::fs::remove_file(&path).unwrap();
    let err = q
        .seqsigwit_spill_inputs_with_count(low, tx.input_count)
        .unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");
    q.persist_seqsigwit_spill_height(Height(0), &[(low, ins.as_slice())])
        .unwrap();
    rbitcoin_query::set_seqsigwit_spill_read_hook_for_test(Some(|q| {
        assert!(q.unpin_seqsigwit_height(0).unwrap());
    }));
    let got = q.seqsigwit_spill_inputs_with_count(low, tx.input_count);
    rbitcoin_query::set_seqsigwit_spill_read_hook_for_test(None);
    assert!(got.unwrap().is_none(), "unpin during the read is still retained data");
    assert!(!q.seqsigwit_pin_contains(0));
    assert!(!path.exists());
    let _ = std::fs::remove_dir_all(dir);
}

/// A prune watermark does not cut `seqsigwit.body`. A height above it is
/// still that stem. A height at the watermark is pruned.
#[test]
fn seqsigwit_pin_watermark_above_the_prune_height_reads_the_stem() {
    let (dir, q) = temp_query("pin-watermark-stem");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, &[0x71], &mut hashes);
    q.set_pruneheight(Some(Height(0))).unwrap();
    assert!(!q.store().prune_seqsigwit_mode());
    q.clear_seqsigwit_ram_window();
    let dropped = q.block_tx_fks(Height(0)).unwrap()[0];
    let dropped_tx = q.get_tx(dropped).unwrap();
    let err = q.tx_input_at_fk(dropped, &dropped_tx, 0).unwrap_err();
    assert!(
        matches!(err, StoreError::Pruned { height: 0 }),
        "{err}"
    );
    let kept = q.block_tx_fks(Height(1)).unwrap()[0];
    assert_eq!(witness_of(&q, kept), vec![vec![0x71]]);
    let _ = std::fs::remove_dir_all(dir);
}
