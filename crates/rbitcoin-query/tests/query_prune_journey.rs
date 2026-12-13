/// A coinbase script longer than the 32-byte secret cycle and not a BIP34
/// height. A clear legacy window and a secret-encoded one then differ at
/// every secret byte, so the migration's txid vote can separate them. A
/// one-byte script does not: `store.secret[0] == 0` makes both readings
/// match and leaves the witness length as the only difference.
fn fixture_coinbase_script_sig(h: u32) -> Vec<u8> {
    let mut script = vec![0x00, 0x04]; // OP_0, then a four-byte height tag
    script.extend_from_slice(&h.to_le_bytes());
    script.extend_from_slice(b"/rbitcoin-query-fixture/");
    script.resize(40, 0);
    script
}

fn connect_range(
    q: &Query,
    mut prev: Fk,
    mut parent_hash: Option<[u8; 32]>,
    n: u32,
    witness: &[u8],
    hashes: &mut Vec<[u8; 32]>,
) -> Fk {
    let start = hashes.len() as u32;
    for h in start..start + n {
        let (mut header, mut ta) = coinbase_block(h, prev, parent_hash);
        ta.inputs[0].script_sig = fixture_coinbase_script_sig(h);
        if !witness.is_empty() {
            ta.inputs[0].witness = vec![witness.to_vec()];
        }
        bind_fixture_txid(&mut ta);
        // One coinbase: the merkle root is that txid. The fixture's stand-in
        // root fails tip revalidate and drops the height the spill is keyed by.
        if h > 0 {
            header.merkle_root = ta.tx.txid;
            let ph = parent_hash.expect("parent hash");
            header.hash = rbitcoin_store::block_header_hash(
                header.version,
                &ph,
                &header.merkle_root,
                header.timestamp,
                header.bits,
                header.nonce,
            );
        }
        parent_hash = Some(header.hash);
        hashes.push(header.hash);
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
    }
    prev
}

fn witness_of(q: &Query, fk: Fk) -> Vec<Vec<u8>> {
    let tx = q.get_tx(fk).unwrap();
    q.tx_input_at_fk(fk, &tx, 0).unwrap().witness
}

/// The store records this id, and a later connect checks it against the
/// hash of the wire transaction. A height-shaped stand-in fails that check.
fn bind_fixture_txid(ta: &mut TxApply) {
    ta.tx.txid = rbitcoin_query::testutil::tx_apply_to_tx(ta)
        .compute_txid()
        .to_byte_array();
}

fn resume(q: &Query, hashes: &mut Vec<[u8; 32]>) -> (Fk, [u8; 32]) {
    let tip = q.tip_height().unwrap().0;
    hashes.truncate(tip as usize + 1);
    let prev = q.tip_header_fk().unwrap().unwrap();
    (prev, hashes[tip as usize])
}

fn prune_life_window(q: Query, dir: &rbitcoin_query::testutil::TempDir, hashes: &mut Vec<[u8; 32]>) -> Query {
    connect_range(&q, Fk::NULL, None, 300, &[0x55; 72], hashes);
    let tip_fk = q.block_tx_fks(Height(299)).unwrap()[0];
    q.set_prune_seqsigwit(true).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    assert_eq!(witness_of(&q, tip_fk).len(), 1);
    // The synthetic genesis hash is not a header hash. A tip marker keeps
    // reopen on the default window; a missing marker walks from genesis.
    q.store()
        .sync_spend_durable(q.tip_height().unwrap().0)
        .unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(witness_of(&q, tip_fk).len(), 1);
    assert!(q.prune_seqsigwit());
    let (prev, parent) = resume(&q, hashes);
    q.set_ibd_mode(true);
    q.set_seqsigwit_ram_threshold_bytes(1 << 30).unwrap();
    connect_range(&q, prev, Some(parent), 320, &[0x44; 96], hashes);
    let (heights, fks, _, evictions) = q.seqsigwit_ram_window_stats();
    assert!(heights <= Query::SEQSIGWIT_KEEP_HEIGHTS as usize);
    assert!(fks <= Query::SEQSIGWIT_KEEP_HEIGHTS as usize);
    assert!(evictions > 0, "old heights must be evicted");
    let (parent_prev, parent_hash) = resume(&q, hashes);
    connect_range(&q, parent_prev, Some(parent_hash), 1, &[0x22; 16], hashes);
    let after = q.seqsigwit_ram_window_stats().1;
    assert!(after <= Query::SEQSIGWIT_KEEP_HEIGHTS as usize);
    q.disconnect_tip().unwrap();
    hashes.pop();
    assert!(q.seqsigwit_ram_window_stats().1 < after);
    connect_range(&q, parent_prev, Some(parent_hash), 1, &[0x33; 16], hashes);
    assert_eq!(q.seqsigwit_ram_window_stats().1, after);
    q
}

fn prune_life_thresholds(q: &Query, dir: &rbitcoin_query::testutil::TempDir, hashes: &mut Vec<[u8; 32]>) {
    let (prev, parent) = resume(q, hashes);
    q.set_seqsigwit_ram_threshold_bytes(80).unwrap();
    connect_range(q, prev, Some(parent), 8, &[0x77; 128], hashes);
    let (_heights, _fks, bytes, evictions) = q.seqsigwit_ram_window_stats();
    assert!(bytes <= 80, "bytes={bytes}");
    assert!(evictions > 0);
    let (prev, parent) = resume(q, hashes);
    q.set_seqsigwit_ram_threshold_bytes(0).unwrap();
    let tiny_h = hashes.len() as u32;
    connect_range(q, prev, Some(parent), 1, &[0x11], hashes);
    let (heights, fks, bytes, _) = q.seqsigwit_ram_window_stats();
    assert_eq!(heights, 0, "threshold 0 keeps no RAM heights");
    assert_eq!(fks, 0);
    assert_eq!(bytes, 0);
    let tiny = q.block_tx_fks(Height(tiny_h)).unwrap()[0];
    assert_eq!(witness_of(q, tiny), vec![vec![0x11]]);
    let spill = q.store.path().join(format!("seqsigwit.keep/{tiny_h}.ssw"));
    assert!(spill.is_file());
    #[cfg(unix)]
    {
        let outside = dir.path().join("outside.bin");
        std::fs::rename(&spill, &outside).unwrap();
        std::os::unix::fs::symlink(&outside, &spill).unwrap();
        q.clear_seqsigwit_ram_window();
        let tx = q.get_tx(tiny).unwrap();
        let err = q.tx_input_at_fk(tiny, &tx, 0).unwrap_err();
        assert!(
            matches!(err, StoreError::Corrupt(msg) if msg.contains("escaped")),
            "{err}"
        );
    }
    let _ = dir;
}

fn prune_life_watermark(q: Query, dir: &rbitcoin_query::testutil::TempDir, hashes: &mut Vec<[u8; 32]>) {
    let (prev, parent) = resume(&q, hashes);
    q.set_seqsigwit_ram_threshold_bytes(1 << 20).unwrap();
    let ram_h = hashes.len() as u32;
    connect_range(&q, prev, Some(parent), 1, &[0x11, 0x22], hashes);
    assert_eq!(q.seqsigwit_ram_window_stats().1, 1);
    let ram_fk = q.block_tx_fks(Height(ram_h)).unwrap()[0];
    assert_eq!(witness_of(&q, ram_fk), vec![vec![0x11, 0x22]]);
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, ram_fk), vec![vec![0x11, 0x22]]);
    let (prev, parent) = resume(&q, hashes);
    q.set_seqsigwit_ram_threshold_bytes(0).unwrap();
    let fall = hashes.len() as u32;
    let prev = connect_range(&q, prev, Some(parent), 2, &[0xab, 0xcd], hashes);
    let window = q.store.path().join("seqsigwit.keep");
    assert!(window.join(format!("{fall}.ssw")).is_file());
    assert!(window.join(format!("{}.ssw", fall + 1)).is_file());
    q.set_pruneheight(Some(Height(fall))).unwrap();
    assert!(!window.join(format!("{fall}.ssw")).exists());
    let kept = q
        .reconstruct_archived_block(&hashes[(fall + 1) as usize])
        .unwrap()
        .unwrap();
    assert_eq!(kept.txdata.len(), 1);
    q.set_pruneheight(Some(Height(fall + 1))).unwrap();
    assert!(!window.join(format!("{}.ssw", fall + 1)).exists());
    std::fs::write(window.join("0.ssw"), b"orphan").unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.pruneheight(), Some(Height(fall + 1)));
    assert!(!window.join("0.ssw").exists());
    let err = q.disconnect_tip().unwrap_err();
    assert!(matches!(err, StoreError::Pruned { .. }), "{err:?}");
    let err = q.set_prune_seqsigwit(false).unwrap_err().to_string();
    assert!(err.contains("refusing to disable prune-seqsigwit"), "{err}");
    let err = q.reconstruct_archived_block(&hashes[0]).unwrap_err();
    assert!(matches!(err, StoreError::Pruned { height: 0 }), "{err:?}");
    let err = q.reconstruct_block_at_height(Height(0)).unwrap_err();
    assert!(matches!(err, StoreError::Pruned { height: 0 }), "{err:?}");
    let _ = (prev, std::fs::remove_dir_all(dir));
}

fn assert_witness_stem_unwritten(q: &Query, body_len: u64) {
    let path = q.store().path().join("seqsigwit.body");
    assert_eq!(std::fs::metadata(&path).unwrap().len(), body_len);
    assert_eq!(
        q.store().txs.seqsigwit.body_logical_len(),
        rbitcoin_store::file::FILE_HEADER_LEN as u64
    );
    assert_eq!(q.store().txs.seqsigwit_loc.count(), 0);
    assert_eq!(q.store().txs.input.count(), q.store().txs.count());
    assert!(q.store().txs.count() > Query::SEQSIGWIT_KEEP_HEIGHTS as u64);
}

/// Prune from an empty store. Confirm keeps the witness stem at the size
/// `create` left (header plus slack) and serves the keep window from spill files.
#[test]
fn pruned_from_genesis_does_not_grow_seqsigwit_body() {
    let (dir, q) = temp_query("prune-from-genesis");
    q.set_prune_seqsigwit(true).unwrap();
    let body = q.store().path().join("seqsigwit.body");
    let body_len = std::fs::metadata(&body).unwrap().len();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 300, &[0x55], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    let ph = q.pruneheight().unwrap().0;
    assert_eq!(ph, tip - Query::SEQSIGWIT_KEEP_HEIGHTS);
    assert_witness_stem_unwritten(&q, body_len);
    for h in (ph + 1)..=tip {
        let block = q.reconstruct_block_at_height(Height(h)).unwrap();
        assert_eq!(
            block.txdata[0].input[0].witness.to_vec(),
            vec![vec![0x55]]
        );
        assert!(q
            .store()
            .path()
            .join(format!("seqsigwit.keep/{h}.ssw"))
            .is_file());
    }
    let err = q.reconstruct_block_at_height(Height(ph)).unwrap_err();
    assert!(matches!(err, StoreError::Pruned { height } if height == ph), "{err:?}");
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_witness_stem_unwritten(&q, body_len);
    let block = q.reconstruct_block_at_height(Height(tip)).unwrap();
    assert_eq!(
        block.txdata[0].input[0].witness.to_vec(),
        vec![vec![0x55]]
    );
    let _ = std::fs::remove_dir_all(dir);
}

fn assert_witness_stem_cut(q: &Query) {
    let header = rbitcoin_store::file::FILE_HEADER_LEN as u64;
    for name in ["seqsigwit.body", "seqsigwit.loc"] {
        let len = std::fs::metadata(q.store().path().join(name)).unwrap().len();
        assert_eq!(len, header, "{name}");
    }
    assert_eq!(q.store().txs.seqsigwit_loc.count(), 0);
    assert_eq!(
        q.store().txs.seqsigwit.body_logical_len(),
        header
    );
}

/// The prune sidecar can land before the stem cut. Reopen must not finish
/// that cut at the 288 default when the operator's depth is wider than the tip.
#[test]
fn reopen_before_keep_is_set_does_not_cut_a_wider_window() {
    let (dir, q) = temp_query("prune-keep-reopen");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 300, &[0x51], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    assert!((Query::SEQSIGWIT_KEEP_HEIGHTS..400).contains(&tip), "{tip}");
    q.persist_pruneheight(u32::MAX).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);

    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(q.prune_seqsigwit());
    assert_eq!(q.pruneheight(), None);
    let body = std::fs::metadata(q.store().path().join("seqsigwit.body"))
        .unwrap()
        .len();
    assert!(
        body > rbitcoin_store::file::FILE_HEADER_LEN as u64,
        "open cut the stem before the keep depth was set"
    );
    q.set_seqsigwit_keep_heights(400).unwrap();
    let still = std::fs::metadata(q.store().path().join("seqsigwit.body"))
        .unwrap()
        .len();
    assert!(
        still > rbitcoin_store::file::FILE_HEADER_LEN as u64,
        "setting the depth cut the stem before prune startup accepted the run"
    );
    q.set_prune_seqsigwit(true).unwrap();
    assert_witness_stem_cut(&q);
    assert_eq!(q.pruneheight(), None);
    let genesis = q.block_tx_fks(Height(0)).unwrap()[0];
    assert_eq!(witness_of(&q, genesis), vec![vec![0x51]]);
    let _ = std::fs::remove_dir_all(dir);
}

/// A crash can persist a wide prune watermark before the keep-window copy
/// finishes. The stem is still the archive. Open must leave it. The next
/// start's keep chooses the copy, and a smaller keep must finish it.
#[test]
fn interrupted_keep_watermark_restarts_smaller() {
    let (dir, q) = temp_query("prune-interrupted-wide");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 300, &[0x52], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    assert!(tip > Query::SEQSIGWIT_KEEP_HEIGHTS, "{tip}");
    let body_path = q.store().path().join("seqsigwit.body");
    let body_before = std::fs::metadata(&body_path).unwrap().len();
    let header = rbitcoin_store::file::FILE_HEADER_LEN as u64;
    assert!(body_before > header);
    q.persist_pruneheight(0).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);

    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    let body = std::fs::metadata(q.store().path().join("seqsigwit.body"))
        .unwrap()
        .len();
    assert_eq!(
        body, body_before,
        "open copied the persisted window and cut the stem"
    );
    q.set_seqsigwit_keep_heights(Query::SEQSIGWIT_KEEP_HEIGHTS)
        .unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    let ph = tip - Query::SEQSIGWIT_KEEP_HEIGHTS;
    assert_eq!(q.pruneheight(), Some(Height(ph)));
    assert_witness_stem_cut(&q);
    assert!(
        !q.store()
            .path()
            .join("seqsigwit.keep/1.ssw")
            .exists(),
        "the restart copied the wide window"
    );
    let err = q.reconstruct_block_at_height(Height(ph)).unwrap_err();
    assert!(
        matches!(err, StoreError::Pruned { height } if height == ph),
        "{err:?}"
    );
    let kept = q.reconstruct_block_at_height(Height(ph + 1)).unwrap();
    assert_eq!(
        kept.txdata[0].input[0].witness.to_vec(),
        vec![vec![0x52]]
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// An interrupted watermark already at the floor is not lowered when a
/// later start asks for a wider keep. The stem is still readable.
#[test]
fn interrupted_keep_watermark_does_not_widen() {
    let (dir, q) = temp_query("prune-interrupted-narrow");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 300, &[0x53], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    let ph = tip - Query::SEQSIGWIT_KEEP_HEIGHTS;
    let wider = Query::SEQSIGWIT_KEEP_HEIGHTS + 2;
    assert!(tip >= wider, "{tip}");
    let body_before = std::fs::metadata(q.store().path().join("seqsigwit.body"))
        .unwrap()
        .len();
    q.persist_pruneheight(ph).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);

    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    let body = std::fs::metadata(q.store().path().join("seqsigwit.body"))
        .unwrap()
        .len();
    assert_eq!(body, body_before, "open cut an interrupted stem");
    q.set_seqsigwit_keep_heights(wider).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(q.pruneheight(), Some(Height(ph)));
    assert_witness_stem_cut(&q);
    let would_keep = tip - wider + 1;
    assert!(would_keep < ph + 1, "{would_keep} {ph}");
    assert!(
        !q.store()
            .path()
            .join(format!("seqsigwit.keep/{would_keep}.ssw"))
            .exists(),
        "a wider keep resurrected a height below the watermark"
    );
    let err = q.reconstruct_block_at_height(Height(ph)).unwrap_err();
    assert!(
        matches!(err, StoreError::Pruned { height } if height == ph),
        "{err:?}"
    );
    let kept = q.reconstruct_block_at_height(Height(ph + 1)).unwrap();
    assert_eq!(
        kept.txdata[0].input[0].witness.to_vec(),
        vec![vec![0x53]]
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// The watermark from a narrower keep is already on disk and the stem is
/// still the archive. A later start with tweaks and a wider keep must
/// refuse before the cut. The wider keep's predicted height is below the
/// watermark, and the index only covers that prediction.
#[test]
fn wider_keep_refuses_tweaks_when_the_watermark_is_higher() {
    let (dir, q) = temp_query("prune-wider-tweak-floor");
    let mut hashes = Vec::new();
    let n = Query::SEQSIGWIT_KEEP_HEIGHTS + 3;
    connect_range(&q, Fk::NULL, None, n, &[0x54], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    let disk_ph = tip - Query::SEQSIGWIT_KEEP_HEIGHTS;
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    for h in 0..disk_ph {
        let header = q.header_at_height(Height(h)).unwrap().unwrap().0;
        q.put_sp_tweaks_block(Height(h), header, &[Some([0x02; 33])])
            .unwrap();
    }
    assert_eq!(q.tweak_index_next(), Some(disk_ph));
    let body_before = std::fs::metadata(q.store().path().join("seqsigwit.body"))
        .unwrap()
        .len();
    q.persist_pruneheight(disk_ph).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);

    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    let body = std::fs::metadata(q.store().path().join("seqsigwit.body"))
        .unwrap()
        .len();
    assert_eq!(body, body_before, "open cut an interrupted stem");
    let wider = Query::SEQSIGWIT_KEEP_HEIGHTS + 1;
    q.set_seqsigwit_keep_heights(wider).unwrap();
    let predicted = tip - wider;
    assert!(predicted < disk_ph, "{predicted} {disk_ph}");
    let err = q
        .refuse_adding_prune_with_tweaks(Height(0))
        .unwrap_err();
    assert!(err.to_string().contains("does not cover"), "{err}");
    assert!(
        !err.to_string().contains("wider"),
        "a wider keep cannot lower the watermark already on disk: {err}"
    );
    let after = std::fs::metadata(q.store().path().join("seqsigwit.body"))
        .unwrap()
        .len();
    assert_eq!(after, body_before, "the refusal cut the witness stem");
    assert_eq!(q.pruneheight(), Some(Height(disk_ph)));
    let genesis = q.block_tx_fks(Height(0)).unwrap()[0];
    let inputs = q
        .store()
        .txs
        .seqsigwit_inputs_from_stem(genesis)
        .unwrap();
    assert_eq!(inputs[0].witness, vec![vec![0x54]]);
    let _ = std::fs::remove_dir_all(dir);
}

/// The refusal's origin is the one startup passed. The table's stored origin
/// is still the default on that path, and it must not pick the message.
#[test]
fn wider_keep_message_uses_the_caller_origin() {
    let (dir, q) = temp_query("prune-wider-origin");
    let mut hashes = Vec::new();
    let n = Query::SEQSIGWIT_KEEP_HEIGHTS + 2;
    connect_range(&q, Fk::NULL, None, n, &[0x61], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    let ph = 0;
    let predicted = tip - Query::SEQSIGWIT_KEEP_HEIGHTS;
    assert!(ph < predicted, "{ph} {predicted}");
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    q.set_sptweaks_enabled(false, Height(0)).unwrap();
    q.persist_pruneheight(ph).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(q.prune_seqsigwit());
    assert!(q.store().txs.seqsigwit_loc.count() > 0);
    assert_eq!(q.pruneheight(), Some(Height(ph)));
    let err = q
        .refuse_adding_prune_with_tweaks(Height(ph + 1))
        .unwrap_err();
    assert!(
        err.to_string().contains("wider"),
        "the caller's origin covers the watermark: {err}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Connect flushes the height it seals. A later flush does not stat files
/// from that batch. A flush still stats a height sealed since the last
/// check, including when an older file in the window is already gone.
#[test]
fn a_later_flush_stats_the_sealed_batch_not_the_window() {
    let (dir, q) = temp_query("prune-flush-tip-only");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, &[0x31], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    assert_eq!(tip, 1);
    q.flush_tip(None).unwrap();
    let old = q.store().path().join("seqsigwit.keep/0.ssw");
    let sealed = q.store().path().join("seqsigwit.keep/1.ssw");
    assert!(old.is_file() && sealed.is_file());
    let fk = q.block_tx_fks(Height(1)).unwrap()[0];
    let tx = q.get_tx(fk).unwrap();
    let inp = q.tx_input_at_fk(fk, &tx, 0).unwrap();
    std::fs::remove_file(&old).unwrap();
    std::fs::remove_file(&sealed).unwrap();
    q.flush_tip(None).unwrap();
    q.clear_seqsigwit_ram_window();
    let err = q.tx_input_at_fk(fk, &tx, 0).unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");

    q.persist_seqsigwit_spill_height(Height(1), &[(fk, std::slice::from_ref(&inp))])
        .unwrap();
    let saved = std::fs::read(&sealed).unwrap();
    std::fs::remove_file(&sealed).unwrap();
    let err = q.flush_tip(None).unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");
    assert!(!old.is_file());
    std::fs::write(&sealed, saved).unwrap();
    q.flush_tip(None).unwrap();
    assert!(!old.is_file() && sealed.is_file());
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, fk), vec![vec![0x31]]);
    let _ = std::fs::remove_dir_all(dir);
}

/// The startup cap is the gap through the tip. A shorter keep whose new
/// drop is inside that cap still has to seal those rows before the advance.
/// A cap that does not reach the new drop leaves the files and tells the
/// operator to raise the keep.
#[test]
fn a_shorter_keep_seals_through_the_new_drop_before_it_advances() {
    let _gate = rbitcoin_consensus::script_pool::steal_test_gate();
    let (dir, q) = temp_query("prune-short-keep-repair");
    let wide = Query::SEQSIGWIT_KEEP_HEIGHTS + 3;
    q.set_seqsigwit_keep_heights(wide).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, wide, &[0x41], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    assert_eq!(tip, wide - 1);
    assert!(tip < wide);
    assert_eq!(q.pruneheight(), None);
    assert!(q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    assert_eq!(q.tweak_index_next(), Some(0));
    q.set_seqsigwit_keep_heights(Query::SEQSIGWIT_KEEP_HEIGHTS)
        .unwrap();
    let predicted = tip - Query::SEQSIGWIT_KEEP_HEIGHTS;
    assert!(predicted > 0, "{predicted}");

    rbitcoin_query::index_writebehind::prepare_live_indexes_limited(&q, 1).unwrap();
    assert_eq!(q.tweak_index_next(), Some(0));
    let err = q.refuse_prune_advance_past_tweaks().unwrap_err();
    assert!(
        err.to_string()
            .contains("raise --prune-seqsigwit-keep-heights"),
        "the files are still on disk, so a higher keep still saves the index: {err}"
    );
    assert!(q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    assert_eq!(q.pruneheight(), None);

    rbitcoin_query::index_writebehind::prepare_live_indexes_limited(&q, predicted + 1).unwrap();
    let next = q.tweak_index_next().unwrap();
    assert!(
        next > predicted,
        "startup sealed through the new drop {predicted}, next {next}"
    );
    q.refuse_prune_advance_past_tweaks().unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    assert_eq!(q.pruneheight(), Some(Height(predicted)));
    assert!(!q
        .store()
        .path()
        .join(format!("seqsigwit.keep/{predicted}.ssw"))
        .exists());
    assert!(q
        .store()
        .path()
        .join(format!("seqsigwit.keep/{}.ssw", predicted + 1))
        .is_file());
    let _ = std::fs::remove_dir_all(dir);
}

/// A disconnect clears the heights waiting on the next flush. The next
/// connect stats only the height it seals, so a missing older keep file
/// does not fail that connect or the flush after it.
#[test]
fn a_reorg_past_the_flush_mark_stats_the_sealed_batch() {
    let (dir, q) = temp_query("prune-flush-reorg");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 3, &[0x31], &mut hashes);
    assert_eq!(q.tip_height().unwrap().0, 2);
    q.flush_tip(None).unwrap();
    let older = q.store().path().join("seqsigwit.keep/0.ssw");
    assert!(older.is_file());
    std::fs::remove_file(&older).unwrap();
    q.disconnect_tip().unwrap();
    hashes.pop();
    let (prev, parent) = resume(&q, &mut hashes);
    let h = hashes.len() as u32;
    assert_eq!(h, 2);
    let (mut header, mut ta) = coinbase_block(h, prev, Some(parent));
    ta.inputs[0].witness = vec![vec![0x32]];
    bind_fixture_txid(&mut ta);
    header.merkle_root = ta.tx.txid;
    header.hash = rbitcoin_store::block_header_hash(
        header.version,
        &parent,
        &header.merkle_root,
        header.timestamp,
        header.bits,
        header.nonce,
    );
    let fk = q.connect_block(Height(h), &header, &[ta]).unwrap();
    assert_eq!(q.tip_height(), Some(Height(h)));
    assert!(!older.is_file());
    let sealed = q.store().path().join(format!("seqsigwit.keep/{h}.ssw"));
    assert!(sealed.is_file());
    q.flush_tip(None).unwrap();
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, fk), vec![vec![0x32]]);
    let _ = std::fs::remove_dir_all(dir);
}

/// A keep depth above 288 holds genesis at the tip where the default would drop it.
/// Raising the depth after a drop does not lower the watermark. The decoded
/// cache still evicts at 288 heights.
#[test]
fn keep_depth_above_the_floor_drops_later_and_does_not_restore() {
    let err = {
        let (_dir, q) = temp_query("prune-keep-floor");
        q.set_seqsigwit_keep_heights(287).unwrap_err().to_string()
    };
    assert!(err.contains("below 288"), "{err}");

    let (dir, q) = temp_query("prune-keep-wider");
    q.set_seqsigwit_keep_heights(289).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 289, &[0x11], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    assert_eq!(tip, 288);
    assert_eq!(q.pruneheight(), None);
    let genesis = q.block_tx_fks(Height(0)).unwrap()[0];
    assert_eq!(witness_of(&q, genesis), vec![vec![0x11]]);
    q.set_seqsigwit_keep_heights(288).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    let ph = q.pruneheight().unwrap().0;
    assert_eq!(ph, 0);
    let err = q.reconstruct_block_at_height(Height(0)).unwrap_err();
    assert!(matches!(err, StoreError::Pruned { height: 0 }), "{err:?}");
    q.set_seqsigwit_keep_heights(576).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    assert_eq!(q.pruneheight().unwrap().0, 0);
    let err = q.reconstruct_block_at_height(Height(0)).unwrap_err();
    assert!(matches!(err, StoreError::Pruned { height: 0 }), "{err:?}");
    let _ = std::fs::remove_dir_all(dir);
}

/// Archive first, then enable prune. The keep window is copied out and the
/// witness stem's allocated size returns to the header.
#[test]
fn enabling_prune_cuts_seqsigwit_body() {
    let (dir, q) = temp_query("prune-cut-on-enable");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 300, &[0x42], &mut hashes);
    let n_tx = q.store().txs.count();
    let n_in = q.store().txs.input.count();
    let n_id = q.store().txs.txids.count();
    let tip = q.tip_height().unwrap().0;
    q.set_prune_seqsigwit(true).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    let ph = q.pruneheight().unwrap().0;
    assert_eq!(ph, tip - Query::SEQSIGWIT_KEEP_HEIGHTS);
    assert_eq!(q.store().txs.count(), n_tx);
    assert_eq!(q.store().txs.input.count(), n_in);
    assert_eq!(q.store().txs.txids.count(), n_id);
    assert_witness_stem_cut(&q);
    let kept = q.reconstruct_block_at_height(Height(tip)).unwrap();
    assert_eq!(kept.txdata[0].input[0].witness.to_vec(), vec![vec![0x42]]);
    let err = q.reconstruct_block_at_height(Height(ph)).unwrap_err();
    assert!(matches!(err, StoreError::Pruned { height } if height == ph), "{err:?}");
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_witness_stem_cut(&q);
    assert_eq!(q.store().txs.count(), n_tx);
    connect_range(&q, q.tip_header_fk().unwrap().unwrap(), Some(hashes[tip as usize]), 1, &[0x43], &mut hashes);
    assert_witness_stem_cut(&q);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Sidecar and a fat stem, one keep-window file absent. Open leaves the
/// stem. `set_prune_seqsigwit` refills that height from the stem, then cuts.
#[test]
fn startup_refills_missing_window_then_cuts() {
    let (dir, q) = temp_query("prune-refill-cut");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 300, &[0x44], &mut hashes);
    let n_tx = q.store().txs.count();
    let tip = q.tip_height().unwrap().0;
    let ph = tip - Query::SEQSIGWIT_KEEP_HEIGHTS;
    let missing = tip - 1;
    for h in (ph + 1)..=tip {
        if h == missing {
            continue;
        }
        let fks = q.block_tx_fks(Height(h)).unwrap();
        let mut owned = Vec::new();
        for fk in fks {
            let tx = q.get_tx(fk).unwrap();
            let mut ins = Vec::new();
            for i in 0..tx.input_count {
                ins.push(q.tx_input_at_fk(fk, &tx, i).unwrap());
            }
            owned.push((fk, ins));
        }
        let rows: Vec<(Fk, &[InputRecord])> = owned
            .iter()
            .map(|(fk, ins)| (*fk, ins.as_slice()))
            .collect();
        q.persist_seqsigwit_spill_height(Height(h), &rows).unwrap();
    }
    std::fs::write(
        q.store().path().join("seqsigwit.prune"),
        ph.to_le_bytes(),
    )
    .unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    let body = std::fs::metadata(q.store().path().join("seqsigwit.body"))
        .unwrap()
        .len();
    assert!(
        body > rbitcoin_store::file::FILE_HEADER_LEN as u64,
        "open cut a stem that still names rows"
    );
    assert!(
        !q.store()
            .path()
            .join(format!("seqsigwit.keep/{missing}.ssw"))
            .is_file(),
        "open refilled before the keep depth was applied"
    );
    q.set_prune_seqsigwit(true).unwrap();
    assert!(q
        .store()
        .path()
        .join(format!("seqsigwit.keep/{missing}.ssw"))
        .is_file());
    assert_witness_stem_cut(&q);
    assert_eq!(q.store().txs.count(), n_tx);
    let block = q.reconstruct_block_at_height(Height(missing)).unwrap();
    assert_eq!(
        block.txdata[0].input[0].witness.to_vec(),
        vec![vec![0x44]]
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Open finishes a leftover body cut before startup has stored the keep
/// depth. The log has to count the window already on disk, not the 288
/// default.
#[test]
fn open_cut_log_counts_the_watermark_window() {
    let (dir, q) = temp_query("prune-open-cut-log");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 300, &[0x49], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    for h in 1..=tip {
        let fks = q.block_tx_fks(Height(h)).unwrap();
        let mut owned = Vec::new();
        for fk in fks {
            let tx = q.get_tx(fk).unwrap();
            let mut ins = Vec::new();
            for i in 0..tx.input_count {
                ins.push(q.tx_input_at_fk(fk, &tx, i).unwrap());
            }
            owned.push((fk, ins));
        }
        let rows: Vec<(Fk, &[InputRecord])> = owned
            .iter()
            .map(|(fk, ins)| (*fk, ins.as_slice()))
            .collect();
        q.persist_seqsigwit_spill_height(Height(h), &rows).unwrap();
    }
    q.persist_pruneheight(0).unwrap();
    q.store().txs.seqsigwit_loc.truncate_to_count(0).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    rbitcoin_log::capture_logs(true);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_witness_stem_cut(&q);
    let kept = tip;
    assert!(
        logs.iter()
            .any(|(_, line)| line.contains(&format!("keeping the last {kept} blocks"))),
        "open logged the default keep, not the watermark window: {logs:?}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// The stem is already cut and the sidecar was lost. Window files still
/// show the old drop. A wider keep must not treat those heights as present.
#[test]
fn unset_sidecar_keeps_the_file_floor_when_the_keep_grows() {
    let (dir, q) = temp_query("prune-file-floor");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 300, &[0x4a], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    q.set_prune_seqsigwit(true).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    let ph = q.pruneheight().unwrap().0;
    assert_eq!(ph, tip - Query::SEQSIGWIT_KEEP_HEIGHTS);
    q.persist_pruneheight(u32::MAX).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.pruneheight(), None);
    std::fs::write(q.store().path().join("seqsigwit.keep/0.tmp"), b"stray").unwrap();
    std::fs::write(q.store().path().join("seqsigwit.keep/1.ssw"), b"stray").unwrap();
    q.set_seqsigwit_keep_heights(Query::SEQSIGWIT_KEEP_HEIGHTS + 288)
        .unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(
        q.pruneheight(),
        Some(Height(ph)),
        "a wider keep lowered the drop the window files already show"
    );
    let err = q.set_sptweaks_enabled(true, Height(0)).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("does not cover") || msg.contains("taproot"),
        "{msg}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// The tip keep file is gone and stray files sit below a gap. The floor is
/// the highest run that remains. The lowest name must not erase that drop.
#[test]
fn missing_tip_file_keeps_the_high_run_floor() {
    let (dir, q) = temp_query("prune-missing-tip-floor");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 300, &[0x4d], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    q.set_prune_seqsigwit(true).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    let ph = q.pruneheight().unwrap().0;
    assert_eq!(ph, tip - Query::SEQSIGWIT_KEEP_HEIGHTS);
    q.persist_pruneheight(u32::MAX).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.pruneheight(), None);
    let window = q.store().path().join("seqsigwit.keep");
    std::fs::remove_file(window.join(format!("{tip}.ssw"))).unwrap();
    std::fs::write(window.join("0.ssw"), b"stray").unwrap();
    std::fs::write(window.join("1.ssw"), b"stray").unwrap();
    q.set_seqsigwit_keep_heights(Query::SEQSIGWIT_KEEP_HEIGHTS + 2)
        .unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(
        q.pruneheight(),
        Some(Height(ph)),
        "a missing tip file let a stray below the gap lower the drop"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// A wider keep already dropped through its own watermark, then the sidecar
/// was lost. The index covers that watermark and not the shorter keep.
/// Restoring the sidecar must not delete the window the repair still needs.
#[test]
fn lost_sidecar_smaller_keep_is_not_a_hold() {
    let (dir, q) = temp_query("prune-lost-sidecar-narrower");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 300, &[0x4c], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    let wider = Query::SEQSIGWIT_KEEP_HEIGHTS + 2;
    let old_ph = tip - wider;
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    for h in 0..=old_ph {
        let header = q.header_at_height(Height(h)).unwrap().unwrap().0;
        q.put_sp_tweaks_block(Height(h), header, &[Some([0x02; 33])])
            .unwrap();
    }
    assert_eq!(q.tweak_index_next(), Some(old_ph + 1));
    q.set_seqsigwit_keep_heights(wider).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    assert_eq!(q.pruneheight(), Some(Height(old_ph)));
    let repair = q.store().path().join(format!("seqsigwit.keep/{}.ssw", old_ph + 1));
    assert!(repair.is_file());
    q.persist_pruneheight(u32::MAX).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);

    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.pruneheight(), None);
    q.set_seqsigwit_keep_heights(Query::SEQSIGWIT_KEEP_HEIGHTS)
        .unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(
        q.pruneheight(),
        Some(Height(old_ph)),
        "the shorter keep deleted the window before tweak repair"
    );
    assert!(repair.is_file(), "the repair copy was unlinked");
    q.set_sptweaks_enabled(true, Height(0))
        .expect("the index covers the watermark the files show");
    let err = q.refuse_prune_advance_past_tweaks().unwrap_err();
    assert!(err.to_string().contains("does not cover"), "{err}");
    assert!(repair.is_file(), "the advance refusal unlinked the repair copy");
    let _ = std::fs::remove_dir_all(dir);
}

/// A window path that is not a directory must not look like "no floor".
/// Startup fails instead of recording a lower drop. A regular file fails
/// `read_dir` for every user, including root.
#[test]
fn unreadable_window_dir_does_not_drop_the_file_floor() {
    let (dir, q) = temp_query("prune-window-unreadable");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 4, &[0x4b], &mut hashes);
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(q.pruneheight(), None);
    assert_witness_stem_cut(&q);
    let window = q.store().path().join("seqsigwit.keep");
    std::fs::remove_dir_all(&window).unwrap();
    std::fs::write(&window, b"not a directory").unwrap();
    q.set_seqsigwit_keep_heights(Query::SEQSIGWIT_KEEP_HEIGHTS + 288)
        .unwrap();
    let err = q.set_prune_seqsigwit(true).unwrap_err();
    assert!(
        err.to_string().contains("seqsigwit.keep"),
        "{err}"
    );
    assert_eq!(q.pruneheight(), None);
    let _ = std::fs::remove_dir_all(dir);
}

/// Locator count is already 0 and the body is still the archive. Open
/// must serve the synced spills and finish the cut, not drop the chain.
#[test]
fn open_finishes_cut_when_locator_is_already_zero() {
    let (dir, q) = temp_query("prune-loc-already-zero");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 300, &[0x46], &mut hashes);
    let n_tx = q.store().txs.count();
    let tip = q.tip_height().unwrap().0;
    let ph = tip - Query::SEQSIGWIT_KEEP_HEIGHTS;
    for h in (ph + 1)..=tip {
        let fks = q.block_tx_fks(Height(h)).unwrap();
        let mut owned = Vec::new();
        for fk in fks {
            let tx = q.get_tx(fk).unwrap();
            let mut ins = Vec::new();
            for i in 0..tx.input_count {
                ins.push(q.tx_input_at_fk(fk, &tx, i).unwrap());
            }
            owned.push((fk, ins));
        }
        let rows: Vec<(Fk, &[InputRecord])> = owned
            .iter()
            .map(|(fk, ins)| (*fk, ins.as_slice()))
            .collect();
        q.persist_seqsigwit_spill_height(Height(h), &rows).unwrap();
    }
    q.persist_pruneheight(ph).unwrap();
    q.store()
        .txs
        .seqsigwit_loc
        .truncate_to_count(0)
        .unwrap();
    let body_len = std::fs::metadata(q.store().path().join("seqsigwit.body"))
        .unwrap()
        .len();
    assert!(body_len > rbitcoin_store::file::FILE_HEADER_LEN as u64);
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_witness_stem_cut(&q);
    assert_eq!(q.store().txs.count(), n_tx);
    let block = q.reconstruct_block_at_height(Height(tip)).unwrap();
    assert_eq!(
        block.txdata[0].input[0].witness.to_vec(),
        vec![vec![0x46]]
    );
    let err = q.reconstruct_block_at_height(Height(ph)).unwrap_err();
    assert!(
        matches!(err, StoreError::Pruned { height } if height == ph),
        "{err:?}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Turning prune on flushes `input` before the witness stem is cut. That
/// fd is a Class A fd: after a failed Class A sync the release refuses
/// instead of retrying a sync that can return 0 over dropped pages.
#[test]
fn prune_release_refuses_after_a_failed_class_a_sync() {
    let (dir, q) = temp_query("prune-latched");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 20, &[0x47], &mut hashes);
    let spent = q.store().txs.spent.body.io_handle();
    rbitcoin_store::io_handle::arm_fail_sync(spent, 1);
    assert!(q.store().txs.sync_class_a_data().is_err());
    rbitcoin_store::io_handle::disarm_sync(spent);
    assert!(
        q.set_prune_seqsigwit(true).is_err(),
        "the prune release synced Class A after a failed sync"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// The create locator landed and the witness locator stopped short below
/// the sealed tip. Only an older binary leaves that image: open refuses and
/// asks for a reindex rather than free numbers the sealed blocks name.
#[test]
fn short_witness_locator_below_the_tip_refuses() {
    let (dir, q) = temp_query("prune-loc-prefix");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 20, &[0x47], &mut hashes);
    q.store().txs.seqsigwit_loc.truncate_to_count(12).unwrap();
    q.persist_pruneheight(u32::MAX).unwrap();
    q.store().sync_spend_durable(19).unwrap();
    drop(q);
    match Query::open_or_create_tiny(dir.path()) {
        Err(e) => assert!(e.to_string().contains("reindex"), "open returned {e}"),
        Ok(q) => panic!("open cut committed creates: count {}", q.store().txs.count()),
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// `store/` has to be synced after `seqsigwit.keep` exists. The sidecar
/// rename syncs `store/` before that directory is created, and the spill
/// rename only syncs the window directory.
#[cfg(unix)]
fn assert_store_synced_after_window(store: &std::path::Path, dirs: &[std::path::PathBuf]) {
    let window = store.join("seqsigwit.keep");
    let win_at = dirs.iter().position(|p| p == &window);
    let store_after = dirs.iter().rposition(|p| p == store);
    assert!(
        win_at.is_some() && store_after.is_some() && store_after.unwrap() > win_at.unwrap(),
        "store fsync must follow the window dirent; synced {dirs:?}"
    );
}

#[test]
#[cfg(unix)]
fn enabling_prune_syncs_the_window_dirent_before_the_cut() {
    let (dir, q) = temp_query("prune-fsync-parent");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, &[0x49], &mut hashes);
    rbitcoin_store::file::arm_fsync_dir_trace();
    q.set_prune_seqsigwit(true).unwrap();
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    assert_witness_stem_cut(&q);
    assert_store_synced_after_window(q.store().path(), &synced);
    let _ = std::fs::remove_dir_all(dir);
}

/// The spill write creates `seqsigwit.keep`. Syncing that directory does
/// not sync its dirent in `store/`. A later confirm flush is not this write.
#[test]
#[cfg(unix)]
fn spill_write_syncs_the_window_dirent() {
    let (dir, q) = temp_query("prune-fsync-spill");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 1, &[0x49], &mut hashes);
    rbitcoin_store::file::arm_fsync_dir_trace();
    q.persist_seqsigwit_spill_height(Height(0), &[]).unwrap();
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    assert!(q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    assert_store_synced_after_window(q.store().path(), &synced);
    let window = q.store().path().join("seqsigwit.keep");
    let n = synced.iter().filter(|p| p.as_path() == window).count();
    assert_eq!(
        n, 1,
        "one spill write syncs the window directory once; synced {synced:?}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// `store/` is synced when `seqsigwit.keep` is created. A later spill
/// syncs that window directory and leaves `store/` alone.
#[test]
#[cfg(unix)]
fn later_spill_sync_skips_the_store_directory() {
    let (dir, q) = temp_query("prune-fsync-later");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, &[0x49], &mut hashes);
    q.persist_seqsigwit_spill_height(Height(0), &[]).unwrap();
    rbitcoin_store::file::arm_fsync_dir_trace();
    q.persist_seqsigwit_spill_height(Height(1), &[]).unwrap();
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    let window = q.store().path().join("seqsigwit.keep");
    assert!(
        synced.iter().any(|p| p.as_path() == window),
        "the window directory is still synced; synced {synced:?}"
    );
    assert!(
        synced.iter().all(|p| p != q.store().path()),
        "a later spill must not fsync store/; synced {synced:?}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// A confirm of several heights writes each file, then syncs the window
/// directory once. The parent `store/` sync still follows that directory.
#[test]
#[cfg(unix)]
fn confirm_batch_syncs_the_window_directory_once() {
    let (dir, q) = temp_query("prune-fsync-batch");
    q.set_prune_seqsigwit(true).unwrap();
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let fk0 = q.commit_class_a_only(&h0, std::slice::from_ref(&t0)).unwrap();
    let (h1, t1) = coinbase_block(1, fk0, Some(h0.hash));
    let fk1 = q.commit_class_a_only(&h1, std::slice::from_ref(&t1)).unwrap();
    let run = vec![
        prepared_at(&q, Height(0), fk0),
        prepared_at(&q, Height(1), fk1),
    ];
    rbitcoin_store::file::arm_fsync_dir_trace();
    q.confirm_blocks_run(&run).unwrap();
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    assert_eq!(q.tip_height(), Some(Height(1)));
    assert!(q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    assert!(q.store().path().join("seqsigwit.keep/1.ssw").is_file());
    let window = q.store().path().join("seqsigwit.keep");
    let n = synced.iter().filter(|p| p.as_path() == window).count();
    assert_eq!(
        n, 1,
        "a confirm batch syncs the window directory once; synced {synced:?}"
    );
    assert_store_synced_after_window(q.store().path(), &synced);
    let _ = std::fs::remove_dir_all(dir);
}

/// Tweaks are on and not caught up. Confirm must not delete a witness the
/// index has not sealed. Once that height is sealed, the prune can move.
#[test]
fn tweaks_hold_the_witness_until_the_row_is_sealed() {
    let (dir, q) = temp_query("prune-tweak-hold");
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    let n = Query::SEQSIGWIT_KEEP_HEIGHTS + 1;
    connect_range(&q, Fk::NULL, None, n, &[0x71], &mut hashes);
    let tip = n - 1;
    assert_eq!(q.tip_height(), Some(Height(tip)));
    assert_eq!(q.tweak_index_next(), Some(0));
    assert!(q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    assert_eq!(q.pruneheight(), None);
    let header0 = q.header_at_height(Height(0)).unwrap().unwrap().0;
    q.put_sp_tweaks_block(Height(0), header0, &[Some([0x02; 33])])
        .unwrap();
    assert_eq!(q.tweak_index_next(), Some(1));
    q.prune_seqsigwit_after_tweak_seal().unwrap();
    assert_eq!(q.pruneheight(), Some(Height(0)));
    assert!(!q.store().path().join("seqsigwit.keep/0.ssw").exists());
    assert!(q.store().path().join("seqsigwit.keep/1.ssw").is_file());
    let _ = std::fs::remove_dir_all(dir);
}

/// Prune and tweaks are on from an empty chain. The first batch past height
/// 288 holds the prune watermark at unset and leaves `0.bin` on disk. A
/// restart must not unlink that file, and tweaks must still turn on.
#[test]
fn held_prune_reopen_keeps_the_window_for_tweaks() {
    let (dir, q) = temp_query("prune-hold-reopen");
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    let n = Query::SEQSIGWIT_KEEP_HEIGHTS + 1;
    connect_range(&q, Fk::NULL, None, n, &[0x71], &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(n - 1)));
    assert_eq!(q.pruneheight(), None);
    assert_eq!(q.tweak_index_next(), Some(0));
    let spill = q.store().path().join("seqsigwit.keep/0.ssw");
    assert!(spill.is_file());
    q.store()
        .sync_spend_durable(q.tip_height().unwrap().0)
        .unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    assert!(
        spill.is_file(),
        "a held prune must not unlink the window on startup"
    );
    assert_eq!(q.pruneheight(), None);
    q.set_sptweaks_enabled(true, Height(0))
        .expect("tweaks still cover the chain while the window is on disk");
    assert_eq!(q.tweak_index_next(), Some(0));
    assert!(spill.is_file(), "enable must not delete the repair copy");
    let _ = std::fs::remove_dir_all(dir);
}

/// Direct mode publishes the tip before `flush_class_c_tip` lands.
/// Sealing tweaks must not prune to that RAM tip. Height 0 stays until
/// the flush is joined and the sealed tip is 288.
#[test]
fn direct_tweak_seal_prunes_only_the_flushed_tip() {
    let (dir, q) = temp_query("prune-tweak-seal-direct");
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    let keep = Query::SEQSIGWIT_KEEP_HEIGHTS;
    connect_range(&q, Fk::NULL, None, keep, &[0x73], &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(keep - 1)));
    assert_eq!(q.sealed_tip.get(), Some(Height(keep - 1)));
    q.enter_direct_index_mode_sh(false).unwrap();
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 1, &[0x73], &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(keep)));
    assert_eq!(q.sealed_tip.get(), Some(Height(keep - 1)));
    assert_eq!(q.pruneheight(), None);
    assert!(q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    let header0 = q.header_at_height(Height(0)).unwrap().unwrap().0;
    q.put_sp_tweaks_block(Height(0), header0, &[Some([0x02; 33])])
        .unwrap();
    assert_eq!(q.tweak_index_next(), Some(1));
    q.prune_seqsigwit_after_tweak_seal().unwrap();
    assert_eq!(
        q.pruneheight(),
        None,
        "the RAM tip is 288 and its flush has not landed"
    );
    assert!(
        q.store().path().join("seqsigwit.keep/0.ssw").is_file(),
        "height 0 is still inside the flushed tip's keep window"
    );
    q.join_tip_flush().unwrap();
    assert_eq!(q.sealed_tip.get(), Some(Height(keep)));
    q.prune_seqsigwit_after_tweak_seal().unwrap();
    assert_eq!(q.pruneheight(), Some(Height(0)));
    assert!(!q.store().path().join("seqsigwit.keep/0.ssw").exists());
    let _ = std::fs::remove_dir_all(dir);
}

/// The sidecar can still say nothing was dropped after the stem is gone.
/// Enabling tweaks has to refuse before it creates an index it cannot fill.
#[test]
fn cut_without_a_watermark_refuses_tweaks() {
    let (dir, q) = temp_query("prune-cut-no-watermark");
    let mut hashes = Vec::new();
    let n = Query::SEQSIGWIT_KEEP_HEIGHTS + 1;
    connect_range(&q, Fk::NULL, None, n, &[0x72], &mut hashes);
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(q.pruneheight(), Some(Height(0)));
    q.store()
        .sync_spend_durable(q.tip_height().unwrap().0)
        .unwrap();
    q.persist_pruneheight(u32::MAX).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.pruneheight(), None);
    assert!(q.prune_seqsigwit(), "reopen keeps prune mode");
    assert_eq!(q.tip_height(), Some(Height(n - 1)));
    assert!(
        q.store().txs.seqsigwit_loc.count() < q.store().txs.count(),
        "loc {} creates {}",
        q.store().txs.seqsigwit_loc.count(),
        q.store().txs.count()
    );
    let err = q.set_sptweaks_enabled(true, Height(0)).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("taproot") || msg.contains("does not cover"),
        "{msg}"
    );
    assert!(!rbitcoin_store::SpTweaksTable::files_present(
        q.store().cold_files_dir()
    )
    .unwrap());
    let _ = std::fs::remove_dir_all(dir);
}

fn already_committed_batch(
    q: &Query,
    header_fk: Fk,
) -> rbitcoin_query::confirm_run::ScriptOkBatch {
    use rbitcoin_query::confirm_run::Prepared;
    let hash = q.get_header(header_fk).unwrap().hash;
    rbitcoin_query::confirm_run::ScriptOkBatch {
            epoch: 0,
        prepared: vec![Prepared {
            height: Height(0),
            header_fk,
            tx_fks: q.block_tx_fks(Height(0)).unwrap(),
            jobs: vec![],
            spends: vec![],
            fees: 0,
            check_scripts: false,
            time: 0,
            bits: bitcoin::CompactTarget::from_consensus(0x207f_ffff),
            hash,
            txids: Vec::new(),
            prev_mtp: 0,
        }],
        wire_blocks: vec![],
        batch_parents: BatchParents::new(),
        archive_plan: None,
        index_seal: rbitcoin_query::confirm_run::index::IndexSeal::default(),
        trust_script_warns: Vec::new(),
        wire_bytes: 0,
        holds: Vec::new(),
    }
}

fn retry_committed_write(q: &Query, header_fk: Fk) {
    rbitcoin_query::confirm_run::confirm_write_phase(
        q,
        &rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
        already_committed_batch(q, header_fk),
    )
    .unwrap();
}

/// The tip is already this height. A second confirm leaves the keep file
/// alone. After that file is removed, the same retry writes it again from
/// the block being connected. The write stage does the same when its batch
/// is already committed.
#[test]
fn pruned_retry_seals_a_missing_keep_file() {
    let (dir, q) = temp_query("prune-retry-keep");
    q.set_prune_seqsigwit(true).unwrap();
    let (header, mut tx) = coinbase_block(0, Fk::NULL, None);
    tx.inputs[0].witness = vec![vec![0x42; 8]];
    bind_fixture_txid(&mut tx);
    let fk = q.connect_block(Height(0), &header, &[tx.clone()]).unwrap();
    let tx_fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let spill = q.store().path().join("seqsigwit.keep/0.ssw");
    let first = std::fs::read(&spill).unwrap();
    assert_eq!(witness_of(&q, tx_fk), vec![vec![0x42; 8]]);

    q.confirm_blocks_run(std::slice::from_ref(&prepared_at(&q, Height(0), fk)))
        .unwrap();
    retry_committed_write(&q, fk);
    assert_eq!(std::fs::read(&spill).unwrap(), first, "a present keep file stays");
    assert_eq!(q.tip_height(), Some(Height(0)));

    std::fs::remove_file(&spill).unwrap();
    q.clear_seqsigwit_ram_window();
    q.commit_class_a_only(&header, &[tx.clone()]).unwrap();
    q.confirm_blocks_run(std::slice::from_ref(&prepared_at(&q, Height(0), fk)))
        .unwrap();
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, tx_fk), vec![vec![0x42; 8]]);

    std::fs::remove_file(&spill).unwrap();
    q.clear_seqsigwit_ram_window();
    q.commit_class_a_only(&header, &[tx]).unwrap();
    retry_committed_write(&q, fk);
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, tx_fk), vec![vec![0x42; 8]]);
    assert_eq!(q.tip_height(), Some(Height(0)));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn pruned_seqsigwit_life() {
    let (dir, q) = temp_query("pruned-seqsigwit-life");
    let mut hashes = Vec::new();
    let q = prune_life_window(q, &dir, &mut hashes);
    prune_life_thresholds(&q, &dir, &mut hashes);
    prune_life_watermark(q, &dir, &mut hashes);
}

/// Tip 287 is the whole keep window. Genesis stays, and no watermark is written.
#[test]
fn enabling_prune_at_keep_window_keeps_genesis() {
    let (dir, q) = temp_query("prune-at-287");
    let mut hashes = Vec::new();
    let n = Query::SEQSIGWIT_KEEP_HEIGHTS;
    connect_range(&q, Fk::NULL, None, n, &[0x47], &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(n - 1)));
    q.set_prune_seqsigwit(true).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    assert_eq!(q.pruneheight(), None);
    assert_witness_stem_cut(&q);
    q.clear_seqsigwit_ram_window();
    // Genesis uses the fixture header hash. Witness is the served fact.
    let genesis = q.block_tx_fks(Height(0)).unwrap()[0];
    assert_eq!(witness_of(&q, genesis), vec![vec![0x47]]);
    assert!(q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    q.require_seqsigwit_at(Height(0)).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// The stem cut is the step that frees the witness file. An operator has to
/// see that line once. A later start, with the stem already a header, does
/// not say it again.
#[test]
fn cutting_the_witness_stem_logs_once() {
    let (dir, q) = temp_query("prune-cut-log");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, &[0x11], &mut hashes);
    rbitcoin_log::capture_logs(true);
    q.set_prune_seqsigwit(true).unwrap();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        logs.iter()
            .any(|(_, line)| line.contains("cut the witness stem")),
        "the cut has to say why the witness file shrank, got {logs:?}"
    );
    rbitcoin_log::capture_logs(true);
    q.set_prune_seqsigwit(true).unwrap();
    let again = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        again
            .iter()
            .all(|(_, line)| !line.contains("cut the witness stem")),
        "a header-only stem must not log another cut, got {again:?}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Tip 288 is one past the keep window. The stem cut drops genesis, so the
/// watermark has to say so. A missing watermark lets reconstruct fail as
/// pruned for a height the node still claims to have.
#[test]
fn enabling_prune_at_288_marks_genesis_pruned() {
    let (dir, q) = temp_query("prune-at-288");
    let mut hashes = Vec::new();
    let n = Query::SEQSIGWIT_KEEP_HEIGHTS + 1;
    connect_range(&q, Fk::NULL, None, n, &[0x48], &mut hashes);
    let tip = q.tip_height().unwrap().0;
    assert_eq!(tip, Query::SEQSIGWIT_KEEP_HEIGHTS);
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(
        q.pruneheight(),
        Some(Height(0)),
        "the watermark is on disk before the stem cut returns"
    );
    q.apply_prune_seqsigwit_tip().unwrap();
    assert_eq!(q.pruneheight(), Some(Height(0)));
    assert_witness_stem_cut(&q);
    q.clear_seqsigwit_ram_window();
    let err = q.require_seqsigwit_at(Height(0)).unwrap_err();
    assert!(matches!(err, StoreError::Pruned { height: 0 }), "{err:?}");
    let err = q.reconstruct_block_at_height(Height(0)).unwrap_err();
    assert!(matches!(err, StoreError::Pruned { height: 0 }), "{err:?}");
    q.require_seqsigwit_at(Height(1)).unwrap();
    let kept = q.reconstruct_block_at_height(Height(1)).unwrap();
    assert_eq!(kept.txdata[0].input[0].witness.to_vec(), vec![vec![0x48]]);
    assert!(!q.store().path().join("seqsigwit.keep/0.ssw").exists());
    assert!(q.store().path().join("seqsigwit.keep/1.ssw").is_file());
    assert!(q
        .store()
        .path()
        .join(format!("seqsigwit.keep/{tip}.ssw"))
        .is_file());
    let _ = std::fs::remove_dir_all(dir);
}

/// Tip 299 with pruneheight 11 has already deleted `11.bin`. Disconnecting
/// two blocks and connecting a fork at 298 must not lower the watermark to
/// 10. The next block still has to connect, and height 12 stays readable.
#[test]
fn shorter_fork_does_not_lower_pruneheight() {
    let (dir, q) = temp_query("prune-reorg-watermark");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 300, &[0x55; 8], &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(299)));
    q.set_prune_seqsigwit(true).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    assert_eq!(q.pruneheight(), Some(Height(11)));
    let window = q.store().path().join("seqsigwit.keep");
    assert!(!window.join("11.ssw").exists());
    assert!(window.join("12.ssw").is_file());
    q.disconnect_tip().unwrap();
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(297)));
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 1, &[0x66; 8], &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(298)));
    assert_eq!(
        q.pruneheight(),
        Some(Height(11)),
        "a shorter fork must not lower pruneheight onto a deleted spill"
    );
    assert!(!window.join("11.ssw").exists());
    assert!(window.join("12.ssw").is_file());
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 1, &[0x77; 8], &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(299)));
    assert_eq!(q.pruneheight(), Some(Height(11)));
    q.clear_seqsigwit_ram_window();
    let kept = q.block_tx_fks(Height(12)).unwrap()[0];
    assert_eq!(witness_of(&q, kept), vec![vec![0x55; 8]]);
    // The fixture txid ignores witness, so this tip is the same header.
    // The spill stores the witness from the block just connected.
    let tip = q.block_tx_fks(Height(299)).unwrap()[0];
    assert_eq!(witness_of(&q, tip), vec![vec![0x77; 8]]);
    let _ = std::fs::remove_dir_all(dir);
}

fn next_block(q: &Query, parent_hash: [u8; 32], witness: u8) -> (HeaderRecord, TxApply) {
    let h = q.tip_height().unwrap().0.saturating_add(1);
    let (mut header, mut ta) =
        coinbase_block(h, q.tip_header_fk().unwrap().unwrap(), Some(parent_hash));
    ta.inputs[0].witness = vec![vec![witness]];
    bind_fixture_txid(&mut ta);
    header.merkle_root = ta.tx.txid;
    header.hash = rbitcoin_store::block_header_hash(
        header.version,
        &parent_hash,
        &header.merkle_root,
        header.timestamp,
        header.bits,
        header.nonce,
    );
    (header, ta)
}

/// A spill write that fails must not leave the new tip in RAM. The same
/// block connects once the file can be written.
#[test]
fn spill_failure_does_not_publish_the_tip() {
    let (dir, q) = temp_query("prune-spill-fail");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 1, &[0x11], &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(0)));
    let window = q.store().path().join("seqsigwit.keep");
    std::fs::create_dir_all(&window).unwrap();
    let blocker = window.join("1.ssw.tmp");
    std::fs::create_dir(&blocker).unwrap();
    let (header, ta) = next_block(&q, hashes[0], 0x22);
    let err = q
        .connect_block(Height(1), &header, std::slice::from_ref(&ta))
        .unwrap_err();
    assert_eq!(
        q.tip_height(),
        Some(Height(0)),
        "a failed spill must not publish the tip ({err})"
    );
    std::fs::remove_dir(&blocker).unwrap();
    q.connect_block(Height(1), &header, &[ta]).unwrap();
    assert_eq!(q.tip_height(), Some(Height(1)));
    q.clear_seqsigwit_ram_window();
    let fk = q.block_tx_fks(Height(1)).unwrap()[0];
    assert_eq!(witness_of(&q, fk), vec![vec![0x22]]);
    assert!(window.join("1.ssw").is_file());
    let _ = std::fs::remove_dir_all(dir);
}

/// Shutdown must not persist a tip whose keep-window file is missing.
#[test]
fn spill_failure_shutdown_keeps_the_old_tip() {
    let (dir, q) = temp_query("prune-spill-shutdown");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    // Tall enough that reopen checks the real headers, not the fixture genesis.
    connect_range(&q, Fk::NULL, None, 8, &[0x11], &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(7)));
    let window = q.store().path().join("seqsigwit.keep");
    std::fs::create_dir_all(&window).unwrap();
    std::fs::create_dir(window.join("8.ssw.tmp")).unwrap();
    let (header, ta) = next_block(&q, hashes[7], 0x22);
    let _ = q.connect_block(Height(8), &header, &[ta]).unwrap_err();
    assert_eq!(q.tip_height(), Some(Height(7)));
    q.store().sync_spend_durable(7).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.tip_height(), Some(Height(7)));
    assert!(q.prune_seqsigwit());
    assert!(!q.store().path().join("seqsigwit.keep/8.ssw").is_file());
    let _ = std::fs::remove_dir_all(dir);
}

fn tagged_block(
    q: &Query,
    parent_hash: [u8; 32],
    witness: u8,
    tag: u8,
) -> (HeaderRecord, TxApply) {
    let (mut header, mut ta) = next_block(q, parent_hash, witness);
    // The tag has to change the coinbase script. Witness does not change txid,
    // and a flipped id byte would no longer be the hash of this transaction.
    ta.inputs[0].script_sig.push(tag);
    bind_fixture_txid(&mut ta);
    header.merkle_root = ta.tx.txid;
    header.hash = rbitcoin_store::block_header_hash(
        header.version,
        &parent_hash,
        &header.merkle_root,
        header.timestamp,
        header.bits,
        header.nonce,
    );
    (header, ta)
}

/// Connect A, replace it with B, then connect A again. A is already archived,
/// so the second connect has to take A's witness from the wire. The spill
/// still holds B.
#[test]
fn reorg_restores_the_archived_witness() {
    let (dir, q) = temp_query("prune-reorg-witness");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 1, &[0x11], &mut hashes);
    let parent = hashes[0];
    let (header_a, ta_a) = tagged_block(&q, parent, 0x11, 1);
    q.connect_block(Height(1), &header_a, std::slice::from_ref(&ta_a))
        .unwrap();
    q.disconnect_tip().unwrap();
    let (header_b, ta_b) = tagged_block(&q, parent, 0x22, 2);
    q.connect_block(Height(1), &header_b, &[ta_b]).unwrap();
    q.clear_seqsigwit_ram_window();
    let b_fk = q.block_tx_fks(Height(1)).unwrap()[0];
    assert_eq!(witness_of(&q, b_fk), vec![vec![0x22]]);
    q.disconnect_tip().unwrap();
    q.connect_block(Height(1), &header_a, &[ta_a]).unwrap();
    q.clear_seqsigwit_ram_window();
    let a_fk = q.block_tx_fks(Height(1)).unwrap()[0];
    assert_eq!(witness_of(&q, a_fk), vec![vec![0x11]]);
    let _ = std::fs::remove_dir_all(dir);
}

/// Disconnect leaves the keep file and drops the fence. The next confirm
/// has no append-cache row. The seal has to read that file from the header
/// being connected, before the fence names it again.
#[test]
fn reseal_reads_the_keep_file_before_the_fence_names_it() {
    let (dir, q) = temp_query("prune-reseal-before-fence");
    q.set_prune_seqsigwit(true).unwrap();
    let witness = b"reseal-before-fence";
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, witness, &mut hashes);
    let height = Height(1);
    let hash = hashes[1];
    assert!(q.store().path().join("seqsigwit.keep/1.ssw").is_file());
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(0)));
    assert!(q.header_at_height(height).unwrap().is_none());
    assert!(q.store().path().join("seqsigwit.keep/1.ssw").is_file());
    q.clear_seqsigwit_ram_window();
    q.confirm_block(height, &hash).unwrap();
    q.clear_seqsigwit_ram_window();
    let fk = q.block_tx_fks(height).unwrap()[0];
    assert_eq!(witness_of(&q, fk), vec![witness.to_vec()]);
    let _ = std::fs::remove_dir_all(dir);
}

/// Disconnect leaves the keep file so the next seal can read it. Open must
/// not delete that file: the stem is already cut, and the append cache does
/// not survive the restart.
#[test]
fn reopen_reseals_a_disconnected_keep_file() {
    let (dir, q) = temp_query("prune-reopen-reseal");
    q.set_prune_seqsigwit(true).unwrap();
    let witness = b"reopen-reseal";
    let mut hashes = Vec::new();
    // Tip 8, then disconnect to 7. Reopen checks real headers, not genesis.
    connect_range(&q, Fk::NULL, None, 9, witness, &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(8)));
    assert!(q.store().prune_seqsigwit_mode());
    let height = Height(8);
    let hash = hashes[8];
    let kept = q.store().path().join("seqsigwit.keep/8.ssw");
    assert!(kept.is_file());
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(7)));
    assert!(kept.is_file(), "disconnect leaves the keep file");
    q.store().sync_spend_durable(7).unwrap();
    q.flush_for_shutdown().unwrap();
    assert!(kept.is_file(), "shutdown leaves the keep file");
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.tip_height(), Some(Height(7)));
    assert!(
        kept.is_file(),
        "open leaves a disconnected keep file for the next seal"
    );
    q.confirm_block(height, &hash).unwrap();
    q.clear_seqsigwit_ram_window();
    let fk = q.block_tx_fks(height).unwrap()[0];
    assert_eq!(witness_of(&q, fk), vec![witness.to_vec()]);
    let _ = std::fs::remove_dir_all(dir);
}

/// The chain is still inside the keep depth, so no prune height is recorded.
/// The stem is cut. A missing keep file has to fail open.
#[test]
fn open_refuses_a_missing_keep_file_with_no_prune_height() {
    let (dir, q) = temp_query("prune-open-hole-no-ph");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 9, b"hole", &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(8)));
    assert!(q.pruneheight().is_none());
    assert_eq!(q.store().txs.seqsigwit_loc.count(), 0);
    std::fs::remove_file(q.store().path().join("seqsigwit.keep/3.ssw")).unwrap();
    q.store().sync_spend_durable(8).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let err = match Query::open_or_create_tiny(dir.path()) {
        Ok(_) => panic!("open accepted a cut stem with a missing keep file"),
        Err(e) => e,
    };
    assert!(
        err.to_string().contains("window miss"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Spend replay runs before the node serves. It only needs parent edges.
/// Those live in `input`, which this prune does not drop.
#[test]
fn pruned_reopen_replays_spends_without_the_witness() {
    let (dir, q) = temp_query("prune-spend-replay");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 8, &[0x11], &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(7)));
    q.store().sync_spend_durable(0).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.tip_height(), Some(Height(7)));
    rbitcoin_query::confirm_run::replay_spend_annotations(&q).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// Verbosity 2 reads prevouts from `input`. Prune mode must not hide a
/// height the node still serves.
#[test]
fn pruned_keep_serves_input_prevouts() {
    let (dir, q) = temp_query("prune-prevouts");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, &[0x11], &mut hashes);
    let fk = q.block_tx_fks(Height(1)).unwrap()[0];
    let (tx, prevs) = q.store().get_tx_meta_and_prevouts(fk).unwrap();
    assert_eq!(tx.input_count, 1);
    assert_eq!(prevs.len(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

/// One witness read below the RAM cache takes the confirmed header once.
/// The span and the hash come from that same row.
#[test]
fn pruned_witness_read_looks_up_the_height_header_once() {
    let (dir, q) = temp_query("prune-one-header-read");
    q.set_prune_seqsigwit(true).unwrap();
    let witness = b"one-header";
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 1, witness, &mut hashes);
    assert!(q.store().prune_seqsigwit_mode());
    q.clear_seqsigwit_ram_window();
    let fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let before = rbitcoin_query::header_lookup_count();
    let ins = q
        .seqsigwit_spill_inputs_with_count(fk, 1)
        .unwrap()
        .unwrap();
    let after = rbitcoin_query::header_lookup_count();
    assert_eq!(ins[0].witness, vec![witness.to_vec()]);
    assert_eq!(
        after - before,
        1,
        "one confirmed-header read per witness; before={before} after={after}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// A reader of `seqsigwit.keep/{height}.ssw` must not see the scripts.
/// The node still serves them with the store secret.
#[test]
fn seqsigwit_window_file_is_not_plaintext() {
    let (dir, q) = temp_query("prune-window-secret");
    q.set_prune_seqsigwit(true).unwrap();
    let witness = b"window-secret-marker";
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 1, witness, &mut hashes);
    let raw = std::fs::read(q.store().path().join("seqsigwit.keep/0.ssw")).unwrap();
    assert!(
        !raw.windows(witness.len()).any(|w| w == witness.as_slice()),
        "keep-window file must not store the witness in the clear"
    );
    q.clear_seqsigwit_ram_window();
    let fk = q.block_tx_fks(Height(0)).unwrap()[0];
    assert_eq!(witness_of(&q, fk), vec![witness.to_vec()]);
    let _ = std::fs::remove_dir_all(dir);
}

/// Same reorg through the wire confirm path. Lookup skips Class A once the
/// body exists, and the spill still has to be rewritten from that block.
#[test]
fn wire_reorg_restores_the_archived_witness() {
    use bitcoin::absolute::LockTime;
    use bitcoin::block::{Header, Version};
    use bitcoin::{
        Amount, Block, CompactTarget, OutPoint, ScriptBuf, Sequence, Transaction, TxIn, TxMerkleNode,
        TxOut, Witness,
    };
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_query::accept_and_connect_block;

    fn coinbase(height: u32, tag: u8) -> Transaction {
        let mut ss = rbitcoin_consensus::bip34_height_script(height);
        ss.push(tag);
        Transaction {
            version: bitcoin::transaction::Version::ONE,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint::null(),
                script_sig: ScriptBuf::from_bytes(ss),
                sequence: Sequence::MAX,
                witness: Witness::new(),
            }],
            output: vec![TxOut {
                value: Amount::from_sat(50_0000_0000),
                script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
            }],
        }
    }
    fn mine(prev: bitcoin::BlockHash, time: u32, height: u32, tag: u8) -> Block {
        let bits = CompactTarget::from_consensus(0x207f_ffff);
        let mut block = Block {
            header: Header {
                version: Version::from_consensus(4),
                prev_blockhash: prev,
                merkle_root: TxMerkleNode::from_byte_array([0; 32]),
                time,
                bits,
                nonce: 0,
            },
            txdata: vec![coinbase(height, tag)],
        };
        block.header.merkle_root = block.compute_merkle_root().unwrap();
        let target = bitcoin::Target::from_compact(bits);
        for nonce in 0..u32::MAX {
            block.header.nonce = nonce;
            if block.header.validate_pow(target).is_ok() {
                break;
            }
        }
        block
    }

    let (dir, q) = temp_query("prune-wire-reorg");
    q.set_prune_seqsigwit(true).unwrap();
    let params = ChainParams::regtest();
    let genesis = rbitcoin_consensus::genesis_block(&params);
    accept_and_connect_block(&q, &params, Height(0), &genesis, Milestone::NONE).unwrap();
    let a = mine(genesis.block_hash(), 1_700_000_001, 1, 0x11);
    accept_and_connect_block(&q, &params, Height(1), &a, Milestone::NONE).unwrap();
    q.disconnect_tip().unwrap();
    let b = mine(genesis.block_hash(), 1_700_000_002, 1, 0x22);
    accept_and_connect_block(&q, &params, Height(1), &b, Milestone::NONE).unwrap();
    q.clear_seqsigwit_ram_window();
    let b_fk = q.block_tx_fks(Height(1)).unwrap()[0];
    let b_tx = q.get_tx(b_fk).unwrap();
    assert!(q.tx_input_at_fk(b_fk, &b_tx, 0).unwrap().script_sig.ends_with(&[0x22]));
    q.disconnect_tip().unwrap();
    accept_and_connect_block(&q, &params, Height(1), &a, Milestone::NONE).unwrap();
    q.clear_seqsigwit_ram_window();
    let a_fk = q.block_tx_fks(Height(1)).unwrap()[0];
    let a_tx = q.get_tx(a_fk).unwrap();
    assert!(
        q.tx_input_at_fk(a_fk, &a_tx, 0)
            .unwrap()
            .script_sig
            .ends_with(&[0x11]),
        "reconnecting A must serve A's script, not B's"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Master wrote `seqsigwit.window` in the clear. Enabling prune copies the
/// keep window from the stem again before it cuts that stem.
#[test]
fn master_plaintext_window_is_rewritten_before_the_cut() {
    let (dir, q) = temp_query("prune-master-plaintext");
    let witness: &[u8] = b"spar-witness-marker";
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 8, witness, &mut hashes);
    let tip = q.tip_height().unwrap().0;
    for h in 0..=tip {
        let fks = q.block_tx_fks(Height(h)).unwrap();
        let mut raw = Vec::new();
        for fk in fks {
            let (_tx, ins, _outs) = q.store().get_tx_full(fk).unwrap();
            let id = fk.get().unwrap();
            raw.extend_from_slice(&id.to_le_bytes());
            let mut enc = Vec::new();
            rbitcoin_store::encode_seqsigwit_with_secret(&ins, &mut enc, None);
            raw.extend_from_slice(&(enc.len() as u32).to_le_bytes());
            raw.extend_from_slice(&enc);
        }
        let path = q.store().path().join(format!("seqsigwit.window/{h}.bin"));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, raw).unwrap();
    }
    q.persist_pruneheight(u32::MAX).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    q.set_seqsigwit_keep_heights(Query::SEQSIGWIT_KEEP_HEIGHTS)
        .unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    assert_witness_stem_cut(&q);
    q.clear_seqsigwit_ram_window();
    let fk = q.block_tx_fks(Height(4)).unwrap()[0];
    assert_eq!(witness_of(&q, fk), vec![witness.to_vec()]);
    let _ = std::fs::remove_dir_all(dir);
}

/// A height at or below the prune height has no witness file on purpose.
/// Confirming it again is a no-op.
#[test]
fn confirm_of_a_pruned_height_stays_ok() {
    let (dir, q) = temp_query("prune-reconfirm-old");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, &[0x61], &mut hashes);
    q.set_pruneheight(Some(Height(0))).unwrap();
    assert!(!q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    let fk = q.confirm_block(Height(0), &hashes[0]).unwrap();
    assert_eq!(q.tip_height(), Some(Height(1)));
    assert_eq!(q.header_at_height(Height(0)).unwrap().unwrap().0, fk);
    assert!(!q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    let _ = std::fs::remove_dir_all(dir);
}

/// Turning prune on writes each keep file once. The stem rewrite is that write.
#[test]
fn enabling_prune_writes_each_keep_file_once() {
    let (dir, q) = temp_query("prune-one-write");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, &[0x41], &mut hashes);
    rbitcoin_query::arm_keep_io_trace();
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(rbitcoin_query::take_keep_writes(), 2);
    q.clear_seqsigwit_ram_window();
    let fk = q.block_tx_fks(Height(1)).unwrap()[0];
    assert_eq!(witness_of(&q, fk), vec![vec![0x41]]);
    let _ = std::fs::remove_dir_all(dir);
}

/// Coverage of one height reads that height file once, however many txs it holds.
#[test]
fn pruned_spill_cover_reads_the_height_file_once() {
    let (dir, q) = temp_query("prune-one-read");
    q.set_prune_seqsigwit(true).unwrap();
    let (header, ta) = coinbase_block(0, Fk::NULL, None);
    let mut second = ta.clone();
    second.tx.txid[30] = 0x22;
    q.connect_block(Height(0), &header, &[ta, second]).unwrap();
    assert_eq!(q.block_tx_fks(Height(0)).unwrap().len(), 2);
    rbitcoin_query::arm_keep_io_trace();
    q.confirm_block(Height(0), &header.hash).unwrap();
    assert_eq!(rbitcoin_query::take_keep_reads(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

/// A replacement block whose txid does not match the stored create is refused.
/// The stored txid stays, and the missing keep file stays missing.
#[test]
fn resubmit_rejects_a_coinbase_whose_txid_does_not_match() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_query::accept_and_connect_block;

    let (dir, q) = temp_query("prune-resubmit-txid");
    q.set_prune_seqsigwit(true).unwrap();
    let params = ChainParams::regtest();
    let genesis = rbitcoin_consensus::genesis_block(&params);
    accept_and_connect_block(&q, &params, Height(0), &genesis, Milestone::NONE).unwrap();
    let tx_fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let stored = q.store().txs.body_txid(tx_fk).unwrap();
    let spill = q.store().path().join("seqsigwit.keep/0.ssw");
    std::fs::remove_file(&spill).unwrap();
    q.clear_seqsigwit_ram_window();
    let mut evil = genesis.clone();
    evil.txdata[0].input[0].script_sig = bitcoin::ScriptBuf::from_bytes(vec![0x04, 1, 2, 3, 4]);
    assert_ne!(evil.txdata[0].compute_txid().to_byte_array(), stored);
    let header_fk = q.header_at_height(Height(0)).unwrap().unwrap().0;
    let err = q
        .note_pruned_archived_seqsigwit(header_fk, &evil)
        .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("txid"), "{err:?}");
    assert_eq!(q.store().txs.body_txid(tx_fk).unwrap(), stored);
    assert!(!spill.is_file());
    accept_and_connect_block(&q, &params, Height(0), &genesis, Milestone::NONE).unwrap();
    assert!(spill.is_file());
    assert_eq!(q.store().txs.body_txid(tx_fk).unwrap(), stored);
    let _ = std::fs::remove_dir_all(dir);
}

/// The wire facade used to reject a block that is already the tip once its
/// keep file was gone. Resubmitting that block writes the file again.
#[test]
fn resubmit_rewrites_a_missing_keep_file() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_query::accept_and_connect_block;

    let (dir, q) = temp_query("prune-resubmit-keep");
    q.set_prune_seqsigwit(true).unwrap();
    let params = ChainParams::regtest();
    let genesis = rbitcoin_consensus::genesis_block(&params);
    accept_and_connect_block(&q, &params, Height(0), &genesis, Milestone::NONE).unwrap();
    let spill = q.store().path().join("seqsigwit.keep/0.ssw");
    let before = std::fs::read(&spill).unwrap();
    std::fs::remove_file(&spill).unwrap();
    q.clear_seqsigwit_ram_window();
    accept_and_connect_block(&q, &params, Height(0), &genesis, Milestone::NONE).unwrap();
    q.clear_seqsigwit_ram_window();
    assert_eq!(std::fs::read(&spill).unwrap(), before);
    assert_eq!(q.tip_height(), Some(Height(0)));
    let _ = std::fs::remove_dir_all(dir);
}

/// Witness is not in the txid. A resubmit that adds a witness and skips the
/// commitment must not become the kept copy of this tip.
#[test]
fn resubmit_rejects_a_witness_without_a_commitment() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_query::accept_and_connect_block;

    let (dir, q) = temp_query("prune-resubmit-wit");
    q.set_prune_seqsigwit(true).unwrap();
    let params = ChainParams::regtest();
    let genesis = rbitcoin_consensus::genesis_block(&params);
    accept_and_connect_block(&q, &params, Height(0), &genesis, Milestone::NONE).unwrap();
    let spill = q.store().path().join("seqsigwit.keep/0.ssw");
    std::fs::remove_file(&spill).unwrap();
    q.clear_seqsigwit_ram_window();
    let mut evil = genesis.clone();
    evil.txdata[0].input[0].witness = bitcoin::Witness::from_slice(&[&[0u8; 32]]);
    assert_eq!(evil.block_hash(), genesis.block_hash());
    let err =
        accept_and_connect_block(&q, &params, Height(0), &evil, Milestone::NONE).unwrap_err();
    assert!(
        err.to_string().contains("missing witness commitment"),
        "{err}"
    );
    assert!(!spill.is_file());
    accept_and_connect_block(&q, &params, Height(0), &genesis, Milestone::NONE).unwrap();
    assert!(spill.is_file());
    let _ = std::fs::remove_dir_all(dir);
}

/// The append cache is empty on a later seal. The keep file is the witness.
/// A height at or below the prune height is not read. A missing file above
/// that height fails the seal.
#[test]
fn seal_uses_the_keep_file_when_the_append_cache_is_empty() {
    let (dir, q) = temp_query("prune-seal-cache-miss");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, &[0x5a], &mut hashes);
    let kept = q.block_tx_fks(Height(1)).unwrap();
    q.clear_seqsigwit_ram_window();
    q.note_seqsigwit_ram_for_confirmed(Height(1), &kept).unwrap();
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, kept[0]), vec![vec![0x5a]]);

    q.set_pruneheight(Some(Height(0))).unwrap();
    q.clear_seqsigwit_ram_window();
    q.note_seqsigwit_ram_for_confirmed(Height(1), &kept).unwrap();
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, kept[0]), vec![vec![0x5a]]);

    let dropped = q.block_tx_fks(Height(0)).unwrap();
    let err = q
        .note_seqsigwit_ram_for_confirmed(Height(0), &dropped)
        .unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");

    std::fs::remove_file(q.store().path().join("seqsigwit.keep/1.ssw")).unwrap();
    q.clear_seqsigwit_ram_window();
    let err = q
        .note_seqsigwit_ram_for_confirmed(Height(1), &kept)
        .unwrap_err();
    assert!(err.to_string().contains("window miss"), "{err}");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn spill_file_roundtrip_reads_the_row_and_rejects_a_short_row() {
    let (dir, q) = temp_query("spill-width");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, &[0x44], &mut hashes);
    q.set_prune_seqsigwit(true).unwrap();
    q.set_pruneheight(Some(Height(0))).unwrap();
    let fk = q.block_tx_fks(Height(1)).unwrap()[0];
    let tx = q.get_tx(fk).unwrap();
    let ins = vec![q.tx_input_at_fk(fk, &tx, 0).unwrap()];
    let rows = [(fk, ins.as_slice())];
    q.persist_seqsigwit_spill_height(Height(1), &rows).unwrap();
    q.clear_seqsigwit_ram_window();
    let got = q
        .seqsigwit_spill_inputs_with_count(fk, tx.input_count)
        .unwrap()
        .expect("spill row");
    assert_eq!(got[0].witness, vec![vec![0x44]]);
    let again = q.confirm_block(Height(1), &hashes[1]).unwrap();
    assert_eq!(again, q.tip_header_fk().unwrap().unwrap());
    let path = q.store().path().join("seqsigwit.keep/1.ssw");
    let mut raw = std::fs::read(&path).unwrap();
    raw.truncate(12);
    raw[8..12].copy_from_slice(&100u32.to_le_bytes());
    std::fs::write(&path, &raw).unwrap();
    match q.seqsigwit_spill_inputs_with_count(fk, tx.input_count) {
        Err(err) => assert!(
            err.to_string().contains("seqsigwit window miss"),
            "{err}"
        ),
        Ok(_) => panic!("a short spill row was read"),
    }
    match q.confirm_block(Height(1), &hashes[1]) {
        Err(err) => assert!(
            err.to_string().contains("seqsigwit window miss"),
            "{err}"
        ),
        Ok(_) => panic!("confirm treated a short spill as covering"),
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// `Fk(1)` is not allocated, so there is no height row. Prune mode reports
/// that as `Pruned { height: 0 }`, the empty-fence fallback.
fn missing_input() -> TxRecord {
    TxRecord {
        txid: [0u8; 32],
        version: 1,
        locktime: 0,
        input_count: 1,
        output_count: 0,
    }
}

/// Prune mode makes a full-body read miss. A create with no height is still
/// reported pruned, not missing.
#[test]
fn tx_input_at_a_missing_fk_is_pruned_when_prune_is_on() {
    let (dir, q) = temp_query("input-pruned-miss");
    q.set_prune_seqsigwit(true).unwrap();
    let err = q.tx_input_at_fk(Fk(1), &missing_input(), 0).unwrap_err();
    assert!(matches!(err, StoreError::Pruned { height: 0 }), "{err:?}");
    let _ = std::fs::remove_dir_all(dir);
}

/// With prune off, that same miss stays not-found.
#[test]
fn tx_input_at_a_missing_fk_is_not_found_when_prune_is_off() {
    let (dir, q) = temp_query("input-absent-miss");
    assert!(!q.prune_seqsigwit());
    let err = q.tx_input_at_fk(Fk(1), &missing_input(), 0).unwrap_err();
    assert!(matches!(err, StoreError::NotFound), "{err:?}");
    let _ = std::fs::remove_dir_all(dir);
}

/// A pin at the prune height strands an unsealed tweak index. A pin above
/// that height does not.
#[test]
fn unpin_at_the_prune_height_strands_an_unsealed_tweak() {
    let (dir, q) = temp_query("unpin-at-fence");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, b"unpin-fence", &mut hashes);
    q.publish_seqsigwit_pin(0, hashes[0]).unwrap();
    q.publish_seqsigwit_pin(1, hashes[1]).unwrap();
    q.set_pruneheight(Some(Height(0))).unwrap();
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    let err = q.unpin_seqsigwit_height(0).unwrap_err();
    assert!(err.to_string().contains("has not sealed"), "{err}");
    assert!(q.seqsigwit_pin_contains(0));
    assert!(q.unpin_seqsigwit_height(1).unwrap());
    assert!(!q.seqsigwit_pin_contains(1));
    let _ = std::fs::remove_dir_all(dir);
}

/// An empty milestone path reads the confirmed header.
#[test]
fn milestone_header_reads_the_confirmed_chain_when_the_path_is_empty() {
    let (dir, q) = temp_query("milestone-empty-path");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 1, b"milestone-chain", &mut hashes);
    assert!(!q.has_milestone_path());
    assert_eq!(q.milestone_header_at(0), Some(hashes[0]));
    let _ = std::fs::remove_dir_all(dir);
}

/// The stem still needs a cut, the locator is empty, and the keep window is
/// exactly the tip. A missing tip file has to fail that sync.
#[test]
fn keep_sync_refuses_a_missing_file_when_the_window_is_the_tip() {
    let (dir, q) = temp_query("keep-sync-tip");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, b"keep-sync", &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(1)));
    q.store().txs.clear_durable_seqsigwit().unwrap();
    assert!(q.store().txs.seqsigwit_stem_needs_release());
    q.set_pruneheight(Some(Height(0))).unwrap();
    // Connect ran with prune off, so the tip keep file was never written.
    let path = q.seqsigwit_spill_file(1).unwrap();
    assert!(!path.is_file(), "{}", path.display());
    let err = q.release_pruned_seqsigwit_stem().unwrap_err();
    match err {
        StoreError::Io { path, .. } => {
            assert!(
                path.ends_with("seqsigwit.keep/1.ssw"),
                "{}",
                path.display()
            );
        }
        other => panic!("expected the tip keep open to fail, got {other:?}"),
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// The queued body is the one whose hash matches.
#[test]
fn block_queue_payload_matches_the_enqueued_hash() {
    let (dir, q) = temp_query("bq-payload-hash");
    let hash = [0xabu8; 32];
    let body = b"queued-body";
    q.block_queue_enqueue(4, hash, 1, body).unwrap();
    assert_eq!(
        q.block_queue_payload_by_hash(&hash).unwrap().as_deref(),
        Some(body.as_slice())
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Prune mode is on. Nine blocks sit inside the 288-height keep window, so this drops nothing.
fn tip_in_prune_mode(
    label: &str,
) -> (rbitcoin_query::testutil::TempDir, Query, Vec<[u8; 32]>) {
    let (dir, q) = temp_query(label);
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 9, b"pin-fence", &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(8)));
    (dir, q, hashes)
}

fn reopen_at(
    dir: &rbitcoin_query::testutil::TempDir,
    q: Query,
    tip: u32,
) -> Result<Query, QueryError> {
    q.store().sync_spend_durable(tip).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    Query::open_or_create_tiny(dir.path())
}

/// A pin whose height is the tip names that block, so open keeps it.
#[test]
fn seqsigwit_pin_at_the_tip_stays() {
    let (dir, q, hashes) = tip_in_prune_mode("pin-at-tip");
    let tip = q.tip_height().unwrap().0;
    assert_eq!(tip, 8);
    q.publish_seqsigwit_pin(tip, hashes[tip as usize]).unwrap();
    let q = reopen_at(&dir, q, tip).expect("a pin at the tip stays");
    assert_eq!(q.tip_height(), Some(Height(tip)));
    assert!(q.seqsigwit_pin_contains(tip));
    let _ = std::fs::remove_dir_all(dir);
}

/// With the stem cut, the keep check starts at the fence. A missing file
/// at that single tip height fails open.
#[test]
fn open_requires_the_keep_file_when_the_window_is_only_the_tip() {
    let (dir, q, _hashes) = tip_in_prune_mode("keep-only-tip");
    let tip = q.tip_height().unwrap().0;
    assert_eq!(tip, 8);
    assert_eq!(q.store().txs.seqsigwit_loc.count(), 0);
    q.persist_pruneheight(tip - 1).unwrap();
    let path = q.seqsigwit_spill_file(tip).unwrap();
    assert!(path.is_file(), "{}", path.display());
    std::fs::remove_file(&path).unwrap();
    let err = match reopen_at(&dir, q, tip) {
        Ok(_) => panic!("open skipped the tip keep file"),
        Err(err) => err,
    };
    assert!(
        matches!(err, StoreError::Corrupt("seqsigwit window miss")),
        "{err:?}"
    );
    let _ = std::fs::remove_dir_all(dir);
}
