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

const SEED_WITNESS: &[u8] = &[0x55; 72];

struct PruneChainSeed {
    _dir: rbitcoin_query::testutil::TempDir,
    hashes: Vec<[u8; 32]>,
}

fn open_seed(
    seed: &PruneChainSeed,
    label: &str,
) -> (rbitcoin_query::testutil::TempDir, Query, Vec<[u8; 32]>) {
    let dir = rbitcoin_query::testutil::TempDir::labeled(label).unwrap();
    rbitcoin_store::testutil::copy_store_tree(seed._dir.path(), dir.path());
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    (dir, q, seed.hashes.clone())
}

fn flush_seed(q: Query) {
    let tip = q.tip_height().unwrap().0;
    q.store().sync_spend_durable(tip).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
}

fn unpruned_288_seed() -> &'static PruneChainSeed {
    static SEED: std::sync::OnceLock<PruneChainSeed> = std::sync::OnceLock::new();
    SEED.get_or_init(|| {
        let (dir, q) = temp_query("prune-seed-unpruned-288");
        let mut hashes = Vec::new();
        connect_range(
            &q,
            Fk::NULL,
            None,
            Query::SEQSIGWIT_KEEP_HEIGHTS,
            SEED_WITNESS,
            &mut hashes,
        );
        flush_seed(q);
        PruneChainSeed { _dir: dir, hashes }
    })
}

fn unpruned_300_seed() -> &'static PruneChainSeed {
    static SEED: std::sync::OnceLock<PruneChainSeed> = std::sync::OnceLock::new();
    SEED.get_or_init(|| {
        let (dir, q, mut hashes) = open_seed(unpruned_288_seed(), "prune-seed-unpruned-300");
        let (prev, parent) = resume(&q, &mut hashes);
        connect_range(
            &q,
            prev,
            Some(parent),
            300 - Query::SEQSIGWIT_KEEP_HEIGHTS,
            SEED_WITNESS,
            &mut hashes,
        );
        flush_seed(q);
        PruneChainSeed { _dir: dir, hashes }
    })
}

fn pruned_288_seed() -> &'static PruneChainSeed {
    static SEED: std::sync::OnceLock<PruneChainSeed> = std::sync::OnceLock::new();
    SEED.get_or_init(|| {
        let (dir, q) = temp_query("prune-seed-pruned-288");
        q.set_prune_seqsigwit(true).unwrap();
        let mut hashes = Vec::new();
        connect_range(
            &q,
            Fk::NULL,
            None,
            Query::SEQSIGWIT_KEEP_HEIGHTS,
            SEED_WITNESS,
            &mut hashes,
        );
        flush_seed(q);
        PruneChainSeed { _dir: dir, hashes }
    })
}

fn prune_life_window(q: Query, dir: &rbitcoin_query::testutil::TempDir, hashes: &mut Vec<[u8; 32]>) -> Query {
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
    let _ = prev;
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

fn connect_300_persist_and_reopen(
    label: &str,
    persisted_ph: u32,
) -> (rbitcoin_query::testutil::TempDir, Query, u32, u64) {
    let (dir, q, _hashes) = open_seed(unpruned_300_seed(), label);
    let tip = q.tip_height().unwrap().0;
    let body_before = std::fs::metadata(q.store().path().join("seqsigwit.body"))
        .unwrap()
        .len();
    assert!(body_before > rbitcoin_store::file::FILE_HEADER_LEN as u64);
    q.persist_pruneheight(persisted_ph).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    let body_after = std::fs::metadata(q.store().path().join("seqsigwit.body"))
        .unwrap()
        .len();
    assert_eq!(body_after, body_before, "{label}: open cut an interrupted stem");
    (dir, q, tip, body_before)
}

struct PruneLogCaptureGuard;
impl Drop for PruneLogCaptureGuard {
    fn drop(&mut self) {
        rbitcoin_log::capture_logs(false);
    }
}

fn persist_prune_spill_range(q: &Query, lo: u32, hi: u32, skip: Option<u32>) {
    for h in lo..=hi {
        if skip == Some(h) {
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
}

/// Interrupted-stem reopen contracts across keep-depth changes: unset watermark
/// with wider keep preserves genesis; wide watermark (`0`) restarted smaller
/// finishes the cut without copying the wide window; narrow watermark is not
/// lowered by a wider keep.
#[test]
fn interrupted_keep_watermark_reopen_contracts() {
    // 1. Unset watermark + wider keep (400) keeps genesis and waits for set_prune_seqsigwit.
    let (_dir, q, tip, body_before) = connect_300_persist_and_reopen("prune-keep-reopen", u32::MAX);
    assert!((Query::SEQSIGWIT_KEEP_HEIGHTS..400).contains(&tip), "{tip}");
    assert!(q.prune_seqsigwit() && q.pruneheight().is_none());
    q.set_seqsigwit_keep_heights(400).unwrap();
    assert_eq!(
        std::fs::metadata(q.store().path().join("seqsigwit.body")).unwrap().len(),
        body_before,
        "setting depth cut before prune startup"
    );
    q.set_prune_seqsigwit(true).unwrap();
    assert_witness_stem_cut(&q);
    assert_eq!(q.pruneheight(), None);
    let genesis = q.block_tx_fks(Height(0)).unwrap()[0];
    assert_eq!(witness_of(&q, genesis), vec![SEED_WITNESS.to_vec()]);

    // 2. Wide watermark (0) restarted with default smaller keep finishes the cut.
    let (_dir, q, tip, _) = connect_300_persist_and_reopen("prune-interrupted-wide", 0);
    assert!(tip > Query::SEQSIGWIT_KEEP_HEIGHTS, "{tip}");
    q.set_seqsigwit_keep_heights(Query::SEQSIGWIT_KEEP_HEIGHTS).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    let ph = tip - Query::SEQSIGWIT_KEEP_HEIGHTS;
    assert_eq!(q.pruneheight(), Some(Height(ph)));
    assert_witness_stem_cut(&q);
    assert!(!q.store().path().join("seqsigwit.keep/1.ssw").exists());
    assert!(matches!(
        q.reconstruct_block_at_height(Height(ph)).unwrap_err(),
        StoreError::Pruned { height } if height == ph
    ));
    let kept = q.reconstruct_block_at_height(Height(ph + 1)).unwrap();
    assert_eq!(kept.txdata[0].input[0].witness.to_vec(), vec![SEED_WITNESS.to_vec()]);

    // 3. Narrow persisted watermark is not lowered when a later start widens keep.
    let narrow_ph = 299 - Query::SEQSIGWIT_KEEP_HEIGHTS;
    let wider = Query::SEQSIGWIT_KEEP_HEIGHTS + 2;
    let (_dir, q, tip, _) = connect_300_persist_and_reopen("prune-interrupted-narrow", narrow_ph);
    assert!(tip >= wider, "{tip}");
    q.set_seqsigwit_keep_heights(wider).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(q.pruneheight(), Some(Height(narrow_ph)));
    assert_witness_stem_cut(&q);
    let would_keep = tip - wider + 1;
    assert!(would_keep < narrow_ph + 1, "{would_keep} {narrow_ph}");
    assert!(!q.store().path().join(format!("seqsigwit.keep/{would_keep}.ssw")).exists());
    assert!(matches!(
        q.reconstruct_block_at_height(Height(narrow_ph)).unwrap_err(),
        StoreError::Pruned { height } if height == narrow_ph
    ));
    let kept = q.reconstruct_block_at_height(Height(narrow_ph + 1)).unwrap();
    assert_eq!(kept.txdata[0].input[0].witness.to_vec(), vec![SEED_WITNESS.to_vec()]);
}

/// Wider-keep refusal with tweaks respects an already-higher on-disk watermark
/// without cutting the stem, and picks its message from the caller's origin.
#[test]
fn wider_keep_refusal_watermark_and_caller_origin() {
    // 1. On-disk watermark above wider keep's prediction refuses without cutting stem.
    let (dir, q, mut hashes) = open_seed(unpruned_288_seed(), "prune-wider-tweak-floor");
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 3, SEED_WITNESS, &mut hashes);
    let tip = q.tip_height().unwrap().0;
    let disk_ph = tip - Query::SEQSIGWIT_KEEP_HEIGHTS;
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    for h in 0..disk_ph {
        let header = q.header_at_height(Height(h)).unwrap().unwrap().0;
        q.put_sp_tweaks_block(Height(h), header, &[Some([0x02; 33])]).unwrap();
    }
    assert_eq!(q.tweak_index_next(), Some(disk_ph));
    let body_before = std::fs::metadata(q.store().path().join("seqsigwit.body")).unwrap().len();
    q.persist_pruneheight(disk_ph).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);

    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(
        std::fs::metadata(q.store().path().join("seqsigwit.body")).unwrap().len(),
        body_before
    );
    let wider = Query::SEQSIGWIT_KEEP_HEIGHTS + 1;
    q.set_seqsigwit_keep_heights(wider).unwrap();
    assert!(tip - wider < disk_ph);
    let err = q.refuse_adding_prune_with_tweaks(Height(0)).unwrap_err();
    assert!(err.to_string().contains("does not cover"), "{err}");
    assert!(!err.to_string().contains("wider"), "{err}");
    assert_eq!(
        std::fs::metadata(q.store().path().join("seqsigwit.body")).unwrap().len(),
        body_before
    );
    assert_eq!(q.pruneheight(), Some(Height(disk_ph)));
    let genesis = q.block_tx_fks(Height(0)).unwrap()[0];
    assert_eq!(
        q.store().txs.seqsigwit_inputs_from_stem(genesis).unwrap()[0].witness,
        vec![SEED_WITNESS.to_vec()]
    );

    // 2. Caller's origin (not stored default) picks the "wider" refusal message.
    let (dir, q, mut hashes) = open_seed(unpruned_288_seed(), "prune-wider-origin");
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 2, SEED_WITNESS, &mut hashes);
    let tip = q.tip_height().unwrap().0;
    assert!(0 < tip - Query::SEQSIGWIT_KEEP_HEIGHTS);
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    q.set_sptweaks_enabled(false, Height(0)).unwrap();
    q.persist_pruneheight(0).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(q.prune_seqsigwit() && q.store().txs.seqsigwit_loc.count() > 0);
    assert_eq!(q.pruneheight(), Some(Height(0)));
    let err = q.refuse_adding_prune_with_tweaks(Height(1)).unwrap_err();
    assert!(err.to_string().contains("wider"), "{err}");
}

/// `flush_tip` stats only heights sealed since the last flush (even when older
/// keep files are missing), both on normal connects and after a tip disconnect.
#[test]
fn flush_tip_stats_sealed_batch_across_normal_and_reorg() {
    // 1. Already-flushed heights are not re-statted; newly persisted height is statted.
    let (_dir, q) = temp_query("prune-flush-tip-only");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, &[0x31], &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(1)));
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
    assert!(q.tx_input_at_fk(fk, &tx, 0).unwrap_err().to_string().contains("window miss"));

    q.persist_seqsigwit_spill_height(Height(1), &[(fk, std::slice::from_ref(&inp))])
        .unwrap();
    let saved = std::fs::read(&sealed).unwrap();
    std::fs::remove_file(&sealed).unwrap();
    assert!(q.flush_tip(None).unwrap_err().to_string().contains("window miss"));
    assert!(!old.is_file());
    std::fs::write(&sealed, saved).unwrap();
    q.flush_tip(None).unwrap();
    assert!(!old.is_file() && sealed.is_file());
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, fk), vec![vec![0x31]]);

    // 2. Reorg past flush mark clears pending heights and stats only the replacement block.
    let (_dir, q) = temp_query("prune-flush-reorg");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 3, &[0x31], &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(2)));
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
    let fk2 = q.connect_block(Height(h), &header, &[ta]).unwrap();
    assert_eq!(q.tip_height(), Some(Height(h)));
    assert!(!older.is_file() && q.store().path().join(format!("seqsigwit.keep/{h}.ssw")).is_file());
    q.flush_tip(None).unwrap();
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, fk2), vec![vec![0x32]]);
}

/// The startup cap is the gap through the tip. A shorter keep whose new
/// drop is inside that cap still has to seal those rows before the advance.
/// A cap that does not reach the new drop leaves the files and tells the
/// operator to raise the keep.
#[test]
fn a_shorter_keep_seals_through_the_new_drop_before_it_advances() {
    let _gate = rbitcoin_consensus::script_pool::steal_test_gate();
    let (_dir, q, mut hashes) = open_seed(pruned_288_seed(), "prune-short-keep-repair");
    let wide = Query::SEQSIGWIT_KEEP_HEIGHTS + 3;
    q.set_seqsigwit_keep_heights(wide).unwrap();
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 3, &[0x41], &mut hashes);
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
}

/// Keep depth floor/raising without restoring dropped heights, archive-to-prune
/// stem cut persistence, and once-only cut logging.
#[test]
fn enabling_prune_keep_depth_stem_cut_and_cut_log() {
    // 1. Keep depth floor (<288 refused), wider keep holds genesis, raising keep does not restore.
    let err = {
        let (_dir, q) = temp_query("prune-keep-floor");
        q.set_seqsigwit_keep_heights(287).unwrap_err().to_string()
    };
    assert!(err.contains("below 288"), "{err}");

    let (_dir, q, mut hashes) = open_seed(pruned_288_seed(), "prune-keep-wider");
    q.set_seqsigwit_keep_heights(289).unwrap();
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 1, SEED_WITNESS, &mut hashes);
    assert_eq!((q.tip_height(), q.pruneheight()), (Some(Height(288)), None));
    assert_eq!(
        witness_of(&q, q.block_tx_fks(Height(0)).unwrap()[0]),
        vec![SEED_WITNESS.to_vec()]
    );
    q.set_seqsigwit_keep_heights(288).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    assert_eq!(q.pruneheight(), Some(Height(0)));
    assert!(matches!(
        q.reconstruct_block_at_height(Height(0)).unwrap_err(),
        StoreError::Pruned { height: 0 }
    ));
    q.set_seqsigwit_keep_heights(576).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    assert_eq!(q.pruneheight(), Some(Height(0)));
    assert!(matches!(
        q.reconstruct_block_at_height(Height(0)).unwrap_err(),
        StoreError::Pruned { height: 0 }
    ));

    // 2. Enabling prune on an archived chain cuts the stem and persists across reopen + connect.
    let (dir, q, mut hashes) = open_seed(unpruned_300_seed(), "prune-cut-on-enable");
    let (n_tx, n_in, n_id) = (
        q.store().txs.count(),
        q.store().txs.input.count(),
        q.store().txs.txids.count(),
    );
    let tip = q.tip_height().unwrap().0;
    q.set_prune_seqsigwit(true).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    let ph = q.pruneheight().unwrap().0;
    assert_eq!(ph, tip - Query::SEQSIGWIT_KEEP_HEIGHTS);
    assert_eq!(
        (q.store().txs.count(), q.store().txs.input.count(), q.store().txs.txids.count()),
        (n_tx, n_in, n_id)
    );
    assert_witness_stem_cut(&q);
    assert_eq!(
        q.reconstruct_block_at_height(Height(tip)).unwrap().txdata[0].input[0].witness.to_vec(),
        vec![SEED_WITNESS.to_vec()]
    );
    assert!(matches!(
        q.reconstruct_block_at_height(Height(ph)).unwrap_err(),
        StoreError::Pruned { height } if height == ph
    ));
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_witness_stem_cut(&q);
    assert_eq!(q.store().txs.count(), n_tx);
    connect_range(
        &q,
        q.tip_header_fk().unwrap().unwrap(),
        Some(hashes[tip as usize]),
        1,
        &[0x43],
        &mut hashes,
    );
    assert_witness_stem_cut(&q);

    // 3. Cutting the witness stem logs once; repeating set_prune_seqsigwit does not log again.
    let (_dir, q) = temp_query("prune-cut-log");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, &[0x11], &mut hashes);
    let _guard = PruneLogCaptureGuard;
    rbitcoin_log::capture_logs(true);
    q.set_prune_seqsigwit(true).unwrap();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(logs.iter().any(|(_, line)| line.contains("cut the witness stem")), "{logs:?}");
    rbitcoin_log::capture_logs(true);
    q.set_prune_seqsigwit(true).unwrap();
    let again = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(again.iter().all(|(_, line)| !line.contains("cut the witness stem")), "{again:?}");
}

/// Interrupted stem recovery: missing keep-window file refilled before cut,
/// leftover zero-locator cut finished on open, and open cut log counting the
/// on-disk watermark window rather than the 288 default.
#[test]
fn interrupted_stem_refill_zero_locator_and_cut_log() {
    // 1. Fat stem with one missing keep file: open leaves stem; set_prune refills then cuts.
    let (dir, q, _hashes) = open_seed(unpruned_300_seed(), "prune-refill-cut");
    let n_tx = q.store().txs.count();
    let tip = q.tip_height().unwrap().0;
    let ph = tip - Query::SEQSIGWIT_KEEP_HEIGHTS;
    let missing = tip - 1;
    persist_prune_spill_range(&q, ph + 1, tip, Some(missing));
    std::fs::write(q.store().path().join("seqsigwit.prune"), ph.to_le_bytes()).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(
        std::fs::metadata(q.store().path().join("seqsigwit.body")).unwrap().len()
            > rbitcoin_store::file::FILE_HEADER_LEN as u64
    );
    assert!(!q.store().path().join(format!("seqsigwit.keep/{missing}.ssw")).is_file());
    q.set_prune_seqsigwit(true).unwrap();
    assert!(q.store().path().join(format!("seqsigwit.keep/{missing}.ssw")).is_file());
    assert_witness_stem_cut(&q);
    assert_eq!(q.store().txs.count(), n_tx);
    assert_eq!(
        q.reconstruct_block_at_height(Height(missing)).unwrap().txdata[0].input[0].witness.to_vec(),
        vec![SEED_WITNESS.to_vec()]
    );

    // 2. Zero-locator body cut finishes on open and logs the watermark window size (tip).
    let (dir, q, _hashes) = open_seed(unpruned_300_seed(), "prune-open-cut-log");
    let tip = q.tip_height().unwrap().0;
    persist_prune_spill_range(&q, 1, tip, None);
    q.persist_pruneheight(0).unwrap();
    q.store().txs.seqsigwit_loc.truncate_to_count(0).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    let _guard = PruneLogCaptureGuard;
    rbitcoin_log::capture_logs(true);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_witness_stem_cut(&q);
    assert!(
        logs.iter().any(|(_, line)| line.contains(&format!("keeping the last {tip} blocks"))),
        "{logs:?}"
    );

    // 3. Zero-locator with default-window watermark finishes cut on open and serves tip/prunes ph.
    let (dir, q, _hashes) = open_seed(unpruned_300_seed(), "prune-loc-already-zero");
    let n_tx = q.store().txs.count();
    let tip = q.tip_height().unwrap().0;
    let ph = tip - Query::SEQSIGWIT_KEEP_HEIGHTS;
    persist_prune_spill_range(&q, ph + 1, tip, None);
    q.persist_pruneheight(ph).unwrap();
    q.store().txs.seqsigwit_loc.truncate_to_count(0).unwrap();
    assert!(
        std::fs::metadata(q.store().path().join("seqsigwit.body")).unwrap().len()
            > rbitcoin_store::file::FILE_HEADER_LEN as u64
    );
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_witness_stem_cut(&q);
    assert_eq!(q.store().txs.count(), n_tx);
    assert_eq!(
        q.reconstruct_block_at_height(Height(tip)).unwrap().txdata[0].input[0].witness.to_vec(),
        vec![SEED_WITNESS.to_vec()]
    );
    assert!(matches!(
        q.reconstruct_block_at_height(Height(ph)).unwrap_err(),
        StoreError::Pruned { height } if height == ph
    ));
}

/// Lost sidecar floor inference: stray files below the run or a missing tip
/// file preserve the highest contiguous run floor; a shorter keep does not
/// delete tweak-repair files; an unreadable `seqsigwit.keep` path fails startup.
#[test]
fn lost_sidecar_file_floor_and_unreadable_window_guards() {
    // 1. Lost sidecar + stray files + wider keep keeps the existing file floor.
    let (dir, q, _hashes) = open_seed(unpruned_300_seed(), "prune-file-floor");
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
    q.set_seqsigwit_keep_heights(Query::SEQSIGWIT_KEEP_HEIGHTS + 288).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(q.pruneheight(), Some(Height(ph)));
    let msg = q.set_sptweaks_enabled(true, Height(0)).unwrap_err().to_string();
    assert!(msg.contains("does not cover") || msg.contains("taproot"), "{msg}");

    // 2. Missing tip file + strays below gap still preserves the high-run floor.
    let (dir, q, _hashes) = open_seed(unpruned_300_seed(), "prune-missing-tip-floor");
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
    q.set_seqsigwit_keep_heights(Query::SEQSIGWIT_KEEP_HEIGHTS + 2).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(q.pruneheight(), Some(Height(ph)));

    // 3. Lost sidecar restarted with smaller keep leaves repair copy intact for tweaks.
    let (dir, q, _hashes) = open_seed(unpruned_300_seed(), "prune-lost-sidecar-narrower");
    let tip = q.tip_height().unwrap().0;
    let wider = Query::SEQSIGWIT_KEEP_HEIGHTS + 2;
    let old_ph = tip - wider;
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    for h in 0..=old_ph {
        let header = q.header_at_height(Height(h)).unwrap().unwrap().0;
        q.put_sp_tweaks_block(Height(h), header, &[Some([0x02; 33])]).unwrap();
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
    q.set_seqsigwit_keep_heights(Query::SEQSIGWIT_KEEP_HEIGHTS).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(q.pruneheight(), Some(Height(old_ph)));
    assert!(repair.is_file());
    q.set_sptweaks_enabled(true, Height(0)).expect("index covers restored floor");
    assert!(q.refuse_prune_advance_past_tweaks().unwrap_err().to_string().contains("does not cover"));
    assert!(repair.is_file());

    // 4. Non-directory seqsigwit.keep path fails startup instead of clearing floor.
    let (_dir, q) = temp_query("prune-window-unreadable");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 4, &[0x4b], &mut hashes);
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(q.pruneheight(), None);
    assert_witness_stem_cut(&q);
    let window = q.store().path().join("seqsigwit.keep");
    std::fs::remove_dir_all(&window).unwrap();
    std::fs::write(&window, b"not a directory").unwrap();
    q.set_seqsigwit_keep_heights(Query::SEQSIGWIT_KEEP_HEIGHTS + 288).unwrap();
    let err = q.set_prune_seqsigwit(true).unwrap_err();
    assert!(err.to_string().contains("seqsigwit.keep"), "{err}");
    assert_eq!(q.pruneheight(), None);
}

/// Hard safety refusals: failed Class A sync latches prune release, a short
/// witness locator below tip refuses open (reindex), and a missing keep file
/// under a cut stem with no prune height refuses open.
#[test]
fn prune_release_class_a_latch_short_locator_and_missing_keep_guards() {
    // 1. Failed Class A sync latches set_prune_seqsigwit.
    let (_dir, q) = temp_query("prune-latched");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 20, &[0x47], &mut hashes);
    let spent = q.store().txs.spent.body.io_handle();
    rbitcoin_store::io_handle::arm_fail_sync(spent, 1);
    assert!(q.store().txs.sync_class_a_data().is_err());
    rbitcoin_store::io_handle::disarm_handle(spent);
    assert!(q.set_prune_seqsigwit(true).is_err());

    // 2. Short witness locator below tip refuses open and asks for reindex.
    let (dir, q) = temp_query("prune-loc-prefix");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 20, &[0x47], &mut hashes);
    q.store().txs.seqsigwit_loc.truncate_to_count(12).unwrap();
    q.persist_pruneheight(u32::MAX).unwrap();
    q.store().sync_spend_durable(19).unwrap();
    drop(q);
    let err = Query::open_or_create_tiny(dir.path()).err().expect("refuse short loc");
    assert!(err.to_string().contains("reindex"), "{err}");

    // 3. Cut stem with unset prune height refuses open when a keep file is missing.
    let (dir, q) = temp_query("prune-open-hole-no-ph");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 9, b"hole", &mut hashes);
    assert_eq!((q.tip_height(), q.pruneheight(), q.store().txs.seqsigwit_loc.count()), (Some(Height(8)), None, 0));
    std::fs::remove_file(q.store().path().join("seqsigwit.keep/3.ssw")).unwrap();
    q.store().sync_spend_durable(8).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let err = Query::open_or_create_tiny(dir.path()).err().expect("refuse missing keep");
    assert!(err.to_string().contains("window miss"), "{err}");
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

/// Enabling prune, creating the first spill, spilling a later height, and
/// confirming a multi-height batch all sync `seqsigwit.keep` once and only
/// sync `store/` after creating the window dirent.
#[test]
#[cfg(unix)]
fn prune_spill_and_confirm_window_dirent_fsync_order() {
    // 1. Enabling prune syncs the window dirent before cutting the stem.
    let (_dir1, q1) = temp_query("prune-fsync-parent");
    let mut hashes = Vec::new();
    connect_range(&q1, Fk::NULL, None, 2, &[0x49], &mut hashes);
    rbitcoin_store::file::arm_fsync_dir_trace();
    q1.set_prune_seqsigwit(true).unwrap();
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    assert_witness_stem_cut(&q1);
    assert_store_synced_after_window(q1.store().path(), &synced);

    // 2. First spill creates `seqsigwit.keep` and syncs window then `store/`;
    // a later spill syncs only the window directory.
    let (_dir2, q2) = temp_query("prune-fsync-spill");
    hashes.clear();
    connect_range(&q2, Fk::NULL, None, 2, &[0x49], &mut hashes);
    let window2 = q2.store().path().join("seqsigwit.keep");
    rbitcoin_store::file::arm_fsync_dir_trace();
    q2.persist_seqsigwit_spill_height(Height(0), &[]).unwrap();
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    assert!(window2.join("0.ssw").is_file());
    assert_store_synced_after_window(q2.store().path(), &synced);
    assert_eq!(synced.iter().filter(|p| p.as_path() == window2).count(), 1);

    rbitcoin_store::file::arm_fsync_dir_trace();
    q2.persist_seqsigwit_spill_height(Height(1), &[]).unwrap();
    let later = rbitcoin_store::file::take_fsynced_dirs();
    assert!(later.iter().any(|p| p.as_path() == window2));
    assert!(
        later.iter().all(|p| p != q2.store().path()),
        "a later spill must not fsync store/; synced {later:?}"
    );

    // 3. Multi-height confirm batch syncs the window directory once, then `store/`.
    let (_dir3, q3) = temp_query("prune-fsync-batch");
    q3.set_prune_seqsigwit(true).unwrap();
    let (h0, t0) = coinbase_block(0, Fk::NULL, None);
    let fk0 = q3.commit_class_a_only(&h0, std::slice::from_ref(&t0)).unwrap();
    let (h1, t1) = coinbase_block(1, fk0, Some(h0.hash));
    let fk1 = q3.commit_class_a_only(&h1, std::slice::from_ref(&t1)).unwrap();
    let run = vec![
        prepared_at(&q3, Height(0), fk0),
        prepared_at(&q3, Height(1), fk1),
    ];
    rbitcoin_store::file::arm_fsync_dir_trace();
    q3.confirm_blocks_run(&run).unwrap();
    let batch_synced = rbitcoin_store::file::take_fsynced_dirs();
    let window3 = q3.store().path().join("seqsigwit.keep");
    assert_eq!(q3.tip_height(), Some(Height(1)));
    assert!(window3.join("0.ssw").is_file() && window3.join("1.ssw").is_file());
    assert_eq!(
        batch_synced.iter().filter(|p| p.as_path() == window3).count(),
        1
    );
    assert_store_synced_after_window(q3.store().path(), &batch_synced);
}

/// Tweaks hold height-0 witness until sealed, and a held prune survives reopen
/// without unlinking the keep file needed for tweak repair.
#[test]
fn tweaks_hold_seal_and_reopen_keep_window() {
    let n = Query::SEQSIGWIT_KEEP_HEIGHTS + 1;

    // 1. Lagging tweaks hold height 0 until sealed, then prune advances to 0.
    let (_dir, q, mut hashes) = open_seed(pruned_288_seed(), "prune-tweak-hold");
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 1, &[0x71], &mut hashes);
    assert_eq!((q.tip_height(), q.tweak_index_next(), q.pruneheight()), (Some(Height(n - 1)), Some(0), None));
    assert!(q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    let header0 = q.header_at_height(Height(0)).unwrap().unwrap().0;
    q.put_sp_tweaks_block(Height(0), header0, &[Some([0x02; 33])]).unwrap();
    assert_eq!(q.tweak_index_next(), Some(1));
    q.prune_seqsigwit_after_tweak_seal().unwrap();
    assert_eq!(q.pruneheight(), Some(Height(0)));
    assert!(!q.store().path().join("seqsigwit.keep/0.ssw").exists());
    assert!(q.store().path().join("seqsigwit.keep/1.ssw").is_file());

    // 2. Restarting with a held prune keeps 0.ssw and still allows enabling tweaks.
    let (dir, q, mut hashes) = open_seed(pruned_288_seed(), "prune-hold-reopen");
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 1, &[0x71], &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(n - 1)));
    let spill = q.store().path().join("seqsigwit.keep/0.ssw");
    assert!(spill.is_file() && q.pruneheight().is_none() && q.tweak_index_next() == Some(0));
    q.store().sync_spend_durable(q.tip_height().unwrap().0).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    assert!(spill.is_file() && q.pruneheight().is_none());
    q.set_sptweaks_enabled(true, Height(0)).expect("tweaks still cover chain");
    assert_eq!(q.tweak_index_next(), Some(0));
    assert!(spill.is_file());
}

/// Direct-mode tweak seal only prunes up to the flushed tip, and a cut stem
/// with a lost watermark refuses enabling tweaks before creating tweak files.
#[test]
fn direct_tweak_seal_and_cut_without_watermark_guards() {
    let keep = Query::SEQSIGWIT_KEEP_HEIGHTS;

    // 1. Direct mode publishes RAM tip before flush; tweak seal waits for join_tip_flush.
    let (_dir, q, mut hashes) = open_seed(pruned_288_seed(), "prune-tweak-seal-direct");
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    assert_eq!((q.tip_height(), q.sealed_tip.get()), (Some(Height(keep - 1)), Some(Height(keep - 1))));
    q.enter_direct_index_mode_sh(false).unwrap();
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 1, &[0x73], &mut hashes);
    assert_eq!((q.tip_height(), q.sealed_tip.get(), q.pruneheight()), (Some(Height(keep)), Some(Height(keep - 1)), None));
    assert!(q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    let header0 = q.header_at_height(Height(0)).unwrap().unwrap().0;
    q.put_sp_tweaks_block(Height(0), header0, &[Some([0x02; 33])]).unwrap();
    assert_eq!(q.tweak_index_next(), Some(1));
    q.prune_seqsigwit_after_tweak_seal().unwrap();
    assert!(q.pruneheight().is_none() && q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    q.join_tip_flush().unwrap();
    assert_eq!(q.sealed_tip.get(), Some(Height(keep)));
    q.prune_seqsigwit_after_tweak_seal().unwrap();
    assert_eq!(q.pruneheight(), Some(Height(0)));
    assert!(!q.store().path().join("seqsigwit.keep/0.ssw").exists());

    // 2. Cut stem with unset watermark refuses tweaks without creating SpTweaks files.
    let (dir, q, mut hashes) = open_seed(unpruned_288_seed(), "prune-cut-no-watermark");
    let n = keep + 1;
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 1, &[0x72], &mut hashes);
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(q.pruneheight(), Some(Height(0)));
    q.store().sync_spend_durable(q.tip_height().unwrap().0).unwrap();
    q.persist_pruneheight(u32::MAX).unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(q.pruneheight().is_none() && q.prune_seqsigwit() && q.tip_height() == Some(Height(n - 1)));
    assert!(q.store().txs.seqsigwit_loc.count() < q.store().txs.count());
    let msg = q.set_sptweaks_enabled(true, Height(0)).unwrap_err().to_string();
    assert!(msg.contains("taproot") || msg.contains("does not cover"), "{msg}");
    assert!(!rbitcoin_store::SpTweaksTable::files_present(q.store().cold_files_dir()).unwrap());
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
    let (_dir, q) = temp_query("prune-retry-keep");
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
}

#[test]
fn pruned_seqsigwit_life() {
    let (dir, q, mut hashes) = open_seed(unpruned_300_seed(), "pruned-seqsigwit-life");
    let q = prune_life_window(q, &dir, &mut hashes);
    prune_life_thresholds(&q, &dir, &mut hashes);
    prune_life_watermark(q, &dir, &mut hashes);
}

/// Enabling prune right at the keep-window boundary (tip 287 keeps genesis with
/// no watermark; tip 288 marks genesis pruned and keeps height 1..=288).
#[test]
fn enabling_prune_at_keep_window_boundaries() {
    let keep = Query::SEQSIGWIT_KEEP_HEIGHTS;

    // 1. Tip 287 (288 blocks): genesis stays, no watermark written.
    let (_dir, q, _hashes) = open_seed(unpruned_288_seed(), "prune-at-287");
    assert_eq!(q.tip_height(), Some(Height(keep - 1)));
    q.set_prune_seqsigwit(true).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    assert_eq!(q.pruneheight(), None);
    assert_witness_stem_cut(&q);
    q.clear_seqsigwit_ram_window();
    let genesis = q.block_tx_fks(Height(0)).unwrap()[0];
    assert_eq!(witness_of(&q, genesis), vec![SEED_WITNESS.to_vec()]);
    assert!(q.store().path().join("seqsigwit.keep/0.ssw").is_file());
    q.require_seqsigwit_at(Height(0)).unwrap();

    // 2. Tip 288 (289 blocks): watermark 0 written before stem cut returns, genesis pruned.
    let (_dir, q, mut hashes) = open_seed(unpruned_288_seed(), "prune-at-288");
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 1, SEED_WITNESS, &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(keep)));
    q.set_prune_seqsigwit(true).unwrap();
    assert_eq!(q.pruneheight(), Some(Height(0)));
    q.apply_prune_seqsigwit_tip().unwrap();
    assert_eq!(q.pruneheight(), Some(Height(0)));
    assert_witness_stem_cut(&q);
    q.clear_seqsigwit_ram_window();
    assert!(matches!(q.require_seqsigwit_at(Height(0)).unwrap_err(), StoreError::Pruned { height: 0 }));
    assert!(matches!(
        q.reconstruct_block_at_height(Height(0)).unwrap_err(),
        StoreError::Pruned { height: 0 }
    ));
    q.require_seqsigwit_at(Height(1)).unwrap();
    assert_eq!(
        q.reconstruct_block_at_height(Height(1)).unwrap().txdata[0].input[0].witness.to_vec(),
        vec![SEED_WITNESS.to_vec()]
    );
    assert!(!q.store().path().join("seqsigwit.keep/0.ssw").exists());
    assert!(q.store().path().join("seqsigwit.keep/1.ssw").is_file());
    assert!(q.store().path().join(format!("seqsigwit.keep/{keep}.ssw")).is_file());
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

fn tagged_block(
    q: &Query,
    parent_hash: [u8; 32],
    witness: u8,
    tag: u8,
) -> (HeaderRecord, TxApply) {
    let (mut header, mut ta) = next_block(q, parent_hash, witness);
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

/// Failed spill writes neither publish the new tip in RAM nor persist it across
/// shutdown; once unblocked, the same block connects cleanly.
#[test]
fn spill_failure_does_not_publish_or_persist_tip() {
    // 1. Failed spill leaves RAM tip at 0; unblocking connects height 1 cleanly.
    let (_dir, q) = temp_query("prune-spill-fail");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 1, &[0x11], &mut hashes);
    let window = q.store().path().join("seqsigwit.keep");
    std::fs::create_dir_all(&window).unwrap();
    let blocker = window.join("1.ssw.tmp");
    std::fs::create_dir(&blocker).unwrap();
    let (header, ta) = next_block(&q, hashes[0], 0x22);
    let err = q.connect_block(Height(1), &header, std::slice::from_ref(&ta)).unwrap_err();
    assert_eq!(q.tip_height(), Some(Height(0)), "failed spill published tip ({err})");
    std::fs::remove_dir(&blocker).unwrap();
    q.connect_block(Height(1), &header, &[ta]).unwrap();
    assert_eq!(q.tip_height(), Some(Height(1)));
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, q.block_tx_fks(Height(1)).unwrap()[0]), vec![vec![0x22]]);
    assert!(window.join("1.ssw").is_file());

    // 2. Shutdown after failed spill reopens at the previous durable tip (7).
    let (dir, q) = temp_query("prune-spill-shutdown");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 8, &[0x11], &mut hashes);
    let window = q.store().path().join("seqsigwit.keep");
    std::fs::create_dir_all(&window).unwrap();
    std::fs::create_dir(window.join("8.ssw.tmp")).unwrap();
    let (header, ta) = next_block(&q, hashes[7], 0x22);
    assert!(q.connect_block(Height(8), &header, &[ta]).is_err());
    assert_eq!(q.tip_height(), Some(Height(7)));
    q.store().sync_spend_durable(7).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.tip_height(), Some(Height(7)));
    assert!(q.prune_seqsigwit() && !q.store().path().join("seqsigwit.keep/8.ssw").is_file());
}

/// Reorg guards: a shorter fork never lowers `pruneheight` onto deleted spills,
/// and reconnecting an archived block A after B restores A's wire witness.
#[test]
fn reorg_watermark_and_archived_witness_restore() {
    // 1. Shorter fork keeps pruneheight at 11 and preserves height 12 + new tip witness.
    let (_dir, q, mut hashes) = open_seed(unpruned_300_seed(), "prune-reorg-watermark");
    q.set_prune_seqsigwit(true).unwrap();
    q.apply_prune_seqsigwit_tip().unwrap();
    assert_eq!(q.pruneheight(), Some(Height(11)));
    let window = q.store().path().join("seqsigwit.keep");
    assert!(!window.join("11.ssw").exists() && window.join("12.ssw").is_file());
    q.disconnect_tip().unwrap();
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(297)));
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 1, &[0x66; 8], &mut hashes);
    assert_eq!((q.tip_height(), q.pruneheight()), (Some(Height(298)), Some(Height(11))));
    assert!(!window.join("11.ssw").exists() && window.join("12.ssw").is_file());
    let (prev, parent) = resume(&q, &mut hashes);
    connect_range(&q, prev, Some(parent), 1, &[0x77; 8], &mut hashes);
    assert_eq!((q.tip_height(), q.pruneheight()), (Some(Height(299)), Some(Height(11))));
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, q.block_tx_fks(Height(12)).unwrap()[0]), vec![SEED_WITNESS.to_vec()]);
    assert_eq!(witness_of(&q, q.block_tx_fks(Height(299)).unwrap()[0]), vec![vec![0x77; 8]]);

    // 2. Connect A -> disconnect -> connect B -> disconnect -> reconnect archived A restores A.
    let (_dir, q) = temp_query("prune-reorg-witness");
    q.set_prune_seqsigwit(true).unwrap();
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 1, &[0x11], &mut hashes);
    let parent = hashes[0];
    let (header_a, ta_a) = tagged_block(&q, parent, 0x11, 1);
    q.connect_block(Height(1), &header_a, std::slice::from_ref(&ta_a)).unwrap();
    q.disconnect_tip().unwrap();
    let (header_b, ta_b) = tagged_block(&q, parent, 0x22, 2);
    q.connect_block(Height(1), &header_b, &[ta_b]).unwrap();
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, q.block_tx_fks(Height(1)).unwrap()[0]), vec![vec![0x22]]);
    q.disconnect_tip().unwrap();
    q.connect_block(Height(1), &header_a, &[ta_a]).unwrap();
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, q.block_tx_fks(Height(1)).unwrap()[0]), vec![vec![0x11]]);
}

/// Disconnect leaves the keep file on disk so a subsequent confirm (both in the
/// same session before the fence names it, and after shutdown/reopen) reseals it.
#[test]
fn reseal_disconnected_keep_file_before_fence_and_after_reopen() {
    // 1. Same-session reseal reads the keep file before the fence names it again.
    let (_dir, q) = temp_query("prune-reseal-before-fence");
    q.set_prune_seqsigwit(true).unwrap();
    let witness = b"reseal-before-fence";
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, witness, &mut hashes);
    assert!(q.store().path().join("seqsigwit.keep/1.ssw").is_file());
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(0)));
    assert!(q.header_at_height(Height(1)).unwrap().is_none());
    assert!(q.store().path().join("seqsigwit.keep/1.ssw").is_file());
    q.clear_seqsigwit_ram_window();
    q.confirm_block(Height(1), &hashes[1]).unwrap();
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, q.block_tx_fks(Height(1)).unwrap()[0]), vec![witness.to_vec()]);

    // 2. Reopen leaves the disconnected keep file on disk so confirm_block reseals it.
    let (dir, q) = temp_query("prune-reopen-reseal");
    q.set_prune_seqsigwit(true).unwrap();
    let witness2 = b"reopen-reseal";
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 9, witness2, &mut hashes);
    assert!(q.tip_height() == Some(Height(8)) && q.store().prune_seqsigwit_mode());
    let kept = q.store().path().join("seqsigwit.keep/8.ssw");
    assert!(kept.is_file());
    q.disconnect_tip().unwrap();
    assert_eq!(q.tip_height(), Some(Height(7)));
    assert!(kept.is_file());
    q.store().sync_spend_durable(7).unwrap();
    q.flush_for_shutdown().unwrap();
    assert!(kept.is_file());
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(q.tip_height() == Some(Height(7)) && kept.is_file());
    q.confirm_block(Height(8), &hashes[8]).unwrap();
    q.clear_seqsigwit_ram_window();
    assert_eq!(witness_of(&q, q.block_tx_fks(Height(8)).unwrap()[0]), vec![witness2.to_vec()]);
}

/// Pruned keep-window files are obfuscated on disk, serve input prevouts and
/// witnesses with a single confirmed-header lookup below the RAM cache, and
/// reopen cleanly for spend-annotation replay.
#[test]
fn pruned_keep_window_reads_prevouts_secret_and_reopen_replay() {
    let (dir, q) = temp_query("prune-window-reads");
    q.set_prune_seqsigwit(true).unwrap();
    let witness = b"window-secret-marker";
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 8, witness, &mut hashes);
    assert_eq!(q.tip_height(), Some(Height(7)));
    assert!(q.store().prune_seqsigwit_mode());

    let raw = std::fs::read(q.store().path().join("seqsigwit.keep/0.ssw")).unwrap();
    assert!(
        !raw.windows(witness.len()).any(|w| w == witness.as_slice()),
        "keep-window file must not store the witness in the clear"
    );

    let fk1 = q.block_tx_fks(Height(1)).unwrap()[0];
    let (tx, prevs) = q.store().get_tx_meta_and_prevouts(fk1).unwrap();
    assert_eq!((tx.input_count, prevs.len()), (1, 1));

    q.clear_seqsigwit_ram_window();
    let fk0 = q.block_tx_fks(Height(0)).unwrap()[0];
    #[cfg(debug_assertions)]
    let before = rbitcoin_query::header_lookup_count();
    let ins = q
        .seqsigwit_spill_inputs_with_count(fk0, 1)
        .unwrap()
        .unwrap();
    #[cfg(debug_assertions)]
    let after = rbitcoin_query::header_lookup_count();
    assert_eq!(ins[0].witness, vec![witness.to_vec()]);
    #[cfg(debug_assertions)]
    assert_eq!(
        after - before,
        1,
        "one confirmed-header read per witness; before={before} after={after}"
    );
    assert_eq!(witness_of(&q, fk0), vec![witness.to_vec()]);

    q.store().sync_spend_durable(0).unwrap();
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.tip_height(), Some(Height(7)));
    rbitcoin_query::confirm_run::replay_spend_annotations(&q).unwrap();
}

/// Same reorg through the wire confirm path. Lookup skips Class A once the
/// body exists, and the spill still has to be rewritten from that block.
#[test]
fn wire_reorg_restores_the_archived_witness() {
    use bitcoin::absolute::LockTime;
    use bitcoin::block::{Header, Version};
    use bitcoin::{
        Block, CompactTarget, OutPoint, ScriptBuf, Sequence, Transaction, TxIn, TxMerkleNode, Witness,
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
            output: vec![rbitcoin_consensus::testutil::op_true_out(50_0000_0000)],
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
        rbitcoin_consensus::testutil::seal_merkle(&mut block);
        let target = bitcoin::Target::from_compact(bits);
        for nonce in 0..u32::MAX {
            block.header.nonce = nonce;
            if block.header.validate_pow(target).is_ok() {
                break;
            }
        }
        block
    }

    let (_dir, q) = temp_query("prune-wire-reorg");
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
}

/// Enabling prune writes each keep file once, re-confirming a pruned height is
/// a no-op, and covering a multi-tx height reads that keep file once.
#[test]
fn pruned_keep_io_counts_and_reconfirm_pruned_height() {
    let (_dir1, q1) = temp_query("prune-one-write");
    let mut hashes = Vec::new();
    connect_range(&q1, Fk::NULL, None, 2, &[0x41], &mut hashes);
    rbitcoin_query::arm_keep_io_trace();
    q1.set_prune_seqsigwit(true).unwrap();
    assert_eq!(rbitcoin_query::take_keep_writes(), 2);
    q1.clear_seqsigwit_ram_window();
    let fk1 = q1.block_tx_fks(Height(1)).unwrap()[0];
    assert_eq!(witness_of(&q1, fk1), vec![vec![0x41]]);

    q1.set_pruneheight(Some(Height(0))).unwrap();
    assert!(!q1.store().path().join("seqsigwit.keep/0.ssw").is_file());
    let fk0 = q1.confirm_block(Height(0), &hashes[0]).unwrap();
    assert_eq!(q1.tip_height(), Some(Height(1)));
    assert_eq!(q1.header_at_height(Height(0)).unwrap().unwrap().0, fk0);
    assert!(!q1.store().path().join("seqsigwit.keep/0.ssw").is_file());

    let (_dir2, q2) = temp_query("prune-one-read");
    q2.set_prune_seqsigwit(true).unwrap();
    let (header, ta) = coinbase_block(0, Fk::NULL, None);
    let mut second = ta.clone();
    second.tx.txid[30] = 0x22;
    q2.connect_block(Height(0), &header, &[ta, second]).unwrap();
    assert_eq!(q2.block_tx_fks(Height(0)).unwrap().len(), 2);
    rbitcoin_query::arm_keep_io_trace();
    q2.confirm_block(Height(0), &header.hash).unwrap();
    assert_eq!(rbitcoin_query::take_keep_reads(), 1);
}

/// Resubmitting an archived tip after its keep file is gone rejects mismatched
/// txids and uncommitted witnesses, then rewrites the exact keep file on a
/// valid block.
#[test]
fn resubmit_pruned_tip_validates_txid_and_witness_then_rewrites_keep_file() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_query::accept_and_connect_block;

    let (_dir, q) = temp_query("prune-resubmit");
    q.set_prune_seqsigwit(true).unwrap();
    let params = ChainParams::regtest();
    let genesis = rbitcoin_consensus::genesis_block(&params);
    accept_and_connect_block(&q, &params, Height(0), &genesis, Milestone::NONE).unwrap();
    let tx_fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let stored = q.store().txs.body_txid(tx_fk).unwrap();
    let spill = q.store().path().join("seqsigwit.keep/0.ssw");
    let before = std::fs::read(&spill).unwrap();
    std::fs::remove_file(&spill).unwrap();
    q.clear_seqsigwit_ram_window();

    // 1. Wrong coinbase txid is refused and leaves the keep file missing.
    let mut bad_txid = genesis.clone();
    bad_txid.txdata[0].input[0].script_sig = bitcoin::ScriptBuf::from_bytes(vec![0x04, 1, 2, 3, 4]);
    assert_ne!(bad_txid.txdata[0].compute_txid().to_byte_array(), stored);
    let header_fk = q.header_at_height(Height(0)).unwrap().unwrap().0;
    let err = q
        .note_pruned_archived_seqsigwit(header_fk, &bad_txid)
        .unwrap_err();
    assert!(err.to_string().contains("txid"), "{err:?}");
    assert_eq!(q.store().txs.body_txid(tx_fk).unwrap(), stored);
    assert!(!spill.is_file());

    // 2. Added witness without a witness commitment is refused.
    let mut bad_wit = genesis.clone();
    bad_wit.txdata[0].input[0].witness = bitcoin::Witness::from_slice(&[&[0u8; 32]]);
    assert_eq!(bad_wit.block_hash(), genesis.block_hash());
    let err =
        accept_and_connect_block(&q, &params, Height(0), &bad_wit, Milestone::NONE).unwrap_err();
    assert!(
        err.to_string().contains("missing witness commitment"),
        "{err}"
    );
    assert!(!spill.is_file());

    // 3. Honest resubmit rewrites the exact keep file and keeps the tip/txid.
    accept_and_connect_block(&q, &params, Height(0), &genesis, Milestone::NONE).unwrap();
    q.clear_seqsigwit_ram_window();
    assert_eq!(std::fs::read(&spill).unwrap(), before);
    assert_eq!(q.tip_height(), Some(Height(0)));
    assert_eq!(q.store().txs.body_txid(tx_fk).unwrap(), stored);
}

/// Seal falls back to keep files when the append cache is empty, rejects
/// pruned/missing heights, and spill roundtrip rejects truncated/short rows.
#[test]
fn seal_cache_miss_and_spill_width_validation() {
    // 1. Seal reads keep file on empty cache, rejects pruned height 0 and missing height 1.
    let (_dir, q) = temp_query("prune-seal-cache-miss");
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
    assert!(
        q.note_seqsigwit_ram_for_confirmed(Height(0), &dropped)
            .unwrap_err()
            .to_string()
            .contains("window miss")
    );
    std::fs::remove_file(q.store().path().join("seqsigwit.keep/1.ssw")).unwrap();
    q.clear_seqsigwit_ram_window();
    assert!(
        q.note_seqsigwit_ram_for_confirmed(Height(1), &kept)
            .unwrap_err()
            .to_string()
            .contains("window miss")
    );

    // 2. Spill roundtrip serves row and rejects a truncated/short row on read and confirm.
    let (_dir, q) = temp_query("spill-width");
    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, &[0x44], &mut hashes);
    q.set_prune_seqsigwit(true).unwrap();
    q.set_pruneheight(Some(Height(0))).unwrap();
    let fk = q.block_tx_fks(Height(1)).unwrap()[0];
    let tx = q.get_tx(fk).unwrap();
    let ins = vec![q.tx_input_at_fk(fk, &tx, 0).unwrap()];
    q.persist_seqsigwit_spill_height(Height(1), &[(fk, ins.as_slice())]).unwrap();
    q.clear_seqsigwit_ram_window();
    let got = q.seqsigwit_spill_inputs_with_count(fk, tx.input_count).unwrap().expect("spill row");
    assert_eq!(got[0].witness, vec![vec![0x44]]);
    assert_eq!(q.confirm_block(Height(1), &hashes[1]).unwrap(), q.tip_header_fk().unwrap().unwrap());
    let path = q.store().path().join("seqsigwit.keep/1.ssw");
    let mut raw = std::fs::read(&path).unwrap();
    raw.truncate(12);
    raw[8..12].copy_from_slice(&100u32.to_le_bytes());
    std::fs::write(&path, &raw).unwrap();
    assert!(
        q.seqsigwit_spill_inputs_with_count(fk, tx.input_count)
            .unwrap_err()
            .to_string()
            .contains("seqsigwit window miss")
    );
    assert!(
        q.confirm_block(Height(1), &hashes[1])
            .unwrap_err()
            .to_string()
            .contains("seqsigwit window miss")
    );
}

/// Unallocated input misses report `NotFound` with prune off and `Pruned(0)`
/// with prune on; empty milestone path reads confirmed headers; queued payloads
/// resolve by hash; unpinning at the prune height fails while tweaks lag.
#[test]
fn prune_miss_unpin_milestone_and_bq_payload_neighborhood() {
    let missing = TxRecord {
        txid: [0u8; 32],
        version: 1,
        locktime: 0,
        input_count: 1,
        output_count: 0,
    };
    let (_dir, q) = temp_query("prune-miss-misc");
    assert!(!q.prune_seqsigwit());
    assert!(matches!(
        q.tx_input_at_fk(Fk(1), &missing, 0).unwrap_err(),
        StoreError::NotFound
    ));
    q.set_prune_seqsigwit(true).unwrap();
    assert!(matches!(
        q.tx_input_at_fk(Fk(1), &missing, 0).unwrap_err(),
        StoreError::Pruned { height: 0 }
    ));

    let mut hashes = Vec::new();
    connect_range(&q, Fk::NULL, None, 2, b"unpin-fence", &mut hashes);
    assert!(!q.has_milestone_path());
    assert_eq!(q.milestone_header_at(0), Some(hashes[0]));

    let bq_hash = [0xabu8; 32];
    let body = b"queued-body";
    q.block_queue_enqueue(4, bq_hash, 1, body).unwrap();
    assert_eq!(
        q.block_queue_payload_by_hash(&bq_hash).unwrap().as_deref(),
        Some(body.as_slice())
    );

    q.publish_seqsigwit_pin(0, hashes[0]).unwrap();
    q.publish_seqsigwit_pin(1, hashes[1]).unwrap();
    q.set_pruneheight(Some(Height(0))).unwrap();
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    let err = q.unpin_seqsigwit_height(0).unwrap_err();
    assert!(err.to_string().contains("has not sealed"), "{err}");
    assert!(q.seqsigwit_pin_contains(0));
    assert!(q.unpin_seqsigwit_height(1).unwrap());
    assert!(!q.seqsigwit_pin_contains(1));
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

/// Tip-only keep window guards: stem release refuses a missing tip keep file,
/// a pin at the tip survives reopen, and removing the tip keep file fails open.
#[test]
fn prune_tip_only_window_pin_sync_and_reopen_guard() {
    // 1. Uncut stem with empty locator and tip-only window fails release if tip keep is missing.
    let (_dir1, q1) = temp_query("keep-sync-tip");
    let mut hashes1 = Vec::new();
    connect_range(&q1, Fk::NULL, None, 2, b"keep-sync", &mut hashes1);
    assert_eq!(q1.tip_height(), Some(Height(1)));
    q1.store().txs.clear_durable_seqsigwit().unwrap();
    assert!(q1.store().txs.seqsigwit_stem_needs_release());
    q1.set_pruneheight(Some(Height(0))).unwrap();
    let path1 = q1.seqsigwit_spill_file(1).unwrap();
    assert!(!path1.is_file(), "{}", path1.display());
    match q1.release_pruned_seqsigwit_stem().unwrap_err() {
        StoreError::Io { path, .. } => assert!(path.ends_with("seqsigwit.keep/1.ssw")),
        other => panic!("expected the tip keep open to fail, got {other:?}"),
    }

    // 2. Pin at the tip survives reopen.
    let (dir2, q2, hashes2) = tip_in_prune_mode("pin-at-tip");
    let tip2 = q2.tip_height().unwrap().0;
    assert_eq!(tip2, 8);
    q2.publish_seqsigwit_pin(tip2, hashes2[tip2 as usize])
        .unwrap();
    let q2 = reopen_at(&dir2, q2, tip2).expect("a pin at the tip stays");
    assert_eq!(q2.tip_height(), Some(Height(tip2)));
    assert!(q2.seqsigwit_pin_contains(tip2));

    // 3. With no pins and the stem cut, removing the tip-only keep file fails open.
    let (dir3, q3, _hashes3) = tip_in_prune_mode("keep-only-tip");
    let tip3 = q3.tip_height().unwrap().0;
    assert_eq!(tip3, 8);
    assert_eq!(q3.store().txs.seqsigwit_loc.count(), 0);
    q3.persist_pruneheight(tip3 - 1).unwrap();
    let tip_path = q3.seqsigwit_spill_file(tip3).unwrap();
    assert!(tip_path.is_file(), "{}", tip_path.display());
    std::fs::remove_file(&tip_path).unwrap();
    let err = reopen_at(&dir3, q3, tip3)
        .err()
        .expect("open skipped the tip keep file");
    assert!(
        matches!(err, StoreError::Corrupt("seqsigwit window miss")),
        "{err:?}"
    );
}

#[test]
fn load_class_a_rows_batches_spill_reads_and_dedups_prev_txids() {
    use rbitcoin_store::InputRecord;
    let (dir, q) = temp_query("class-a-spill-batch");
    q.set_prune_seqsigwit(true).unwrap();
    let (mut h0, mut cb0) = coinbase_block(0, Fk::NULL, None);
    cb0.tx.output_count = 3;
    cb0.outputs = vec![
        OutputRecord::unspent(10_000, vec![0x51]),
        OutputRecord::unspent(10_000, vec![0x51]),
        OutputRecord::unspent(10_000, vec![0x51]),
    ];
    let cb0_txid = cb0.tx.txid;
    h0.merkle_root = cb0_txid;
    h0.hash = rbitcoin_store::block_header_hash(
        h0.version,
        &[0u8; 32],
        &h0.merkle_root,
        h0.timestamp,
        h0.bits,
        h0.nonce,
    );
    let h0_fk = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let cb0_fk = q.block_tx_fks(Height(0)).unwrap()[0];

    let (mut h1, cb1) = coinbase_block(1, h0_fk, Some(h0.hash));
    let tx1_fk = Fk(cb0_fk.0 + 2);
    let tx1_txid = [0x21; 32];
    let mut txs = vec![cb1];
    // 3 non-coinbase txs: tx 1 spends 2 outputs of cb0 (duplicate parent create_fk),
    // tx 2 spends cb0, tx 3 spends tx 1 (same-block parent exercising prev_txid_cache).
    for i in 1u32..=3 {
        let mut t = coinbase_block(10 + i, Fk::NULL, None).1;
        t.tx.txid = [0x20 + i as u8; 32];
        if i == 1 {
            t.tx.input_count = 2;
            t.inputs = vec![
                InputRecord::prevout(cb0_txid, cb0_fk, 0, u32::MAX, vec![], vec![vec![i as u8]]),
                InputRecord::prevout(cb0_txid, cb0_fk, 1, u32::MAX, vec![], vec![vec![i as u8]]),
            ];
            t.tx.output_count = 1;
            t.outputs = vec![OutputRecord::unspent(19_000, vec![0x51])];
        } else if i == 2 {
            t.tx.input_count = 1;
            t.inputs = vec![InputRecord::prevout(
                cb0_txid,
                cb0_fk,
                2,
                u32::MAX,
                vec![],
                vec![vec![i as u8]],
            )];
            t.tx.output_count = 1;
            t.outputs = vec![OutputRecord::unspent(9_000, vec![0x51])];
        } else {
            t.tx.input_count = 1;
            t.inputs = vec![InputRecord::prevout(
                tx1_txid,
                tx1_fk,
                0,
                u32::MAX,
                vec![],
                vec![vec![i as u8]],
            )];
            t.tx.output_count = 1;
            t.outputs = vec![OutputRecord::unspent(18_000, vec![0x51])];
        }
        txs.push(t);
    }
    h1.merkle_root = bitcoin::merkle_tree::calculate_root(
        txs.iter()
            .map(|t| bitcoin::Txid::from_byte_array(t.tx.txid).to_raw_hash()),
    )
    .expect("merkle root")
    .to_byte_array();
    h1.hash = rbitcoin_store::block_header_hash(
        h1.version,
        &h0.hash,
        &h1.merkle_root,
        h1.timestamp,
        h1.bits,
        h1.nonce,
    );
    q.connect_block(Height(1), &h1, &txs).unwrap();
    flush_seed(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(q.prune_seqsigwit() && q.store().prune_seqsigwit_mode());
    let fks = q.block_tx_fks(Height(1)).unwrap();
    assert_eq!(fks.len(), 4);
    rbitcoin_query::arm_spill_read_trace();
    let rows = q.load_class_a_rows(&fks).unwrap();
    let spill_reads = rbitcoin_query::take_spill_reads();
    assert_eq!(rows.len(), 4);
    assert_eq!(
        spill_reads, 1,
        "load_class_a_rows must batch all pruned txs of one height into 1 spill read, got {spill_reads}"
    );
    assert!(rows[1].1.iter().all(|inp| inp.prev_txid == cb0_txid));
    assert_eq!(rows[2].1[0].prev_txid, cb0_txid);
    assert_eq!(rows[3].1[0].prev_txid, tx1_txid);
}
