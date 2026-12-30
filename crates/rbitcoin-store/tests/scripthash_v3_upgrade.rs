use rbitcoin_primitives::Fk;
use rbitcoin_store::scripthash::{
    mark_sh_v3_upgrade, sh_v3_upgrade_needed, sorted_main_shard_path,
};
use rbitcoin_store::scripthash_mphf::mphf_path;
use rbitcoin_store::scripthash_v3_upgrade::{
    upgrade_sh_megakeys_to_v3, ShBulkV3Config, SH_V3_UPGRADE_WORK_DIR,
};
use rbitcoin_store::testutil::TempDir;
use rbitcoin_store::{
    materialize_sh_unsorted_from_class_a, materialize_sh_unsorted_from_class_a_with_v3,
    script_hash, ClassCWrite, InputParent, InputRecord, OutputRecord, Store, StoreError, TxRecord,
};
use std::sync::atomic::AtomicBool;

struct UpgradeFixture {
    dir: TempDir,
    store: Store,
    mega_sh: [u8; 32],
    small_sh: [u8; 32],
    opret_sh: [u8; 32],
    dis_sh: Option<[u8; 32]>,
    last_fk: u64,
    through_h: u32,
}

fn build_fixture(label: &str, with_disordered: bool) -> UpgradeFixture {
    let dir = TempDir::labeled(label).unwrap();
    let store = Store::create_tiny(&dir.path).unwrap();
    let mega_script = vec![0x51]; // OP_1
    let small_script = vec![0x52]; // OP_2
    let opret_script = vec![0x6a, 0x01, 0xaa]; // OP_RETURN
    let dis_script = vec![0x53]; // OP_3

    let mega_sh = script_hash(&mega_script);
    let small_sh = script_hash(&small_script);
    let opret_sh = script_hash(&opret_script);
    let dis_sh = with_disordered.then(|| script_hash(&dis_script));

    let mut fks = Vec::new();
    let mut seq = 1u64;
    let mut push_cb = |script: &[u8], value: u64| -> Fk {
        let mut txid = [0u8; 32];
        txid[..8].copy_from_slice(&seq.to_le_bytes());
        seq += 1;
        let fk = store
            .put_tx_full_batch_indexed(
                &[(
                    TxRecord {
                        txid,
                        version: 1,
                        locktime: 0,
                        input_count: 1,
                        output_count: 1,
                    },
                    vec![InputRecord {
                        prev_txid: [0u8; 32],
                        parent: InputParent::Coinbase,
                        sequence: u32::MAX,
                        script_sig: vec![1],
                        witness: vec![],
                    }],
                    vec![OutputRecord::unspent(value, script.to_vec())],
                )],
                true,
            )
            .unwrap()[0];
        fks.push(fk);
        fk
    };

    // 260 creates for mega_script (1000 sat each).
    let mut mega_fks = Vec::new();
    for _ in 0..260 {
        mega_fks.push(push_cb(&mega_script, 1000));
    }
    // 5 creates for small_script (below 257).
    for _ in 0..5 {
        push_cb(&small_script, 500);
    }
    // 260 creates for OP_RETURN (must be skipped by ver=3).
    for _ in 0..260 {
        push_cb(&opret_script, 0);
    }
    // Optional disordered-FK megakey (260 creates, heights dip backwards).
    let mut dis_fks = Vec::new();
    if with_disordered {
        for _ in 0..260 {
            dis_fks.push(push_cb(&dis_script, 200));
        }
    }

    // Spend 200 of mega_fks[..200] (60 live / 460 rows = 13% < 1/4, triggers checkpoint pack).
    let mut spend_fks = Vec::new();
    for &c_fk in &mega_fks[..200] {
        let mut txid = [0u8; 32];
        txid[..8].copy_from_slice(&seq.to_le_bytes());
        seq += 1;
        let s_fk = store
            .put_tx_full_batch_indexed(
                &[(
                    TxRecord {
                        txid,
                        version: 1,
                        locktime: 0,
                        input_count: 1,
                        output_count: 1,
                    },
                    vec![InputRecord {
                        prev_txid: [0u8; 32],
                        parent: InputParent::Prevout {
                            create_fk: c_fk,
                            vout: 0,
                        },
                        sequence: u32::MAX,
                        script_sig: vec![2],
                        witness: vec![],
                    }],
                    vec![OutputRecord::unspent(900, small_script.clone())],
                )],
                true,
            )
            .unwrap()[0];
        store.put_spend_create(c_fk, 0, s_fk, 0).unwrap();
        spend_fks.push(s_fk);
        fks.push(s_fk);
    }

    let first_fk = fks[0];
    let last_fk = *fks.last().unwrap();
    let count = fks.len() as u32;
    store
        .strong_tx
        .set_strong_range(&ClassCWrite::new(), first_fk, count, last_fk)
        .unwrap();

    // Assign monotonically increasing heights 1..=count (except dipping one
    // height on `dis_fks` when `with_disordered` is true).
    let mut h = 1u32;
    let mut fence = store.fence_write();
    for &fk in &fks {
        let assign_h = if with_disordered && dis_fks.get(100) == Some(&fk) {
            h.saturating_sub(2).max(1)
        } else {
            let cur = h;
            h += 1;
            cur
        };
        fence.extend(assign_h, fk, 1);
    }
    drop(fence);

    let through_height = h.saturating_sub(1);
    UpgradeFixture {
        dir,
        store,
        mega_sh,
        small_sh,
        opret_sh,
        dis_sh,
        last_fk: last_fk.0,
        through_h: through_height,
    }
}

#[test]
fn cold_bulk_v3_builds_history_and_ckpt_and_skips_small_and_op_return() {
    let f = build_fixture("sh-cold-bulk-v3", true);
    let (_dir, store, mega_sh, small_sh, opret_sh, dis_sh, last_fk, through_h) = (
        f.dir,
        f.store,
        f.mega_sh,
        f.small_sh,
        f.opret_sh,
        f.dis_sh,
        f.last_fk,
        f.through_h,
    );
    let dis_sh = dis_sh.unwrap();
    let cfg = ShBulkV3Config {
        through_height: through_h,
        last_fk,
        genesis_fk: None,
        utxo_track_max: 2048,
        reorg_lag: 6,
    };
    materialize_sh_unsorted_from_class_a_with_v3(&store, Some(cfg), 1, 1, None).unwrap();

    let stats = store
        .scripthash
        .history_stats(&mega_sh)
        .unwrap()
        .expect("megakey must pack directly as ver=3");
    assert_eq!(stats.funded_txo_count, 260);
    assert_eq!(stats.funded_txo_sum, 260 * 1000);
    assert_eq!(stats.spent_txo_count, 200);
    assert_eq!(stats.spent_txo_sum, 200 * 1000);
    assert_eq!(stats.tx_count, 460);
    assert_eq!(
        store.scripthash.utxo_ckpt_height(&mega_sh).unwrap(),
        through_h.saturating_sub(6)
    );

    assert_eq!(
        store.scripthash.history_stats(&small_sh).unwrap(),
        None,
        "small key (<257) must stay ver=2"
    );
    assert_eq!(
        store.scripthash.history_stats(&opret_sh).unwrap(),
        None,
        "OP_RETURN megakey must stay ver=2"
    );
    assert_eq!(
        store.scripthash.history_stats(&dis_sh).unwrap(),
        None,
        "disordered-FK megakey must fall back losslessly to ver=2"
    );
    assert_eq!(store.scripthash.create_count(&dis_sh).unwrap(), 260);
}

#[test]
fn partial_v3_upgrade_preserves_head_and_small_keys_and_resumes_after_cancel() {
    let f = build_fixture("sh-partial-v3-upgrade", false);
    let (dir, store, mega_sh, small_sh, opret_sh, _dis_sh, last_fk, through_h) = (
        f.dir,
        f.store,
        f.mega_sh,
        f.small_sh,
        f.opret_sh,
        f.dis_sh,
        f.last_fk,
        f.through_h,
    );
    // Build legacy ver=2 index first.
    materialize_sh_unsorted_from_class_a(&store, 1, 1, None).unwrap();
    assert_eq!(store.scripthash.history_stats(&mega_sh).unwrap(), None);

    let head_base = sorted_main_shard_path(&dir.path, 0, store.scripthash.head_shard_count());
    let mphf_before = std::fs::read(mphf_path(&head_base)).unwrap();
    let small_fks_before = store.scripthash.create_fks(&small_sh).unwrap();

    mark_sh_v3_upgrade(&dir.path).unwrap();
    assert!(sh_v3_upgrade_needed(&dir.path).unwrap());

    let cfg = ShBulkV3Config {
        through_height: through_h,
        last_fk,
        genesis_fk: None,
        utxo_track_max: 2048,
        reorg_lag: 6,
    };

    // Cancel keeps the marker and leaves mega_sh on ver=2.
    let cancel = AtomicBool::new(true);
    let err = upgrade_sh_megakeys_to_v3(&store, &cfg, 1, Some(&cancel)).unwrap_err();
    assert!(matches!(err, StoreError::Cancelled(_)));
    assert!(sh_v3_upgrade_needed(&dir.path).unwrap());
    assert_eq!(store.scripthash.history_stats(&mega_sh).unwrap(), None);

    // Resume completes the partial upgrade without rewriting head/NN.
    let report = upgrade_sh_megakeys_to_v3(&store, &cfg, 1, None).unwrap();
    assert_eq!(report.candidates, 1);
    assert_eq!(report.upgraded, 1);
    assert_eq!(report.disordered_skipped, 0);
    assert!(!sh_v3_upgrade_needed(&dir.path).unwrap());
    assert!(!dir.path.join(SH_V3_UPGRADE_WORK_DIR).exists());

    assert_eq!(std::fs::read(mphf_path(&head_base)).unwrap(), mphf_before);
    assert_eq!(
        store.scripthash.create_fks(&small_sh).unwrap(),
        small_fks_before
    );
    assert_eq!(store.scripthash.history_stats(&small_sh).unwrap(), None);
    assert_eq!(store.scripthash.history_stats(&opret_sh).unwrap(), None);

    let stats = store.scripthash.history_stats(&mega_sh).unwrap().unwrap();
    assert_eq!(stats.funded_txo_count, 260);
    assert_eq!(stats.spent_txo_count, 200);
    assert_eq!(stats.tx_count, 460);
    assert_eq!(
        store.scripthash.utxo_ckpt_height(&mega_sh).unwrap(),
        through_h.saturating_sub(6)
    );
}

#[test]
fn partial_v3_upgrade_skips_disordered_fk_key_and_clears_marker() {
    let f = build_fixture("sh-partial-v3-disordered", true);
    let (dir, store, mega_sh, _small_sh, _opret_sh, dis_sh, last_fk, through_h) = (
        f.dir,
        f.store,
        f.mega_sh,
        f.small_sh,
        f.opret_sh,
        f.dis_sh,
        f.last_fk,
        f.through_h,
    );
    let dis_sh = dis_sh.unwrap();
    materialize_sh_unsorted_from_class_a(&store, 1, 1, None).unwrap();
    mark_sh_v3_upgrade(&dir.path).unwrap();
    let cfg = ShBulkV3Config {
        through_height: through_h,
        last_fk,
        genesis_fk: None,
        utxo_track_max: 2048,
        reorg_lag: 6,
    };
    let report = upgrade_sh_megakeys_to_v3(&store, &cfg, 1, None).unwrap();
    assert_eq!(report.candidates, 2);
    assert_eq!(report.upgraded, 1);
    assert_eq!(report.disordered_skipped, 1);
    assert!(!sh_v3_upgrade_needed(&dir.path).unwrap());
    assert!(store.scripthash.history_stats(&mega_sh).unwrap().is_some());
    assert_eq!(store.scripthash.history_stats(&dis_sh).unwrap(), None);
}

#[test]
fn cold_bulk_v3_discards_stale_wider_done_keys_when_unsealed() {
    let f = build_fixture("sh-stale-done-keys-unsealed", false);
    let usd = rbitcoin_store::unsorted_shard_dir(&f.dir.path);
    let n_shards = f.store.scripthash.head_shard_count();
    let done = rbitcoin_store::scripthash_materialize::collect_unsorted_covering_class_a(
        &f.store, &usd, n_shards, 1, false, None,
    )
    .unwrap();
    assert_eq!(done.last_fk, f.last_fk);

    // Cap inline v3 at FK 1 where `mega_sh` appears once; Pass 1 must rescan
    // `1..=1` instead of keeping wider `DONE.keys` (which would drop it as fp_singles).
    let cfg = ShBulkV3Config {
        through_height: 1,
        last_fk: 1,
        genesis_fk: None,
        utxo_track_max: 2048,
        reorg_lag: 6,
    };
    materialize_sh_unsorted_from_class_a_with_v3(&f.store, Some(cfg), 1, 1, None).unwrap();
    assert_eq!(f.store.scripthash.create_count(&f.mega_sh).unwrap(), 1);
    assert_eq!(f.store.scripthash.history_stats(&f.mega_sh).unwrap(), None);
}

#[test]
fn cold_bulk_v3_falls_back_to_ver2_when_sealed_and_done_keys_wider() {
    use rbitcoin_store::file::RawWrites as _;
    use rbitcoin_store::scripthash_head::prefix_shard_of;
    use rbitcoin_store::scripthash_materialize::{
        collect_posts_covering, collect_unsorted_covering_class_a, pack_and_seal_unsorted_shard,
        seal_mphf_from_keys, MaterializeProgress,
    };
    use rbitcoin_store::scripthash_v3_upgrade::{write_mega_stats, MegaKeyStats, MegaStatsHeader};
    use std::collections::HashMap;
    use std::sync::atomic::AtomicU64;

    let f = build_fixture("sh-stale-done-keys-sealed", false);
    let (dir, mega_sh, orig_last_fk, through_h) = (f.dir, f.mega_sh, f.last_fk, f.through_h);
    f.store.txs.sync_class_a_named(orig_last_fk).unwrap();
    f.store.flush().unwrap();
    drop(f.store);

    // Reopen with 4 shards so one non-mega shard can be sealed before resume.
    let body_dir = dir.path.join("scripthash.body");
    std::fs::remove_dir_all(&body_dir).unwrap();
    std::fs::create_dir_all(&body_dir).unwrap();
    let payload0 =
        rbitcoin_store::scripthash_layout::payload_start(rbitcoin_store::file::FILE_HEADER_LEN);
    for i in 0..4 {
        let tf = rbitcoin_store::file::TableFile::create(
            body_dir.join(format!("{i:02x}")),
            rbitcoin_primitives::TableKind::ScriptHash,
        )
        .unwrap();
        tf.ensure_capacity(payload0).unwrap();
        tf.set_logical_len(payload0).unwrap();
        rbitcoin_store::scripthash::write_alloc_header(
            &tf.batch().sync().unwrap(),
            &rbitcoin_store::scripthash::AllocState {
                live_count: 0,
                bump: payload0,
                free_head: [0; rbitcoin_store::scripthash_layout::SH_MAX_CLASS as usize + 1],
            },
        )
        .unwrap();
    }
    let mega_si = prefix_shard_of(&mega_sh, 4);
    let other_si = (mega_si + 1) % 4;
    let mut other_script = vec![0x54u8];
    while prefix_shard_of(&script_hash(&other_script), 4) != other_si {
        other_script[0] = other_script[0].wrapping_add(1);
    }
    let store = Store::open_tiny(&dir.path).unwrap();
    assert_eq!(store.scripthash.head_shard_count(), 4);
    assert_eq!(store.txs.settled_count(), orig_last_fk);
    // Add 2 creates in `other_si` so sealing `other_si` makes `entry_count() > 0`
    // and resume skips `reinit_empty_for_cold_materialize`.
    let other_fks = store
        .put_tx_full_batch_indexed(
            &[
                (
                    TxRecord {
                        txid: [0xe1; 32],
                        version: 1,
                        locktime: 0,
                        input_count: 1,
                        output_count: 1,
                    },
                    vec![InputRecord {
                        prev_txid: [0u8; 32],
                        parent: InputParent::Coinbase,
                        sequence: u32::MAX,
                        script_sig: vec![1],
                        witness: vec![],
                    }],
                    vec![OutputRecord::unspent(100, other_script.clone())],
                ),
                (
                    TxRecord {
                        txid: [0xe2; 32],
                        version: 1,
                        locktime: 0,
                        input_count: 1,
                        output_count: 1,
                    },
                    vec![InputRecord {
                        prev_txid: [0u8; 32],
                        parent: InputParent::Coinbase,
                        sequence: u32::MAX,
                        script_sig: vec![2],
                        witness: vec![],
                    }],
                    vec![OutputRecord::unspent(100, other_script)],
                ),
            ],
            true,
        )
        .unwrap();
    let last_fk = other_fks.last().unwrap().0;
    // Re-populate the RAM height fence after reopen (fixture does not write `confirmed`).
    {
        let mut fence = store.fence_write();
        for fk in 1..=last_fk {
            fence.extend(fk as u32, Fk(fk), 1);
        }
    }

    let usd = rbitcoin_store::unsorted_shard_dir(&dir.path);
    collect_unsorted_covering_class_a(&store, &usd, 4, 1, false, None).unwrap();
    seal_mphf_from_keys(&store.scripthash, &usd, 4, None).unwrap();
    collect_posts_covering(&store.txs, &store.scripthash, &usd, 1, false, None).unwrap();

    // Plant matching wider mega stats AND a valid mega_post spill for mega's
    // shard so removing `effective_v3` genuinely packs mega as ver=3.
    let mega_k16 = rbitcoin_store::scripthash_layout::head_key_from_full(&mega_sh);
    let mut mega_bufs = rbitcoin_store::scripthash_v3_upgrade::MegaPostBufs::new(4, 1 << 20);
    for fk in 1..=260u64 {
        mega_bufs
            .push(
                mega_si,
                mega_k16,
                (fk << 2) | rbitcoin_store::scripthash_v3_upgrade::MEGA_CREATE_BIT,
                |_| unreachable!("buffer fits 260 rows"),
            )
            .unwrap();
    }
    let mp_dir = usd
        .join(rbitcoin_store::scripthash_v3_upgrade::MEGA_POST_SUBDIR)
        .join(format!("{mega_si:02x}"));
    std::fs::create_dir_all(&mp_dir).unwrap();
    mega_bufs
        .finish(|si, bytes| {
            assert_eq!(si, mega_si);
            std::fs::write(mp_dir.join("000000"), bytes).unwrap();
            Ok(())
        })
        .unwrap();
    let mut stats = HashMap::new();
    stats.insert(
        mega_k16,
        MegaKeyStats {
            funded_txo_count: 260,
            funded_txo_sum: 260 * 1000,
            spent_txo_count: 0,
            spent_txo_sum: 0,
        },
    );
    write_mega_stats(
        &usd,
        mega_si,
        MegaStatsHeader {
            through_height: last_fk as u32,
            last_fk,
            reorg_lag: 6,
        },
        &stats,
    )
    .unwrap();

    let progress = MaterializeProgress::new();
    let max_fk = AtomicU64::new(0);
    pack_and_seal_unsorted_shard(&store.scripthash, &usd, other_si, None, &progress, &max_fk)
        .unwrap();
    assert_eq!(store.scripthash.unsealed_main_shards().len(), 3);
    assert!(store.scripthash.entry_count() > 0);

    // Resume with `cfg.last_fk < DONE.keys`: remaining shards must pack as ver=2.
    let cfg = ShBulkV3Config {
        through_height: through_h.saturating_sub(10),
        last_fk: last_fk.saturating_sub(10),
        genesis_fk: None,
        utxo_track_max: 2048,
        reorg_lag: 6,
    };
    materialize_sh_unsorted_from_class_a_with_v3(&store, Some(cfg), 1, 1, None).unwrap();
    assert_eq!(store.scripthash.history_stats(&mega_sh).unwrap(), None);
    assert_eq!(store.scripthash.create_count(&mega_sh).unwrap(), 260);
}
