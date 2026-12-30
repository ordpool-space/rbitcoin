use rbitcoin_primitives::{Fk, TableKind};
use rbitcoin_store::error::StoreError;
use rbitcoin_store::file::RawWrites as _;
use rbitcoin_store::file::{TableFile, FILE_HEADER_LEN};
use rbitcoin_store::fuse8_filter::SealedFuse8;
use rbitcoin_store::hashhead::HeadScale;
use rbitcoin_store::scripthash::unlink::{
    encode_undo, fill_alloc_prefix, new_creates, new_extent_n, note_batch_body, plan_extent_suffix,
    predecessor, SuffixPlan, UndoRec, UnlinkBatch, UNDO_AT, UNDO_LEN,
};
use rbitcoin_store::scripthash::*;
use rbitcoin_store::scripthash_head::prefix_shard_of;
use rbitcoin_store::scripthash_layout::{
    head_key_from_full, pack8_bytes, payload_start, ShHeadValue, SH_ALLOC_HEADER_LEN,
    SH_ALLOC_MAGIC, SH_ALLOC_VERSION, SH_MAX_CLASS, SH_MAX_SLAB_CLASS, SH_PAGE_SLAB_CLASS,
    SH_PREFIX_PAGE,
};
use rbitcoin_store::scripthash_mphf::{mix_key16, MphfHead};
use rbitcoin_store::scripthash_pages::{
    sh_page_as_array, sh_page_extent, sh_page_init_empty, sh_page_set_next, SH_PAGE_SIZE,
    SH_PAGE_STREAM_MAX,
};
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;

use rbitcoin_store::scripthash_layout::SH_HEAD_VALUE_LEN;
use rbitcoin_store::scripthash_materialize::{
    collect_unsorted_covering_txs, load_post_shard_entries, materialize_sh_from_unsorted,
    materialize_sh_from_unsorted_from_txs, pack_one_extract_shard, seal_mphf_from_keys,
    unsorted_done_last_fk, unsorted_keys_path, unsorted_mphf_base, unsorted_multi_fuse_path,
    unsorted_post_path, unsorted_shard_path, write_keys_spill_entries, write_post_spill_entries,
    UNSORTED_SHARD_DIR,
};

use rbitcoin_store::scripthash_pages::{
    sh_page_entries, sh_page_extent_creates, sh_page_first_off, sh_page_history_stats,
    sh_page_next, sh_page_pack_extent_last_fks, sh_page_pack_fks, sh_page_pack_history_last_fks,
    sh_page_set_extent, sh_page_set_extent_creates, sh_page_set_history, ShHistoryStats,
    ShStatDelta, SH_HISTORY_APPEND_NEEDS_DELTA, SH_HISTORY_REPACK_NEEDS_DELTA,
    SH_HISTORY_UNLINK_CREATES, SH_HISTORY_UNLINK_DELTA_MISMATCH, SH_HISTORY_UNLINK_NOT_SUFFIX,
    SH_PAGE_EXTENT_STREAM_MAX, SH_PAGE_EXTENT_VER, SH_PAGE_HISTORY_STREAM_MAX, SH_PAGE_HISTORY_VER,
    SH_PAGE_OFF_N_FKS, SH_PAGE_OFF_VER,
};

fn tmp() -> rbitcoin_store::testutil::TempDir {
    rbitcoin_store::testutil::TempDir::labeled("sh").expect("temp dir")
}

fn sh_tiny() -> (rbitcoin_store::testutil::TempDir, ScriptHashTable) {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    (dir, t)
}

fn sh_store() -> (rbitcoin_store::testutil::TempDir, rbitcoin_store::Store) {
    let dir = tmp();
    let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    (dir, s)
}

fn sh4_unsorted(dir: &std::path::Path) -> (PathBuf, ScriptHashTable, PathBuf) {
    let sh_dir = dir.join("sh4");
    std::fs::create_dir_all(&sh_dir).unwrap();
    let table = four_shard_dir_table(&sh_dir);
    let udir = sh_dir.join(UNSORTED_SHARD_DIR);
    (sh_dir, table, udir)
}

fn push_chain(session: &mut ScriptHashBulkSession<'_>, key: [u8; 32], entries: &[Fk]) {
    let mut fks: Vec<u64> = entries
        .iter()
        .filter(|fk| !fk.is_null())
        .map(|fk| fk.0)
        .collect();
    fks.sort_unstable();
    fks.dedup();
    for fk in fks {
        session.push_sorted_fk(key, Fk(fk)).unwrap();
    }
    session.finish_key().unwrap();
}

fn seal_session(
    t: &ScriptHashTable,
    shard: usize,
    session: ScriptHashBulkSession<'_>,
) -> (u64, u64) {
    let pack = session.finish_pack().unwrap();
    let out = (pack.creates, pack.keys);
    t.publish_packed_shard(shard, pack).unwrap();
    out
}

fn assert_no_l0_ovf_leftover(dir: &std::path::Path) {
    let ovf = dir.join("scripthash.ovf");
    for ent in std::fs::read_dir(&ovf).unwrap().flatten() {
        let name = ent.file_name();
        let s = name.to_string_lossy();
        let stem = s
            .strip_suffix(".idx")
            .or_else(|| s.strip_suffix(".fuse8"))
            .unwrap_or(s.as_ref());
        if stem.len() == 6 && stem.chars().all(|c| c.is_ascii_digit()) {
            let mphf = ovf.join(format!("{stem}.mphf"));
            assert!(
                mphf.is_file(),
                "L0 leftover {s} after compact (no {stem}.mphf)"
            );
        }
    }
}

fn four_shard_dir_table(dir: &std::path::Path) -> ScriptHashTable {
    let body_dir = dir.join("scripthash.body");
    std::fs::create_dir_all(&body_dir).unwrap();
    let payload0 = payload_start(FILE_HEADER_LEN);
    for i in 0..4 {
        let f =
            TableFile::create(body_dir.join(format!("{i:02x}")), TableKind::ScriptHash).unwrap();
        f.ensure_capacity(payload0).unwrap();
        f.set_logical_len(payload0).unwrap();
        write_alloc_header(
            &f.batch().sync().unwrap(),
            &AllocState {
                live_count: 0,
                bump: payload0,
                free_head: [0; SH_MAX_CLASS as usize + 1],
            },
        )
        .unwrap();
    }
    std::fs::create_dir_all(dir.join("scripthash.ovf")).unwrap();
    let ovf = TableFile::create(
        dir.join("scripthash.ovf").join("body"),
        TableKind::ScriptHash,
    )
    .unwrap();
    ovf.ensure_capacity(payload0).unwrap();
    ovf.set_logical_len(payload0).unwrap();
    write_alloc_header(
        &ovf.batch().sync().unwrap(),
        &AllocState {
            live_count: 0,
            bump: payload0,
            free_head: [0; SH_MAX_CLASS as usize + 1],
        },
    )
    .unwrap();
    drop(ovf);
    ScriptHashTable::open_tiny(dir).unwrap()
}

fn sh_prefix_key(shard: u8, i: u8) -> [u8; 32] {
    let mut k = [0u8; 32];
    k[0] = shard << 6 | (i & 0x3f);
    k
}

fn check_sh_body_create_growth_and_split() {
    let (dir, t) = sh_tiny();
    let sh = script_hash(&[0x01]);
    put_create(&t, rec(sh, 1, 0));
    put_create(&t, rec(sh, 2, 0));
    t.flush().unwrap();
    drop(t);
    for e in std::fs::read_dir(dir.join("scripthash.body")).unwrap() {
        let p = e.unwrap().path();
        if p.is_file() {
            let on_disk = std::fs::metadata(&p).unwrap().len();
            assert!(
                on_disk < 128 * 1024,
                "{} len {on_disk} must stay under 128 KiB after one slab",
                p.display()
            );
        }
    }
    let ovf_len = std::fs::metadata(dir.join("scripthash.ovf").join("body"))
        .unwrap()
        .len();
    assert!(
        ovf_len < 128 * 1024,
        "ovf body {ovf_len} must stay under 128 KiB"
    );

    let dir2 = tmp();
    let t2 = four_shard_dir_table(&dir2);
    assert_eq!(t2.head_shard_count(), 4);
    assert_eq!(t2.body_layout(), ShBodyLayout::Sharded);
    let k0 = sh_prefix_key(0, 0);
    let k2 = sh_prefix_key(2, 0);
    let ents: Vec<Fk> = (1..=8).map(Fk).collect();
    let mut s = t2.pack_shard_session(0).unwrap();
    push_chain(&mut s, k0, &ents);
    seal_session(&t2, 0, s);
    let mut s = t2.pack_shard_session(2).unwrap();
    push_chain(&mut s, k2, &ents);
    seal_session(&t2, 2, s);
    let payload0 = payload_start(FILE_HEADER_LEN);
    assert!(t2.bodies[0].logical_len() > payload0);
    assert_eq!(t2.bodies[1].logical_len(), payload0);
    assert!(t2.bodies[2].logical_len() > payload0);
    assert_eq!(t2.bodies[3].logical_len(), payload0);
    let k_new = sh_prefix_key(1, 0);
    for i in 1..=8u64 {
        put_create(&t2, rec(k_new, i, 0));
    }
    assert!(t2.ovf_body.as_ref().unwrap().logical_len() > payload0);
    assert_eq!(t2.bodies[1].logical_len(), payload0);
    assert_eq!(
        (
            t2.entries(&k0).unwrap().len(),
            t2.entries(&k2).unwrap().len(),
            t2.entries(&k_new).unwrap().len()
        ),
        (8, 8, 8)
    );

    let file_dir = tmp();
    assert!(matches!(
        shared_body_table(&file_dir),
        Err(StoreError::Corrupt(m)) if m == INDEX_REFUSE_SHARED_SH_BODY
    ));
}

#[test]
fn sh_body_layout_growth_split_and_orientation() {
    check_sh_body_create_growth_and_split();

    let file_dir = tmp();
    TableFile::create(file_dir.join("scripthash.body"), TableKind::ScriptHash).unwrap();
    assert!(matches!(
        detect_sh_body_layout(&file_dir),
        Err(StoreError::Corrupt(m)) if m == INDEX_REFUSE_SHARED_SH_BODY
    ));

    let dir_dir = tmp();
    std::fs::create_dir_all(dir_dir.join("scripthash.body")).unwrap();
    TableFile::create(
        dir_dir.join("scripthash.body").join("00"),
        TableKind::ScriptHash,
    )
    .unwrap();
    std::fs::create_dir_all(dir_dir.join("scripthash.ovf")).unwrap();
    TableFile::create(
        dir_dir.join("scripthash.ovf").join("body"),
        TableKind::ScriptHash,
    )
    .unwrap();
    assert_eq!(
        detect_sh_body_layout(&dir_dir).unwrap(),
        ShBodyLayout::Sharded
    );

    let mixed = tmp();
    TableFile::create(mixed.join("scripthash.body"), TableKind::ScriptHash).unwrap();
    std::fs::create_dir_all(mixed.join("scripthash.ovf")).unwrap();
    TableFile::create(
        mixed.join("scripthash.ovf").join("body"),
        TableKind::ScriptHash,
    )
    .unwrap();
    assert!(matches!(
        detect_sh_body_layout(&mixed),
        Err(StoreError::Corrupt(m)) if m == INDEX_REFUSE_SHARED_SH_BODY
    ));

    let no_ovf = tmp();
    std::fs::create_dir_all(no_ovf.join("scripthash.body")).unwrap();
    assert!(matches!(
        detect_sh_body_layout(&no_ovf),
        Err(StoreError::Layout(m)) if m.contains("scripthash*")
    ));

    let (created, _t) = sh_tiny();
    assert_eq!(
        detect_sh_body_layout(&created).unwrap(),
        ShBodyLayout::Sharded
    );
    assert!(created.join("scripthash.body").is_dir());
    assert!(created.join("scripthash.body").join("00").is_file());
    assert!(created.join("scripthash.ovf").join("body").is_file());
}

fn rec(sh: [u8; 32], tx: u64, _vout: u32) -> ScriptHashRecord {
    ScriptHashRecord::from_fk(sh, Fk(tx))
}

fn put_create(t: &ScriptHashTable, rec: ScriptHashRecord) {
    t.put_create_batch_append(std::slice::from_ref(&rec))
        .unwrap();
}

fn put_create_batch(t: &ScriptHashTable, recs: impl AsRef<[ScriptHashRecord]>) -> usize {
    t.put_create_batch_append(recs.as_ref()).unwrap().0
}

fn check_ingest_body_and_alloc_sync_barriers() {
    let (dir, t) = sh_tiny();
    let sh = script_hash(&[0xc1]);
    let before = read_alloc_header(t.ovf_file()).unwrap().0.live_count;
    rbitcoin_store::io_handle::arm_fail_sync(t.ovf_file().io_handle(), 1);
    let err = t.put_create_batch_append(&[rec(sh, 1, 0)]).unwrap_err();
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    drop(t);
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(
        read_alloc_header(t.ovf_file()).unwrap().0.live_count,
        before
    );
    assert!(t.head_value(&sh).unwrap().is_none());

    let (dir, t) = sh_tiny();
    let sh = script_hash(&[0xc2]);
    rbitcoin_store::io_handle::arm_fail_sync_after(t.ovf_file().io_handle(), 1, 1);
    let err = t.put_create_batch_append(&[rec(sh, 1, 0)]).unwrap_err();
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    drop(t);
    assert!(sh_dirty_marked(&dir));
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert!(t.head_value(&sh).unwrap().is_none());
}

fn check_ingest_replaced_slab_sync_barriers() {
    for skip in 0..2 {
        let (dir, t, sh, old) = seed_two_create_slab(0xc5);
        let handle = t.ovf_file().io_handle();
        rbitcoin_store::io_handle::arm_fail_sync_after(handle, skip, 1);
        let err = t
            .put_create_batch_append(&[rec(sh, 3, 0), rec(sh, 4, 0)])
            .unwrap_err();
        rbitcoin_store::io_handle::disarm_handle(handle);
        assert!(matches!(err, StoreError::Io { .. }), "{err}");
        drop(t);
        let t = ScriptHashTable::open_tiny(&dir).unwrap();
        assert_eq!(t.head_value(&sh).unwrap(), Some(old));
        assert_eq!(create_fks(&t, &sh), vec![1, 2], "sync {skip}");
    }
    let (_dir, t, sh, old) = seed_two_create_slab(0xc6);
    let off = slab_at(&old);
    let before = word_at(t.ovf_file(), off);
    let handle = t.ingest.lock().unwrap().as_ref().unwrap().file.io_handle();
    rbitcoin_store::io_handle::arm_fail_sync(handle, 1);
    let err = t
        .put_create_batch_append(&[rec(sh, 3, 0), rec(sh, 4, 0)])
        .unwrap_err();
    rbitcoin_store::io_handle::disarm_handle(handle);
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    assert_eq!(word_at(t.ovf_file(), off), before);
    assert!(!read_alloc_header(t.ovf_file())
        .unwrap()
        .0
        .free_head
        .contains(&off));

    let (_dir, t, sh, old) = seed_two_create_slab(0xca);
    let off = slab_at(&old);
    let handle = t.ovf_file().io_handle();
    rbitcoin_store::io_handle::arm_fail_sync_after(handle, 2, 1);
    let out = t.put_create_batch_append(&[rec(sh, 3, 0), rec(sh, 4, 0)]);
    rbitcoin_store::io_handle::disarm_handle(handle);
    assert!(!read_alloc_header(t.ovf_file())
        .unwrap()
        .0
        .free_head
        .contains(&off));
    assert!(matches!(out, Err(StoreError::Io { .. })), "{out:?}");
    assert_eq!(create_fks(&t, &sh), vec![1, 2, 3, 4]);

    #[cfg(debug_assertions)]
    {
        let (dir, t, sh, _old) = seed_two_create_slab(0xcb);
        assert!(!dir.join(SH_DIRTY_NAME).exists());
        let handle = t.ovf_file().io_handle();
        rbitcoin_store::io_handle::arm_fail_sync_after(handle, 3, 1);
        let out = t.put_create_batch_append(&[rec(sh, 3, 0), rec(sh, 4, 0)]);
        rbitcoin_store::io_handle::disarm_handle(handle);
        assert!(matches!(out, Err(StoreError::Io { .. })), "{out:?}");
        assert!(dir.join(SH_DIRTY_NAME).exists());
    }
}

fn check_main_head_sync_before_free_and_mark_drop() {
    let setup = |tag: u8| {
        let (dir, t) = sh_tiny();
        let sh = script_hash(&[tag]);
        let si = t.shard_index(&sh);
        let mut session = t.pack_shard_session(si).unwrap();
        push_chain(&mut session, sh, &[Fk(1), Fk(2)]);
        seal_session(&t, si, session);
        t.flush().unwrap();
        let handle = {
            let g = t.sorted_main[si].read().unwrap();
            rbitcoin_store::io_handle::IoHandle::from_file(&g.as_ref().unwrap().val_file)
        };
        (dir, t, sh, si, handle)
    };
    let (_dir, t, sh, si, handle) = setup(0xc9);
    let off = slab_at(&t.head_value(&sh).unwrap().unwrap());
    let body = t.shard_body(si);
    let before = word_at(body, off);
    rbitcoin_store::io_handle::arm_fail_sync(handle, 1);
    let out = t.put_create_batch_append(&[rec(sh, 3, 0), rec(sh, 4, 0), rec(sh, 5, 0)]);
    rbitcoin_store::io_handle::disarm_handle(handle);
    assert_eq!(word_at(body, off), before);
    assert!(matches!(out, Err(StoreError::Io { .. })), "{out:?}");
    assert!(!read_alloc_header(body).unwrap().0.free_head.contains(&off));

    #[cfg(debug_assertions)]
    {
        let (dir, t, sh, _si, handle) = setup(0xc8);
        assert!(!dir.join(SH_DIRTY_NAME).exists());
        rbitcoin_store::io_handle::arm_fail_sync(handle, 1);
        let out = t.put_create_batch_append(&[rec(sh, 3, 0)]);
        rbitcoin_store::io_handle::disarm_handle(handle);
        assert!(matches!(out, Err(StoreError::Io { .. })), "{out:?}");
        assert!(dir.join(SH_DIRTY_NAME).exists());
    }
}

#[test]
fn ingest_and_main_head_sync_barriers() {
    check_ingest_body_and_alloc_sync_barriers();
    check_ingest_replaced_slab_sync_barriers();
    check_main_head_sync_before_free_and_mark_drop();
}

fn slab_at(v: &ShHeadValue) -> u64 {
    match v {
        ShHeadValue::Slab { off, .. } => *off,
        other => panic!("expected a slab, got {other:?}"),
    }
}

fn create_fks(t: &ScriptHashTable, sh: &[u8; 32]) -> Vec<u64> {
    t.entries(sh).unwrap().iter().map(|(fk, _)| fk.0).collect()
}

fn word_at(body: &TableFile, off: u64) -> [u8; 16] {
    let mut buf = [0u8; 16];
    body.read_at(off, &mut buf).unwrap();
    buf
}

fn seed_two_create_slab(
    tag: u8,
) -> (
    rbitcoin_store::testutil::TempDir,
    ScriptHashTable,
    [u8; 32],
    ShHeadValue,
) {
    let (dir, t) = sh_tiny();
    let sh = script_hash(&[tag]);
    assert_eq!(put_create_batch(&t, [rec(sh, 1, 0), rec(sh, 2, 0)]), 2);
    t.flush().unwrap();
    let old = t.head_value(&sh).unwrap().unwrap();
    (dir, t, sh, old)
}

fn check_ingest_frees_sealed_ovf_after_sync() {
    for l1 in [false, true] {
        let (_dir, t) = sh_tiny();
        let sh = script_hash(&[0xdb]);
        assert_eq!(put_create_batch(&t, [rec(sh, 1, 0), rec(sh, 2, 0)]), 2);
        let fillers: Vec<_> = (0..204u32)
            .map(|i| {
                rec(
                    script_hash(&[0xdc, (i & 0xff) as u8, (i >> 8) as u8]),
                    5000 + u64::from(i),
                    0,
                )
            })
            .collect();
        t.put_create_batch_append(&fillers).unwrap();
        assert!(t.ingest.lock().unwrap().is_none());
        if l1 {
            let more: Vec<_> = (0..205u32)
                .map(|i| {
                    rec(
                        script_hash(&[0xe0, (i & 0xff) as u8, (i >> 8) as u8]),
                        9000 + u64::from(i),
                        0,
                    )
                })
                .collect();
            t.put_create_batch_append(&more).unwrap();
            t.compact_sealed_ovf().unwrap();
            assert!(t.ovf_l1.lock().unwrap().is_some());
        }
        assert!(matches!(t.key_home(&sh).unwrap(), KeyHome::SealedOvf));
        t.flush().unwrap();
        let off = slab_at(&t.head_value(&sh).unwrap().unwrap());
        let before = word_at(t.ovf_file(), off);
        let handle = if l1 {
            let g = t.ovf_l1.lock().unwrap();
            rbitcoin_store::io_handle::IoHandle::from_file(&g.as_ref().unwrap().head.val_file)
        } else {
            rbitcoin_store::io_handle::IoHandle::from_file(&t.sealed_ovf.lock().unwrap()[0].file)
        };
        rbitcoin_store::io_handle::arm_fail_sync(handle, 1);
        let out = t.put_create_batch_append(&[rec(sh, 3, 0), rec(sh, 4, 0)]);
        rbitcoin_store::io_handle::disarm_handle(handle);
        assert_eq!(word_at(t.ovf_file(), off), before, "l1={l1}: {out:?}");
        assert!(
            matches!(out, Err(StoreError::Io { .. })),
            "l1={l1}: {out:?}"
        );
    }
}

#[test]
fn ingest_sealed_ovf_and_freelist_sync_barriers() {
    check_ingest_frees_sealed_ovf_after_sync();

    let (_dir, t) = sh_tiny();
    let a = script_hash(&[0xdd]);
    assert_eq!(put_create_batch(&t, [rec(a, 1, 0), rec(a, 2, 0)]), 2);
    let old = slab_at(&t.head_value(&a).unwrap().unwrap());
    let fillers: Vec<_> = (0..203u32)
        .map(|i| {
            rec(
                script_hash(&[0xde, (i & 0xff) as u8, (i >> 8) as u8]),
                5000 + u64::from(i),
                0,
            )
        })
        .collect();
    t.put_create_batch_append(&fillers).unwrap();
    assert!(t.ingest.lock().unwrap().is_some());
    let b = (0..=255u8)
        .map(|i| script_hash(&[0xdf, i]))
        .find(|k| *k > a)
        .unwrap();
    let out = t.put_create_batch_append(&[rec(a, 3, 0), rec(a, 4, 0), rec(b, 9000, 0)]);
    assert!(t.ingest.lock().unwrap().is_none() && out.is_ok());
    assert_eq!(create_fks(&t, &a), vec![1, 2, 3, 4]);
    assert_eq!(create_fks(&t, &b), vec![9000]);
    assert_eq!(read_alloc_header(t.ovf_file()).unwrap().0.free_head[0], old);

    for skip in 0..3 {
        let (dir, t) = sh_tiny();
        let a = script_hash(&[0xc7]);
        let b = script_hash(&[0xc8]);
        assert_eq!(put_create_batch(&t, [rec(a, 1, 0), rec(a, 2, 0)]), 2);
        let freed = slab_at(&t.head_value(&a).unwrap().unwrap());
        assert_eq!(put_create_batch(&t, [rec(a, 3, 0), rec(a, 4, 0)]), 2);
        t.flush().unwrap();
        assert_eq!(
            read_alloc_header(t.ovf_file()).unwrap().0.free_head[0],
            freed
        );
        let link = word_at(t.ovf_file(), freed);
        let handle = t.ovf_file().io_handle();
        rbitcoin_store::io_handle::arm_fail_sync_after(handle, skip, 1);
        let err = t
            .put_create_batch_append(&[rec(b, 10, 0), rec(b, 11, 0)])
            .unwrap_err();
        rbitcoin_store::io_handle::disarm_handle(handle);
        assert!(matches!(err, StoreError::Io { .. }), "{err}");
        drop(t);
        let t = ScriptHashTable::open_tiny(&dir).unwrap();
        let free = read_alloc_header(t.ovf_file()).unwrap().0.free_head;
        if free[0] == freed || skip < 2 {
            assert_eq!(word_at(t.ovf_file(), freed)[..8], link[..8], "sync {skip}");
        }
        assert!(t.head_value(&b).unwrap().is_none());
        assert_eq!(create_fks(&t, &a), vec![1, 2, 3, 4]);
    }
}

#[test]
fn sh_open_refuses_corrupt_slab_mode10_v1_and_legacy_head() {
    // 1. Corrupt slab used count and paged pack8 mode 10 refusal.
    let (_dir, t) = sh_tiny();
    let sh = script_hash(&[0xc3]);
    assert_eq!(put_create_batch(&t, [rec(sh, 1, 0), rec(sh, 2, 0)]), 2);
    let val = t.head_value(&sh).unwrap().unwrap();
    let ShHeadValue::Slab { off, used: 2, .. } = val else {
        panic!("two creates must be a slab, got {val:?}");
    };
    let body = t.body_for(&sh, t.key_home(&sh).unwrap());
    body.write_at(off, &1u16.to_le_bytes()).unwrap();
    assert!(
        matches!(t.last_create_fk_on(body, &val), Err(StoreError::Corrupt(m)) if m.contains("used"))
    );

    let dir2 = tmp();
    {
        let t2 = ScriptHashTable::create_tiny(&dir2).unwrap();
        put_create(&t2, rec([0x11u8; 32], 1, 0));
    }
    plant_pack8_mode10(&dir2.join("scripthash.ovf").join("ingest"));
    assert!(matches!(
        ScriptHashTable::open_tiny(&dir2),
        Err(StoreError::Corrupt(m)) if m == rbitcoin_store::scripthash_layout::INDEX_REFUSE_PAGED_SH
    ));

    // 2. Alloc v1 upgrade on empty body + legacy overflow head wipe; occupied v1 refuses.
    let dir_empty = tmp();
    {
        let t = ScriptHashTable::create_tiny(&dir_empty).unwrap();
        assert!(!t.has_durable_index());
        t.flush().unwrap();
    }
    let body_empty = dir_empty.join("scripthash.body").join("00");
    downgrade_body_alloc_v1(&body_empty, false);
    assert_eq!(
        read_alloc_version_on_disk(&TableFile::open(&body_empty, TableKind::ScriptHash).unwrap())
            .unwrap(),
        1
    );
    let t = ScriptHashTable::open_tiny(&dir_empty).unwrap();
    assert!(!t.has_durable_index());
    drop(t);
    assert_eq!(
        read_alloc_version_on_disk(&TableFile::open(&body_empty, TableKind::ScriptHash).unwrap())
            .unwrap(),
        SH_ALLOC_VERSION
    );
    let t = ScriptHashTable::open_tiny(&dir_empty).unwrap();
    let k42 = script_hash(&[0x42]);
    put_create(&t, rec(k42, 1, 0));
    assert_eq!(t.entries(&k42).unwrap().len(), 1);
    t.flush().unwrap();
    drop(t);

    std::fs::write(
        dir_empty.join(rbitcoin_store::scripthash_overflow::LEGACY_OVERFLOW_HEAD),
        b"x",
    )
    .unwrap();
    std::fs::write(
        dir_empty.join(rbitcoin_store::scripthash_overflow::LEGACY_OVERFLOW_FUSE),
        b"SHFUSE01",
    )
    .unwrap();
    let t = ScriptHashTable::open_tiny(&dir_empty).unwrap();
    assert!(!dir_empty
        .join(rbitcoin_store::scripthash_overflow::LEGACY_OVERFLOW_HEAD)
        .exists());
    assert_eq!(t.entries(&k42).unwrap().len(), 1);
    drop(t);

    let dir_occ = tmp();
    {
        let t = ScriptHashTable::create_tiny(&dir_occ).unwrap();
        put_create(&t, rec(script_hash(&[0x99]), 7, 0));
        assert!(t.has_index_occupancy() && !t.has_durable_index());
        t.flush().unwrap();
    }
    downgrade_body_alloc_v1(&dir_occ.join("scripthash.body").join("00"), true);
    assert!(matches!(
        ScriptHashTable::open_tiny(&dir_occ),
        Err(StoreError::Corrupt(m)) if m.contains("alloc v1") || m.contains("slab") || m.contains("rematerialize")
    ));

    // 3. Open discards legacy head dir with and without leftover runs.
    for with_runs in [true, false] {
        let dir = tmp();
        drop(ScriptHashTable::create_tiny(&dir).unwrap());
        std::fs::create_dir_all(dir.join("scripthash.head")).unwrap();
        std::fs::write(dir.join("scripthash.head").join("00"), b"leftover-oa").unwrap();
        let runs_dir = dir.join("scripthash.runs");
        if with_runs {
            std::fs::create_dir_all(&runs_dir).unwrap();
            std::fs::write(runs_dir.join("000001.run"), b"leftover").unwrap();
        }
        ScriptHashTable::open_tiny(&dir).unwrap();
        assert!(!dir.join("scripthash.head").exists());
        if with_runs {
            assert_eq!(
                std::fs::read(runs_dir.join("000001.run")).unwrap(),
                b"leftover"
            );
        }
    }
}

fn plant_pack8_mode10(ingest: &std::path::Path) {
    let mut bytes = std::fs::read(ingest).unwrap();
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
    std::fs::write(ingest, &bytes).unwrap();
}

fn put_unique(t: &ScriptHashTable, tag: u8, n: u32) {
    for i in 0..n {
        let sh = script_hash(&[tag, (i & 0xff) as u8, (i >> 8) as u8, 0x7e]);
        put_create(t, rec(sh, u64::from(i) + 1, 0));
    }
}

/// `ScriptHashRecord` helpers, thin create/dedup/unlink roundtrips, ingest-only
/// placement (no live OA `scripthash.head`), flush/reopen, and `for_each_live_create`.
#[test]
fn scripthash_record_thin_crud_ingest_and_live_walk_neighborhood() {
    let r = ScriptHashRecord::from_fk([1u8; 32], Fk(9));
    assert_eq!(r.create_tx_fk, Fk(9));
    assert!(!r.is_tombstone());
    assert!(ScriptHashRecord::from_fk([2u8; 32], Fk::NULL).is_tombstone());
    let _ = script_hash(&[0x00, 0x14]);

    let (dir, t) = sh_tiny();
    let sh = script_hash(&[0x51]);
    put_create(&t, rec(sh, 3, 0));
    assert_eq!(put_create_batch(&t, &[] as &[ScriptHashRecord]), 0);
    assert_eq!(t.entry_count(), 1);
    assert_eq!(t.entries(&sh).unwrap().len(), 1);
    assert!(
        t.ingest
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .get(&sh)
            .unwrap()
            .is_some(),
        "new key must live on ingest, not live OA main"
    );
    assert!(!dir.join("scripthash.head").exists());
    t.flush().unwrap();
    t.flush_async().unwrap();
    drop(t);

    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert!(!dir.join("scripthash.head").exists());
    let entries = t.entries(&sh).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].1.create_tx_fk, Fk(3));
    assert!(t.entries(&[0u8; 32]).unwrap().is_empty());
    assert!(t.head_value(&[0u8; 32]).unwrap().is_none());

    // Dedup, second create, unlink missing/present, and live-create walk.
    put_create(&t, rec(sh, 3, 0));
    assert_eq!(t.entries(&sh).unwrap().len(), 1);
    put_create(&t, rec(sh, 4, 1));
    put_create(&t, rec(sh, 5, 0));
    assert_eq!(t.entries(&sh).unwrap().len(), 3);
    assert!(t.unlink_create(&sh, Fk(4), 1).unwrap());
    assert!(!t.unlink_create(&[0u8; 32], Fk(1), 0).unwrap());
    assert!(!t.unlink_create(&sh, Fk(99), 0).unwrap());
    let mut seen = Vec::new();
    t.for_each_live_create(|c| seen.push(c.0)).unwrap();
    seen.sort_unstable();
    assert_eq!(seen, vec![3, 5]);
    assert!(t.unlink_create(&sh, Fk(3), 0).unwrap());
    assert!(t.unlink_create(&sh, Fk(5), 0).unwrap());
    assert!(t.entries(&sh).unwrap().is_empty());
}

fn check_put_create_ladder_and_count() {
    let (_dir, t) = sh_tiny();

    let sh1 = script_hash(&[0x15]);
    for i in 1..=5u64 {
        put_create(&t, rec(sh1, i, i as u32));
    }
    assert_eq!(t.entry_count(), 5);
    assert!(matches!(
        t.head_value(&sh1).unwrap().unwrap(),
        ShHeadValue::Slab { class: 1, used: 5, off } if off >= 4096
    ));
    assert_eq!(t.entries(&sh1).unwrap().len(), 5);
    for i in 6..=9u64 {
        put_create(&t, rec(sh1, i, 0));
    }
    assert!(matches!(
        t.head_value(&sh1).unwrap().unwrap(),
        ShHeadValue::Slab {
            class: 2,
            used: 9,
            ..
        }
    ));
    assert_eq!(put_create_batch(&t, [rec(sh1, 9, 0), rec(sh1, 5, 0)]), 0);
    let rest: Vec<_> = (10..=257u64).map(|i| rec(sh1, i, 0)).collect();
    assert_eq!(put_create_batch(&t, rest), 248);
    assert!(matches!(
        t.head_value(&sh1).unwrap().unwrap(),
        ShHeadValue::Extent { last_page } if last_page > 0
    ));
    assert_eq!(t.entries(&sh1).unwrap().len(), 257);
    assert!(t.create_fks(&sh1).unwrap().contains(&Fk(257)));
    assert!(!t.create_fks(&sh1).unwrap().contains(&Fk(258)));

    let sh2 = script_hash(&[0x53]);
    let recs: Vec<_> = (0..100u32).map(|v| rec(sh2, u64::from(v) + 1, v)).collect();
    assert_eq!(put_create_batch(&t, recs), 100);
    assert!(matches!(
        t.head_value(&sh2).unwrap().unwrap(),
        ShHeadValue::Slab { class: 5, used: 100, off } if off > 0
    ));
    assert_eq!(t.entries(&sh2).unwrap().len(), 100);

    check_create_count_inline_slab_and_extent();
}

fn check_create_count_inline_slab_and_extent() {
    let (_dir_c, tc) = sh_tiny();
    let (c1, c2, c3) = (
        script_hash(&[0x01]),
        script_hash(&[0x02]),
        script_hash(&[0x03]),
    );
    put_create(&tc, rec(c1, 1, 0));
    assert_eq!(tc.create_count(&c1).unwrap(), 1);
    for i in 1..=5u64 {
        put_create(&tc, rec(c2, i, 0));
    }
    assert_eq!(tc.create_count(&c2).unwrap(), 5);
    assert_eq!(
        put_create_batch(&tc, (1..=300u64).map(|i| rec(c3, i, 0)).collect::<Vec<_>>()),
        300
    );
    let ShHeadValue::Extent { last_page } = tc.head_value(&c3).unwrap().unwrap() else {
        panic!("expected extent");
    };
    assert_eq!(tc.create_count(&c3).unwrap(), 300);
    let home = tc.key_home(&c3).unwrap();
    let body = tc.body_for(&c3, home);
    let mut page = [0u8; SH_PAGE_SIZE];
    body.read_at(last_page, &mut page).unwrap();
    rbitcoin_store::scripthash_pages::sh_page_set_extent_creates(&mut page, 0);
    body.write_at(last_page, &page).unwrap();
    assert_eq!(tc.create_count(&c3).unwrap(), 300);
    put_create(&tc, rec(c3, 301, 0));
    assert_eq!(
        (
            tc.entries(&c3).unwrap().len(),
            tc.create_count(&c3).unwrap()
        ),
        (301, 301)
    );
    let ShHeadValue::Extent { last_page } = tc.head_value(&c3).unwrap().unwrap() else {
        panic!("extent");
    };
    body.read_at(last_page, &mut page).unwrap();
    assert_eq!(
        rbitcoin_store::scripthash_pages::sh_page_extent_creates(&page),
        301
    );
}

#[test]
fn put_create_promotion_count_and_entries_parity() {
    check_put_create_ladder_and_count();

    let (_dir, t) = sh_tiny();
    let (one, two, mega) = (
        script_hash(&[0x01]),
        script_hash(&[0x02]),
        script_hash(&[0x03]),
    );
    put_create(&t, rec(one, 7, 0));
    assert_eq!(t.create_fks(&one).unwrap(), vec![Fk(7)]);
    assert_eq!(create_fks(&t, &one), vec![7]);
    assert_eq!(
        t.create_fks(&one).unwrap(),
        t.entries(&one)
            .unwrap()
            .into_iter()
            .map(|(fk, _)| fk)
            .collect::<Vec<_>>()
    );
    put_create(&t, rec(two, 1, 0));
    put_create(&t, rec(two, 2, 0));
    assert_eq!(t.create_fks(&two).unwrap(), vec![Fk(1), Fk(2)]);
    assert_eq!(create_fks(&t, &two), vec![1, 2]);
    assert_eq!(
        t.create_fks(&two).unwrap(),
        t.entries(&two)
            .unwrap()
            .into_iter()
            .map(|(fk, _)| fk)
            .collect::<Vec<_>>()
    );
    put_create_batch(
        &t,
        (1..=600u64).map(|i| rec(mega, i, 0)).collect::<Vec<_>>(),
    );
    let fks = t.create_fks(&mega).unwrap();
    assert_eq!(
        (fks.len(), fks.first().copied(), fks.last().copied()),
        (600, Some(Fk(1)), Some(Fk(600)))
    );
    assert_eq!(
        fks,
        t.entries(&mega)
            .unwrap()
            .into_iter()
            .map(|(fk, _)| fk)
            .collect::<Vec<_>>()
    );
}

fn check_batch_idempotence_and_skips_leq_max() {
    let (_dir1, t1) = sh_tiny();
    let sh_a = script_hash(&[0x51]);
    let recs: Vec<_> = (0..3u32).map(|v| rec(sh_a, u64::from(v) + 1, v)).collect();
    assert_eq!(put_create_batch(&t1, &recs), 3);
    assert_eq!(t1.entries(&sh_a).unwrap().len(), 3);
    assert_eq!(put_create_batch(&t1, &recs), 0);
    assert_eq!(t1.entries(&sh_a).unwrap().len(), 3);
    let sh_b = script_hash(&[0x52]);
    assert_eq!(t1.put_create_batch_append(&[rec(sh_b, 1, 0)]).unwrap().0, 1);
    assert_eq!(t1.put_create_batch_append(&[rec(sh_b, 2, 0)]).unwrap().0, 1);
    assert_eq!(create_fks(&t1, &sh_b), vec![1, 2]);

    let (_dir2, t2) = sh_tiny();
    let sh_c = script_hash(&[0x7e]);
    let mut session = t2.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh_c, &[Fk(1)]);
    seal_session(&t2, 0, session);
    assert!(matches!(t2.key_home(&sh_c).unwrap(), KeyHome::Main));
    t2.test_zero_live_count_keep_head().unwrap();
    assert!(t2.entry_count() == 0 && !t2.head_is_empty());
    put_create(&t2, rec(sh_c, 2, 0));
    assert!(matches!(t2.key_home(&sh_c).unwrap(), KeyHome::Main));
    assert_eq!(create_fks(&t2, &sh_c), vec![1, 2]);

    let (_dir3, t3) = sh_tiny();
    let sh = script_hash(&[0xab]);
    let n = SH_PAGE_STREAM_MAX + 5;
    let first: Vec<_> = (1..=n as u64).map(|i| rec(sh, i, 0)).collect();
    assert_eq!(put_create_batch(&t3, first), n);
    assert_eq!(t3.entries(&sh).unwrap().len(), n);
    let val = t3.head_value(&sh).unwrap().unwrap();
    let home = t3.key_home(&sh).unwrap();
    assert_eq!(
        t3.last_create_fk_on(t3.body_for(&sh, home), &val).unwrap(),
        Some(Fk(n as u64))
    );
    let batch = vec![
        rec(sh, 1, 0),
        rec(sh, n as u64 / 2, 0),
        rec(sh, n as u64, 0),
        rec(sh, n as u64 + 1, 0),
        rec(sh, n as u64 + 3, 0),
        rec(sh, n as u64 + 2, 0),
    ];
    assert_eq!(put_create_batch(&t3, batch), 3);
    let got = create_fks(&t3, &sh);
    assert_eq!(got, (1..=(n as u64 + 3)).collect::<Vec<_>>());
    assert_eq!(put_create_batch(&t3, [rec(sh, 1, 0), rec(sh, 2, 0)]), 0);
}

#[test]
fn put_create_batch_append_order_dedup_and_prefix() {
    check_batch_idempotence_and_skips_leq_max();

    let (_dir, t) = sh_tiny();
    let sh = script_hash(&[0x7a]);
    let first: Vec<_> = (1..=5u32).map(|v| rec(sh, u64::from(v), v)).collect();
    assert_eq!(t.put_create_batch_append(&first).unwrap().0, 5);
    let ShHeadValue::Slab {
        class: 1,
        used: 5,
        off: first_off,
    } = t.head_value(&sh).unwrap().unwrap()
    else {
        panic!("expected class-1 slab with 5");
    };
    let more: Vec<_> = (6..=7u32).map(|v| rec(sh, u64::from(v), v)).collect();
    assert_eq!(t.put_create_batch_append(&more).unwrap().0, 2);
    match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Slab { class, used, off } => assert_eq!((off, class, used), (first_off, 1, 7)),
        other => panic!("expected slab, got {other:?}"),
    }
    assert_eq!(create_fks(&t, &sh), vec![1, 2, 3, 4, 5, 6, 7]);
    let sh2 = script_hash(&[0x7b]);
    let many: Vec<_> = (1..=600u32).map(|v| rec(sh2, u64::from(v), v)).collect();
    assert_eq!(t.put_create_batch_append(&many).unwrap().0, 600);
    assert!(matches!(
        t.head_value(&sh2).unwrap().unwrap(),
        ShHeadValue::Extent { .. }
    ));
    assert_eq!(t.entries(&sh2).unwrap().len(), 600);
}

#[test]
fn extent_over_cap_and_slab_unlink_counts() {
    let (_dir, t) = sh_tiny();
    let sh = script_hash(&[0x7c]);
    let many: Vec<_> = (1..=600u32).map(|v| rec(sh, u64::from(v), v)).collect();
    assert_eq!(t.put_create_batch_append(&many).unwrap().0, 600);
    let ShHeadValue::Extent { last_page } = t.head_value(&sh).unwrap().unwrap() else {
        panic!("expected extent megakey");
    };
    edit_page(t.ovf_file(), last_page, |arr| {
        let (base, n) = sh_page_extent(arr).unwrap().expect("ver=2 last page");
        let over = (64 * 1024 * 1024 / SH_PAGE_SIZE as u64) as u32 + 1;
        assert!(over > n, "stamp must exceed the real page count {n}");
        sh_page_set_extent(arr, base, over).unwrap();
    });
    assert_eq!(t.entries(&sh).unwrap().len(), 600);
    assert!(t.unlink_create(&sh, Fk(600), 600).unwrap());
    assert_eq!(t.entries(&sh).unwrap().len(), 599);

    let sh_slab = script_hash(&[0x54]);
    for i in 1..=3u64 {
        put_create(&t, rec(sh_slab, i, i as u32));
    }
    assert!(matches!(
        t.head_value(&sh_slab).unwrap().unwrap(),
        ShHeadValue::Slab { .. }
    ));
    t.unlink_create(&sh_slab, Fk(2), 2).unwrap();
    match t.head_value(&sh_slab).unwrap().unwrap() {
        ShHeadValue::Slab { used, .. } => assert_eq!(used, 2),
        other => panic!("expected 2-fk slab, got {other:?}"),
    }
}

/// Layout constants and open-time cleanup of leftover OA stubs, main heads,
/// non-`SHSR` overflow segments, and segment-id hole preservation.
#[test]
fn leftover_oa_artifacts_discarded_and_segment_ids_preserved() {
    assert_eq!(HeadScale::Mainnet.ingest_oa_slots(), 1 << 25);
    assert_eq!(SH_HEAD_VALUE_LEN, 8);
    assert_eq!(rbitcoin_store::scripthash_layout::SH_HEAD_SLOT_SIZE, 24);

    // 1. Create writes no oa_stub; open unlinks leftover oa_stub, head, and non-SHSR seg.
    let dir = tmp();
    let sh = script_hash(&[0x01]);
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        assert_eq!(t.head_shard_count(), 1);
        put_create(&t, rec(sh, 1, 0));
        t.flush().unwrap();
    }
    assert!(!dir.join("scripthash.head.oa_stub").exists());
    std::fs::create_dir_all(dir.join("scripthash.head.oa_stub")).unwrap();
    std::fs::write(dir.join("scripthash.head"), b"leftover-oa").unwrap();
    let ovf = dir.join("scripthash.ovf");
    std::fs::create_dir_all(&ovf).unwrap();
    std::fs::write(ovf.join("000000"), b"not-shsr").unwrap();
    let kept = ovf.join("000001");
    let key = [0x11u8; 16];
    let val = pack8_bytes(&ShHeadValue::inline_one(Fk(7))).unwrap();
    drop(rbitcoin_store::scripthash_sorted_head::SortedHead::write(&kept, &[(key, val)]).unwrap());
    let before = std::fs::read(&kept).unwrap();

    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(t.head_shard_count(), 1);
    assert!(!dir.join("scripthash.head.oa_stub").exists());
    assert!(!dir.join("scripthash.head").exists());
    assert!(!ovf.join("000000").exists());
    assert_eq!(t.entries(&sh).unwrap().len(), 1);
    assert_eq!(std::fs::read(&kept).unwrap(), before);

    // 2. Deleting the lower hole 000000 must not make the next seal reuse 000001.
    t.ingest_insert_many(
        &rbitcoin_store::testutil::sh_marked(),
        &[([0x22u8; 32], ShHeadValue::inline_one(Fk(9)))],
    )
    .unwrap();
    t.seal_ingest().unwrap();
    assert_eq!(
        std::fs::read(&kept).unwrap(),
        before,
        "the next seal truncated the segment this open kept"
    );
    let next = std::fs::read(ovf.join("000002")).unwrap();
    assert_eq!(&next[..4], b"SHSR");
}

/// A sealed segment this open cannot read stays on disk. Open fails.
#[cfg(unix)]
#[test]
fn leftover_oa_unreadable_shsr_segment_stays() {
    use std::os::unix::fs::PermissionsExt;
    let (dir, t) = sh_tiny();
    drop(t);
    let seg = dir.join("scripthash.ovf").join("000001");
    std::fs::write(&seg, b"SHSR").unwrap();
    std::fs::set_permissions(&seg, std::fs::Permissions::from_mode(0o000)).unwrap();
    match ScriptHashTable::open_tiny(&dir) {
        Err(StoreError::Io { source, .. })
            if source.kind() == std::io::ErrorKind::PermissionDenied => {}
        Ok(_) => panic!("an unreadable ovf segment must not be deleted"),
        Err(other) => panic!("an unreadable ovf segment must fail the open: {other}"),
    }
    std::fs::set_permissions(&seg, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(std::fs::read(&seg).unwrap(), b"SHSR");
}

fn downgrade_body_alloc_v1(body_path: &std::path::Path, copy_free_heads: bool) {
    let body = TableFile::open(body_path, TableKind::ScriptHash).unwrap();
    let (state, ver) = read_alloc_header(&body).unwrap();
    assert_eq!(ver, SH_ALLOC_VERSION);
    let mut buf = vec![0u8; SH_ALLOC_HEADER_LEN];
    buf[0..4].copy_from_slice(&SH_ALLOC_MAGIC);
    buf[4..6].copy_from_slice(&1u16.to_le_bytes());
    buf[8..16].copy_from_slice(&state.live_count.to_le_bytes());
    buf[16..24].copy_from_slice(&state.bump.to_le_bytes());
    if copy_free_heads {
        for (i, h) in state.free_head.iter().enumerate() {
            buf[24 + i * 8..32 + i * 8].copy_from_slice(&h.to_le_bytes());
        }
    }
    body.write_at(FILE_HEADER_LEN as u64, &buf).unwrap();
    body.flush().unwrap();
}

#[test]
fn ingest_batch_update_unique_keys_and_reopen() {
    let (dir, t) = sh_tiny();
    let sh0 = script_hash(&[0xc0, 0, 0, 0x11]);
    put_create(&t, rec(sh0, 1, 0));
    let mut batch = vec![rec(sh0, 99_999, 1)];
    for i in 0..20u32 {
        batch.push(rec(
            script_hash(&[0xc1, (i & 0xff) as u8, 0x22, 0x33]),
            10_000 + u64::from(i),
            0,
        ));
    }
    assert_eq!(put_create_batch(&t, batch), 21);
    assert_eq!(t.entries(&sh0).unwrap().len(), 2);
    assert!(t
        .ingest
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .get(&sh0)
        .unwrap()
        .is_some());
    let mut n = 0u64;
    t.for_each_live_create(|_| n += 1).unwrap();
    assert_eq!(n, 22);

    put_unique(&t, 0xa0, 80);
    let sh_u = script_hash(&[0xa0, 0, 0, 0x7e]);
    put_create(&t, rec(sh_u, 10_000, 1));
    assert_eq!(t.entries(&sh_u).unwrap().len(), 2);
    t.flush().unwrap();
    drop(t);
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(t.entries(&sh_u).unwrap().len(), 2);
    assert!(!dir.join("scripthash.head").exists());
}

#[test]
fn freelist_reuses_page() {
    let (_dir, t) = sh_tiny();
    let sh1 = script_hash(&[0x61]);
    let sh2 = script_hash(&[0x62]);
    for i in 1..=3u64 {
        put_create(&t, rec(sh1, i, i as u32));
    }
    let off1 = match t.head_value(&sh1).unwrap().unwrap() {
        ShHeadValue::Slab { off, class, .. } => {
            assert_eq!(class, 0);
            off
        }
        other => panic!("expected slab, got {other:?}"),
    };
    for i in 1..=3u64 {
        t.unlink_create(&sh1, Fk(i), i as u32).unwrap();
    }
    for i in 1..=3u64 {
        put_create(&t, rec(sh2, 10 + i, i as u32));
    }
    let off2 = match t.head_value(&sh2).unwrap().unwrap() {
        ShHeadValue::Slab { off, class, .. } => {
            assert_eq!(class, 0);
            off
        }
        other => panic!("expected slab, got {other:?}"),
    };
    let step = rbitcoin_store::scripthash_layout::slab_bytes(0);
    assert!(
        off2 == off1 || off2 == off1 + step,
        "slab freelist should reuse a freed offset (first {off1}, next {off2})"
    );
}

#[test]
fn cold_install_sorted_main_and_global_ingest() {
    let (dir, t) = sh_tiny();
    let sh_main = script_hash(&[0x10]);
    let sh_new = script_hash(&[0x99]);
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh_main, &[Fk(1), Fk(2)]);
    seal_session(&t, 0, session);
    assert!(
        t.has_sorted_main(),
        "pack must emit a sealed sorted main shard"
    );
    let head_p = dir.join("scripthash.head");
    let shard_p = if head_p.is_dir() {
        head_p.join("00")
    } else {
        head_p
    };
    assert!(
        MphfHead::exists(&shard_p),
        "pack must emit mphf+val for shard 00"
    );
    let mut idx = shard_p.as_os_str().to_os_string();
    idx.push(".idx");
    let mut fuse = shard_p.as_os_str().to_os_string();
    fuse.push(".fuse8");
    assert!(!PathBuf::from(idx).is_file());
    assert!(
        !PathBuf::from(fuse).is_file(),
        "main shards must not write a fuse"
    );

    put_create(&t, rec(sh_main, 3, 0));
    assert_eq!(t.entries(&sh_main).unwrap().len(), 3);
    assert!(matches!(t.key_home(&sh_main).unwrap(), KeyHome::Main));

    put_create(&t, rec(sh_new, 10, 0));
    assert_eq!(t.entries(&sh_new).unwrap().len(), 1);
    assert!(matches!(t.key_home(&sh_new).unwrap(), KeyHome::Ingest));
    put_create(&t, rec(sh_new, 11, 0));
    assert_eq!(t.entries(&sh_new).unwrap().len(), 2);
    assert!(matches!(t.key_home(&sh_new).unwrap(), KeyHome::Ingest));
    t.flush().unwrap();
    drop(t);
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(t.entries(&sh_main).unwrap().len(), 3);
    assert_eq!(t.entries(&sh_new).unwrap().len(), 2);
    assert!(matches!(t.key_home(&sh_main).unwrap(), KeyHome::Main));
    assert!(matches!(t.key_home(&sh_new).unwrap(), KeyHome::Ingest));
}

#[test]
fn reopen_after_ingest_seal_and_unlink_homes() {
    {
        let (dir, t) = sh_tiny();
        let sh_main = script_hash(&[0x10]);
        let mut session = t.pack_shard_session(0).unwrap();
        push_chain(&mut session, sh_main, &[Fk(1)]);
        seal_session(&t, 0, session);

        let mut first_new = [0u8; 32];
        for i in 0..210u32 {
            let sh = script_hash(&[0xa1, (i & 0xff) as u8, (i >> 8) as u8, 0x01]);
            if i == 0 {
                first_new = sh;
            }
            put_create(&t, rec(sh, 1000 + u64::from(i), 0));
        }
        assert_eq!(t.sealed_ovf.lock().unwrap().len(), 1);
        assert!(matches!(
            t.key_home(&first_new).unwrap(),
            KeyHome::SealedOvf
        ));
        put_create(&t, rec(first_new, 1999, 0));
        assert_eq!(t.entries(&first_new).unwrap().len(), 2);

        t.unlink_create(&sh_main, Fk(1), 0).unwrap();
        assert!(t.entries(&sh_main).unwrap().is_empty());
        t.unlink_create(&first_new, Fk(1000), 0).unwrap();
        t.unlink_create(&first_new, Fk(1999), 0).unwrap();
        assert!(t.entries(&first_new).unwrap().is_empty());

        t.flush().unwrap();
        drop(t);
        let t = ScriptHashTable::open_tiny(&dir).unwrap();
        assert!(t.entries(&sh_main).unwrap().is_empty());
        assert!(t.entries(&first_new).unwrap().is_empty());
        assert!(matches!(t.key_home(&sh_main).unwrap(), KeyHome::Main));
        assert!(matches!(
            t.key_home(&first_new).unwrap(),
            KeyHome::SealedOvf
        ));
    }
}

#[test]
fn compact_merges_two_sealed_global_ovf_files() {
    {
        let (dir, t) = sh_tiny();
        let sh_main = script_hash(&[0x10]);
        let mut session = t.pack_shard_session(0).unwrap();
        push_chain(&mut session, sh_main, &[Fk(1)]);
        seal_session(&t, 0, session);

        let mut first_new = [0u8; 32];
        let mut second_new = [0u8; 32];
        for i in 0..210u32 {
            let sh = script_hash(&[0xa1, (i & 0xff) as u8, (i >> 8) as u8, 0x01]);
            if i == 0 {
                first_new = sh;
            }
            put_create(&t, rec(sh, 1000 + u64::from(i), 0));
        }
        assert_eq!(t.sealed_ovf.lock().unwrap().len(), 1, "first ingest seal");
        for i in 0..210u32 {
            let sh = script_hash(&[0xa2, (i & 0xff) as u8, (i >> 8) as u8, 0x02]);
            if i == 0 {
                second_new = sh;
            }
            put_create(&t, rec(sh, 2000 + u64::from(i), 0));
        }
        assert_eq!(t.sealed_ovf.lock().unwrap().len(), 2, "second ingest seal");

        t.compact_sealed_ovf().unwrap();
        assert_eq!(
            t.sealed_ovf.lock().unwrap().len(),
            0,
            "L0 unlinked after promote"
        );
        assert_no_l0_ovf_leftover(&dir);
        assert!(
            t.ovf_l1.lock().unwrap().is_some(),
            "compact promotes L1 MPHF"
        );
        assert_eq!(
            t.ovf_l1
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .fuse
                .fingerprint_heap_bytes(),
            0,
            "L1 fuse is mapped, not the build Box"
        );
        assert_eq!(t.entries(&first_new).unwrap().len(), 1);
        assert_eq!(t.entries(&second_new).unwrap().len(), 1);
        assert_eq!(t.entries(&sh_main).unwrap().len(), 1);
        assert!(matches!(t.key_home(&sh_main).unwrap(), KeyHome::Main));
        assert!(matches!(
            t.key_home(&first_new).unwrap(),
            KeyHome::SealedOvf
        ));
        let mut walked = 0u64;
        t.for_each_live_create(|_| walked += 1).unwrap();
        assert_eq!(
            walked, 421,
            "occupancy walk must include compacted overflow L1"
        );

        t.compact_sealed_ovf().unwrap();
        assert!(t.ovf_l1.lock().unwrap().is_some());
        assert_eq!(t.sealed_ovf.lock().unwrap().len(), 0);
        assert_eq!(t.entries(&first_new).unwrap().len(), 1);

        for i in 0..210u32 {
            let sh = script_hash(&[0xa3, (i & 0xff) as u8, (i >> 8) as u8, 0x03]);
            put_create(&t, rec(sh, 3000 + u64::from(i), 0));
        }
        assert_eq!(t.sealed_ovf.lock().unwrap().len(), 1);
        t.compact_sealed_ovf().unwrap();
        assert_eq!(t.sealed_ovf.lock().unwrap().len(), 1, "L1 frozen: L0 stays");
        assert_eq!(t.entries(&first_new).unwrap().len(), 1);
    }
}

fn check_bulk_classes_and_stream_megakey() {
    let (_dir, t) = sh_tiny();
    let mut session = t.pack_shard_session(0).unwrap();
    for &(tag, n) in &[
        (0x01u8, 1u32),
        (0x02, 2),
        (0x06, 6),
        (0x14, 20),
        (0x60, 600),
    ] {
        let mut sh = [0u8; 32];
        sh[0] = tag;
        let ents: Vec<_> = (1..=u64::from(n)).map(Fk).collect();
        push_chain(&mut session, sh, &ents);
    }
    let (creates, keys) = seal_session(&t, 0, session);
    assert_eq!((keys, creates), (5, 1 + 2 + 6 + 20 + 600));
    let key = |tag: u8| {
        let mut k = [0u8; 32];
        k[0] = tag;
        k
    };
    assert!(matches!(
        t.head_value(&key(0x01)).unwrap().unwrap(),
        ShHeadValue::Inline { used: 1, .. }
    ));
    assert!(matches!(
        t.head_value(&key(0x02)).unwrap().unwrap(),
        ShHeadValue::Slab { used: 2, .. }
    ));
    assert!(matches!(
        t.head_value(&key(0x06)).unwrap().unwrap(),
        ShHeadValue::Slab {
            class: 0,
            used: 6,
            ..
        }
    ));
    assert!(matches!(
        t.head_value(&key(0x14)).unwrap().unwrap(),
        ShHeadValue::Slab {
            class: 1,
            used: 20,
            ..
        }
    ));
    assert!(
        matches!(t.head_value(&key(0x60)).unwrap().unwrap(), ShHeadValue::Slab { class, used: 600, .. } if class <= 6)
    );
    assert_eq!(
        (
            t.entries(&key(0x06)).unwrap().len(),
            t.entries(&key(0x60)).unwrap().len()
        ),
        (6, 600)
    );
    let payload = t.body().logical_len().saturating_sub(4096);
    assert!(payload <= 2 * (32 + 32 + 1024));

    let (_dir2, t2) = sh_tiny();
    let n = SH_PAGE_STREAM_MAX + 10;
    let mut sh = [0u8; 32];
    sh[0] = 0x42;
    let mut s2 = t2.pack_shard_session(0).unwrap();
    let mut peak = 0usize;
    for i in 1..=n as u64 {
        s2.push_sorted_fk(sh, Fk(i)).unwrap();
        peak = peak.max(s2.buffered_fks());
        assert!(s2.buffered_fks() <= SH_PAGE_STREAM_MAX);
    }
    s2.finish_key().unwrap();
    assert!(peak <= SH_PAGE_STREAM_MAX);
    assert_eq!(seal_session(&t2, 0, s2), (n as u64, 1));
    assert_eq!(t2.entries(&sh).unwrap().len(), n);
    let (base, last, n_ext) = extent_meta(&t2, &sh);
    assert_eq!((n_ext, last), (2, base + SH_PAGE_SIZE as u64));
    assert_eq!(
        u64::from_le_bytes(pack8_bytes(&ShHeadValue::extent(last)).unwrap()) >> 62,
        3
    );
}

#[test]
fn bulk_session_classes_stream_and_roundtrip() {
    check_bulk_classes_and_stream_megakey();

    let (dir, t) = sh_tiny();
    let mut session = t.pack_shard_session(0).unwrap();
    for i in 0..50u32 {
        let mut sh = [0u8; 32];
        sh[0] = i as u8;
        sh[1] = 0xab;
        let n = if i % 5 == 0 { 8 } else { 1 + (i % 2) };
        let ents: Vec<_> = (0..n)
            .map(|j| Fk(u64::from(i) * 100 + u64::from(j) + 1))
            .collect();
        push_chain(&mut session, sh, &ents);
    }
    let (creates, keys) = seal_session(&t, 0, session);
    assert_eq!((keys, creates), (50, t.entry_count()));
    assert!(creates > 50);
    let (mut sh0, mut sh1) = ([0u8; 32], [0u8; 32]);
    sh0[1] = 0xab;
    sh1[0] = 1;
    sh1[1] = 0xab;
    assert_eq!(
        (
            t.entries(&sh0).unwrap().len(),
            t.entries(&sh1).unwrap().len()
        ),
        (8, 2)
    );
    t.flush().unwrap();
    let t2 = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(
        (t2.entry_count(), t2.entries(&sh0).unwrap().len()),
        (creates, 8)
    );

    let dir3 = tmp();
    let t3 = four_shard_table(&dir3);
    let (k5, k300, k8) = (shard0_key(1), shard0_key(2), shard0_key(7));
    let mut s3 = t3.pack_shard_session(0).unwrap();
    for fk in 1..=5u64 {
        s3.push_sorted_fk(k5, Fk(fk)).unwrap();
    }
    for fk in 1..=300u64 {
        s3.push_sorted_fk(k300, Fk(fk)).unwrap();
    }
    for fk in 1..=8u64 {
        s3.push_sorted_fk(k8, Fk(fk)).unwrap();
        assert_eq!(s3.buffered_fks(), fk as usize);
    }
    s3.finish_key().unwrap();
    t3.publish_packed_shard(0, s3.finish_pack().unwrap())
        .unwrap();
    assert!(matches!(
        t3.head_value(&k5).unwrap().unwrap(),
        ShHeadValue::Slab {
            class: 0,
            used: 5,
            ..
        }
    ));
    assert!(
        matches!(t3.head_value(&k300).unwrap().unwrap(), ShHeadValue::Slab { class, used: 300, .. } if class <= 5)
    );
    assert!(matches!(
        t3.head_value(&k8).unwrap().unwrap(),
        ShHeadValue::Slab { .. }
    ));
    assert_eq!(
        (
            t3.entries(&k5).unwrap().len(),
            t3.entries(&k300).unwrap().len(),
            t3.entries(&k8).unwrap().len()
        ),
        (5, 300, 8)
    );
}

#[test]
fn pack_one_shard() {
    {
        let dir = tmp();
        let t = four_shard_dir_table(&dir);
        assert_eq!(t.head_shard_count(), 4);
        let key = |shard: u8, i: u8| {
            let mut k = [0u8; 32];
            k[0] = shard << 6 | (i & 0x3f);
            k
        };
        let k0 = key(0, 0);
        let k1 = key(0, 1);
        let mut session = t.pack_shard_session(0).unwrap();
        session.push_sorted_fk(k0, Fk(1)).unwrap();
        session.push_sorted_fk(k1, Fk(2)).unwrap();
        let pack = session.finish_pack().unwrap();
        assert_eq!(pack.keys, 2);
        let bump0 = t.alloc_bump();
        let new_bump = t.publish_packed_shard(0, pack).unwrap();
        assert!(new_bump >= bump0);
        assert_eq!(t.entries(&k0).unwrap().len(), 1);
        assert_eq!(t.entries(&k1).unwrap().len(), 1);
        assert!(t.head_value(&key(1, 0)).unwrap().is_none());
    }
}

/// Store create leaves no empty ingest file, `seal_ingest` removes it without
/// planting an empty replacement, and `publish_packed_shard` succeeds on an
/// absent mainnet-scale ingest without walking slots.
#[test]
fn ingest_absent_at_create_seal_and_empty_shard_publish() {
    let (dir1, t1) = sh_tiny();
    assert!(!ingest_path(dir1.path()).exists());
    t1.ingest_insert_many(
        &rbitcoin_store::testutil::sh_marked(),
        &[([0x22u8; 32], ShHeadValue::inline_one(Fk(9)))],
    )
    .unwrap();
    assert!(ingest_path(dir1.path()).exists());
    t1.seal_ingest().unwrap();
    assert!(!ingest_path(dir1.path()).exists());
    assert_eq!(t1.entries(&[0x22u8; 32]).unwrap().len(), 1);
    t1.ingest_insert_many(
        &rbitcoin_store::testutil::sh_marked(),
        &[([0x33u8; 32], ShHeadValue::inline_one(Fk(10)))],
    )
    .unwrap();
    assert_eq!(t1.entries(&[0x33u8; 32]).unwrap().len(), 1);
    assert!(ingest_path(dir1.path()).exists());

    let dir2 = tmp();
    let t2 = ScriptHashTable::create(dir2.path()).unwrap();
    assert!(t2.head_is_empty() && !ingest_path(dir2.path()).exists());
    let pack = t2.pack_shard_session(0).unwrap().finish_pack().unwrap();
    t2.publish_packed_shard(0, pack)
        .expect("absent ingest is not scanned");
}

/// Tip creates fill ingest while the cold pack runs. The rows it sealed must
/// not hide the chain the pack then installs, and a merge that forgets their
/// keys waits for the pack.
#[test]
fn a_packed_shard_shows_through_rows_sealed_during_the_cold_pack() {
    let (dir, t) = sh_tiny();
    std::fs::create_dir(dir.join(UNSORTED_SHARD_DIR)).unwrap();
    let (old, new) = (script_hash(&[0x41]), script_hash(&[0x42]));
    let n = ScriptHashTable::SEALED_OVF_COMPACT_FILES;
    put_create(&t, rec(old, 3, 0));
    put_create(&t, rec(new, 50, 0));
    t.seal_ingest().unwrap();
    for i in 0..n as u8 {
        put_create(&t, rec(script_hash(&[0x43, i]), 60 + u64::from(i), 0));
        t.seal_ingest().unwrap();
    }
    assert_eq!(t.sealed_ovf.lock().unwrap().len(), n + 1);

    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, old, &[Fk(1), Fk(2), Fk(3)]);
    seal_session(&t, 0, session);
    let check = |t: &ScriptHashTable, old_fks: &[u64]| {
        let fks = |sh| -> Vec<u64> { t.entries(sh).unwrap().iter().map(|e| e.0 .0).collect() };
        assert_eq!(fks(&old), old_fks);
        assert_eq!(fks(&new), [50]);
    };
    check(&t, &[1, 2, 3]);
    put_create(&t, rec(old, 70, 0));
    check(&t, &[1, 2, 3, 70]);

    std::fs::remove_dir(dir.join(UNSORTED_SHARD_DIR)).unwrap();
    put_create(&t, rec(script_hash(&[0x44]), 80, 0));
    t.seal_ingest().unwrap();
    assert!(t.ovf_l1.lock().unwrap().is_some());
    check(&t, &[1, 2, 3, 70]);
    t.flush().unwrap();
    drop(t);
    check(&ScriptHashTable::open_tiny(&dir).unwrap(), &[1, 2, 3, 70]);
}

/// `open_sorted_main_shards` trusts any shard whose `.packed` mark exists.
/// The seal must make the body bytes, length, and alloc header durable first:
/// a failed body flush leaves no mark, so a crash cannot seal unsynced chains.
#[cfg(debug_assertions)]
#[test]
fn pack_mark_waits_for_the_shard_body_flush() {
    let dir = tmp();
    let t = four_shard_table(&dir);
    let chain = |i: u8| {
        let base = u64::from(i) * 10 + 1;
        let late = (i == 0).then_some(Fk(500));
        [Fk(base), Fk(base + 1)].into_iter().chain(late)
    };
    let pack_first = |n_fks: usize| {
        let mut session = t.pack_shard_session(0).unwrap();
        for i in 0..8u8 {
            let fks: Vec<Fk> = chain(i).take(n_fks).collect();
            push_chain(&mut session, shard0_key(i), &fks);
        }
        session.finish_pack().unwrap()
    };
    let pack = pack_first(2);
    let base = sorted_main_shard_path(dir.path(), 0, t.head_shard_count());
    rbitcoin_store::io_handle::arm_fail_flush(t.shard_body(0).io_handle(), 1);
    assert!(
        t.publish_packed_shard(0, pack).is_err(),
        "the seal ignored a failed body flush"
    );
    assert!(
        !shard_pack_mark_path(&base).exists(),
        "the pack mark landed before the shard body was durable"
    );

    // The shard is not served yet: an append would allocate over its slabs.
    assert_eq!(put_create_batch(&t, [rec(shard0_key(0), 500, 0)]), 1);
    assert_eq!(create_fks(&t, &shard0_key(0)), [500]);
    // A cold pack writes slot words into the head it left. This session has
    // whole records, which go into a new one.
    std::fs::remove_file(rbitcoin_store::scripthash_mphf::mphf_path(&base)).unwrap();

    // Open serves a marked shard and never looks for the rows that hide it, so
    // the covered append must be off ingest before the mark.
    let (ingest, _) = ingest_handle_and_ahead(&t);
    let _disarm = rbitcoin_store::io_handle::FaultGuard::handle(ingest);
    rbitcoin_store::io_handle::arm_fail_sync(ingest, 1);
    let creates = t.entry_count();
    let on_disk = || {
        let (alloc, _) = read_alloc_header(t.shard_body(0)).unwrap();
        (alloc.live_count, alloc.bump)
    };
    let before = on_disk();
    assert!(t.publish_packed_shard(0, pack_first(3)).is_err());
    assert_eq!(on_disk(), before, "a restart would count the pack twice");
    assert_eq!(t.entry_count(), creates, "a refused publish counts nothing");
    assert!(t.sorted_main[0].read().unwrap().is_none());
    assert!(
        !shard_pack_mark_path(&base).exists(),
        "the pack mark landed before the covered rows were cleared"
    );
    std::fs::remove_file(rbitcoin_store::scripthash_mphf::mphf_path(&base)).unwrap();
    t.publish_packed_shard(0, pack_first(3)).unwrap();
    assert!(shard_pack_mark_path(&base).exists());
    assert_eq!(t.entry_count(), creates + 17, "each create counts once");
    for i in 0..8 {
        let want: Vec<u64> = chain(i).map(|fk| fk.0).collect();
        assert_eq!(create_fks(&t, &shard0_key(i)), want, "key {i}");
    }
}

fn shard0_key(i: u8) -> [u8; 32] {
    let mut k = [0u8; 32];
    k[0] = i & 0x3f;
    k
}

#[test]
fn pack_shard_session_inline_and_slab_flush_roundtrip() {
    // 1. 1-FK inline stays in head without allocating body.
    let dir1 = tmp();
    let t1 = four_shard_table(&dir1);
    let payload0 = payload_start(FILE_HEADER_LEN);
    let mut s1 = t1.pack_shard_session(0).unwrap();
    s1.push_sorted_fk(shard0_key(1), Fk(7)).unwrap();
    let pack1 = s1.finish_pack().unwrap();
    assert_eq!(
        (pack1.keys, pack1.creates, pack1.alloc.bump),
        (1, 1, payload0)
    );
    t1.publish_packed_shard(0, pack1).unwrap();
    assert!(matches!(
        t1.head_value(&shard0_key(1)).unwrap().unwrap(),
        ShHeadValue::Inline { used: 1, .. }
    ));
    assert_eq!(t1.entries(&shard0_key(1)).unwrap()[0].0, Fk(7));

    // 2. 2-FK slabs flush through body_buf and roundtrip all keys.
    let dir2 = tmp();
    let t2 = four_shard_table(&dir2);
    let mut s2 = t2.pack_shard_session(0).unwrap();
    const N: u8 = 32;
    for i in 0..N {
        let base = u64::from(i) * 10 + 1;
        push_chain(&mut s2, shard0_key(i), &[Fk(base), Fk(base + 1)]);
    }
    let pack2 = s2.finish_pack().unwrap();
    assert!(pack2.body_flush_ns > 0);
    assert_eq!(
        (pack2.keys, pack2.creates),
        (u64::from(N), u64::from(N) * 2)
    );
    // A crash here packs the shard again. Nothing of this pack may count yet.
    let alloc = read_alloc_header(t2.shard_body(0)).unwrap().0;
    assert_eq!((alloc.live_count, alloc.bump), (0, payload0));
    assert_eq!(t2.entry_count(), 0);
    t2.publish_packed_shard(0, pack2).unwrap();
    for i in 0..N {
        let ents = t2.entries(&shard0_key(i)).unwrap();
        let base = u64::from(i) * 10 + 1;
        assert_eq!(ents.len(), 2, "key {i}");
        assert_eq!((ents[0].0, ents[1].0), (Fk(base), Fk(base + 1)));
    }
}

fn check_alloc_header_and_undo_fields() {
    use rbitcoin_store::scripthash::unlink::{
        encode_undo, read_undo, HeadWord, UndoRec, HEAD_MAIN, UNDO_AT, UNDO_LEN,
    };

    let dir = tmp();
    let body = TableFile::create(dir.join("shal.body"), TableKind::ScriptHash).unwrap();
    assert!(
        matches!(read_alloc_header(&body), Err(StoreError::Corrupt(m)) if m.contains("missing alloc header"))
    );
    let wrote = init_empty_body(&body).unwrap();
    let (state, ver) = read_alloc_header(&body).unwrap();
    assert_eq!(
        (ver, state.live_count, state.bump),
        (
            SH_ALLOC_VERSION,
            wrote.live_count,
            payload_start(FILE_HEADER_LEN)
        )
    );
    assert_eq!(state.free_head, [0; SH_MAX_CLASS as usize + 1]);

    let mut next = state;
    next.live_count = 4;
    next.bump = 8192;
    next.free_head[3] = 4096;
    body.set_logical_len(next.bump).unwrap();
    write_alloc_header(&body.batch().sync().unwrap(), &next).unwrap();
    let (st2, ver2) = read_alloc_header(&body).unwrap();
    assert_eq!(
        (ver2, st2.live_count, st2.bump, st2.free_head[3]),
        (SH_ALLOC_VERSION, 4, 8192, 4096)
    );

    next.free_head[SH_MAX_CLASS as usize] = 4096;
    write_alloc_header(&body.batch().sync().unwrap(), &next).unwrap();
    assert!(
        matches!(read_alloc_header(&body), Err(StoreError::Corrupt(m)) if m.contains("out of range"))
    );
    next.free_head[SH_MAX_CLASS as usize] = 0;
    write_alloc_header(&body.batch().sync().unwrap(), &next).unwrap();
    for (v, want_ok) in [(1u16, true), (2, true), (99, false)] {
        body.write_at(FILE_HEADER_LEN as u64 + 4, &v.to_le_bytes())
            .unwrap();
        if want_ok {
            assert_eq!(read_alloc_header(&body).unwrap().1, v);
        } else {
            assert!(
                matches!(read_alloc_header(&body), Err(StoreError::Corrupt(m)) if m.contains("unsupported"))
            );
        }
    }

    let short = TableFile::create(dir.join("shal24.body"), TableKind::ScriptHash).unwrap();
    let mut hdr24 = [0u8; 24];
    hdr24[0..4].copy_from_slice(&SH_ALLOC_MAGIC);
    hdr24[4..6].copy_from_slice(&SH_ALLOC_VERSION.to_le_bytes());
    hdr24[16..24].copy_from_slice(&(SH_PREFIX_PAGE as u64).to_le_bytes());
    short.write_at(FILE_HEADER_LEN as u64, &hdr24).unwrap();
    short.set_logical_len(FILE_HEADER_LEN as u64 + 24).unwrap();
    if let Err(StoreError::Corrupt(m)) = read_alloc_header(&short) {
        assert!(!m.contains("missing alloc header"), "got {m}");
    }

    let ubody = TableFile::create(dir.join("undo.body"), TableKind::ScriptHash).unwrap();
    assert!(read_undo(&ubody).unwrap().is_none());
    let page = SH_PAGE_SIZE as u64;
    ubody.set_logical_len(page * 3).unwrap();
    let rec = UndoRec {
        target: page,
        image: page * 2,
        word: Some(HeadWord {
            tag: HEAD_MAIN,
            index: 7,
            off: page,
            old: [1, 2, 3, 4, 5, 6, 7, 8],
        }),
    };
    let mut raw = [0u8; UNDO_LEN];
    encode_undo(&mut raw, &rec).unwrap();
    ubody
        .write_at(FILE_HEADER_LEN as u64 + UNDO_AT as u64, &raw)
        .unwrap();
    let got = read_undo(&ubody).unwrap().expect("undo present");
    let word = got.word.expect("head word");
    assert_eq!((got.target, got.image), (page, page * 2));
    assert_eq!(
        (word.tag, word.index, word.off, word.old),
        (HEAD_MAIN, 7, page, [1, 2, 3, 4, 5, 6, 7, 8])
    );
    encode_undo(
        &mut raw,
        &UndoRec {
            target: 100,
            image: page,
            word: None,
        },
    )
    .unwrap();
    ubody
        .write_at(FILE_HEADER_LEN as u64 + UNDO_AT as u64, &raw)
        .unwrap();
    assert!(matches!(read_undo(&ubody), Err(StoreError::Corrupt(m)) if m.contains("not a page")));
}

#[test]
fn sh_alloc_header_and_undo_record_bounds() {
    use rbitcoin_store::scripthash::unlink::read_undo;
    check_alloc_header_and_undo_fields();

    let page = SH_PAGE_SIZE as u64;
    let at = FILE_HEADER_LEN as u64 + UNDO_AT as u64;
    let dir = tmp();
    let short = TableFile::create(dir.join("short.body"), TableKind::ScriptHash).unwrap();
    short.set_logical_len(at + UNDO_LEN as u64 - 1).unwrap();
    assert!(read_undo(&short).unwrap().is_none());

    for (name, target, image, len) in [
        ("exact.body", page, page * 2, at + UNDO_LEN as u64),
        ("zero.body", 0, page, page * 3),
        ("image.body", page, page * 3, page * 3),
        ("target.body", page * 3, page, page * 3),
    ] {
        let body = TableFile::create(dir.join(name), TableKind::ScriptHash).unwrap();
        let mut raw = [0u8; UNDO_LEN];
        encode_undo(
            &mut raw,
            &UndoRec {
                target,
                image,
                word: None,
            },
        )
        .unwrap();
        body.write_at(at, &raw).unwrap();
        body.set_logical_len(len).unwrap();
        assert!(
            matches!(read_undo(&body), Err(StoreError::Corrupt(m)) if m.contains("not a page")),
            "{name}"
        );
    }
}

#[test]
fn bulk_reuses_page_align_gap_for_later_slab() {
    {
        let dir = tmp();
        let t = four_shard_table(&dir);
        let payload0 = payload_start(FILE_HEADER_LEN);
        let small_a = shard0_key(3);
        let mega = shard0_key(4);
        let small_b = shard0_key(5);
        let mut session = t.pack_shard_session(0).unwrap();
        for fk in 1..=5u64 {
            session.push_sorted_fk(small_a, Fk(fk)).unwrap();
        }
        for fk in 1..=2100u64 {
            session.push_sorted_fk(mega, Fk(fk)).unwrap();
        }
        for fk in 1..=5u64 {
            session.push_sorted_fk(small_b, Fk(fk)).unwrap();
        }
        let pack = session.finish_pack().unwrap();
        let bump = pack.alloc.bump;
        t.publish_packed_shard(0, pack).unwrap();
        let page = SH_PAGE_SIZE as u64;
        let aligned_after_first_slab = (payload0 + 32 + page - 1) & !(page - 1);
        assert_eq!(
            bump,
            aligned_after_first_slab + page,
            "second class-0 slab must come from the align-gap freelist; bump={bump}"
        );
        match t.head_value(&small_b).unwrap().unwrap() {
            ShHeadValue::Slab { off, class, .. } => {
                assert_eq!(class, 0);
                assert!(
                    off >= payload0 && off < aligned_after_first_slab,
                    "reused slab off={off} must sit in the gap before the megakey page"
                );
            }
            other => panic!("expected reused slab, got {other:?}"),
        }
        assert_eq!(t.entries(&small_a).unwrap().len(), 5);
        assert_eq!(t.entries(&mega).unwrap().len(), 2100);
        assert_eq!(t.entries(&small_b).unwrap().len(), 5);
    }
}

fn four_shard_table(dir: &std::path::Path) -> ScriptHashTable {
    four_shard_dir_table(dir)
}

fn shared_body_table(dir: &std::path::Path) -> Result<ScriptHashTable, StoreError> {
    let body = TableFile::create(dir.join("scripthash.body"), TableKind::ScriptHash).unwrap();
    let payload0 = payload_start(FILE_HEADER_LEN);
    body.ensure_capacity(payload0).unwrap();
    body.set_logical_len(payload0).unwrap();
    write_alloc_header(
        &body.batch().sync().unwrap(),
        &AllocState {
            live_count: 0,
            bump: payload0,
            free_head: [0; SH_MAX_CLASS as usize + 1],
        },
    )
    .unwrap();
    drop(body);
    ScriptHashTable::open_tiny(dir)
}

/// Delta streams in 4073..=4088 B fit `ver=1` but not `ver=2` last-page header,
/// both standalone and as the remainder of a streamed megakey.
#[test]
fn bulk_session_extent_ver2_header_split_and_stream_remainder() {
    use rbitcoin_store::scripthash_pages::{SH_PAGE_EXTENT_STREAM_MAX, SH_PAGE_STREAM_MAX};
    let (_dir, t) = sh_tiny();
    let n1 = SH_PAGE_EXTENT_STREAM_MAX + 8;
    let n2 = SH_PAGE_STREAM_MAX + SH_PAGE_EXTENT_STREAM_MAX + 8;
    let (mut sh1, mut sh2) = ([0u8; 32], [0u8; 32]);
    sh1[0] = 0x11;
    sh2[0] = 0x12;
    let ents1: Vec<_> = (1..=n1 as u64).map(Fk).collect();
    let ents2: Vec<_> = (1..=n2 as u64).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh1, &ents1);
    push_chain(&mut session, sh2, &ents2);
    let (creates, keys) = seal_session(&t, 0, session);
    assert_eq!((keys, creates), (2, (n1 + n2) as u64));
    assert_eq!(t.entries(&sh1).unwrap().len(), n1);
    assert_eq!(t.entries(&sh2).unwrap().len(), n2);
    let (base1, last1, n_ext1) = extent_meta(&t, &sh1);
    assert!(n_ext1 >= 2 && base1 != last1);
    let (_, _, n_ext2) = extent_meta(&t, &sh2);
    assert!(n_ext2 >= 2);
}

/// Cold bulk megakey: multi-page chain is contiguous at bump (single-pass pack
/// writes next links on first write — no previous-page RMW).
#[test]
fn bulk_session_megakey_page_chain_contiguous_once() {
    use rbitcoin_store::scripthash_pages::SH_PAGE_STREAM_MAX;
    let (_dir, t) = sh_tiny();
    // Sequential FKs fill ~4080/page; this n spans two pages.
    let n = SH_PAGE_STREAM_MAX + 10;
    let mut sh = [0u8; 32];
    sh[0] = 0x10;
    sh[1] = 0xee;
    let ents: Vec<_> = (1..=n as u64).map(Fk).collect();
    let mut sh_next = [0u8; 32];
    sh_next[0] = 0x10;
    sh_next[1] = 0xef;
    let next_ents = vec![Fk(1), Fk(2)];
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    push_chain(&mut session, sh_next, &next_ents);
    let (creates, keys) = seal_session(&t, 0, session);
    assert_eq!(keys, 2);
    assert_eq!(creates, n as u64 + 2);
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), n);
    for (i, (_, e)) in got.iter().enumerate() {
        assert_eq!(e.create_tx_fk, Fk(i as u64 + 1));
    }
    let got2 = t.entries(&sh).unwrap();
    assert_eq!(got2.len(), n);
    let (first, last, extent_n) = match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => {
            let w = u64::from_le_bytes(pack8_bytes(&ShHeadValue::extent(last_page)).unwrap());
            assert_eq!(w >> 62, 3, "pack8 mode 11");
            let mut page = [0u8; SH_PAGE_SIZE];
            t.body().read_at(last_page, &mut page).unwrap();
            let (base, n) = sh_page_extent(sh_page_as_array(&page).unwrap())
                .unwrap()
                .expect("ver=2 last page");
            (base, last_page, n)
        }
        other => panic!("expected extent, got {other:?}"),
    };
    assert_eq!(extent_n, 2);
    assert_eq!(
        last,
        first + SH_PAGE_SIZE as u64,
        "tight extent: last = base + (n-1)*4096"
    );
    assert!(first > 0 && first % (SH_PAGE_SIZE as u64) == 0);
    match t.head_value(&sh_next).unwrap().unwrap() {
        ShHeadValue::Slab { off, .. } => {
            assert_eq!(
                off,
                last + SH_PAGE_SIZE as u64,
                "next key must pack at extent_end (no slack hole)"
            );
        }
        other => panic!("expected slab after megakey, got {other:?}"),
    }
    // Tip-path multi-page (write_new_page_chain) also round-trips same size.
    let sh2 = script_hash(&[0xef]);
    let recs: Vec<_> = (1..=n as u32).map(|v| rec(sh2, u64::from(v), v)).collect();
    assert_eq!(put_create_batch(&t, recs), n);
    assert_eq!(t.entries(&sh2).unwrap().len(), n);
    match t.head_value(&sh2).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => {
            let mut page = [0u8; SH_PAGE_SIZE];
            t.body().read_at(last_page, &mut page).unwrap();
            let (base, n_ext) = sh_page_extent(sh_page_as_array(&page).unwrap())
                .unwrap()
                .expect("ver=2 last page");
            assert_eq!(n_ext, 2);
            assert_ne!(base, last_page);
        }
        other => panic!("expected extent, got {other:?}"),
    }
}

fn extent_meta(t: &ScriptHashTable, sh: &[u8; 32]) -> (u64, u64, u32) {
    match t.head_value(sh).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => {
            let mut page = [0u8; SH_PAGE_SIZE];
            t.body().read_at(last_page, &mut page).unwrap();
            let (base, n) = sh_page_extent(sh_page_as_array(&page).unwrap())
                .unwrap()
                .expect("ver=2 last page");
            (base, last_page, n)
        }
        other => panic!("expected extent, got {other:?}"),
    }
}

fn last_page_creates(t: &ScriptHashTable, sh: &[u8; 32]) -> u32 {
    let (_, last, _) = extent_meta(t, sh);
    let mut page = [0u8; SH_PAGE_SIZE];
    t.body().read_at(last, &mut page).unwrap();
    rbitcoin_store::scripthash_pages::sh_page_extent_creates(&page)
}

#[test]
fn bulk_streamed_megakey_stamps_extent_creates() {
    // Three pages' worth streamed through the bulk session, each FK pushed
    // twice: the duplicates are skipped and must not count.
    let n = 3 * SH_PAGE_STREAM_MAX as u64;
    let (_dir, t) = sh_tiny();
    let mut sh = [0u8; 32];
    sh[0] = 0x42;
    let mut session = t.pack_shard_session(0).unwrap();
    for i in 1..=n {
        session.push_sorted_fk(sh, Fk(i)).unwrap();
        session.push_sorted_fk(sh, Fk(i)).unwrap();
    }
    session.finish_key().unwrap();
    assert_eq!(seal_session(&t, 0, session), (n, 1));
    let (_, _, n_pages) = extent_meta(&t, &sh);
    assert!(n_pages >= 3, "streamed key spans pages, got {n_pages}");
    assert_eq!(
        u64::from(last_page_creates(&t, &sh)),
        n,
        "last page must carry the create count, or readers decode the chain"
    );
    assert_eq!(u64::from(t.create_count(&sh).unwrap()), n);

    // The first append carries the stamped count forward.
    put_create(&t, rec(sh, n + 1, 0));
    assert_eq!(u64::from(last_page_creates(&t, &sh)), n + 1);
    assert_eq!(u64::from(t.create_count(&sh).unwrap()), n + 1);
    assert_eq!(t.entries(&sh).unwrap().len() as u64, n + 1);
}

#[test]
fn extent_append_glued_linked_tail_and_tail_unlink() {
    let n = SH_PAGE_STREAM_MAX + SH_PAGE_EXTENT_STREAM_MAX - 1;
    let ents: Vec<_> = (1..=n as u64).map(Fk).collect();

    // 1. Linked tail when bump moved past the extent; unlinking tail walks back.
    let (_dir, t) = sh_tiny();
    let (mut sh, mut sh_gap) = ([0u8; 32], [0u8; 32]);
    sh[0] = 0x21;
    sh[1] = 0xaa;
    sh_gap[0] = 0x21;
    sh_gap[1] = 0xab;
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    push_chain(&mut session, sh_gap, &[Fk(1), Fk(2)]);
    seal_session(&t, 0, session);
    let (base, last0, n0) = extent_meta(&t, &sh);
    assert_eq!(n0, 2);
    put_create(&t, rec(sh, n as u64 + 1, 0));
    let (base2, last1, n1) = extent_meta(&t, &sh);
    assert_eq!((base2, n1), (base, 2));
    assert_ne!(last1, base + (u64::from(n1) - 1) * SH_PAGE_SIZE as u64);
    assert_ne!(last1, last0);
    assert_eq!(t.entries(&sh).unwrap().len(), n + 1);
    assert!(t.unlink_create(&sh, Fk(n as u64 + 1), 0).unwrap());
    let after_unlink = t.entries(&sh).unwrap();
    assert_eq!(after_unlink.len(), n);
    assert_eq!(after_unlink.last().map(|e| e.0), Some(Fk(n as u64)));

    put_create(&t, rec(sh, n as u64 + 1, 0));
    let (_, last1b, _) = extent_meta(&t, &sh);
    let extra2: Vec<_> = ((n as u64 + 2)..=(n as u64 + 1 + SH_PAGE_EXTENT_STREAM_MAX as u64))
        .map(|i| rec(sh, i, 0))
        .collect();
    assert_eq!(put_create_batch(&t, &extra2), extra2.len());
    let (_, last2, n2) = extent_meta(&t, &sh);
    assert_eq!(n2, 2);
    assert_ne!(last2, last1b, "second overflow adds another linked page");
    assert_eq!(t.entries(&sh).unwrap().len(), n + 1 + extra2.len());

    // 2. Glued HWM grows extent_n in place.
    let (_dir2, t2) = sh_tiny();
    let mut sh2 = [0u8; 32];
    sh2[0] = 0x22;
    let mut s2 = t2.pack_shard_session(0).unwrap();
    push_chain(&mut s2, sh2, &ents);
    seal_session(&t2, 0, s2);
    let (b2, _, g0) = extent_meta(&t2, &sh2);
    assert_eq!(g0, 2);
    put_create(&t2, rec(sh2, n as u64 + 1, 0));
    let (_, last_g, g1) = extent_meta(&t2, &sh2);
    assert_eq!((g1, last_g), (3, b2 + 2 * SH_PAGE_SIZE as u64));
    assert_eq!(t2.entries(&sh2).unwrap().len(), n + 1);
}

/// A two-page extent `sh`, a one-page neighbour right after it, and one
/// overflow fk of `sh` in a linked tail past the neighbour. Returns the
/// extent base, the tail page, the neighbour key and its fks, and the count
/// of `sh`'s fks.
fn extent_with_tail_and_neighbour(
    t: &ScriptHashTable,
    sh: [u8; 32],
) -> (u64, u64, [u8; 32], Vec<Fk>, usize) {
    let n = SH_PAGE_STREAM_MAX + SH_PAGE_EXTENT_STREAM_MAX - 1;
    let ents: Vec<_> = (1..=n as u64).map(Fk).collect();
    let mut neighbour = sh;
    neighbour[1] = neighbour[1].wrapping_add(1);
    let neighbour_ents: Vec<_> = (1..=3000u64).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    push_chain(&mut session, neighbour, &neighbour_ents);
    seal_session(t, 0, session);
    let (base, _, n0) = extent_meta(t, &sh);
    assert_eq!(n0, 2);
    let glue_spot = base + 2 * SH_PAGE_SIZE as u64;
    assert_eq!(
        extent_meta(t, &neighbour),
        (glue_spot, glue_spot, 1),
        "the neighbour is one page right after the extent"
    );
    put_create(t, rec(sh, n as u64 + 1, 0));
    let (_, tail, n1) = extent_meta(t, &sh);
    assert_eq!(n1, 2, "the first overflow page is a linked tail");
    assert!(tail > glue_spot, "the tail sits past the neighbour");
    (base, tail, neighbour, neighbour_ents, n)
}

/// A linked tail is still an index: page 0 is the extent base, and the last
/// index is the tail page. A full-list read is not required to find the
/// overflow fk.
#[test]
fn open_extent_span_indexes_a_linked_tail() {
    let (_dir, t) = sh_tiny();
    let mut sh = [0u8; 32];
    sh[0] = 0x21;
    sh[1] = 0xe1;
    let (base, tail, _, _, n) = extent_with_tail_and_neighbour(&t, sh);
    let span = t
        .open_extent_span(&sh)
        .unwrap()
        .expect("a linked tail stays seekable");
    assert_eq!(span.base, base);
    assert_eq!(span.n_pages, 2, "extent_n does not swallow the tail");
    assert!(span.page_count() > span.n_pages);
    let last_index = span.page_count() - 1;
    let last = t.extent_span_page(&sh, &span, last_index).unwrap();
    assert_eq!(last, vec![Fk(n as u64 + 1)]);
    assert_eq!(span.page_off(last_index), Some(tail));
    let first = t.extent_span_page(&sh, &span, 0).unwrap();
    assert_eq!(first.first().copied(), Some(Fk(1)));
}

/// The chain ends in a linked tail, and the page right after the extent is
/// freed (a disconnect that empties the neighbour's list) and then taken by
/// the next overflow page. That page links after the tail, so extent_n
/// stays: the extent's last page still links to the tail.
#[test]
fn extent_append_after_tail_into_freed_neighbour_keeps_the_list() {
    let (_dir, t) = sh_tiny();
    let mut sh = [0u8; 32];
    sh[0] = 0x21;
    sh[1] = 0xb0;
    let (base, _, neighbour, neighbour_ents, n) = extent_with_tail_and_neighbour(&t, sh);
    let glue_spot = base + 2 * SH_PAGE_SIZE as u64;
    t.unlink_creates_batch(&[(neighbour, neighbour_ents)])
        .unwrap();
    t.commit_deferred_empty_heads().unwrap();
    assert!(t.create_fks(&neighbour).unwrap().is_empty());
    let extra: Vec<_> = ((n as u64 + 2)..=(n as u64 + 1 + SH_PAGE_EXTENT_STREAM_MAX as u64))
        .map(|i| rec(sh, i, 0))
        .collect();
    assert_eq!(put_create_batch(&t, &extra), extra.len());
    let want: Vec<Fk> = (1..=(n + 1 + extra.len()) as u64).map(Fk).collect();
    assert_eq!(t.create_fks(&sh).unwrap(), want);
    let (base2, last2, n2) = extent_meta(&t, &sh);
    assert_eq!(base2, base);
    assert_eq!(last2, glue_spot, "the overflow page reuses the freed page");
    assert_eq!(n2, 2, "a page linked after a tail does not grow extent_n");
}

/// Write the list an append that grew extent_n past a linked tail leaves:
/// the page right after the extent is marked last with extent_n 3 while
/// extent page 1 still links to the tail. With `link_tail` the tail links to
/// that page, as the append wrote it. Returns the extent base, the page
/// after the extent, and the count of fks before the overflow.
fn write_inflated_after_tail(
    t: &ScriptHashTable,
    sh: [u8; 32],
    link_tail: bool,
) -> (u64, u64, usize) {
    let (base, tail, neighbour, neighbour_ents, n) = extent_with_tail_and_neighbour(t, sh);
    let glue_spot = base + 2 * SH_PAGE_SIZE as u64;
    t.unlink_creates_batch(&[(neighbour, neighbour_ents)])
        .unwrap();
    t.commit_deferred_empty_heads().unwrap();
    {
        let home = t.key_home(&sh).unwrap();
        let body = t.body_for(&sh, home);
        let mut alloc = t.alloc_for(&sh, home).lock().unwrap();
        let mut gaps = Vec::new();
        let page_off = t.alloc_page(body, &mut alloc, &mut gaps).unwrap();
        assert_eq!(page_off, glue_spot);
        if link_tail {
            let mut tail_page = [0u8; SH_PAGE_SIZE];
            body.read_at(tail, &mut tail_page).unwrap();
            sh_page_set_next(&mut tail_page, glue_spot).unwrap();
            body.write_at(tail, &tail_page).unwrap();
        }
        let mut page = [0u8; SH_PAGE_SIZE];
        sh_page_pack_extent_last_fks(&mut page, &[n as u64 + 2], base, 3, 0).unwrap();
        body.write_at(glue_spot, &page).unwrap();
    }
    let (_, home) = t.locate_head(&sh).unwrap().unwrap();
    t.unlink_write_home(&sh, home, &ShHeadValue::extent(glue_spot))
        .unwrap();
    assert_eq!(extent_meta(t, &sh), (base, glue_spot, 3));
    (base, glue_spot, n)
}

/// Inflated `extent_n` after a linked tail reads by `next` links and accepts
/// appends, while an unlinked prefix that does not reach `last_page` is corrupt.
#[test]
fn extent_inflated_n_reads_by_links_and_broken_prefix_corrupt() {
    let (_dir, t) = sh_tiny();
    let mut sh = [0u8; 32];
    sh[0] = 0x21;
    sh[1] = 0xc0;
    let (_, _, n) = write_inflated_after_tail(&t, sh, true);
    let want: Vec<Fk> = (1..=(n + 2) as u64).map(Fk).collect();
    assert_eq!(t.create_fks(&sh).unwrap(), want);
    assert_eq!(t.entries(&sh).unwrap().len(), want.len());
    put_create(&t, rec(sh, n as u64 + 3, 0));
    let want2: Vec<Fk> = (1..=(n + 3) as u64).map(Fk).collect();
    assert_eq!(t.create_fks(&sh).unwrap(), want2);

    let (_dir2, t2) = sh_tiny();
    let mut sh2 = [0u8; 32];
    sh2[0] = 0x21;
    sh2[1] = 0xd0;
    write_inflated_after_tail(&t2, sh2, false);
    match t2.create_fks(&sh2) {
        Err(StoreError::Corrupt(m)) => assert_eq!(m, "scripthash extent prefix next links broken"),
        other => panic!("expected Corrupt, got {other:?}"),
    }
}

/// Suffix unlinks (single and multi-page batch) rewrite only the tail budget
/// instead of copying the whole extent prefix.
#[test]
fn extent_suffix_single_and_batch_unlink_budget() {
    let n1 = (SH_PAGE_STREAM_MAX as u64).saturating_add(400);
    let (_d1, t1, sh1, _) = pack_single_extent(0x31, n1);
    let before1 = t1.body().logical_len();
    assert!(t1.unlink_create(&sh1, Fk(n1), 0).unwrap());
    assert!(t1.body().logical_len().saturating_sub(before1) <= SH_PAGE_SIZE as u64);
    let got1 = t1.entries(&sh1).unwrap();
    assert_eq!(got1.len(), (n1 - 1) as usize);
    assert_eq!(
        (got1.first().map(|e| e.0), got1.last().map(|e| e.0)),
        (Some(Fk(1)), Some(Fk(n1 - 1)))
    );
    let after1 = t1.body().logical_len();
    assert!(!t1.unlink_create(&sh1, Fk(n1), 0).unwrap());
    assert_eq!(
        t1.body().logical_len(),
        after1,
        "absent unlink must not grow"
    );

    let n2 = (SH_PAGE_STREAM_MAX as u64).saturating_mul(2);
    let (_d2, t2, sh2, _) = pack_single_extent(0x32, n2);
    let drop_n = (SH_PAGE_STREAM_MAX as u64).saturating_add(50);
    let fks: Vec<_> = ((n2 - drop_n + 1)..=n2).map(Fk).collect();
    let before2 = t2.body().logical_len();
    assert!(t2.unlink_creates(&sh2, &fks).unwrap());
    assert!(t2.body().logical_len().saturating_sub(before2) <= (SH_PAGE_SIZE as u64) * 2);
    let got2 = t2.entries(&sh2).unwrap();
    assert_eq!(got2.len(), (n2 - drop_n) as usize);
    assert_eq!(got2.last().map(|e| e.0), Some(Fk(n2 - drop_n)));
    assert!(!t2.unlink_creates(&sh2, &fks).unwrap());
    assert_eq!(t2.entries(&sh2).unwrap().len(), got2.len());
}

/// Torn tails on both ingest and main homes restore the page and head word on open.
#[test]
fn extent_main_and_ingest_torn_tail_restore_on_open() {
    let dir_i = tmp();
    let sh_i = script_hash(&[0x36]);
    let ni = 300u64;
    {
        let t = ScriptHashTable::create_tiny(&dir_i).unwrap();
        let many: Vec<_> = (1..=ni).map(|i| rec(sh_i, i, 0)).collect();
        t.put_create_batch_append(&many).unwrap();
        assert!(matches!(t.key_home(&sh_i).unwrap(), KeyHome::Ingest));
        t.test_tear_extent_tail(&sh_i).unwrap();
    }
    let ti = ScriptHashTable::open_tiny(&dir_i).unwrap();
    let got_i = ti.entries(&sh_i).unwrap();
    assert_eq!(got_i.len(), ni as usize);
    assert_eq!(
        (got_i.first().map(|e| e.0), got_i.last().map(|e| e.0)),
        (Some(Fk(1)), Some(Fk(ni)))
    );

    let nm = (SH_PAGE_STREAM_MAX as u64).saturating_add(10);
    let (dir_m, tm, sh_m, _) = pack_single_extent(0x33, nm);
    tm.test_tear_extent_tail(&sh_m).unwrap();
    drop(tm);
    let tm = ScriptHashTable::open_tiny(&dir_m).unwrap();
    let got_m = tm.entries(&sh_m).unwrap();
    assert_eq!(got_m.len(), nm as usize);
    assert_eq!(
        (got_m.first().map(|e| e.0), got_m.last().map(|e| e.0)),
        (Some(Fk(1)), Some(Fk(nm)))
    );
    assert!(matches!(
        tm.head_value(&sh_m).unwrap().unwrap(),
        ShHeadValue::Extent { .. }
    ));
}

fn page_freelist_is_acyclic(t: &ScriptHashTable, sh: &[u8; 32]) -> bool {
    let home = t.key_home(sh).unwrap();
    let body = t.body_for(sh, home);
    let alloc = t.alloc_for(sh, home).lock().unwrap();
    let mut off = alloc.free_head[SH_PAGE_SLAB_CLASS as usize];
    let mut seen = std::collections::HashSet::new();
    let mut guard = 0u32;
    while off != 0 {
        if !seen.insert(off) || guard > 10_000 {
            return false;
        }
        guard = guard.saturating_add(1);
        let mut next = [0u8; 8];
        if body.read_at(off, &mut next).is_err() {
            return false;
        }
        off = u64::from_le_bytes(next);
    }
    true
}

/// Deferred full-extent drop covers repeated defer + mid-commit free error,
/// rebuilding and dropping a new chain after a free error, and partial batch commit.
#[test]
fn extent_drop_all_deferred_retry_rebuild_and_partial_error() {
    let n = 300u64;
    let fks: Vec<_> = (1..=n).map(Fk).collect();

    // 1. Repeated defer + mid-commit free error releases pages once.
    let dir1 = tmp();
    let sh1 = script_hash(&[0x72]);
    let t1 = ScriptHashTable::create_tiny(&dir1).unwrap();
    let many1: Vec<_> = (1..=n).map(|i| rec(sh1, i, 0)).collect();
    t1.put_create_batch_append(&many1).unwrap();
    t1.unlink_creates_batch(&[(sh1, fks.clone())]).unwrap();
    assert!(t1.deferred_empty(&sh1) && t1.entries(&sh1).unwrap().len() == n as usize);
    t1.unlink_creates_batch(&[(sh1, fks.clone())]).unwrap();
    ScriptHashTable::fail_next_deferred_free();
    assert!(t1.commit_deferred_empty_heads().is_err());
    assert!(t1.deferred_empty(&sh1));
    t1.commit_deferred_empty_heads().unwrap();
    assert!(!t1.deferred_empty(&sh1) && t1.entries(&sh1).unwrap().is_empty());
    assert!(page_freelist_is_acyclic(&t1, &sh1));
    put_create(&t1, rec(sh1, n + 1, 0));
    assert_eq!(t1.entries(&sh1).unwrap().len(), 1);

    // 2. Rebuilt chain after a free error still publishes its empty head.
    let dir2 = tmp();
    let sh2 = script_hash(&[0x74]);
    let t2 = ScriptHashTable::create_tiny(&dir2).unwrap();
    let many2: Vec<_> = (1..=n).map(|i| rec(sh2, i, 0)).collect();
    t2.put_create_batch_append(&many2).unwrap();
    t2.unlink_creates_batch(&[(sh2, fks.clone())]).unwrap();
    ScriptHashTable::fail_next_deferred_free();
    assert!(t2.commit_deferred_empty_heads().is_err());
    assert!(t2.deferred_empty(&sh2));
    let more: Vec<_> = (n + 1..=n + n).map(|i| rec(sh2, i, 0)).collect();
    t2.put_create_batch_append(&more).unwrap();
    let new_fks: Vec<_> = (n + 1..=n + n).map(Fk).collect();
    t2.unlink_creates_batch(&[(sh2, new_fks)]).unwrap();
    t2.commit_deferred_empty_heads().unwrap();
    assert!(!t2.deferred_empty(&sh2) && t2.entries(&sh2).unwrap().is_empty());
    assert!(page_freelist_is_acyclic(&t2, &sh2));

    // 3. One key's free error still commits the other key in the batch.
    let dir3 = tmp();
    let (sh_a, sh_b) = (script_hash(&[0x75]), script_hash(&[0x76]));
    let t3 = ScriptHashTable::create_tiny(&dir3).unwrap();
    let many_a: Vec<_> = (1..=n).map(|i| rec(sh_a, i, 0)).collect();
    t3.put_create_batch_append(&many_a).unwrap();
    put_create(&t3, rec(sh_b, 1, 0));
    t3.unlink_creates_batch(&[(sh_a, fks), (sh_b, vec![Fk(1)])])
        .unwrap();
    ScriptHashTable::fail_next_deferred_free();
    assert!(t3.commit_deferred_empty_heads().is_err());
    let (a_wait, b_wait) = (t3.deferred_empty(&sh_a), t3.deferred_empty(&sh_b));
    assert_ne!(a_wait, b_wait, "one free error left both keys unpublished");
    let (done, stuck) = if a_wait { (sh_b, sh_a) } else { (sh_a, sh_b) };
    assert!(t3.entries(&done).unwrap().is_empty());
    t3.commit_deferred_empty_heads().unwrap();
    assert!(!t3.deferred_empty(&stuck) && t3.entries(&stuck).unwrap().is_empty());
    assert!(page_freelist_is_acyclic(&t3, &sh_a));
}

/// While an empty head is queued: a one-key unlink is refused without touching
/// either key, and reopening before the tip flush preserves the creates.
#[test]
fn extent_drop_all_unflushed_keep_and_single_key_reject() {
    let dir1 = tmp();
    let (a, b) = (script_hash(&[0x81]), script_hash(&[0x82]));
    let t1 = ScriptHashTable::create_tiny(&dir1).unwrap();
    put_create(&t1, rec(a, 1, 0));
    put_create(&t1, rec(b, 2, 0));
    t1.unlink_creates_batch(&[(a, vec![Fk(1)])]).unwrap();
    assert!(t1.deferred_empty(&a) && t1.entries(&a).unwrap().len() == 1);
    let err = t1.unlink_creates(&b, &[Fk(2)]).unwrap_err();
    assert!(matches!(err, StoreError::Rejected(_)), "{err}");
    assert!(t1.deferred_empty(&a));
    assert_eq!(
        (t1.entries(&a).unwrap().len(), t1.entries(&b).unwrap().len()),
        (1, 1)
    );
    t1.commit_deferred_empty_heads().unwrap();
    assert!(!t1.deferred_empty(&a) && t1.entries(&a).unwrap().is_empty());
    assert_eq!(t1.entries(&b).unwrap().len(), 1);

    let dir2 = tmp();
    let sh = script_hash(&[0x71]);
    let n = 300u64;
    {
        let t2 = ScriptHashTable::create_tiny(&dir2).unwrap();
        let many: Vec<_> = (1..=n).map(|i| rec(sh, i, 0)).collect();
        t2.put_create_batch_append(&many).unwrap();
        assert!(matches!(
            t2.head_value(&sh).unwrap().unwrap(),
            ShHeadValue::Extent { .. }
        ));
        t2.unlink_creates_batch(&[(sh, (1..=n).map(Fk).collect())])
            .unwrap();
        assert!(t2.deferred_empty(&sh) && t2.entries(&sh).unwrap().len() == n as usize);
    }
    let t2 = ScriptHashTable::open_tiny(&dir2).unwrap();
    let got = t2.entries(&sh).unwrap();
    assert_eq!(got.len(), n as usize);
    assert_eq!(
        (got.first().map(|e| e.0), got.last().map(|e| e.0)),
        (Some(Fk(1)), Some(Fk(n)))
    );
}

/// A torn tail on a sealed overflow file, and again after L1 promote.
#[test]
fn extent_sealed_ovf_torn_tail_restores_on_open() {
    let dir = tmp();
    let n = 300u64;
    let mut sh = [0u8; 32];
    sh[0] = 0x37;
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        let sh_main = script_hash(&[0x10]);
        let mut session = t.pack_shard_session(0).unwrap();
        push_chain(&mut session, sh_main, &[Fk(1)]);
        seal_session(&t, 0, session);
        let many: Vec<_> = (1..=n).map(|i| rec(sh, i, 0)).collect();
        t.put_create_batch_append(&many).unwrap();
        for i in 0..210u32 {
            let filler = script_hash(&[0xa4, (i & 0xff) as u8, (i >> 8) as u8, 0x04]);
            put_create(&t, rec(filler, 5000 + u64::from(i), 0));
        }
        assert!(matches!(t.key_home(&sh).unwrap(), KeyHome::SealedOvf));
        t.test_tear_extent_tail(&sh).unwrap();
        t.flush().unwrap();
    }
    {
        let t = ScriptHashTable::open_tiny(&dir).unwrap();
        assert_eq!(t.entries(&sh).unwrap().len(), n as usize);
        for i in 0..210u32 {
            let filler = script_hash(&[0xa5, (i & 0xff) as u8, (i >> 8) as u8, 0x05]);
            put_create(&t, rec(filler, 8000 + u64::from(i), 0));
        }
        t.compact_sealed_ovf().unwrap();
        assert!(t.ovf_l1.lock().unwrap().is_some());
        assert!(matches!(t.key_home(&sh).unwrap(), KeyHome::SealedOvf));
        t.test_tear_extent_tail(&sh).unwrap();
        t.flush().unwrap();
    }
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), n as usize);
    assert_eq!(got.last().map(|e| e.0), Some(Fk(n)));
}

/// Removing a middle create roundtrips across reopen, and dropping a whole
/// tail page stays readable for concurrent readers of the published head.
#[test]
fn extent_middle_unlink_and_whole_page_drop_readable() {
    let n = (SH_PAGE_STREAM_MAX as u64).saturating_mul(2);
    let (dir, t, sh, _) = pack_single_extent(0x34, n);
    assert!(t.unlink_create(&sh, Fk(10), 0).unwrap());
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), (n - 1) as usize);
    assert!(got.iter().all(|e| e.0 != Fk(10)));
    t.flush().unwrap();
    drop(t);
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), (n - 1) as usize);
    assert!(got.iter().all(|e| e.0 != Fk(10)));

    let (_dir2, t2, sh2, _) = pack_single_extent(0x39, n);
    t2.watch_readable_during_unlink(true);
    assert!(t2.unlink_create(&sh2, Fk(n), 0).unwrap());
    assert!(!t2.readable_broke());
    t2.watch_readable_during_unlink(false);
    let got2 = t2.entries(&sh2).unwrap();
    assert_eq!(got2.len(), (n - 1) as usize);
    assert_eq!(got2.last().map(|e| e.0), Some(Fk(n - 1)));
}

fn pack_single_extent(
    tag: u8,
    n: u64,
) -> (
    rbitcoin_store::testutil::TempDir,
    ScriptHashTable,
    [u8; 32],
    u64,
) {
    let (dir, t) = sh_tiny();
    let mut sh = [0u8; 32];
    sh[0] = tag;
    let ents: Vec<_> = (1..=n).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    seal_session(&t, 0, session);
    let last_page = match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => last_page,
        other => panic!("expected extent, got {other:?}"),
    };
    (dir, t, sh, last_page)
}

fn edit_page(body: &TableFile, off: u64, f: impl FnOnce(&mut [u8; SH_PAGE_SIZE])) {
    let mut page = [0u8; SH_PAGE_SIZE];
    body.read_at(off, &mut page).unwrap();
    f(&mut page);
    body.write_at(off, &page).unwrap();
}

/// Extent tail append validation and recovery: non-ver2 and successor-bearing
/// tails refuse; zero creates counters (populated or empty tail) and inflated
/// `extent_n` hints still append cleanly.
#[test]
fn extent_tail_append_validation_and_recount_neighborhood() {
    // 1. Non-ver2 extent tail refuses append.
    {
        let n = SH_PAGE_STREAM_MAX as u64;
        let (_dir, t, sh, last_page) = pack_single_extent(0x35, n);
        edit_page(t.body(), last_page, |p| p[0] = 0);
        let msg = t
            .put_create_batch_append(&[rec(sh, n + 1, 0)])
            .unwrap_err()
            .to_string();
        assert!(
            msg.contains("scripthash extent last page not ver=2"),
            "{msg}"
        );
    }

    // 2. Tail page that still names a successor refuses append.
    {
        let n = 2100u64;
        let (_dir, t, sh, last) = pack_single_extent(0x3e, n);
        edit_page(t.body(), last, |p| sh_page_set_next(p, last).unwrap());
        let err = t.put_create_batch_append(&[rec(sh, n + 1, 0)]).unwrap_err();
        assert!(
            err.to_string()
                .contains("scripthash extent last page is not the extent tail"),
            "{err}"
        );
    }

    // 3. Zero creates counter recounts from the pages before appending.
    {
        let n = 2100u64;
        let (_dir, t, sh, last) = pack_single_extent(0x3f, n);
        edit_page(t.body(), last, |p| sh_page_set_extent_creates(p, 0));
        put_create(&t, rec(sh, n + 1, 0));
        let got = t.entries(&sh).unwrap();
        assert_eq!(got.len(), n as usize + 1);
        assert_eq!(got.last().map(|e| e.0), Some(Fk(n + 1)));
    }

    // 4. Empty tail with zero creates counter still accepts one create.
    {
        let n = 2100u64;
        let (_dir, t, sh, last) = pack_single_extent(0x40, n);
        zero_n_fks(t.body(), last);
        edit_page(t.body(), last, |p| sh_page_set_extent_creates(p, 0));
        put_create(&t, rec(sh, n + 1, 0));
        let got = t.entries(&sh).unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].0, Fk(n + 1));
    }

    // 5. Inflated `extent_n` is treated as a hint; ver=2 page is still the tail.
    {
        let (_dir, t) = sh_tiny();
        let sh = script_hash(&[0x7d]);
        let n = 600u32;
        let many: Vec<_> = (1..=n).map(|v| rec(sh, u64::from(v), v)).collect();
        t.put_create_batch_append(&many).unwrap();
        let ShHeadValue::Extent { last_page } = t.head_value(&sh).unwrap().unwrap() else {
            panic!("expected extent");
        };
        edit_page(t.ovf_file(), last_page, |arr| {
            let (base, pages) = sh_page_extent(arr).unwrap().expect("ver=2 last page");
            let over = (64 * 1024 * 1024 / SH_PAGE_SIZE as u64) as u32 + 1;
            assert!(over > pages);
            sh_page_set_extent(arr, base, over).unwrap();
        });
        put_create(&t, rec(sh, u64::from(n) + 1, 0));
        let got = t.entries(&sh).unwrap();
        assert_eq!(got.len(), n as usize + 1);
        assert_eq!(got.last().map(|e| e.0), Some(Fk(u64::from(n) + 1)));
    }
}

/// A linked tail popped from the page freelist may sit below the extent.
#[test]
fn append_accepts_linked_tail_below_the_extent() {
    let (_dir, t) = sh_tiny();
    let n = SH_PAGE_STREAM_MAX + SH_PAGE_EXTENT_STREAM_MAX - 1;
    let mut sh_a = [0u8; 32];
    sh_a[0] = 0x51;
    let mut sh = [0u8; 32];
    sh[0] = 0x52;
    let mut sh_gap = [0u8; 32];
    sh_gap[0] = 0x53;
    let a_ents: Vec<_> = (1..=SH_PAGE_STREAM_MAX as u64).map(Fk).collect();
    let ents: Vec<_> = (1..=n as u64).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh_a, &a_ents);
    push_chain(&mut session, sh, &ents);
    push_chain(&mut session, sh_gap, &[Fk(1), Fk(2)]);
    seal_session(&t, 0, session);
    let a_page = match t.head_value(&sh_a).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => last_page,
        other => panic!("expected extent for the low key, got {other:?}"),
    };
    let (base, _, pages) = extent_meta(&t, &sh);
    let end = base + u64::from(pages - 1) * SH_PAGE_SIZE as u64;
    assert!(
        a_page < end,
        "freed page {a_page} must sit below extent end {end}"
    );
    assert!(t.unlink_creates(&sh_a, &a_ents).unwrap());
    put_create(&t, rec(sh, n as u64 + 1, 0));
    let (_, last, _) = extent_meta(&t, &sh);
    assert!(
        last < end,
        "linked tail {last} should sit below stamped end {end}"
    );
    put_create(&t, rec(sh, n as u64 + 2, 0));
    assert_eq!(t.entries(&sh).unwrap().len(), n + 2);
}

fn zero_n_fks(body: &rbitcoin_store::file::TableFile, off: u64) {
    edit_page(body, off, |page| {
        page[SH_PAGE_OFF_N_FKS..SH_PAGE_OFF_N_FKS + 2].copy_from_slice(&0u16.to_le_bytes());
    });
}

/// Empty-page extent unlinks: empty head walks to predecessor; empty predecessor
/// drops the key once tail clears; empty single-page extent reports absent.
#[test]
fn extent_empty_page_unlink_neighborhood() {
    let two_page_n = (SH_PAGE_STREAM_MAX as u64).saturating_mul(2);

    // 1. Empty head page walks back to populated predecessor.
    {
        let (_dir, t, sh, last) = pack_single_extent(0x3b, two_page_n);
        let (base, _, _) = extent_meta(&t, &sh);
        assert_ne!(last, base);
        zero_n_fks(t.body(), last);
        let before = t.entries(&sh).unwrap();
        assert!(!before.is_empty());
        let drop_fk = before.last().unwrap().0;
        assert!(t.unlink_create(&sh, drop_fk, 0).unwrap());
        let got = t.entries(&sh).unwrap();
        assert_eq!(got.len(), before.len() - 1);
        assert!(got.iter().all(|e| e.0 != drop_fk));
        assert_eq!(got.last().map(|e| e.0), Some(Fk(drop_fk.0 - 1)));
    }

    // 2. Empty predecessor drops the key when the tail is removed.
    {
        let (_dir, t, sh, last) = pack_single_extent(0x3c, two_page_n);
        let (base, _, _) = extent_meta(&t, &sh);
        assert_ne!(last, base);
        zero_n_fks(t.body(), base);
        let tail = t.entries(&sh).unwrap();
        assert!(!tail.is_empty() && tail.iter().all(|e| e.0 .0 > 1));
        let mut remove: Vec<Fk> = tail.iter().map(|e| e.0).collect();
        remove.push(Fk(1));
        assert!(t.unlink_creates(&sh, &remove).unwrap());
        assert!(t.entries(&sh).unwrap().is_empty());
    }

    // 3. Empty one-page extent has no create to drop.
    {
        let (_dir, t, sh, last) = pack_single_extent(0x3d, 2100);
        let (base, _, pages) = extent_meta(&t, &sh);
        assert_eq!((pages, last), (1, base));
        zero_n_fks(t.body(), last);
        assert!(!t.unlink_create(&sh, Fk(1), 0).unwrap());
        assert!(t.entries(&sh).unwrap().is_empty());
    }
}

fn ingest_handle_and_ahead(
    t: &ScriptHashTable,
) -> (rbitcoin_store::io_handle::IoHandle, std::path::PathBuf) {
    let g = t.ingest.lock().unwrap();
    let head = g.as_ref().unwrap();
    let path = head.file.path.clone();
    let mut name = path.file_name().unwrap().to_os_string();
    name.push(".ahead");
    (head.file.io_handle(), path.parent().unwrap().join(name))
}

/// Batch unlink publishes multiple heads across reopen, merges repeated keys,
/// and shares one body barrier and one ingest-head barrier.
#[test]
fn unlink_batch_publish_merge_and_single_sync_barriers() {
    let (dir1, t1) = sh_tiny();
    let (a, b, c) = (
        script_hash(&[0x61]),
        script_hash(&[0x62]),
        script_hash(&[0x65]),
    );
    for i in 1..=3u64 {
        put_create(&t1, rec(a, i, i as u32));
        put_create(&t1, rec(b, i + 10, i as u32));
        put_create(&t1, rec(c, i, i as u32));
    }
    t1.unlink_creates_batch(&[
        (a, vec![Fk(2)]),
        (b, vec![Fk(12)]),
        (c, vec![Fk(1)]),
        (c, vec![Fk(2)]),
    ])
    .unwrap();
    assert_eq!(t1.entries(&a).unwrap().len(), 2);
    assert!(t1.entries(&a).unwrap().iter().all(|e| e.0 != Fk(2)));
    assert_eq!(t1.entries(&b).unwrap().len(), 2);
    assert!(t1.entries(&b).unwrap().iter().all(|e| e.0 != Fk(12)));
    assert_eq!(create_fks(&t1, &c), vec![3]);
    t1.flush().unwrap();
    drop(t1);
    let t1 = ScriptHashTable::open_tiny(&dir1).unwrap();
    assert_eq!(
        (t1.entries(&a).unwrap().len(), t1.entries(&b).unwrap().len()),
        (2, 2)
    );
    assert_eq!(create_fks(&t1, &c), vec![3]);

    // Two frees on one body take one device barrier, then one alloc header.
    let (_dir2, t2) = sh_tiny();
    let (a2, b2) = (script_hash(&[0x63]), script_hash(&[0x64]));
    for i in 1..=3u64 {
        put_create(&t2, rec(a2, i, i as u32));
        put_create(&t2, rec(b2, i + 10, i as u32));
    }
    let body_h = t2.ovf_file().io_handle();
    let _disarm_body = rbitcoin_store::io_handle::FaultGuard::handle(body_h);
    rbitcoin_store::io_handle::arm_fail_sync_after(body_h, 3, 1);
    t2.unlink_creates_batch(&[(a2, vec![Fk(2)]), (b2, vec![Fk(12)])])
        .unwrap();
    assert_eq!(
        (
            t2.entries(&a2).unwrap().len(),
            t2.entries(&b2).unwrap().len()
        ),
        (2, 2)
    );

    // Two ingest-head rewrites share one head barrier and leave no `.ahead`.
    let (_dir3, t3) = sh_tiny();
    let (a3, b3) = (script_hash(&[0x65]), script_hash(&[0x66]));
    for i in 1..=3u64 {
        put_create(&t3, rec(a3, i, i as u32));
        put_create(&t3, rec(b3, i + 10, i as u32));
    }
    let (head_h, ahead) = ingest_handle_and_ahead(&t3);
    let _disarm_head = rbitcoin_store::io_handle::FaultGuard::handle(head_h);
    rbitcoin_store::io_handle::arm_fail_sync_after(head_h, 1, 1);
    t3.unlink_creates_batch(&[(a3, vec![Fk(2)]), (b3, vec![Fk(12)])])
        .unwrap();
    assert_eq!(
        (
            t3.entries(&a3).unwrap().len(),
            t3.entries(&b3).unwrap().len()
        ),
        (2, 2)
    );
    assert!(!ahead.exists(), "ingest ahead sidecar still present");
}

/// Covered ingest rows share one head barrier. A second sync is the per-key clear.
#[test]
fn drop_overflow_covered_by_packed_main_syncs_the_head_once() {
    let (_dir, t) = sh_tiny();
    let (a, b) = (script_hash(&[0x21]), script_hash(&[0x22]));
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, a, &[Fk(1)]);
    push_chain(&mut session, b, &[Fk(2)]);
    seal_session(&t, 0, session);
    put_create(&t, rec(script_hash(&[0x23]), 3, 0));
    {
        let g = t.ingest.lock().unwrap();
        let head = g.as_ref().unwrap();
        head.insert(
            &rbitcoin_store::testutil::sh_marked(),
            &a,
            &ShHeadValue::inline_one(Fk(11)),
        )
        .unwrap();
        head.insert(
            &rbitcoin_store::testutil::sh_marked(),
            &b,
            &ShHeadValue::inline_one(Fk(12)),
        )
        .unwrap();
    }
    let (handle, ahead) = ingest_handle_and_ahead(&t);
    let _disarm = rbitcoin_store::io_handle::FaultGuard::handle(handle);
    rbitcoin_store::io_handle::arm_fail_sync_after(handle, 1, 1);
    t.drop_overflow_covered_by_packed_main(0).unwrap();
    let g = t.ingest.lock().unwrap();
    let head = g.as_ref().unwrap();
    assert!(head.get(&a).unwrap().is_none() && head.get(&b).unwrap().is_none());
    assert!(!ahead.exists(), "ingest ahead sidecar still present");
}

/// A sealed-overflow unlink does not sync ingest, so it must leave an
/// outstanding ingest `.ahead` image in place.
#[test]
fn sealed_unlink_keeps_an_outstanding_ingest_ahead() {
    let (_dir, t) = sh_tiny();
    let sh_main = script_hash(&[0x10]);
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh_main, &[Fk(1)]);
    seal_session(&t, 0, session);
    let sealed = script_hash(&[0xa6, 0x01]);
    put_create(&t, rec(sealed, 1, 0));
    put_create(&t, rec(sealed, 2, 0));
    put_create(&t, rec(sealed, 3, 0));
    for i in 0..210u32 {
        let filler = script_hash(&[0xa6, (i & 0xff) as u8, (i >> 8) as u8, 0x06]);
        if filler == sealed {
            continue;
        }
        put_create(&t, rec(filler, 5000 + u64::from(i), 0));
    }
    assert!(matches!(t.key_home(&sealed).unwrap(), KeyHome::SealedOvf));
    let live = script_hash(&[0xa7]);
    put_create(&t, rec(live, 9, 0));
    let ahead = {
        let g = t.ingest.lock().unwrap();
        let head = g.as_ref().unwrap();
        head.stage_rewrites(&[(live, ShHeadValue::inline_one(Fk(9)))])
            .unwrap();
        let path = head.file.path.clone();
        let mut name = path.file_name().unwrap().to_os_string();
        name.push(".ahead");
        path.parent().unwrap().join(name)
    };
    assert!(ahead.is_file(), "stage must leave an ingest ahead image");
    t.unlink_creates_batch(&[(sealed, vec![Fk(2)])]).unwrap();
    assert_eq!(t.entries(&sealed).unwrap().len(), 2);
    assert!(
        ahead.is_file(),
        "sealed unlink removed the ingest ahead image"
    );
}

/// Cold re-init clears heads even when `live_count` is already 0 and drops
/// post-pack ingest keys alongside main keys.
#[test]
fn reinit_for_cold_materialize_clears_zero_live_and_late_ingest() {
    let (_dir1, t1) = sh_tiny();
    let mut sh = [0u8; 32];
    sh[0] = 0x7e;
    let mut s1 = t1.pack_shard_session(0).unwrap();
    push_chain(&mut s1, sh, &[Fk(42)]);
    seal_session(&t1, 0, s1);
    assert!(!t1.head_is_empty());
    t1.test_zero_live_count_keep_head().unwrap();
    assert_eq!(t1.entry_count(), 0);
    assert!(!t1.head_is_empty());
    t1.reinit_empty_for_cold_materialize().unwrap();
    assert!(t1.head_is_empty() && t1.entry_count() == 0);

    let (_dir2, t2) = sh_tiny();
    let (packed, late) = (script_hash(&[0x71]), script_hash(&[0x72]));
    let mut s2 = t2.pack_shard_session(0).unwrap();
    push_chain(&mut s2, packed, &[Fk(42)]);
    seal_session(&t2, 0, s2);
    put_create(&t2, rec(late, 7, 1));
    put_create(&t2, rec(late, 8, 2));
    assert_eq!(t2.entries(&late).unwrap().len(), 2);
    t2.reinit_empty_for_cold_materialize().unwrap();
    assert!(t2.head_is_empty());
    assert!(t2.entries(&late).unwrap().is_empty());
    assert!(t2.entries(&packed).unwrap().is_empty());
}

fn script_for_prefix_shard(shard: usize, n_shards: usize) -> Vec<u8> {
    for n in 0u32..100_000 {
        let script = vec![0x51, n as u8, (n >> 8) as u8, (n >> 16) as u8];
        if prefix_shard_of(&script_hash(&script), n_shards) == shard {
            return script;
        }
    }
    panic!("no script for shard {shard} of {n_shards}");
}

fn two_scripts_same_shard_reverse_hash(shard: usize, n_shards: usize) -> (Vec<u8>, Vec<u8>) {
    let mut found: Vec<(Vec<u8>, [u8; 32])> = Vec::new();
    for n in 0u32..200_000 {
        let script = vec![0x51, n as u8, (n >> 8) as u8, (n >> 16) as u8];
        let sh = script_hash(&script);
        if prefix_shard_of(&sh, n_shards) == shard {
            found.push((script, sh));
            if found.len() >= 8 {
                break;
            }
        }
    }
    found.sort_by_key(|a| a.1);
    assert!(
        found.len() >= 2,
        "need two scripts in shard {shard}/{n_shards}"
    );
    let low = found.first().unwrap().0.clone();
    let high = found.last().unwrap().0.clone();
    assert!(script_hash(&low) < script_hash(&high));
    (low, high)
}

fn class_a_coinbase(
    txid: [u8; 32],
    script: Vec<u8>,
) -> (
    rbitcoin_store::TxRecord,
    Vec<rbitcoin_store::InputRecord>,
    Vec<rbitcoin_store::OutputRecord>,
) {
    (
        rbitcoin_store::TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![rbitcoin_store::InputRecord::coinbase(
            u32::MAX,
            vec![0x01],
            vec![],
        )],
        vec![rbitcoin_store::OutputRecord::unspent(50, script)],
    )
}

fn decode_post_keys(dir: &std::path::Path, shard: usize) -> Vec<[u8; 16]> {
    load_post_shard_entries(dir, shard)
        .unwrap()
        .into_iter()
        .map(|(k, _)| k)
        .collect()
}

fn capture_info_logs(f: impl FnOnce()) -> Vec<String> {
    rbitcoin_log::capture_logs(true);
    f();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    logs.into_iter()
        .filter_map(|(level, m)| (level == rbitcoin_log::Level::Info).then_some(m))
        .collect()
}

fn seed_unsorted_store(
    items: &[([u8; 32], Vec<u8>)],
) -> (
    rbitcoin_store::testutil::TempDir,
    rbitcoin_store::Store,
    usize,
    std::path::PathBuf,
) {
    let (dir, s) = sh_store();
    for (txid, script) in items {
        s.put_tx_full_batch_indexed(&[class_a_coinbase(*txid, script.clone())], true)
            .unwrap();
    }
    let n_shards = s.scripthash.head_shard_count();
    let udir = rbitcoin_store::unsorted_shard_dir(s.path());
    (dir, s, n_shards, udir)
}

fn check_unsorted_collect_and_merge_contracts() {
    // 1. Collect unique keys per shard, seal head + multi fuse, log workers/fold/bdz.
    let (_dir, s, n_shards, udir) = seed_unsorted_store(&[
        ([1u8; 32], vec![0x51]),
        ([2u8; 32], vec![0x51]),
        ([3u8; 32], vec![0x52]),
        ([4u8; 32], vec![0x53]),
    ]);
    let mut out = None;
    let info = capture_info_logs(|| {
        out = Some(
            rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 2, None).unwrap(),
        );
    });
    let out = out.unwrap();
    assert!(
        info.iter()
            .any(|m| m.contains("scripthash keys collect start workers=")
                && m.contains("budget_MiB=1536 ")),
        "keys collect workers and budget, got {info:?}"
    );
    let merge_starts: Vec<&str> = info
        .iter()
        .map(String::as_str)
        .filter(|m| m.contains("scripthash keys merge start"))
        .collect();
    assert_eq!(merge_starts.len(), 1, "one keys merge start, got {info:?}");
    assert!(
        merge_starts[0].contains("n_shards=") && merge_starts[0].contains("workers="),
        "keys merge start workers, got {info:?}"
    );
    assert!(
        info.iter().any(|m| {
            m.contains("scripthash keys merge shard=") && m.contains("fold=") && m.contains("bdz=")
        }),
        "live merge shard fold/bdz, got {info:?}"
    );
    assert_eq!(out.per_shard.len(), n_shards);
    assert!(unsorted_done_last_fk(&udir, n_shards).is_some());
    assert_eq!(
        &std::fs::read(udir.join("DONE.keys")).unwrap()[0..8],
        b"SHKEYS02"
    );
    assert!(!udir.join("DONE").is_file());
    let sh_dupe = script_hash(&[0x51]);
    let si = prefix_shard_of(&sh_dupe, n_shards);
    let base = sorted_main_shard_path(s.path(), si, n_shards);
    let h = MphfHead::open(&base).unwrap();
    assert_eq!(
        h.get(&head_key_from_full(&sh_dupe)).unwrap().unwrap(),
        ShHeadValue::Empty
    );
    assert_eq!(
        h.get(&head_key_from_full(&script_hash(&[0x52])))
            .unwrap()
            .unwrap(),
        ShHeadValue::inline_one(Fk(3))
    );
    assert_eq!(
        h.get(&head_key_from_full(&script_hash(&[0x53])))
            .unwrap()
            .unwrap(),
        ShHeadValue::inline_one(Fk(4))
    );
    assert_eq!(out.per_shard[si], 3, "dupe collapsed; two singles kept");
    assert!(unsorted_multi_fuse_path(&udir, si).is_file());
    for shard in 0..n_shards {
        assert!(!unsorted_keys_path(&udir, shard).exists());
    }

    // 2. Leftover SHUNSRT3 has no DONE.keys and recollects cleanly.
    let (_dir, s, n_shards, udir) = seed_unsorted_store(&[([1u8; 32], vec![0x51])]);
    std::fs::create_dir_all(&udir).unwrap();
    let mut buf = Vec::new();
    buf.extend_from_slice(b"SHUNSRT3");
    buf.extend_from_slice(&(n_shards as u32).to_le_bytes());
    buf.extend_from_slice(&1u64.to_le_bytes());
    for _ in 0..n_shards {
        buf.extend_from_slice(&1u64.to_le_bytes());
    }
    std::fs::write(udir.join("DONE"), &buf).unwrap();
    std::fs::write(unsorted_shard_path(&udir, 0), [0u8; 24]).unwrap();
    assert!(unsorted_done_last_fk(&udir, n_shards).is_none());
    rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
    assert!(udir.join("DONE.keys").is_file() && !udir.join("DONE").is_file());
    assert!(!unsorted_shard_path(&udir, 0).is_file());
    assert!(!unsorted_keys_path(&udir, 0).exists());
    assert!(MphfHead::exists(&sorted_main_shard_path(
        s.path(),
        0,
        n_shards
    )));
}

#[test]
fn unsorted_collect_merge_mphf_and_postings_pipeline() {
    check_unsorted_collect_and_merge_contracts();

    // 3. Single-key MPHF unlinks key dir, stays unsealed, writes no multi fuse8.
    let (_dir, s, n_shards, udir) = seed_unsorted_store(&[([1u8; 32], vec![0x51])]);
    let info = capture_info_logs(|| {
        rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
        seal_mphf_from_keys(&s.scripthash, &udir, n_shards, None).unwrap();
    });
    let sh = script_hash(&[0x51]);
    let si = prefix_shard_of(&sh, n_shards);
    assert_eq!(
        info.iter()
            .filter(|m| m.contains("scripthash keys merge start"))
            .count(),
        1
    );
    assert!(info.iter().any(|m| {
        m.contains(&format!("scripthash keys merge shard={si:02x}"))
            && m.contains("fold=")
            && m.contains("bdz=")
    }));
    assert!(!unsorted_keys_path(&udir, si).exists());
    let base = sorted_main_shard_path(s.path(), si, n_shards);
    assert!(MphfHead::exists(&base) && !MphfHead::exists(&unsorted_mphf_base(&udir, si)));
    let h = MphfHead::open(&base).unwrap();
    let key = head_key_from_full(&sh);
    assert!(h.slot_for_key16(&key).is_ok());
    assert_eq!(
        h.get(&key).unwrap().unwrap(),
        ShHeadValue::inline_one(Fk(1))
    );
    assert!(s.scripthash.unsealed_main_shards().contains(&si));
    assert!(!unsorted_multi_fuse_path(&udir, si).is_file());

    // 4. Multi-key MPHF is Empty, writes fuse8, reinit keeps unsealed, postings skip singles.
    let (_dir, s, n_shards, udir) = seed_unsorted_store(&[
        ([1u8; 32], vec![0x51]),
        ([2u8; 32], vec![0x51]),
        ([3u8; 32], vec![0x52]),
    ]);
    rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 2, None).unwrap();
    seal_mphf_from_keys(&s.scripthash, &udir, n_shards, None).unwrap();
    let k_multi = head_key_from_full(&sh);
    let base = sorted_main_shard_path(s.path(), si, n_shards);
    assert!(MphfHead::open(&base)
        .unwrap()
        .get(&k_multi)
        .unwrap()
        .unwrap()
        .is_empty());
    let (fuse, fuse_mix) =
        SealedFuse8::read_keyed_from(&unsorted_multi_fuse_path(&udir, si)).unwrap();
    assert!(fuse.contains(fuse_mix.mix(&k_multi)));
    let post_info = capture_info_logs(|| {
        rbitcoin_store::scripthash_materialize::collect_posts_covering(
            &s.txs,
            &s.scripthash,
            &udir,
            2,
            false,
            None,
        )
        .unwrap();
    });
    assert!(post_info.iter().any(|m| {
        m.contains("scripthash postings collect start workers=") && m.contains("budget_MiB=1024 ")
    }));
    let posted = decode_post_keys(&udir, si);
    assert!(
        posted.contains(&k_multi),
        "multi creates land in post, got {posted:?}"
    );
    let k_single = head_key_from_full(&script_hash(&[0x52]));
    assert!(posted.iter().filter(|k| **k == k_single).count() <= 1);
    assert!(s.scripthash.unsealed_main_shards().contains(&si));
    s.scripthash.reinit_empty_for_cold_materialize().unwrap();
    assert!(s.scripthash.unsealed_main_shards().contains(&si) && MphfHead::exists(&base));
    std::fs::remove_file(udir.join("DONE.keys")).unwrap();
    rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
    seal_mphf_from_keys(&s.scripthash, &udir, n_shards, None).unwrap();
    assert!(MphfHead::open(&base)
        .unwrap()
        .get(&k_multi)
        .unwrap()
        .unwrap()
        .is_empty());
    assert!(s.scripthash.unsealed_main_shards().contains(&si));
}

fn sorted_entry_fks(table: &ScriptHashTable, sh: &[u8; 32]) -> Vec<u64> {
    let mut fks: Vec<u64> = table
        .entries(sh)
        .unwrap()
        .into_iter()
        .map(|e| e.0 .0)
        .collect();
    fks.sort_unstable();
    fks
}

#[test]
fn unsorted_pack_slot_stream_sort_and_fuse_fp() {
    // 1. Slot stream leaves recs empty and roundtrips.
    let dir = tmp();
    let t = four_shard_dir_table(&dir);
    let n_shards = t.head_shard_count();
    let (low, high) = two_scripts_same_shard_reverse_hash(0, n_shards);
    let (sh_lo, sh_hi) = (script_hash(&low), script_hash(&high));
    let (k_lo, k_hi) = (head_key_from_full(&sh_lo), head_key_from_full(&sh_hi));
    let base = sorted_main_shard_path(t.store_dir(), 0, n_shards);
    MphfHead::write_pack8(&base, &[(k_lo, 0), (k_hi, 0)]).unwrap();
    let head = MphfHead::open(&base).unwrap();
    let (slot_lo, slot_hi) = (
        head.slot_for_key16(&k_lo).unwrap(),
        head.slot_for_key16(&k_hi).unwrap(),
    );
    drop(head);
    let mut session = t.pack_shard_session(0).unwrap();
    session.push_sorted_slot_fk(slot_lo, Fk(2)).unwrap();
    session.push_sorted_slot_fk(slot_lo, Fk(5)).unwrap();
    session.push_sorted_slot_fk(slot_hi, Fk(4)).unwrap();
    session.push_sorted_slot_fk(slot_hi, Fk(8)).unwrap();
    let pack = session.finish_pack().unwrap();
    assert!(pack.recs.is_empty());
    assert_eq!(pack.slot_words.len(), 2);
    assert!(pack.slot_words.iter().any(|(s, _)| *s == slot_lo));
    assert!(pack.slot_words.iter().any(|(s, _)| *s == slot_hi));
    t.publish_packed_shard(0, pack).unwrap();
    let fks = |sh: &[u8; 32]| -> Vec<u64> {
        t.entries(sh).unwrap().into_iter().map(|e| e.0 .0).collect()
    };
    assert_eq!(fks(&sh_lo), vec![2, 5]);
    assert_eq!(fks(&sh_hi), vec![4, 8]);

    // 2. Unsorted pack sorts numeric FKs across segments and logs 4 shards.
    let dir = tmp();
    let sh_dir = dir.join("sh4");
    std::fs::create_dir_all(&sh_dir).unwrap();
    let table = four_shard_dir_table(&sh_dir);
    let n_shards = 4usize;
    let udir = sh_dir.join(UNSORTED_SHARD_DIR);
    std::fs::create_dir_all(udir.join("keys")).unwrap();
    std::fs::create_dir_all(udir.join("post")).unwrap();
    let (low, high) = two_scripts_same_shard_reverse_hash(1, n_shards);
    let (sh_lo, sh_hi) = (script_hash(&low), script_hash(&high));
    let (k_lo, k_hi) = (head_key_from_full(&sh_lo), head_key_from_full(&sh_hi));
    write_keys_spill_entries(&udir, 1, 0, &[(k_lo, None), (k_hi, None)]).unwrap();
    for shard in [0usize, 2, 3] {
        write_keys_spill_entries(&udir, shard, 0, &[]).unwrap();
    }
    seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
    drop(MphfHead::open(sorted_main_shard_path(&sh_dir, 1, n_shards)).unwrap());
    write_post_spill_entries(&udir, 1, 0, &[(k_hi, &[2u64][..]), (k_lo, &[3u64, 1][..])]).unwrap();
    write_post_spill_entries(&udir, 1, 1, &[(k_hi, &[256u64][..])]).unwrap();
    let mut mat = None;
    let info = capture_info_logs(|| {
        mat = Some(materialize_sh_from_unsorted(&table, &udir, 1, None).unwrap());
    });
    let mat = mat.unwrap();
    assert_eq!((mat.creates, mat.keys), (4, 2));
    assert_eq!(
        info.iter()
            .filter(|m| m.contains("scripthash unsorted pack shard="))
            .count(),
        4
    );
    assert_eq!(sorted_entry_fks(&table, &sh_lo), vec![1, 3]);
    assert_eq!(sorted_entry_fks(&table, &sh_hi), vec![2, 256]);

    // 3. Unsorted pack skips 1-fk fuse FP without growing body, rewrites multi Empty -> body.
    let dir = tmp();
    let (sh_dir, table, udir) = sh4_unsorted(&dir);
    std::fs::create_dir_all(udir.join("keys")).unwrap();
    std::fs::create_dir_all(udir.join("post")).unwrap();
    let sh_fp = script_hash(&script_for_prefix_shard(1, n_shards));
    let sh_multi = script_hash(&script_for_prefix_shard(2, n_shards));
    let (k_fp, k_multi) = (head_key_from_full(&sh_fp), head_key_from_full(&sh_multi));
    write_keys_spill_entries(&udir, 1, 0, &[(k_fp, Some(Fk(7)))]).unwrap();
    write_keys_spill_entries(&udir, 2, 0, &[(k_multi, None)]).unwrap();
    for shard in [0usize, 3] {
        write_keys_spill_entries(&udir, shard, 0, &[]).unwrap();
    }
    seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
    let bump_fp = table.bodies[1].logical_len();
    write_post_spill_entries(&udir, 1, 0, &[(k_fp, &[7u64][..])]).unwrap();
    write_post_spill_entries(&udir, 2, 0, &[(k_multi, &[10u64, 11][..])]).unwrap();
    let mut mat = None;
    let info = capture_info_logs(|| {
        mat = Some(materialize_sh_from_unsorted(&table, &udir, 2, None).unwrap());
    });
    assert!(info
        .iter()
        .any(|m| { m.contains("scripthash unsorted pack start") && m.contains("workers=2") }));
    if let (Some(done_idx), Some(shard_idx)) = (
        info.iter()
            .position(|m| m.contains("scripthash unsorted pack done")),
        info.iter()
            .position(|m| m.contains("scripthash unsorted pack shard=")),
    ) {
        assert!(shard_idx < done_idx);
    }
    assert_eq!(table.unsealed_main_shards().len(), 0);
    assert_eq!(table.bodies[1].logical_len(), bump_fp);
    assert_eq!(sorted_entry_fks(&table, &sh_fp), vec![7]);
    assert_eq!(sorted_entry_fks(&table, &sh_multi), vec![10, 11]);
    let h = MphfHead::open(sorted_main_shard_path(&sh_dir, 2, n_shards)).unwrap();
    assert!(!h.get(&k_multi).unwrap().unwrap().is_empty());
    assert!(mat.unwrap().creates >= 2);
}

#[test]
fn unsorted_collect_done_cancel_append_and_combined_resume() {
    // 1. Cancel before collect writes no DONE.keys.
    let (_dir_c, sc) = sh_store();
    sc.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], vec![0x51])], true)
        .unwrap();
    let cancel = AtomicBool::new(true);
    let err =
        rbitcoin_store::materialize_sh_unsorted_from_class_a(&sc, 1, 1, Some(&cancel)).unwrap_err();
    assert!(matches!(err, StoreError::Cancelled(_)), "{err}");
    let udir_c = rbitcoin_store::unsorted_shard_dir(sc.path());
    assert!(unsorted_done_last_fk(&udir_c, sc.scripthash.head_shard_count()).is_none());
    assert!(!udir_c.join("DONE.keys").is_file());

    // 2. DONE.keys records Class A last_fk; growing Class A recollects before pack.
    let (_dir_d, sd) = sh_store();
    sd.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], vec![0x51])], true)
        .unwrap();
    let n_shards = sd.scripthash.head_shard_count();
    let udir_d = rbitcoin_store::unsorted_shard_dir(sd.path());
    let out =
        rbitcoin_store::collect_unsorted_shard_files(&sd, &udir_d, n_shards, 1, None).unwrap();
    assert!(udir_d.join("DONE.keys").is_file());
    assert_eq!(out.last_fk, sd.txs.count());
    assert_eq!(
        unsorted_done_last_fk(&udir_d, n_shards),
        Some(sd.txs.count())
    );
    sd.put_tx_full_batch_indexed(&[class_a_coinbase([2u8; 32], vec![0x52])], true)
        .unwrap();
    assert!(sd.txs.count() > out.last_fk);
    let mat = rbitcoin_store::materialize_sh_unsorted_from_class_a(&sd, 1, 1, None).unwrap();
    assert!(mat.creates >= 2);
    assert_eq!(
        sd.scripthash.entries(&script_hash(&[0x51])).unwrap().len(),
        1
    );
    assert_eq!(
        sd.scripthash.entries(&script_hash(&[0x52])).unwrap().len(),
        1
    );

    // 3. Combined resume finishes 4 shards and a repeated pack returns the 4 creates.
    let (dir4, s4) = sh_store();
    let mut keys = Vec::new();
    for shard in 0..4usize {
        let script = script_for_prefix_shard(shard, 4);
        keys.push(script_hash(&script));
        let mut txid = [0u8; 32];
        txid[0] = shard as u8;
        s4.put_tx_full_batch_indexed(&[class_a_coinbase(txid, script)], true)
            .unwrap();
    }
    let sh_dir = dir4.join("sh4");
    std::fs::create_dir_all(&sh_dir).unwrap();
    let table = four_shard_dir_table(&sh_dir);
    let udir = sh_dir.join(UNSORTED_SHARD_DIR);
    collect_unsorted_covering_txs(&s4.txs, &table, &udir, 4, 1, false, None).unwrap();
    materialize_sh_from_unsorted_from_txs(&table, &s4.txs, &udir, 1, 1, None).unwrap();
    assert!(table.unsealed_main_shards().is_empty());
    let again = materialize_sh_from_unsorted(&table, &udir, 2, None).unwrap();
    assert_eq!(again.creates, 4);
    for k in &keys {
        assert_eq!(table.entries(k).unwrap().len(), 1);
    }
}

#[test]
fn pass1_mphf_reopen_lying_hwm_and_ingest_append() {
    let script = vec![0x51];
    let sh = script_hash(&script);
    let sorted_fks = |s: &rbitcoin_store::Store| {
        let mut fks: Vec<u64> = s
            .scripthash
            .entries(&sh)
            .unwrap()
            .into_iter()
            .map(|e| e.0 .0)
            .collect();
        fks.sort_unstable();
        fks
    };
    let seed_pass1 = |dir: &std::path::Path| {
        let s = rbitcoin_store::Store::create_tiny(dir).unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], script.clone())], true)
            .unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([2u8; 32], script.clone())], true)
            .unwrap();
        let n_shards = s.scripthash.head_shard_count();
        let udir = rbitcoin_store::unsorted_shard_dir(s.path());
        rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
        (s, udir)
    };

    // 1. Pass-1 MPHF stays unsealed across reopen; pass 2 completes and second run is no-op.
    let dir1 = tmp();
    let (s1, udir1) = seed_pass1(dir1.path());
    assert!(udir1.join("DONE.keys").is_file() && !udir1.join("DONE.post").is_file());
    drop(s1);
    let s1 = rbitcoin_store::Store::open_tiny(&dir1).unwrap();
    assert!(!s1.scripthash.has_durable_index());
    assert!(!s1.scripthash.unsealed_main_shards().is_empty());
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s1, 1, 1, None).unwrap();
    assert_eq!(sorted_fks(&s1), vec![1, 2]);
    assert!(s1.scripthash.has_durable_index());
    let base = sorted_main_shard_path(s1.path(), 0, s1.scripthash.head_shard_count());
    assert!(shard_pack_mark_path(&base).is_file());
    assert_eq!(
        rbitcoin_store::materialize_sh_unsorted_from_class_a(&s1, 1, 1, None)
            .unwrap()
            .keys,
        0
    );

    // 2. Lying include_hwm still resumes pass 2 on reopen.
    let dir2 = tmp();
    let (s2, _) = seed_pass1(dir2.path());
    store_include_hwm(s2.path(), 99).unwrap();
    drop(s2);
    let s2 = rbitcoin_store::Store::open_tiny(&dir2).unwrap();
    assert!(!s2.scripthash.has_durable_index() && s2.scripthash.include_hwm() == 99);
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s2, 1, 1, None).unwrap();
    assert_eq!(sorted_fks(&s2), vec![1, 2]);

    // 3. Ingest append after pass 1 does not hide packed history.
    let dir3 = tmp();
    let (s3, _) = seed_pass1(dir3.path());
    s3.scripthash
        .put_create_batch_append(&[ScriptHashRecord::from_fk(sh, Fk(2))])
        .unwrap();
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s3, 1, 1, None).unwrap();
    assert_eq!(sorted_fks(&s3), vec![1, 2]);
}

#[test]
fn legacy_unmarked_head_soft_migrates_without_rescan() {
    let (dir, s) = sh_store();
    let script = vec![0x51];
    s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], script.clone())], true)
        .unwrap();
    s.put_tx_full_batch_indexed(&[class_a_coinbase([2u8; 32], script.clone())], true)
        .unwrap();
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 1, 1, None).unwrap();
    assert!(s.scripthash.has_durable_index());
    let n_shards = s.scripthash.head_shard_count();
    let base = sorted_main_shard_path(s.path(), 0, n_shards);
    std::fs::remove_file(shard_pack_mark_path(&base)).unwrap();
    let _ = std::fs::remove_file(dir.join(rbitcoin_store::INCLUDE_HWM_NAME));
    drop(s);
    let s = rbitcoin_store::Store::open_tiny(&dir).unwrap();
    assert!(
        shard_pack_mark_path(&base).is_file(),
        "complete unmarked head must gain .packed"
    );
    assert!(s.scripthash.has_durable_index());
    assert!(s.scripthash.include_hwm() > 0);
    let again = rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 1, 1, None).unwrap();
    assert_eq!(again.keys, 0);
    let mut fks: Vec<u64> = s
        .scripthash
        .entries(&script_hash(&script))
        .unwrap()
        .into_iter()
        .map(|e| e.0 .0)
        .collect();
    fks.sort_unstable();
    assert_eq!(fks, vec![1, 2]);
}

#[test]
fn partial_post_spills_without_done_post_are_recollected() {
    let (_dir, s) = sh_store();
    let multi = vec![0x51];
    let single = vec![0x52];
    s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], multi.clone())], true)
        .unwrap();
    s.put_tx_full_batch_indexed(&[class_a_coinbase([2u8; 32], multi.clone())], true)
        .unwrap();
    s.put_tx_full_batch_indexed(&[class_a_coinbase([3u8; 32], single.clone())], true)
        .unwrap();
    let n_shards = s.scripthash.head_shard_count();
    let udir = rbitcoin_store::unsorted_shard_dir(s.path());
    rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
    let spill = udir.join("post").join("00");
    std::fs::create_dir_all(&spill).unwrap();
    std::fs::write(spill.join("000000"), b"not-a-finished-post").unwrap();
    assert!(!udir.join("DONE.post").is_file());
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 1, 1, None).unwrap();
    let mut multi_fks: Vec<u64> = s
        .scripthash
        .entries(&script_hash(&multi))
        .unwrap()
        .into_iter()
        .map(|e| e.0 .0)
        .collect();
    multi_fks.sort_unstable();
    assert_eq!(multi_fks, vec![1, 2]);
    assert_eq!(
        s.scripthash
            .entries(&script_hash(&single))
            .unwrap()
            .into_iter()
            .map(|e| e.0 .0)
            .collect::<Vec<_>>(),
        vec![3]
    );
}

#[test]
fn packed_subset_reopen_packs_the_rest_once() {
    let (dir, s) = sh_store();
    let n_shards = 4usize;
    let mut keys = Vec::new();
    for shard in 0..n_shards {
        let script = script_for_prefix_shard(shard, n_shards);
        keys.push(script_hash(&script));
        let mut txid = [0u8; 32];
        txid[0] = shard as u8;
        s.put_tx_full_batch_indexed(&[class_a_coinbase(txid, script)], true)
            .unwrap();
    }
    let (sh_dir, table, udir) = sh4_unsorted(&dir);
    collect_unsorted_covering_txs(&s.txs, &table, &udir, n_shards, 1, false, None).unwrap();
    seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
    rbitcoin_store::scripthash_materialize::collect_posts_covering(
        &s.txs, &table, &udir, 1, false, None,
    )
    .unwrap();
    pack_one_extract_shard(&table, &udir, 0).unwrap();
    pack_one_extract_shard(&table, &udir, 1).unwrap();
    assert!(shard_pack_mark_path(&sorted_main_shard_path(&sh_dir, 0, n_shards)).is_file());
    assert!(!shard_pack_mark_path(&sorted_main_shard_path(&sh_dir, 2, n_shards)).is_file());
    drop(table);
    let table = ScriptHashTable::open_tiny(&sh_dir).unwrap();
    assert!(!table.has_durable_index());
    let unsealed = table.unsealed_main_shards();
    assert!(!unsealed.contains(&0) && !unsealed.contains(&1));
    assert!(unsealed.contains(&2) && unsealed.contains(&3));
    materialize_sh_from_unsorted(&table, &udir, 1, None).unwrap();
    assert!(table.has_durable_index());
    for k in &keys {
        assert_eq!(table.entries(k).unwrap().len(), 1);
    }
}

/// Blocks connect between the two scans of a cold build. The build reports
/// how far it indexed, and the tail starts above that, so every create up to
/// there must be in the index: of a script seen once before, of a new one,
/// and of one that was already reused.
#[test]
fn creates_between_the_two_scans_are_left_to_the_tail() {
    let (dir, s) = sh_store();
    let n_shards = 4usize;
    let script = |shard| script_for_prefix_shard(shard, n_shards);
    let (reused, once, new) = (script(0), script(1), script(2));
    let mut fks = std::collections::BTreeMap::<[u8; 32], Vec<u64>>::new();
    let mut put = |script: &Vec<u8>| {
        let n = s.txs.count() + 1;
        let tx = class_a_coinbase([n as u8; 32], script.clone());
        s.put_tx_full_batch_indexed(&[tx], true).unwrap();
        fks.entry(script_hash(script)).or_default().push(n);
    };
    [&reused, &reused, &once].into_iter().for_each(&mut put);
    let (_sh_dir, table, udir) = sh4_unsorted(&dir);
    collect_unsorted_covering_txs(&s.txs, &table, &udir, n_shards, 1, false, None).unwrap();
    [&once, &new, &reused].into_iter().for_each(&mut put);
    let mat = rbitcoin_store::scripthash_materialize::materialize_sh_from_unsorted_from_txs(
        &table, &s.txs, &udir, 1, 1, None,
    )
    .unwrap();
    assert_eq!(mat.max_fk, 3, "the index covers the first scan");
    for (key, fks) in &fks {
        let got: Vec<u64> = table.entries(key).unwrap().iter().map(|e| e.0 .0).collect();
        let want: Vec<u64> = fks.iter().copied().filter(|fk| *fk <= mat.max_fk).collect();
        assert_eq!(got, want, "creates through {}", mat.max_fk);
    }

    // An older version stopped after a second scan that ran past the first.
    // Its rows can sit in the wrong script's slot, in a packed shard too.
    for packed in [false, true] {
        let (dir, s) = sh_store();
        put_shard_creates(&s, 1, n_shards);
        let (_sh_dir, table, udir) = sh4_unsorted(&dir);
        collect_unsorted_covering_txs(&s.txs, &table, &udir, n_shards, 1, false, None).unwrap();
        seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
        let keys = std::fs::read(udir.join("DONE.keys")).unwrap();
        std::fs::remove_file(udir.join("DONE.keys")).unwrap();
        put_shard_creates(&s, 2, n_shards);
        rbitcoin_store::scripthash_materialize::collect_posts_covering(
            &s.txs, &table, &udir, 1, false, None,
        )
        .unwrap();
        std::fs::write(udir.join("DONE.keys"), keys).unwrap();
        if packed {
            pack_one_extract_shard(&table, &udir, 0).unwrap();
        }
        let keys = collect_unsorted_covering_txs(&s.txs, &table, &udir, n_shards, 1, packed, None)
            .unwrap();
        assert_eq!(keys.last_fk, 8, "packed {packed}: every create is scanned");
        rbitcoin_store::scripthash_materialize::materialize_sh_from_unsorted_from_txs(
            &table, &s.txs, &udir, 1, 1, None,
        )
        .unwrap();
        for shard in 0..n_shards {
            let got = table.entries(&script_hash(&script(shard))).unwrap();
            let got: Vec<u64> = got.iter().map(|e| e.0 .0).collect();
            let first = shard as u64 + 1;
            assert_eq!(
                got,
                vec![first, first + 4],
                "packed {packed}, shard {shard}"
            );
        }
    }
}

/// `(stage, done, total)` of the stages that ended on this thread since
/// `capture_finished(true)`; turns capture off. Other tests in the binary
/// build concurrently under the same stage names.
fn finished_here() -> Vec<(&'static str, u64, u64)> {
    let fin = rbitcoin_log::progress::take_finished()
        .into_iter()
        .map(|p| (p.stage, p.done, p.total))
        .collect();
    rbitcoin_log::progress::capture_finished(false);
    fin
}

/// Unsorted build reports every pass, parallel merge/pack count every shard,
/// and resumed pack/merge seed progress from already-done shards.
#[test]
fn unsorted_progress_passes_parallel_and_resume_frames() {
    let (_dir1, s1) = sh_store();
    for i in 0..8u8 {
        s1.put_tx_full_batch_indexed(&[class_a_coinbase([i + 1; 32], vec![0x51 + i])], true)
            .unwrap();
    }
    rbitcoin_log::progress::capture_finished(true);
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s1, 2, 2, None).unwrap();
    let mine1 = finished_here();
    let stages: Vec<_> = mine1.iter().map(|p| p.0).collect();
    for stage in [
        "scripthash keys collect",
        "scripthash keys merge",
        "scripthash postings collect",
        "scripthash pack",
    ] {
        assert!(stages.contains(&stage), "{stage}: {mine1:?}");
    }
    assert!(mine1.iter().all(|&(_, d, t)| t > 0 && d == t), "{mine1:?}");

    let seed_four = |dir: &std::path::Path| {
        let s = rbitcoin_store::Store::create_tiny(dir).unwrap();
        for shard in 0..4usize {
            let script = script_for_prefix_shard(shard, 4);
            let mut txid = [0u8; 32];
            txid[0] = shard as u8;
            s.put_tx_full_batch_indexed(&[class_a_coinbase(txid, script)], true)
                .unwrap();
        }
        let (_sh_dir, table, udir) = sh4_unsorted(dir);
        (s, table, udir)
    };

    // Parallel merge + pack count every shard.
    let dir2 = tmp();
    let (s2, table2, udir2) = seed_four(dir2.path());
    rbitcoin_log::progress::capture_finished(true);
    collect_unsorted_covering_txs(&s2.txs, &table2, &udir2, 4, 2, false, None).unwrap();
    materialize_sh_from_unsorted_from_txs(&table2, &s2.txs, &udir2, 2, 2, None).unwrap();
    assert!(table2.unsealed_main_shards().is_empty());
    let mine2 = finished_here();
    for stage in ["scripthash keys merge", "scripthash pack"] {
        assert!(mine2.iter().any(|p| p.0 == stage), "{stage}: {mine2:?}");
    }
    assert!(mine2.iter().all(|&(_, d, t)| t > 0 && d == t), "{mine2:?}");

    // Resumed pack starts at already-published shards.
    let dir3 = tmp();
    let (s3, table3, udir3) = seed_four(dir3.path());
    collect_unsorted_covering_txs(&s3.txs, &table3, &udir3, 4, 1, false, None).unwrap();
    seal_mphf_from_keys(&table3, &udir3, 4, None).unwrap();
    pack_one_extract_shard(&table3, &udir3, 0).unwrap();
    assert_eq!(table3.unsealed_main_shards().len(), 3);
    let cancel = AtomicBool::new(true);
    rbitcoin_log::progress::capture_finished(true);
    let err = materialize_sh_from_unsorted(&table3, &udir3, 1, Some(&cancel)).unwrap_err();
    let mine3 = finished_here();
    assert!(matches!(err, StoreError::Cancelled(_)), "{err}");
    assert_eq!(mine3, [("scripthash pack", 1, 4)]);

    // Keys merge resume counts shards with no key file from the start.
    let dir4 = tmp();
    let sh4 = dir4.join("sh4");
    std::fs::create_dir_all(&sh4).unwrap();
    let table4 = four_shard_dir_table(&sh4);
    let udir4 = sh4.join(UNSORTED_SHARD_DIR);
    std::fs::create_dir_all(udir4.join("keys")).unwrap();
    for shard in [1usize, 2, 3] {
        write_keys_spill_entries(&udir4, shard, 0, &[]).unwrap();
    }
    rbitcoin_log::progress::capture_finished(true);
    seal_mphf_from_keys(&table4, &udir4, 4, None).unwrap();
    assert_eq!(finished_here(), [("scripthash keys merge", 4, 4)]);
}

#[test]
fn pack_shard_unlinks_only_that_post_file() {
    {
        let (dir, s) = sh_store();
        let n_shards = 4usize;
        for shard in 0..n_shards {
            let script = script_for_prefix_shard(shard, n_shards);
            let mut txid = [0u8; 32];
            txid[0] = shard as u8;
            s.put_tx_full_batch_indexed(&[class_a_coinbase(txid, script)], true)
                .unwrap();
        }
        let (_sh_dir, table, udir) = sh4_unsorted(&dir);
        collect_unsorted_covering_txs(&s.txs, &table, &udir, n_shards, 1, false, None).unwrap();
        seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
        materialize_sh_from_unsorted_from_txs(&table, &s.txs, &udir, 1, 1, None).unwrap();
        assert!(
            table.unsealed_main_shards().is_empty(),
            "second pack via from_txs finishes remaining shards"
        );
        for shard in 0..n_shards {
            assert!(
                !unsorted_post_path(&udir, shard).exists(),
                "post/{shard:02x} unlinked after seal"
            );
        }
    }
}

#[test]
fn pack_one_shard_unlinks_only_its_postings() {
    {
        let (dir, s) = sh_store();
        let n_shards = 4usize;
        let mut keys = Vec::new();
        for shard in 0..n_shards {
            let script = script_for_prefix_shard(shard, n_shards);
            keys.push(script_hash(&script));
            let mut txid = [0u8; 32];
            txid[0] = shard as u8;
            s.put_tx_full_batch_indexed(&[class_a_coinbase(txid, script)], true)
                .unwrap();
        }
        let (_sh_dir, table, udir) = sh4_unsorted(&dir);
        collect_unsorted_covering_txs(&s.txs, &table, &udir, n_shards, 1, false, None).unwrap();
        seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
        rbitcoin_store::scripthash_materialize::collect_posts_covering(
            &s.txs, &table, &udir, 1, false, None,
        )
        .unwrap();
        pack_one_extract_shard(&table, &udir, 0).unwrap();
        assert!(!unsorted_post_path(&udir, 0).exists(), "post/00 unlinked");
        let unsealed = table.unsealed_main_shards();
        assert!(!unsealed.contains(&0), "shard 0 packed");
        for shard in 1..n_shards {
            assert!(
                unsealed.contains(&shard),
                "shard {shard} remains unsealed until pack, unsealed={unsealed:?}"
            );
        }
        assert_eq!(table.entries(&keys[0]).unwrap().len(), 1);
        materialize_sh_from_unsorted(&table, &udir, 1, None).unwrap();
        assert!(table.unsealed_main_shards().is_empty());
        for k in &keys {
            assert_eq!(table.entries(k).unwrap().len(), 1);
        }
    }
}

/// A two-page cycle stops at the walk cap. The walk uses 4, not the production
fn write_two_page_cycle(path: &std::path::Path) -> TableFile {
    let body = TableFile::create(path, TableKind::ScriptHash).unwrap();
    let (page_a, page_b) = (4096u64, 8192u64);
    let mut a = [0u8; SH_PAGE_SIZE];
    let mut b = [0u8; SH_PAGE_SIZE];
    rbitcoin_store::scripthash_pages::sh_page_init_empty(&mut a);
    rbitcoin_store::scripthash_pages::sh_page_init_empty(&mut b);
    sh_page_set_next(&mut a, page_b).unwrap();
    sh_page_set_next(&mut b, page_a).unwrap();
    body.write_at(page_a, &a).unwrap();
    body.write_at(page_b, &b).unwrap();
    body
}

fn assert_cycle_within_2s<F>(label: &str, f: F)
where
    F: FnOnce() -> Result<(), StoreError> + Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(f());
    });
    match rx.recv_timeout(std::time::Duration::from_secs(2)) {
        Ok(Err(StoreError::Corrupt(msg))) => assert!(msg.contains("cycle"), "{label}: {msg}"),
        other => panic!("{label}: expected cycle Corrupt, got {other:?}"),
    }
}

/// Reading, walking, or freeing a two-page cycle all terminate with `Corrupt("cycle")`,
/// and freeing never treats an overwritten freelist head as `next`.
#[test]
fn scripthash_page_cycles_and_free_revisit_are_corrupt() {
    assert_eq!(rbitcoin_store::scripthash::SH_PAGE_CHAIN_MAX, 1_000_000);
    let dir = tmp();

    let body = write_two_page_cycle(&dir.join("cycle.body"));
    assert_cycle_within_2s("collect_linked_pages", move || {
        let mut out = Vec::new();
        let mut prev_last = None;
        collect_linked_pages(&body, 4096, &mut out, &mut prev_last, 4).map(|_| ())
    });

    let body = write_two_page_cycle(&dir.join("free-cycle.body"));
    assert_cycle_within_2s("follow_page_chain", move || {
        follow_page_chain(&body, 4096, 4, |_body, _off| Ok(()))
    });

    // Freeing a cycle must not treat the overwritten page header as `next`.
    let table = ScriptHashTable::create_tiny(&dir).unwrap();
    let body = write_two_page_cycle(&dir.join("free-revisit.body"));
    let (page_a, page_b, page_l) = (4096u64, 8192u64, 12288u64);
    let mut last = [0u8; SH_PAGE_SIZE];
    rbitcoin_store::scripthash_pages::sh_page_init_empty(&mut last);
    rbitcoin_store::scripthash_pages::sh_page_set_extent(&mut last, page_a, 1).unwrap();
    rbitcoin_store::scripthash_pages::sh_page_set_last(&mut last, page_a).unwrap();
    body.write_at(page_l, &last).unwrap();
    let mut free_head = [0u64; SH_MAX_CLASS as usize + 1];
    free_head[SH_PAGE_SLAB_CLASS as usize] = 32 * 1024 * 1024;
    let mut alloc = AllocState {
        live_count: 0,
        bump: page_l + SH_PAGE_SIZE as u64,
        free_head,
    };
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = table.free_if_paged(&mut body.batch(), &mut alloc, &ShHeadValue::extent(page_l));
        let _ = tx.send((res, alloc.free_head[SH_PAGE_SLAB_CLASS as usize]));
    });
    let (res, head) = rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("page free revisit did not return");
    assert!(matches!(res, Err(StoreError::Corrupt(m)) if m.contains("cycle")));
    assert_eq!(head, page_b, "each page is freed once");
}

fn put_shard_creates(s: &rbitcoin_store::Store, salt: u8, n_shards: usize) {
    for shard in 0..n_shards {
        let mut txid = [salt; 32];
        txid[0] = shard as u8;
        s.put_tx_full_batch_indexed(
            &[class_a_coinbase(
                txid,
                script_for_prefix_shard(shard, n_shards),
            )],
            true,
        )
        .unwrap();
    }
}

/// No block range names these creates: only `DONE.keys` and then
/// `DONE.post` do. Each reopen keeps every create the last mark names, so
/// no later transaction takes a number the scripthash files hold.
#[test]
fn reopen_keeps_the_creates_a_collect_names() {
    let (dir, s) = sh_store();
    let n_shards = 4usize;
    put_shard_creates(&s, 1, n_shards);
    let (_sh_dir, table, udir) = sh4_unsorted(&dir);
    let keys =
        collect_unsorted_covering_txs(&s.txs, &table, &udir, n_shards, 1, false, None).unwrap();
    assert_eq!(keys.last_fk, 4);
    drop(s);
    let s = rbitcoin_store::Store::open_tiny(&dir).unwrap();
    assert_eq!(s.txs.count(), 4, "open cut creates DONE.keys names");
    put_shard_creates(&s, 2, n_shards);
    collect_unsorted_covering_txs(&s.txs, &table, &udir, n_shards, 1, false, None).unwrap();
    seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
    let posts = rbitcoin_store::scripthash_materialize::collect_posts_covering(
        &s.txs, &table, &udir, 1, false, None,
    )
    .unwrap();
    assert_eq!(posts.last_fk, 8);
    std::fs::remove_file(udir.join("DONE.keys")).unwrap();
    drop(s);
    let s = rbitcoin_store::Store::open_tiny(&dir).unwrap();
    assert_eq!(s.txs.count(), 8, "open cut creates DONE.post names");
}

/// An append publishes its bodies and locator before it writes `txid.body`,
/// `txstat`, and `input`. Collects that run in that window name only
/// finished creates: a later open keeps creates 1..=4 and cuts the unnamed
/// create 5.
#[cfg(debug_assertions)]
#[test]
fn collect_does_not_name_an_unfinished_append() {
    let dir = tmp();
    let s = std::sync::Arc::new(rbitcoin_store::Store::create_tiny(&dir).unwrap());
    let n_shards = 4usize;
    put_shard_creates(&s, 1, n_shards);
    let sh_dir = dir.join("sh4");
    std::fs::create_dir_all(&sh_dir).unwrap();
    let marks = std::sync::Arc::new(std::sync::Mutex::new((0u64, 0u64)));
    let (inside, seen) = (std::sync::Arc::clone(&s), std::sync::Arc::clone(&marks));
    rbitcoin_store::tx_table::set_after_bodies_for_test(Some(Box::new(move || {
        assert_eq!(
            inside.txs.count(),
            5,
            "the bodies published before txid.body"
        );
        let table = four_shard_dir_table(&sh_dir);
        let udir = sh_dir.join(UNSORTED_SHARD_DIR);
        let keys =
            collect_unsorted_covering_txs(&inside.txs, &table, &udir, n_shards, 1, false, None)
                .unwrap();
        seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
        let posts = rbitcoin_store::scripthash_materialize::collect_posts_covering(
            &inside.txs,
            &table,
            &udir,
            1,
            false,
            None,
        )
        .unwrap();
        *seen.lock().unwrap() = (keys.last_fk, posts.last_fk);
    })));
    s.put_tx_full_batch_indexed(
        &[class_a_coinbase(
            [5; 32],
            script_for_prefix_shard(0, n_shards),
        )],
        true,
    )
    .unwrap();
    rbitcoin_store::tx_table::set_after_bodies_for_test(None);
    assert_eq!(
        *marks.lock().unwrap(),
        (4, 4),
        "DONE.keys or DONE.post named an unfinished create"
    );
    drop(s);
    let s = rbitcoin_store::Store::open_tiny(&dir).unwrap();
    assert_eq!(s.txs.count(), 4);
}

/// A scripthash collect syncs the Class A creates it scans before it names
/// them in `DONE.keys` or `DONE.post`. Creates that never reached the device
/// can be cut at the next open, and their numbers taken by other txs.
#[test]
fn collect_syncs_the_scanned_creates_first() {
    let (dir, s) = sh_store();
    let n_shards = 4usize;
    for shard in 0..n_shards {
        let mut txid = [0u8; 32];
        txid[0] = shard as u8;
        s.put_tx_full_batch_indexed(
            &[class_a_coinbase(
                txid,
                script_for_prefix_shard(shard, n_shards),
            )],
            true,
        )
        .unwrap();
    }
    let (_sh_dir, table, udir) = sh4_unsorted(&dir);
    rbitcoin_store::io_handle::arm_fail_sync(s.txs.txids.file.io_handle(), 1);
    assert!(
        collect_unsorted_covering_txs(&s.txs, &table, &udir, n_shards, 1, false, None).is_err(),
        "keys collect named creates whose archive did not sync"
    );
    assert!(!udir
        .join(rbitcoin_store::scripthash_materialize::KEYS_DONE_NAME)
        .exists());
    // The failed sync latched; a restart clears it.
    drop(s);
    let s = rbitcoin_store::Store::open_tiny(&dir).unwrap();
    collect_unsorted_covering_txs(&s.txs, &table, &udir, n_shards, 1, false, None).unwrap();
    seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
    rbitcoin_store::io_handle::arm_fail_sync(s.txs.txids.file.io_handle(), 1);
    assert!(
        rbitcoin_store::scripthash_materialize::collect_posts_covering(
            &s.txs, &table, &udir, 1, false, None,
        )
        .is_err(),
        "posts collect named creates whose archive did not sync"
    );
}

/// A published append drops the dirty mark and replays idempotently; an unlink
/// keeps the mark across subsequent appends and seals until a full flush; and a
/// mark found at open persists across flushes until `clear_dirty_after_wipe`.
#[test]
fn dirty_mark_append_and_unlink_lifecycle() {
    let dir = tmp();
    let sh = script_hash(&[0x5e]);
    let marker = dir.join(SH_DIRTY_NAME);
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        assert!(!marker.exists(), "a new index is clean");
        let (n, _) = t
            .put_create_batch_append(&[rec(sh, 1, 0), rec(sh, 2, 0)])
            .unwrap();
        assert_eq!(n, 2);
        assert!(!marker.exists(), "a finished append drops the mark");
    }
    {
        let t = ScriptHashTable::open_tiny(&dir).unwrap();
        assert_eq!(create_fks(&t, &sh), vec![1, 2]);
        let (n, _) = t
            .put_create_batch_append(&[rec(sh, 1, 0), rec(sh, 2, 0)])
            .unwrap();
        assert_eq!(n, 0, "replay of a published append wrote again");
        assert!(!marker.exists());

        t.unlink_creates_batch(&[(sh, vec![Fk(2)])]).unwrap();
        assert!(marker.exists(), "an unlink marks the index dirty");
        t.put_create_batch_append(&[rec(script_hash(&[0x58]), 1, 0)])
            .unwrap();
        assert!(marker.exists(), "append must not clear an unlink mark");
        t.seal_ingest().unwrap();
        assert!(marker.exists(), "seal must not clear an unlink mark");
        t.flush().unwrap();
        assert!(!marker.exists(), "a full flush clears the mark");
        t.flush_async().unwrap();
        assert!(!marker.exists());
    }
    std::fs::write(&marker, [1u8]).unwrap();
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert!(marker.exists() && sh_dirty_marked(&dir));
    t.flush().unwrap();
    t.flush_for_close().unwrap();
    assert!(marker.exists(), "a mark found at open is held until a wipe");
    t.clear_dirty_after_wipe().unwrap();
    assert!(!marker.exists());
}

/// Dirty-mark fault contracts: failed first-ingest sync holds the mark across
/// flush; a failed seed read leaves no mark; a failed stage that rolled its
/// allocator back leaves no mark; a later key whose read fails after an earlier
/// key in the same batch moved the allocator holds the mark.
#[cfg(debug_assertions)]
#[test]
fn dirty_mark_ingest_sync_seed_and_stage_failure_contracts() {
    use rbitcoin_store::scripthash_head::SLOTS_PER_CHUNK;
    use rbitcoin_store::scripthash_layout::SH_HEAD_SLOT_SIZE;

    // 1. Failed first ingest sync keeps the dirty mark across flush.
    let (dir1, t1) = sh_tiny();
    let head = rbitcoin_store::scripthash_head::ScriptHashHead::create_with_slots(
        ingest_path(&dir1),
        ingest_oa_slots(HeadScale::Tiny),
    )
    .unwrap();
    let handle = head.file.io_handle();
    *t1.ingest.lock().unwrap() = Some(head);
    rbitcoin_store::io_handle::arm_fail_sync(handle, 1);
    let err = t1
        .put_create_batch_append(&[rec(script_hash(&[0x62]), 1, 0)])
        .expect_err("the new ingest head was not synced");
    rbitcoin_store::io_handle::disarm_handle(handle);
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    assert!(dir1.join(SH_DIRTY_NAME).exists());
    t1.flush().unwrap();
    assert!(dir1.join(SH_DIRTY_NAME).exists());

    // 2. Failed seed read writes nothing and leaves no mark.
    let dir2 = tmp();
    let sh2 = script_hash(&[0x5f]);
    let marker2 = dir2.join(SH_DIRTY_NAME);
    let t2 = ScriptHashTable::create_tiny(&dir2).unwrap();
    t2.put_create_batch_append(&[rec(sh2, 1, 0)]).unwrap();
    t2.flush().unwrap();
    assert!(!marker2.exists());
    let chunk = SLOTS_PER_CHUNK as usize * SH_HEAD_SLOT_SIZE;
    rbitcoin_store::io_handle::arm_fail_pread_len(chunk, 1);
    let err2 = t2
        .put_create_batch_append(&[rec(sh2, 2, 0)])
        .expect_err("the seed read was not failed");
    rbitcoin_store::io_handle::disarm_thread();
    assert!(matches!(err2, StoreError::Io { .. }), "{err2}");
    assert!(!marker2.exists());
    assert_eq!(create_fks(&t2, &sh2), vec![1]);

    // 3. The stage read fails after this key's allocator move, and the move
    // is rolled back. Nothing was published, so the mark stays clear.
    let dir3 = tmp();
    let sh3 = script_hash(&[0x63]);
    let marker3 = dir3.join(SH_DIRTY_NAME);
    let t3 = ScriptHashTable::create_tiny(&dir3).unwrap();
    t3.put_create_batch_append(&[rec(sh3, 1, 0), rec(sh3, 2, 0)])
        .unwrap();
    t3.flush().unwrap();
    assert!(!marker3.exists());
    let count3 = t3.entry_count();
    let h3 = t3.ovf_file().io_handle();
    rbitcoin_store::io_handle::arm_fail_pread_after(h3, 1, 1);
    let err3 = t3.put_create_batch_append(&[rec(sh3, 3, 0)]);
    rbitcoin_store::io_handle::disarm_thread();
    assert!(matches!(err3, Err(StoreError::Io { .. })), "{err3:?}");
    assert!(!marker3.exists());
    assert_eq!(t3.entry_count(), count3);
    assert_eq!(create_fks(&t3, &sh3), vec![1, 2]);

    // 4. An earlier key in the batch moved the allocator. The next key's
    // read fails. That move is still in memory, so the mark stays.
    let dir4 = tmp();
    let existing = script_hash(&[0x65]);
    let marker4 = dir4.join(SH_DIRTY_NAME);
    let t4 = ScriptHashTable::create_tiny(&dir4).unwrap();
    t4.put_create_batch_append(&[rec(existing, 1, 0), rec(existing, 2, 0)])
        .unwrap();
    t4.flush().unwrap();
    assert!(!marker4.exists());
    let mut n = 0u32;
    let fresh = loop {
        let key = script_hash(&n.to_le_bytes());
        if key < existing {
            break key;
        }
        n += 1;
    };
    let slab = rbitcoin_store::scripthash_layout::slab_bytes(0) as usize;
    rbitcoin_store::io_handle::arm_fail_pread_len(slab, 1);
    let err4 = t4.put_create_batch_append(&[rec(fresh, 1, 0), rec(existing, 3, 0)]);
    rbitcoin_store::io_handle::disarm_thread();
    assert!(matches!(err4, Err(StoreError::Io { .. })), "{err4:?}");
    assert!(marker4.exists());
    t4.put_create_batch_append(&[rec(script_hash(&[0x66]), 1, 0)])
        .unwrap();
    t4.flush().unwrap();
    assert!(marker4.exists());
    assert_eq!(create_fks(&t4, &existing), vec![1, 2]);
    assert!(create_fks(&t4, &fresh).is_empty());
}

/// Both a published append and `clear_dirty_after_wipe` sync the index
/// directories (`scripthash.body`, `scripthash.ovf`, and `scripthash.head`
/// when present) before dropping `scripthash.dirty`.
#[cfg(all(debug_assertions, unix))]
#[test]
fn published_append_and_wipe_clear_sync_index_directories() {
    let assert_index_dirs_synced = |dir: &std::path::Path, synced: &[std::path::PathBuf]| {
        for sub in ["scripthash.body", "scripthash.ovf"] {
            let d = dir.join(sub);
            assert!(d.is_dir(), "{sub}");
            assert!(synced.contains(&d), "{sub} not synced: {synced:?}");
        }
        let head = dir.join("scripthash.head");
        if head.is_dir() {
            assert!(
                synced.contains(&head),
                "scripthash.head not synced: {synced:?}"
            );
        }
        assert!(!dir.join(SH_DIRTY_NAME).exists());
    };

    let (dir, t) = sh_tiny();
    rbitcoin_store::file::arm_fsync_dir_trace();
    t.put_create_batch_append(&[rec(script_hash(&[0x60]), 1, 0)])
        .unwrap();
    assert_index_dirs_synced(dir.path(), &rbitcoin_store::file::take_fsynced_dirs());

    rbitcoin_store::file::arm_fsync_dir_trace();
    t.clear_dirty_after_wipe().unwrap();
    assert_index_dirs_synced(dir.path(), &rbitcoin_store::file::take_fsynced_dirs());
}

/// A published batch drops the mark. A later key in the same append that
/// fails its read before the allocator moves must not hold that mark.
#[cfg(debug_assertions)]
#[test]
fn a_read_after_a_published_batch_does_not_hold_the_mark() {
    let (dir, t) = sh_tiny();
    let marker = dir.join(SH_DIRTY_NAME);
    let victim = script_hash(&[0xee]);
    t.put_create_batch_append(&[rec(victim, 1, 0), rec(victim, 2, 0)])
        .unwrap();
    t.flush().unwrap();
    assert!(!marker.exists());
    let room = rbitcoin_store::scripthash_head::ScriptHashHead::seal_room(
        ingest_oa_slots(HeadScale::Tiny),
        1,
    ) as usize;
    let mut fillers = Vec::new();
    let mut n = 0u32;
    while fillers.len() < room {
        let key = script_hash(&n.to_le_bytes());
        if key < victim {
            fillers.push(key);
        }
        n += 1;
    }
    let mut recs: Vec<_> = fillers.iter().map(|key| rec(*key, 1, 0)).collect();
    recs.push(rec(victim, 3, 0));
    // Thread-local: does not collide with another test's per-fd arm while the
    // first batch of this append is still committing.
    let slab = rbitcoin_store::scripthash_layout::slab_bytes(0) as usize;
    rbitcoin_store::io_handle::arm_fail_pread_len(slab, 1);
    let err = t.put_create_batch_append(&recs);
    rbitcoin_store::io_handle::disarm_thread();
    assert!(matches!(err, Err(StoreError::Io { .. })), "{err:?}");
    assert!(
        !marker.exists(),
        "a read after a published batch held a clean index"
    );
    assert_eq!(create_fks(&t, &fillers[0]), vec![1]);
    assert_eq!(create_fks(&t, &victim), vec![1, 2]);
}

/// Marker dir-sync failures: failed marker-rename sync holds the mark across
/// append/flush; failed marker create restores the pre-move allocator; failed
/// marker unlink after publish keeps the published allocator.
#[cfg(debug_assertions)]
#[test]
fn dirty_mark_marker_sync_create_and_unlink_failures() {
    // 1. Marker rename landed but its dir sync failed: mark stays across append + flush.
    let (dir1, t1) = sh_tiny();
    let marker1 = dir1.join(SH_DIRTY_NAME);
    t1.put_create_batch_append(&[rec(script_hash(&[0x71]), 1, 0)])
        .unwrap();
    t1.flush().unwrap();
    assert!(!marker1.exists());
    rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(1);
    let err1 = t1.put_create_batch_append(&[rec(script_hash(&[0x72]), 1, 0)]);
    rbitcoin_store::io_handle::disarm_thread();
    assert!(matches!(err1, Err(StoreError::Io { .. })), "{err1:?}");
    assert!(marker1.exists());
    t1.put_create_batch_append(&[rec(script_hash(&[0x73]), 1, 0)])
        .unwrap();
    assert!(marker1.exists());
    t1.flush().unwrap();
    assert!(marker1.exists());

    // 2. Both tries to create the marker fail: flush persists the pre-move allocator.
    let (_dir2, t2) = sh_tiny();
    t2.put_create_batch_append(&[rec(script_hash(&[0x81]), 1, 0)])
        .unwrap();
    t2.flush().unwrap();
    let before2 = read_alloc_header(t2.ovf_file()).unwrap().0;
    rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(2);
    let err2 = t2.put_create_batch_append(&[
        rec(script_hash(&[0x82]), 1, 0),
        rec(script_hash(&[0x82]), 2, 0),
    ]);
    rbitcoin_store::io_handle::disarm_thread();
    assert!(matches!(err2, Err(StoreError::Io { .. })), "{err2:?}");
    t2.flush().unwrap();
    let after2 = read_alloc_header(t2.ovf_file()).unwrap().0;
    assert_eq!(
        (after2.live_count, after2.bump),
        (before2.live_count, before2.bump)
    );

    // 3. Commit published, then marker unlink dir sync and recreate fail: keep published allocator.
    let (_dir3, t3) = sh_tiny();
    let key3 = script_hash(&[0x91]);
    t3.put_create_batch_append(&[rec(script_hash(&[0x90]), 1, 0)])
        .unwrap();
    t3.flush().unwrap();
    let before3 = read_alloc_header(t3.ovf_file()).unwrap().0;
    rbitcoin_store::io_handle::arm_fail_dir_sync_after(6, 2);
    let err3 = t3.put_create_batch_append(&[rec(key3, 1, 0), rec(key3, 2, 0)]);
    rbitcoin_store::io_handle::disarm_thread();
    assert!(matches!(err3, Err(StoreError::Io { .. })), "{err3:?}");
    assert_eq!(create_fks(&t3, &key3), vec![1, 2]);
    let published3 = read_alloc_header(t3.ovf_file()).unwrap().0;
    assert_eq!(published3.live_count, before3.live_count + 2);
    t3.flush().unwrap();
    let after3 = read_alloc_header(t3.ovf_file()).unwrap().0;
    assert_eq!(
        (after3.live_count, after3.bump),
        (published3.live_count, published3.bump)
    );
}

/// A flush that runs after the allocator moves and before the commit must
/// wait. Storing those words with no mark makes the next open read a bump
/// past the file and fail, and it does not rebuild. The index is unmarked
/// at the pause, so `flush_for_close` takes `flush_async`.
#[cfg(debug_assertions)]
#[test]
fn a_flush_during_stage_waits_for_the_commit() {
    let dir = tmp();
    let t = std::sync::Arc::new(ScriptHashTable::create_tiny(&dir).unwrap());
    let key = script_hash(&[0x92]);
    t.put_create_batch_append(&[rec(script_hash(&[0x93]), 1, 0)])
        .unwrap();
    t.flush().unwrap();
    let before = rbitcoin_store::scripthash::read_alloc_header(t.ovf_file())
        .unwrap()
        .0;
    let append = {
        let t = std::sync::Arc::clone(&t);
        std::thread::spawn(move || {
            rbitcoin_store::scripthash::arm_pause_before_staged_commit();
            t.put_create_batch_append(&[rec(key, 2, 0)])
        })
    };
    assert!(
        rbitcoin_store::scripthash::wait_staged_commit(std::time::Duration::from_secs(5)),
        "the append did not reach the stage pause"
    );
    let flush = {
        let t = std::sync::Arc::clone(&t);
        std::thread::spawn(move || t.flush())
    };
    let close = {
        let t = std::sync::Arc::clone(&t);
        std::thread::spawn(move || t.flush_for_close())
    };
    let early_flush = flush_finished(&flush, std::time::Duration::from_millis(400));
    let early_close = flush_finished(&close, std::time::Duration::from_millis(400));
    rbitcoin_store::scripthash::release_staged_commit();
    let appended = append.join().unwrap();
    let flushed = flush.join().unwrap();
    let closed = close.join().unwrap();
    assert!(
        early_flush.is_none(),
        "flush stored a staged allocator before the commit: {early_flush:?}"
    );
    assert!(
        early_close.is_none(),
        "flush_for_close stored a staged allocator before the commit: {early_close:?}"
    );
    appended.unwrap();
    flushed.unwrap();
    closed.unwrap();
    let after = rbitcoin_store::scripthash::read_alloc_header(t.ovf_file())
        .unwrap()
        .0;
    assert_eq!(after.live_count, before.live_count + 1);
    assert_eq!(create_fks(&t, &key), vec![2]);
}

/// A batch reads its heads once and commits in parts. A shard published
/// between two parts clears the overflow row the batch read, so the next part
/// must append to the packed chain and not put that row back.
#[cfg(debug_assertions)]
#[test]
fn a_batch_split_by_a_shard_publish_appends_to_the_packed_chain() {
    let (_dir, t) = sh_tiny();
    let key = [0xff; 32];
    put_create(&t, rec(key, 3, 0));
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, key, &[Fk(1), Fk(2), Fk(3)]);
    let pack = session.finish_pack().unwrap();
    // More new keys than ingest holds, and `key` sorts after them.
    let mut batch: Vec<_> = (0..400u16)
        .map(|i| {
            let mut k = [0u8; 32];
            k[1..3].copy_from_slice(&i.to_be_bytes());
            rec(k, 10, 0)
        })
        .collect();
    batch.push(rec(key, 70, 0));
    rbitcoin_store::scripthash::arm_after_staged_part(move |t| {
        t.publish_packed_shard(0, pack).unwrap();
    });
    t.put_create_batch_append(&batch).unwrap();
    assert_eq!(create_fks(&t, &key), [1, 2, 3, 70]);
}

#[cfg(debug_assertions)]
fn flush_finished(
    handle: &std::thread::JoinHandle<Result<(), StoreError>>,
    timeout: std::time::Duration,
) -> Option<()> {
    let start = std::time::Instant::now();
    while start.elapsed() < timeout {
        if handle.is_finished() {
            return Some(());
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    handle.is_finished().then_some(())
}

/// A same-class update of one sealed file syncs that file. An older sealed
/// file this commit did not write stays unsynced, and the mark still drops.
#[cfg(debug_assertions)]
#[test]
fn a_sealed_append_does_not_sync_an_untouched_overflow_file() {
    let (dir, t) = sh_tiny();
    let marker = dir.join(SH_DIRTY_NAME);
    let older = script_hash(&[0xa1]);
    let newer = script_hash(&[0xb2]);
    t.put_create_batch_append(&[rec(older, 1, 0), rec(older, 2, 0)])
        .unwrap();
    let first: Vec<_> = (0..204u32)
        .map(|i| rec(script_hash(&[(i & 0xff) as u8, (i >> 8) as u8, 0x11]), 1, 0))
        .collect();
    t.put_create_batch_append(&first).unwrap();
    assert!(
        t.ingest.lock().unwrap().is_none(),
        "first fill did not seal"
    );
    t.put_create_batch_append(&[rec(newer, 1, 0), rec(newer, 2, 0)])
        .unwrap();
    let second: Vec<_> = (0..204u32)
        .map(|i| rec(script_hash(&[(i & 0xff) as u8, (i >> 8) as u8, 0x22]), 1, 0))
        .collect();
    t.put_create_batch_append(&second).unwrap();
    assert_eq!(t.sealed_ovf.lock().unwrap().len(), 2);
    t.flush().unwrap();
    assert!(!marker.exists());
    let untouched = {
        let g = t.sealed_ovf.lock().unwrap();
        rbitcoin_store::io_handle::IoHandle::from_file(&g[0].file)
    };
    rbitcoin_store::io_handle::arm_fail_sync(untouched, 1);
    let out = t.put_create_batch_append(&[rec(newer, 3, 0)]);
    rbitcoin_store::io_handle::disarm_handle(untouched);
    assert!(
        out.is_ok(),
        "an untouched sealed file blocked the append: {out:?}"
    );
    assert!(
        !marker.exists(),
        "the mark stayed after a commit that did not write the armed file"
    );
}

/// A write that returns an error partway may have left half its bytes. Its
/// mark is held until a wipe, even after a later write and flush succeed.
#[test]
fn a_failed_write_holds_the_dirty_mark() {
    let dir = tmp();
    let sh = script_hash(&[0x5b]);
    let marker = dir.join(rbitcoin_store::scripthash::SH_DIRTY_NAME);
    let n = 300u64;
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let many: Vec<_> = (1..=n).map(|i| rec(sh, i, 0)).collect();
    t.put_create_batch_append(&many).unwrap();
    t.unlink_creates_batch(&[(sh, (1..=n).map(Fk).collect())])
        .unwrap();
    t.flush().unwrap();
    assert!(!marker.exists(), "nothing pending after a full flush");
    ScriptHashTable::fail_next_deferred_free();
    assert!(t.commit_deferred_empty_heads().is_err());
    assert!(marker.exists(), "the failed commit marked first");
    t.commit_deferred_empty_heads().unwrap();
    t.flush().unwrap();
    assert!(marker.exists(), "held after a failed write");
}

/// If removing `scripthash.dirty` succeeds but syncing the directory fails,
/// the file is gone: the next write must create it again rather than trust
/// a mark that is no longer on disk.
#[cfg(unix)]
#[test]
fn a_removed_mark_whose_dir_sync_failed_is_written_again() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tmp();
    let marker = dir.join(rbitcoin_store::scripthash::SH_DIRTY_NAME);
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x5d]);
    t.put_create_batch_append(&[rec(sh, 1, 0)]).unwrap();
    assert!(!marker.exists(), "the append already published");
    t.unlink_creates_batch(&[(sh, vec![Fk(1)])]).unwrap();
    assert!(marker.exists(), "the unlink leaves the mark");
    // Write and search, no read: unlink works, opening the dir to sync fails.
    let set = |mode| std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(mode));
    set(0o300).unwrap();
    if std::fs::File::open(&dir).is_ok() {
        // Root ignores the mode; nothing to test.
        set(0o755).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        return;
    }
    let flushed = t.flush();
    set(0o755).unwrap();
    assert!(flushed.is_err(), "the directory sync failed");
    assert!(!marker.exists(), "the unlink itself landed");
    drop(t.begin_dirty_write().unwrap());
    assert!(marker.exists(), "the next write marks again");
}

/// A large ingest with no `.occ` opens with unknown occupancy and no room.
/// When it holds no rows the seal has nothing to move. It retires the empty
/// table instead of leaving the append loop to retry forever.
#[test]
fn append_retires_an_empty_ingest_with_unknown_occupancy() {
    use rbitcoin_store::scripthash_head::{occ_sidecar_path, ScriptHashHead, OCC_SCAN_BYTE_CAP};
    use rbitcoin_store::scripthash_layout::SH_HEAD_SLOT_SIZE;
    let dir = rbitcoin_store::testutil::TempDir::labeled("sh-empty-ingest").unwrap();
    let slots = ((OCC_SCAN_BYTE_CAP / SH_HEAD_SLOT_SIZE as u64) + 1).next_power_of_two();
    let ingest = ingest_path(&dir);
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        drop(t);
        let h = ScriptHashHead::create_with_slots(&ingest, slots).unwrap();
        h.flush().unwrap();
    }
    let _ = std::fs::remove_file(occ_sidecar_path(&ingest));
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    let key = [0xc1u8; 32];
    let (tx, rx) = std::sync::mpsc::channel();
    // A detached thread, so a retry loop fails the test instead of hanging it.
    std::thread::spawn(move || {
        let rec = ScriptHashRecord {
            scripthash: key,
            create_tx_fk: Fk(1),
        };
        let got = t.put_create_batch_append(&[rec]).map(|_| ());
        let _ = tx.send((t, got));
    });
    let (t, got) = rx
        .recv_timeout(std::time::Duration::from_secs(20))
        .expect("the append never finished");
    got.unwrap();
    assert_eq!(
        t.head_value(&key).unwrap(),
        Some(rbitcoin_store::scripthash_layout::ShHeadValue::inline_one(
            Fk(1)
        ))
    );
}

fn check_page_chain_and_extent_walk_bounds() {
    let dir = tmp();
    let body = TableFile::create(dir.join("cap.body"), TableKind::ScriptHash).unwrap();
    let offs: Vec<u64> = (1..=5).map(|i| i * SH_PAGE_SIZE as u64).collect();
    for (i, &off) in offs.iter().enumerate() {
        let next = if i + 1 < 4 { offs[i + 1] } else { 0 };
        let mut page = [0u8; SH_PAGE_SIZE];
        rbitcoin_store::scripthash_pages::sh_page_pack_fks(&mut page, &[i as u64 + 1], next)
            .unwrap();
        body.write_at(off, &page).unwrap();
    }
    follow_page_chain(&body, offs[0], 4, |_, _| Ok(())).unwrap();
    let (mut out, mut prev) = (Vec::new(), None);
    collect_linked_pages(&body, offs[0], &mut out, &mut prev, 4).unwrap();
    assert_eq!(out.len(), 4);

    let mut last = [0u8; SH_PAGE_SIZE];
    body.read_at(offs[3], &mut last).unwrap();
    sh_page_set_next(&mut last, offs[4]).unwrap();
    body.write_at(offs[3], &last).unwrap();
    let mut fifth = [0u8; SH_PAGE_SIZE];
    rbitcoin_store::scripthash_pages::sh_page_pack_fks(&mut fifth, &[5], 0).unwrap();
    body.write_at(offs[4], &fifth).unwrap();
    assert!(
        matches!(follow_page_chain(&body, offs[0], 4, |_, _| Ok(())), Err(StoreError::Corrupt(m)) if m.contains("cycle"))
    );
    let (mut out, mut prev) = (Vec::new(), None);
    assert!(
        matches!(collect_linked_pages(&body, offs[0], &mut out, &mut prev, 4), Err(StoreError::Corrupt(m)) if m.contains("cycle"))
    );

    let (_dir2, t) = sh_tiny();
    let sh = script_hash(&[0x03]);
    assert_eq!(
        put_create_batch(&t, (1..=300u64).map(|i| rec(sh, i, 0)).collect::<Vec<_>>()),
        300
    );
    let ShHeadValue::Extent { last_page } = t.head_value(&sh).unwrap().unwrap() else {
        panic!("extent");
    };
    let ebody = t.body_for(&sh, t.key_home(&sh).unwrap());
    assert_eq!(
        collect_extent_then_tail(ebody, last_page).unwrap().len(),
        300
    );
    let mut page = [0u8; SH_PAGE_SIZE];
    ebody.read_at(last_page, &mut page).unwrap();
    page[rbitcoin_store::scripthash_pages::SH_PAGE_OFF_EXTENT_N
        ..rbitcoin_store::scripthash_pages::SH_PAGE_OFF_EXTENT_N + 4]
        .copy_from_slice(&0u32.to_le_bytes());
    ebody.write_at(last_page, &page).unwrap();
    assert!(
        matches!(collect_extent_then_tail(ebody, last_page), Err(StoreError::Corrupt(m)) if m.contains("extent_n is 0"))
    );
    ebody.read_at(last_page, &mut page).unwrap();
    rbitcoin_store::scripthash_pages::sh_page_set_extent(&mut page, 4096, 100).unwrap();
    ebody.write_at(last_page, &page).unwrap();
    assert_eq!(
        collect_extent_then_tail(ebody, last_page).unwrap().len(),
        300
    );
}

#[test]
fn sh_page_chain_extent_walk_and_init_sync_bounds() {
    check_page_chain_and_extent_walk_bounds();

    let dir = tmp();
    let path = dir.path().join("body");
    let body = TableFile::create(&path, TableKind::ScriptHash).unwrap();
    rbitcoin_store::io_handle::arm_fail_sync(body.io_handle(), 1);
    assert!(init_empty_body(&body).is_err());
    let raw = std::fs::read(&path).unwrap();
    assert_eq!(
        u64::from_le_bytes(raw[8..16].try_into().unwrap()),
        FILE_HEADER_LEN as u64
    );
}

/// Path layout helpers, legacy pack-mark migration, `include_hwm` parsing,
/// unsorted extract markers, and overflow/body directory scanners.
#[test]
fn scripthash_path_layout_and_legacy_marks_neighborhood() {
    assert_eq!(SH_PAGE_SPAN_MAX, 64 * 1024 * 1024);

    // 1. sorted_main_shard_path file vs dir.
    let dir = tmp();
    let head = dir.join("scripthash.head");
    std::fs::write(&head, b"x").unwrap();
    assert_eq!(sorted_main_shard_path(&dir, 0, 1), head);
    assert_eq!(sorted_main_shard_path(&dir, 1, 2), head.join("01"));

    // 2. sh_unsorted_extract_in_progress recognizes DONE.keys or keys dir.
    assert!(!sh_unsorted_extract_in_progress(&dir));
    let u = dir.join("scripthash.unsorted");
    std::fs::create_dir_all(&u).unwrap();
    assert!(!sh_unsorted_extract_in_progress(&dir));
    std::fs::write(u.join("DONE.keys"), b"x").unwrap();
    assert!(sh_unsorted_extract_in_progress(&dir));
    std::fs::remove_file(u.join("DONE.keys")).unwrap();
    std::fs::create_dir(u.join("keys")).unwrap();
    assert!(sh_unsorted_extract_in_progress(&dir));

    // 3. open_sealed_sorted_ovf ignores 5-digit and non-digit junk.
    let ovf = dir.join("scripthash.ovf");
    std::fs::create_dir_all(&ovf).unwrap();
    std::fs::write(ovf.join("12345"), b"not-a-head").unwrap();
    assert!(open_sealed_sorted_ovf(&dir).unwrap().is_empty());
    std::fs::write(ovf.join("00zz00"), b"not-digits").unwrap();
    assert!(open_sealed_sorted_ovf(&dir).unwrap().is_empty());

    // 4. sharded_body_n_shards counts only two-hex-char filenames.
    let body = dir.join("scripthash.body");
    std::fs::create_dir_all(&body).unwrap();
    for name in ["00", "000", "zz"] {
        std::fs::write(body.join(name), b"x").unwrap();
    }
    assert_eq!(sharded_body_n_shards(&dir).unwrap(), 1);

    // 5. include_hwm reads 8 bytes and ignores short files.
    let hwm_dir = rbitcoin_store::testutil::TempDir::labeled("include-hwm").unwrap();
    assert_eq!(load_include_hwm(hwm_dir.path()), 0);
    store_include_hwm(hwm_dir.path(), 42).unwrap();
    assert_eq!(load_include_hwm(hwm_dir.path()), 42);
    std::fs::write(hwm_dir.path().join("scripthash.include_hwm"), [1u8, 2, 3]).unwrap();
    assert_eq!(load_include_hwm(hwm_dir.path()), 0);

    // 6. migrate_legacy_pack_marks stamps hwm only on unmarked heads with create_count > 0.
    let mdir = tmp();
    let base = sorted_main_shard_path(&mdir, 0, 1);
    std::fs::create_dir_all(base.parent().unwrap()).unwrap();
    MphfHead::write_pack8(&base, &[]).unwrap();
    migrate_legacy_pack_marks(&mdir, 1, 0).unwrap();
    assert!(shard_pack_mark_path(&base).is_file());
    assert_eq!(load_include_hwm(&mdir), 0);
    std::fs::remove_file(shard_pack_mark_path(&base)).unwrap();
    migrate_legacy_pack_marks(&mdir, 1, 9).unwrap();
    assert_eq!(load_include_hwm(&mdir), 9);
    let _ = std::fs::remove_file(mdir.join(INCLUDE_HWM_NAME));
    migrate_legacy_pack_marks(&mdir, 1, 11).unwrap();
    assert_eq!(load_include_hwm(&mdir), 0);
}

/// Pure helpers: monotonic page extension, extent page-count boundaries,
/// create-count saturation, alloc prefix free-head layout, undo short buffer,
/// and main-shard batch deduplication.
#[test]
fn scripthash_pure_extent_and_alloc_encoding_neighborhood() {
    // 1. extend_page_entries rejects a drop in fk and skips when start == len.
    let out = vec![Fk(5)];
    let mut prev = Some(10u64);
    assert!(matches!(
        extend_page_entries(&out, &mut prev, 0),
        Err(StoreError::Corrupt(m)) if m.contains("strictly increasing")
    ));
    let mut prev = Some(1u64);
    extend_page_entries(&out, &mut prev, 1).unwrap();
    assert_eq!(prev, Some(1));

    // 2. new_extent_n boundary table.
    let page = SH_PAGE_SIZE as u64;
    for (base, old_n, bound, want) in [
        (page, 4, page * 2, 2),
        (0, 4, page, 4),
        (1, 4, 1 + page, 2),
        (page, 1, page * 2, 1),
        (0, 5, 0, 5),
        (page, 4, page + 1, 4),
        (page, 4, page * 3, 3),
        (page, 2, page * 5, 2),
    ] {
        assert_eq!(new_extent_n(base, old_n, bound), want);
    }

    // 3. new_creates subtracts only from a positive count.
    assert_eq!(new_creates(5, 2), 3);
    assert_eq!(new_creates(0, 2), 0);

    // 4. alloc_prefix stores every free-head word from byte 24.
    let mut state = AllocState {
        live_count: 3,
        bump: 4096,
        free_head: [0; SH_MAX_CLASS as usize + 1],
    };
    for (i, head) in state.free_head.iter_mut().enumerate() {
        *head = 1_000 + i as u64;
    }
    let mut buf = vec![0u8; UNDO_AT];
    fill_alloc_prefix(&mut buf, &state);
    for (i, head) in state.free_head.iter().enumerate() {
        let off = 24 + i * 8;
        assert_eq!(
            u64::from_le_bytes(buf[off..off + 8].try_into().unwrap()),
            *head
        );
    }

    // 5. encode_undo refuses a buffer one byte short.
    let mut short_buf = [0u8; UNDO_LEN - 1];
    let err = encode_undo(
        &mut short_buf,
        &UndoRec {
            target: 0,
            image: 0,
            word: None,
        },
    )
    .unwrap_err();
    assert!(matches!(err, StoreError::Corrupt(m) if m.contains("undo record short")));

    // 6. note_batch_body records a main shard once.
    let (_dir, table) = sh_tiny();
    let mut sh = [0u8; 32];
    sh[0] = 0x07;
    let mut batch = UnlinkBatch::default();
    note_batch_body(&table, &mut batch, &sh, LocatedHome::Main);
    assert_eq!(batch.main_shards, vec![table.shard_index(&sh)]);
    note_batch_body(&table, &mut batch, &sh, LocatedHome::Main);
    assert_eq!(batch.main_shards.len(), 1);
}

/// Allocator persistence, flush-failure propagation, pack-session bump
/// publication, and sequential body-buffer flushes.
#[test]
fn scripthash_alloc_flush_and_pack_session_neighborhood() {
    // 1. persist_all_allocs writes live_count and reopen restores entry_count.
    {
        let (dir, t) = sh_tiny();
        assert!(!t.has_sorted_main() && !t.has_index_occupancy());
        t.shard_alloc(0).lock().unwrap().live_count = 9;
        t.persist_all_allocs().unwrap();
        assert!(t.has_index_occupancy());
        drop(t);
        assert_eq!(ScriptHashTable::open_tiny(&dir).unwrap().entry_count(), 9);
    }

    // 2. flush_all_bodies surfaces fail_flush on shard body.
    {
        let (_dir, t) = sh_tiny();
        let body = t.shard_body(0);
        body.set_logical_len(body.logical_len()).unwrap();
        let handle = body.io_handle();
        rbitcoin_store::io_handle::arm_fail_flush(handle, 1);
        let _d = rbitcoin_store::io_handle::FaultGuard::handle(handle);
        assert!(t.flush_all_bodies().is_err());
    }

    // 3. pack_shard_session publishes bump past logical_len and flush_body chains writes.
    {
        let (_dir, t) = sh_tiny();
        let body = t.shard_body(0);
        let bump = body.logical_len() + SH_PAGE_SIZE as u64;
        t.shard_alloc(0).lock().unwrap().bump = bump;
        let mut session = t.pack_shard_session(0).unwrap();
        assert_eq!(body.logical_len(), bump);
        let start = session.body_write_off;
        session.write_body_bytes(start, &[0x11; 8]).unwrap();
        session.flush_body().unwrap();
        let next = session.body_write_off;
        session.write_body_bytes(next, &[0x22; 8]).unwrap();
        session.flush_body().unwrap();
        let (mut first, mut second) = ([0u8; 8], [0u8; 8]);
        body.read_at(start, &mut first).unwrap();
        body.read_at(start + 8, &mut second).unwrap();
        assert_eq!((first, second), ([0x11; 8], [0x22; 8]));
    }
}

/// Sealed overflow compaction (single L0 no-op, L1 update via `sealed_miss_try_l1`,
/// 8-file auto-compact threshold) and `ingest_insert_many` batch splitting.
#[test]
fn scripthash_ovf_compaction_and_l1_neighborhood() {
    // 1. Single sealed L0 is a compaction no-op; second compacts to L1 and accepts updates.
    {
        let (_dir, t) = sh_tiny();
        let a = script_hash(&[0xd0]);
        let b = script_hash(&[0xd1]);
        put_create(&t, rec(a, 1, 0));
        t.seal_ingest().unwrap();
        assert_eq!(t.sealed_ovf.lock().unwrap().len(), 1);
        t.compact_sealed_ovf().unwrap();
        assert_eq!(t.sealed_ovf.lock().unwrap().len(), 1);
        assert!(t.ovf_l1.lock().unwrap().is_none());

        put_create(&t, rec(b, 2, 0));
        t.seal_ingest().unwrap();
        t.compact_sealed_ovf().unwrap();
        assert!(t.ovf_l1.lock().unwrap().is_some());
        let new_val = ShHeadValue::inline_one(Fk(9));
        let mut ingest_ups = Vec::new();
        t.sealed_miss_try_l1(vec![(a, new_val.clone())], &mut ingest_ups)
            .unwrap();
        assert!(
            ingest_ups.is_empty(),
            "L1 hit must not fall through to ingest"
        );
        assert_eq!(t.head_value(&a).unwrap().unwrap(), new_val);
    }

    // 2. Eight L0 seals auto-compact into L1. Later seals leave its files
    // alone, so a reopen finds the keys of both.
    {
        let (dir, t) = sh_tiny();
        let n = ScriptHashTable::SEALED_OVF_COMPACT_FILES;
        let key = |s: usize, i: u32| script_hash(&[0xb0, s as u8, i as u8]);
        let fk = |s: usize, i: u32| 100 + (s as u64) * 10 + u64::from(i);
        let seal = |s: usize| {
            for i in 0..2u32 {
                put_create(&t, rec(key(s, i), fk(s, i), 0));
            }
            t.seal_ingest().unwrap();
        };
        (0..n).for_each(&seal);
        assert!(t.ovf_l1.lock().unwrap().is_some());
        assert!(t.sealed_ovf.lock().unwrap().is_empty());
        (n..2 * n + 1).for_each(&seal);
        drop(t);
        let t = ScriptHashTable::open_tiny(&dir).unwrap();
        for s in 0..2 * n + 1 {
            for i in 0..2u32 {
                let got = t.entries(&key(s, i)).unwrap();
                let got: Vec<Fk> = got.iter().map(|e| e.0).collect();
                assert_eq!(got, vec![Fk(fk(s, i))], "seal {s} key {i}");
            }
        }
    }

    // 3. ingest_insert_many splits a batch larger than ingest room.
    {
        let (_dir, t) = sh_tiny();
        let ups: Vec<_> = (0..210u32)
            .map(|i| {
                (
                    script_hash(&[0xc0, (i & 0xff) as u8, (i >> 8) as u8]),
                    ShHeadValue::inline_one(Fk(u64::from(i) + 1)),
                )
            })
            .collect();
        t.ingest_insert_many(&rbitcoin_store::testutil::sh_marked(), &ups)
            .unwrap();
        assert!(!t.sealed_ovf.lock().unwrap().is_empty());
        assert_eq!(t.entries(&ups[0].0).unwrap().len(), 1);
        assert_eq!(t.entries(&ups[209].0).unwrap().len(), 1);
    }
}

fn check_plan_extent_suffix_and_predecessor() {
    use std::collections::BTreeSet;
    let page = SH_PAGE_SIZE as u64;
    let dir = tmp();

    let one = TableFile::create(dir.join("below.body"), TableKind::ScriptHash).unwrap();
    one.set_logical_len(page * 2).unwrap();
    let mut below = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut below, &[10, 30], page, 1, 0).unwrap();
    one.write_at(page, &below).unwrap();
    assert!(matches!(
        plan_extent_suffix(&one, page, &BTreeSet::from([10])).unwrap(),
        SuffixPlan::NotSuffix
    ));

    let mut higher = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut higher, &[10, 20, 30], page, 1, 0).unwrap();
    one.write_at(page, &higher).unwrap();
    assert!(matches!(
        plan_extent_suffix(&one, page, &BTreeSet::from([30, 40])).unwrap(),
        SuffixPlan::Rewrite { keep, removed: 1, .. } if keep == vec![10, 20]
    ));

    let two = TableFile::create(dir.join("empty-pred.body"), TableKind::ScriptHash).unwrap();
    two.set_logical_len(page * 3).unwrap();
    let (mut lower, mut upper) = ([0u8; SH_PAGE_SIZE], [0u8; SH_PAGE_SIZE]);
    sh_page_pack_extent_last_fks(&mut lower, &[], page, 2, page * 2).unwrap();
    sh_page_pack_extent_last_fks(&mut upper, &[10, 20], page, 2, 0).unwrap();
    two.write_at(page, &lower).unwrap();
    two.write_at(page * 2, &upper).unwrap();
    assert!(matches!(
        plan_extent_suffix(&two, page * 2, &BTreeSet::from([10, 20, 100])),
        Err(StoreError::Corrupt(m)) if m.contains("predecessor page is empty")
    ));

    let linked = TableFile::create(dir.join("linked.body"), TableKind::ScriptHash).unwrap();
    linked.set_logical_len(page * 2).unwrap();
    let mut head = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut head);
    sh_page_set_next(&mut head, page).unwrap();
    linked.write_at(0, &head).unwrap();
    assert_eq!(predecessor(&linked, 0, 1, page).unwrap(), Some(0));

    let offgrid = TableFile::create(dir.join("offgrid.body"), TableKind::ScriptHash).unwrap();
    offgrid.set_logical_len(page * 4).unwrap();
    let base = page + 1;
    let mut start = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut start);
    offgrid.write_at(base, &start).unwrap();
    let mut mid = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut mid);
    sh_page_set_next(&mut mid, page * 3).unwrap();
    offgrid.write_at(page * 2, &mid).unwrap();
    assert_eq!(predecessor(&offgrid, base, 1, page * 3).unwrap(), None);

    let short = TableFile::create(dir.join("short.body"), TableKind::ScriptHash).unwrap();
    short.set_logical_len(1 + page).unwrap();
    let mut at_one = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut at_one);
    short.write_at(1, &at_one).unwrap();
    assert!(predecessor(&short, 1, 1, 1 + page * 2).is_err());

    let stats = ShHistoryStats {
        tx_count: 2,
        funded_txo_count: 1,
        funded_txo_sum: 10,
        spent_txo_count: 1,
        spent_txo_sum: 4,
    };
    let hist = TableFile::create(dir.join("history.body"), TableKind::ScriptHash).unwrap();
    hist.set_logical_len(page * 2).unwrap();
    let mut hpage = [0u8; SH_PAGE_SIZE];
    sh_page_pack_history_last_fks(&mut hpage, &[10, 30], page, 1, 0, &stats).unwrap();
    hist.write_at(page, &hpage).unwrap();
    match plan_extent_suffix(&hist, page, &BTreeSet::from([30])) {
        Err(StoreError::Corrupt(m)) => assert_eq!(m, SH_HISTORY_REPACK_NEEDS_DELTA),
        Ok(_) => panic!("history unlink must refuse"),
        Err(e) => panic!("history unlink must name the stat delta, got {e}"),
    }
    let mut unchanged = [0u8; SH_PAGE_SIZE];
    hist.read_at(page, &mut unchanged).unwrap();
    assert_eq!(unchanged, hpage);

    // base 0 skips the walk, so the geometric neighbour is accepted only
    // when ver=3 still counts as a live page.
    let hist_link =
        TableFile::create(dir.join("history-link.body"), TableKind::ScriptHash).unwrap();
    hist_link.set_logical_len(page * 3).unwrap();
    let mut pred = [0u8; SH_PAGE_SIZE];
    sh_page_pack_history_last_fks(&mut pred, &[1, 2], page, 1, page * 2, &stats).unwrap();
    let mut nxt = [0u8; SH_PAGE_SIZE];
    sh_page_pack_fks(&mut nxt, &[3], 0).unwrap();
    hist_link.write_at(page, &pred).unwrap();
    hist_link.write_at(page * 2, &nxt).unwrap();
    assert_eq!(predecessor(&hist_link, 0, 1, page * 2).unwrap(), Some(page));
}

#[test]
fn history_tail_append_keeps_stats_and_ver2_stays_create_only() {
    let n = SH_PAGE_HISTORY_STREAM_MAX as u64;
    let fks: Vec<u64> = (1..=n).collect();
    let stats = ShHistoryStats {
        tx_count: n as u32,
        funded_txo_count: 11,
        funded_txo_sum: 1100,
        spent_txo_count: 7,
        spent_txo_sum: -3,
    };
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let body = &t.bodies[0];
    let mut alloc = t.allocs[0].lock().unwrap();
    let page_off = alloc.bump;
    assert_eq!(page_off, SH_PREFIX_PAGE as u64);
    let mut page = [0u8; SH_PAGE_SIZE];
    sh_page_pack_history_last_fks(&mut page, &fks, page_off, 1, 0, &stats).unwrap();
    sh_page_set_extent_creates(&mut page, n as u32);
    body.write_at(page_off, &page).unwrap();
    alloc.bump = page_off + SH_PAGE_SIZE as u64;
    let mut staged = StagedSlabs::default();
    let new_last = t
        .append_fks_to_pages(
            body,
            &mut alloc,
            page_off,
            &[Fk(n + 1)],
            &mut staged,
            Some((1, ShStatDelta::default())),
        )
        .unwrap();
    assert_eq!(new_last, page_off + SH_PAGE_SIZE as u64);
    let old = staged.staged_page(page_off).unwrap();
    assert_eq!(old[SH_PAGE_OFF_VER], SH_PAGE_HISTORY_VER);
    assert_eq!(sh_page_history_stats(&old).unwrap(), stats);
    assert_eq!(sh_page_next(&old).unwrap(), new_last);
    let fresh = staged.staged_page(new_last).unwrap();
    assert_eq!(fresh[SH_PAGE_OFF_VER], SH_PAGE_HISTORY_VER);
    assert_eq!(sh_page_entries(&fresh).unwrap(), vec![Fk(n + 1)]);
    let got = sh_page_history_stats(&fresh).unwrap();
    assert_eq!(got.tx_count, stats.tx_count + 1);
    assert_eq!(got.funded_txo_count, stats.funded_txo_count);
    assert_eq!(got.funded_txo_sum, stats.funded_txo_sum);
    assert_eq!(got.spent_txo_count, stats.spent_txo_count);
    assert_eq!(got.spent_txo_sum, stats.spent_txo_sum);
    assert_eq!(sh_page_extent(&fresh).unwrap(), Some((page_off, 2)));
    assert_eq!(sh_page_extent_creates(&fresh), (n as u32) + 1);

    drop(alloc);
    let dir2 = tmp();
    let t2 = ScriptHashTable::create_tiny(&dir2).unwrap();
    let body2 = &t2.bodies[0];
    let mut alloc2 = t2.allocs[0].lock().unwrap();
    let off2 = alloc2.bump;
    let wide: Vec<u64> = (1..=SH_PAGE_EXTENT_STREAM_MAX as u64).collect();
    let mut create_only = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut create_only, &wide, off2, 1, 0).unwrap();
    sh_page_set_extent_creates(&mut create_only, wide.len() as u32);
    body2.write_at(off2, &create_only).unwrap();
    alloc2.bump = off2 + SH_PAGE_SIZE as u64;
    let mut staged2 = StagedSlabs::default();
    let last2 = t2
        .append_fks_to_pages(
            body2,
            &mut alloc2,
            off2,
            &[Fk(SH_PAGE_EXTENT_STREAM_MAX as u64 + 1)],
            &mut staged2,
            None,
        )
        .unwrap();
    let created = staged2.staged_page(last2).unwrap();
    assert_eq!(created[SH_PAGE_OFF_VER], SH_PAGE_EXTENT_VER);
    assert_eq!(sh_page_history_stats(&created), None);
    assert_eq!(
        sh_page_entries(&created).unwrap(),
        vec![Fk(SH_PAGE_EXTENT_STREAM_MAX as u64 + 1)]
    );
}

#[test]
fn history_extent_refuses_out_of_order_repack_and_appends_forward() {
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x31]);
    let n = SH_MEGAKEY_MIN_FKS as u64;
    let recs: Vec<_> = (1..=n).map(|i| rec(sh, i * 2, 0)).collect();
    put_create_batch(&t, &recs);
    let ShHeadValue::Extent { last_page } = t.head_value(&sh).unwrap().unwrap() else {
        panic!("257 creates must be an extent");
    };
    let mut page = [0u8; SH_PAGE_SIZE];
    t.ovf_file().read_at(last_page, &mut page).unwrap();
    let stats = ShHistoryStats {
        tx_count: n as u32,
        funded_txo_count: 3,
        funded_txo_sum: 30,
        spent_txo_count: 1,
        spent_txo_sum: 4,
    };
    sh_page_set_history(&mut page, &stats).unwrap();
    t.ovf_file().write_at(last_page, &page).unwrap();
    let err = t
        .put_create_batch_append(&[rec(sh, 1, 0)])
        .expect_err("a lower fk must not repack history");
    match err {
        StoreError::Corrupt(m) => assert_eq!(m, SH_HISTORY_REPACK_NEEDS_DELTA),
        other => panic!("expected stat-delta Corrupt, got {other}"),
    }
    let mut kept = [0u8; SH_PAGE_SIZE];
    t.ovf_file().read_at(last_page, &mut kept).unwrap();
    assert_eq!(kept, page);
    let bare = t
        .put_create_batch_append(&[rec(sh, n * 2 + 2, 0)])
        .expect_err("a history tail needs a stat delta");
    match bare {
        StoreError::Corrupt(m) => assert_eq!(m, SH_HISTORY_APPEND_NEEDS_DELTA),
        other => panic!("expected append-delta Corrupt, got {other}"),
    }
    t.ovf_file().read_at(last_page, &mut kept).unwrap();
    assert_eq!(kept, page);
}

#[test]
fn history_install_append_and_suffix_unlink_keep_stats() {
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x41]);
    let n = SH_MEGAKEY_MIN_FKS as u64;
    let recs: Vec<_> = (1..=n).map(|i| rec(sh, i, 0)).collect();
    put_create_batch(&t, &recs);
    let old = t.head_value(&sh).unwrap().unwrap();
    let ShHeadValue::Extent {
        last_page: old_page,
    } = old
    else {
        panic!("257 creates must be an extent");
    };
    let mut rows: Vec<Fk> = (1..=n).map(Fk).collect();
    rows.push(Fk(n + 10));
    let stats = ShHistoryStats {
        tx_count: rows.len() as u32,
        funded_txo_count: 9,
        funded_txo_sum: 90,
        spent_txo_count: 1,
        spent_txo_sum: 5,
    };
    t.install_history(&sh, &rows, n as u32, &stats, None)
        .unwrap();
    assert_eq!(t.create_fks(&sh).unwrap(), rows);
    let ShHeadValue::Extent { last_page } = t.head_value(&sh).unwrap().unwrap() else {
        panic!("history install stays an extent");
    };
    assert_ne!(last_page, old_page);
    let mut page = [0u8; SH_PAGE_SIZE];
    t.ovf_file().read_at(last_page, &mut page).unwrap();
    assert_eq!(page[SH_PAGE_OFF_VER], SH_PAGE_HISTORY_VER);
    assert_eq!(sh_page_history_stats(&page).unwrap(), stats);
    assert_eq!(sh_page_extent_creates(&page), n as u32);
    let mut freed = [0u8; SH_PAGE_SIZE];
    t.ovf_file().read_at(old_page, &mut freed).unwrap();
    assert_eq!(
        freed[SH_PAGE_OFF_VER], SH_PAGE_EXTENT_VER,
        "the replaced page stays readable until its reader epoch is empty"
    );
    assert!(
        t.tag_retired_utxo(1) > 0,
        "the replaced page is on the retirement list"
    );

    let spend = ShStatDelta {
        spent_txo_count: 1,
        spent_txo_sum: 8,
        ..ShStatDelta::default()
    };
    t.append_history(&sh, &[Fk(n + 20)], 0, &spend).unwrap();
    let got = t.history_stats(&sh).unwrap().unwrap();
    assert_eq!(got.tx_count, stats.tx_count + 1);
    assert_eq!(got.funded_txo_sum, stats.funded_txo_sum);
    assert_eq!(got.spent_txo_count, 2);
    assert_eq!(got.spent_txo_sum, 13);
    let ShHeadValue::Extent { last_page } = t.head_value(&sh).unwrap().unwrap() else {
        panic!("append stays an extent");
    };
    t.ovf_file().read_at(last_page, &mut page).unwrap();
    assert_eq!(sh_page_extent_creates(&page), n as u32);

    expect_corrupt(
        t.unlink_history(&sh, &[Fk(1)], 1, &ShStatDelta::default())
            .expect_err("a hole is not a suffix"),
        SH_HISTORY_UNLINK_NOT_SUFFIX,
    );
    assert_eq!(
        t.history_stats(&sh).unwrap().unwrap().tx_count,
        stats.tx_count + 1
    );

    let undo = ShStatDelta {
        spent_txo_count: -1,
        spent_txo_sum: -8,
        ..ShStatDelta::default()
    };
    assert!(t.unlink_history(&sh, &[Fk(n + 20)], 0, &undo).unwrap());
    assert_eq!(t.history_stats(&sh).unwrap().unwrap(), stats);
    assert_eq!(t.create_fks(&sh).unwrap(), rows);

    let bad = stats;
    expect_corrupt(
        t.install_history(
            &sh,
            &rows,
            n as u32,
            &ShHistoryStats { tx_count: 1, ..bad },
            None,
        )
        .expect_err("tx_count must match"),
        "scripthash history tx_count does not match the row list",
    );
    let mut flagged = rows.clone();
    flagged.push(Fk(1u64 << 63));
    expect_corrupt(
        t.install_history(
            &sh,
            &flagged,
            n as u32,
            &ShHistoryStats {
                tx_count: flagged.len() as u32,
                ..bad
            },
            None,
        )
        .expect_err("bit 63 stays clear"),
        "scripthash history row has bit 63 set",
    );
    assert_eq!(t.history_stats(&sh).unwrap().unwrap(), stats);

    let overflow = ShStatDelta {
        funded_txo_count: i64::from(u32::MAX),
        ..ShStatDelta::default()
    };
    expect_corrupt(
        t.append_history(&sh, &[Fk(n + 30)], 0, &overflow)
            .expect_err("count overflow leaves the tail"),
        "scripthash history stat overflow",
    );
    assert_eq!(t.history_stats(&sh).unwrap().unwrap(), stats);
    drop(t);
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(t.history_stats(&sh).unwrap().unwrap(), stats);
    assert_eq!(t.create_fks(&sh).unwrap(), rows);
}

fn expect_corrupt(err: StoreError, msg: &str) {
    match err {
        StoreError::Corrupt(m) => assert_eq!(m, msg),
        other => panic!("expected Corrupt {msg}, got {other}"),
    }
}

fn install_one_history(
    tag: u8,
) -> (
    rbitcoin_store::testutil::TempDir,
    ScriptHashTable,
    [u8; 32],
    Vec<Fk>,
    ShHistoryStats,
) {
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[tag]);
    let n = SH_MEGAKEY_MIN_FKS as u64;
    let recs: Vec<_> = (1..=n).map(|i| rec(sh, i, 0)).collect();
    put_create_batch(&t, &recs);
    let mut rows: Vec<Fk> = (1..=n).map(Fk).collect();
    rows.push(Fk(n + 10));
    let stats = ShHistoryStats {
        tx_count: rows.len() as u32,
        funded_txo_count: 9,
        funded_txo_sum: 90,
        spent_txo_count: 1,
        spent_txo_sum: 5,
    };
    t.install_history(&sh, &rows, n as u32, &stats, None)
        .unwrap();
    (dir, t, sh, rows, stats)
}

#[test]
fn history_unlink_refuses_a_delta_that_does_not_match_the_removed_rows() {
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
    let (_dir, t, sh, rows, stats) = install_one_history(0x42);
    let n = SH_MEGAKEY_MIN_FKS as u64;
    let undo = ShStatDelta {
        spent_txo_count: -1,
        spent_txo_sum: -5,
        ..ShStatDelta::default()
    };
    expect_corrupt(
        t.unlink_history(&sh, &[Fk(n + 10), Fk(n + 20)], 0, &undo)
            .expect_err("an absent fk must not take the suffix delta"),
        SH_HISTORY_UNLINK_DELTA_MISMATCH,
    );
    expect_corrupt(
        t.unlink_history(&sh, &[Fk(n + 10)], 2, &undo)
            .expect_err("creates cannot exceed the removed rows"),
        SH_HISTORY_UNLINK_CREATES,
    );
    assert_eq!(t.history_stats(&sh).unwrap().unwrap(), stats);
    assert_eq!(t.create_fks(&sh).unwrap(), rows);
}

#[test]
fn history_unlink_of_an_empty_head_is_a_no_op() {
    let (dir, t, sh, rows, _stats) = install_one_history(0x44);
    assert!(t
        .unlink_history(&sh, &rows, 0, &ShStatDelta::default())
        .unwrap());
    t.flush().unwrap();
    assert!(!dir.join(SH_DIRTY_NAME).exists());
    assert!(!t
        .unlink_history(&sh, &rows, 0, &ShStatDelta::default())
        .unwrap());
    t.flush().unwrap();
    assert!(
        !dir.join(SH_DIRTY_NAME).exists(),
        "a repeat unlink must not hold the dirty mark"
    );
    assert!(t.create_fks(&sh).unwrap().is_empty());
}

#[test]
fn history_install_seals_a_full_ingest_before_it_names_the_home() {
    use rbitcoin_store::scripthash_head::{occ_sidecar_path, ScriptHashHead, OCC_SCAN_BYTE_CAP};
    use rbitcoin_store::scripthash_layout::{head_key_from_full, SH_HEAD_SLOT_SIZE};
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
    use rbitcoin_store::scripthash_sorted_head::SortedHead;

    let dir = tmp();
    {
        let _t = ScriptHashTable::create_tiny(&dir).unwrap();
    }
    let sh = script_hash(&[0x45]);
    let slots = ((OCC_SCAN_BYTE_CAP / SH_HEAD_SLOT_SIZE as u64) + 1).next_power_of_two();
    let path = ingest_path(&dir);
    let head = ScriptHashHead::create_with_slots(&path, slots).unwrap();
    head.insert(
        &rbitcoin_store::testutil::sh_marked(),
        &sh,
        &ShHeadValue::inline_one(Fk(1)),
    )
    .unwrap();
    drop(head);
    std::fs::remove_file(occ_sidecar_path(&path)).unwrap();

    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    let n = SH_MEGAKEY_MIN_FKS as u64;
    let rows: Vec<Fk> = (1..=n).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: rows.len() as u32,
        funded_txo_count: 1,
        funded_txo_sum: 1,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history(&sh, &rows, n as u32, &stats, None)
        .unwrap();
    assert_eq!(t.create_fks(&sh).unwrap(), rows);

    let sealed = SortedHead::open(sealed_ovf_path(&dir, 0)).unwrap();
    let stored = sealed.get(&head_key_from_full(&sh)).unwrap().unwrap();
    assert!(
        stored.is_paged(),
        "the sealed home must name the new extent"
    );
    if let Some(ingest) = ScriptHashHead::open(ingest_path(&dir)).unwrap() {
        assert!(ingest.get(&sh).unwrap().is_none());
    }
}

#[test]
fn history_full_unlink_on_the_disconnect_path_waits_for_the_tip_shrink() {
    let (_dir, t, sh, rows, stats) = install_one_history(0x43);
    let funded = ShStatDelta {
        funded_txo_count: -i64::from(stats.funded_txo_count),
        funded_txo_sum: -stats.funded_txo_sum,
        spent_txo_count: -i64::from(stats.spent_txo_count),
        spent_txo_sum: -stats.spent_txo_sum,
    };
    t.unlink_creates_batch_delta(&[(sh, rows.clone(), funded, None)])
        .unwrap();
    assert!(t.deferred_empty(&sh));
    assert_eq!(t.create_fks(&sh).unwrap(), rows);
    t.commit_deferred_empty_heads().unwrap();
    assert!(!t.deferred_empty(&sh));
    assert!(t.create_fks(&sh).unwrap().is_empty());
}

/// A full unlink of a packed history key retires the pack and the pages.
/// It does not overwrite the page the header just stopped naming.
#[test]
fn history_drop_all_retires_the_pack_and_the_pages() {
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x46]);
    let n = u64::from(SH_MEGAKEY_MIN_FKS);
    let rows: Vec<Fk> = (1..=n).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n as u32,
        funded_txo_count: n as u32,
        funded_txo_sum: n as i64,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history(&sh, &rows, n as u32, &stats, None)
        .unwrap();
    let packed: Vec<u64> = (1..=n).collect();
    t.replace_utxo_checkpoint(&sh, &packed, n, 1, n as u32)
        .unwrap();
    let pack = t.read_utxo_checkpoint(&sh).unwrap();
    assert!(pack.side_file, "257 fks spill");
    let ShHeadValue::Extent { last_page } = t.head_value(&sh).unwrap().unwrap() else {
        panic!("history stays an extent");
    };
    let home = t.key_home(&sh).unwrap();
    let body = t.body_for(&sh, home);
    let funded = ShStatDelta {
        funded_txo_count: -i64::from(stats.funded_txo_count),
        funded_txo_sum: -stats.funded_txo_sum,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.unlink_creates_batch_delta(&[(sh, rows, funded, None)])
        .unwrap();
    t.commit_deferred_empty_heads().unwrap();
    assert!(t.create_fks(&sh).unwrap().is_empty());
    let mut page = [0u8; SH_PAGE_SIZE];
    body.read_at(last_page, &mut page).unwrap();
    assert_eq!(
        page[SH_PAGE_OFF_VER], SH_PAGE_HISTORY_VER,
        "the unlinked history page stays readable until its epoch is empty"
    );
    assert!(
        t.tag_retired_utxo(1) > 0,
        "the pack and the pages are on the retirement list"
    );
    t.reclaim_retired_utxo(|_| true).unwrap();
    let side = TableFile::open(
        dir.join(rbitcoin_store::scripthash::SH_UTXO_FILE),
        TableKind::ScriptHash,
    )
    .unwrap();
    let (alloc, _) = rbitcoin_store::scripthash::read_alloc_header(&side).unwrap();
    assert_eq!(alloc.live_count, 0, "reclaim drops the side-file pack");
}

/// A stale `ckpt_page` that does not hold `ckpt_fk` still serves the later
/// rows. The fk sits on a page after the first, so the first page's range
/// does not contain it.
#[test]
fn stale_page_on_a_later_page_serves_the_tail() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x47]);
    let n = SH_PAGE_HISTORY_STREAM_MAX as u64 + 64;
    let rows: Vec<Fk> = (1..=n).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n as u32,
        funded_txo_count: n as u32,
        funded_txo_sum: n as i64,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history(&sh, &rows, n as u32, &stats, None)
        .unwrap();
    let early = t.utxo_page_word_for_fk(&sh, rows[8].0).unwrap().unwrap();
    let late = rows[rows.len() - 8].0;
    let late_word = t.utxo_page_word_for_fk(&sh, late).unwrap().unwrap();
    assert_ne!(
        early, late_word,
        "the packed fk and an early fk are on different pages"
    );
    t.replace_utxo_checkpoint(&sh, &[1, 2], late, 1, 2).unwrap();
    t.set_utxo_ckpt_page(&sh, early).unwrap();
    let tail = t
        .utxo_tail_fks(&sh, late, early)
        .unwrap()
        .expect("a stale page still has a tail");
    assert!(tail.stale_page);
    assert!(tail.fks.iter().all(|fk| fk.0 > late));
    assert!(!tail.fks.is_empty());
}

/// `ckpt_fk == 0` walks from the first page. A page that does not decode is
/// not an empty tail: the caller walks history and surfaces the failed read.
#[test]
fn torn_first_page_with_zero_ckpt_fk_is_not_an_empty_tail() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x49]);
    let n = SH_PAGE_HISTORY_STREAM_MAX as u64 + 8;
    let rows: Vec<Fk> = (1..=n).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n as u32,
        funded_txo_count: n as u32,
        funded_txo_sum: n as i64,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history(&sh, &rows, n as u32, &stats, None)
        .unwrap();
    t.replace_utxo_checkpoint(&sh, &[1], 0, 1, 1).unwrap();
    let ShHeadValue::Extent { last_page } = t.head_value(&sh).unwrap().unwrap() else {
        panic!("history stays an extent");
    };
    let home = t.key_home(&sh).unwrap();
    let body = t.body_for(&sh, home);
    let mut last = [0u8; SH_PAGE_SIZE];
    body.read_at(last_page, &mut last).unwrap();
    let first = sh_page_first_off(&last).unwrap();
    assert_ne!(first, 0, "the torn page is not the last page");
    let intact = t
        .utxo_tail_fks(&sh, 0, first)
        .unwrap()
        .expect("a readable first page still has a tail");
    assert!(!intact.fks.is_empty());
    let mut torn_page = [0u8; SH_PAGE_SIZE];
    body.read_at(first, &mut torn_page).unwrap();
    torn_page[SH_PAGE_OFF_VER] = 0x7f;
    body.write_at(first, &torn_page).unwrap();
    let torn = t.utxo_tail_fks(&sh, 0, first).unwrap();
    assert!(
        torn.is_none(),
        "a first page that does not decode is not an empty tail"
    );
}

/// A full unlink of a history list that spilled past one page retires every
/// page. The first page is ver=1. The last page is ver=3.
#[test]
fn history_drop_all_of_a_multipage_key_retires_every_page() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x48]);
    let n = SH_PAGE_HISTORY_STREAM_MAX as u64 + 64;
    let rows: Vec<Fk> = (1..=n).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n as u32,
        funded_txo_count: n as u32,
        funded_txo_sum: n as i64,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history(&sh, &rows, n as u32, &stats, None)
        .unwrap();
    t.replace_utxo_checkpoint(&sh, &[1, 2], n, 1, 2).unwrap();
    let ShHeadValue::Extent { last_page } = t.head_value(&sh).unwrap().unwrap() else {
        panic!("history stays an extent");
    };
    let home = t.key_home(&sh).unwrap();
    let body = t.body_for(&sh, home);
    let funded = ShStatDelta {
        funded_txo_count: -i64::from(stats.funded_txo_count),
        funded_txo_sum: -stats.funded_txo_sum,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.unlink_creates_batch_delta(&[(sh, rows, funded, None)])
        .unwrap();
    t.commit_deferred_empty_heads().unwrap();
    let mut page = [0u8; SH_PAGE_SIZE];
    body.read_at(last_page, &mut page).unwrap();
    assert_eq!(
        page[SH_PAGE_OFF_VER], SH_PAGE_HISTORY_VER,
        "a multipage unlink keeps the last history page until the epoch is empty"
    );
    assert!(
        t.tag_retired_utxo(1) > 0,
        "the pack and every history page are retired"
    );
}

/// A restart leaves the side file closed. Replacing that pack still returns
/// the slab to the freelist.
#[test]
fn reopen_reclaims_a_side_pack_before_the_file_is_opened() {
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
    let dir = tmp();
    let sh = script_hash(&[0x49]);
    let n = u64::from(SH_MEGAKEY_MIN_FKS);
    let rows: Vec<Fk> = (1..=n).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n as u32,
        funded_txo_count: n as u32,
        funded_txo_sum: n as i64,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        t.install_history(&sh, &rows, n as u32, &stats, None)
            .unwrap();
        let packed: Vec<u64> = (1..=n).collect();
        t.replace_utxo_checkpoint(&sh, &packed, n, 1, n as u32)
            .unwrap();
        assert!(t.read_utxo_checkpoint(&sh).unwrap().side_file);
    }
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    t.replace_utxo_checkpoint(&sh, &[1, 2], 2, 1, 2).unwrap();
    assert!(t.tag_retired_utxo(1) > 0, "the old side slab is retired");
    t.reclaim_retired_utxo(|_| true).unwrap();
    let side = TableFile::open(
        dir.join(rbitcoin_store::scripthash::SH_UTXO_FILE),
        TableKind::ScriptHash,
    )
    .unwrap();
    let (alloc, _) = rbitcoin_store::scripthash::read_alloc_header(&side).unwrap();
    assert_eq!(
        alloc.live_count, 0,
        "reclaim frees a side slab opened on demand"
    );
}

/// A reclaim that fails after linking the slab does not leave that offset on
/// the freelist. The next pack of the same class gets a different block.
#[test]
fn failed_reclaim_does_not_hand_the_slab_out() {
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x4a]);
    let n = u64::from(SH_MEGAKEY_MIN_FKS);
    let rows: Vec<Fk> = (1..=n).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n as u32,
        funded_txo_count: n as u32,
        funded_txo_sum: n as i64,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history(&sh, &rows, n as u32, &stats, None)
        .unwrap();
    let packed: Vec<u64> = (1..=n).collect();
    t.replace_utxo_checkpoint(&sh, &packed, n, 1, n as u32)
        .unwrap();
    let off = t.read_utxo_checkpoint(&sh).unwrap().off;
    t.replace_utxo_checkpoint(&sh, &[1, 2], 2, 1, 2).unwrap();
    assert!(t.tag_retired_utxo(1) > 0, "the side slab is retired");
    fail_next_utxo_reclaim();
    let err = t.reclaim_retired_utxo(|_| true).unwrap_err();
    assert!(
        matches!(err, StoreError::Corrupt(_)),
        "the armed reclaim fails: {err}"
    );
    let again: Vec<u64> = (1..=n).collect();
    let slot = t.reserve_utxo_pack(&sh, &again).unwrap().unwrap();
    assert_ne!(
        slot.off, off,
        "a failed reclaim must not hand the retired slab to the next pack"
    );
}

#[test]
fn history_append_rejects_a_bad_delta_before_allocating() {
    let n = SH_PAGE_HISTORY_STREAM_MAX as u64;
    let fks: Vec<u64> = (1..=n).collect();
    let stats = ShHistoryStats {
        tx_count: n as u32,
        funded_txo_count: u32::MAX,
        funded_txo_sum: 1,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let body = &t.bodies[0];
    let mut alloc = t.allocs[0].lock().unwrap();
    let page_off = alloc.bump;
    let mut page = [0u8; SH_PAGE_SIZE];
    sh_page_pack_history_last_fks(&mut page, &fks, page_off, 1, 0, &stats).unwrap();
    body.write_at(page_off, &page).unwrap();
    alloc.bump = page_off + SH_PAGE_SIZE as u64;
    let bump = alloc.bump;
    let mut staged = StagedSlabs::default();
    let overflow = ShStatDelta {
        funded_txo_count: 1,
        ..ShStatDelta::default()
    };
    expect_corrupt(
        t.append_fks_to_pages(
            body,
            &mut alloc,
            page_off,
            &[Fk(n + 1)],
            &mut staged,
            Some((1, overflow)),
        )
        .expect_err("a sum that overflows must not allocate"),
        "scripthash history stat overflow",
    );
    expect_corrupt(
        t.append_fks_to_pages(
            body,
            &mut alloc,
            page_off,
            &[Fk(n + 1)],
            &mut staged,
            Some((2, ShStatDelta::default())),
        )
        .expect_err("create count is checked before the page is linked"),
        "scripthash history create count exceeds the row list",
    );
    assert_eq!(alloc.bump, bump);
    assert!(staged.staged_page(page_off).is_none());
    let mut disk = [0u8; SH_PAGE_SIZE];
    body.read_at(page_off, &mut disk).unwrap();
    assert_eq!(disk, page);
}

/// Page at `off` linking to `next` (0 ends the list).
fn link_page(body: &TableFile, off: u64, next: u64) {
    let mut p = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut p);
    sh_page_set_next(&mut p, next).unwrap();
    body.write_at(off, &p).unwrap();
}

#[test]
fn predecessor_of_a_tail_page_walks_from_the_extent_last_page() {
    let page = SH_PAGE_SIZE as u64;
    let dir = tmp();
    let body = TableFile::create(dir.join("tail.body"), TableKind::ScriptHash).unwrap();
    body.set_logical_len(page * 12).unwrap();
    // Extent of 3 pages at `base`, then a linked tail at 10 and 11 (off the
    // extent's grid). The base page's `next` is cut, so a walk from `base`
    // cannot reach the tail: only a walk from the extent's last page can.
    let base = page;
    link_page(&body, base, 0);
    link_page(&body, base + page, base + 2 * page);
    link_page(&body, base + 2 * page, page * 10);
    link_page(&body, page * 10, page * 11);
    link_page(&body, page * 11, 0);
    assert_eq!(
        predecessor(&body, base, 3, page * 10).unwrap(),
        Some(base + 2 * page)
    );
    assert_eq!(
        predecessor(&body, base, 3, page * 11).unwrap(),
        Some(page * 10)
    );
    // Inside the extent: found by the geometric neighbour.
    assert_eq!(
        predecessor(&body, base, 3, base + 2 * page).unwrap(),
        Some(base + page)
    );
}

#[test]
fn predecessor_falls_back_to_base_when_extent_n_is_inflated() {
    let page = SH_PAGE_SIZE as u64;
    let dir = tmp();
    let body = TableFile::create(dir.join("inflated.body"), TableKind::ScriptHash).unwrap();
    body.set_logical_len(page * 12).unwrap();
    // base -> tail(10) -> glued(base + page). `extent_n = 2` names the glued
    // page as the extent's last, but the tail sits before it on the list.
    let base = page;
    link_page(&body, base, page * 10);
    link_page(&body, page * 10, base + page);
    link_page(&body, base + page, 0);
    assert_eq!(predecessor(&body, base, 2, page * 10).unwrap(), Some(base));
    // Not on the list at all.
    assert_eq!(predecessor(&body, base, 2, page * 11).unwrap(), None);
}

/// Two suffix unlinks on an inflated extent. The first frees the glued page
/// that `extent_n` names and keeps `extent_n`. Freeing writes an 8-byte
/// freelist link over that page's header, and the link reads back as a
/// `next`. The second unlink must find its predecessor from `base` whatever
/// the link decodes to:
/// - a link back to the freed page itself (a false loop), or
/// - a link to the tail page being dropped (a false hit, which would name
///   the freed page as the predecessor).
#[test]
fn extent_inflated_consecutive_tail_unlinks_fall_back_to_base() {
    use rbitcoin_store::scripthash::unlink::{page_fks, read_page};
    for false_hit in [false, true] {
        let (_dir, t) = sh_tiny();
        let mut sh = [0u8; 32];
        sh[0] = 0x21;
        sh[1] = 0xe0;
        let (base, glue, _) = write_inflated_after_tail(&t, sh, true);
        let all = t.create_fks(&sh).unwrap();
        let body = t.body_for(&sh, t.key_home(&sh).unwrap());
        let fks_on = |off: u64| page_fks(&read_page(body, off).unwrap()).unwrap();

        let glue_fks = fks_on(glue);
        t.unlink_creates_batch(&[(sh, glue_fks.clone())]).unwrap();
        let (base1, tail, n1) = extent_meta(&t, &sh);
        assert_eq!((base1, n1), (base, 3), "extent_n outlives the freed page");
        assert_ne!(tail, glue);

        // A page-aligned freelist link whose bytes 3..8 decode as `next`.
        let target = if false_hit { tail } else { glue };
        let link = ((target / SH_PAGE_SIZE as u64) << 1) << 24;
        assert_eq!(link % SH_PAGE_SIZE as u64, 0);
        body.write_at(glue, &link.to_le_bytes()).unwrap();
        let freed = read_page(body, glue).unwrap();
        assert_eq!(
            rbitcoin_store::scripthash_pages::sh_page_next(&freed).unwrap(),
            target
        );

        let tail_fks = fks_on(tail);
        t.unlink_creates_batch(&[(sh, tail_fks.clone())])
            .unwrap_or_else(|e| panic!("false_hit={false_hit}: {e:?}"));
        let want: Vec<Fk> = all
            .iter()
            .copied()
            .filter(|fk| !glue_fks.contains(fk) && !tail_fks.contains(fk))
            .collect();
        assert_eq!(t.create_fks(&sh).unwrap(), want, "false_hit={false_hit}");
        let (_, last, _) = extent_meta(&t, &sh);
        assert_eq!(last, base + SH_PAGE_SIZE as u64, "false_hit={false_hit}");
    }
}

#[test]
fn predecessor_rejects_a_freed_extent_last_page_linking_to_the_target() {
    let page = SH_PAGE_SIZE as u64;
    let dir = tmp();
    let body = TableFile::create(dir.join("freed-hit.body"), TableKind::ScriptHash).unwrap();
    body.set_logical_len(page * 12).unwrap();
    // List 1 -> 2 -> 10 with `extent_n = 3`. Pages 3 and 9 were freed: each
    // header is a page-aligned freelist link whose bytes decode as
    // `next = 10`. Page 9 is the geometric neighbour of page 10, page 3 the
    // extent's last page.
    link_page(&body, page, page * 2);
    link_page(&body, page * 2, page * 10);
    link_page(&body, page * 10, 0);
    let link = (10u64 << 1) << 24;
    for freed_page in [page * 3, page * 9] {
        body.write_at(freed_page, &link.to_le_bytes()).unwrap();
        let freed = rbitcoin_store::scripthash::unlink::read_page(&body, freed_page).unwrap();
        assert_eq!(
            rbitcoin_store::scripthash_pages::sh_page_next(&freed).unwrap(),
            page * 10
        );
    }
    assert_eq!(
        predecessor(&body, page, 3, page * 10).unwrap(),
        Some(page * 2),
        "neither freed page may be taken as the predecessor"
    );
}

#[test]
fn predecessor_tail_cycle_is_corrupt() {
    let page = SH_PAGE_SIZE as u64;
    let dir = tmp();
    let body = TableFile::create(dir.join("cycle.body"), TableKind::ScriptHash).unwrap();
    body.set_logical_len(page * 12).unwrap();
    let base = page;
    link_page(&body, base, base + page);
    link_page(&body, base + page, page * 10);
    link_page(&body, page * 10, page * 11);
    link_page(&body, page * 11, page * 10);
    assert!(matches!(
        predecessor(&body, base, 2, page * 5),
        Err(StoreError::Corrupt(m)) if m.contains("loops")
    ));
}

#[test]
fn sh_slab_class_bounds_suffix_plan_and_predecessor() {
    let (_dir, t) = sh_tiny();
    let body = t.shard_body(0);
    let mut gaps = Vec::new();
    {
        let mut alloc = t.shard_alloc(0).lock().unwrap();
        assert!(
            matches!(t.alloc_slab(body, &mut alloc, SH_MAX_CLASS + 1, &mut gaps), Err(StoreError::Corrupt(m)) if m.contains("class overflow"))
        );
    }
    assert!(
        matches!(t.read_slab(body, SH_MAX_SLAB_CLASS + 1, 4096), Err(StoreError::Corrupt(m)) if m.contains("class overflow"))
    );
    let mut buf = [0u8; 32];
    let n =
        rbitcoin_store::scripthash_slabs::encode_slab_payload_into(&mut buf, &[1u64, 2]).unwrap();
    let off = {
        let mut alloc = t.shard_alloc(0).lock().unwrap();
        t.alloc_slab(body, &mut alloc, SH_MAX_SLAB_CLASS, &mut gaps)
            .unwrap()
    };
    let mut page = vec![0u8; 2048];
    page[..n].copy_from_slice(&buf[..n]);
    body.write_at(off, &page).unwrap();
    assert_eq!(
        t.read_slab(body, SH_MAX_SLAB_CLASS, off).unwrap(),
        vec![Fk(1), Fk(2)]
    );

    check_plan_extent_suffix_and_predecessor();
}

#[test]
fn bulk_session_scratch_stream_and_slab_overflow() {
    let (_dir, t) = sh_tiny();
    let mut session = t.pack_shard_session(0).unwrap();
    assert_eq!(BULK_BODY_FLUSH, 16 * 1024 * 1024);
    session.return_fk_scratch(Vec::new());
    let buf = session.take_fk_scratch();
    assert!(buf.capacity() >= 512);
    session.return_fk_scratch(buf);

    let sh = script_hash(&[0x11]);
    session.push_sorted_fk(sh, Fk(5)).unwrap();
    match session.push_sorted_fk(sh, Fk(3)) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("strictly increasing"), "{m}"),
        other => panic!("a lower fk must refuse, got {other:?}"),
    }
    session.push_sorted_fk(sh, Fk(9)).unwrap();
    assert_eq!(session.keys_written(), 0);
    session.finish_key().unwrap();
    assert_eq!(session.keys_written(), 1);
    assert_eq!(session.max_fk, 9);

    // Each step is 1<<49 (8-byte uleb). 300 of those overflow the 2048-byte slab dest.
    let wide: Vec<u64> = (1..=300).map(|i| i * (1u64 << 49)).collect();
    let val = session.bulk_write_slab(&wide).unwrap();
    assert!(
        matches!(val, ShHeadValue::Extent { .. }),
        "300 eight-byte deltas must not fit a 2048 B slab dest"
    );
    let pack = session.finish_pack().unwrap();
    assert_eq!(pack.keys, 1);
    t.publish_packed_shard(0, pack).unwrap();
    let fks: Vec<_> = t
        .entries(&sh)
        .unwrap()
        .into_iter()
        .map(|(fk, _)| fk)
        .collect();
    assert_eq!(fks, vec![Fk(5), Fk(9)]);
    assert!(t.has_sorted_main());
    assert!(t.mphf_occ_resident_bytes() > 1);
    assert_eq!(t.mphf_g_resident_bytes(), 0);
}

#[test]
fn materialize_zero_workers_still_packs() {
    let (_dir, s) = sh_store();
    s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], vec![0x51])], true)
        .unwrap();
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 0, 0, None).unwrap();
    assert_eq!(
        s.scripthash.entries(&script_hash(&[0x51])).unwrap().len(),
        1
    );
}

#[test]
fn put_create_batch_append_inserts_missing_lower_fk_below_tail() {
    let (dir, t) = sh_tiny();

    // Inline (1 fk) with a higher tail: inserting a missing lower fk promotes
    // to a sorted slab without dropping the lower fk.
    let sh_inline = script_hash(&[0xd1]);
    assert_eq!(put_create_batch(&t, [rec(sh_inline, 10, 0)]), 1);
    assert_eq!(put_create_batch(&t, [rec(sh_inline, 4, 0)]), 1);
    assert_eq!(create_fks(&t, &sh_inline), vec![4, 10]);
    assert_eq!(put_create_batch(&t, [rec(sh_inline, 4, 0)]), 0);

    // Slab with an unlinked hole below a higher tail: re-inserting the missing
    // lower fk merges in sorted order and keeps already-present fks idempotent.
    let sh_slab = script_hash(&[0xd2]);
    assert_eq!(
        put_create_batch(
            &t,
            [rec(sh_slab, 2, 0), rec(sh_slab, 5, 0), rec(sh_slab, 9, 0)]
        ),
        3
    );
    assert!(t.unlink_create(&sh_slab, Fk(5), 0).unwrap());
    assert_eq!(create_fks(&t, &sh_slab), vec![2, 9]);
    assert_eq!(
        put_create_batch(
            &t,
            [rec(sh_slab, 2, 0), rec(sh_slab, 5, 0), rec(sh_slab, 12, 0)]
        ),
        2
    );
    assert_eq!(create_fks(&t, &sh_slab), vec![2, 5, 9, 12]);
    assert_eq!(put_create_batch(&t, [rec(sh_slab, 5, 0)]), 0);

    // Extent (>= 257 fks) with an unlinked lower fk below the tail: re-insert
    // rewrites the extent cleanly and keeps entry_count consistent across reopen.
    let sh_ext = script_hash(&[0xd3]);
    let initial: Vec<_> = (1..=265u64).map(|i| rec(sh_ext, i, 0)).collect();
    assert_eq!(put_create_batch(&t, initial), 265);
    assert!(matches!(
        t.head_value(&sh_ext).unwrap().unwrap(),
        ShHeadValue::Extent { .. }
    ));
    assert!(t.unlink_create(&sh_ext, Fk(50), 0).unwrap());
    assert_eq!(t.entries(&sh_ext).unwrap().len(), 264);
    assert_eq!(put_create_batch(&t, [rec(sh_ext, 50, 0)]), 1);
    let got = create_fks(&t, &sh_ext);
    assert_eq!(got.len(), 265);
    assert_eq!(got, (1..=265u64).collect::<Vec<_>>());
    let expected_live = t.entry_count();
    t.flush().unwrap();
    drop(t);

    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(create_fks(&t, &sh_inline), vec![4, 10]);
    assert_eq!(create_fks(&t, &sh_slab), vec![2, 5, 9, 12]);
    assert_eq!(create_fks(&t, &sh_ext), (1..=265u64).collect::<Vec<_>>());
    assert_eq!(t.entry_count(), expected_live);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A restart replays blocks a busy key already holds. The replay reads the
/// pages the batch reaches, not the key's whole list: here the first page is
/// unreadable, and only a batch that needs it says so.
#[test]
fn a_replayed_batch_reads_only_the_pages_it_reaches() {
    let (_dir, t) = sh_tiny();
    let sh = script_hash(&[0xd4]);
    // Even fks leave holes. The first batch packs one extent. The rest go
    // onto pages linked after it, with another key's page in between.
    let key = |lo: u64, hi: u64| (lo..hi).map(|i| rec(sh, i * 2, 0)).collect::<Vec<_>>();
    assert_eq!(put_create_batch(&t, key(1, 20_001)), 20_000);
    for i in 0..3u64 {
        let other = script_hash(&[0xd5, i as u8]);
        put_create_batch(&t, (1..=300).map(|f| rec(other, f, 0)).collect::<Vec<_>>());
        let lo = 20_001 + i * 5_000;
        assert_eq!(put_create_batch(&t, key(lo, lo + 5_000)), 5_000);
    }
    let mut want: Vec<u64> = (1..=35_000).map(|i| i * 2).collect();
    assert_eq!(create_fks(&t, &sh), want);

    let ShHeadValue::Extent { last_page } = t.head_value(&sh).unwrap().unwrap() else {
        panic!("a key this size is paged");
    };
    let body = t.ovf_file();
    let first = paged_first_from_last(body, last_page).unwrap();
    let mut page = [0u8; SH_PAGE_SIZE];
    body.read_at(first, &mut page).unwrap();
    body.write_at(first, &[0xff; SH_PAGE_SIZE]).unwrap();
    assert!(t.entries(&sh).is_err(), "the whole list is unreadable");

    // The last page, a page linked after the extent, the extent's last page,
    // and one two pages further down.
    for lo in [34_990, 24_000, 19_000, 12_000] {
        assert_eq!(put_create_batch(&t, key(lo, 35_001)), 0, "replay from {lo}");
    }
    // Part replay, part new.
    assert_eq!(put_create_batch(&t, key(18_000, 35_011)), 10);
    want.extend((35_001..=35_010).map(|i| i * 2));
    // The first page holds the start of the batch, or a create is missing.
    t.put_create_batch_append(&key(1, 3)).unwrap_err();
    t.put_create_batch_append(&[rec(sh, 60_001, 0)])
        .unwrap_err();

    body.write_at(first, &page).unwrap();
    assert_eq!(create_fks(&t, &sh), want);
    assert_eq!(
        put_create_batch(&t, [rec(sh, 60_001, 0), rec(sh, 60_002, 0)]),
        1
    );
    want.push(60_001);
    want.sort_unstable();
    assert_eq!(create_fks(&t, &sh), want);
    assert_eq!(put_create_batch(&t, key(1, 35_011)), 0);
}

fn colliding_sh(tag: u8, mix: u64) -> [u8; 32] {
    let lo = (u64::from(tag) << 8) | 0x40;
    let hi = lo ^ mix;
    let mut sh = [0u8; 32];
    sh[0..8].copy_from_slice(&lo.to_le_bytes());
    sh[8..16].copy_from_slice(&hi.to_le_bytes());
    sh[16] = tag;
    sh
}

#[test]
fn sh_materialize_handles_colliding_mix_key16_scripts() {
    let (dir, t) = sh_tiny();
    let udir = dir.join(UNSORTED_SHARD_DIR);
    let mix_multi = 0x0102_0304_0506_0708u64;
    let mix_single = 0xa1a2_a3a4_a5a6_a7a8u64;
    let sh_m1 = colliding_sh(1, mix_multi);
    let sh_m2 = colliding_sh(2, mix_multi);
    let sh_s1 = colliding_sh(3, mix_single);
    let sh_s2 = colliding_sh(4, mix_single);
    let sh_abs = colliding_sh(5, mix_multi);
    let (k_m1, k_m2) = (head_key_from_full(&sh_m1), head_key_from_full(&sh_m2));
    let (k_s1, k_s2) = (head_key_from_full(&sh_s1), head_key_from_full(&sh_s2));
    assert_eq!(mix_key16(&k_m1), mix_key16(&k_m2));
    assert_eq!(mix_key16(&k_s1), mix_key16(&k_s2));
    assert_eq!(k_m1[0], k_m2[0]);
    assert_eq!(k_s1[0], k_s2[0]);

    let mut map = rbitcoin_store::scripthash_materialize::Key16PackMap::default();
    map.insert(k_m1, 0);
    map.insert(k_m2, 0);
    rbitcoin_store::scripthash_materialize::insert_key_pack(&mut map, k_s1, Fk(30));
    rbitcoin_store::scripthash_materialize::insert_key_pack(&mut map, k_s2, Fk(40));
    rbitcoin_store::scripthash_materialize::seal_pack_map_to_head_and_fuse(&t, &udir, 0, 1, map)
        .unwrap();
    let (fuse, fuse_mix) =
        SealedFuse8::read_keyed_from(&unsorted_multi_fuse_path(&udir, 0)).unwrap();
    assert!(fuse.contains(fuse_mix.mix(&k_m1)));

    write_post_spill_entries(&udir, 0, 0, &[(k_m1, &[10, 11]), (k_m2, &[20, 21])]).unwrap();
    let pack = rbitcoin_store::scripthash_materialize::pack_post_shard(&t, &udir, 0, None).unwrap();
    t.publish_packed_shard(0, pack).unwrap();
    assert_eq!(create_fks(&t, &sh_m1), vec![10, 11]);
    assert_eq!(create_fks(&t, &sh_m2), vec![20, 21]);
    assert_eq!(create_fks(&t, &sh_s1), vec![30]);
    assert_eq!(create_fks(&t, &sh_s2), vec![40]);
    assert!(create_fks(&t, &sh_abs).is_empty());
    t.flush().unwrap();
    drop(t);

    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(put_create_batch(&t, [rec(sh_m1, 12, 0)]), 1);
    assert!(t.unlink_create(&sh_m2, Fk(20), 0).unwrap());
    t.flush().unwrap();
    drop(t);

    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(create_fks(&t, &sh_m1), vec![10, 11, 12]);
    assert_eq!(create_fks(&t, &sh_m2), vec![21]);
    assert_eq!(create_fks(&t, &sh_s1), vec![30]);
    assert_eq!(create_fks(&t, &sh_s2), vec![40]);
    assert!(create_fks(&t, &sh_abs).is_empty());
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sh_ovf_l1_handles_colliding_mix_key16_scripts() {
    let (dir, t) = sh_tiny();
    let ovf_mix = 0x55aa_1234_5678_9abcu64;
    let o1 = colliding_sh(10, ovf_mix);
    let o2 = colliding_sh(11, ovf_mix);
    let o3 = colliding_sh(12, ovf_mix);
    assert_eq!(
        mix_key16(&head_key_from_full(&o1)),
        mix_key16(&head_key_from_full(&o2))
    );
    assert_eq!(put_create_batch(&t, [rec(o1, 100, 0), rec(o1, 101, 0)]), 2);
    t.seal_ingest().unwrap();
    assert_eq!(put_create_batch(&t, [rec(o2, 200, 0), rec(o2, 201, 0)]), 2);
    t.seal_ingest().unwrap();
    t.compact_sealed_ovf().unwrap();
    assert!(t.ovf_l1.lock().unwrap().is_some());
    assert_eq!(create_fks(&t, &o1), vec![100, 101]);
    assert_eq!(create_fks(&t, &o2), vec![200, 201]);
    assert!(create_fks(&t, &o3).is_empty());
    t.flush().unwrap();
    drop(t);

    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(create_fks(&t, &o1), vec![100, 101]);
    assert_eq!(create_fks(&t, &o2), vec![200, 201]);
    assert!(create_fks(&t, &o3).is_empty());
    assert_eq!(put_create_batch(&t, [rec(o1, 102, 0)]), 1);
    t.flush().unwrap();
    drop(t);

    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(create_fks(&t, &o1), vec![100, 101, 102]);
    assert_eq!(create_fks(&t, &o2), vec![200, 201]);
    assert!(create_fks(&t, &o3).is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Extents that only lose rows of their last page share one body sync, however
/// many a block touched. A key that drops a page in the same batch still moves
/// its head, and a failed sync is the caller's error.
#[test]
fn extent_last_page_unlinks_of_one_batch_share_one_sync() {
    const KEYS: u64 = 20;
    const PER: u64 = 300;
    let (dir, t) = sh_tiny();
    let keys: Vec<_> = (0..KEYS).map(|k| script_hash(&[0x71, k as u8])).collect();
    // Row `r` of key `k` is tx `r * KEYS + k + 1`, so each last row is newest.
    let fk = |r: u64, k: u64| Fk(r * KEYS + k + 1);
    let recs: Vec<_> = (0..PER)
        .flat_map(|r| (0..KEYS).map(move |k| (r, k)))
        .map(|(r, k)| rec(keys[k as usize], fk(r, k).0, 0))
        .collect();
    put_create_batch(&t, &recs);
    let last_rows = |r: u64| -> Vec<_> {
        (0..KEYS)
            .map(|k| (keys[k as usize], vec![fk(r, k)]))
            .collect()
    };
    let heads: Vec<_> = keys.iter().map(|k| t.head_value(k).unwrap()).collect();
    assert!(heads
        .iter()
        .all(|h| matches!(h, Some(ShHeadValue::Extent { .. }))));

    rbitcoin_store::file::arm_sync_barrier_trace(&[]);
    t.unlink_creates_batch(&last_rows(PER - 1)).unwrap();
    assert_eq!(rbitcoin_store::file::take_sync_barrier_trace().len(), 1);
    for (k, key) in keys.iter().enumerate() {
        let want: Vec<u64> = (0..PER - 1).map(|r| fk(r, k as u64).0).collect();
        assert_eq!(create_fks(&t, key), want, "key {k}");
        assert_eq!(
            t.head_value(key).unwrap(),
            heads[k],
            "key {k} keeps its head"
        );
    }

    // Two pages: dropping the newest page moves the head, beside the others.
    let long = script_hash(&[0x72]);
    let base = PER * KEYS + 1;
    let rows = SH_PAGE_STREAM_MAX as u64 * 2;
    let long_recs: Vec<_> = (0..rows).map(|i| rec(long, base + i, 0)).collect();
    put_create_batch(&t, &long_recs);
    let long_head = t.head_value(&long).unwrap();
    let keep = 100;
    let mut mixed = last_rows(PER - 2);
    mixed.push((long, (keep..rows).map(|i| Fk(base + i)).collect()));
    t.unlink_creates_batch(&mixed).unwrap();
    assert_ne!(t.head_value(&long).unwrap(), long_head);
    t.flush().unwrap();
    drop(t);

    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    let want_long: Vec<u64> = (0..keep).map(|i| base + i).collect();
    assert_eq!(create_fks(&t, &long), want_long);
    for (k, key) in keys.iter().enumerate() {
        let want: Vec<u64> = (0..PER - 2).map(|r| fk(r, k as u64).0).collect();
        assert_eq!(create_fks(&t, key), want, "key {k} after reopen");
    }

    // A small key rewritten in the same batch takes a new slab. The body length
    // covers that slab before the first write, so before the shared sync too.
    let small = script_hash(&[0x73]);
    let first = base + rows;
    let small_recs: Vec<_> = (0..40).map(|i| rec(small, first + i, 0)).collect();
    put_create_batch(&t, &small_recs);
    let mut mixed = last_rows(PER - 3);
    mixed.push((small, (10..40).map(|i| Fk(first + i)).collect()));
    let len = t.ovf_file().logical_len();
    rbitcoin_store::file::arm_sync_barrier_trace(&[t.ovf_file().path.clone()]);
    t.unlink_creates_batch(&mixed).unwrap();
    let barriers = rbitcoin_store::file::take_sync_barrier_trace();
    let grown = t.ovf_file().logical_len();
    assert!(grown > len, "the rewrite takes a new slab");
    assert_eq!(barriers[0].headers[0].1, grown, "{barriers:?}");

    let body = t.ovf_file().io_handle();
    let _disarm = rbitcoin_store::io_handle::FaultGuard::handle(body);
    rbitcoin_store::io_handle::arm_fail_sync_after(body, 0, 1);
    assert!(t.unlink_creates_batch(&last_rows(PER - 4)).is_err());
}

/// `put_create_batch_append_with_spills` reports the exact key crossing
/// `256 -> 257`, and does not report it again on later extent appends.
/// `extent_tail_page_count` tracks linked tail pages past the contiguous run.
#[test]
fn put_create_batch_append_with_spills_and_extent_tail_count() {
    use rbitcoin_store::scripthash_pages::{ShHistoryStats, ShStatDelta};
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;

    let (_dir, t) = sh_tiny();
    let key = script_hash(&[0x51, 0x99]);
    let batch256: Vec<ScriptHashRecord> = (1..SH_MEGAKEY_MIN_FKS)
        .map(|i| rec(key, u64::from(i), 0))
        .collect();
    let (_, _, spilled0) = t.put_create_batch_append_with_spills(&batch256).unwrap();
    assert!(spilled0.is_empty(), "256 creates stay in Slab");

    let (_, _, spilled1) = t
        .put_create_batch_append_with_spills(&[rec(key, u64::from(SH_MEGAKEY_MIN_FKS), 0)])
        .unwrap();
    assert_eq!(spilled1, vec![key], "257th create spills to Extent");

    let (_, _, spilled2) = t
        .put_create_batch_append_with_spills(&[rec(key, u64::from(SH_MEGAKEY_MIN_FKS) + 1, 0)])
        .unwrap();
    assert!(spilled2.is_empty(), "already-Extent key is not re-reported");

    let rows: Vec<Fk> = (1..=u64::from(SH_MEGAKEY_MIN_FKS)).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: SH_MEGAKEY_MIN_FKS,
        funded_txo_count: SH_MEGAKEY_MIN_FKS,
        funded_txo_sum: i64::from(SH_MEGAKEY_MIN_FKS),
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history(&key, &rows, SH_MEGAKEY_MIN_FKS, &stats, None)
        .unwrap();
    assert_eq!(t.extent_tail_page_count(&key).unwrap(), 0);

    // Append enough wide-gap fks while allocating a second key's page
    // between spills so `key`'s new pages are linked tail pages (not glued).
    let spacer = script_hash(&[0x51, 0x98]);
    let mut next_fk = 10_000u64;
    let chunk = 500;
    let mut saw_tail = false;
    for i in 0..10 {
        let mut part = Vec::with_capacity(chunk);
        for _ in 0..chunk {
            next_fk += 1_000_000_000_000;
            part.push(Fk(next_fk));
        }
        let d = ShStatDelta {
            funded_txo_count: chunk as i64,
            funded_txo_sum: chunk as i64,
            spent_txo_count: 0,
            spent_txo_sum: 0,
        };
        t.append_history(&key, &part, chunk as u32, &d).unwrap();
        // Force a different key to take the next contiguous page on disk.
        let mut sk = spacer;
        sk[0] = i as u8;
        let srows: Vec<Fk> = (1..=u64::from(SH_MEGAKEY_MIN_FKS)).map(Fk).collect();
        t.install_history(&sk, &srows, SH_MEGAKEY_MIN_FKS, &stats, None)
            .unwrap();
        if t.extent_tail_page_count(&key).unwrap() >= 2 {
            saw_tail = true;
            break;
        }
    }
    assert!(saw_tail, "expected at least 2 linked tail pages");
}

#[test]
fn history_and_utxo_fault_hooks_and_page_read_counter() {
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;

    let (dir, t) = sh_tiny();
    let key = script_hash(&[0x62, 0x01]);
    let n = SH_MEGAKEY_MIN_FKS;
    let rows: Vec<Fk> = (1..=u64::from(n)).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n,
        funded_txo_count: n,
        funded_txo_sum: i64::from(n),
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history(&key, &rows, n, &stats, None).unwrap();

    // Page-read counter increments when reading the extent span and resets cleanly.
    reset_sh_body_page_reads();
    assert_eq!(sh_body_page_reads(), 0);
    let span = t.open_extent_span(&key).unwrap().expect("extent span");
    let _ = t.extent_span_page(&key, &span, 0).unwrap();
    assert!(sh_body_page_reads() > 0);
    reset_sh_body_page_reads();
    assert_eq!(sh_body_page_reads(), 0);

    #[cfg(debug_assertions)]
    {
        // fail_next_history_stats fails once then succeeds.
        fail_next_history_stats();
        assert!(t.history_stats(&key).is_err());
        assert_eq!(t.history_stats(&key).unwrap(), Some(stats));

        // fail_next_utxo_publish fails before updating the header checkpoint.
        let ckpt = utxo_install_ckpt(None, &[1], 1, 1, 1).unwrap();
        fail_next_utxo_publish();
        assert!(t.publish_reserved_utxo(&key, &ckpt, 0).is_err());
        assert_eq!(t.utxo_ckpt_height(&key).unwrap(), u32::MAX);

        // fail_next_utxo_stamp_clear fails after stamping and leaves dirty held.
        fail_next_utxo_stamp_clear();
        assert!(t.publish_reserved_utxo(&key, &ckpt, 0).is_err());
        assert_eq!(t.utxo_ckpt_height(&key).unwrap(), 1);
        assert!(dir.join(SH_DIRTY_NAME).exists());

        // fail_next_history_install_clear fails after publishing the new head.
        fail_next_history_install_clear();
        assert!(t.install_history(&key, &rows, n, &stats, None).is_err());
        assert!(dir.join(SH_DIRTY_NAME).exists());
    }
    let _ = dir;
}

#[test]
fn for_each_head_and_packed_extent_inspection() {
    let (_dir, t) = sh_tiny();

    // Pack one wide extent key into sorted_main shard 0.
    let packed_key = script_hash(&[0x63, 0x01]);
    let mut session = t.pack_shard_session(0).unwrap();
    let wide: Vec<u64> = (1..=300).map(|i| i * (1u64 << 49)).collect();
    for &fk in &wide {
        session.push_sorted_fk(packed_key, Fk(fk)).unwrap();
    }
    session.finish_key().unwrap();
    let pack = session.finish_pack().unwrap();
    t.publish_packed_shard(0, pack).unwrap();

    // Also add an ingest key and verify for_each_head visits it.
    let ingest_key = script_hash(&[0x63, 0x02]);
    put_create_batch(&t, [rec(ingest_key, 7, 0)]);
    let mut seen_ingest = false;
    t.for_each_head(|k, _val| {
        if k[..16] == ingest_key[..16] && k[16..] == [0u8; 16] {
            seen_ingest = true;
        }
        Ok(())
    })
    .unwrap();
    assert!(seen_ingest, "for_each_head must visit ingest keys");

    // Inspect packed extents in sorted_main.
    let mut packed_extents = Vec::new();
    t.for_each_packed_extent(|ext| {
        packed_extents.push(ext);
        Ok(())
    })
    .unwrap();
    assert_eq!(packed_extents.len(), 1);
    let ext = &packed_extents[0];
    assert!(t.same_packed_extent(&packed_key, ext).unwrap());
    assert!(!t.same_packed_extent(&ingest_key, ext).unwrap());
    assert!(
        !t.packed_page_is_history(ext).unwrap(),
        "ver=2 packed extent is not history"
    );

    // Promote the key to ver=3; head moves to a new page so same_packed_extent is false.
    let rows: Vec<Fk> = wide.iter().map(|&fk| Fk(fk)).collect();
    let stats = ShHistoryStats {
        tx_count: rows.len() as u32,
        funded_txo_count: rows.len() as u32,
        funded_txo_sum: rows.len() as i64,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history(&packed_key, &rows, rows.len() as u32, &stats, None)
        .unwrap();
    assert!(!t.same_packed_extent(&packed_key, ext).unwrap());
    assert!(!t.packed_page_is_history(ext).unwrap());
}

#[test]
fn utxo_reseed_ready_and_reserve_promoted_pack() {
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;

    let (_dir, t) = sh_tiny();
    let n = SH_MEGAKEY_MIN_FKS;

    // Sparse ver=3 key with no checkpoint is ready to reseed.
    let sparse_key = script_hash(&[0x64, 0x01]);
    let rows: Vec<Fk> = (1..=u64::from(n)).map(Fk).collect();
    let sparse_stats = ShHistoryStats {
        tx_count: n,
        funded_txo_count: 10,
        funded_txo_sum: 100,
        spent_txo_count: 5,
        spent_txo_sum: 50,
    };
    t.install_history(&sparse_key, &rows, n, &sparse_stats, None)
        .unwrap();
    assert!(t.utxo_reseed_ready(&sparse_key, 1024).unwrap());

    // Dense ver=3 key (live * 4 >= tx_count) is not ready to reseed.
    let dense_key = script_hash(&[0x64, 0x02]);
    let dense_stats = ShHistoryStats {
        tx_count: n,
        funded_txo_count: n,
        funded_txo_sum: i64::from(n),
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history(&dense_key, &rows, n, &dense_stats, None)
        .unwrap();
    assert!(!t.utxo_reseed_ready(&dense_key, 1024).unwrap());

    // Pre-ver=3 extent key promoted with reserve_promoted_pack + write_reserved_utxo.
    let promo_key = script_hash(&[0x64, 0x03]);
    let recs: Vec<_> = (1..=u64::from(n)).map(|i| rec(promo_key, i, 0)).collect();
    put_create_batch(&t, &recs);
    let live_fks = vec![2u64, 5, 9, 12];
    let slot = t
        .reserve_promoted_pack(&promo_key, &live_fks)
        .unwrap()
        .expect("4 live fks reserve a pack");
    t.write_reserved_utxo(&promo_key, &slot, &live_fks).unwrap();
    let ckpt = utxo_install_ckpt(Some(&slot), &live_fks, 12, 7, 12).unwrap();
    t.install_history(&promo_key, &rows, n, &sparse_stats, Some(&ckpt))
        .unwrap();

    assert_eq!(t.utxo_ckpt_height(&promo_key).unwrap(), 7);
    assert!(
        !t.utxo_reseed_ready(&promo_key, 1024).unwrap(),
        "already-checkpointed key is not ready to reseed"
    );
    let expected_fks: Vec<Fk> = live_fks.iter().copied().map(Fk).collect();
    assert_eq!(
        t.read_utxo_checkpoint(&promo_key).unwrap().fks,
        expected_fks
    );
}

#[test]
fn unlink_batch_error_does_not_retire_earlier_key_pack() {
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;

    let (_dir, t) = sh_tiny();
    let n = SH_MEGAKEY_MIN_FKS;
    let rows: Vec<Fk> = (1..=u64::from(n)).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n,
        funded_txo_count: n,
        funded_txo_sum: i64::from(n),
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };

    let key_a = script_hash(&[0x65, 0x01]);
    t.install_history(&key_a, &rows, n, &stats, None).unwrap();
    let live_a = vec![40u64, u64::from(n) - 1];
    t.replace_utxo_checkpoint(&key_a, &live_a, u64::from(n) - 1, 3, n - 1)
        .unwrap();

    let key_b = script_hash(&[0x65, 0x02]);
    t.install_history(&key_b, &rows, n, &stats, None).unwrap();

    // Key A trims the last page in place and would retire its pack; key B fails
    // as a non-suffix before finish_unlink_batch writes key A's tail.
    let drop_a = vec![Fk(u64::from(n) - 1), Fk(u64::from(n))];
    let delta_a = ShStatDelta {
        funded_txo_count: -2,
        funded_txo_sum: -(i64::from(n) - 1 + i64::from(n)),
        ..ShStatDelta::default()
    };
    let delta_b = ShStatDelta {
        funded_txo_count: -1,
        funded_txo_sum: -1,
        ..ShStatDelta::default()
    };
    let err = t
        .unlink_creates_batch_delta(&[
            (key_a, drop_a, delta_a, None),
            (key_b, vec![Fk(1)], delta_b, None),
        ])
        .expect_err("key B non-suffix must fail the batch");
    expect_corrupt(err, SH_HISTORY_UNLINK_NOT_SUFFIX);

    assert_eq!(
        t.tag_retired_utxo(1),
        0,
        "aborted unlink batch must not retire key A's checkpoint pack"
    );
    assert_eq!(
        t.read_utxo_checkpoint(&key_a).unwrap().fks,
        vec![Fk(40), Fk(u64::from(n) - 1)]
    );
}

#[test]
fn reclaim_skips_untagged_retired_slabs() {
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;

    let (dir, t) = sh_tiny();
    let key = script_hash(&[0x66, 0x01]);
    let n = SH_MEGAKEY_MIN_FKS;
    let rows: Vec<Fk> = (1..=u64::from(n)).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n,
        funded_txo_count: n,
        funded_txo_sum: i64::from(n),
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history(&key, &rows, n, &stats, None).unwrap();

    // Place a side-file checkpoint (257 fks), then replace it so the old slab
    // is queued with epoch = None.
    let first_fks: Vec<u64> = (1..=u64::from(SH_MEGAKEY_MIN_FKS)).collect();
    t.replace_utxo_checkpoint(&key, &first_fks, u64::from(n), 2, n)
        .unwrap();
    t.replace_utxo_checkpoint(&key, &[1], 1, 3, 1).unwrap();

    // Reclaim before tagging must leave the untagged slab live.
    t.reclaim_retired_utxo(|_| true).unwrap();
    let side = TableFile::open(
        dir.join(rbitcoin_store::scripthash::SH_UTXO_FILE),
        TableKind::ScriptHash,
    )
    .unwrap();
    assert_eq!(
        rbitcoin_store::scripthash::read_alloc_header(&side)
            .unwrap()
            .0
            .live_count,
        1,
        "untagged retired slab must not be reclaimed before tag_retired_utxo"
    );

    assert!(t.tag_retired_utxo(1) > 0);
    t.reclaim_retired_utxo(|_| true).unwrap();
    let side = TableFile::open(
        dir.join(rbitcoin_store::scripthash::SH_UTXO_FILE),
        TableKind::ScriptHash,
    )
    .unwrap();
    assert_eq!(
        rbitcoin_store::scripthash::read_alloc_header(&side)
            .unwrap()
            .0
            .live_count,
        0,
        "tagged retired slab must be freed once ready"
    );
}

#[test]
fn replace_utxo_checkpoint_abandons_reserved_slot_on_page_lookup_error() {
    let (dir, t) = sh_tiny();
    let key = script_hash(&[0x67, 0x01]);
    // Wide gaps force a multi-page ver=3 history extent so first != last_page.
    let rows: Vec<Fk> = (1..=600u64).map(|i| Fk(i * (1u64 << 49))).collect();
    let n = rows.len() as u32;
    let stats = ShHistoryStats {
        tx_count: n,
        funded_txo_count: n,
        funded_txo_sum: i64::from(n),
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history(&key, &rows, n, &stats, None).unwrap();

    let ShHeadValue::Extent { last_page } = t.head_value(&key).unwrap().unwrap() else {
        panic!("expected extent head");
    };
    let home = t.key_home(&key).unwrap();
    let body = t.body_for(&key, home);
    let mut last_buf = [0u8; SH_PAGE_SIZE];
    body.read_at(last_page, &mut last_buf).unwrap();
    let first = sh_page_first_off(sh_page_as_array(&last_buf).unwrap()).unwrap();
    assert!(
        first != 0 && first != last_page,
        "expected multi-page chain"
    );

    // Corrupt page 0's ULEB stream (unterminated varint bytes) so
    // utxo_page_word_for_fk fails on page 0 before publish_reserved_utxo runs.
    body.write_sector(first + 24, &[0x80; 24]).unwrap();
    body.flush().unwrap();

    let live_fks = vec![rows[0].0, rows[rows.len() - 1].0];
    let err = t
        .replace_utxo_checkpoint(&key, &live_fks, rows[rows.len() - 1].0, 5, n)
        .expect_err("corrupt page 0 must fail utxo_page_word_for_fk");
    assert!(matches!(err, StoreError::Corrupt(_)), "got {err:?}");
    assert_eq!(
        t.tag_retired_utxo(1),
        1,
        "reserved slot must be abandoned onto retired_utxo"
    );
    assert_eq!(
        t.utxo_ckpt_height(&key).unwrap(),
        u32::MAX,
        "checkpoint stamp must remain unchanged"
    );
    assert!(
        !dir.join(SH_DIRTY_NAME).exists(),
        "abandon must clear scripthash.dirty"
    );
}

#[test]
fn push_history_slot_and_install_history_batch_and_v3_upgrade_mark() {
    use rbitcoin_store::{sh_v3_upgrade_needed, HistoryInstallItem};
    let (dir, t) = sh_tiny();
    let k1 = script_hash(&[0x71, 0x01]);
    let k2 = script_hash(&[0x71, 0x02]);
    let rows1: Vec<Fk> = (1..=600u64).map(|i| Fk(i * (1u64 << 49))).collect();
    let n1 = rows1.len() as u32;
    let stats1 = ShHistoryStats {
        tx_count: n1,
        funded_txo_count: n1,
        funded_txo_sum: i64::from(n1) * 10,
        spent_txo_count: 5,
        spent_txo_sum: 50,
    };
    let side_pack = t.write_utxo_side_pack(&[rows1[0].0, rows1[10].0]).unwrap();
    let ckpt1 = UtxoInstallCkpt {
        pack8: side_pack.pack8,
        ckpt_fk: rows1[100].0,
        ckpt_height: 7,
        ckpt_rows: 101,
        ckpt_len: side_pack.ckpt_len,
    };

    // `push_history_slot` writes ver=3 + checkpoint directly into packed shard 0.
    let mut keys = [k1, k2];
    keys.sort();
    let mut session = t.pack_shard_session(0).unwrap();
    for k in keys {
        if k == k1 {
            session.push_sorted_fk(k, Fk(1)).unwrap();
        } else {
            session.push_sorted_fk(k, Fk(2)).unwrap();
        }
    }
    session.finish_key().unwrap();
    let pack = session.finish_pack().unwrap();
    t.publish_packed_shard(0, pack).unwrap();
    let mphf = rbitcoin_store::scripthash_mphf::MphfHead::open(
        rbitcoin_store::scripthash::sorted_main_shard_path(&dir, 0, t.head_shard_count().max(1)),
    )
    .unwrap();
    let slot1 = mphf.slot_for_key16(&k1[..16].try_into().unwrap()).unwrap();
    let mut session2 = t.pack_shard_session(0).unwrap();
    session2
        .push_history_slot(slot1, &rows1, n1, &stats1, Some(&ckpt1))
        .unwrap();
    let pack2 = session2.finish_pack().unwrap();
    t.publish_packed_shard(0, pack2).unwrap();
    assert_eq!(t.history_stats(&k1).unwrap(), Some(stats1));
    assert_eq!(t.utxo_ckpt_height(&k1).unwrap(), 7);
    assert!(t.history_stats(&k2).unwrap().is_none());

    // `install_history_batch` promotes multiple keys under one dirty sync barrier.
    let k3 = script_hash(&[0x71, 0x03]);
    let rows2: Vec<Fk> = (1..=300u64).map(Fk).collect();
    let n2 = rows2.len() as u32;
    let stats2 = ShHistoryStats {
        tx_count: n2,
        funded_txo_count: n2,
        funded_txo_sum: i64::from(n2) * 5,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history_batch(&[
        HistoryInstallItem {
            key: &k2,
            fks: &rows2,
            creates: n2,
            stats: &stats2,
            ckpt: None,
        },
        HistoryInstallItem {
            key: &k3,
            fks: &rows2,
            creates: n2,
            stats: &stats2,
            ckpt: None,
        },
    ])
    .unwrap();
    assert_eq!(t.history_stats(&k2).unwrap(), Some(stats2));
    assert_eq!(t.history_stats(&k3).unwrap(), Some(stats2));
    assert!(!dir.join(SH_DIRTY_NAME).exists());

    // `push_history_slot` checks `fks.len()` (257), not `creates` (256 creates + 1 spend is legal),
    // and rejects 256 rows.
    let rows_mixed: Vec<Fk> = (1..=257u64).map(Fk).collect();
    let stats_mixed = ShHistoryStats {
        tx_count: 257,
        funded_txo_count: 256,
        funded_txo_sum: 2560,
        spent_txo_count: 1,
        spent_txo_sum: 10,
    };
    let rows_256: Vec<Fk> = (1..=256u64).map(Fk).collect();
    let stats_256 = ShHistoryStats {
        tx_count: 256,
        funded_txo_count: 256,
        funded_txo_sum: 2560,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    {
        let mut s_mixed = t.pack_shard_session(0).unwrap();
        assert!(matches!(
            s_mixed.push_history_slot(0, &rows_256, 256, &stats_256, None),
            Err(StoreError::Corrupt(_))
        ));
        s_mixed
            .push_history_slot(0, &rows_mixed, 256, &stats_mixed, None)
            .unwrap();
    }

    // Duplicate key in `install_history_batch` fails without mutating anything.
    assert!(matches!(
        t.install_history_batch(&[
            HistoryInstallItem {
                key: &k2,
                fks: &rows2,
                creates: n2,
                stats: &stats2,
                ckpt: None,
            },
            HistoryInstallItem {
                key: &k2,
                fks: &rows2,
                creates: n2,
                stats: &stats2,
                ckpt: None,
            },
        ]),
        Err(StoreError::Corrupt(_))
    ));

    // A later item with a bad checkpoint is rejected in pre-flight validation
    // before staging, leaving `k4` unset and `scripthash.dirty` absent.
    let k4 = script_hash(&[0x71, 0x04]);
    let bad_ckpt = UtxoInstallCkpt {
        pack8: 0,
        ckpt_fk: rows2[0].0,
        ckpt_height: 1,
        ckpt_rows: 1,
        ckpt_len: 99,
    };
    let res = t.install_history_batch(&[
        HistoryInstallItem {
            key: &k4,
            fks: &rows2,
            creates: n2,
            stats: &stats2,
            ckpt: None,
        },
        HistoryInstallItem {
            key: &k3,
            fks: &rows2,
            creates: n2,
            stats: &stats2,
            ckpt: Some(&bad_ckpt),
        },
    ]);
    assert!(matches!(res, Err(StoreError::Corrupt(_))));
    assert_eq!(t.history_stats(&k4).unwrap(), None);
    assert!(!dir.join(SH_DIRTY_NAME).exists());
    t.install_history(&k4, &rows2, n2, &stats2, None).unwrap();
    assert_eq!(t.history_stats(&k4).unwrap(), Some(stats2));

    // `reinit_empty_for_cold_materialize` clears `scripthash.v3_upgrade`.
    rbitcoin_store::mark_sh_v3_upgrade(&dir).unwrap();
    assert!(sh_v3_upgrade_needed(&dir).unwrap());
    t.reinit_empty_for_cold_materialize().unwrap();
    assert!(!sh_v3_upgrade_needed(&dir).unwrap());
}

#[test]
fn v3_upgrade_marker_rules_and_sealed_ovf() {
    use rbitcoin_store::{clear_sh_v3_upgrade, sh_v3_upgrade_needed, SH_V3_UPGRADE_NAME};
    let (dir, t) = sh_tiny();
    let k = script_hash(&[0x71, 0x09]);
    let rows: Vec<Fk> = (1..=300u64).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: 300,
        funded_txo_count: 300,
        funded_txo_sum: 300,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    t.install_history(&k, &rows, 300, &stats, None).unwrap();

    // Schema 31 -> 32 rewrite marks `scripthash.v3_upgrade` when durable head exists.
    assert!(!sh_v3_upgrade_needed(&dir).unwrap());
    rbitcoin_store::store::open_layout_rewrite_current(&dir, 31).unwrap();
    assert!(sh_v3_upgrade_needed(&dir).unwrap());
    assert!(dir.join(SH_V3_UPGRADE_NAME).is_file());
    clear_sh_v3_upgrade(&dir).unwrap();
    assert!(!sh_v3_upgrade_needed(&dir).unwrap());

    // Sealed L0 head under `scripthash.ovf/000000` (with no `ingest` or `scripthash.head`)
    // counts as durable and sets the marker.
    let sealed_dir = tmp();
    std::fs::create_dir_all(sealed_dir.join("scripthash.ovf")).unwrap();
    std::fs::write(sealed_dir.join("scripthash.ovf/000000"), b"x").unwrap();
    rbitcoin_store::store::open_layout_rewrite_current(&sealed_dir, 31).unwrap();
    assert!(sh_v3_upgrade_needed(&sealed_dir).unwrap());

    // Only `scripthash.ovf/body` (no ingest, L0, L1, or head) does not set the marker.
    let body_only_dir = tmp();
    std::fs::create_dir_all(body_only_dir.join("scripthash.ovf")).unwrap();
    std::fs::write(body_only_dir.join("scripthash.ovf/body"), b"x").unwrap();
    rbitcoin_store::store::open_layout_rewrite_current(&body_only_dir, 31).unwrap();
    assert!(!sh_v3_upgrade_needed(&body_only_dir).unwrap());

    // Bad magic in `scripthash.v3_upgrade` fails loudly instead of silently skipping upgrade.
    std::fs::write(dir.join(SH_V3_UPGRADE_NAME), b"BADMAGIC").unwrap();
    assert!(matches!(
        sh_v3_upgrade_needed(&dir),
        Err(StoreError::Corrupt(_))
    ));
    clear_sh_v3_upgrade(&dir).unwrap();

    // Empty dir without durable SH index does not set the marker.
    let empty_dir = tmp();
    rbitcoin_store::store::open_layout_rewrite_current(&empty_dir, 31).unwrap();
    assert!(!sh_v3_upgrade_needed(&empty_dir).unwrap());
}

#[test]
fn sequential_output_and_active_spender_span_readers() {
    use rbitcoin_store::{InputParent, InputRecord, OutputRecord, Store, TxRecord};
    let dir = tmp();
    let store = Store::create_tiny(&dir).unwrap();
    let s1 = vec![0x51];
    let s2 = vec![0x52];
    let tx1_id = [1u8; 32];
    let tx2_id = [2u8; 32];
    let tx3_id = [3u8; 32];
    let tx1_fk = store
        .put_tx_full_batch_indexed(
            &[(
                TxRecord {
                    txid: tx1_id,
                    version: 1,
                    locktime: 0,
                    input_count: 1,
                    output_count: 2,
                },
                vec![InputRecord {
                    prev_txid: [0u8; 32],
                    parent: InputParent::Coinbase,
                    sequence: u32::MAX,
                    script_sig: vec![1],
                    witness: vec![],
                }],
                vec![
                    OutputRecord::unspent(1234, s1.clone()),
                    OutputRecord::unspent(5678, s2.clone()),
                ],
            )],
            true,
        )
        .unwrap()[0];
    let fks = store
        .put_tx_full_batch_indexed(
            &[
                (
                    TxRecord {
                        txid: tx2_id,
                        version: 1,
                        locktime: 0,
                        input_count: 1,
                        output_count: 1,
                    },
                    vec![InputRecord {
                        prev_txid: tx1_id,
                        parent: InputParent::Prevout {
                            create_fk: tx1_fk,
                            vout: 0,
                        },
                        sequence: u32::MAX,
                        script_sig: vec![2],
                        witness: vec![],
                    }],
                    vec![OutputRecord::unspent(1000, s1.clone())],
                ),
                (
                    TxRecord {
                        txid: tx3_id,
                        version: 1,
                        locktime: 0,
                        input_count: 1,
                        output_count: 1,
                    },
                    vec![InputRecord {
                        prev_txid: tx1_id,
                        parent: InputParent::Prevout {
                            create_fk: tx1_fk,
                            vout: 1,
                        },
                        sequence: u32::MAX,
                        script_sig: vec![3],
                        witness: vec![],
                    }],
                    vec![OutputRecord::unspent(5000, s2.clone())],
                ),
            ],
            true,
        )
        .unwrap();
    let (tx2_fk, tx3_fk) = (fks[0], fks[1]);
    store
        .strong_tx
        .set_strong_range(&rbitcoin_store::ClassCWrite::new(), tx1_fk, 3, tx3_fk)
        .unwrap();
    {
        let mut f = store.fence_write();
        f.extend(1, tx1_fk, 1);
        f.extend(2, tx2_fk, 1);
        f.extend(3, tx3_fk, 1);
    }
    // Sole spender in spend_pages/delta for tx1:0 -> tx2.
    store.put_spend_create(tx1_fk, 0, tx2_fk, 0).unwrap();
    // Multi spender for tx1:1 -> tx3 (confirmed) + tx2 (also recorded).
    store.put_spend_create(tx1_fk, 1, tx2_fk, 0).unwrap();
    store.put_spend_create(tx1_fk, 1, tx3_fk, 0).unwrap();

    let mut seen_outs = Vec::new();
    store
        .txs
        .for_each_outputs_in_fk_span(tx1_fk.0, tx3_fk.0, |fk, vout, val, script| {
            seen_outs.push((fk, vout, val, script.to_vec()));
            Ok(())
        })
        .unwrap();
    assert_eq!(seen_outs.len(), 4);
    assert_eq!(seen_outs[0], (tx1_fk, 0, 1234, s1.clone()));
    assert_eq!(seen_outs[1], (tx1_fk, 1, 5678, s2.clone()));

    let sp = store
        .read_active_spenders_in_fk_span(tx1_fk.0, tx3_fk.0, 2, tx3_fk.0)
        .unwrap();
    assert_eq!(sp[0][0], Some((tx2_fk, 2)));
    assert_eq!(sp[0][1], Some((tx2_fk, 2)));
    assert_eq!(sp[1][0], None);

    // Cutting off `last_fk` excludes tx2.
    let sp_cut = store
        .read_active_spenders_in_fk_span(tx1_fk.0, tx3_fk.0, 2, tx1_fk.0)
        .unwrap();
    assert_eq!(sp_cut[0][0], None);
    assert_eq!(sp_cut[0][1], None);

    // Discarding the index for rebuild must also clear `scripthash.v3_upgrade`
    // (covers schema 30 open marking before a dirty index is wiped).
    drop(store);
    rbitcoin_store::mark_sh_v3_upgrade(&dir).unwrap();
    rbitcoin_store::scripthash::mark_sh_rebuild(&dir).unwrap();
    assert!(rbitcoin_store::sh_v3_upgrade_needed(&dir).unwrap());
    let _reopened = Store::open_tiny(&dir).unwrap();
    assert!(!rbitcoin_store::sh_v3_upgrade_needed(&dir).unwrap());
}
