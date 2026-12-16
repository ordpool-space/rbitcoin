use rbitcoin_primitives::{Fk, TableKind};
use rbitcoin_store::error::StoreError;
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
    sh_page_as_array_mut, sh_page_pack_extent_last_fks, sh_page_set_extent,
    sh_page_set_extent_creates, SH_PAGE_EXTENT_STREAM_MAX, SH_PAGE_OFF_N_FKS,
};

fn tmp() -> rbitcoin_store::testutil::TempDir {
    rbitcoin_store::testutil::TempDir::labeled("sh").expect("temp dir")
}

pub(crate) fn push_chain(session: &mut ScriptHashBulkSession<'_>, key: [u8; 32], entries: &[Fk]) {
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

pub(crate) fn seal_session(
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

pub(crate) fn four_shard_dir_table(dir: &std::path::Path) -> ScriptHashTable {
    let body_dir = dir.join("scripthash.body");
    std::fs::create_dir_all(&body_dir).unwrap();
    let payload0 = payload_start(FILE_HEADER_LEN);
    for i in 0..4 {
        let f =
            TableFile::create(body_dir.join(format!("{i:02x}")), TableKind::ScriptHash).unwrap();
        f.ensure_capacity(payload0).unwrap();
        f.set_logical_len(payload0).unwrap();
        write_alloc_header(
            &f,
            &AllocState {
                live_count: 0,
                bump: payload0,
                free_head: [0; SH_MAX_CLASS as usize + 1],
                free_seq: 0,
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
        &ovf,
        &AllocState {
            live_count: 0,
            bump: payload0,
            free_head: [0; SH_MAX_CLASS as usize + 1],
            free_seq: 0,
        },
    )
    .unwrap();
    drop(ovf);
    ScriptHashTable::open_tiny(dir).unwrap()
}

pub(crate) fn sh_prefix_key(shard: u8, i: u8) -> [u8; 32] {
    let mut k = [0u8; 32];
    k[0] = shard << 6 | (i & 0x3f);
    k
}

#[test]
fn sh_body_create_grows_64k_not_slab() {
    {
        let dir = tmp();
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        let sh = script_hash(&[0x01]);
        put_create(&t, rec(sh, 1, 0));
        put_create(&t, rec(sh, 2, 0));
        t.flush().unwrap();
        drop(t);
        for e in std::fs::read_dir(dir.join("scripthash.body")).unwrap() {
            let p = e.unwrap().path();
            if !p.is_file() {
                continue;
            }
            let on_disk = std::fs::metadata(&p).unwrap().len();
            assert!(
                on_disk < 128 * 1024,
                "{} len {on_disk} must stay under 128 KiB after one slab",
                p.display()
            );
        }
        let ovf_len = std::fs::metadata(dir.join("scripthash.ovf").join("body"))
            .unwrap()
            .len();
        assert!(
            ovf_len < 128 * 1024,
            "ovf body {ovf_len} must stay under 128 KiB"
        );
    }
}

#[test]
fn sh_bodies_are_split() {
    {
        let dir = tmp();
        let t = four_shard_dir_table(&dir);
        assert_eq!(t.head_shard_count(), 4);
        assert_eq!(t.body_layout(), ShBodyLayout::Sharded);
        let k0 = sh_prefix_key(0, 0);
        let k2 = sh_prefix_key(2, 0);
        let ents: Vec<Fk> = (1..=8).map(Fk).collect();
        {
            let mut s = t.pack_shard_session(0).unwrap();
            push_chain(&mut s, k0, &ents);
            seal_session(&t, 0, s);
            let mut s = t.pack_shard_session(2).unwrap();
            push_chain(&mut s, k2, &ents);
            seal_session(&t, 2, s);
        }
        let payload0 = payload_start(FILE_HEADER_LEN);
        assert!(
            t.bodies[0].logical_len() > payload0,
            "shard 0 body must grow"
        );
        assert_eq!(
            t.bodies[1].logical_len(),
            payload0,
            "shard 1 body stays empty"
        );
        assert!(
            t.bodies[2].logical_len() > payload0,
            "shard 2 body must grow"
        );
        assert_eq!(t.bodies[3].logical_len(), payload0);
        let k_new = sh_prefix_key(1, 0);
        for i in 1..=8u64 {
            put_create(&t, rec(k_new, i, 0));
        }
        let ovf_len = t.ovf_body.as_ref().unwrap().logical_len();
        assert!(ovf_len > payload0, "ovf ingest slab must land in ovf/body");
        assert_eq!(
            t.bodies[1].logical_len(),
            payload0,
            "ingest must not grow a main shard body"
        );
        assert_eq!(t.entries(&k0).unwrap().len(), 8);
        assert_eq!(t.entries(&k2).unwrap().len(), 8);
        assert_eq!(t.entries(&k_new).unwrap().len(), 8);

        let file_dir = tmp();
        match shared_body_table(&file_dir) {
            Err(StoreError::Corrupt(m)) => assert_eq!(m, INDEX_REFUSE_SHARED_SH_BODY),
            Ok(_) => panic!("Shared file body must refuse ScriptHashTable::open"),
            Err(other) => panic!("expected INDEX_REFUSE_SHARED_SH_BODY, got {other}"),
        }
    }
}

#[test]
fn sh_body_orientation() {
    let file_dir = tmp();
    TableFile::create(file_dir.join("scripthash.body"), TableKind::ScriptHash).unwrap();
    match detect_sh_body_layout(&file_dir, ShFiles::CREATES) {
        Err(StoreError::Corrupt(m)) => assert_eq!(m, INDEX_REFUSE_SHARED_SH_BODY),
        other => panic!("Shared file body must refuse, got {other:?}"),
    }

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
        detect_sh_body_layout(&dir_dir, ShFiles::CREATES).unwrap(),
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
    match detect_sh_body_layout(&mixed, ShFiles::CREATES) {
        Err(StoreError::Corrupt(m)) => assert_eq!(m, INDEX_REFUSE_SHARED_SH_BODY),
        other => panic!("mixed file body must refuse Shared, got {other:?}"),
    }

    let no_ovf = tmp();
    std::fs::create_dir_all(no_ovf.join("scripthash.body")).unwrap();
    match detect_sh_body_layout(&no_ovf, ShFiles::CREATES) {
        Err(StoreError::Layout(m)) => {
            assert!(m.contains("scripthash*"), "{m}");
        }
        other => panic!("expected Layout, got {other:?}"),
    }
    let created = tmp();
    let _t = ScriptHashTable::create_tiny(&created).unwrap();
    assert_eq!(
        detect_sh_body_layout(&created, ShFiles::CREATES).unwrap(),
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

#[test]
fn ingest_syncs_the_body_before_the_alloc_header() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0xc1]);
    let before = read_alloc_header(t.ovf_file()).unwrap().0.live_count;
    rbitcoin_store::io_handle::arm_fail_sync(t.ovf_file().io_handle(), 1);
    let err = t.put_create_batch_append(&[rec(sh, 1, 0)]).unwrap_err();
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    drop(t);
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    let live = read_alloc_header(t.ovf_file()).unwrap().0.live_count;
    assert_eq!(live, before, "alloc header moved before the body sync");
    assert!(t.head_value(&sh).unwrap().is_none());
}

#[test]
fn ingest_syncs_the_alloc_header_before_the_head() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0xc2]);
    rbitcoin_store::io_handle::arm_fail_sync_after(t.ovf_file().io_handle(), 1, 1);
    let err = t.put_create_batch_append(&[rec(sh, 1, 0)]).unwrap_err();
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    drop(t);
    assert!(
        sh_dirty_marked(&dir),
        "a failed commit keeps scripthash.dirty for a rebuild"
    );
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert!(
        t.head_value(&sh).unwrap().is_none(),
        "ingest head must wait for the alloc-header sync"
    );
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

/// A class change frees the old slab only after the head that named it moved.
#[test]
fn ingest_keeps_a_replaced_slab_until_its_head_moves() {
    for skip in 0..2 {
        let dir = tmp();
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        let sh = script_hash(&[0xc5]);
        assert_eq!(put_create_batch(&t, [rec(sh, 1, 0), rec(sh, 2, 0)]), 2);
        t.flush().unwrap();
        let old = t.head_value(&sh).unwrap().unwrap();
        let handle = t.ovf_file().io_handle();
        rbitcoin_store::io_handle::arm_fail_sync_after(handle, skip, 1);
        let err = t
            .put_create_batch_append(&[rec(sh, 3, 0), rec(sh, 4, 0)])
            .unwrap_err();
        rbitcoin_store::io_handle::disarm_sync(handle);
        assert!(matches!(err, StoreError::Io { .. }), "{err}");
        drop(t);
        let t = ScriptHashTable::open_tiny(&dir).unwrap();
        assert_eq!(t.head_value(&sh).unwrap(), Some(old));
        match t.entries(&sh) {
            Ok(_) => assert_eq!(create_fks(&t, &sh), vec![1, 2], "sync {skip}"),
            Err(e) => panic!("sync {skip}: the head names a slab the free list overwrote: {e}"),
        }
    }
}

/// The replaced slab is not linked into the free list until the ingest head
/// that stops naming it is synced. That sync is `insert_many`'s own, inside
/// the head upserts; the free step adds none for an ingest key.
#[test]
fn ingest_frees_a_replaced_slab_after_the_ingest_head_sync() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0xc6]);
    assert_eq!(put_create_batch(&t, [rec(sh, 1, 0), rec(sh, 2, 0)]), 2);
    t.flush().unwrap();
    let off = slab_at(&t.head_value(&sh).unwrap().unwrap());
    let before = word_at(t.ovf_file(), off);
    let handle = t.ingest.lock().unwrap().as_ref().unwrap().file.io_handle();
    rbitcoin_store::io_handle::arm_fail_sync(handle, 1);
    let err = t
        .put_create_batch_append(&[rec(sh, 3, 0), rec(sh, 4, 0)])
        .unwrap_err();
    rbitcoin_store::io_handle::disarm_sync(handle);
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    assert_eq!(
        word_at(t.ovf_file(), off),
        before,
        "old slab linked before its head moved"
    );
    let state = read_alloc_header(t.ovf_file()).unwrap().0;
    assert!(!state.free_head.contains(&off), "header names the old slab");
}

/// The free-list link is synced before the header that names it.
#[test]
fn ingest_syncs_a_freed_link_before_the_header_names_it() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0xca]);
    assert_eq!(put_create_batch(&t, [rec(sh, 1, 0), rec(sh, 2, 0)]), 2);
    t.flush().unwrap();
    let off = slab_at(&t.head_value(&sh).unwrap().unwrap());
    let handle = t.ovf_file().io_handle();
    // Payload and header barriers pass; the third body sync follows the link.
    rbitcoin_store::io_handle::arm_fail_sync_after(handle, 2, 1);
    let out = t.put_create_batch_append(&[rec(sh, 3, 0), rec(sh, 4, 0)]);
    rbitcoin_store::io_handle::disarm_sync(handle);
    let state = read_alloc_header(t.ovf_file()).unwrap().0;
    assert!(
        !state.free_head.contains(&off),
        "header names a link before its sync: {out:?}"
    );
    assert!(matches!(out, Err(StoreError::Io { .. })), "{out:?}");
    assert_eq!(create_fks(&t, &sh), vec![1, 2, 3, 4]);
}

/// The header written after a free is synced before the mark drops. The
/// three body syncs before it are the payloads, the pre-free header, and
/// the free-list link.
#[cfg(debug_assertions)]
#[test]
fn a_freed_slab_syncs_its_alloc_header_before_the_mark_drops() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0xcb]);
    assert_eq!(put_create_batch(&t, [rec(sh, 1, 0), rec(sh, 2, 0)]), 2);
    t.flush().unwrap();
    assert!(!dir.join(SH_DIRTY_NAME).exists());
    let handle = t.ovf_file().io_handle();
    rbitcoin_store::io_handle::arm_fail_sync_after(handle, 3, 1);
    let out = t.put_create_batch_append(&[rec(sh, 3, 0), rec(sh, 4, 0)]);
    rbitcoin_store::io_handle::disarm_sync(handle);
    assert!(
        matches!(out, Err(StoreError::Io { .. })),
        "the post-free header sync did not run: {out:?}"
    );
    assert!(
        dir.join(SH_DIRTY_NAME).exists(),
        "the mark dropped before the freed slab's header synced"
    );
}

/// Same on a packed main key: the main head is a bare pwrite, so the free
/// waits for that file's sync.
#[test]
fn ingest_frees_a_main_slab_after_the_main_head_sync() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0xc9]);
    let si = t.shard_index(&sh);
    let mut session = t.pack_shard_session(si).unwrap();
    push_chain(&mut session, sh, &[Fk(1), Fk(2)]);
    seal_session(&t, si, session);
    t.flush().unwrap();
    let off = slab_at(&t.head_value(&sh).unwrap().unwrap());
    let body = t.shard_body(si);
    let before = word_at(body, off);
    let handle = {
        let g = t.sorted_main[si].read().unwrap();
        rbitcoin_store::io_handle::IoHandle::from_file(&g.as_ref().unwrap().val_file)
    };
    rbitcoin_store::io_handle::arm_fail_sync(handle, 1);
    let out = t.put_create_batch_append(&[rec(sh, 3, 0), rec(sh, 4, 0), rec(sh, 5, 0)]);
    rbitcoin_store::io_handle::disarm_sync(handle);
    assert_eq!(
        word_at(body, off),
        before,
        "old slab linked before main synced: {out:?}"
    );
    assert!(matches!(out, Err(StoreError::Io { .. })), "{out:?}");
    let state = read_alloc_header(body).unwrap().0;
    assert!(!state.free_head.contains(&off), "header names the old slab");
}

/// A same-class update still syncs the main head before the mark drops.
/// Two foreign keys and a third share one slab class, so nothing is freed.
#[cfg(debug_assertions)]
#[test]
fn a_same_class_append_syncs_the_main_head_before_the_mark_drops() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0xc8]);
    let si = t.shard_index(&sh);
    let mut session = t.pack_shard_session(si).unwrap();
    push_chain(&mut session, sh, &[Fk(1), Fk(2)]);
    seal_session(&t, si, session);
    t.flush().unwrap();
    assert!(!dir.join(SH_DIRTY_NAME).exists());
    let handle = {
        let g = t.sorted_main[si].read().unwrap();
        rbitcoin_store::io_handle::IoHandle::from_file(&g.as_ref().unwrap().val_file)
    };
    rbitcoin_store::io_handle::arm_fail_sync(handle, 1);
    let out = t.put_create_batch_append(&[rec(sh, 3, 0)]);
    rbitcoin_store::io_handle::disarm_sync(handle);
    assert!(
        matches!(out, Err(StoreError::Io { .. })),
        "the main head sync did not run: {out:?}"
    );
    assert!(
        dir.join(SH_DIRTY_NAME).exists(),
        "a same-class append dropped the mark before the main head synced"
    );
}

/// A slab key on a sealed overflow file (L0, or L1 after compaction) is freed
/// only after that head file is synced.
#[test]
fn ingest_frees_a_sealed_ovf_slab_after_the_sealed_head_sync() {
    for l1 in [false, true] {
        let dir = tmp();
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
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
        assert!(
            t.ingest.lock().unwrap().is_none(),
            "fillers did not seal ingest"
        );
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
            assert!(t.ovf_l1.lock().unwrap().is_some(), "no L1 after compaction");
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
        rbitcoin_store::io_handle::disarm_sync(handle);
        assert_eq!(
            word_at(t.ovf_file(), off),
            before,
            "l1={l1}: old slab linked before its sealed head synced: {out:?}"
        );
        assert!(
            matches!(out, Err(StoreError::Io { .. })),
            "l1={l1}: {out:?}"
        );
    }
}

/// A class change whose batch seals the ingest on its last insert still frees
/// the old slab: the sealed file was synced when it was written.
#[test]
fn ingest_frees_a_replaced_slab_when_the_batch_seals_ingest() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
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
    assert!(
        t.ingest.lock().unwrap().is_none(),
        "the batch did not seal ingest"
    );
    assert!(out.is_ok(), "{out:?}");
    assert_eq!(create_fks(&t, &a), vec![1, 2, 3, 4]);
    assert_eq!(create_fks(&t, &b), vec![9000]);
    let free = read_alloc_header(t.ovf_file()).unwrap().0.free_head;
    assert_eq!(free[0], old, "the replaced slab was not freed");
}

/// A popped free slab is written only after a durable header stops naming it.
#[test]
fn ingest_never_leaves_a_free_head_on_a_written_slab() {
    for skip in 0..3 {
        let dir = tmp();
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        let a = script_hash(&[0xc7]);
        let b = script_hash(&[0xc8]);
        assert_eq!(put_create_batch(&t, [rec(a, 1, 0), rec(a, 2, 0)]), 2);
        let freed = slab_at(&t.head_value(&a).unwrap().unwrap());
        assert_eq!(put_create_batch(&t, [rec(a, 3, 0), rec(a, 4, 0)]), 2);
        t.flush().unwrap();
        let free = read_alloc_header(t.ovf_file()).unwrap().0.free_head;
        assert_eq!(free[0], freed, "class change did not free the old slab");
        let link = word_at(t.ovf_file(), freed);
        let handle = t.ovf_file().io_handle();
        rbitcoin_store::io_handle::arm_fail_sync_after(handle, skip, 1);
        let err = t
            .put_create_batch_append(&[rec(b, 10, 0), rec(b, 11, 0)])
            .unwrap_err();
        rbitcoin_store::io_handle::disarm_sync(handle);
        assert!(matches!(err, StoreError::Io { .. }), "{err}");
        drop(t);
        let t = ScriptHashTable::open_tiny(&dir).unwrap();
        let free = read_alloc_header(t.ovf_file()).unwrap().0.free_head;
        // Until the header barrier passed (the first two syncs), the reused
        // slab still holds its link.
        if free[0] == freed || skip < 2 {
            assert_eq!(
                word_at(t.ovf_file(), freed)[..8],
                link[..8],
                "sync {skip}: a payload landed on a free slab the durable header names"
            );
        }
        assert!(t.head_value(&b).unwrap().is_none());
        assert_eq!(create_fks(&t, &a), vec![1, 2, 3, 4]);
    }
}

#[test]
fn last_create_fk_on_rejects_a_slab_whose_used_lies() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0xc3]);
    assert_eq!(put_create_batch(&t, [rec(sh, 1, 0), rec(sh, 2, 0)]), 2);
    let val = t.head_value(&sh).unwrap().unwrap();
    let ShHeadValue::Slab { off, used, .. } = val else {
        panic!("two creates must be a slab, got {val:?}");
    };
    assert_eq!(used, 2);
    let body = t.body_for(&sh, t.key_home(&sh).unwrap());
    body.write_at(off, &1u16.to_le_bytes()).unwrap();
    let err = t.last_create_fk_on(body, &val).unwrap_err();
    match err {
        StoreError::Corrupt(msg) => assert!(msg.contains("used"), "{msg}"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn open_refuses_pack8_paged_mode_10_on_ingest() {
    let dir = tmp();
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        put_create(&t, rec([0x11u8; 32], 1, 0));
    }
    let ingest = dir.join("scripthash.ovf").join("ingest");
    plant_pack8_mode10(&ingest);
    match ScriptHashTable::open_tiny(&dir) {
        Err(StoreError::Corrupt(m)) => {
            assert_eq!(m, rbitcoin_store::scripthash_layout::INDEX_REFUSE_PAGED_SH);
        }
        Ok(_) => panic!("Paged pack8 must refuse ScriptHashTable::open"),
        Err(other) => panic!("expected INDEX_REFUSE_PAGED_SH, got {other}"),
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

#[test]
fn script_hash_record_helpers_and_table_flush_open() {
    let e = Fk(9);
    let r = ScriptHashRecord::from_fk([1u8; 32], e);
    assert_eq!(r.create_tx_fk, e);
    assert!(!r.is_tombstone());
    let tomb = ScriptHashRecord::from_fk([2u8; 32], Fk::NULL);
    assert!(tomb.is_tombstone());
    let _ = script_hash(&[0x00, 0x14]);

    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x99]);
    put_create(&t, rec(sh, 1, 0));
    let _ = put_create_batch(&t, &[] as &[ScriptHashRecord]);
    assert_eq!(t.entry_count(), 1);
    t.flush().unwrap();
    t.flush_async().unwrap();
    drop(t);
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(t.entries(&sh).unwrap().len(), 1);
    let mut n = 0u32;
    t.for_each_live_create(|_fk| {
        n += 1;
    })
    .unwrap();
    assert_eq!(n, 1);
    assert!(t.entries(&[0u8; 32]).unwrap().is_empty());
    assert!(t.head_value(&[0u8; 32]).unwrap().is_none());
}

#[test]
fn scripthash_thin_roundtrip() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x51]);
    put_create(&t, rec(sh, 3, 0));
    let entries = t.entries(&sh).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].1.create_tx_fk, Fk(3));
    put_create(&t, rec(sh, 3, 0));
    assert_eq!(t.entries(&sh).unwrap().len(), 1);
    put_create(&t, rec(sh, 4, 1));
    assert_eq!(t.entries(&sh).unwrap().len(), 2);
    assert!(t.unlink_create(&sh, Fk(4), 1).unwrap());
    assert_eq!(t.entries(&sh).unwrap().len(), 1);
    assert!(!t.unlink_create(&[0u8; 32], Fk(1), 0).unwrap());
    assert!(!t.unlink_create(&sh, Fk(99), 0).unwrap());
    assert!(t.unlink_create(&sh, Fk(3), 0).unwrap());
    assert!(t.entries(&sh).unwrap().is_empty());
}

#[test]
fn incremental_absent_lands_on_ingest() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x51]);
    put_create(&t, rec(sh, 3, 0));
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
    assert!(
        !dir.join("scripthash.head").exists(),
        "create must not plant a live OA at scripthash.head"
    );
    t.flush().unwrap();
    drop(t);
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(t.entries(&sh).unwrap().len(), 1);
    assert!(!dir.join("scripthash.head").exists());
}

#[test]
fn put_create_uses_slabs_then_pages() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x15]);
    for i in 1..=5u64 {
        put_create(&t, rec(sh, i, 0));
    }
    match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Slab { class, used, off } => {
            assert_eq!(class, 1, "5 fks with slack → class 1 (64 B, cap 8)");
            assert_eq!(used, 5);
            assert!(off >= 4096);
        }
        other => panic!("expected class-1 slab, got {other:?}"),
    }
    assert_eq!(t.entries(&sh).unwrap().len(), 5);
    for i in 6..=9u64 {
        put_create(&t, rec(sh, i, 0));
    }
    match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Slab { class, used, .. } => {
            assert_eq!(class, 2, "9th fk grows class 1 → 2");
            assert_eq!(used, 9);
        }
        other => panic!("expected class-2 slab, got {other:?}"),
    }
    assert_eq!(
        put_create_batch(&t, [rec(sh, 9, 0), rec(sh, 5, 0)]),
        0,
        "fk ≤ max is a skip"
    );
    let rest: Vec<_> = (10..=257u64).map(|i| rec(sh, i, 0)).collect();
    assert_eq!(put_create_batch(&t, rest), 248);
    match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => {
            assert!(last_page > 0);
        }
        other => panic!("expected page chain at 257, got {other:?}"),
    }
    assert_eq!(t.entries(&sh).unwrap().len(), 257);
    assert!(t.create_fks(&sh).unwrap().contains(&Fk(257)));
    assert!(!t.create_fks(&sh).unwrap().contains(&Fk(258)));
}

#[test]
fn promote_ladder_inline_to_paged() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x52]);
    for i in 1..=5u64 {
        put_create(&t, rec(sh, i, i as u32));
    }
    assert_eq!(t.entries(&sh).unwrap().len(), 5);
    let v = t.head_value(&sh).unwrap().unwrap();
    match v {
        ShHeadValue::Slab { class, used, off } => {
            assert_eq!(class, 1);
            assert_eq!(used, 5);
            assert!(off > 0);
        }
        other => panic!("expected slab, got {other:?}"),
    }
    assert_eq!(t.entry_count(), 5);
}

#[test]
fn put_create_batch_many_uses_pages() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x53]);
    let recs: Vec<_> = (0..100u32).map(|v| rec(sh, u64::from(v) + 1, v)).collect();
    let n = put_create_batch(&t, recs);
    assert_eq!(n, 100);
    let v = t.head_value(&sh).unwrap().unwrap();
    match v {
        ShHeadValue::Slab { class, used, off } => {
            assert_eq!(class, 5, "100 fks → class 5 (cap 128)");
            assert_eq!(used, 100);
            assert!(off > 0);
        }
        other => panic!("expected slab, got {other:?}"),
    }
    assert_eq!(t.entries(&sh).unwrap().len(), 100);
}

#[test]
fn create_count_inline_slab_and_extent_stamp() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh1 = script_hash(&[0x01]);
    put_create(&t, rec(sh1, 1, 0));
    assert_eq!(t.create_count(&sh1).unwrap(), 1);

    let sh2 = script_hash(&[0x02]);
    for i in 1..=5u64 {
        put_create(&t, rec(sh2, i, 0));
    }
    assert_eq!(t.create_count(&sh2).unwrap(), 5);

    let sh3 = script_hash(&[0x03]);
    let recs: Vec<_> = (1..=300u64).map(|i| rec(sh3, i, 0)).collect();
    assert_eq!(put_create_batch(&t, recs), 300);
    match t.head_value(&sh3).unwrap().unwrap() {
        ShHeadValue::Extent { .. } => {}
        other => panic!("expected extent, got {other:?}"),
    }
    assert_eq!(t.create_count(&sh3).unwrap(), 300);
    let ShHeadValue::Extent { last_page } = t.head_value(&sh3).unwrap().unwrap() else {
        panic!("extent");
    };
    let home = t.key_home(&sh3).unwrap();
    let body = t.body_for(&sh3, home);
    let mut page = [0u8; SH_PAGE_SIZE];
    body.read_at(last_page, &mut page).unwrap();
    rbitcoin_store::scripthash_pages::sh_page_set_extent_creates(&mut page, 0);
    body.write_at(last_page, &page).unwrap();
    assert_eq!(t.create_count(&sh3).unwrap(), 300);
    put_create(&t, rec(sh3, 301, 0));
    assert_eq!(t.entries(&sh3).unwrap().len(), 301);
    assert_eq!(t.create_count(&sh3).unwrap(), 301);
    let ShHeadValue::Extent { last_page } = t.head_value(&sh3).unwrap().unwrap() else {
        panic!("extent");
    };
    body.read_at(last_page, &mut page).unwrap();
    assert_eq!(
        rbitcoin_store::scripthash_pages::sh_page_extent_creates(&page),
        301,
        "append after a zero stamp must recount and restamp"
    );
}

#[test]
fn put_create_batch_chains() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x51]);
    let recs: Vec<_> = (0..3u32).map(|v| rec(sh, u64::from(v) + 1, v)).collect();
    let n = put_create_batch(&t, &recs);
    assert_eq!(n, 3);
    assert_eq!(t.entries(&sh).unwrap().len(), 3);
    let n2 = put_create_batch(&t, &recs);
    assert_eq!(n2, 0);
    assert_eq!(t.entries(&sh).unwrap().len(), 3);
}

/// Re-queued lower/equal FKs are skipped; only higher append. Multi-page max
/// from last page only (sorted chain).
#[test]
fn put_create_batch_skips_leq_max_appends_higher() {
    use rbitcoin_store::scripthash_pages::SH_PAGE_STREAM_MAX;
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0xab]);
    // Fill past one delta page so last page holds the max.
    let n = SH_PAGE_STREAM_MAX + 5;
    let first: Vec<_> = (1..=n as u64).map(|i| rec(sh, i, 0)).collect();
    assert_eq!(put_create_batch(&t, first), n);
    assert_eq!(t.entries(&sh).unwrap().len(), n);
    let val = t.head_value(&sh).unwrap().unwrap();
    let home = t.key_home(&sh).unwrap();
    let max = t
        .last_create_fk_on(t.body_for(&sh, home), &val)
        .unwrap()
        .unwrap();
    assert_eq!(max, Fk(n as u64));

    // Mix re-queued older FKs with new higher ones.
    let batch = vec![
        rec(sh, 1, 0),
        rec(sh, n as u64 / 2, 0),
        rec(sh, n as u64, 0),
        rec(sh, n as u64 + 1, 0),
        rec(sh, n as u64 + 3, 0),
        rec(sh, n as u64 + 2, 0), // unsorted in batch
    ];
    let written = put_create_batch(&t, batch);
    assert_eq!(written, 3, "only fks > max must be written");
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), n + 3);
    for (i, (_, e)) in got.iter().enumerate() {
        assert_eq!(e.create_tx_fk.0, (i as u64) + 1);
    }
    assert_eq!(put_create_batch(&t, [rec(sh, 1, 0), rec(sh, 2, 0)]), 0);
}

#[test]
fn append_second_batch_locates_head_from_disk() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x51]);
    let (n, _) = t.put_create_batch_append(&[rec(sh, 1, 0)]).unwrap();
    assert_eq!(n, 1);
    let (n2, _) = t.put_create_batch_append(&[rec(sh, 2, 0)]).unwrap();
    assert_eq!(n2, 1);
    let fks: Vec<_> = t
        .entries(&sh)
        .unwrap()
        .into_iter()
        .map(|(_, r)| r.create_tx_fk)
        .collect();
    assert_eq!(fks, vec![Fk(1), Fk(2)]);
}

#[test]
fn append_after_zero_live_count_keeps_sealed_home() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x7e]);
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &[Fk(1)]);
    seal_session(&t, 0, session);
    assert!(matches!(t.key_home(&sh).unwrap(), KeyHome::Main));
    t.test_zero_live_count_keep_head().unwrap();
    assert_eq!(t.entry_count(), 0);
    assert!(!t.head_is_empty());
    put_create(&t, rec(sh, 2, 0));
    assert!(
        matches!(t.key_home(&sh).unwrap(), KeyHome::Main),
        "crash mid-finish (live_count=0, heads occupied) must still probe sealed main"
    );
    let fks: Vec<_> = t
        .entries(&sh)
        .unwrap()
        .into_iter()
        .map(|(_, r)| r.create_tx_fk)
        .collect();
    assert!(
        fks.contains(&Fk(1)) && fks.contains(&Fk(2)),
        "append must not dual-home ingest over sealed rows: {fks:?}"
    );
}

#[test]
fn page_append_preserves_prefix_and_order() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x7a]);
    let first: Vec<_> = (1..=5u32).map(|v| rec(sh, u64::from(v), v)).collect();
    let (n, _) = t.put_create_batch_append(&first).unwrap();
    assert_eq!(n, 5);
    let first_off = match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Slab { class, used, off } => {
            assert_eq!(class, 1);
            assert_eq!(used, 5);
            off
        }
        other => panic!("expected slab, got {other:?}"),
    };
    let more: Vec<_> = (6..=7u32).map(|v| rec(sh, u64::from(v), v)).collect();
    let (n2, _) = t.put_create_batch_append(&more).unwrap();
    assert_eq!(n2, 2);
    match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Slab { class, used, off } => {
            assert_eq!(off, first_off, "in-class append must reuse slab off");
            assert_eq!(class, 1);
            assert_eq!(used, 7);
        }
        other => panic!("expected slab, got {other:?}"),
    }
    let ents = t.entries(&sh).unwrap();
    assert_eq!(ents.len(), 7);
    for (i, (_, e)) in ents.iter().enumerate() {
        assert_eq!(e.create_tx_fk, Fk(i as u64 + 1));
    }
    // Grow to megakey pages (≥257 FKs).
    let sh2 = script_hash(&[0x7b]);
    let many: Vec<_> = (1..=600u32).map(|v| rec(sh2, u64::from(v), v)).collect();
    let (nm, _) = t.put_create_batch_append(&many).unwrap();
    assert_eq!(nm, 600);
    match t.head_value(&sh2).unwrap().unwrap() {
        ShHeadValue::Extent { .. } => {}
        other => panic!("expected extent megakey, got {other:?}"),
    }
    assert_eq!(t.entries(&sh2).unwrap().len(), 600);
}

#[test]
fn extent_span_over_cap_still_unlinks() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x7c]);
    let many: Vec<_> = (1..=600u32).map(|v| rec(sh, u64::from(v), v)).collect();
    let (nm, _) = t.put_create_batch_append(&many).unwrap();
    assert_eq!(nm, 600);
    let last_page = match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => last_page,
        other => panic!("expected extent megakey, got {other:?}"),
    };

    let mut page = [0u8; SH_PAGE_SIZE];
    t.ovf_file().read_at(last_page, &mut page).unwrap();
    let arr = sh_page_as_array_mut(&mut page).unwrap();
    let (base, n) = sh_page_extent(arr).unwrap().expect("ver=2 last page");
    let over = (64 * 1024 * 1024 / SH_PAGE_SIZE as u64) as u32 + 1;
    assert!(over > n, "stamp must exceed the real page count {n}");
    sh_page_set_extent(arr, base, over).unwrap();
    t.ovf_file().write_at(last_page, &page).unwrap();

    assert_eq!(t.entries(&sh).unwrap().len(), 600);
    assert!(t.unlink_create(&sh, Fk(600), 600).unwrap());
    assert_eq!(t.entries(&sh).unwrap().len(), 599);
}

#[test]
fn unlink_demotes_paged_to_inline() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x54]);
    for i in 1..=3u64 {
        put_create(&t, rec(sh, i, i as u32));
    }
    assert!(matches!(
        t.head_value(&sh).unwrap().unwrap(),
        ShHeadValue::Slab { .. }
    ));
    t.unlink_create(&sh, Fk(2), 2).unwrap();
    match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Slab { used, .. } => assert_eq!(used, 2),
        other => panic!("expected 2-fk slab, got {other:?}"),
    }
}

#[test]
fn ingest_oa_slots_mainnet_is_2_25() {
    assert_eq!(HeadScale::Mainnet.ingest_oa_slots(), 1 << 25);
    assert_eq!(SH_HEAD_VALUE_LEN, 8);
    assert_eq!(rbitcoin_store::scripthash_layout::SH_HEAD_SLOT_SIZE, 24);
}

#[test]
fn create_does_not_write_oa_stub() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    assert_eq!(t.head_shard_count(), 1);
    drop(t);
    assert!(
        !dir.join("scripthash.head.oa_stub").exists(),
        "create must not write leftover sharded OA stub"
    );
    std::fs::create_dir_all(dir.join("scripthash.head.oa_stub")).unwrap();
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert!(
        !dir.join("scripthash.head.oa_stub").exists(),
        "open must unlink leftover oa_stub"
    );
    assert_eq!(t.head_shard_count(), 1);
}

#[test]
fn leftover_live_oa_main_open_discards_head() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x01]);
    put_create(&t, rec(sh, 1, 0));
    t.flush().unwrap();
    drop(t);
    std::fs::write(dir.join("scripthash.head"), b"leftover-oa").unwrap();
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(t.entries(&sh).unwrap().len(), 1);
    assert!(!dir.join("scripthash.head").exists());
}

#[test]
fn leftover_oa_overflow_seg_open_discards_seg() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x02]);
    put_create(&t, rec(sh, 1, 0));
    t.flush().unwrap();
    drop(t);
    let ovf = dir.join("scripthash.ovf");
    std::fs::create_dir_all(&ovf).unwrap();
    std::fs::write(ovf.join("000000"), b"not-shsr").unwrap();
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(t.entries(&sh).unwrap().len(), 1);
    assert!(!ovf.join("000000").exists());
}

/// A sealed segment this open cannot read stays on disk. Open fails.
#[cfg(unix)]
#[test]
fn leftover_oa_unreadable_shsr_segment_stays() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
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

/// Deleting a lower non-`SHSR` name must not make the next seal reuse the
/// id of a higher sealed segment.
#[test]
fn leftover_oa_hole_does_not_reuse_sealed_segment_id() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    drop(t);
    let ovf = dir.join("scripthash.ovf");
    std::fs::write(ovf.join("000000"), b"not-shsr").unwrap();
    let kept = ovf.join("000001");
    let key = [0x11u8; 16];
    let val = pack8_bytes(&ShHeadValue::inline_one(Fk(7))).unwrap();
    drop(rbitcoin_store::scripthash_sorted_head::SortedHead::write(&kept, &[(key, val)]).unwrap());
    let before = std::fs::read(&kept).unwrap();
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert!(!ovf.join("000000").exists());
    assert_eq!(std::fs::read(&kept).unwrap(), before);
    t.ingest_insert_many(&[([0x22u8; 32], ShHeadValue::inline_one(Fk(9)))])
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

#[test]
fn ingest_batch_update_and_new_keys() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh0 = script_hash(&[0xc0, 0, 0, 0x11]);
    put_create(&t, rec(sh0, 1, 0));
    let mut batch = vec![rec(sh0, 99_999, 1)];
    for i in 0..20u32 {
        let sh = script_hash(&[0xc1, (i & 0xff) as u8, 0x22, 0x33]);
        batch.push(rec(sh, 10_000 + u64::from(i), 0));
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
}

#[test]
fn ingest_many_unique_keys_reopen() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    put_unique(&t, 0xa0, 80);
    let sh0 = script_hash(&[0xa0, 0, 0, 0x7e]);
    put_create(&t, rec(sh0, 10_000, 1));
    assert_eq!(t.entries(&sh0).unwrap().len(), 2);
    t.flush().unwrap();
    drop(t);
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(t.entries(&sh0).unwrap().len(), 2);
    assert!(!dir.join("scripthash.head").exists());
}

/// Empty SHAL v1 (schema-13 body) opens and is rewritten to the current alloc version.
#[test]
fn open_empty_alloc_v1_upgrades_to_v2() {
    let dir = tmp();
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        assert!(!t.has_durable_index());
        t.flush().unwrap();
    }
    // Downgrade only the version field (layout is identical).
    let body_path = dir.join("scripthash.body").join("00");
    let body = TableFile::open(&body_path, TableKind::ScriptHash).unwrap();
    let (state, ver) = read_alloc_header(&body).unwrap();
    assert_eq!(ver, SH_ALLOC_VERSION);
    let mut buf = vec![0u8; SH_ALLOC_HEADER_LEN];
    buf[0..4].copy_from_slice(&SH_ALLOC_MAGIC);
    buf[4..6].copy_from_slice(&1u16.to_le_bytes());
    buf[8..16].copy_from_slice(&state.live_count.to_le_bytes());
    buf[16..24].copy_from_slice(&state.bump.to_le_bytes());
    body.write_at(FILE_HEADER_LEN as u64, &buf).unwrap();
    body.flush().unwrap();
    drop(body);
    assert_eq!(
        read_alloc_version_on_disk(&TableFile::open(&body_path, TableKind::ScriptHash).unwrap())
            .unwrap(),
        1
    );

    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert!(!t.has_durable_index());
    drop(t);
    assert_eq!(
        read_alloc_version_on_disk(&TableFile::open(&body_path, TableKind::ScriptHash).unwrap())
            .unwrap(),
        SH_ALLOC_VERSION,
        "empty v1 must be rewritten to current alloc version"
    );
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    put_create(&t, rec(script_hash(&[0x42]), 1, 0));
    assert_eq!(t.entries(&script_hash(&[0x42])).unwrap().len(), 1);
}

/// Durable SH with alloc v1 is refused (slab body incompatible with page chains).
#[test]
fn open_durable_alloc_v1_refused() {
    let dir = tmp();
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        put_create(&t, rec(script_hash(&[0x99]), 7, 0));
        assert!(t.has_index_occupancy());
        assert!(!t.has_durable_index());
        t.flush().unwrap();
    }
    let body_path = dir.join("scripthash.body").join("00");
    let body = TableFile::open(&body_path, TableKind::ScriptHash).unwrap();
    let (state, _) = read_alloc_header(&body).unwrap();
    let mut buf = vec![0u8; SH_ALLOC_HEADER_LEN];
    buf[0..4].copy_from_slice(&SH_ALLOC_MAGIC);
    buf[4..6].copy_from_slice(&1u16.to_le_bytes());
    buf[8..16].copy_from_slice(&state.live_count.to_le_bytes());
    buf[16..24].copy_from_slice(&state.bump.to_le_bytes());
    let mut off = 24usize;
    for h in &state.free_head {
        buf[off..off + 8].copy_from_slice(&h.to_le_bytes());
        off += 8;
    }
    body.write_at(FILE_HEADER_LEN as u64, &buf).unwrap();
    body.flush().unwrap();
    drop(body);

    match ScriptHashTable::open_tiny(&dir) {
        Ok(_) => panic!("expected refuse for durable alloc v1"),
        Err(StoreError::Corrupt(m)) => {
            assert!(
                m.contains("alloc v1") || m.contains("slab") || m.contains("rematerialize"),
                "{m}"
            );
        }
        Err(e) => panic!("expected Corrupt, got {e}"),
    }
}

/// Legacy full-size ovf.head is wiped on open; table remains usable.
#[test]
fn open_wipes_legacy_fullsize_ovf_head() {
    let dir = tmp();
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        put_create(&t, rec(script_hash(&[0x01]), 1, 0));
        t.flush().unwrap();
    }
    std::fs::write(dir.join("scripthash.ovf.head"), b"x").unwrap();
    std::fs::write(dir.join("scripthash.ovf.head.fuse8"), b"SHFUSE01").unwrap();
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert!(!dir.join("scripthash.ovf.head").exists());
    assert!(!dir.join("scripthash.ovf.head.fuse8").exists());
    assert_eq!(t.entries(&script_hash(&[0x01])).unwrap().len(), 1);
}

#[test]
fn freelist_reuses_page() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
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
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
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
        let dir = tmp();
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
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
        let dir = tmp();
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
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

#[test]
fn bulk_session_packs_exact_class_from_count() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let mut session = t.pack_shard_session(0).unwrap();
    let cases: &[(u8, u32)] = &[(0x01, 1), (0x02, 2), (0x06, 6), (0x14, 20), (0x60, 600)];
    for &(tag, n) in cases {
        let mut sh = [0u8; 32];
        sh[0] = tag;
        let ents: Vec<_> = (1..=u64::from(n)).map(Fk).collect();
        push_chain(&mut session, sh, &ents);
    }
    let (creates, keys) = seal_session(&t, 0, session);
    assert_eq!(keys, 5);
    assert_eq!(creates, 1 + 2 + 6 + 20 + 600);

    let sh = |tag: u8| {
        let mut k = [0u8; 32];
        k[0] = tag;
        k
    };
    assert!(matches!(
        t.head_value(&sh(0x01)).unwrap().unwrap(),
        ShHeadValue::Inline { used: 1, .. }
    ));
    assert!(matches!(
        t.head_value(&sh(0x02)).unwrap().unwrap(),
        ShHeadValue::Slab { used: 2, .. }
    ));
    match t.head_value(&sh(0x06)).unwrap().unwrap() {
        ShHeadValue::Slab { class, used, .. } => {
            assert_eq!(class, 0, "6 tight deltas fit class 0 (16 B)");
            assert_eq!(used, 6);
        }
        other => panic!("expected class-0 slab, got {other:?}"),
    }
    match t.head_value(&sh(0x14)).unwrap().unwrap() {
        ShHeadValue::Slab { class, used, .. } => {
            assert_eq!(class, 1, "20 tight deltas fit class 1 (32 B)");
            assert_eq!(used, 20);
        }
        other => panic!("expected class-0 slab, got {other:?}"),
    }
    match t.head_value(&sh(0x60)).unwrap().unwrap() {
        ShHeadValue::Slab { class, used, .. } => {
            assert_eq!(used, 600);
            assert!(
                class <= 6,
                "600 1-byte deltas stay in a relocating slab, class={class}"
            );
        }
        other => panic!("expected slab for 600 tight deltas, got {other:?}"),
    }
    assert_eq!(t.entries(&sh(0x06)).unwrap().len(), 6);
    assert_eq!(t.entries(&sh(0x60)).unwrap().len(), 600);

    let payload = t.body().logical_len().saturating_sub(4096);
    let tight = 32 + 32 + 1024;
    assert!(
        payload <= 2 * tight,
        "cold body {payload} must stay within 2× packed {tight}"
    );
}

#[test]
fn bulk_session_put_chain_roundtrip() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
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
    assert_eq!(keys, 50);
    assert_eq!(creates, t.entry_count());
    assert!(creates > 50);
    // Spot-check a slab key (i=0 → 8 creates).
    let mut sh0 = [0u8; 32];
    sh0[1] = 0xab;
    assert_eq!(t.entries(&sh0).unwrap().len(), 8);
    let mut sh1 = [0u8; 32];
    sh1[0] = 1;
    sh1[1] = 0xab;
    assert_eq!(t.entries(&sh1).unwrap().len(), 2);
    t.flush().unwrap();
    let t2 = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(t2.entry_count(), creates);
    assert_eq!(t2.entries(&sh0).unwrap().len(), 8);
}

#[test]
fn bulk_session_stream_megakey_caps_buf_at_page() {
    use rbitcoin_store::scripthash_pages::SH_PAGE_STREAM_MAX;
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = SH_PAGE_STREAM_MAX + 10;
    let mut sh = [0u8; 32];
    sh[0] = 0x42;
    let mut session = t.pack_shard_session(0).unwrap();
    let mut peak = 0usize;
    for i in 1..=n as u64 {
        session.push_sorted_fk(sh, Fk(i)).unwrap();
        peak = peak.max(session.buffered_fks());
        assert!(
            session.buffered_fks() <= SH_PAGE_STREAM_MAX,
            "buf={} after fk={i}",
            session.buffered_fks()
        );
    }
    session.finish_key().unwrap();
    assert!(peak <= SH_PAGE_STREAM_MAX, "peak buf={peak}");
    let (creates, keys) = seal_session(&t, 0, session);
    assert_eq!(keys, 1);
    assert_eq!(creates, n as u64);
    assert_eq!(t.entries(&sh).unwrap().len(), n);
    match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => {
            let w = u64::from_le_bytes(pack8_bytes(&ShHeadValue::extent(last_page)).unwrap());
            assert_eq!(w >> 62, 3);
            let mut page = [0u8; SH_PAGE_SIZE];
            t.body().read_at(last_page, &mut page).unwrap();
            let (base, n) = sh_page_extent(sh_page_as_array(&page).unwrap())
                .unwrap()
                .expect("ver=2 last page");
            assert_eq!(n, 2);
            assert_eq!(last_page, base + SH_PAGE_SIZE as u64);
        }
        other => panic!("expected extent, got {other:?}"),
    }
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

/// Store create must not plant `scripthash.ovf/ingest`. That file stays empty
/// through IBD and materialize, and a zero sidecar makes every later open scan it.
#[test]
fn create_leaves_no_empty_ingest() {
    let dir = tmp();
    let _t = ScriptHashTable::create_tiny(&dir).unwrap();
    assert!(
        !ShFiles::CREATES.ingest(dir.path()).exists(),
        "store create planted an empty scripthash ingest"
    );
}

/// Seal drains the ingest. The replacement file is created by the next insert,
/// not by the seal itself.
#[test]
fn seal_does_not_leave_an_empty_ingest() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    t.ingest_insert_many(&[([0x22u8; 32], ShHeadValue::inline_one(Fk(9)))])
        .unwrap();
    assert!(ShFiles::CREATES.ingest(dir.path()).exists());
    t.seal_ingest().unwrap();
    assert!(
        !ShFiles::CREATES.ingest(dir.path()).exists(),
        "seal recreated an empty scripthash ingest"
    );
    assert_eq!(
        t.entries(&[0x22u8; 32]).unwrap().len(),
        1,
        "seal dropped the key it had just written"
    );
    t.ingest_insert_many(&[([0x33u8; 32], ShHeadValue::inline_one(Fk(10)))])
        .unwrap();
    assert_eq!(
        t.entries(&[0x33u8; 32]).unwrap().len(),
        1,
        "the insert after seal missed the new key"
    );
    assert!(ShFiles::CREATES.ingest(dir.path()).exists());
}

/// Mainnet ingest is 2^25 slots. Sealing a shard must not walk that table when
/// no ingest file exists: one pass per shard holds tip entry past the RPC
/// cookie window. Store create leaves the file absent, which is known empty.
#[test]
fn empty_ingest_shard_seal_does_not_walk_slots() {
    let dir = tmp();
    let t = ScriptHashTable::create(dir.path()).unwrap();
    assert!(t.head_is_empty());
    assert!(
        !ShFiles::CREATES.ingest(dir.path()).exists(),
        "an absent ingest is the known-empty head"
    );
    let session = t.pack_shard_session(0).unwrap();
    let pack = session.finish_pack().unwrap();
    t.publish_packed_shard(0, pack)
        .expect("absent ingest is not scanned");
}

/// `open_sorted_main_shards` trusts any shard whose `.packed` mark exists.
/// The seal must make the body bytes, length, and alloc header durable first:
/// a failed body flush leaves no mark, so a crash cannot seal unsynced chains.
#[cfg(debug_assertions)]
#[test]
fn pack_mark_waits_for_the_shard_body_flush() {
    let dir = tmp();
    let t = four_shard_table(&dir);
    let mut session = t.pack_shard_session(0).unwrap();
    for i in 0..8u8 {
        let base = u64::from(i) * 10 + 1;
        push_chain(&mut session, shard0_key(i), &[Fk(base), Fk(base + 1)]);
    }
    let pack = session.finish_pack().unwrap();
    let base = ShFiles::CREATES.main_shard(dir.path(), 0, t.head_shard_count());
    rbitcoin_store::io_handle::arm_fail_flush(t.shard_body(0).io_handle(), 1);
    assert!(
        t.publish_packed_shard(0, pack).is_err(),
        "the seal ignored a failed body flush"
    );
    assert!(
        !shard_pack_mark_path(&base).exists(),
        "the pack mark landed before the shard body was durable"
    );
}

fn shard0_key(i: u8) -> [u8; 32] {
    let mut k = [0u8; 32];
    k[0] = i & 0x3f;
    k
}

#[test]
fn pack_shard_session_inline_one_fk_does_not_grow_body() {
    {
        let dir = tmp();
        let t = four_shard_table(&dir);
        let payload0 = payload_start(FILE_HEADER_LEN);
        let mut session = t.pack_shard_session(0).unwrap();
        session.push_sorted_fk(shard0_key(1), Fk(7)).unwrap();
        let pack = session.finish_pack().unwrap();
        assert_eq!(pack.keys, 1);
        assert_eq!(pack.creates, 1);
        assert_eq!(
            pack.bump, payload0,
            "1-FK inline must not allocate body: bump={} payload0={}",
            pack.bump, payload0
        );
        t.publish_packed_shard(0, pack).unwrap();
        assert!(matches!(
            t.head_value(&shard0_key(1)).unwrap().unwrap(),
            ShHeadValue::Inline { used: 1, .. }
        ));
        assert_eq!(t.entries(&shard0_key(1)).unwrap()[0].0, Fk(7));
    }
}

#[test]
fn pack_shard_session_slab_flush_times_body_and_roundtrips() {
    {
        let dir = tmp();
        let t = four_shard_table(&dir);
        let mut session = t.pack_shard_session(0).unwrap();
        const N: u8 = 32;
        for i in 0..N {
            let k = shard0_key(i);
            let base = u64::from(i) * 10 + 1;
            session.push_sorted_fk(k, Fk(base)).unwrap();
            session.push_sorted_fk(k, Fk(base + 1)).unwrap();
        }
        let pack = session.finish_pack().unwrap();
        assert!(
            pack.body_flush_ns > 0,
            "slab writes must flush through body_buf: body_flush_ns={}",
            pack.body_flush_ns
        );
        assert_eq!(pack.keys, u64::from(N));
        assert_eq!(pack.creates, u64::from(N) * 2);
        t.publish_packed_shard(0, pack).unwrap();
        for i in 0..N {
            let k = shard0_key(i);
            let ents = t.entries(&k).unwrap();
            assert_eq!(ents.len(), 2, "key {i}");
            let base = u64::from(i) * 10 + 1;
            assert_eq!(ents[0].0, Fk(base));
            assert_eq!(ents[1].0, Fk(base + 1));
        }
    }
}

#[test]
fn create_fks_matches_entries() {
    {
        let dir = tmp();
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        let one = script_hash(&[0x01]);
        put_create(&t, rec(one, 7, 0));
        assert_eq!(
            t.create_fks(&one).unwrap(),
            t.entries(&one)
                .unwrap()
                .into_iter()
                .map(|(fk, _)| fk)
                .collect::<Vec<_>>()
        );
        assert_eq!(t.create_fks(&one).unwrap(), vec![Fk(7)]);

        let two = script_hash(&[0x02]);
        put_create(&t, rec(two, 1, 0));
        put_create(&t, rec(two, 2, 0));
        assert_eq!(t.create_fks(&two).unwrap(), vec![Fk(1), Fk(2)]);
        assert_eq!(
            t.create_fks(&two).unwrap(),
            t.entries(&two)
                .unwrap()
                .into_iter()
                .map(|(fk, _)| fk)
                .collect::<Vec<_>>()
        );

        let mega = script_hash(&[0x03]);
        let recs: Vec<_> = (1..=600u64).map(|i| rec(mega, i, 0)).collect();
        put_create_batch(&t, recs);
        let fks = t.create_fks(&mega).unwrap();
        assert_eq!(fks.len(), 600);
        assert_eq!(fks.first().copied(), Some(Fk(1)));
        assert_eq!(fks.last().copied(), Some(Fk(600)));
        assert_eq!(
            fks,
            t.entries(&mega)
                .unwrap()
                .into_iter()
                .map(|(fk, _)| fk)
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn alloc_header_reads_the_counts() {
    let dir = tmp();
    let body = TableFile::create(dir.join("shal.body"), TableKind::ScriptHash).unwrap();
    let err = match read_alloc_header(&body) {
        Ok(_) => panic!("open accepted a missing alloc header"),
        Err(err) => err,
    };
    assert!(
        matches!(err, StoreError::Corrupt(m) if m.contains("missing alloc header")),
        "{err:?}"
    );

    let wrote = match init_empty_body(&body) {
        Ok(state) => state,
        Err(err) => panic!("{err:?}"),
    };
    let (state, ver) = match read_alloc_header(&body) {
        Ok(v) => v,
        Err(err) => panic!("{err:?}"),
    };
    assert_eq!(ver, SH_ALLOC_VERSION);
    assert_eq!(state.live_count, wrote.live_count);
    assert_eq!(state.bump, payload_start(FILE_HEADER_LEN));
    assert_eq!(state.free_head, [0; SH_MAX_CLASS as usize + 1]);

    let mut next = state;
    next.live_count = 4;
    next.bump = 8192;
    next.free_head[3] = 4096;
    body.set_logical_len(next.bump).unwrap();
    write_alloc_header(&body, &next).unwrap();
    let (state, ver) = match read_alloc_header(&body) {
        Ok(v) => v,
        Err(err) => panic!("{err:?}"),
    };
    assert_eq!(ver, SH_ALLOC_VERSION);
    assert_eq!(state.live_count, 4);
    assert_eq!(state.bump, next.bump);
    assert_eq!(state.free_head[3], 4096);

    next.free_head[SH_MAX_CLASS as usize] = 4096;
    write_alloc_header(&body, &next).unwrap();
    match read_alloc_header(&body) {
        Err(StoreError::Corrupt(m)) => {
            assert!(m.contains("out of range"), "{m}");
        }
        Ok(_) => panic!("last-class slab at 4096 does not fit the bump"),
        Err(err) => panic!("{err:?}"),
    }
    next.free_head[SH_MAX_CLASS as usize] = 0;
    write_alloc_header(&body, &next).unwrap();

    body.write_at(FILE_HEADER_LEN as u64 + 4, &1u16.to_le_bytes())
        .unwrap();
    let (_, ver) = read_alloc_header(&body).unwrap();
    assert_eq!(ver, 1, "v1 alloc header is still readable");
    body.write_at(FILE_HEADER_LEN as u64 + 4, &2u16.to_le_bytes())
        .unwrap();
    let (_, ver) = read_alloc_header(&body).unwrap();
    assert_eq!(ver, 2);
    body.write_at(FILE_HEADER_LEN as u64 + 4, &99u16.to_le_bytes())
        .unwrap();
    match read_alloc_header(&body) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("unsupported"), "{m}"),
        _ => panic!("unknown alloc version must refuse"),
    }

    let short = TableFile::create(dir.join("shal24.body"), TableKind::ScriptHash).unwrap();
    let mut hdr24 = [0u8; 24];
    hdr24[0..4].copy_from_slice(&SH_ALLOC_MAGIC);
    hdr24[4..6].copy_from_slice(&SH_ALLOC_VERSION.to_le_bytes());
    hdr24[16..24].copy_from_slice(&(SH_PREFIX_PAGE as u64).to_le_bytes());
    short.write_at(FILE_HEADER_LEN as u64, &hdr24).unwrap();
    short.set_logical_len(FILE_HEADER_LEN as u64 + 24).unwrap();
    match read_alloc_header(&short) {
        Err(StoreError::Corrupt(m)) => {
            assert!(
                !m.contains("missing alloc header"),
                "avail==24 is a complete prefix, got {m}"
            );
        }
        Ok(_) => {}
        _ => {}
    }
}

#[test]
fn undo_record_reads_the_page_fields() {
    use rbitcoin_store::scripthash::unlink::{
        encode_undo, read_undo, HeadWord, UndoRec, HEAD_MAIN, UNDO_AT, UNDO_LEN,
    };
    use rbitcoin_store::scripthash_pages::SH_PAGE_SIZE;

    let dir = tmp();
    let body = TableFile::create(dir.join("undo.body"), TableKind::ScriptHash).unwrap();
    let missing = match read_undo(&body) {
        Ok(v) => v,
        Err(err) => panic!("{err:?}"),
    };
    assert!(missing.is_none());

    let page = SH_PAGE_SIZE as u64;
    body.set_logical_len(page * 3).unwrap();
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
    body.write_at(FILE_HEADER_LEN as u64 + UNDO_AT as u64, &raw)
        .unwrap();
    let got = match read_undo(&body) {
        Ok(Some(v)) => v,
        Ok(None) => panic!("undo missing"),
        Err(err) => panic!("{err:?}"),
    };
    assert_eq!(got.target, page);
    assert_eq!(got.image, page * 2);
    let word = got.word.expect("head word");
    assert_eq!(word.tag, HEAD_MAIN);
    assert_eq!(word.index, 7);
    assert_eq!(word.off, page);
    assert_eq!(word.old, [1, 2, 3, 4, 5, 6, 7, 8]);

    let bad = UndoRec {
        target: 100,
        image: page,
        word: None,
    };
    encode_undo(&mut raw, &bad).unwrap();
    body.write_at(FILE_HEADER_LEN as u64 + UNDO_AT as u64, &raw)
        .unwrap();
    let err = match read_undo(&body) {
        Ok(_) => panic!("open accepted a non-page undo"),
        Err(err) => err,
    };
    assert!(
        matches!(err, StoreError::Corrupt(m) if m.contains("not a page")),
        "{err:?}"
    );
}

/// Each undo bound refuses on its own.
///
/// A file one byte short of a record is absent. A file that holds exactly one
/// record still rejects pages past that end. A zero target, an image at the
/// logical end, or a target at the logical end is corrupt when the other page
/// sits inside the file.
#[test]
fn undo_record_refuses_each_page_bound_on_its_own() {
    use rbitcoin_store::scripthash::unlink::read_undo;

    let page = SH_PAGE_SIZE as u64;
    let at = FILE_HEADER_LEN as u64 + UNDO_AT as u64;
    let put = |body: &TableFile, target: u64, image: u64| {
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
    };
    let refuse = |body: &TableFile| {
        let err = match read_undo(body) {
            Ok(_) => panic!("undo page bound accepted"),
            Err(err) => err,
        };
        assert!(
            matches!(err, StoreError::Corrupt(m) if m.contains("not a page")),
            "{err:?}"
        );
    };

    let dir = tmp();
    let short = TableFile::create(dir.join("short.body"), TableKind::ScriptHash).unwrap();
    short.set_logical_len(at + UNDO_LEN as u64 - 1).unwrap();
    match read_undo(&short) {
        Ok(None) => {}
        Ok(Some(_)) => panic!("a short tail stored an undo record"),
        Err(err) => panic!("{err:?}"),
    }

    let exact = TableFile::create(dir.join("exact.body"), TableKind::ScriptHash).unwrap();
    put(&exact, page, page * 2);
    exact.set_logical_len(at + UNDO_LEN as u64).unwrap();
    refuse(&exact);

    let zero_target = TableFile::create(dir.join("zero.body"), TableKind::ScriptHash).unwrap();
    put(&zero_target, 0, page);
    zero_target.set_logical_len(page * 3).unwrap();
    refuse(&zero_target);

    let image_end = TableFile::create(dir.join("image.body"), TableKind::ScriptHash).unwrap();
    put(&image_end, page, page * 3);
    image_end.set_logical_len(page * 3).unwrap();
    refuse(&image_end);

    let target_end = TableFile::create(dir.join("target.body"), TableKind::ScriptHash).unwrap();
    put(&target_end, page * 3, page);
    target_end.set_logical_len(page * 3).unwrap();
    refuse(&target_end);
}

#[test]
fn bulk_dense_five_fks_use_class0_slab() {
    {
        let dir = tmp();
        let t = four_shard_table(&dir);
        let k = shard0_key(1);
        let mut session = t.pack_shard_session(0).unwrap();
        for fk in 1..=5u64 {
            session.push_sorted_fk(k, Fk(fk)).unwrap();
        }
        let pack = session.finish_pack().unwrap();
        t.publish_packed_shard(0, pack).unwrap();
        match t.head_value(&k).unwrap().unwrap() {
            ShHeadValue::Slab { class, used, .. } => {
                assert_eq!(used, 5);
                assert_eq!(class, 0, "5 tight deltas must fit a 32 B class-0 slab");
            }
            other => panic!("expected class-0 slab, got {other:?}"),
        }
        assert_eq!(t.entries(&k).unwrap().len(), 5);
    }
}

#[test]
fn bulk_dense_over_cap_stays_slab_until_deltas_fill() {
    {
        let dir = tmp();
        let t = four_shard_table(&dir);
        let k = shard0_key(2);
        let n = 300u64;
        let mut session = t.pack_shard_session(0).unwrap();
        for fk in 1..=n {
            session.push_sorted_fk(k, Fk(fk)).unwrap();
        }
        let pack = session.finish_pack().unwrap();
        t.publish_packed_shard(0, pack).unwrap();
        match t.head_value(&k).unwrap().unwrap() {
            ShHeadValue::Slab { class, used, .. } => {
                assert_eq!(used, n as u16);
                assert!(
                    class <= 5,
                    "300 1-byte deltas (~302 B payload) must not jump to pages; class={class}"
                );
            }
            other => panic!("expected slab, got {other:?}"),
        }
        assert_eq!(t.entries(&k).unwrap().len(), n as usize);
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
        let bump = pack.bump;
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
        &body,
        &AllocState {
            live_count: 0,
            bump: payload0,
            free_head: [0; SH_MAX_CLASS as usize + 1],
            free_seq: 0,
        },
    )
    .unwrap();
    drop(body);
    ScriptHashTable::open_tiny(dir)
}

#[test]
fn bulk_session_stream_small_key_still_slab() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let mut sh = [0u8; 32];
    sh[0] = 0x07;
    let mut session = t.pack_shard_session(0).unwrap();
    for i in 1..=8u64 {
        session.push_sorted_fk(sh, Fk(i)).unwrap();
        assert_eq!(session.buffered_fks(), i as usize);
    }
    session.finish_key().unwrap();
    seal_session(&t, 0, session);
    match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Slab { .. } => {}
        other => panic!("expected slab, got {other:?}"),
    }
    assert_eq!(t.entries(&sh).unwrap().len(), 8);
}

/// Delta stream in 4073..=4088 B fits `ver=1` but not `ver=2` last-page header.
#[test]
fn bulk_session_extent_last_page_splits_when_ver2_header_eats_stream() {
    use rbitcoin_store::scripthash_pages::SH_PAGE_EXTENT_STREAM_MAX;
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = SH_PAGE_EXTENT_STREAM_MAX + 8;
    let mut sh = [0u8; 32];
    sh[0] = 0x11;
    let ents: Vec<_> = (1..=n as u64).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    let (creates, keys) = seal_session(&t, 0, session);
    assert_eq!(keys, 1);
    assert_eq!(creates, n as u64);
    assert_eq!(t.entries(&sh).unwrap().len(), n);
    match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => {
            let mut page = [0u8; SH_PAGE_SIZE];
            t.body().read_at(last_page, &mut page).unwrap();
            let (base, n_ext) = sh_page_extent(sh_page_as_array(&page).unwrap())
                .unwrap()
                .expect("ver=2 last page");
            assert!(
                n_ext >= 2,
                "must not pack 4080-byte stream as one ver=2 page"
            );
            assert_ne!(base, last_page);
        }
        other => panic!("expected extent, got {other:?}"),
    }
}

/// Streamed megakey: last remainder can sit in 4073..=4088 B after `ver=1` flushes.
#[test]
fn bulk_session_streamed_last_remainder_fits_ver2() {
    use rbitcoin_store::scripthash_pages::{SH_PAGE_EXTENT_STREAM_MAX, SH_PAGE_STREAM_MAX};
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = SH_PAGE_STREAM_MAX + SH_PAGE_EXTENT_STREAM_MAX + 8;
    let mut sh = [0u8; 32];
    sh[0] = 0x12;
    let ents: Vec<_> = (1..=n as u64).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    let (creates, keys) = seal_session(&t, 0, session);
    assert_eq!(keys, 1);
    assert_eq!(creates, n as u64);
    assert_eq!(t.entries(&sh).unwrap().len(), n);
    match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => {
            let mut page = [0u8; SH_PAGE_SIZE];
            t.body().read_at(last_page, &mut page).unwrap();
            assert!(sh_page_extent(sh_page_as_array(&page).unwrap())
                .unwrap()
                .is_some());
        }
        other => panic!("expected extent, got {other:?}"),
    }
}

/// Cold bulk megakey: multi-page chain is contiguous at bump (single-pass pack
/// writes next links on first write — no previous-page RMW).
#[test]
fn bulk_session_megakey_page_chain_contiguous_once() {
    use rbitcoin_store::scripthash_pages::SH_PAGE_STREAM_MAX;
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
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

#[test]
fn extent_append_links_tail_when_bump_moved() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = SH_PAGE_STREAM_MAX + SH_PAGE_EXTENT_STREAM_MAX - 1;
    let mut sh = [0u8; 32];
    sh[0] = 0x21;
    sh[1] = 0xaa;
    let ents: Vec<_> = (1..=n as u64).map(Fk).collect();
    let mut sh_gap = [0u8; 32];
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
    assert_eq!(base2, base);
    assert_eq!(n1, 2, "tail must not bump extent_n");
    assert_ne!(
        last1,
        base + (u64::from(n1) - 1) * SH_PAGE_SIZE as u64,
        "overflow last_page is a linked tail"
    );
    assert_ne!(last1, last0);
    assert_eq!(t.entries(&sh).unwrap().len(), n + 1);
    let extra2: Vec<_> = ((n as u64 + 2)..=(n as u64 + 1 + SH_PAGE_EXTENT_STREAM_MAX as u64))
        .map(|i| rec(sh, i, 0))
        .collect();
    assert_eq!(put_create_batch(&t, &extra2), extra2.len());
    let (_, last2, n2) = extent_meta(&t, &sh);
    assert_eq!(n2, 2);
    assert_ne!(last2, last1, "second overflow adds another linked page");
    assert_eq!(t.entries(&sh).unwrap().len(), n + 1 + extra2.len());
}

#[test]
fn extent_append_glued_bumps_extent_n() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = SH_PAGE_STREAM_MAX + SH_PAGE_EXTENT_STREAM_MAX - 1;
    let mut sh = [0u8; 32];
    sh[0] = 0x22;
    let ents: Vec<_> = (1..=n as u64).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    seal_session(&t, 0, session);
    let (base, _, n0) = extent_meta(&t, &sh);
    assert_eq!(n0, 2);
    put_create(&t, rec(sh, n as u64 + 1, 0));
    let (_, last, n1) = extent_meta(&t, &sh);
    assert_eq!(n1, 3, "glued HWM grows extent_n in place");
    assert_eq!(last, base + 2 * SH_PAGE_SIZE as u64);
    assert_eq!(t.entries(&sh).unwrap().len(), n + 1);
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

/// The chain ends in a linked tail, and the page right after the extent is
/// freed (a full drop, as the spend index empties a live or history list)
/// and then taken by the next overflow page. That page links after the
/// tail, so extent_n stays: the extent's last page still links to the tail.
#[test]
fn extent_append_after_tail_into_freed_neighbour_keeps_the_list() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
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
    let lo = n as u64 - 5;
    assert_eq!(
        t.create_fks_from(&sh, lo, want.len()).unwrap(),
        want[(lo - 1) as usize..].to_vec()
    );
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

/// A list already written with the inflated extent_n reads whole by its
/// `next` links, and an append onto it keeps it readable.
#[test]
fn extent_with_inflated_n_after_tail_reads_by_links() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let mut sh = [0u8; 32];
    sh[0] = 0x21;
    sh[1] = 0xc0;
    let (_, _, n) = write_inflated_after_tail(&t, sh, true);
    let want: Vec<Fk> = (1..=(n + 2) as u64).map(Fk).collect();
    assert_eq!(t.create_fks(&sh).unwrap(), want);
    assert_eq!(t.entries(&sh).unwrap().len(), want.len());
    let lo = n as u64 - 5;
    assert_eq!(
        t.create_fks_from(&sh, lo, want.len()).unwrap(),
        want[(lo - 1) as usize..].to_vec()
    );
    put_create(&t, rec(sh, n as u64 + 3, 0));
    let want: Vec<Fk> = (1..=(n + 3) as u64).map(Fk).collect();
    assert_eq!(t.create_fks(&sh).unwrap(), want);
}

/// Extent pages that do not link in a row, and `next` links from the first
/// page that end somewhere other than the last page, are still corrupt.
#[test]
fn extent_broken_prefix_not_ending_at_last_page_is_corrupt() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let mut sh = [0u8; 32];
    sh[0] = 0x21;
    sh[1] = 0xd0;
    write_inflated_after_tail(&t, sh, false);
    match t.create_fks(&sh) {
        Err(StoreError::Corrupt(m)) => {
            assert_eq!(m, "scripthash extent prefix next links broken");
        }
        other => panic!("expected Corrupt, got {other:?}"),
    }
}

/// A tip disconnect removes the highest creates. That must rewrite the tail
/// page, not allocate another copy of the whole extent.
#[test]
fn extent_suffix_unlink_does_not_copy_the_chain() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    // Last page must keep the remaining creates. A one-fk tail would promote
    // the previous full page and allocate a split, which is a different budget.
    let n = (SH_PAGE_STREAM_MAX as u64).saturating_add(400);
    let mut sh = [0u8; 32];
    sh[0] = 0x31;
    let ents: Vec<_> = (1..=n).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    seal_session(&t, 0, session);
    let before = t.body().logical_len();
    assert!(t.unlink_create(&sh, Fk(n), 0).unwrap());
    let growth = t.body().logical_len().saturating_sub(before);
    assert!(
        growth <= SH_PAGE_SIZE as u64,
        "suffix unlink grew the body by {growth} bytes (chain copy)"
    );
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), (n - 1) as usize);
    assert_eq!(got.last().map(|e| e.0), Some(Fk(n - 1)));
    assert_eq!(got.first().map(|e| e.0), Some(Fk(1)));
    let after = t.body().logical_len();
    assert!(!t.unlink_create(&sh, Fk(n), 0).unwrap());
    assert_eq!(t.body().logical_len(), after, "absent unlink must not grow");
}

/// Dropping more than one tail page still must not copy the prefix.
#[test]
fn extent_suffix_batch_unlink_stays_within_two_pages() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = (SH_PAGE_STREAM_MAX as u64).saturating_mul(2);
    let mut sh = [0u8; 32];
    sh[0] = 0x32;
    let ents: Vec<_> = (1..=n).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    seal_session(&t, 0, session);
    let drop_n = (SH_PAGE_STREAM_MAX as u64).saturating_add(50);
    let fks: Vec<_> = ((n - drop_n + 1)..=n).map(Fk).collect();
    let before = t.body().logical_len();
    assert!(t.unlink_creates(&sh, &fks).unwrap());
    let growth = t.body().logical_len().saturating_sub(before);
    assert!(
        growth <= (SH_PAGE_SIZE as u64).saturating_mul(2),
        "batch suffix unlink grew the body by {growth} bytes"
    );
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), (n - drop_n) as usize);
    assert_eq!(got.last().map(|e| e.0), Some(Fk(n - drop_n)));
    assert!(!t.unlink_creates(&sh, &fks).unwrap());
    let again = t.entries(&sh).unwrap();
    assert_eq!(again.len(), got.len());
}

/// A torn tail on the ingest home restores the page and the ingest head word.
#[test]
fn extent_ingest_torn_tail_restores_on_open() {
    let dir = tmp();
    let sh = script_hash(&[0x36]);
    let n = 300u64;
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        let many: Vec<_> = (1..=n).map(|i| rec(sh, i, 0)).collect();
        t.put_create_batch_append(&many).unwrap();
        assert!(matches!(t.key_home(&sh).unwrap(), KeyHome::Ingest));
        t.test_tear_extent_tail(&sh).unwrap();
    }
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), n as usize);
    assert_eq!(got.first().map(|e| e.0), Some(Fk(1)));
    assert_eq!(got.last().map(|e| e.0), Some(Fk(n)));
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

/// One page chain covers a repeated defer and a free that fails midway.
/// The creates stay until the commit, and the pages are freed once.
#[test]
fn extent_drop_all_retry_and_failed_free_release_once() {
    let dir = tmp();
    let sh = script_hash(&[0x72]);
    let n = 300u64;
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let many: Vec<_> = (1..=n).map(|i| rec(sh, i, 0)).collect();
    t.put_create_batch_append(&many).unwrap();
    let fks: Vec<_> = (1..=n).map(Fk).collect();
    t.unlink_creates_batch(&[(sh, fks.clone())]).unwrap();
    assert!(t.deferred_empty(&sh));
    assert_eq!(
        t.entries(&sh).unwrap().len(),
        n as usize,
        "the empty head is not durable before the tip flush"
    );
    t.unlink_creates_batch(&[(sh, fks)]).unwrap();
    ScriptHashTable::fail_next_deferred_free();
    assert!(t.commit_deferred_empty_heads().is_err());
    assert!(t.deferred_empty(&sh));
    t.commit_deferred_empty_heads().unwrap();
    assert!(!t.deferred_empty(&sh));
    assert!(t.entries(&sh).unwrap().is_empty());
    assert!(
        page_freelist_is_acyclic(&t, &sh),
        "a retried full-list unlink freed a page twice"
    );
    put_create(&t, rec(sh, n + 1, 0));
    assert_eq!(t.entries(&sh).unwrap().len(), 1);
}

/// A free error leaves the old chain queued. A later full drop of a new
/// chain on that key must still be published.
#[test]
fn extent_drop_all_after_a_synced_job_frees_the_new_chain() {
    let dir = tmp();
    let sh = script_hash(&[0x74]);
    let n = 300u64;
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let many: Vec<_> = (1..=n).map(|i| rec(sh, i, 0)).collect();
    t.put_create_batch_append(&many).unwrap();
    let fks: Vec<_> = (1..=n).map(Fk).collect();
    t.unlink_creates_batch(&[(sh, fks)]).unwrap();
    ScriptHashTable::fail_next_deferred_free();
    assert!(t.commit_deferred_empty_heads().is_err());
    assert!(t.deferred_empty(&sh));
    let more: Vec<_> = (n + 1..=n + n).map(|i| rec(sh, i, 0)).collect();
    t.put_create_batch_append(&more).unwrap();
    let new_fks: Vec<_> = (n + 1..=n + n).map(Fk).collect();
    t.unlink_creates_batch(&[(sh, new_fks)]).unwrap();
    t.commit_deferred_empty_heads().unwrap();
    assert!(!t.deferred_empty(&sh));
    assert!(
        t.entries(&sh).unwrap().is_empty(),
        "the rebuilt chain stayed on disk after its full unlink"
    );
    assert!(page_freelist_is_acyclic(&t, &sh));
}

/// One key's free error must not keep the other keys in the batch from
/// publishing their empty heads.
#[test]
fn extent_drop_all_one_free_error_still_commits_the_other_key() {
    let dir = tmp();
    let sh_a = script_hash(&[0x75]);
    let sh_b = script_hash(&[0x76]);
    let n = 300u64;
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let many_a: Vec<_> = (1..=n).map(|i| rec(sh_a, i, 0)).collect();
    t.put_create_batch_append(&many_a).unwrap();
    put_create(&t, rec(sh_b, 1, 0));
    let fks_a: Vec<_> = (1..=n).map(Fk).collect();
    t.unlink_creates_batch(&[(sh_a, fks_a), (sh_b, vec![Fk(1)])])
        .unwrap();
    ScriptHashTable::fail_next_deferred_free();
    assert!(t.commit_deferred_empty_heads().is_err());
    let a_waiting = t.deferred_empty(&sh_a);
    let b_waiting = t.deferred_empty(&sh_b);
    assert!(
        a_waiting != b_waiting,
        "one free error left both keys unpublished"
    );
    let (done, stuck) = if a_waiting {
        (sh_b, sh_a)
    } else {
        (sh_a, sh_b)
    };
    assert!(t.entries(&done).unwrap().is_empty());
    t.commit_deferred_empty_heads().unwrap();
    assert!(!t.deferred_empty(&stuck));
    assert!(t.entries(&stuck).unwrap().is_empty());
    assert!(page_freelist_is_acyclic(&t, &sh_a));
}

/// A one-key unlink is refused while any empty head is still queued.
/// Neither key is edited. The tip flush still publishes the waiting key.
#[test]
fn single_key_unlink_refuses_while_an_empty_head_is_queued() {
    let dir = tmp();
    let a = script_hash(&[0x81]);
    let b = script_hash(&[0x82]);
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    put_create(&t, rec(a, 1, 0));
    put_create(&t, rec(b, 2, 0));
    t.unlink_creates_batch(&[(a, vec![Fk(1)])]).unwrap();
    assert!(t.deferred_empty(&a));
    assert_eq!(t.entries(&a).unwrap().len(), 1);
    let err = t.unlink_creates(&b, &[Fk(2)]).unwrap_err();
    assert!(
        matches!(err, StoreError::Rejected(_)),
        "a one-key unlink ran while an empty head was queued, got {err}"
    );
    assert!(
        t.deferred_empty(&a),
        "the refused call published the waiting empty head"
    );
    assert_eq!(
        t.entries(&a).unwrap().len(),
        1,
        "the waiting key lost its creates before the tip flush"
    );
    assert_eq!(
        t.entries(&b).unwrap().len(),
        1,
        "the refused call unlinked the key it was given"
    );
    t.commit_deferred_empty_heads().unwrap();
    assert!(!t.deferred_empty(&a));
    assert!(t.entries(&a).unwrap().is_empty());
    assert_eq!(t.entries(&b).unwrap().len(), 1);
}

/// A whole-extent unlink that has not reached the tip flush leaves the
/// creates on disk. Open has no undo record to apply, and it must not
/// invent an empty head.
#[test]
fn extent_drop_all_before_tip_flush_keeps_creates() {
    let dir = tmp();
    let sh = script_hash(&[0x71]);
    let n = 300u64;
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        let many: Vec<_> = (1..=n).map(|i| rec(sh, i, 0)).collect();
        t.put_create_batch_append(&many).unwrap();
        assert!(matches!(
            t.head_value(&sh).unwrap().unwrap(),
            ShHeadValue::Extent { .. }
        ));
        let fks: Vec<_> = (1..=n).map(Fk).collect();
        t.unlink_creates_batch(&[(sh, fks)]).unwrap();
        assert!(t.deferred_empty(&sh));
        assert_eq!(
            t.entries(&sh).unwrap().len(),
            n as usize,
            "the empty head is not durable before the tip flush"
        );
    }
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), n as usize);
    assert_eq!(got.first().map(|e| e.0), Some(Fk(1)));
    assert_eq!(got.last().map(|e| e.0), Some(Fk(n)));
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

/// Dropping a linked tail page finds the previous page by walking `next`.
#[test]
fn extent_linked_tail_unlink_walks_to_the_extent() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = SH_PAGE_STREAM_MAX + SH_PAGE_EXTENT_STREAM_MAX - 1;
    let mut sh = [0u8; 32];
    sh[0] = 0x38;
    let ents: Vec<_> = (1..=n as u64).map(Fk).collect();
    let mut sh_gap = [0u8; 32];
    sh_gap[0] = 0x38;
    sh_gap[1] = 0x01;
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    push_chain(&mut session, sh_gap, &[Fk(1), Fk(2)]);
    seal_session(&t, 0, session);
    let (base, last0, n0) = extent_meta(&t, &sh);
    assert_eq!(n0, 2);
    put_create(&t, rec(sh, n as u64 + 1, 0));
    let (_, last1, _) = extent_meta(&t, &sh);
    assert_ne!(last1, base + u64::from(n0 - 1) * SH_PAGE_SIZE as u64);
    assert_ne!(last1, last0);
    assert!(t.unlink_create(&sh, Fk(n as u64 + 1), 0).unwrap());
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), n);
    assert_eq!(got.last().map(|e| e.0), Some(Fk(n as u64)));
}

/// A torn tail write rolls back to the pre-unlink page on open.
#[test]
fn extent_torn_tail_restores_on_open() {
    let dir = tmp();
    let n = (SH_PAGE_STREAM_MAX as u64).saturating_add(10);
    let mut sh = [0u8; 32];
    sh[0] = 0x33;
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        let ents: Vec<_> = (1..=n).map(Fk).collect();
        let mut session = t.pack_shard_session(0).unwrap();
        push_chain(&mut session, sh, &ents);
        seal_session(&t, 0, session);
        t.test_tear_extent_tail(&sh).unwrap();
    }
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), n as usize);
    assert_eq!(got.first().map(|e| e.0), Some(Fk(1)));
    assert_eq!(got.last().map(|e| e.0), Some(Fk(n)));
    assert!(
        matches!(
            t.head_value(&sh).unwrap().unwrap(),
            ShHeadValue::Extent { .. }
        ),
        "open restores the head word, not the empty word written after the tear"
    );
}

/// Removing a create that is not the tail still leaves a readable key.
#[test]
fn extent_middle_unlink_roundtrips() {
    let dir = tmp();
    let n = (SH_PAGE_STREAM_MAX as u64).saturating_mul(2);
    let mut sh = [0u8; 32];
    sh[0] = 0x34;
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        let ents: Vec<_> = (1..=n).map(Fk).collect();
        let mut session = t.pack_shard_session(0).unwrap();
        push_chain(&mut session, sh, &ents);
        seal_session(&t, 0, session);
        assert!(t.unlink_create(&sh, Fk(10), 0).unwrap());
        let got = t.entries(&sh).unwrap();
        assert_eq!(got.len(), (n - 1) as usize);
        assert!(got.iter().all(|e| e.0 != Fk(10)));
        t.flush().unwrap();
    }
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), (n - 1) as usize);
    assert!(got.iter().all(|e| e.0 != Fk(10)));
}

#[test]
fn append_rejects_extent_page_that_is_not_ver2() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = SH_PAGE_STREAM_MAX as u64;
    let mut sh = [0u8; 32];
    sh[0] = 0x35;
    let ents: Vec<_> = (1..=n).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    seal_session(&t, 0, session);
    let last_page = match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => last_page,
        other => panic!("expected extent, got {other:?}"),
    };
    let mut page = [0u8; SH_PAGE_SIZE];
    t.body().read_at(last_page, &mut page).unwrap();
    page[0] = 0;
    t.body().write_at(last_page, &page).unwrap();
    let err = t.put_create_batch_append(&[rec(sh, n + 1, 0)]).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("scripthash extent last page not ver=2"),
        "{msg}"
    );
}

/// Dropping a whole tail page must not break a history read that still
/// names the old head.
#[test]
fn extent_whole_page_drop_stays_readable() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = (SH_PAGE_STREAM_MAX as u64).saturating_mul(2);
    let mut sh = [0u8; 32];
    sh[0] = 0x39;
    let ents: Vec<_> = (1..=n).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    seal_session(&t, 0, session);
    t.watch_readable_during_unlink(true);
    assert!(t.unlink_create(&sh, Fk(n), 0).unwrap());
    assert!(
        !t.readable_broke(),
        "a reader of the published head saw a broken extent"
    );
    t.watch_readable_during_unlink(false);
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), (n - 1) as usize);
    assert_eq!(got.last().map(|e| e.0), Some(Fk(n - 1)));
}

/// `extent_n` past the real chain is a hint. The ver=2 page is still the tail.
#[test]
fn append_accepts_inflated_extent_tail() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x7d]);
    let n = 600u32;
    let many: Vec<_> = (1..=n).map(|v| rec(sh, u64::from(v), v)).collect();
    t.put_create_batch_append(&many).unwrap();
    let last_page = match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => last_page,
        other => panic!("expected extent, got {other:?}"),
    };
    let mut page = [0u8; SH_PAGE_SIZE];
    t.ovf_file().read_at(last_page, &mut page).unwrap();
    let arr = sh_page_as_array_mut(&mut page).unwrap();
    let (base, pages) = sh_page_extent(arr).unwrap().expect("ver=2 last page");
    let over = (64 * 1024 * 1024 / SH_PAGE_SIZE as u64) as u32 + 1;
    assert!(over > pages);
    sh_page_set_extent(arr, base, over).unwrap();
    t.ovf_file().write_at(last_page, &page).unwrap();
    put_create(&t, rec(sh, u64::from(n) + 1, 0));
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), n as usize + 1);
    assert_eq!(got.last().map(|e| e.0), Some(Fk(u64::from(n) + 1)));
}

/// A linked tail popped from the page freelist may sit below the extent.
#[test]
fn append_accepts_linked_tail_below_the_extent() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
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
        "freed page {a_page} must sit below the extent end {end}"
    );
    assert!(t.unlink_creates(&sh_a, &a_ents).unwrap());
    put_create(&t, rec(sh, n as u64 + 1, 0));
    let (_, last, _) = extent_meta(&t, &sh);
    assert!(
        last < end,
        "linked tail {last} should sit below the stamped end {end} (freed page {a_page})"
    );
    put_create(&t, rec(sh, n as u64 + 2, 0));
    assert_eq!(t.entries(&sh).unwrap().len(), n + 2);
}

fn zero_n_fks(body: &rbitcoin_store::file::TableFile, off: u64) {
    let mut page = [0u8; SH_PAGE_SIZE];
    body.read_at(off, &mut page).unwrap();
    page[SH_PAGE_OFF_N_FKS..SH_PAGE_OFF_N_FKS + 2].copy_from_slice(&0u16.to_le_bytes());
    body.write_at(off, &page).unwrap();
}

/// A head page emptied before the predecessor is rewritten is still the tail.
/// Unlink walks it and drops the suffix from the page that still holds creates.
#[test]
fn extent_empty_head_unlink_walks_to_the_predecessor() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = (SH_PAGE_STREAM_MAX as u64).saturating_mul(2);
    let mut sh = [0u8; 32];
    sh[0] = 0x3b;
    let ents: Vec<_> = (1..=n).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    seal_session(&t, 0, session);
    let (base, last, _) = extent_meta(&t, &sh);
    assert_ne!(last, base, "the head page must have a predecessor");
    zero_n_fks(t.body(), last);
    let before = t.entries(&sh).unwrap();
    assert!(!before.is_empty(), "the predecessor still holds creates");
    let drop_fk = before.last().unwrap().0;
    assert!(t.unlink_create(&sh, drop_fk, 0).unwrap());
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), before.len() - 1);
    assert!(got.iter().all(|e| e.0 != drop_fk));
    assert_eq!(got.last().map(|e| e.0), Some(Fk(drop_fk.0 - 1)));
}

/// The tail's creates are gone and the only earlier page is empty, so the key goes.
#[test]
fn extent_empty_predecessor_drops_the_key() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = (SH_PAGE_STREAM_MAX as u64).saturating_mul(2);
    let mut sh = [0u8; 32];
    sh[0] = 0x3c;
    let ents: Vec<_> = (1..=n).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    seal_session(&t, 0, session);
    let (base, last, _) = extent_meta(&t, &sh);
    assert_ne!(last, base);
    zero_n_fks(t.body(), base);
    let tail = t.entries(&sh).unwrap();
    assert!(!tail.is_empty());
    assert!(tail.iter().all(|e| e.0 .0 > 1));
    let mut remove: Vec<Fk> = tail.iter().map(|e| e.0).collect();
    remove.push(Fk(1));
    assert!(t.unlink_creates(&sh, &remove).unwrap());
    assert!(t.entries(&sh).unwrap().is_empty());
}

/// An empty one-page extent has no create to drop.
#[test]
fn extent_empty_only_page_unlink_is_absent() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = 2100u64;
    let mut sh = [0u8; 32];
    sh[0] = 0x3d;
    let ents: Vec<_> = (1..=n).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    seal_session(&t, 0, session);
    let (base, last, pages) = extent_meta(&t, &sh);
    assert_eq!(pages, 1);
    assert_eq!(last, base);
    zero_n_fks(t.body(), last);
    assert!(!t.unlink_create(&sh, Fk(1), 0).unwrap());
    assert!(t.entries(&sh).unwrap().is_empty());
}

/// A page that still names a successor is not the tail.
#[test]
fn append_rejects_a_page_that_still_has_a_successor() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = 2100u64;
    let mut sh = [0u8; 32];
    sh[0] = 0x3e;
    let ents: Vec<_> = (1..=n).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    seal_session(&t, 0, session);
    let last = match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => last_page,
        other => panic!("expected extent, got {other:?}"),
    };
    let mut page = [0u8; SH_PAGE_SIZE];
    t.body().read_at(last, &mut page).unwrap();
    sh_page_set_next(sh_page_as_array_mut(&mut page).unwrap(), last).unwrap();
    t.body().write_at(last, &page).unwrap();
    let err = t.put_create_batch_append(&[rec(sh, n + 1, 0)]).unwrap_err();
    assert!(
        err.to_string()
            .contains("scripthash extent last page is not the extent tail"),
        "{err}"
    );
}

/// A zero creates counter is recounted from the pages before the new create lands.
#[test]
fn append_recounts_when_the_creates_counter_is_zero() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = 2100u64;
    let mut sh = [0u8; 32];
    sh[0] = 0x3f;
    let ents: Vec<_> = (1..=n).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    seal_session(&t, 0, session);
    let last = match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => last_page,
        other => panic!("expected extent, got {other:?}"),
    };
    let mut page = [0u8; SH_PAGE_SIZE];
    t.body().read_at(last, &mut page).unwrap();
    sh_page_set_extent_creates(sh_page_as_array_mut(&mut page).unwrap(), 0);
    t.body().write_at(last, &page).unwrap();
    put_create(&t, rec(sh, n + 1, 0));
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), n as usize + 1);
    assert_eq!(got.last().map(|e| e.0), Some(Fk(n + 1)));
}

/// An empty tail whose creates counter is also zero still accepts one create.
#[test]
fn append_accepts_an_empty_tail_with_a_zero_creates_counter() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let n = 2100u64;
    let mut sh = [0u8; 32];
    sh[0] = 0x40;
    let ents: Vec<_> = (1..=n).map(Fk).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    seal_session(&t, 0, session);
    let last = match t.head_value(&sh).unwrap().unwrap() {
        ShHeadValue::Extent { last_page } => last_page,
        other => panic!("expected extent, got {other:?}"),
    };
    zero_n_fks(t.body(), last);
    let mut page = [0u8; SH_PAGE_SIZE];
    t.body().read_at(last, &mut page).unwrap();
    sh_page_set_extent_creates(sh_page_as_array_mut(&mut page).unwrap(), 0);
    t.body().write_at(last, &page).unwrap();
    put_create(&t, rec(sh, n + 1, 0));
    let got = t.entries(&sh).unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].0, Fk(n + 1));
}

/// Two slab unlinks publish both heads, then free. Reopen sees both.
#[test]
fn unlink_batch_publishes_both_heads() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let a = script_hash(&[0x61]);
    let b = script_hash(&[0x62]);
    for i in 1..=3u64 {
        put_create(&t, rec(a, i, i as u32));
        put_create(&t, rec(b, i + 10, i as u32));
    }
    t.unlink_creates_batch(&[(a, vec![Fk(2)]), (b, vec![Fk(12)])])
        .unwrap();
    assert_eq!(t.entries(&a).unwrap().len(), 2);
    assert!(t.entries(&a).unwrap().iter().all(|e| e.0 != Fk(2)));
    assert_eq!(t.entries(&b).unwrap().len(), 2);
    assert!(t.entries(&b).unwrap().iter().all(|e| e.0 != Fk(12)));
    t.flush().unwrap();
    drop(t);
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(t.entries(&a).unwrap().len(), 2);
    assert_eq!(t.entries(&b).unwrap().len(), 2);
}

/// A batch that names one scripthash twice removes every fk it names.
#[test]
fn unlink_batch_merges_a_repeated_scripthash() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let a = script_hash(&[0x65]);
    for i in 1..=3u64 {
        put_create(&t, rec(a, i, i as u32));
    }
    t.unlink_creates_batch(&[(a, vec![Fk(1)]), (a, vec![Fk(2)])])
        .unwrap();
    let fks =
        |t: &ScriptHashTable| -> Vec<Fk> { t.entries(&a).unwrap().iter().map(|e| e.0).collect() };
    assert_eq!(fks(&t), vec![Fk(3)]);
    t.flush().unwrap();
    drop(t);
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(fks(&t), vec![Fk(3)]);
}

/// Two frees on one body take one device barrier, then one alloc header.
#[test]
fn unlink_batch_syncs_one_body_once() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let a = script_hash(&[0x63]);
    let b = script_hash(&[0x64]);
    for i in 1..=3u64 {
        put_create(&t, rec(a, i, i as u32));
        put_create(&t, rec(b, i + 10, i as u32));
    }
    let handle = t.ovf_file().io_handle();
    struct Disarm(rbitcoin_store::io_handle::IoHandle);
    impl Drop for Disarm {
        fn drop(&mut self) {
            rbitcoin_store::io_handle::disarm_pwrite(self.0);
        }
    }
    let _disarm = Disarm(handle);
    // Header-drop, payload, then one free-list barrier for both keys. A
    // fourth sync is the per-key loop.
    rbitcoin_store::io_handle::arm_fail_sync_after(handle, 3, 1);
    t.unlink_creates_batch(&[(a, vec![Fk(2)]), (b, vec![Fk(12)])])
        .unwrap();
    assert_eq!(t.entries(&a).unwrap().len(), 2);
    assert_eq!(t.entries(&b).unwrap().len(), 2);
}

/// Two ingest-head rewrites share one page image. The batch syncs the head
/// once, as the body barrier, and leaves no sidecar. A second sync fails.
#[test]
fn unlink_batch_syncs_the_ingest_head_once() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let a = script_hash(&[0x65]);
    let b = script_hash(&[0x66]);
    for i in 1..=3u64 {
        put_create(&t, rec(a, i, i as u32));
        put_create(&t, rec(b, i + 10, i as u32));
    }
    let (handle, ahead) = {
        let g = t.ingest.lock().unwrap();
        let head = g.as_ref().unwrap();
        let path = head.file.path.clone();
        let mut name = path.file_name().unwrap().to_os_string();
        name.push(".ahead");
        let ahead = path.parent().unwrap().join(name);
        (head.file.io_handle(), ahead)
    };
    struct Disarm(rbitcoin_store::io_handle::IoHandle);
    impl Drop for Disarm {
        fn drop(&mut self) {
            rbitcoin_store::io_handle::disarm_pwrite(self.0);
        }
    }
    let _disarm = Disarm(handle);
    rbitcoin_store::io_handle::arm_fail_sync_after(handle, 1, 1);
    t.unlink_creates_batch(&[(a, vec![Fk(2)]), (b, vec![Fk(12)])])
        .unwrap();
    assert_eq!(t.entries(&a).unwrap().len(), 2);
    assert_eq!(t.entries(&b).unwrap().len(), 2);
    assert!(!ahead.exists(), "ingest ahead sidecar still present");
}

/// Covered ingest rows share one head barrier. A second sync is the per-key clear.
#[test]
fn drop_ingest_covered_by_packed_main_syncs_the_head_once() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let a = script_hash(&[0x21]);
    let b = script_hash(&[0x22]);
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, a, &[Fk(1)]);
    push_chain(&mut session, b, &[Fk(2)]);
    seal_session(&t, 0, session);
    put_create(&t, rec(script_hash(&[0x23]), 3, 0));
    {
        let g = t.ingest.lock().unwrap();
        let head = g.as_ref().unwrap();
        head.insert(&a, &ShHeadValue::inline_one(Fk(11))).unwrap();
        head.insert(&b, &ShHeadValue::inline_one(Fk(12))).unwrap();
    }
    let (handle, ahead) = {
        let g = t.ingest.lock().unwrap();
        let head = g.as_ref().unwrap();
        let path = head.file.path.clone();
        let mut name = path.file_name().unwrap().to_os_string();
        name.push(".ahead");
        (head.file.io_handle(), path.parent().unwrap().join(name))
    };
    struct Disarm(rbitcoin_store::io_handle::IoHandle);
    impl Drop for Disarm {
        fn drop(&mut self) {
            rbitcoin_store::io_handle::disarm_pwrite(self.0);
        }
    }
    let _disarm = Disarm(handle);
    rbitcoin_store::io_handle::arm_fail_sync_after(handle, 1, 1);
    t.drop_ingest_covered_by_packed_main(0).unwrap();
    assert!(t
        .ingest
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .get(&a)
        .unwrap()
        .is_none());
    assert!(t
        .ingest
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .get(&b)
        .unwrap()
        .is_none());
    assert!(!ahead.exists(), "ingest ahead sidecar still present");
}

/// A sealed-overflow unlink does not sync ingest, so it must leave an
/// outstanding ingest `.ahead` image in place.
#[test]
fn sealed_unlink_keeps_an_outstanding_ingest_ahead() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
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

#[test]
fn reinit_clears_head_when_live_count_already_zero() {
    // Crash mid-finish: heads durable, alloc live_count still 0.
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let mut sh = [0u8; 32];
    sh[0] = 0x7e;
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &[Fk(42)]);
    seal_session(&t, 0, session);
    assert!(!t.head_is_empty());
    t.test_zero_live_count_keep_head().unwrap();
    assert_eq!(t.entry_count(), 0);
    assert!(!t.head_is_empty());
    t.reinit_empty_for_cold_materialize().unwrap();
    assert!(t.head_is_empty());
    assert_eq!(t.entry_count(), 0);
}

/// A key first seen after the pack lives in the ingest head, which is looked
/// up before main. A cold re-init that kept it would serve the old chain and
/// add the repacked one on top.
#[test]
fn reinit_drops_a_key_first_seen_after_the_pack() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let packed = script_hash(&[0x71]);
    let late = script_hash(&[0x72]);
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, packed, &[Fk(42)]);
    seal_session(&t, 0, session);
    put_create(&t, rec(late, 7, 1));
    put_create(&t, rec(late, 8, 2));
    assert_eq!(t.entries(&late).unwrap().len(), 2, "late key is indexed");
    t.reinit_empty_for_cold_materialize().unwrap();
    assert!(t.head_is_empty());
    assert!(t.entries(&late).unwrap().is_empty(), "late key is gone");
    assert!(t.entries(&packed).unwrap().is_empty());
}

#[test]
fn open_discards_legacy_head_and_keeps_runs() {
    {
        let dir = tmp();
        let _t = ScriptHashTable::create_tiny(&dir).unwrap();
        drop(_t);
        std::fs::create_dir_all(dir.join("scripthash.head")).unwrap();
        std::fs::write(dir.join("scripthash.head").join("00"), b"leftover-oa").unwrap();

        let runs_dir = dir.join("scripthash.runs");
        std::fs::create_dir_all(&runs_dir).unwrap();
        std::fs::write(runs_dir.join("000001.run"), b"leftover").unwrap();

        ScriptHashTable::open_tiny(&dir).unwrap();
        assert!(!dir.join("scripthash.head").exists());
        assert_eq!(
            std::fs::read(runs_dir.join("000001.run")).unwrap(),
            b"leftover"
        );
    }
}

#[test]
fn open_discards_legacy_head_without_runs() {
    {
        let dir = tmp();
        let _t = ScriptHashTable::create_tiny(&dir).unwrap();
        drop(_t);
        std::fs::create_dir_all(dir.join("scripthash.head")).unwrap();
        std::fs::write(dir.join("scripthash.head").join("00"), b"leftover-oa").unwrap();
        ScriptHashTable::open_tiny(&dir).unwrap();
        assert!(!dir.join("scripthash.head").exists());
    }
}

#[test]
fn for_each_live_create_skips_unlinked() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x51]);
    t.put_create_batch_append(&[rec(sh, 1, 0), rec(sh, 2, 0), rec(sh, 3, 0)])
        .unwrap();
    t.unlink_create(&sh, Fk(2), 0).unwrap();
    let mut seen = Vec::new();
    t.for_each_live_create(|c| seen.push(c.0)).unwrap();
    seen.sort_unstable();
    assert_eq!(seen, vec![1, 3]);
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

#[test]
fn unsorted_collect_unique_keys_per_shard() {
    {
        let dir = tmp();
        let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
        let n_shards = s.scripthash.head_shard_count();
        let script = vec![0x51];
        let mut txid_a = [0u8; 32];
        txid_a[0] = 1;
        let mut txid_b = [0u8; 32];
        txid_b[0] = 2;
        s.put_tx_full_batch_indexed(&[class_a_coinbase(txid_a, script.clone())], true)
            .unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase(txid_b, script.clone())], true)
            .unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([3u8; 32], vec![0x52])], true)
            .unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([4u8; 32], vec![0x53])], true)
            .unwrap();
        let udir = dir.join("unsorted");
        rbitcoin_log::capture_logs(true);
        let out =
            rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 2, None).unwrap();
        let logs = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        let info: Vec<&str> = logs
            .iter()
            .filter_map(|(level, m)| (*level == rbitcoin_log::Level::Info).then_some(m.as_str()))
            .collect();
        assert!(
            info.iter()
                .any(|m| m.contains("scripthash keys collect start workers=")
                    && m.contains("budget_MiB=")),
            "keys collect workers and budget, got {info:?}"
        );
        let merge_starts: Vec<&str> = info
            .iter()
            .copied()
            .filter(|m| m.contains("scripthash keys merge start"))
            .collect();
        assert_eq!(merge_starts.len(), 1, "one keys merge start, got {info:?}");
        assert!(
            merge_starts[0].contains("n_shards=") && merge_starts[0].contains("workers="),
            "keys merge start workers, got {info:?}"
        );
        assert!(
            info.iter().any(|m| {
                m.contains("scripthash keys merge shard=")
                    && m.contains("fold=")
                    && m.contains("bdz=")
            }),
            "live merge shard fold/bdz, got {info:?}"
        );
        assert_eq!(out.per_shard.len(), n_shards);
        assert!(unsorted_done_last_fk(&udir, n_shards).is_some());
        assert!(udir.join("DONE.keys").is_file());
        let magic = std::fs::read(udir.join("DONE.keys")).unwrap();
        assert_eq!(&magic[0..8], b"SHKEYS02");
        assert!(!udir.join("DONE").is_file());
        let sh_dupe = script_hash(&script);
        let si = prefix_shard_of(&sh_dupe, n_shards);
        assert!(
            !unsorted_keys_path(&udir, si).exists(),
            "RAM merge unlinks keys/{si:02x}"
        );
        let base = ShFiles::CREATES.main_shard(s.path(), si, n_shards);
        let h = MphfHead::open(&base).unwrap();
        let k_script = head_key_from_full(&sh_dupe);
        assert_eq!(h.get(&k_script).unwrap().unwrap(), ShHeadValue::Empty);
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
            assert!(
                !unsorted_keys_path(&udir, shard).exists(),
                "keys unlinked after head + fuse"
            );
        }
    }
}

#[test]
fn keys_merge_seals_head_and_multi_fuse_without_keys_file() {
    {
        let dir = tmp();
        let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
        let n_shards = s.scripthash.head_shard_count();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], vec![0x51])], true)
            .unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([2u8; 32], vec![0x51])], true)
            .unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([3u8; 32], vec![0x52])], true)
            .unwrap();
        let udir = rbitcoin_store::unsorted_shard_dir(s.path());
        let out =
            rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
        let sh_dupe = script_hash(&[0x51]);
        let si = prefix_shard_of(&sh_dupe, n_shards);
        assert!(
            !unsorted_keys_path(&udir, si).exists(),
            "merge folds spills to head + fuse and unlinks keys/NN/"
        );
        let base = ShFiles::CREATES.main_shard(s.path(), si, n_shards);
        assert!(MphfHead::exists(&base), "map fold writes scripthash.head");
        assert!(
            unsorted_multi_fuse_path(&udir, si).is_file(),
            "dupe mix64 lands in multi fuse8, not a unique keys file"
        );
        assert_eq!(out.per_shard[si], 2, "dupe script + distinct script");
        let h = MphfHead::open(&base).unwrap();
        let k_dupe = head_key_from_full(&sh_dupe);
        assert_eq!(h.get(&k_dupe).unwrap().unwrap(), ShHeadValue::Empty);
        assert_eq!(
            h.get(&head_key_from_full(&script_hash(&[0x52])))
                .unwrap()
                .unwrap(),
            ShHeadValue::inline_one(Fk(3))
        );
    }
}

#[test]
fn leftover_shunsrt3_has_no_done_keys_and_recollects() {
    {
        let dir = tmp();
        let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], vec![0x51])], true)
            .unwrap();
        let n_shards = s.scripthash.head_shard_count();
        let udir = rbitcoin_store::unsorted_shard_dir(s.path());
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
        assert!(udir.join("DONE.keys").is_file());
        assert!(!udir.join("DONE").is_file());
        assert!(!unsorted_shard_path(&udir, 0).is_file());
        assert!(
            !unsorted_keys_path(&udir, 0).exists(),
            "recollect merge writes head, not keys"
        );
        let base = ShFiles::CREATES.main_shard(s.path(), 0, n_shards);
        assert!(MphfHead::exists(&base));
    }
}

#[test]
fn mphf_from_keys_unlinks_key_file_and_hits() {
    {
        let dir = tmp();
        let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], vec![0x51])], true)
            .unwrap();
        let n_shards = s.scripthash.head_shard_count();
        let udir = rbitcoin_store::unsorted_shard_dir(s.path());
        rbitcoin_log::capture_logs(true);
        rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
        seal_mphf_from_keys(&s.scripthash, &udir, n_shards, None).unwrap();
        let logs = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        let sh = script_hash(&[0x51]);
        let si = prefix_shard_of(&sh, n_shards);
        let info: Vec<&str> = logs
            .iter()
            .filter_map(|(level, m)| (*level == rbitcoin_log::Level::Info).then_some(m.as_str()))
            .collect();
        assert_eq!(
            info.iter()
                .filter(|m| m.contains("scripthash keys merge start"))
                .count(),
            1,
            "one keys merge start, got {info:?}"
        );
        assert!(
            info.iter().any(|m| {
                m.contains(&format!("scripthash keys merge shard={si:02x}"))
                    && m.contains("fold=")
                    && m.contains("bdz=")
            }),
            "live merge shard fold/bdz, got {info:?}"
        );
        assert!(
            !unsorted_keys_path(&udir, si).exists(),
            "keys dir unlinked after MPHF"
        );
        let base = ShFiles::CREATES.main_shard(s.path(), si, n_shards);
        assert!(MphfHead::exists(&base));
        assert!(!MphfHead::exists(&unsorted_mphf_base(&udir, si)));
        let h = MphfHead::open(&base).unwrap();
        let key = head_key_from_full(&sh);
        assert!(h.slot_for_key16(&key).is_ok());
        let val = h.get(&key).unwrap().unwrap();
        assert_eq!(val, ShHeadValue::inline_one(Fk(1)));
        assert!(
            s.scripthash.unsealed_main_shards().contains(&si),
            "head files are not a pack seal"
        );
        assert!(
            !unsorted_multi_fuse_path(&udir, si).is_file(),
            "single key is not a fuse8"
        );
    }
}

#[test]
fn mphf_from_keys_multi_is_empty_and_existing_head_does_not_skip_pack() {
    {
        let dir = tmp();
        let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], vec![0x51])], true)
            .unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([2u8; 32], vec![0x51])], true)
            .unwrap();
        let n_shards = s.scripthash.head_shard_count();
        let udir = rbitcoin_store::unsorted_shard_dir(s.path());
        rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
        seal_mphf_from_keys(&s.scripthash, &udir, n_shards, None).unwrap();
        let sh = script_hash(&[0x51]);
        let si = prefix_shard_of(&sh, n_shards);
        let base = ShFiles::CREATES.main_shard(s.path(), si, n_shards);
        let h = MphfHead::open(&base).unwrap();
        let key = head_key_from_full(&sh);
        assert!(h.get(&key).unwrap().unwrap().is_empty());
        drop(h);
        assert!(
            unsorted_multi_fuse_path(&udir, si).is_file(),
            "0xFFFF key writes unsorted/multi fuse8"
        );
        let fuse = SealedFuse8::read_from(&unsorted_multi_fuse_path(&udir, si)).unwrap();
        assert!(fuse.contains(mix_key16(&key)));
        assert!(s.scripthash.unsealed_main_shards().contains(&si));
        s.scripthash.reinit_empty_for_cold_materialize().unwrap();
        assert!(
            s.scripthash.unsealed_main_shards().contains(&si),
            "RAM unsealed after reinit even if head files exist"
        );
        assert!(MphfHead::exists(&base));
        std::fs::remove_file(udir.join("DONE.keys")).unwrap();
        rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
        seal_mphf_from_keys(&s.scripthash, &udir, n_shards, None).unwrap();
        let h = MphfHead::open(&base).unwrap();
        assert!(h.get(&key).unwrap().unwrap().is_empty());
        assert!(s.scripthash.unsealed_main_shards().contains(&si));
    }
}

#[test]
fn postings_collect_fuse_hits_skip_singles_and_logs_workers() {
    {
        let dir = tmp();
        let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
        let n_shards = s.scripthash.head_shard_count();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], vec![0x51])], true)
            .unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([2u8; 32], vec![0x51])], true)
            .unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([3u8; 32], vec![0x52])], true)
            .unwrap();
        let udir = rbitcoin_store::unsorted_shard_dir(s.path());
        rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 2, None).unwrap();
        seal_mphf_from_keys(&s.scripthash, &udir, n_shards, None).unwrap();
        rbitcoin_log::capture_logs(true);
        rbitcoin_store::scripthash_materialize::collect_posts_covering(
            &s.txs,
            &s.scripthash,
            &udir,
            2,
            false,
            None,
        )
        .unwrap();
        let logs = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        let info: Vec<&str> = logs
            .iter()
            .filter_map(|(level, m)| (*level == rbitcoin_log::Level::Info).then_some(m.as_str()))
            .collect();
        assert!(
            info.iter()
                .any(|m| m.contains("scripthash postings collect start workers=")
                    && m.contains("budget_MiB=")),
            "postings workers and budget, got {info:?}"
        );
        let k_multi = head_key_from_full(&script_hash(&[0x51]));
        let k_single = head_key_from_full(&script_hash(&[0x52]));
        let si = prefix_shard_of(&script_hash(&[0x51]), n_shards);
        let posted = decode_post_keys(&udir, si);
        assert!(
            posted.contains(&k_multi),
            "multi creates land in post, got {posted:?}"
        );
        let n_single = posted.iter().filter(|k| **k == k_single).count();
        assert!(
            n_single <= 1,
            "single is fuse-miss or at most an FP, got {n_single}"
        );
    }
}

#[test]
fn pack_slot_stream_leaves_recs_empty_and_roundtrips() {
    let dir = tmp();
    let t = four_shard_dir_table(&dir);
    let n_shards = t.head_shard_count();
    let (low, high) = two_scripts_same_shard_reverse_hash(0, n_shards);
    let sh_lo = script_hash(&low);
    let sh_hi = script_hash(&high);
    let k_lo = head_key_from_full(&sh_lo);
    let k_hi = head_key_from_full(&sh_hi);
    let base = ShFiles::CREATES.main_shard(t.store_dir(), 0, n_shards);
    MphfHead::write_pack8(&base, &[(k_lo, 0), (k_hi, 0)]).unwrap();
    let head = MphfHead::open(&base).unwrap();
    let slot_lo = head.slot_for_key16(&k_lo).unwrap();
    let slot_hi = head.slot_for_key16(&k_hi).unwrap();
    drop(head);
    let mut session = t.pack_shard_session(0).unwrap();
    session.push_sorted_slot_fk(slot_lo, Fk(2)).unwrap();
    session.push_sorted_slot_fk(slot_lo, Fk(5)).unwrap();
    session.push_sorted_slot_fk(slot_hi, Fk(4)).unwrap();
    session.push_sorted_slot_fk(slot_hi, Fk(8)).unwrap();
    let pack = session.finish_pack().unwrap();
    assert!(
        pack.recs.is_empty(),
        "slot pack must not store a dummy key, recs={}",
        pack.recs.len()
    );
    assert_eq!(pack.slot_words.len(), 2);
    assert!(pack.slot_words.iter().any(|(s, _)| *s == slot_lo));
    assert!(pack.slot_words.iter().any(|(s, _)| *s == slot_hi));
    t.publish_packed_shard(0, pack).unwrap();
    let fks = |sh: &[u8; 32]| -> Vec<u64> {
        t.entries(sh).unwrap().into_iter().map(|e| e.0 .0).collect()
    };
    assert_eq!(fks(&sh_lo), vec![2, 5]);
    assert_eq!(fks(&sh_hi), vec![4, 8]);
}

#[test]
fn unsorted_pack_sorts_numeric_fk_and_keeps_all_creates() {
    {
        let dir = tmp();
        let sh_dir = dir.join("sh4");
        std::fs::create_dir_all(&sh_dir).unwrap();
        let table = four_shard_dir_table(&sh_dir);
        let n_shards = 4usize;
        let udir = sh_dir.join(UNSORTED_SHARD_DIR);
        std::fs::create_dir_all(udir.join("keys")).unwrap();
        std::fs::create_dir_all(udir.join("post")).unwrap();
        let (low, high) = two_scripts_same_shard_reverse_hash(1, n_shards);
        let sh_lo = script_hash(&low);
        let sh_hi = script_hash(&high);
        let k_lo = head_key_from_full(&sh_lo);
        let k_hi = head_key_from_full(&sh_hi);
        write_keys_spill_entries(&udir, 1, 0, &[(k_lo, None), (k_hi, None)]).unwrap();
        for shard in [0usize, 2, 3] {
            write_keys_spill_entries(&udir, shard, 0, &[]).unwrap();
        }
        seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
        drop(MphfHead::open(ShFiles::CREATES.main_shard(&sh_dir, 1, n_shards)).unwrap());
        write_post_spill_entries(&udir, 1, 0, &[(k_hi, &[2u64][..]), (k_lo, &[3u64, 1][..])])
            .unwrap();
        write_post_spill_entries(&udir, 1, 1, &[(k_hi, &[256u64][..])]).unwrap();
        rbitcoin_log::capture_logs(true);
        let mat = materialize_sh_from_unsorted(&table, &udir, 1, None).unwrap();
        let logs = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        assert_eq!(mat.creates, 4, "null and duplicate (sh,fk) must not pack");
        assert_eq!(mat.keys, 2);
        let done: Vec<&str> = logs
            .iter()
            .filter_map(|(level, m)| {
                (*level == rbitcoin_log::Level::Info
                    && m.contains("scripthash unsorted pack shard="))
                .then_some(m.as_str())
            })
            .collect();
        assert_eq!(done.len(), 4, "one finish line per shard, got {logs:?}");
        let mut lo: Vec<u64> = table
            .entries(&sh_lo)
            .unwrap()
            .into_iter()
            .map(|e| e.0 .0)
            .collect();
        lo.sort_unstable();
        assert_eq!(lo, vec![1, 3]);
        let mut hi: Vec<u64> = table
            .entries(&sh_hi)
            .unwrap()
            .into_iter()
            .map(|e| e.0 .0)
            .collect();
        hi.sort_unstable();
        assert_eq!(
            hi,
            vec![2, 256],
            "fk 256 must sort after 2 after reconstruct from two segments"
        );
    }
}

#[test]
fn unsorted_pack_skips_one_fk_fuse_fp_and_rewrites_multi() {
    {
        let dir = tmp();
        let sh_dir = dir.join("sh4");
        std::fs::create_dir_all(&sh_dir).unwrap();
        let table = four_shard_dir_table(&sh_dir);
        let n_shards = 4usize;
        let udir = sh_dir.join(UNSORTED_SHARD_DIR);
        std::fs::create_dir_all(udir.join("keys")).unwrap();
        std::fs::create_dir_all(udir.join("post")).unwrap();
        let script_fp = script_for_prefix_shard(1, n_shards);
        let script_multi = script_for_prefix_shard(2, n_shards);
        let sh_fp = script_hash(&script_fp);
        let sh_multi = script_hash(&script_multi);
        let k_fp = head_key_from_full(&sh_fp);
        let k_multi = head_key_from_full(&sh_multi);
        write_keys_spill_entries(&udir, 1, 0, &[(k_fp, Some(Fk(7)))]).unwrap();
        write_keys_spill_entries(&udir, 2, 0, &[(k_multi, None)]).unwrap();
        for shard in [0usize, 3] {
            write_keys_spill_entries(&udir, shard, 0, &[]).unwrap();
        }
        seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
        let bump_fp = table.bodies[1].logical_len();
        write_post_spill_entries(&udir, 1, 0, &[(k_fp, &[7u64][..])]).unwrap();
        write_post_spill_entries(&udir, 2, 0, &[(k_multi, &[10u64, 11][..])]).unwrap();
        rbitcoin_log::capture_logs(true);
        let mat = materialize_sh_from_unsorted(&table, &udir, 2, None).unwrap();
        let logs = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        let info: Vec<&str> = logs
            .iter()
            .filter_map(|(level, m)| (*level == rbitcoin_log::Level::Info).then_some(m.as_str()))
            .collect();
        assert!(
            info.iter()
                .any(|m| m.contains("scripthash unsorted pack start") && m.contains("workers=2")),
            "pack start workers, got {info:?}"
        );
        if let Some(pack_done_idx) = info
            .iter()
            .position(|m| m.contains("scripthash unsorted pack done"))
        {
            if let Some(first_shard_idx) = info
                .iter()
                .position(|m| m.contains("scripthash unsorted pack shard="))
            {
                assert!(
                    first_shard_idx < pack_done_idx,
                    "pack shard line before pack done, got {info:?}"
                );
            }
        }
        assert_eq!(
            table.unsealed_main_shards().len(),
            0,
            "pack_workers=2 must finish every unsealed shard"
        );
        assert_eq!(
            table.bodies[1].logical_len(),
            bump_fp,
            "1-fk skip must not grow body"
        );
        assert_eq!(
            table
                .entries(&sh_fp)
                .unwrap()
                .into_iter()
                .map(|e| e.0 .0)
                .collect::<Vec<_>>(),
            vec![7]
        );
        let mut multi: Vec<u64> = table
            .entries(&sh_multi)
            .unwrap()
            .into_iter()
            .map(|e| e.0 .0)
            .collect();
        multi.sort_unstable();
        assert_eq!(multi, vec![10, 11]);
        let h = MphfHead::open(ShFiles::CREATES.main_shard(&sh_dir, 2, n_shards)).unwrap();
        let val = h.get(&k_multi).unwrap().unwrap();
        assert!(!val.is_empty(), "2+ fks rewrite Empty → body");
        assert!(mat.creates >= 2);
    }
}

#[test]
fn unsorted_combined_skips_collect_when_done_and_resumes_unsealed() {
    {
        let dir = tmp();
        let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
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
        let sh_dir = dir.join("sh4");
        std::fs::create_dir_all(&sh_dir).unwrap();
        let table = four_shard_dir_table(&sh_dir);
        let udir = sh_dir.join(UNSORTED_SHARD_DIR);
        rbitcoin_store::scripthash_materialize::collect_unsorted_covering_txs(
            &s.txs, &table, &udir, n_shards, 1, false, None,
        )
        .unwrap();
        materialize_sh_from_unsorted_from_txs(&table, &s.txs, &udir, 1, 1, None).unwrap();
        assert!(table.unsealed_main_shards().is_empty());
        let again = materialize_sh_from_unsorted(&table, &udir, 2, None).unwrap();
        assert_eq!(again.creates, 4);
        for k in &keys {
            assert_eq!(table.entries(k).unwrap().len(), 1);
        }
    }
}

#[test]
fn unsorted_cancel_before_collect_is_cancelled() {
    {
        let dir = tmp();
        let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], vec![0x51])], true)
            .unwrap();
        let cancel = AtomicBool::new(true);
        let err = rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 1, 1, Some(&cancel))
            .unwrap_err();
        assert!(
            matches!(err, StoreError::Cancelled(_)),
            "expected Cancelled, got {err}"
        );
        let udir = rbitcoin_store::unsorted_shard_dir(s.path());
        assert!(
            unsorted_done_last_fk(&udir, s.scripthash.head_shard_count()).is_none(),
            "cancel must not write DONE.keys"
        );
        assert!(!udir.join("DONE.keys").is_file());
    }
}

#[test]
fn pass1_mphf_is_not_a_durable_head_on_reopen() {
    let dir = tmp();
    let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let script = vec![0x51];
    s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], script.clone())], true)
        .unwrap();
    s.put_tx_full_batch_indexed(&[class_a_coinbase([2u8; 32], script.clone())], true)
        .unwrap();
    let n_shards = s.scripthash.head_shard_count();
    let udir = rbitcoin_store::unsorted_shard_dir(s.path());
    rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
    assert!(udir.join("DONE.keys").is_file());
    assert!(!udir.join("DONE.post").is_file());
    drop(s);
    let s = rbitcoin_store::Store::open_tiny(&dir).unwrap();
    assert!(
        !s.scripthash.has_durable_index(),
        "pass-1 mphf is not a durable head"
    );
    assert!(
        !s.scripthash.unsealed_main_shards().is_empty(),
        "pass-1 mphf must stay unsealed until pack"
    );
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 1, 1, None).unwrap();
    let sh = script_hash(&script);
    let mut fks: Vec<u64> = s
        .scripthash
        .entries(&sh)
        .unwrap()
        .into_iter()
        .map(|e| e.0 .0)
        .collect();
    fks.sort_unstable();
    assert_eq!(fks, vec![1, 2]);
    assert!(s.scripthash.has_durable_index());
    let base = ShFiles::CREATES.main_shard(s.path(), 0, s.scripthash.head_shard_count());
    assert!(shard_pack_mark_path(&base).is_file());
    let again = rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 1, 1, None).unwrap();
    assert_eq!(again.keys, 0, "packed head must not collect again");
}

#[test]
fn pass1_lying_include_hwm_still_resumes_pass2() {
    let dir = tmp();
    let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let script = vec![0x51];
    s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], script.clone())], true)
        .unwrap();
    s.put_tx_full_batch_indexed(&[class_a_coinbase([2u8; 32], script.clone())], true)
        .unwrap();
    let n_shards = s.scripthash.head_shard_count();
    let udir = rbitcoin_store::unsorted_shard_dir(s.path());
    rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
    store_include_hwm(s.path(), 99).unwrap();
    drop(s);
    let s = rbitcoin_store::Store::open_tiny(&dir).unwrap();
    assert!(!s.scripthash.has_durable_index());
    assert_eq!(s.scripthash.include_hwm(), 99);
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 1, 1, None).unwrap();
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
fn pass1_ingest_append_does_not_hide_packed_history() {
    let dir = tmp();
    let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let script = vec![0x51];
    s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], script.clone())], true)
        .unwrap();
    s.put_tx_full_batch_indexed(&[class_a_coinbase([2u8; 32], script.clone())], true)
        .unwrap();
    let n_shards = s.scripthash.head_shard_count();
    let udir = rbitcoin_store::unsorted_shard_dir(s.path());
    rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
    let rec = ScriptHashRecord::from_fk(script_hash(&script), Fk(2));
    s.scripthash.put_create_batch_append(&[rec]).unwrap();
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 1, 1, None).unwrap();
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
fn legacy_unmarked_head_soft_migrates_without_rescan() {
    let dir = tmp();
    let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let script = vec![0x51];
    s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], script.clone())], true)
        .unwrap();
    s.put_tx_full_batch_indexed(&[class_a_coinbase([2u8; 32], script.clone())], true)
        .unwrap();
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 1, 1, None).unwrap();
    assert!(s.scripthash.has_durable_index());
    let n_shards = s.scripthash.head_shard_count();
    let base = ShFiles::CREATES.main_shard(s.path(), 0, n_shards);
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
    let dir = tmp();
    let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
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
    let dir = tmp();
    let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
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
    let sh_dir = dir.join("sh4");
    std::fs::create_dir_all(&sh_dir).unwrap();
    let table = four_shard_dir_table(&sh_dir);
    let udir = sh_dir.join(UNSORTED_SHARD_DIR);
    collect_unsorted_covering_txs(&s.txs, &table, &udir, n_shards, 1, false, None).unwrap();
    seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
    rbitcoin_store::scripthash_materialize::collect_posts_covering(
        &s.txs, &table, &udir, 1, false, None,
    )
    .unwrap();
    pack_one_extract_shard(&table, &udir, 0).unwrap();
    pack_one_extract_shard(&table, &udir, 1).unwrap();
    assert!(shard_pack_mark_path(&ShFiles::CREATES.main_shard(&sh_dir, 0, n_shards)).is_file());
    assert!(!shard_pack_mark_path(&ShFiles::CREATES.main_shard(&sh_dir, 2, n_shards)).is_file());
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

#[test]
fn unsorted_done_records_class_a_last_fk() {
    {
        let dir = tmp();
        let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], vec![0x51])], true)
            .unwrap();
        let n_shards = s.scripthash.head_shard_count();
        let udir = rbitcoin_store::unsorted_shard_dir(s.path());
        let out =
            rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
        assert!(udir.join("DONE.keys").is_file());
        assert_eq!(out.last_fk, s.txs.count());
        assert_eq!(
            rbitcoin_store::unsorted_done_last_fk(&udir, n_shards),
            Some(s.txs.count())
        );
    }
}

#[test]
fn unsorted_materialize_appends_when_done_lags_and_no_shards() {
    {
        let dir = tmp();
        let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], vec![0x51])], true)
            .unwrap();
        let n_shards = s.scripthash.head_shard_count();
        let udir = rbitcoin_store::unsorted_shard_dir(s.path());
        rbitcoin_store::collect_unsorted_shard_files(&s, &udir, n_shards, 1, None).unwrap();
        let done_last = rbitcoin_store::unsorted_done_last_fk(&udir, n_shards).unwrap();
        s.put_tx_full_batch_indexed(&[class_a_coinbase([2u8; 32], vec![0x52])], true)
            .unwrap();
        assert!(s.txs.count() > done_last);
        let mat = rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 1, 1, None).unwrap();
        assert!(mat.creates >= 2);
        assert_eq!(
            s.scripthash.entries(&script_hash(&[0x51])).unwrap().len(),
            1
        );
        assert_eq!(
            s.scripthash.entries(&script_hash(&[0x52])).unwrap().len(),
            1,
            "Class A grown after DONE.keys must be recollected before pack"
        );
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

/// Each pass of the unsorted build reports through the live progress
/// registry and ends at its total.
#[test]
fn unsorted_build_reports_each_pass_to_progress() {
    let dir = tmp();
    let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    for i in 0..8u8 {
        s.put_tx_full_batch_indexed(&[class_a_coinbase([i + 1; 32], vec![0x51 + i])], true)
            .unwrap();
    }
    rbitcoin_log::progress::capture_finished(true);
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 2, 2, None).unwrap();
    let mine = finished_here();
    let stages: Vec<_> = mine.iter().map(|p| p.0).collect();
    for stage in [
        "scripthash keys collect",
        "scripthash keys merge",
        "scripthash postings collect",
        "scripthash pack",
    ] {
        assert!(stages.contains(&stage), "{stage}: {mine:?}");
    }
    assert!(
        mine.iter()
            .all(|&(_, done, total)| total > 0 && done == total),
        "{mine:?}"
    );
}

/// Parallel merge and pack workers report each shard: four head shards, two
/// workers, every shard counted.
#[test]
fn unsorted_parallel_passes_count_every_shard() {
    let dir = tmp();
    let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let n_shards = 4usize;
    for shard in 0..n_shards {
        let script = script_for_prefix_shard(shard, n_shards);
        let mut txid = [0u8; 32];
        txid[0] = shard as u8;
        s.put_tx_full_batch_indexed(&[class_a_coinbase(txid, script)], true)
            .unwrap();
    }
    let sh_dir = dir.join("sh4");
    std::fs::create_dir_all(&sh_dir).unwrap();
    let table = four_shard_dir_table(&sh_dir);
    let udir = sh_dir.join(UNSORTED_SHARD_DIR);
    rbitcoin_log::progress::capture_finished(true);
    rbitcoin_store::scripthash_materialize::collect_unsorted_covering_txs(
        &s.txs, &table, &udir, n_shards, 2, false, None,
    )
    .unwrap();
    materialize_sh_from_unsorted_from_txs(&table, &s.txs, &udir, 2, 2, None).unwrap();
    assert!(table.unsealed_main_shards().is_empty());
    let mine = finished_here();
    for stage in ["scripthash keys merge", "scripthash pack"] {
        assert!(mine.iter().any(|p| p.0 == stage), "{stage}: {mine:?}");
    }
    assert!(
        mine.iter()
            .all(|&(_, done, total)| total > 0 && done == total),
        "{mine:?}"
    );
}

/// A resumed pack starts at the shards already published, so `/progress`
/// does not drop to 0% after a restart. Cancel before the first new shard
/// leaves only that seed.
#[test]
fn unsorted_pack_resume_starts_at_published_shards() {
    let dir = tmp();
    let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let n_shards = 4usize;
    for shard in 0..n_shards {
        let script = script_for_prefix_shard(shard, n_shards);
        let mut txid = [0u8; 32];
        txid[0] = shard as u8;
        s.put_tx_full_batch_indexed(&[class_a_coinbase(txid, script)], true)
            .unwrap();
    }
    let sh_dir = dir.join("sh4");
    std::fs::create_dir_all(&sh_dir).unwrap();
    let table = four_shard_dir_table(&sh_dir);
    let udir = sh_dir.join(UNSORTED_SHARD_DIR);
    rbitcoin_store::scripthash_materialize::collect_unsorted_covering_txs(
        &s.txs, &table, &udir, n_shards, 1, false, None,
    )
    .unwrap();
    seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
    pack_one_extract_shard(&table, &udir, 0).unwrap();
    assert_eq!(table.unsealed_main_shards().len(), 3);
    let cancel = AtomicBool::new(true);
    rbitcoin_log::progress::capture_finished(true);
    let err = materialize_sh_from_unsorted(&table, &udir, 1, Some(&cancel)).unwrap_err();
    let mine = finished_here();
    assert!(matches!(err, StoreError::Cancelled(_)), "{err}");
    assert_eq!(mine, [("scripthash pack", 1, 4)]);
}

/// The keys merge from surviving key files counts in the fresh merge's frame:
/// shards with nothing to merge are done from the start, the rest as each
/// seals. Shard 0 has no key file here.
#[test]
fn keys_merge_resume_starts_at_shards_needing_no_merge() {
    let dir = tmp();
    let sh_dir = dir.join("sh4");
    std::fs::create_dir_all(&sh_dir).unwrap();
    let table = four_shard_dir_table(&sh_dir);
    let n_shards = 4usize;
    let udir = sh_dir.join(UNSORTED_SHARD_DIR);
    std::fs::create_dir_all(udir.join("keys")).unwrap();
    for shard in [1usize, 2, 3] {
        write_keys_spill_entries(&udir, shard, 0, &[]).unwrap();
    }
    rbitcoin_log::progress::capture_finished(true);
    seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
    let mine = finished_here();
    assert_eq!(mine, [("scripthash keys merge", 4, 4)]);
}

#[test]
fn pack_shard_unlinks_only_that_post_file() {
    {
        let dir = tmp();
        let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
        let n_shards = 4usize;
        for shard in 0..n_shards {
            let script = script_for_prefix_shard(shard, n_shards);
            let mut txid = [0u8; 32];
            txid[0] = shard as u8;
            s.put_tx_full_batch_indexed(&[class_a_coinbase(txid, script)], true)
                .unwrap();
        }
        let sh_dir = dir.join("sh4");
        std::fs::create_dir_all(&sh_dir).unwrap();
        let table = four_shard_dir_table(&sh_dir);
        let udir = sh_dir.join(UNSORTED_SHARD_DIR);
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
        let dir = tmp();
        let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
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
        let sh_dir = dir.join("sh4");
        std::fs::create_dir_all(&sh_dir).unwrap();
        let table = four_shard_dir_table(&sh_dir);
        let udir = sh_dir.join(UNSORTED_SHARD_DIR);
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
/// million, so llvm-cov finishes. `SH_PAGE_CHAIN_MAX` stays one million.
#[test]
fn scripthash_page_cycle_is_corrupt() {
    assert_eq!(rbitcoin_store::scripthash::SH_PAGE_CHAIN_MAX, 1_000_000);
    let dir = tmp();
    let path = dir.join("cycle.body");
    let body =
        rbitcoin_store::file::TableFile::create(&path, rbitcoin_primitives::TableKind::ScriptHash)
            .unwrap();
    let page_a = 4096u64;
    let page_b = 8192u64;
    let mut a = [0u8; SH_PAGE_SIZE];
    let mut b = [0u8; SH_PAGE_SIZE];
    rbitcoin_store::scripthash_pages::sh_page_init_empty(&mut a);
    rbitcoin_store::scripthash_pages::sh_page_init_empty(&mut b);
    sh_page_set_next(&mut a, page_b).unwrap();
    sh_page_set_next(&mut b, page_a).unwrap();
    body.write_at(page_a, &a).unwrap();
    body.write_at(page_b, &b).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut out = Vec::new();
        let mut prev_last = None;
        let res = rbitcoin_store::scripthash::collect_linked_pages(
            &body,
            page_a,
            &mut out,
            &mut prev_last,
            4,
        );
        let _ = tx.send(res.map(|_| ()));
    });
    match rx.recv_timeout(std::time::Duration::from_secs(2)) {
        Ok(Ok(())) => panic!("cycle returned entries"),
        Ok(Err(StoreError::Corrupt(msg))) => assert!(msg.contains("cycle"), "{msg}"),
        Ok(Err(other)) => panic!("{other}"),
        Err(_) => panic!("page cycle did not return"),
    }
}

/// Freeing a two-page cycle stops at the walk cap. The walk uses 4, not the
/// production million, so llvm-cov finishes.
#[test]
fn scripthash_page_free_cycle_is_corrupt() {
    assert_eq!(rbitcoin_store::scripthash::SH_PAGE_CHAIN_MAX, 1_000_000);
    let dir = tmp();
    let path = dir.join("free-cycle.body");
    let body =
        rbitcoin_store::file::TableFile::create(&path, rbitcoin_primitives::TableKind::ScriptHash)
            .unwrap();
    let page_a = 4096u64;
    let page_b = 8192u64;
    let mut a = [0u8; SH_PAGE_SIZE];
    let mut b = [0u8; SH_PAGE_SIZE];
    rbitcoin_store::scripthash_pages::sh_page_init_empty(&mut a);
    rbitcoin_store::scripthash_pages::sh_page_init_empty(&mut b);
    sh_page_set_next(&mut a, page_b).unwrap();
    sh_page_set_next(&mut b, page_a).unwrap();
    body.write_at(page_a, &a).unwrap();
    body.write_at(page_b, &b).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res =
            rbitcoin_store::scripthash::follow_page_chain(&body, page_a, 4, |_body, _off| Ok(()));
        let _ = tx.send(res);
    });
    match rx.recv_timeout(std::time::Duration::from_secs(2)) {
        Ok(Ok(())) => panic!("free walk returned"),
        Ok(Err(StoreError::Corrupt(msg))) => assert!(msg.contains("cycle"), "{msg}"),
        Ok(Err(other)) => panic!("{other}"),
        Err(_) => panic!("page free cycle did not return"),
    }
}

/// Freeing a cycle must not treat the overwritten page header as `next`.
/// A freelist head at 32 MiB makes that word look like a real link.
#[test]
fn scripthash_page_free_revisit_is_corrupt() {
    let dir = tmp();
    let table = ScriptHashTable::create_tiny(&dir).unwrap();
    let path = dir.join("free-revisit.body");
    let body =
        rbitcoin_store::file::TableFile::create(&path, rbitcoin_primitives::TableKind::ScriptHash)
            .unwrap();
    let page_a = 4096u64;
    let page_b = 8192u64;
    let page_l = 12288u64;
    let mut a = [0u8; SH_PAGE_SIZE];
    let mut b = [0u8; SH_PAGE_SIZE];
    let mut last = [0u8; SH_PAGE_SIZE];
    rbitcoin_store::scripthash_pages::sh_page_init_empty(&mut a);
    rbitcoin_store::scripthash_pages::sh_page_init_empty(&mut b);
    rbitcoin_store::scripthash_pages::sh_page_init_empty(&mut last);
    sh_page_set_next(&mut a, page_b).unwrap();
    sh_page_set_next(&mut b, page_a).unwrap();
    rbitcoin_store::scripthash_pages::sh_page_set_extent(&mut last, page_a, 1).unwrap();
    rbitcoin_store::scripthash_pages::sh_page_set_last(&mut last, page_a).unwrap();
    body.write_at(page_a, &a).unwrap();
    body.write_at(page_b, &b).unwrap();
    body.write_at(page_l, &last).unwrap();
    let mut free_head = [0u64; SH_MAX_CLASS as usize + 1];
    free_head[SH_PAGE_SLAB_CLASS as usize] = 32 * 1024 * 1024;
    let mut alloc = AllocState {
        live_count: 0,
        bump: page_l + SH_PAGE_SIZE as u64,
        free_head,
        free_seq: 0,
    };
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = table.free_if_paged(&body, &mut alloc, &ShHeadValue::extent(page_l));
        let head = alloc.free_head[SH_PAGE_SLAB_CLASS as usize];
        let _ = tx.send((res, head));
    });
    let (res, head) = match rx.recv_timeout(std::time::Duration::from_secs(2)) {
        Ok(v) => v,
        Err(_) => panic!("page free revisit did not return"),
    };
    match res {
        Err(StoreError::Corrupt(msg)) => assert!(msg.contains("cycle"), "{msg}"),
        other => panic!("cycle must be corrupt, got {other:?}"),
    }
    assert_eq!(head, page_b, "each page is freed once");
}

#[test]
fn include_hwm_reads_eight_and_ignores_short() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("include-hwm").unwrap();
    assert_eq!(load_include_hwm(dir.path()), 0);
    store_include_hwm(dir.path(), 42).unwrap();
    assert_eq!(load_include_hwm(dir.path()), 42);
    let path = dir.path().join("scripthash.include_hwm");
    std::fs::write(&path, [1u8, 2, 3]).unwrap();
    assert_eq!(load_include_hwm(dir.path()), 0);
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
    let dir = tmp();
    let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let n_shards = 4usize;
    put_shard_creates(&s, 1, n_shards);
    let sh_dir = dir.join("sh4");
    std::fs::create_dir_all(&sh_dir).unwrap();
    let table = four_shard_dir_table(&sh_dir);
    let udir = sh_dir.join(UNSORTED_SHARD_DIR);
    let keys =
        collect_unsorted_covering_txs(&s.txs, &table, &udir, n_shards, 1, false, None).unwrap();
    assert_eq!(keys.last_fk, 4);
    drop(s);
    let s = rbitcoin_store::Store::open_tiny(&dir).unwrap();
    assert_eq!(s.txs.count(), 4, "open cut creates DONE.keys names");
    put_shard_creates(&s, 2, n_shards);
    seal_mphf_from_keys(&table, &udir, n_shards, None).unwrap();
    let posts = rbitcoin_store::scripthash_materialize::collect_posts_covering(
        &s.txs, &table, &udir, 1, false, None,
    )
    .unwrap();
    assert_eq!(posts.last_fk, 8);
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
    let dir = tmp();
    let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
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
    let sh_dir = dir.join("sh4");
    std::fs::create_dir_all(&sh_dir).unwrap();
    let table = four_shard_dir_table(&sh_dir);
    let udir = sh_dir.join(UNSORTED_SHARD_DIR);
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

/// A finished append has synced the bodies and heads it wrote, so the dirty
/// mark is already gone. Reopen serves that commit, and the same foreign
/// keys append nothing.
#[test]
fn a_published_append_drops_the_dirty_mark() {
    let dir = tmp();
    let sh = script_hash(&[0x5e]);
    let marker = dir.join(SH_DIRTY_NAME);
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        let (n, _) = t
            .put_create_batch_append(&[rec(sh, 1, 0), rec(sh, 2, 0)])
            .unwrap();
        assert_eq!(n, 2);
        assert!(
            !marker.exists(),
            "a finished append still leaves scripthash.dirty"
        );
    }
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(create_fks(&t, &sh), vec![1, 2]);
    let (n, _) = t
        .put_create_batch_append(&[rec(sh, 1, 0), rec(sh, 2, 0)])
        .unwrap();
    assert_eq!(n, 0, "replay of a published append wrote again");
    assert!(!marker.exists());
}

/// A failed publish holds the mark, so a flush once that call has returned
/// still leaves `scripthash.dirty`. The hold runs before the publish guard
/// drops. A flush on this same thread cannot land between those two lines,
/// so this test does not pin that order.
#[cfg(debug_assertions)]
#[test]
fn a_flush_after_a_failed_publish_leaves_the_mark() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let head = rbitcoin_store::scripthash_head::ScriptHashHead::create_with_slots(
        ShFiles::CREATES.ingest(&dir),
        ingest_oa_slots(HeadScale::Tiny),
    )
    .unwrap();
    let handle = head.file.io_handle();
    *t.ingest.lock().unwrap() = Some(head);
    rbitcoin_store::io_handle::arm_fail_sync(handle, 1);
    let err = t
        .put_create_batch_append(&[rec(script_hash(&[0x62]), 1, 0)])
        .expect_err("the new ingest head was not synced");
    rbitcoin_store::io_handle::disarm_sync(handle);
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    t.flush().unwrap();
    assert!(
        dir.join(SH_DIRTY_NAME).exists(),
        "a flush after a failed publish unlinked the mark"
    );
}

/// The first keys into an empty ingest are one bulk fill. That fill has no
/// `.ahead` image, so the commit has to sync the head file itself before it
/// drops the mark. A failed sync leaves the mark.
#[cfg(debug_assertions)]
#[test]
fn a_first_append_syncs_the_new_ingest_head_before_the_mark_drops() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let head = rbitcoin_store::scripthash_head::ScriptHashHead::create_with_slots(
        ShFiles::CREATES.ingest(&dir),
        ingest_oa_slots(HeadScale::Tiny),
    )
    .unwrap();
    let handle = head.file.io_handle();
    *t.ingest.lock().unwrap() = Some(head);
    rbitcoin_store::io_handle::arm_fail_sync(handle, 1);
    let err = t
        .put_create_batch_append(&[rec(script_hash(&[0x61]), 1, 0)])
        .expect_err("the new ingest head was not synced");
    rbitcoin_store::io_handle::disarm_sync(handle);
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    assert!(
        dir.join(SH_DIRTY_NAME).exists(),
        "a failed ingest sync dropped the mark"
    );
}

/// Sorting and seeding read the old index. A failed read writes nothing, so
/// it must not leave a mark that would rebuild a commit that never started.
#[cfg(debug_assertions)]
#[test]
fn a_failed_seed_does_not_mark_the_index() {
    use rbitcoin_store::scripthash_head::SLOTS_PER_CHUNK;
    use rbitcoin_store::scripthash_layout::SH_HEAD_SLOT_SIZE;
    let dir = tmp();
    let sh = script_hash(&[0x5f]);
    let marker = dir.join(SH_DIRTY_NAME);
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    t.put_create_batch_append(&[rec(sh, 1, 0)]).unwrap();
    t.flush().unwrap();
    assert!(!marker.exists());
    let chunk = SLOTS_PER_CHUNK as usize * SH_HEAD_SLOT_SIZE;
    rbitcoin_store::io_handle::arm_fail_pread_len(chunk, 1);
    let err = t
        .put_create_batch_append(&[rec(sh, 2, 0)])
        .expect_err("the seed read was not failed");
    rbitcoin_store::io_handle::disarm_fail_pread_len();
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    assert!(
        !marker.exists(),
        "a failed seed marked an index it did not write"
    );
    assert_eq!(create_fks(&t, &sh), vec![1]);
}

/// Packing one more foreign key adds it to `live_count` before the slab
/// is read again. A failed read leaves that count ahead of the body. The
/// mark is held until a wipe: a later flush would publish the count and
/// then look clean.
#[cfg(debug_assertions)]
#[test]
fn a_failed_stage_that_moved_the_allocator_holds_the_mark() {
    let dir = tmp();
    let sh = script_hash(&[0x63]);
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let marker = dir.join(SH_DIRTY_NAME);
    t.put_create_batch_append(&[rec(sh, 1, 0), rec(sh, 2, 0)])
        .unwrap();
    t.flush().unwrap();
    assert!(!marker.exists());
    let handle = t.ovf_file().io_handle();
    // The durable max reads the slab once. The pack reads it again, after
    // `live_count` has moved.
    rbitcoin_store::io_handle::arm_fail_pread_after(handle, 1, 1);
    let err = t.put_create_batch_append(&[rec(sh, 3, 0)]);
    rbitcoin_store::io_handle::disarm_pwrite(handle);
    assert!(matches!(err, Err(StoreError::Io { .. })), "{err:?}");
    assert!(
        marker.exists(),
        "a stage that moved the allocator left no mark"
    );
    t.put_create_batch_append(&[rec(script_hash(&[0x64]), 1, 0)])
        .unwrap();
    t.flush().unwrap();
    assert!(
        marker.exists(),
        "a later append and flush cleared a mark a failed stage left"
    );
}

/// The mark goes only after the index directories are synced, so a seal's
/// new name is durable before a crash can miss the mark.
#[cfg(all(debug_assertions, unix))]
#[test]
fn a_published_append_syncs_the_index_directories() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    rbitcoin_store::file::arm_fsync_dir_trace();
    t.put_create_batch_append(&[rec(script_hash(&[0x60]), 1, 0)])
        .unwrap();
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    assert!(!dir.join(SH_DIRTY_NAME).exists());
    for sub in ["scripthash.body", "scripthash.ovf"] {
        let d = dir.join(sub);
        assert!(d.is_dir(), "{sub}");
        assert!(
            synced.contains(&d),
            "{sub} not synced before the mark dropped: {synced:?}"
        );
    }
    let head = dir.join("scripthash.head");
    if head.is_dir() {
        assert!(
            synced.contains(&head),
            "scripthash.head not synced before the mark dropped: {synced:?}"
        );
    }
}

/// An unlink still leaves the mark until `flush`. A mark found at open stays
/// until a wipe: a sync does not repair bytes a crash may have torn (#2074).
#[test]
fn an_unlink_keeps_the_dirty_mark_until_flush() {
    let dir = tmp();
    let sh = script_hash(&[0x5a]);
    let marker = dir.join(SH_DIRTY_NAME);
    {
        let t = ScriptHashTable::create_tiny(&dir).unwrap();
        assert!(!marker.exists(), "a new index is clean");
        t.put_create_batch_append(&[rec(sh, 1, 0), rec(sh, 2, 0)])
            .unwrap();
        assert!(!marker.exists(), "a finished append drops the mark");
        t.unlink_creates_batch(&[(sh, vec![Fk(2)])]).unwrap();
        assert!(marker.exists(), "an unlink marks the index dirty");
        t.flush().unwrap();
        assert!(!marker.exists(), "a full flush clears the mark");
        t.flush_async().unwrap();
        assert!(!marker.exists());
    }
    std::fs::write(&marker, [1u8]).unwrap();
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert!(marker.exists(), "the mark outlives an unclean stop");
    assert!(sh_dirty_marked(&dir));
    t.flush().unwrap();
    t.flush_for_close().unwrap();
    assert!(marker.exists(), "a mark found at open is held until a wipe");
    t.clear_dirty_after_wipe().unwrap();
    assert!(!marker.exists());
}

/// An unlink's alloc header is not synced. The next append must not remove
/// the mark: it syncs only the bodies its own keys touch, and a full flush
/// is what clears an unlink.
#[test]
fn an_append_after_an_unlink_keeps_the_dirty_mark() {
    let dir = tmp();
    let sh = script_hash(&[0x59]);
    let marker = dir.join(SH_DIRTY_NAME);
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    t.put_create_batch_append(&[rec(sh, 1, 0), rec(sh, 2, 0)])
        .unwrap();
    assert!(!marker.exists(), "a finished append drops the mark");
    t.unlink_creates_batch(&[(sh, vec![Fk(2)])]).unwrap();
    assert!(marker.exists(), "an unlink marks the index dirty");
    t.put_create_batch_append(&[rec(script_hash(&[0x58]), 1, 0)])
        .unwrap();
    assert!(
        marker.exists(),
        "an append cleared the mark an earlier unlink still needs"
    );
    t.seal_ingest().unwrap();
    assert!(
        marker.exists(),
        "a seal cleared the mark an earlier unlink still needs"
    );
    t.flush().unwrap();
    assert!(!marker.exists(), "a full flush clears the unlink mark");
}

/// A published batch drops the mark. A later key in the same append that
/// fails its read before the allocator moves must not hold that mark.
#[cfg(debug_assertions)]
#[test]
fn a_read_after_a_published_batch_does_not_hold_the_mark() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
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
    // Thread-local: a per-fd arm is cleared by other tests while the first
    // batch of this append is still committing.
    let slab = rbitcoin_store::scripthash_layout::slab_bytes(0) as usize;
    rbitcoin_store::io_handle::arm_fail_pread_len(slab, 1);
    let err = t.put_create_batch_append(&recs);
    rbitcoin_store::io_handle::disarm_fail_pread_len();
    assert!(matches!(err, Err(StoreError::Io { .. })), "{err:?}");
    assert!(
        !marker.exists(),
        "a read after a published batch held a clean index"
    );
    assert_eq!(create_fks(&t, &fillers[0]), vec![1]);
    assert_eq!(create_fks(&t, &victim), vec![1, 2]);
}

/// The marker rename can land and its directory sync still fail. The
/// allocator has already moved. The next append must not drop that file.
#[cfg(debug_assertions)]
#[test]
fn a_failed_marker_sync_holds_the_mark_for_the_next_append() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let marker = dir.join(SH_DIRTY_NAME);
    t.put_create_batch_append(&[rec(script_hash(&[0x71]), 1, 0)])
        .unwrap();
    t.flush().unwrap();
    assert!(!marker.exists());
    rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(1);
    let err = t.put_create_batch_append(&[rec(script_hash(&[0x72]), 1, 0)]);
    rbitcoin_store::io_handle::disarm_thread_writes();
    assert!(matches!(err, Err(StoreError::Io { .. })), "{err:?}");
    assert!(marker.exists(), "the marker rename did not land");
    t.put_create_batch_append(&[rec(script_hash(&[0x73]), 1, 0)])
        .unwrap();
    assert!(
        marker.exists(),
        "the next append cleared a mark whose commit never started"
    );
    t.flush().unwrap();
    assert!(
        marker.exists(),
        "a flush cleared a mark a failed commit left"
    );
}

/// Both tries to create the marker fail. The allocator moved in memory and
/// nothing was published. A flush must persist the header from before that
/// move.
#[cfg(debug_assertions)]
#[test]
fn a_marker_that_cannot_be_written_restores_the_allocator() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    t.put_create_batch_append(&[rec(script_hash(&[0x81]), 1, 0)])
        .unwrap();
    t.flush().unwrap();
    let before = rbitcoin_store::scripthash::read_alloc_header(t.ovf_file())
        .unwrap()
        .0;
    rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(2);
    let err = t.put_create_batch_append(&[
        rec(script_hash(&[0x82]), 1, 0),
        rec(script_hash(&[0x82]), 2, 0),
    ]);
    rbitcoin_store::io_handle::disarm_thread_writes();
    assert!(matches!(err, Err(StoreError::Io { .. })), "{err:?}");
    t.flush().unwrap();
    let after = rbitcoin_store::scripthash::read_alloc_header(t.ovf_file())
        .unwrap_or_else(|e| {
            panic!("a flush published an allocator whose commit never started: {e}")
        })
        .0;
    assert_eq!(
        after.live_count, before.live_count,
        "a flush published an allocator whose commit never started"
    );
    assert_eq!(after.bump, before.bump);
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

/// The commit published, then the marker unlink's directory sync failed and
/// the marker could not be put back. The allocator must stay on the
/// published words. Putting the old bump back lets a later append reuse a
/// slab a head still names.
#[cfg(debug_assertions)]
#[test]
fn a_failed_marker_unlink_keeps_the_published_allocator() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let key = script_hash(&[0x91]);
    t.put_create_batch_append(&[rec(script_hash(&[0x90]), 1, 0)])
        .unwrap();
    t.flush().unwrap();
    let before = rbitcoin_store::scripthash::read_alloc_header(t.ovf_file())
        .unwrap()
        .0;
    // Marker create, two overflow directory syncs, the body directory, the
    // overflow directory again, then the marker unlink. Fail that unlink
    // and the recreate which follows it.
    rbitcoin_store::io_handle::arm_fail_dir_sync_after(6, 2);
    let err = t.put_create_batch_append(&[rec(key, 1, 0), rec(key, 2, 0)]);
    rbitcoin_store::io_handle::disarm_thread_writes();
    assert!(matches!(err, Err(StoreError::Io { .. })), "{err:?}");
    assert_eq!(
        create_fks(&t, &key),
        vec![1, 2],
        "the commit did not publish the new key"
    );
    let published = rbitcoin_store::scripthash::read_alloc_header(t.ovf_file())
        .unwrap()
        .0;
    assert_eq!(published.live_count, before.live_count + 2);
    t.flush().unwrap();
    let after = rbitcoin_store::scripthash::read_alloc_header(t.ovf_file())
        .unwrap_or_else(|e| panic!("a flush rewrote a published allocator: {e}"))
        .0;
    assert_eq!(
        after.live_count, published.live_count,
        "a failed marker unlink rolled the allocator back over a published commit"
    );
    assert_eq!(after.bump, published.bump);
}

/// A same-class update of one sealed file syncs that file. An older sealed
/// file this commit did not write stays unsynced, and the mark still drops.
#[cfg(debug_assertions)]
#[test]
fn a_sealed_append_does_not_sync_an_untouched_overflow_file() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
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
    rbitcoin_store::io_handle::disarm_sync(untouched);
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

/// A wipe drops `scripthash.dirty` only once the wipe itself is durable: the
/// reset bodies are synced and so are the directories whose files the wipe
/// removed (`.packed` marks, ovf heads).
// Windows has no directory fsync, so nothing is recorded there.
#[cfg(all(debug_assertions, unix))]
#[test]
fn the_wipe_clear_syncs_the_index_directories_first() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    t.put_create_batch_append(&[rec(script_hash(&[0x5c]), 1, 0)])
        .unwrap();
    rbitcoin_store::file::arm_fsync_dir_trace();
    t.clear_dirty_after_wipe().unwrap();
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    for sub in ["scripthash.body", "scripthash.head", "scripthash.ovf"] {
        let d = dir.join(sub);
        if d.is_dir() {
            assert!(synced.contains(&d), "{sub} not synced: {synced:?}");
        }
    }
    assert!(!dir.join(rbitcoin_store::scripthash::SH_DIRTY_NAME).exists());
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
    let ingest = ShFiles::CREATES.ingest(&dir);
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

/// A new body names its alloc page only after that page is synced. A crash
/// in between must not leave a length over a page with no SHAL magic, which
/// open refuses.
#[test]
fn init_empty_body_syncs_the_alloc_page_before_its_length() {
    let dir = tmp();
    let path = dir.path().join("body");
    let body = TableFile::create(&path, TableKind::ScriptHash).unwrap();
    rbitcoin_store::io_handle::arm_fail_sync(body.io_handle(), 1);
    assert!(
        init_empty_body(&body).is_err(),
        "init did not sync the page"
    );
    let raw = std::fs::read(&path).unwrap();
    let len = u64::from_le_bytes(raw[8..16].try_into().unwrap());
    assert_eq!(
        len, FILE_HEADER_LEN as u64,
        "the length came before the sync"
    );
}

#[test]
fn sorted_main_shard_path_file_vs_dir() {
    let dir = tmp();
    let head = dir.join("scripthash.head");
    std::fs::write(&head, b"x").unwrap();
    assert_eq!(ShFiles::CREATES.main_shard(&dir, 0, 1), head);
    assert_eq!(ShFiles::CREATES.main_shard(&dir, 1, 2), head.join("01"));
}

#[test]
fn sh_unsorted_extract_in_progress_done_or_keys() {
    let dir = tmp();
    assert!(!sh_unsorted_extract_in_progress(&dir));
    let u = dir.join("scripthash.unsorted");
    std::fs::create_dir_all(&u).unwrap();
    assert!(!sh_unsorted_extract_in_progress(&dir));
    std::fs::write(u.join("DONE.keys"), b"x").unwrap();
    assert!(sh_unsorted_extract_in_progress(&dir));
    std::fs::remove_file(u.join("DONE.keys")).unwrap();
    std::fs::create_dir(u.join("keys")).unwrap();
    assert!(sh_unsorted_extract_in_progress(&dir));
}

#[test]
fn migrate_legacy_pack_marks_cells() {
    let dir = tmp();
    let base = ShFiles::CREATES.main_shard(&dir, 0, 1);
    std::fs::create_dir_all(base.parent().unwrap()).unwrap();
    MphfHead::write_pack8(&base, &[]).unwrap();
    migrate_legacy_pack_marks(&dir, ShFiles::CREATES, 1, 0).unwrap();
    assert!(shard_pack_mark_path(&base).is_file());
    assert_eq!(
        load_include_hwm(&dir),
        0,
        "create_count 0 must not stamp hwm"
    );
    std::fs::remove_file(shard_pack_mark_path(&base)).unwrap();
    migrate_legacy_pack_marks(&dir, ShFiles::CREATES, 1, 9).unwrap();
    assert_eq!(load_include_hwm(&dir), 9);
    let _ = std::fs::remove_file(dir.join(INCLUDE_HWM_NAME));
    migrate_legacy_pack_marks(&dir, ShFiles::CREATES, 1, 11).unwrap();
    assert_eq!(
        load_include_hwm(&dir),
        0,
        "already-marked heads must not stamp hwm"
    );
}

#[test]
fn open_sealed_sorted_ovf_skips_five_digit_junk() {
    let dir = tmp();
    let ovf = dir.join("scripthash.ovf");
    std::fs::create_dir_all(&ovf).unwrap();
    std::fs::write(ovf.join("12345"), b"not-a-head").unwrap();
    assert!(open_sealed_sorted_ovf(&dir, ShFiles::CREATES)
        .unwrap()
        .is_empty());
    std::fs::write(ovf.join("00zz00"), b"not-digits").unwrap();
    assert!(open_sealed_sorted_ovf(&dir, ShFiles::CREATES)
        .unwrap()
        .is_empty());
}

#[test]
fn sharded_body_n_shards_two_hex_chars() {
    let dir = tmp();
    let body = dir.join("scripthash.body");
    std::fs::create_dir_all(&body).unwrap();
    std::fs::write(body.join("00"), b"x").unwrap();
    std::fs::write(body.join("000"), b"x").unwrap();
    std::fs::write(body.join("zz"), b"x").unwrap();
    assert_eq!(sharded_body_n_shards(&dir, ShFiles::CREATES).unwrap(), 1);
}

#[test]
fn sh_page_span_max_is_64_mib() {
    assert_eq!(SH_PAGE_SPAN_MAX, 64 * 1024 * 1024);
}

/// `start < out.len()` is the cell a zero-append never builds.
#[test]
fn extend_page_entries_rejects_a_drop_in_fk() {
    let out = vec![Fk(5)];
    let mut prev = Some(10u64);
    match extend_page_entries(&out, &mut prev, 0) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("strictly increasing"), "{m}"),
        other => panic!("a lower first fk must be Corrupt, got {other:?}"),
    }
    let mut prev = Some(1u64);
    extend_page_entries(&out, &mut prev, 1).unwrap();
    assert_eq!(prev, Some(1));
}

/// An acyclic chain of `page_cap` pages is fine; one more is a cycle cap hit.
/// Two-page cycles hit `seen.insert` first.
#[test]
fn follow_page_chain_cap_is_inclusive() {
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
    let mut out = Vec::new();
    let mut prev = None;
    collect_linked_pages(&body, offs[0], &mut out, &mut prev, 4).unwrap();
    assert_eq!(out.len(), 4);

    let mut last = [0u8; SH_PAGE_SIZE];
    body.read_at(offs[3], &mut last).unwrap();
    sh_page_set_next(&mut last, offs[4]).unwrap();
    body.write_at(offs[3], &last).unwrap();
    let mut fifth = [0u8; SH_PAGE_SIZE];
    rbitcoin_store::scripthash_pages::sh_page_pack_fks(&mut fifth, &[5], 0).unwrap();
    body.write_at(offs[4], &fifth).unwrap();
    match follow_page_chain(&body, offs[0], 4, |_, _| Ok(())) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("cycle"), "{m}"),
        other => panic!("5 pages with cap 4 must stop, got {other:?}"),
    }
    let mut out = Vec::new();
    let mut prev = None;
    match collect_linked_pages(&body, offs[0], &mut out, &mut prev, 4) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("cycle"), "{m}"),
        other => panic!("linked 5 pages with cap 4 must stop, got {other:?}"),
    }
}

#[test]
fn collect_extent_then_tail_walks_when_n_is_zero_or_past_end() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0x03]);
    let recs: Vec<_> = (1..=300u64).map(|i| rec(sh, i, 0)).collect();
    assert_eq!(put_create_batch(&t, recs), 300);
    let ShHeadValue::Extent { last_page } = t.head_value(&sh).unwrap().unwrap() else {
        panic!("extent");
    };
    let home = t.key_home(&sh).unwrap();
    let body = t.body_for(&sh, home);
    assert_eq!(
        collect_extent_then_tail(body, last_page).unwrap().len(),
        300
    );

    let mut page = [0u8; SH_PAGE_SIZE];
    body.read_at(last_page, &mut page).unwrap();
    page[rbitcoin_store::scripthash_pages::SH_PAGE_OFF_EXTENT_N
        ..rbitcoin_store::scripthash_pages::SH_PAGE_OFF_EXTENT_N + 4]
        .copy_from_slice(&0u32.to_le_bytes());
    body.write_at(last_page, &page).unwrap();
    match collect_extent_then_tail(body, last_page) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("extent_n is 0"), "{m}"),
        Ok(_) => panic!("extent_n 0 is corrupt, not a walk"),
        Err(err) => panic!("{err:?}"),
    }

    body.read_at(last_page, &mut page).unwrap();
    rbitcoin_store::scripthash_pages::sh_page_set_extent(&mut page, 4096, 100).unwrap();
    body.write_at(last_page, &page).unwrap();
    assert_eq!(
        collect_extent_then_tail(body, last_page).unwrap().len(),
        300,
        "extent past logical_len must walk, not bulk-pread"
    );
}

#[test]
fn persist_all_allocs_writes_live_count() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    assert!(!t.has_sorted_main());
    assert!(!t.has_index_occupancy());
    {
        let mut g = t.shard_alloc(0).lock().unwrap();
        g.live_count = 9;
    }
    t.persist_all_allocs().unwrap();
    assert!(t.has_index_occupancy(), "a live_count on disk is occupancy");
    drop(t);
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(t.entry_count(), 9);
}

#[test]
fn flush_all_bodies_surfaces_fail_flush() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    // Create syncs every body. Republish a length so the flush has a sync to fail.
    let body = t.shard_body(0);
    body.set_logical_len(body.logical_len()).unwrap();
    rbitcoin_store::io_handle::arm_fail_flush(t.shard_body(0).io_handle(), 1);
    let handle = t.shard_body(0).io_handle();
    struct Disarm(rbitcoin_store::io_handle::IoHandle);
    impl Drop for Disarm {
        fn drop(&mut self) {
            rbitcoin_store::io_handle::disarm_pwrite(self.0);
        }
    }
    let _d = Disarm(handle);
    assert!(t.flush_all_bodies().is_err());
}

#[test]
fn pack_shard_session_publishes_a_bump_past_logical_len() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let body = t.shard_body(0);
    let cur = body.logical_len();
    let bump = cur + SH_PAGE_SIZE as u64;
    t.shard_alloc(0).lock().unwrap().bump = bump;
    let session = t.pack_shard_session(0).unwrap();
    assert_eq!(body.logical_len(), bump);
    drop(session);
}

#[test]
fn compact_one_sealed_ovf_is_a_no_op() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    for i in 0..4u32 {
        put_create(&t, rec(script_hash(&[0xa0, i as u8]), 10 + u64::from(i), 0));
    }
    t.seal_ingest().unwrap();
    assert_eq!(t.sealed_ovf.lock().unwrap().len(), 1);
    t.compact_sealed_ovf().unwrap();
    assert_eq!(t.sealed_ovf.lock().unwrap().len(), 1);
    assert!(t.ovf_l1.lock().unwrap().is_none());
}

#[test]
fn sealed_miss_try_l1_updates_a_compacted_key() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let a = script_hash(&[0xd0]);
    let b = script_hash(&[0xd1]);
    put_create(&t, rec(a, 1, 0));
    t.seal_ingest().unwrap();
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
        "an L1 hit must not fall through to ingest"
    );
    assert_eq!(t.head_value(&a).unwrap().unwrap(), new_val);
}

#[test]
fn maybe_compact_seals_eight_l0_files() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    for s in 0..ScriptHashTable::SEALED_OVF_COMPACT_FILES {
        for i in 0..2u32 {
            let sh = script_hash(&[0xb0, s as u8, i as u8]);
            put_create(&t, rec(sh, 100 + (s as u64) * 10 + u64::from(i), 0));
        }
        t.seal_ingest().unwrap();
    }
    assert!(
        t.ovf_l1.lock().unwrap().is_some(),
        "8 L0 files must compact into L1"
    );
    assert!(t.sealed_ovf.lock().unwrap().is_empty());
}

#[test]
fn ingest_insert_many_splits_a_batch_past_room() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let mut ups = Vec::new();
    for i in 0..210u32 {
        let sh = script_hash(&[0xc0, (i & 0xff) as u8, (i >> 8) as u8]);
        ups.push((sh, ShHeadValue::inline_one(Fk(u64::from(i) + 1))));
    }
    t.ingest_insert_many(&ups).unwrap();
    assert!(
        !t.sealed_ovf.lock().unwrap().is_empty(),
        "a batch larger than ingest room must seal"
    );
    assert_eq!(t.entries(&ups[0].0).unwrap().len(), 1);
    assert_eq!(t.entries(&ups[209].0).unwrap().len(), 1);
}

#[test]
fn alloc_and_read_slab_class_bounds() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let body = t.shard_body(0);
    let mut gaps = Vec::new();
    {
        let mut alloc = t.shard_alloc(0).lock().unwrap();
        match t.alloc_slab(body, &mut alloc, SH_MAX_CLASS + 1, &mut gaps) {
            Err(StoreError::Corrupt(m)) => assert!(m.contains("class overflow"), "{m}"),
            other => panic!("class 25 must overflow, got {other:?}"),
        }
    }
    match t.read_slab(body, SH_MAX_SLAB_CLASS + 1, 4096) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("class overflow"), "{m}"),
        other => panic!("class 8 must overflow, got {other:?}"),
    }
    let packed = {
        let mut buf = [0u8; 32];
        let n = rbitcoin_store::scripthash_slabs::encode_slab_payload_into(&mut buf, &[1u64, 2])
            .unwrap();
        buf[..n].to_vec()
    };
    let off = {
        let mut alloc = t.shard_alloc(0).lock().unwrap();
        t.alloc_slab(body, &mut alloc, SH_MAX_SLAB_CLASS, &mut gaps)
            .unwrap()
    };
    let mut page = vec![0u8; 2048];
    page[..packed.len()].copy_from_slice(&packed);
    body.write_at(off, &page).unwrap();
    assert_eq!(
        t.read_slab(body, SH_MAX_SLAB_CLASS, off).unwrap(),
        vec![Fk(1), Fk(2)]
    );
}

#[test]
fn bulk_session_scratch_stream_and_slab_overflow() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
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
    let dir = tmp();
    let s = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    s.put_tx_full_batch_indexed(&[class_a_coinbase([1u8; 32], vec![0x51])], true)
        .unwrap();
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&s, 0, 0, None).unwrap();
    assert_eq!(
        s.scripthash.entries(&script_hash(&[0x51])).unwrap().len(),
        1
    );
}

/// Every file a table opens, writes or removes derives from its base name,
/// so two tables share one store dir without touching each other.
#[test]
fn two_tables_in_one_store_keep_their_files_apart() {
    let dir = tmp();
    let other = ShFiles::new("shtest");
    let sh = script_hash(&[0x5a]);
    let fresh = script_hash(&[0x5b]);
    let mine: Vec<Fk> = (1..=40u64).map(Fk).collect();
    let theirs: Vec<Fk> = (100..=103u64).map(Fk).collect();
    {
        let a =
            ScriptHashTable::create_with_scale(&dir, ShFiles::CREATES, HeadScale::Tiny).unwrap();
        let b = ScriptHashTable::create_with_scale(&dir, other, HeadScale::Tiny).unwrap();
        for fk in &mine[..20] {
            put_create(&a, rec(sh, fk.0, 0));
        }
        for fk in &theirs[..2] {
            put_create(&b, rec(sh, fk.0, 0));
        }
        a.seal_ingest().unwrap();
        b.seal_ingest().unwrap();
        for fk in &mine[20..] {
            put_create(&a, rec(sh, fk.0, 0));
        }
        for fk in &theirs[2..] {
            put_create(&b, rec(sh, fk.0, 0));
        }
        put_create(&a, rec(fresh, 7, 0));
        put_create(&b, rec(fresh, 9, 0));
        a.flush().unwrap();
        b.flush().unwrap();
    }
    let mut root: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    root.sort();
    assert_eq!(
        root,
        [
            "scripthash.body",
            "scripthash.ovf",
            "shtest.body",
            "shtest.ovf"
        ]
    );
    let names = |d: &str| {
        let mut v: Vec<String> = std::fs::read_dir(dir.join(d))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        v.sort();
        v
    };
    let sealed = [
        "000000",
        "000000.fuse8",
        "000000.idx",
        "body",
        "ingest",
        "ingest.occ",
    ];
    assert_eq!(names("scripthash.ovf"), sealed);
    assert_eq!(names("shtest.ovf"), sealed);
    let a = ScriptHashTable::open_with_scale(&dir, ShFiles::CREATES, HeadScale::Tiny).unwrap();
    let b = ScriptHashTable::open_with_scale(&dir, other, HeadScale::Tiny).unwrap();
    assert_eq!(a.create_fks(&sh).unwrap(), mine);
    assert_eq!(b.create_fks(&sh).unwrap(), theirs);
    assert_eq!(a.create_fks(&fresh).unwrap(), [Fk(7)]);
    assert_eq!(b.create_fks(&fresh).unwrap(), [Fk(9)]);
    assert_eq!(a.files(), ShFiles::CREATES);
    assert_eq!(b.files(), other);
    assert_eq!(ShFiles::CREATES.dirty(&dir), dir.join(SH_DIRTY_NAME));
    let scope = b.begin_dirty_write().unwrap();
    assert!(dir.join("shtest.dirty").is_file());
    assert!(!dir.join(SH_DIRTY_NAME).exists());
    drop(scope);
}

/// A `guard/sh-*` mark belongs to the create index: opening or creating
/// another table in the same store leaves it for the store open, which
/// marks the create index dirty before it drops the mark. The create
/// index's own open without a sorted main drops it.
#[test]
fn another_table_leaves_the_create_index_guard_marks() {
    let dir = tmp();
    drop(ScriptHashTable::create_with_scale(&dir, ShFiles::CREATES, HeadScale::Tiny).unwrap());
    let mark = dir.join("guard").join("sh-0000000000000001");
    std::fs::create_dir_all(mark.parent().unwrap()).unwrap();
    std::fs::write(&mark, b"mark").unwrap();
    let other = ShFiles::new("shtest");
    drop(ScriptHashTable::create_with_scale(&dir, other, HeadScale::Tiny).unwrap());
    assert!(mark.is_file(), "create left the mark");
    drop(ScriptHashTable::open_with_scale(&dir, other, HeadScale::Tiny).unwrap());
    assert!(mark.is_file(), "open left the mark");
    drop(ScriptHashTable::open_with_scale(&dir, ShFiles::CREATES, HeadScale::Tiny).unwrap());
    assert!(!mark.exists(), "the create index drops its own marks");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The count is the boundary's page index plus one when that page still
/// sits inside the extent. A zero base keeps the old count. A boundary
/// past the last page keeps the old count.
#[test]
fn new_extent_n_counts_pages_through_a_boundary_inside_the_extent() {
    let page = SH_PAGE_SIZE as u64;
    assert_eq!(new_extent_n(page, 4, page * 2), 2);
    assert_eq!(new_extent_n(0, 4, page), 4);
    // Base 1 keeps the page distance on the grid and takes the sum off it.
    assert_eq!(new_extent_n(1, 4, 1 + page), 2);
    assert_eq!(new_extent_n(page, 1, page * 2), 1);
    // Each guard keeps the old count on its own: a zero base, a boundary
    // off the page grid, and a boundary past the old span.
    assert_eq!(new_extent_n(0, 5, 0), 5);
    assert_eq!(new_extent_n(page, 4, page + 1), 4);
    assert_eq!(new_extent_n(page, 4, page * 3), 3);
    assert_eq!(new_extent_n(page, 2, page * 5), 2);
}

/// A positive create count loses the removed rows. Zero stays zero.
#[test]
fn new_creates_subtracts_only_from_a_positive_count() {
    assert_eq!(new_creates(5, 2), 3);
    assert_eq!(new_creates(0, 2), 0);
}

/// The alloc prefix stores every free-head word, one word apart from byte 24,
/// and the free count right after them.
#[test]
fn alloc_prefix_stores_every_free_head() {
    let mut state = AllocState {
        live_count: 3,
        bump: 4096,
        free_head: [0; SH_MAX_CLASS as usize + 1],
        free_seq: 0x5eed,
    };
    for (i, head) in state.free_head.iter_mut().enumerate() {
        *head = 1_000 + i as u64;
    }
    let mut buf = vec![0u8; UNDO_AT];
    fill_alloc_prefix(&mut buf, &state);
    for (i, head) in state.free_head.iter().enumerate() {
        let off = 24 + i * 8;
        let got = u64::from_le_bytes(buf[off..off + 8].try_into().unwrap());
        assert_eq!(got, *head, "free head {i}");
    }
    // The free count follows the last free head.
    let off = 24 + state.free_head.len() * 8;
    let got = u64::from_le_bytes(buf[off..off + 8].try_into().unwrap());
    assert_eq!(got, state.free_seq, "free count");
}

/// A buffer one byte short of an undo record is refused, not written.
#[test]
fn encode_undo_refuses_a_buffer_shorter_than_one_record() {
    let mut buf = [0u8; UNDO_LEN - 1];
    let err = encode_undo(
        &mut buf,
        &UndoRec {
            target: 0,
            image: 0,
            word: None,
        },
    )
    .unwrap_err();
    assert!(
        matches!(err, StoreError::Corrupt(m) if m.contains("undo record short")),
        "{err:?}"
    );
}

/// A main-home unlink notes its shard once, starting from an empty list.
#[test]
fn note_batch_body_records_a_main_shard_once() {
    let dir = tmp();
    let table = ScriptHashTable::create_tiny(&dir).unwrap();
    let mut sh = [0u8; 32];
    sh[0] = 0x07;
    let mut batch = UnlinkBatch::default();
    note_batch_body(&table, &mut batch, &sh, LocatedHome::Main);
    assert_eq!(batch.main_shards, vec![table.shard_index(&sh)]);
    note_batch_body(&table, &mut batch, &sh, LocatedHome::Main);
    assert_eq!(batch.main_shards.len(), 1);
}

/// A dropped fk strictly below a kept one is not a suffix. A higher fk that
/// was never stored still is. Dropping a whole page stops on an empty
/// predecessor instead of walking further for a missing higher fk.
#[test]
fn plan_extent_suffix_keeps_a_strict_tail() {
    use std::collections::BTreeSet;

    let page = SH_PAGE_SIZE as u64;
    let dir = tmp();

    let one = TableFile::create(dir.join("below.body"), TableKind::ScriptHash).unwrap();
    one.set_logical_len(page * 2).unwrap();
    let mut below = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut below, &[10, 30], page, 1, 0).unwrap();
    one.write_at(page, &below).unwrap();
    assert!(
        matches!(
            plan_extent_suffix(&one, page, &BTreeSet::from([10])).unwrap(),
            SuffixPlan::NotSuffix
        ),
        "a create below a kept fk is not a suffix"
    );

    let mut higher = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut higher, &[10, 20, 30], page, 1, 0).unwrap();
    one.write_at(page, &higher).unwrap();
    match plan_extent_suffix(&one, page, &BTreeSet::from([30, 40])).unwrap() {
        SuffixPlan::Rewrite { keep, removed, .. } => {
            assert_eq!(keep, vec![10, 20]);
            assert_eq!(removed, 1);
        }
        SuffixPlan::NotSuffix => panic!("a higher missing fk was treated as not a suffix"),
        SuffixPlan::Absent => panic!("a higher missing fk dropped the plan"),
        SuffixPlan::DropAll { .. } => panic!("a higher missing fk dropped the key"),
    }

    let two = TableFile::create(dir.join("empty-pred.body"), TableKind::ScriptHash).unwrap();
    two.set_logical_len(page * 3).unwrap();
    let mut lower = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut lower, &[], page, 2, page * 2).unwrap();
    let mut upper = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut upper, &[10, 20], page, 2, 0).unwrap();
    two.write_at(page, &lower).unwrap();
    two.write_at(page * 2, &upper).unwrap();
    match plan_extent_suffix(&two, page * 2, &BTreeSet::from([10, 20, 100])) {
        Err(StoreError::Corrupt(m)) if m.contains("predecessor page is empty") => {}
        Err(err) => panic!("expected an empty predecessor, got {err}"),
        Ok(SuffixPlan::NotSuffix) => panic!("empty predecessor returned not-suffix"),
        Ok(SuffixPlan::Absent) => panic!("empty predecessor returned absent"),
        Ok(SuffixPlan::DropAll { .. }) => panic!("empty predecessor dropped the key"),
        Ok(SuffixPlan::Rewrite { .. }) => panic!("empty predecessor rewrote the tail"),
    }
}

/// The previous page is one page below, and only when that page names this
/// one. Base zero has no slow walk. An unaligned base does not take the page
/// below unless the distance is a whole page. Adding the base reads past a
/// short file.
#[test]
fn predecessor_uses_the_previous_page_only_on_the_grid() {
    let page = SH_PAGE_SIZE as u64;
    let dir = tmp();

    let linked = TableFile::create(dir.join("linked.body"), TableKind::ScriptHash).unwrap();
    linked.set_logical_len(page * 2).unwrap();
    let mut head = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut head);
    sh_page_set_next(&mut head, page).unwrap();
    linked.write_at(0, &head).unwrap();
    assert_eq!(predecessor(&linked, 0, page).unwrap(), Some(0));

    let offgrid = TableFile::create(dir.join("offgrid.body"), TableKind::ScriptHash).unwrap();
    offgrid.set_logical_len(page * 3).unwrap();
    let mut mid = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut mid);
    sh_page_set_next(&mut mid, page * 2).unwrap();
    offgrid.write_at(page, &mid).unwrap();
    assert_eq!(predecessor(&offgrid, 1, page * 2).unwrap(), None);

    let short = TableFile::create(dir.join("short.body"), TableKind::ScriptHash).unwrap();
    short.set_logical_len(1 + page).unwrap();
    let mut at_one = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut at_one);
    short.write_at(1, &at_one).unwrap();
    assert!(
        predecessor(&short, 1, 1 + page * 2).is_err(),
        "the previous page is past the file"
    );
}
