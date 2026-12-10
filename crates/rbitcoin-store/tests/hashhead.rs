use rbitcoin_primitives::Fk;
use rbitcoin_store::error::StoreError;
use rbitcoin_store::hashhead::*;

fn tmp_path() -> std::path::PathBuf {
    let dir = rbitcoin_store::testutil::fresh_path("hh");
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("header.head")
}

/// A new head, its `.mlt`, and their directory are synced before create
/// returns. Each header is two pwrites, unordered without a sync, and the
/// first insert's mark images only the pages it fills: page 0 of an empty
/// head is not one of them. A restore recreates a lost name from the images.
#[cfg(debug_assertions)]
#[test]
fn create_syncs_the_head_and_multi_list_before_any_mark() {
    let path = tmp_path();
    rbitcoin_store::file::arm_fsync_dir_trace();
    let h = HashHead::create_with_slots(&path, DEFAULT_SLOTS).unwrap();
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    let mlt = MultiList::path_for(&path);
    let dir = path.parent().unwrap().to_path_buf();
    for want in [&path, &mlt, &dir] {
        assert!(
            synced.iter().any(|p| p == want),
            "{} was not synced at create: {synced:?}",
            want.display()
        );
    }
    drop(h);
}

#[test]
fn dense_load_inserts_until_full_without_rehash() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, DEFAULT_SLOTS).unwrap();
    assert!(!h.at_load_cap());
    assert_eq!(h.multi_count(), 0);
    for i in 0u64..50 {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&i.to_le_bytes());
        h.insert(&key, Fk(i + 1)).unwrap();
    }
    for i in 0u64..50 {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&i.to_le_bytes());
        assert_eq!(h.get(&key).unwrap(), Some(Fk(i + 1)));
    }
    let mut overflow = None;
    for i in 50u64..70 {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&i.to_le_bytes());
        match h.insert(&key, Fk(i + 1)) {
            Ok(_) => continue,
            Err(e) => {
                overflow = Some(e);
                break;
            }
        }
    }
    let err = overflow.expect("64-slot head must refuse past 7/8");
    assert!(
        matches!(err, StoreError::Corrupt(HASH_HEAD_FULL)),
        "got {err}"
    );
    assert_eq!(h.slots(), 64);
    assert_eq!(h.get(&[0u8; 32]).unwrap(), Some(Fk(1)));
    assert!(h.at_load_cap());
    cleanup_hh(&path);
}

fn key_in_chunk(chunk: u64, slots: u64, skip: &[[u8; 32]]) -> [u8; 32] {
    for i in 0u64.. {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&i.to_le_bytes());
        if skip.contains(&key) {
            continue;
        }
        if HashHead::hash_slot(&head_key_prefix(&key), slots) / SLOTS_PER_CHUNK == chunk {
            return key;
        }
    }
    unreachable!("no key hashed to chunk {chunk}")
}

fn chunk_pages(chunk: u64, slots: u64) -> Vec<u64> {
    let base = chunk * SLOTS_PER_CHUNK;
    let n = (slots - base).min(SLOTS_PER_CHUNK);
    let off = HashHead::slot_file_off(base);
    let len = n * SLOT_SIZE as u64;
    let first = off & !4095;
    let last = (off + len - 1) & !4095;
    let mut pages = Vec::new();
    let mut page = first;
    while page <= last {
        pages.push(page);
        page += 4096;
    }
    pages
}

fn zero_pages(path: &std::path::Path, pages: &[u64]) {
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    use std::io::{Seek, SeekFrom, Write};
    for &page in pages {
        file.seek(SeekFrom::Start(page)).unwrap();
        file.write_all(&[0u8; 4096]).unwrap();
    }
    file.sync_all().unwrap();
}

/// Zero the 4 KiB blocks the write covers, computed from the keys, not the sidecar.
fn zero_ahead_blocks(path: &std::path::Path, keys: &[[u8; 32]], slots: u64) {
    let mut pages = Vec::new();
    for key in keys {
        let chunk = HashHead::hash_slot(&head_key_prefix(key), slots) / SLOTS_PER_CHUNK;
        for page in chunk_pages(chunk, slots) {
            if !pages.contains(&page) {
                pages.push(page);
            }
        }
    }
    zero_pages(path, &pages);
}

#[test]
fn torn_chunk_restores_from_ahead_image() {
    let path = tmp_path();
    let keys: Vec<[u8; 32]> = (0u64..101)
        .map(|i| {
            let mut key = [0u8; 32];
            key[0..8].copy_from_slice(&i.to_le_bytes());
            key
        })
        .collect();
    {
        let h = HashHead::create_with_slots(&path, 256).unwrap();
        let batch: Vec<_> = keys[..100]
            .iter()
            .enumerate()
            .map(|(i, key)| (*key, Fk(i as u64 + 1)))
            .collect();
        h.insert_many(&batch).unwrap();
        h.flush().unwrap();
        fail_next_hash_head_flush_after_ahead(&path);
        assert!(
            h.insert_many(&[(keys[100], Fk(101))]).is_err(),
            "the failpoint must stop before the chunk pwrite"
        );
    }
    zero_ahead_blocks(&path, &[keys[100]], 256);
    let h = HashHead::open(&path).unwrap();
    for (i, key) in keys.iter().enumerate() {
        assert_eq!(
            h.get(key).unwrap(),
            Some(Fk(i as u64 + 1)),
            "key {i} lost after a torn chunk"
        );
    }
    let mark = path.parent().unwrap().join("guard/header.head");
    assert!(
        !mark.exists(),
        "open must remove the applied header.head mark"
    );
    cleanup_hh(&path);
}

/// The header table names up to 2,000 rows per head insert, and in a large
/// head each row sits in its own chunk. The cache holds them all, so the
/// batch is one mark and one set of syncs, not one per 256 chunks.
#[test]
fn a_full_header_batch_reaches_the_head_under_one_mark() {
    let path = tmp_path();
    let slots = 1u64 << 18;
    let mut chunks = std::collections::BTreeSet::new();
    let batch: Vec<([u8; 32], Fk)> = (0u64..)
        .map(|i| {
            let mut key = [0u8; 32];
            key[0..8].copy_from_slice(&i.to_le_bytes());
            key
        })
        .filter(|key| {
            chunks.insert(HashHead::hash_slot(&head_key_prefix(key), slots) / SLOTS_PER_CHUNK)
        })
        .take(2_001)
        .enumerate()
        .map(|(i, key)| (key, Fk(i as u64 + 1)))
        .collect();
    {
        let h = HashHead::create_with_slots(&path, slots).unwrap();
        // An empty head takes its first batch as one whole-table write.
        h.insert_many(&batch[..1]).unwrap();
        h.flush().unwrap();
        fail_next_hash_head_flush_after_ahead(&path);
        assert!(
            h.insert_many(&batch[1..]).is_err(),
            "the failpoint must stop the first flush before its pwrite"
        );
    }
    let h = HashHead::open(&path).unwrap();
    let missing = batch
        .iter()
        .filter(|(key, fk)| h.get(key).unwrap() != Some(*fk))
        .count();
    assert_eq!(missing, 0, "rows the batch's first mark did not hold");
    cleanup_hh(&path);
}

#[test]
fn leftover_ahead_pages_survive_a_later_write() {
    let path = tmp_path();
    let slots = 1024u64;
    let a = key_in_chunk(0, slots, &[]);
    let b = key_in_chunk(3, slots, std::slice::from_ref(&a));
    let c = key_in_chunk(6, slots, &[a, b]);
    let a2 = key_in_chunk(0, slots, &[a, b, c]);
    let b2 = key_in_chunk(3, slots, &[a, b, c, a2]);
    {
        let h = HashHead::create_with_slots(&path, slots).unwrap();
        h.insert_many(&[(a, Fk(1)), (b, Fk(2))]).unwrap();
        h.flush().unwrap();
        fail_next_hash_head_flush_on_second_write(&path);
        assert!(
            h.insert_many(&[(a2, Fk(3)), (b2, Fk(4))]).is_err(),
            "the failpoint must stop after the second chunk pwrite"
        );
        fail_next_hash_head_flush_after_ahead(&path);
        assert!(
            h.insert_many(&[(c, Fk(5))]).is_err(),
            "the later write must replace the sidecar"
        );
    }
    zero_pages(&path, &chunk_pages(0, slots));
    let h = HashHead::open(&path).unwrap();
    assert_eq!(
        h.get(&a).unwrap(),
        Some(Fk(1)),
        "the committed key on the first page was lost"
    );
    cleanup_hh(&path);
}

/// `.mlt` only appends. Its rows and length are durable before the head mark
/// arms, so the mark images `header.head` alone.
#[test]
fn an_mlt_append_is_durable_before_a_head_mark_that_names_only_the_head() {
    let path = tmp_path();
    let mut k1 = [0u8; 32];
    k1[0] = 0xab;
    k1[15] = 1;
    k1[16] = 1;
    let mut k2 = k1;
    k2[16] = 2;
    {
        let h = HashHead::create_with_slots(&path, DEFAULT_SLOTS).unwrap();
        h.insert(&k1, Fk(10)).unwrap();
        h.flush().unwrap();
        fail_next_hash_head_flush_after_ahead(&path);
        assert!(
            h.insert(&k2, Fk(20)).is_err(),
            "the failpoint must stop before the head write"
        );
    }
    let mark = std::fs::read(path.parent().unwrap().join("guard/header.head")).unwrap();
    assert!(
        !mark.windows(4).any(|w| w == b".mlt"),
        "the head mark must not image header.head.mlt"
    );
    assert_eq!(
        *MultiList::open(&path).unwrap().count.lock().unwrap(),
        2,
        "the .mlt rows must be published before the head mark arms"
    );
    zero_ahead_blocks(&path, &[k1, k2], DEFAULT_SLOTS);
    let h = HashHead::open(&path).unwrap();
    let all = h.get_all(&k1).unwrap();
    assert!(
        all.contains(&Fk(10)) && all.contains(&Fk(20)),
        "the head mark and the durable .mlt must give both values, got {all:?}"
    );
    cleanup_hh(&path);
}

/// A head flush whose `.mlt` length flush fails may have made that length
/// durable. The `.mlt` refuses later inserts until reopen, which reads the
/// rows the durable length names.
#[cfg(debug_assertions)]
#[test]
fn a_failed_mlt_length_flush_refuses_inserts_until_reopen() {
    let path = tmp_path();
    let mut k1 = [0u8; 32];
    k1[0] = 0xab;
    k1[15] = 1;
    k1[16] = 1;
    let mut k2 = k1;
    k2[16] = 2;
    let mut k3 = k1;
    k3[16] = 3;
    {
        let h = HashHead::create_with_slots(&path, DEFAULT_SLOTS).unwrap();
        h.insert(&k1, Fk(10)).unwrap();
        h.flush().unwrap();
        rbitcoin_store::io_handle::arm_fail_flush(h.multi.file.io_handle(), 1);
        assert!(h.insert(&k2, Fk(20)).is_err());
        assert!(
            h.insert(&k3, Fk(30)).is_err(),
            "an insert after a failed .mlt flush was accepted"
        );
    }
    let h = HashHead::open(&path).unwrap();
    assert!(h.get_all(&k1).unwrap().contains(&Fk(10)));
    h.insert(&k3, Fk(30)).expect("an insert after reopen");
    h.flush().unwrap();
    assert!(h.get_all(&k1).unwrap().contains(&Fk(30)));
    cleanup_hh(&path);
}

#[test]
fn persist_survives_reopen() {
    let path = tmp_path();
    {
        let h = HashHead::create_with_slots(&path, 256).unwrap();
        let mut batch = Vec::new();
        for i in 0u64..100 {
            let mut key = [0u8; 32];
            key[0..8].copy_from_slice(&i.to_le_bytes());
            batch.push((key, Fk(i + 1)));
        }
        h.insert_many(&batch).unwrap();
        h.flush().unwrap();
    }
    let h = HashHead::open(&path).unwrap();
    assert_eq!(h.occupied(), 100);
    for i in 0u64..100 {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&i.to_le_bytes());
        assert_eq!(h.get(&key).unwrap(), Some(Fk(i + 1)));
    }
    cleanup_hh(&path);
}

#[test]
fn bulk_fill_empty_roundtrip() {
    // Cold materialize path: empty table + pre-size + one insert_many.
    let path = tmp_path();
    // 20_000 keys at load 7/8 need 32_768 slots. create_with_slots is the live presize.
    let h = HashHead::create_with_slots(&path, 32_768).unwrap();
    let mut batch = Vec::new();
    for i in 0u64..20_000 {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&i.to_le_bytes());
        batch.push((key, Fk(i + 1)));
    }
    assert_eq!(h.occupied(), 0);
    h.insert_many(&batch).unwrap();
    assert_eq!(h.occupied(), 20_000);
    for i in [0u64, 1, 9999, 19_999] {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&i.to_le_bytes());
        assert_eq!(h.get(&key).unwrap(), Some(Fk(i + 1)));
    }
    // Second wave uses RMW path (non-empty).
    let mut more = Vec::new();
    for i in 20_000u64..21_000 {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&i.to_le_bytes());
        more.push((key, Fk(i + 1)));
    }
    h.insert_many(&more).unwrap();
    assert_eq!(h.occupied(), 21_000);
    assert_eq!(h.get(&[0u8; 32]).unwrap(), Some(Fk(1)));
    cleanup_hh(&path);
}

/// Whether `fallocate` reserves blocks on the filesystem under `dir`. Where
/// it does not, a grow extends the length only and the file stays sparse.
#[cfg(target_os = "linux")]
fn fallocate_reserves(dir: &std::path::Path) -> bool {
    use rbitcoin_store::file::{fallocate_unsupported, try_fallocate};
    let probe = dir.join("fallocate-probe");
    let file = std::fs::File::create(&probe).unwrap();
    let reserves = match try_fallocate(&file, 4096) {
        Ok(()) => true,
        Err(e) if fallocate_unsupported(&e) => false,
        Err(e) => panic!("fallocate probe in {}: {e}", dir.display()),
    };
    drop(file);
    std::fs::remove_file(&probe).unwrap();
    reserves
}

/// A head's file is exactly `need` long. Where `fallocate` reserves, every
/// byte of it is allocated, so a slot write cannot hit a full disk, and no
/// tail past it is.
#[cfg(target_os = "linux")]
pub(crate) fn assert_reserves_exactly(path: &std::path::Path, need: u64) {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::metadata(path).unwrap();
    assert_eq!(meta.len(), need, "{}", path.display());
    if !fallocate_reserves(path.parent().unwrap()) {
        return;
    }
    let allocated = meta.blocks() * 512;
    assert!(
        allocated >= need && allocated < need + 64 * 1024,
        "{}: {allocated} allocated for {need}",
        path.display()
    );
}

#[cfg(target_os = "linux")]
#[test]
fn create_and_replace_reserve_exactly_the_slot_table() {
    let path = tmp_path();
    let slots = 1 << 16;
    let need = |slots: u64| rbitcoin_store::file::FILE_HEADER_LEN as u64 + SLOT_SIZE as u64 * slots;
    let h = HashHead::create_with_slots(&path, slots).unwrap();
    assert_reserves_exactly(&path, need(slots));
    let grown = path.with_file_name("grown.head");
    let g = HashHead::create_replaced_oa(&grown, slots * 2).unwrap();
    assert_reserves_exactly(&grown, need(slots * 2));
    drop((h, g));
    cleanup_hh(&path);
}

#[test]
fn create_with_slots_presize() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, 1024).unwrap();
    assert_eq!(h.state.lock().unwrap().slots, 1024);
    assert_eq!(h.occupied(), 0);
    h.insert(&[1u8; 32], Fk(1)).unwrap();
    assert_eq!(h.get(&[1u8; 32]).unwrap(), Some(Fk(1)));
    cleanup_hh(&path);
}

#[test]
fn mainnet_scale_slot_targets() {
    assert_eq!(HeadScale::Tiny.initial_slots(), 64);
    assert_eq!(HeadScale::Mainnet.initial_slots(), 1 << 22);
    assert_eq!(HeadScale::Tiny.sh_main_shards(), 1);
    assert_eq!(HeadScale::Mainnet.sh_main_shards(), SH_MAIN_SHARDS_MAINNET);
    assert_eq!(sh_main_shard_count(HeadScale::Tiny), 1);
    assert_eq!(
        sh_main_shard_count(HeadScale::Mainnet),
        SH_MAIN_SHARDS_MAINNET
    );
}

#[test]
fn open_does_not_require_full_ram_copy() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, DEFAULT_SLOTS).unwrap();
    h.insert(&[1u8; 32], Fk(42)).unwrap();
    h.flush().unwrap();
    drop(h);
    let h = HashHead::open(&path).unwrap();
    assert_eq!(h.get(&[1u8; 32]).unwrap(), Some(Fk(42)));
    cleanup_hh(&path);
}

#[test]
fn slot_sorted_batch_matches_sequential_inserts() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, 1024).unwrap();
    let mut batch = Vec::new();
    for i in 0u64..500 {
        let mut key = [0u8; 32];
        // Scramble key so primary slots are not insertion order.
        key[0..8].copy_from_slice(&(i.wrapping_mul(0x9e3779b97f4a7c15)).to_le_bytes());
        batch.push((key, Fk(i + 1)));
    }
    h.insert_many(&batch).unwrap();
    for (key, fk) in &batch {
        assert_eq!(h.get(key).unwrap(), Some(*fk));
    }
    let mut upd = Vec::new();
    for i in 0u64..50 {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&(i.wrapping_mul(0x9e3779b97f4a7c15)).to_le_bytes());
        upd.push((key, Fk(10_000 + i)));
    }
    h.insert_many(&upd).unwrap();
    for (key, fk) in &upd {
        assert_eq!(h.get(key).unwrap(), Some(*fk));
    }
    assert_eq!(h.occupied(), 500);
    cleanup_hh(&path);
}

fn cleanup_hh(path: &std::path::Path) {
    if let Some(dir) = path.parent() {
        let name = dir.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if name.starts_with("rbitcoin-hh-") {
            let _ = std::fs::remove_dir_all(dir);
            return;
        }
    }
    let _ = std::fs::remove_file(path);
    let mut mlt = path.as_os_str().to_os_string();
    mlt.push(".mlt");
    let _ = std::fs::remove_file(mlt);
    discard_grow_part(path);
}

#[test]
fn prefix_collision_multi_list() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, DEFAULT_SLOTS).unwrap();
    // Same first 16 bytes, different trailing bytes.
    let mut k1 = [0u8; 32];
    k1[0] = 0xab;
    k1[15] = 1;
    k1[16] = 1;
    let mut k2 = k1;
    k2[16] = 2;
    h.insert(&k1, Fk(10)).unwrap();
    h.insert(&k2, Fk(20)).unwrap();
    assert_eq!(h.occupied(), 1); // one prefix slot
    let all1 = h.get_all(&k1).unwrap();
    let all2 = h.get_all(&k2).unwrap();
    assert_eq!(all1, all2);
    assert!(all1.contains(&Fk(10)) && all1.contains(&Fk(20)));
    assert_eq!(all1[0], Fk(20));
    assert_eq!(h.get(&k1).unwrap(), Some(Fk(20)));
    cleanup_hh(&path);
}

#[test]
fn bip30_same_full_key_multi() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, DEFAULT_SLOTS).unwrap();
    let key = [0x42u8; 32];
    h.insert(&key, Fk(1)).unwrap();
    h.insert(&key, Fk(2)).unwrap(); // same txid, second Class A row
    let all = h.get_all(&key).unwrap();
    assert_eq!(all, vec![Fk(2), Fk(1)]);
    assert_eq!(h.occupied(), 1);
    h.insert(&key, Fk(2)).unwrap();
    assert_eq!(h.get_all(&key).unwrap(), vec![Fk(2), Fk(1)]);
    h.flush().unwrap();
    let h2 = HashHead::open(&path).unwrap();
    assert_eq!(h2.get_all(&key).unwrap(), vec![Fk(2), Fk(1)]);
    cleanup_hh(&path);
}

#[test]
fn multi_list_survives_when_head_is_full() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, DEFAULT_SLOTS).unwrap();
    let mut k1 = [0u8; 32];
    k1[0..4].copy_from_slice(&1u32.to_le_bytes());
    let mut k2 = k1;
    k2[20] = 9;
    h.insert(&k1, Fk(100)).unwrap();
    h.insert(&k2, Fk(200)).unwrap();
    let mut n = 0u64;
    loop {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&(n + 1000).to_le_bytes());
        match h.insert(&key, Fk(n + 1)) {
            Ok(_) => n += 1,
            Err(StoreError::Corrupt(HASH_HEAD_FULL)) => break,
            Err(e) => panic!("unexpected {e}"),
        }
        assert!(n < 64, "must refuse before rewriting slots");
    }
    assert_eq!(h.slots(), 64);
    let all = h.get_all(&k1).unwrap();
    assert!(all.contains(&Fk(100)) && all.contains(&Fk(200)));
    cleanup_hh(&path);
}

#[test]
fn head_scale_prefix_and_pack_helpers() {
    assert_eq!(HeadScale::Tiny.initial_slots(), DEFAULT_SLOTS);
    assert_eq!(HeadScale::Mainnet.initial_slots(), 1 << 22);
    assert_eq!(
        sh_main_shard_count(HeadScale::Mainnet),
        SH_MAIN_SHARDS_MAINNET
    );
    assert_eq!(initial_slots_for(HeadScale::Tiny), DEFAULT_SLOTS);
    assert_eq!(initial_slots_for(HeadScale::Mainnet), 1 << 22);
    let full = [0xABu8; 32];
    let p = head_key_prefix(&full);
    assert_eq!(&p[..], &full[..16]);
    assert_eq!(pack_sole(Fk(7)), 7);
    // Multi-list journeys pack a small fk. Bit 56 is the low field those
    // journeys never place; subtracting 128 from that byte clears bit 63.
    let pm = pack_multi(Fk(3));
    assert_eq!(pm, (1u64 << 63) | 3);
    let (multi, fk) = unpack_value(pm);
    assert!(multi);
    assert_eq!(fk, Fk(3));
    let wide = Fk((1u64 << 56) | 3);
    let pm = pack_multi(wide);
    assert_eq!(pm, (1u64 << 63) | (1u64 << 56) | 3);
    let (multi, fk) = unpack_value(pm);
    assert!(multi);
    assert_eq!(fk, wide);
    let (multi, fk) = unpack_value(42);
    assert!(!multi);
    assert_eq!(fk, Fk(42));
}

#[test]
fn rewrite_to_slots_replaces_file_keeps_keys() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, 32).unwrap();
    let mut k_multi = [0u8; 32];
    k_multi[0] = 0x11;
    h.insert(&k_multi, Fk(1)).unwrap();
    h.insert(&k_multi, Fk(2)).unwrap();
    assert_eq!(h.multi_count(), 2);
    let mut k_sole = [0u8; 32];
    k_sole[0] = 0x22;
    h.insert(&k_sole, Fk(3)).unwrap();
    h.flush().unwrap();
    #[cfg(unix)]
    let old = std::fs::File::open(&path).unwrap();
    #[cfg(unix)]
    let old_ino = {
        use std::os::unix::fs::MetadataExt;
        old.metadata().unwrap().ino()
    };
    let h = h.rewrite_to_slots(64).unwrap();
    assert_eq!(h.slots(), 64);
    assert_eq!(h.get_all(&k_multi).unwrap(), vec![Fk(2), Fk(1)]);
    assert_eq!(h.get(&k_sole).unwrap(), Some(Fk(3)));
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_ne!(
            std::fs::metadata(&path).unwrap().ino(),
            old_ino,
            "open-grow must replace the OA file, not zero the live inode"
        );
        drop(old);
    }
    cleanup_hh(&path);
}

#[test]
fn rewrite_to_slots_discards_leftover_grow_keeps_old_keys() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, 32).unwrap();
    let mut k = [0u8; 32];
    k[0] = 0x33;
    h.insert(&k, Fk(9)).unwrap();
    h.flush().unwrap();
    let grow = grow_part_path(&path);
    std::fs::write(&grow, b"stale-grow").unwrap();
    let h = h.rewrite_to_slots(64).unwrap();
    assert_eq!(h.slots(), 64);
    assert_eq!(h.get(&k).unwrap(), Some(Fk(9)));
    assert!(
        !grow.exists(),
        "leftover .grow must not remain after rewrite"
    );
    cleanup_hh(&path);
}

#[test]
fn hashhead_empty_insert_get_miss_flush_and_reopen_multi() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, 16).unwrap();
    h.insert_many(&[]).unwrap();
    assert!(h.get(&[0u8; 32]).unwrap().is_none());
    assert!(h.get_all(&[0u8; 32]).unwrap().is_empty());
    let key = [0x55u8; 32];
    h.insert(&key, Fk(1)).unwrap();
    h.insert(&key, Fk(2)).unwrap();
    h.insert(&key, Fk(3)).unwrap();
    assert_eq!(h.get_all(&key).unwrap(), vec![Fk(3), Fk(2), Fk(1)]);
    assert_eq!(h.get(&key).unwrap(), Some(Fk(3)));
    h.flush().unwrap();
    h.flush_async().unwrap();
    drop(h);
    let h = HashHead::open(&path).unwrap();
    assert_eq!(h.get_all(&key).unwrap(), vec![Fk(3), Fk(2), Fk(1)]);
    let mut mlt = path.as_os_str().to_os_string();
    mlt.push(".mlt");
    assert!(std::path::PathBuf::from(mlt).exists());
    cleanup_hh(&path);
}

#[test]
fn multi_list_get_reads_create_and_next() {
    let path = tmp_path();
    let list = MultiList::create(&path).unwrap();
    let create = Fk(0x0102_0304_0506_0708);
    let a = list.append(create, Fk::NULL).unwrap();
    let b = list.append(Fk(9), a).unwrap();
    assert_eq!(list.get(a).unwrap(), (create, Fk::NULL));
    assert_eq!(list.get(b).unwrap(), (Fk(9), a));
    match list.get(Fk(99)) {
        Err(StoreError::NotFound) => {}
        other => panic!("missing multi row must be NotFound, got {other:?}"),
    }
    cleanup_hh(&path);
}

#[test]
fn hashhead_one_key_roundtrip() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, 64).unwrap();
    let mut key = [0u8; 32];
    key[0] = 9;
    h.insert_many(&[(key, Fk(77)), (key, Fk(78))]).unwrap();
    assert_eq!(h.get_all(&key).unwrap(), vec![Fk(78), Fk(77)]);
    assert_eq!(h.occupied(), 1);
    cleanup_hh(&path);
}

/// A bare file name has no directory for `guard/header.head`. Open refuses
/// it, as the arm and the clear do, instead of skipping the restore.
#[test]
fn open_refuses_a_bare_file_name() {
    match HashHead::open("hashhead-bare-name") {
        Err(StoreError::Rejected(_)) => {}
        Err(e) => panic!("bare name opened past the guard: {e:?}"),
        Ok(_) => panic!("bare name opened"),
    }
}

/// The first insert into an empty head writes and images only the pages its
/// keys land in. An empty table is all zeros on disk, so writing the whole
/// table would cost a mark the size of the table at mainnet scale.
#[cfg(debug_assertions)]
#[test]
fn a_first_insert_writes_only_the_pages_it_fills() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, 1 << 16).unwrap();
    let mut key = [0u8; 32];
    key[0] = 0x5c;
    rbitcoin_store::file::arm_write_trace();
    h.insert(&key, Fk(7)).unwrap();
    let written: u64 = rbitcoin_store::file::take_write_trace()
        .into_iter()
        .filter_map(|w| match w {
            rbitcoin_store::file::TracedWrite::Write { path: p, len, .. } if p == path => Some(len),
            _ => None,
        })
        .sum();
    assert!(
        written <= 2 * 4096,
        "the first insert wrote {written} bytes"
    );
    assert_eq!(h.get_all(&key).unwrap(), vec![Fk(7)]);
    drop(h);
    let h = HashHead::open(&path).unwrap();
    assert_eq!(h.get_all(&key).unwrap(), vec![Fk(7)]);
    cleanup_hh(&path);
}

fn key_for_slot(slot: u64, slots: u64) -> [u8; 32] {
    for i in 0u64.. {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&i.to_le_bytes());
        if HashHead::hash_slot(&head_key_prefix(&key), slots) == slot {
            return key;
        }
    }
    unreachable!("no key hashed to slot {slot} of {slots}")
}

/// Open walks 4096-slot batches. A key in the second batch is at
/// `header + slot * SLOT_SIZE`, and `slots - slot` is the remainder.
#[test]
fn open_reads_a_key_in_the_second_4096_slot_batch() {
    let path = tmp_path();
    let slots = 8192u64;
    let key = key_for_slot(5000, slots);
    {
        let h = HashHead::create_with_slots(&path, slots).unwrap();
        h.insert(&key, Fk(9)).unwrap();
        h.flush().unwrap();
    }
    let h = HashHead::open(&path).unwrap();
    assert_eq!(h.get(&key).unwrap(), Some(Fk(9)));
    assert_eq!(h.occupied(), 1);
    let h = h.rewrite_to_slots(16_384).unwrap();
    assert_eq!(h.slots(), 16_384);
    assert_eq!(h.get(&key).unwrap(), Some(Fk(9)));
    cleanup_hh(&path);
}

/// Rewrite copies with the same batch offset. Two keys whose new home is the
/// last slot wrap with `(slot + 1) & (slots - 1)`.
#[test]
fn rewrite_places_keys_that_wrap_the_last_slot() {
    let path = tmp_path();
    let k1 = key_for_slot(63, 64);
    let k2 = {
        let skip = k1;
        let mut found = None;
        for i in 0u64.. {
            let mut key = [0u8; 32];
            key[0..8].copy_from_slice(&i.to_le_bytes());
            if key == skip {
                continue;
            }
            if HashHead::hash_slot(&head_key_prefix(&key), 64) == 63 {
                found = Some(key);
                break;
            }
        }
        found.expect("second key for slot 63")
    };
    let h = HashHead::create_with_slots(&path, 32).unwrap();
    h.insert(&k1, Fk(1)).unwrap();
    h.insert(&k2, Fk(2)).unwrap();
    h.flush().unwrap();
    let h = h.rewrite_to_slots(64).unwrap();
    assert_eq!(h.slots(), 64);
    assert_eq!(h.get_all(&k1).unwrap(), vec![Fk(1)]);
    assert_eq!(h.get_all(&k2).unwrap(), vec![Fk(2)]);
    cleanup_hh(&path);
}

/// A header-only file is `body == 0`, not a non-multiple of the slot size.
/// A short remainder is the other arm of that or.
#[test]
fn open_rejects_an_empty_hash_head_body() {
    let path = tmp_path();
    std::fs::write(
        &path,
        rbitcoin_store::file::encode_leading_header(
            rbitcoin_primitives::TableKind::HashHead,
            rbitcoin_store::file::FILE_HEADER_LEN as u64,
        ),
    )
    .unwrap();
    match HashHead::open(&path) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("hash head size"), "{m}"),
        _ => panic!("empty body must be Corrupt size"),
    }
    let short = tmp_path();
    let mut raw = rbitcoin_store::file::encode_leading_header(
        rbitcoin_primitives::TableKind::HashHead,
        rbitcoin_store::file::FILE_HEADER_LEN as u64 + 8,
    )
    .to_vec();
    raw.resize(rbitcoin_store::file::FILE_HEADER_LEN + 8, 0);
    std::fs::write(&short, &raw).unwrap();
    match HashHead::open(&short) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("hash head size"), "{m}"),
        _ => panic!("a non-multiple body must be Corrupt size"),
    }
    cleanup_hh(&path);
    cleanup_hh(&short);
}

/// Insert into a non-empty table walks `i += 1` per placed key.
#[test]
fn insert_many_after_the_first_key_places_the_rest() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, 64).unwrap();
    let mut k0 = [0u8; 32];
    k0[0] = 0x01;
    h.insert(&k0, Fk(1)).unwrap();
    let batch: Vec<_> = (2u64..6)
        .map(|i| {
            let mut key = [0u8; 32];
            key[0] = i as u8;
            (key, Fk(i))
        })
        .collect();
    h.insert_many(&batch).unwrap();
    assert_eq!(h.occupied(), 5);
    assert_eq!(h.get(&k0).unwrap(), Some(Fk(1)));
    for (key, fk) in &batch {
        assert_eq!(h.get(key).unwrap(), Some(*fk));
    }
    cleanup_hh(&path);
}

/// `flush` / `flush_async` call through to the table files. An injected
/// failure must surface; a function replaced with `Ok(())` would swallow it.
#[cfg(debug_assertions)]
#[test]
fn flush_and_flush_async_run_the_table_persists() {
    let path = tmp_path();
    let h = HashHead::create_with_slots(&path, DEFAULT_SLOTS).unwrap();
    let mut key = [0u8; 32];
    key[0] = 0x44;
    h.insert(&key, Fk(4)).unwrap();
    struct Disarm(rbitcoin_store::io_handle::IoHandle);
    impl Drop for Disarm {
        fn drop(&mut self) {
            rbitcoin_store::io_handle::disarm_pwrite(self.0);
        }
    }
    let handle = h.file.io_handle();
    rbitcoin_store::io_handle::arm_fail_flush(handle, 1);
    let _d = Disarm(handle);
    assert!(
        h.flush().is_err(),
        "HashHead::flush must hit the table flush"
    );
    drop(_d);

    let handle = h.file.io_handle();
    rbitcoin_store::io_handle::arm_fail_hwm_pwrites(handle, 1);
    let _d = Disarm(handle);
    assert!(
        h.flush_async().is_err(),
        "HashHead::flush_async must persist the header"
    );
    drop(_d);

    let handle = h.multi.file.io_handle();
    rbitcoin_store::io_handle::arm_fail_hwm_pwrites(handle, 1);
    let _d = Disarm(handle);
    assert!(
        h.multi.flush_async().is_err(),
        "MultiList::flush_async must persist the header"
    );
    cleanup_hh(&path);
}
