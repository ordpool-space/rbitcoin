use rbitcoin_primitives::Fk;
use rbitcoin_store::error::StoreError;
use rbitcoin_store::file::FILE_HEADER_LEN;
use rbitcoin_store::open_address::{MAX_LOAD_DEN, MAX_LOAD_NUM};
use rbitcoin_store::scripthash_head::*;
use rbitcoin_store::scripthash_layout::{ShHeadValue, SH_HEAD_SLOT_SIZE};
use rbitcoin_store::scripthash_mphf::MIX_FOOTER_LEN;
use std::time::Instant;

/// The ingest head reserves exactly its slot table plus the trailing SHMX footer.
#[cfg(target_os = "linux")]
#[test]
fn create_reserves_exactly_the_slot_table() {
    let dir = rbitcoin_store::testutil::fresh_path("shhead-reserve");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("scripthash.ingest");
    let slots = 1 << 16;
    let h = ScriptHashHead::create_with_slots(&path, slots).unwrap();
    let need = FILE_HEADER_LEN as u64 + SH_HEAD_SLOT_SIZE as u64 * slots + MIX_FOOTER_LEN as u64;
    crate::hashhead::assert_reserves_exactly(&path, need);
    drop(h);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn prefix_shard_of_high_bits_contiguous() {
    // 16 shards: first nibble of byte 0.
    assert_eq!(prefix_shard_of(&[0x00; 32], 16), 0);
    assert_eq!(prefix_shard_of(&[0x0f; 32], 16), 0);
    let mut k = [0u8; 32];
    k[0] = 0x10;
    assert_eq!(prefix_shard_of(&k, 16), 1);
    k[0] = 0x1f;
    assert_eq!(prefix_shard_of(&k, 16), 1);
    k[0] = 0xf0;
    assert_eq!(prefix_shard_of(&k, 16), 15);
    k[0] = 0xff;
    assert_eq!(prefix_shard_of(&k, 16), 15);
    // Lex order of first byte maps to non-decreasing shard ids.
    let mut prev = 0usize;
    for b in 0u16..=255 {
        k[0] = b as u8;
        let s = prefix_shard_of(&k, 16);
        assert!(s >= prev, "b={b:#x} shard={s} prev={prev}");
        prev = s;
    }
    assert_eq!(prefix_shard_of(&[0xab; 32], 1), 0);
}

#[test]
fn head_insert_get_clear() {
    let path = std::env::temp_dir().join(format!(
        "rbitcoin-shhead-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
    let h = ScriptHashHead::create_with_slots(&path, 64).unwrap();
    let mut key = [0u8; 32];
    key[0] = 7;
    let val = ShHeadValue::inline_one(Fk(42));
    h.insert(&key, &val).unwrap();
    assert_eq!(h.get(&key).unwrap().unwrap(), val);
    assert!(h.clear_key(&key).unwrap());
    assert!(h.get(&key).unwrap().is_none());
    // Sidecar tracks occupied; reopen without full scan path for tiny files.
    drop(h);
    let h2 = ScriptHashHead::open(&path).unwrap().expect("live head");
    assert!(h2.is_known_empty() || h2.occupied() >= 1); // soft-clear keeps slot
    assert!(h2.get(&key).unwrap().is_none());
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
}

#[test]
fn open_large_without_occ_skips_scan_not_empty() {
    // Body just over OCC_SCAN_BYTE_CAP → skip full scan when .occ missing.
    let path = std::env::temp_dir().join(format!(
        "rbitcoin-shhead-large-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
    // body = slots * 24 B; need body > 16 MiB ⇒ slots ≥ 699_051.
    let min_slots = (OCC_SCAN_BYTE_CAP / SH_HEAD_SLOT_SIZE as u64) + 1;
    let slots = min_slots.next_power_of_two();
    assert!(slots * SH_HEAD_SLOT_SIZE as u64 > OCC_SCAN_BYTE_CAP);
    let h = ScriptHashHead::create_with_slots(&path, slots).unwrap();
    assert!(h.is_known_empty());
    let mut key = [0u8; 32];
    key[0] = 0xab;
    h.insert(&key, &ShHeadValue::inline_one(Fk(1))).unwrap();
    assert_eq!(h.occupied(), 1);
    drop(h);
    // Drop sidecar only — reopen must not scan body and must not claim empty.
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
    let t0 = Instant::now();
    let h2 = ScriptHashHead::open(&path).unwrap().expect("live head");
    let open_ms = t0.elapsed().as_millis();
    assert!(
        !h2.is_known_empty(),
        "missing .occ on large head must not report empty"
    );
    assert!(
        open_ms < 2_000,
        "open without .occ must skip full scan (took {open_ms}ms)"
    );
    // Lookups still work (probe, not occupancy).
    assert_eq!(h2.get(&key).unwrap().unwrap().inline_fks(), vec![Fk(1)]);
    assert!(
        h2.load_ratio().is_none(),
        "unknown occupancy is not a numeric load"
    );
    assert_eq!(h2.room_before_seal(), 0);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
}

/// A kill after the table write and before the sidecar rename leaves live
/// slots with `.occ` still 0. The next `insert_many` must not bulk-fill
/// over those slots.
#[test]
fn zero_occ_sidecar_does_not_bulk_fill_over_live_slots() {
    let path = std::env::temp_dir().join(format!(
        "rbitcoin-shhead-zero-occ-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
    let min_slots = (OCC_SCAN_BYTE_CAP / SH_HEAD_SLOT_SIZE as u64) + 1;
    let slots = min_slots.next_power_of_two();
    assert!(slots * SH_HEAD_SLOT_SIZE as u64 > OCC_SCAN_BYTE_CAP);
    let h = ScriptHashHead::create_with_slots(&path, slots).unwrap();
    let mut key_a = [0u8; 32];
    key_a[0] = 0x11;
    let val_a = ShHeadValue::inline_one(Fk(7));
    h.insert_many(&[(key_a, val_a.clone())]).unwrap();
    assert_eq!(h.get(&key_a).unwrap().unwrap(), val_a);
    drop(h);
    store_occ_sidecar(&path, 0).unwrap();
    let h = ScriptHashHead::open(&path).unwrap().expect("live head");
    assert!(
        !h.is_known_empty(),
        "a zero .occ on a live head reported empty"
    );
    assert_eq!(h.occupied(), 1, "open kept the zero .occ count");
    let mut key_b = [0u8; 32];
    key_b[0] = 0x22;
    let val_b = ShHeadValue::inline_one(Fk(9));
    h.insert_many(&[(key_b, val_b.clone())]).unwrap();
    assert_eq!(
        h.get(&key_a).unwrap().map(|v| v.inline_fks()),
        Some(vec![Fk(7)]),
        "a zero .occ let the next insert overwrite the live head"
    );
    assert_eq!(h.get(&key_b).unwrap().unwrap().inline_fks(), vec![Fk(9)]);
    assert_eq!(h.occupied(), 2, "open count plus the new key");
    assert_eq!(load_occ_sidecar(&path), Some(2));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
}

/// A large ingest this process created and never filled is still `.occ` 0.
/// Open must remove it so the next start has no table to scan.
#[test]
fn open_removes_a_large_empty_zero_occ() {
    let path = std::env::temp_dir().join(format!(
        "rbitcoin-shhead-empty-occ-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
    let min_slots = (OCC_SCAN_BYTE_CAP / SH_HEAD_SLOT_SIZE as u64) + 1;
    let slots = min_slots.next_power_of_two();
    assert!(slots * SH_HEAD_SLOT_SIZE as u64 > OCC_SCAN_BYTE_CAP);
    let h = ScriptHashHead::create_with_slots(&path, slots).unwrap();
    assert!(h.is_known_empty());
    drop(h);
    assert!(path.exists());
    let opened = ScriptHashHead::open(&path).unwrap();
    assert!(opened.is_none(), "open kept a large empty ingest");
    assert!(!path.exists(), "open left a large empty ingest on disk");
    assert!(
        !occ_sidecar_path(&path).exists(),
        "open left a zero occupancy sidecar on disk"
    );
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
}

/// `insert_many` must surface a `.occ` rename error. A directory at the
/// sidecar path makes that rename fail.
#[test]
fn insert_many_returns_sidecar_rename_error() {
    let path = std::env::temp_dir().join(format!(
        "rbitcoin-shhead-occ-dir-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let occ = occ_sidecar_path(&path);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_dir_all(&occ);
    let h = ScriptHashHead::create_with_slots(&path, 8).unwrap();
    std::fs::remove_file(&occ).unwrap();
    std::fs::create_dir(&occ).unwrap();
    let mut key = [0u8; 32];
    key[0] = 1;
    let err = h.insert_many(&[(key, ShHeadValue::inline_one(Fk(1)))]);
    assert!(err.is_err(), "a sidecar rename error must fail insert_many");
    drop(h);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_dir_all(&occ);
}

#[test]
fn scripthash_head_insert_many_full_without_rehash() {
    let path = std::env::temp_dir().join(format!(
        "rbitcoin-shhead-full-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let h = ScriptHashHead::create_with_slots(&path, 8).unwrap();
    h.insert_many(&[]).unwrap();
    let mut k0 = [0u8; 32];
    k0[0] = 1;
    h.insert(&k0, &ShHeadValue::Empty).unwrap();
    assert!(!h.clear_key(&k0).unwrap());

    let mut n = 0u64;
    loop {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&n.to_le_bytes());
        match h.insert(&key, &ShHeadValue::inline_one(Fk(n + 1))) {
            Ok(()) => n += 1,
            Err(StoreError::Corrupt(SH_HEAD_FULL)) => break,
            Err(e) => panic!("unexpected {e}"),
        }
        assert!(n < 16, "must not grow 8-slot ingest OA");
    }
    assert_eq!(
        n,
        8 * MAX_LOAD_NUM / MAX_LOAD_DEN,
        "FULL is the 7/8 load cap, not every slot"
    );
    assert_eq!(h.occupied(), n);
    let mut seen = 0u64;
    h.for_each_occupied(|_full, val| {
        assert!(!val.is_empty());
        seen += 1;
        Ok(())
    })
    .unwrap();
    assert!(seen >= 1);
    rbitcoin_store::io_handle::arm_fail_flush(h.file.io_handle(), 1);
    assert!(h.flush().is_err(), "flush must surface fail_flush");
    rbitcoin_store::io_handle::disarm_handle(h.file.io_handle());
    drop(h);
    let h2 = ScriptHashHead::open(&path).unwrap().expect("live head");
    let mut key = [0u8; 32];
    key[0..8].copy_from_slice(&5u64.to_le_bytes());
    assert!(h2.get(&key).unwrap().is_some());
    {
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len((FILE_HEADER_LEN + 3) as u64)
            .unwrap();
    }
    assert!(matches!(
        ScriptHashHead::open(&path),
        Err(StoreError::Corrupt(_))
    ));
    let _ = std::fs::remove_file(&path);
}

#[test]
fn sh_head_one_key_roundtrip() {
    let path = std::env::temp_dir().join(format!(
        "rbitcoin-shhead-one-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
    let h = ScriptHashHead::create_with_slots(&path, 64).unwrap();
    let mut key = [0u8; 32];
    key[0] = 3;
    h.insert_many(&[
        (key, ShHeadValue::inline_one(Fk(19))),
        (key, ShHeadValue::inline_one(Fk(20))),
    ])
    .unwrap();
    assert_eq!(
        h.get(&key).unwrap().unwrap(),
        ShHeadValue::inline_one(Fk(20))
    );
    assert_eq!(h.occupied(), 1);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
}

#[test]
fn occ_sidecar_reads_the_count_and_ignores_short() {
    let path = std::env::temp_dir().join(format!(
        "rbitcoin-shocc-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
    store_occ_sidecar(&path, 17).unwrap();
    assert_eq!(load_occ_sidecar(&path), Some(17));
    std::fs::write(occ_sidecar_path(&path), b"SHOCC001").unwrap();
    assert_eq!(load_occ_sidecar(&path), None);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
}

fn key_in_chunk(h: &ScriptHashHead, chunk: u64, slots: u64, skip: &[[u8; 32]]) -> [u8; 32] {
    for i in 0u64.. {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&i.to_le_bytes());
        if skip.contains(&key) {
            continue;
        }
        if h.hash_slot_of(&ScriptHashHead::to_key(&key), slots) / SLOTS_PER_CHUNK == chunk {
            return key;
        }
    }
    unreachable!("no key hashed to chunk {chunk}")
}

fn chunk_pages(chunk: u64, slots: u64) -> Vec<u64> {
    let base = chunk * SLOTS_PER_CHUNK;
    let n = (slots - base).min(SLOTS_PER_CHUNK);
    let off = ScriptHashHead::slot_file_off(base);
    let len = n * SH_HEAD_SLOT_SIZE as u64;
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

/// Collect the 4 KiB blocks the write covers, computed from the keys, not the sidecar.
fn ahead_block_pages(h: &ScriptHashHead, keys: &[[u8; 32]], slots: u64) -> Vec<u64> {
    let mut pages = Vec::new();
    for key in keys {
        let chunk = h.hash_slot_of(&ScriptHashHead::to_key(key), slots) / SLOTS_PER_CHUNK;
        for page in chunk_pages(chunk, slots) {
            if !pages.contains(&page) {
                pages.push(page);
            }
        }
    }
    pages
}

#[test]
fn torn_chunk_restores_from_ahead_image() {
    let path = std::env::temp_dir().join(format!(
        "rbitcoin-shhead-ahead-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
    let keys: Vec<[u8; 32]> = (0u64..101)
        .map(|i| {
            let mut k = [0u8; 32];
            k[0..8].copy_from_slice(&i.to_le_bytes());
            k
        })
        .collect();
    let pages_to_zero = {
        let h = ScriptHashHead::create_with_slots(&path, 256).unwrap();
        let batch: Vec<_> = keys[..100]
            .iter()
            .enumerate()
            .map(|(i, k)| (*k, ShHeadValue::inline_one(Fk(i as u64 + 1))))
            .collect();
        h.insert_many(&batch).unwrap();
        h.flush().unwrap();
        fail_next_scripthash_head_flush_after_ahead(&path);
        assert!(
            h.insert_many(&[(keys[100], ShHeadValue::inline_one(Fk(101)))])
                .is_err(),
            "the failpoint must stop before the chunk pwrite"
        );
        ahead_block_pages(&h, &[keys[100]], 256)
    };
    zero_pages(&path, &pages_to_zero);
    let h = ScriptHashHead::open(&path).unwrap().expect("live head");
    for (i, key) in keys.iter().enumerate() {
        assert_eq!(
            h.get(key).unwrap(),
            Some(ShHeadValue::inline_one(Fk(i as u64 + 1))),
            "key {i} lost after a torn chunk"
        );
    }
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
}

#[test]
fn leftover_ahead_pages_survive_a_later_write() {
    let path = std::env::temp_dir().join(format!(
        "rbitcoin-shhead-merge-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
    let slots = 1024u64;
    {
        let h = ScriptHashHead::create_with_slots(&path, slots).unwrap();
        let a = key_in_chunk(&h, 0, slots, &[]);
        let b = key_in_chunk(&h, 3, slots, std::slice::from_ref(&a));
        let c = key_in_chunk(&h, 6, slots, &[a, b]);
        let a2 = key_in_chunk(&h, 0, slots, &[a, b, c]);
        let b2 = key_in_chunk(&h, 3, slots, &[a, b, c, a2]);
        h.insert_many(&[
            (a, ShHeadValue::inline_one(Fk(1))),
            (b, ShHeadValue::inline_one(Fk(2))),
        ])
        .unwrap();
        h.flush().unwrap();
        fail_next_scripthash_head_flush_on_second_write(&path);
        assert!(
            h.insert_many(&[
                (a2, ShHeadValue::inline_one(Fk(3))),
                (b2, ShHeadValue::inline_one(Fk(4))),
            ])
            .is_err(),
            "the failpoint must stop after the second chunk pwrite"
        );
        fail_next_scripthash_head_flush_after_ahead(&path);
        assert!(
            h.insert_many(&[(c, ShHeadValue::inline_one(Fk(5)))])
                .is_err(),
            "the later write must replace the sidecar"
        );
        drop(h);
        zero_pages(&path, &chunk_pages(0, slots));
        let h = ScriptHashHead::open(&path).unwrap().expect("live head");
        assert_eq!(
            h.get(&a).unwrap(),
            Some(ShHeadValue::inline_one(Fk(1))),
            "the committed key on the first page was lost"
        );
    }
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
}

/// A full chunk cache syncs and drops its sidecar. The next wave must not
/// rewrite those pages into the image a failed sync leaves behind.
#[test]
fn cache_eviction_leaves_one_wave_in_the_ahead_image() {
    let path = std::env::temp_dir().join(format!(
        "rbitcoin-shhead-wave-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
    let distant = CHUNK_CACHE_MAX as u64 + 50;
    let slots = (distant + 1) * SLOTS_PER_CHUNK;
    let slots = slots.next_power_of_two();
    let mut wave_pages: Vec<u64> = (0..CHUNK_CACHE_MAX as u64)
        .flat_map(|chunk| chunk_pages(chunk, slots))
        .collect();
    wave_pages.sort_unstable();
    wave_pages.dedup();
    let mut all_pages = wave_pages.clone();
    all_pages.extend(chunk_pages(distant, slots));
    all_pages.sort_unstable();
    all_pages.dedup();
    assert!(
        all_pages.len() > wave_pages.len(),
        "the extra chunk must add a page or the pin cannot see a merged sidecar"
    );
    {
        let h = ScriptHashHead::create_with_slots(&path, slots).unwrap();
        let mut want = vec![false; distant as usize + 1];
        let mut keys = Vec::with_capacity(CHUNK_CACHE_MAX + 1);
        for i in 0u64.. {
            let mut key = [0u8; 32];
            key[0..8].copy_from_slice(&i.to_le_bytes());
            let chunk = h.hash_slot_of(&ScriptHashHead::to_key(&key), slots) / SLOTS_PER_CHUNK;
            let hit = (chunk as usize) < CHUNK_CACHE_MAX || chunk == distant;
            if hit && !want[chunk as usize] {
                want[chunk as usize] = true;
                keys.push(key);
                if keys.len() == CHUNK_CACHE_MAX + 1 {
                    break;
                }
            }
        }
        let batch: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(i, key)| (*key, ShHeadValue::inline_one(Fk(i as u64 + 1))))
            .collect();
        let seed = key_in_chunk(&h, CHUNK_CACHE_MAX as u64 + 2, slots, &keys);
        h.insert_many(&[(seed, ShHeadValue::inline_one(Fk(1)))])
            .unwrap();
        h.flush().unwrap();
        let handle = h.file.io_handle();
        let _disarm = rbitcoin_store::io_handle::FaultGuard::handle(handle);
        rbitcoin_store::io_handle::arm_fail_sync(handle, 1);
        assert!(
            h.insert_many(&batch).is_err(),
            "the armed sync must fail the wave barrier"
        );
    }
    let mut name = path.file_name().unwrap().to_os_string();
    name.push(".ahead");
    let ahead = path.parent().unwrap().join(name);
    let raw = std::fs::read(&ahead).expect("ahead image");
    let pages = u32::from_le_bytes(raw[8..12].try_into().unwrap()) as usize;
    assert_eq!(
        pages,
        wave_pages.len(),
        "the sidecar kept pages from more than one cache wave"
    );
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(&ahead);
    let _ = std::fs::remove_file(occ_sidecar_path(&path));
}

/// A fill of an empty table writes each run of adjacent slots once, not
/// one write per 24-byte slot. Every key reads back.
#[cfg(debug_assertions)]
#[test]
fn bulk_fill_writes_each_run_of_adjacent_slots_once() {
    use rbitcoin_store::file::{arm_write_trace, take_write_trace, TracedWrite};
    use rbitcoin_store::scripthash_layout::{ShHeadKey, SH_HEAD_KEY_LEN};
    let dir = rbitcoin_store::testutil::TempDir::labeled("shhead-runs").unwrap();
    let path = dir.path.join("head");
    let slots = 64u64;
    let h = ScriptHashHead::create_with_slots(&path, slots).unwrap();
    let entries: Vec<(ShHeadKey, ShHeadValue)> = (0u64..40)
        .map(|i| {
            let mut full = [0u8; 32];
            full[..8].copy_from_slice(&i.wrapping_mul(0x9e37_79b9_7f4a_7c15).to_le_bytes());
            full[8] = 1;
            (
                ScriptHashHead::to_key(&full),
                ShHeadValue::inline_one(Fk(i + 1)),
            )
        })
        .collect();
    let keys: Vec<ShHeadKey> = entries.iter().map(|(k, _)| *k).collect();
    let mut assigned = h.assign_empty_slots_for(slots, &keys).unwrap();
    assigned.sort_unstable();
    assigned.dedup();
    // Each run of adjacent slots is one expected (offset, len) write.
    let mut runs: Vec<(u64, u64)> = Vec::new();
    for (i, slot) in assigned.iter().enumerate() {
        if i > 0 && assigned[i - 1] + 1 == *slot {
            runs.last_mut().unwrap().1 += SH_HEAD_SLOT_SIZE as u64;
        } else {
            runs.push((
                ScriptHashHead::slot_file_off(*slot),
                SH_HEAD_SLOT_SIZE as u64,
            ));
        }
    }
    assert!(
        runs.len() < assigned.len(),
        "the fixture has no adjacent slots"
    );
    arm_write_trace();
    h.bulk_fill_empty(&entries).unwrap();
    let mut slot_writes: Vec<(u64, u64)> = take_write_trace()
        .into_iter()
        .filter_map(|w| match w {
            TracedWrite::Write {
                path: p,
                offset,
                len,
            } if p == path && offset >= FILE_HEADER_LEN as u64 => Some((offset, len)),
            _ => None,
        })
        .collect();
    slot_writes.sort_unstable();
    assert_eq!(slot_writes, runs);
    for (i, (key, val)) in entries.iter().enumerate() {
        let mut full = [0u8; 32];
        full[..SH_HEAD_KEY_LEN].copy_from_slice(key);
        assert_eq!(h.get(&full).unwrap().as_ref(), Some(val), "key {i}");
    }
}

fn key_at_slot(h: &ScriptHashHead, want: u64, slots: u64, skip: &[[u8; 32]]) -> [u8; 32] {
    for i in 0u64.. {
        let mut key = [0u8; 32];
        key[0..8].copy_from_slice(&i.to_le_bytes());
        if skip.contains(&key) {
            continue;
        }
        if h.hash_slot_of(&ScriptHashHead::to_key(&key), slots) == want {
            return key;
        }
    }
    unreachable!("no key hashed to slot {want}")
}

/// Probe wrap from the last slot. A one-key insert never executes
/// `(slot + 1) & (slots - 1)`.
#[test]
fn value_word_offset_and_clear_wrap_from_last_slot() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("shhead-wrap").unwrap();
    let path = dir.path.join("head");
    let slots = 8u64;
    let h = ScriptHashHead::create_with_slots(&path, slots).unwrap();
    let last = slots - 1;
    let a = key_at_slot(&h, last, slots, &[]);
    let b = key_at_slot(&h, last, slots, &[a]);
    let va = ShHeadValue::inline_one(Fk(11));
    let vb = ShHeadValue::inline_one(Fk(22));
    h.insert(&a, &va).unwrap();
    h.insert(&b, &vb).unwrap();
    let off_a = h.value_word_offset(&a).unwrap().unwrap();
    let off_b = h.value_word_offset(&b).unwrap().unwrap();
    assert_ne!(
        off_a, off_b,
        "wrapped key must not share the home slot word"
    );
    assert_eq!(off_b, ScriptHashHead::slot_file_off(0) + 16);
    assert_eq!(h.get(&b).unwrap().unwrap(), vb);
    assert!(h.clear_key(&b).unwrap());
    assert!(h.get(&b).unwrap().is_none());
    assert_eq!(h.get(&a).unwrap().unwrap(), va);
}

#[test]
fn scan_occupied_walks_the_second_1024_slot_chunk() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("shhead-scan").unwrap();
    let path = dir.path.join("head");
    let slots = 2048u64;
    let h = ScriptHashHead::create_with_slots(&path, slots).unwrap();
    let mut keys = Vec::new();
    for chunk in [0u64, 8] {
        keys.push(key_in_chunk(&h, chunk, slots, &[]));
    }
    for (i, key) in keys.iter().enumerate() {
        h.insert(key, &ShHeadValue::inline_one(Fk(i as u64 + 1)))
            .unwrap();
    }
    assert_eq!(scan_occupied(&h.file, slots).unwrap(), 2);
    let mut seen = 0u64;
    h.for_each_occupied(|_, _| {
        seen += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(seen, 2);
}

/// One occupied key in the second 1024-slot read. Dividing that cursor by the
/// slot size rereads the first window and misses the key.
#[test]
fn for_each_occupied_sees_only_the_second_scan_window() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("shhead-each-second").unwrap();
    let path = dir.path.join("head");
    let slots = 2048u64;
    let h = ScriptHashHead::create_with_slots(&path, slots).unwrap();
    let key = key_in_chunk(&h, 8, slots, &[]);
    let val = ShHeadValue::inline_one(Fk(9));
    h.insert(&key, &val).unwrap();
    let mut seen = Vec::new();
    h.for_each_occupied(|full, got| {
        seen.push((full, got));
        Ok(())
    })
    .unwrap();
    assert_eq!(seen.len(), 1, "the second window holds one key");
    assert_eq!(&seen[0].0[..8], &key[..8]);
    assert_eq!(seen[0].1, val);
}

/// One slot past a 1024-slot scan chunk. Adding the cursor to the length
/// asks for another full chunk and reads past the logical end.
#[test]
fn scan_occupied_remainder_stops_at_the_last_slot() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("shhead-scan-tail").unwrap();
    let path = dir.path.join("head");
    let h = ScriptHashHead::create_with_slots(&path, 2048).unwrap();
    let key = key_in_chunk(&h, 0, 2048, &[]);
    h.insert(&key, &ShHeadValue::inline_one(Fk(1))).unwrap();
    let keep = FILE_HEADER_LEN as u64 + 1025 * SH_HEAD_SLOT_SIZE as u64;
    h.file.set_logical_len(keep).unwrap();
    assert_eq!(scan_occupied(&h.file, 1025).unwrap(), 1);
}

#[test]
fn from_file_zero_and_short_body_are_head_size() {
    assert_eq!(OCC_SCAN_BYTE_CAP, 16 * 1024 * 1024);
    let dir = rbitcoin_store::testutil::TempDir::labeled("shhead-size").unwrap();
    let path = dir.path.join("head");
    let h = ScriptHashHead::create_with_slots(&path, 8).unwrap();
    assert_eq!(h.room_before_seal(), 7);
    assert_eq!(h.load_ratio().unwrap(), 0.0);
    drop(h);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(FILE_HEADER_LEN as u64)
        .unwrap();
    match ScriptHashHead::open(&path) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("head size"), "{m}"),
        _ => panic!("body==0 must be head size"),
    }
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len((FILE_HEADER_LEN + 8) as u64)
        .unwrap();
    match ScriptHashHead::open(&path) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("head size"), "{m}"),
        _ => panic!("short body must be head size"),
    }
}

#[test]
fn keyed_slots_vary_across_heads_and_legacy_footerless_soft_opens() {
    use rbitcoin_primitives::TableKind;
    use rbitcoin_store::file::TableFile;
    use rbitcoin_store::open_address::primary_slot;
    use rbitcoin_store::scripthash_layout::{pack8_bytes, SH_HEAD_KEY_LEN};

    let dir = rbitcoin_store::testutil::TempDir::labeled("shhead-shmx").unwrap();
    let slots = 64u64;
    let h1 = ScriptHashHead::create_with_slots(dir.path.join("h1"), slots).unwrap();
    let h2 = ScriptHashHead::create_with_slots(dir.path.join("h2"), slots).unwrap();
    let differs = (0u64..64).any(|i| {
        let mut full = [0u8; 32];
        full[..8].copy_from_slice(&i.to_le_bytes());
        let k = ScriptHashHead::to_key(&full);
        h1.hash_slot_of(&k, slots) != h2.hash_slot_of(&k, slots)
    });
    assert!(
        differs,
        "two fresh heads must use distinct CSPRNG slot keys"
    );

    // Corrupt SHMX magic and version reject on open.
    let bad_path = dir.path.join("bad-magic");
    let hk = ScriptHashHead::create_with_slots(&bad_path, 8).unwrap();
    drop(hk);
    let mut raw = std::fs::read(&bad_path).unwrap();
    let footer_at = raw.len() - MIX_FOOTER_LEN;
    raw[footer_at] ^= 0xff;
    std::fs::write(&bad_path, &raw).unwrap();
    assert!(matches!(
        ScriptHashHead::open(&bad_path),
        Err(StoreError::Corrupt(m)) if m.contains("bad mix footer magic")
    ));
    raw[footer_at] ^= 0xff;
    raw[footer_at + 4] ^= 0x02;
    std::fs::write(&bad_path, &raw).unwrap();
    assert!(matches!(
        ScriptHashHead::open(&bad_path),
        Err(StoreError::Corrupt(m)) if m.contains("bad mix footer version")
    ));

    // Legacy footerless file soft-opens with FNV-1a slot math.
    let legacy_path = dir.path.join("legacy");
    let tf = TableFile::create(&legacy_path, TableKind::HashHead).unwrap();
    let need = FILE_HEADER_LEN as u64 + slots * SH_HEAD_SLOT_SIZE as u64;
    tf.ensure_capacity(need).unwrap();
    tf.set_logical_len(need).unwrap();
    let mut full = [0u8; 32];
    full[0] = 0x5a;
    full[1] = 0x33;
    let key = ScriptHashHead::to_key(&full);
    let val = ShHeadValue::inline_one(Fk(77));
    let mut rec = [0u8; SH_HEAD_SLOT_SIZE];
    rec[..SH_HEAD_KEY_LEN].copy_from_slice(&key);
    rec[SH_HEAD_KEY_LEN..].copy_from_slice(&pack8_bytes(&val).unwrap());
    let slot = primary_slot(&key, slots);
    tf.write_at(ScriptHashHead::slot_file_off(slot), &rec)
        .unwrap();
    tf.sync_data_only().unwrap();
    drop(tf);

    let legacy = ScriptHashHead::open(&legacy_path).unwrap().expect("legacy");
    assert_eq!(legacy.hash_slot_of(&key, slots), slot);
    assert_eq!(legacy.get(&full).unwrap(), Some(val));
    let updated = ShHeadValue::inline_one(Fk(88));
    legacy.insert(&full, &updated).unwrap();
    assert_eq!(legacy.get(&full).unwrap(), Some(updated));
    assert!(legacy.clear_key(&full).unwrap());
    assert!(legacy.get(&full).unwrap().is_none());
}

/// `create_with_slots` stages the head and SHMX footer in a temp file, syncs
/// the footer before publishing length, renames atomically onto `path`, syncs
/// the parent dir, and `open` reclaims any leftover temp file.
#[cfg(debug_assertions)]
#[test]
fn create_stages_and_renames_atomically_and_open_reclaims_tmp() {
    use rbitcoin_store::file::{
        arm_fsync_dir_trace, arm_sync_barrier_trace, arm_write_trace, take_fsynced_dirs,
        take_sync_barrier_trace, take_write_trace, tmp_sidecar_path, TracedWrite,
    };

    let dir = rbitcoin_store::testutil::TempDir::labeled("shhead-create-atomic").unwrap();
    let path = dir.path.join("head");
    let staging = tmp_sidecar_path(&path);
    let slots = 8u64;
    let full_len =
        FILE_HEADER_LEN as u64 + slots * SH_HEAD_SLOT_SIZE as u64 + MIX_FOOTER_LEN as u64;

    arm_write_trace();
    arm_sync_barrier_trace(std::slice::from_ref(&staging));
    arm_fsync_dir_trace();
    let h = ScriptHashHead::create_with_slots(&path, slots).unwrap();
    let writes = take_write_trace();
    let barriers = take_sync_barrier_trace();
    let synced_dirs = take_fsynced_dirs();
    assert!(
        !staging.exists(),
        "staging temp file must be renamed away on success"
    );
    assert!(
        writes.iter().any(|w| matches!(
            w,
            TracedWrite::Write { path: p, .. } if p == &staging
        )),
        "expected writes to hit staging temp file, got {writes:?}"
    );
    assert!(
        !writes.iter().any(|w| matches!(
            w,
            TracedWrite::Write { path: p, .. } if p == &path
        )),
        "create_with_slots must not write directly to the final path: {writes:?}"
    );
    let lens: Vec<u64> = barriers
        .iter()
        .filter_map(|b| {
            b.headers
                .iter()
                .find(|(p, _)| p == &staging)
                .map(|(_, len)| *len)
        })
        .collect();
    assert!(
        lens.len() >= 2 && lens[0] == FILE_HEADER_LEN as u64 && *lens.last().unwrap() == full_len,
        "expected staging footer sync before length publish sync, got {lens:?}"
    );
    assert!(
        synced_dirs.iter().any(|p| p == &dir.path),
        "expected parent dir fsync after rename, got {synced_dirs:?}"
    );
    drop(h);

    // A crash before rename leaves only the temp file; open returns None and cleans it up.
    let missing = dir.path.join("never-renamed");
    let leftover = tmp_sidecar_path(&missing);
    std::fs::write(&leftover, b"partial").unwrap();
    assert!(ScriptHashHead::open(&missing).unwrap().is_none());
    assert!(
        !leftover.exists(),
        "open must remove leftover create staging file"
    );
}
