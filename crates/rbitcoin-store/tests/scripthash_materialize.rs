use rbitcoin_primitives::Fk;
use rbitcoin_store::error::StoreError;
use rbitcoin_store::fuse8_filter::SealedFuse8;
use rbitcoin_store::scripthash_layout::{ShHeadKey, ShHeadValue};
use rbitcoin_store::scripthash_materialize::*;
use rbitcoin_store::scripthash_mphf::{mix_key16, MphfHead};
use rbitcoin_store::testutil::TempDir;
use std::fs;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{mpsc, Mutex};

fn prefix_key(b0: u8) -> ShHeadKey {
    let mut k = [0u8; KEY16_LEN];
    k[0] = b0;
    k
}

#[test]
fn key16_hasher_pack_map_fuse_and_constants() {
    // Two distinct keys that collide under legacy `lo ^ hi`.
    let mut k_a = [0u8; KEY16_LEN];
    k_a[0..8].copy_from_slice(&0x0102_0304_0506_0708u64.to_le_bytes());
    k_a[8..16].copy_from_slice(&0x1112_1314_1516_1718u64.to_le_bytes());
    let mut k_b = [0u8; KEY16_LEN];
    k_b[0..8].copy_from_slice(&0x1112_1314_1516_1718u64.to_le_bytes());
    k_b[8..16].copy_from_slice(&0x0102_0304_0506_0708u64.to_le_bytes());
    assert_eq!(mix_key16(&k_a), mix_key16(&k_b));

    let bh = Key16SipBuildHasher;
    let mut single = bh.build_hasher();
    single.write(&k_a);
    let mut chunked = bh.build_hasher();
    chunked.write(&k_a[..8]);
    chunked.write(&k_a[8..]);
    assert_eq!(chunked.finish(), single.finish());
    assert_ne!(bh.hash_one(k_a), bh.hash_one(k_b));
    assert_ne!(bh.hash_one(k_a), mix_key16(&k_a));

    let mut map = Key16PackMap::default();
    let k1 = prefix_key(1);
    insert_key_pack(&mut map, k1, Fk(10));
    assert_eq!(map.get(&k1).copied(), Some(10));
    insert_key_word(&mut map, k1, 10);
    assert_eq!(
        map.get(&k1).copied(),
        Some(10),
        "same-word repeat must keep the single"
    );
    insert_key_pack(&mut map, k1, Fk(11));
    assert!(is_multi_word(map.get(&k1).copied().unwrap()));
    assert_eq!(multi_word_count(map.get(&k1).copied().unwrap()), 2);
    insert_key_pack(&mut map, k1, Fk(12));
    assert!(is_multi_word(map.get(&k1).copied().unwrap()));
    assert_eq!(multi_word_count(map.get(&k1).copied().unwrap()), 3);

    let mixed = mix_key16(&prefix_key(9));
    let fuse = SealedFuse8::build(&[mixed]).unwrap();
    assert!(fuse.contains(mixed));

    assert_eq!(CLASS_A_CHUNK_FKS, 65536);
    assert_eq!(KEYS_SPILL_MAGIC, b"SHKSP02\0");
    assert_eq!(KEYS_COLLECT_BYTES_PER_KEY, 64);
    assert_eq!(SH_EXTRACT_WORKER_RAM_BYTES, 3 << 29);
    assert_eq!(KEYS_DONE_MAGIC, b"SHKEYS02");
    assert_eq!(POST_DONE_MAGIC, b"SHPOST02");
    assert_eq!(POSTS_SPILL_MAGIC, b"SHPST01\0");
    assert_eq!(SH_POST_BUF_BYTES, 1 << 30);
}

#[test]
fn multi_fuse_writes_v3_and_soft_opens_legacy_v2() {
    use rbitcoin_store::fuse8_filter::{MAGIC, VERSION_V3};
    use rbitcoin_store::scripthash_mphf::MixKey;

    let dir = TempDir::labeled("sh-multi-fuse-v3").unwrap();
    let dupes = [prefix_key(1), prefix_key(2), prefix_key(3)];
    assert_eq!(write_multi_fuse_keys(&dir.path, 0, &dupes).unwrap(), 3);
    let path = unsorted_multi_fuse_path(&dir.path, 0);
    let raw = fs::read(&path).unwrap();
    assert_eq!(&raw[0..4], MAGIC);
    assert_eq!(
        u32::from_le_bytes(raw[4..8].try_into().unwrap()),
        VERSION_V3
    );

    let opened = open_multi_fuses(&dir.path, 1).unwrap();
    let (fuse, mix) = opened[0].as_ref().unwrap();
    assert!(matches!(mix, MixKey::Keyed { .. }));
    for k in &dupes {
        assert!(fuse.contains(mix.mix(k)));
    }

    // Legacy v2 multi/NN.fuse8 soft-opens with MixKey::Legacy.
    let mut legacy: Vec<u64> = dupes.iter().map(mix_key16).collect();
    legacy.sort_unstable();
    legacy.dedup();
    SealedFuse8::build(&legacy)
        .unwrap()
        .write_to(&path)
        .unwrap();
    let opened = open_multi_fuses(&dir.path, 1).unwrap();
    let (fuse, mix) = opened[0].as_ref().unwrap();
    assert_eq!(*mix, MixKey::Legacy);
    for k in &dupes {
        assert!(fuse.contains(mix.mix(k)));
    }
}

#[test]
fn collect_tally_and_scanned_fks() {
    let (recs, hits) = (AtomicU64::new(0), AtomicU64::new(0));
    let per = [AtomicU64::new(0), AtomicU64::new(0)];
    let mut one = CollectTally::new(2);
    for _ in 0..3 {
        one.recs = one.recs.saturating_add(1);
        one.hits = one.hits.saturating_add(1);
        one.per[0] = one.per[0].saturating_add(1);
        flush_collect_tally(&mut one, &recs, Some(&hits), Some(&per));
    }
    let (batch_recs, batch_hits) = (AtomicU64::new(0), AtomicU64::new(0));
    let batch_per = [AtomicU64::new(0), AtomicU64::new(0)];
    let mut batch = CollectTally {
        recs: 3,
        hits: 3,
        per: vec![3, 0],
    };
    flush_collect_tally(&mut batch, &batch_recs, Some(&batch_hits), Some(&batch_per));
    assert_eq!(recs.load(Ordering::Relaxed), 3);
    assert_eq!(hits.load(Ordering::Relaxed), 3);
    assert_eq!(per[0].load(Ordering::Relaxed), 3);
    assert_eq!(per[1].load(Ordering::Relaxed), 0);
    assert_eq!(batch_recs.load(Ordering::Relaxed), 3);
    assert_eq!(batch_hits.load(Ordering::Relaxed), 3);
    assert_eq!(batch_per[0].load(Ordering::Relaxed), 3);
    let snap = (
        batch_recs.load(Ordering::Relaxed),
        batch_hits.load(Ordering::Relaxed),
        batch_per[0].load(Ordering::Relaxed),
    );
    flush_collect_tally(&mut batch, &batch_recs, Some(&batch_hits), Some(&batch_per));
    assert_eq!(
        snap,
        (
            batch_recs.load(Ordering::Relaxed),
            batch_hits.load(Ordering::Relaxed),
            batch_per[0].load(Ordering::Relaxed),
        )
    );

    let spans = worker_fk_spans(1, 100, 4);
    assert_eq!(spans[3], (76, 100));
    let scanned = AtomicU64::new(0);
    let first = note_scanned_fks(&scanned, spans[3].0, spans[3].0);
    assert_eq!(first, 1, "finishing one fk of the late span is not fk 76");
    note_scanned_fks(&scanned, spans[0].0, spans[0].1);
    assert_eq!(scanned.load(Ordering::Relaxed), 1 + 25);
}

#[test]
fn keys_spill_encode_fold_and_mphf_roundtrip() {
    let mut map = Key16PackMap::default();
    insert_key_pack(&mut map, prefix_key(3), Fk(100));
    insert_key_word(&mut map, prefix_key(1), 0);
    insert_key_pack(&mut map, prefix_key(2), Fk(20));
    let bytes = encode_keys_spill(&map);
    assert_eq!(&bytes[0..8], KEYS_SPILL_MAGIC);
    let mut got = Key16PackMap::default();
    fold_keys_spill_bytes(&mut got, &bytes).unwrap();
    assert!(is_multi_word(got.get(&prefix_key(1)).copied().unwrap()));
    assert_eq!(
        multi_word_count(got.get(&prefix_key(1)).copied().unwrap()),
        2
    );
    assert_eq!(got.get(&prefix_key(2)).copied(), Some(20));
    assert_eq!(got.get(&prefix_key(3)).copied(), Some(100));

    let mut reused = Key16PackMap::default();
    let k7 = prefix_key(7);
    insert_key_pack(&mut reused, k7, Fk(1));
    insert_key_pack(&mut reused, k7, Fk(65_536));
    assert_eq!(reused.len(), 1);
    assert!(is_multi_word(reused.get(&k7).copied().unwrap()));
    assert_eq!(multi_word_count(reused.get(&k7).copied().unwrap()), 2);
    let rbytes = encode_keys_spill(&reused);
    assert_eq!(u32::from_le_bytes(rbytes[8..12].try_into().unwrap()), 1);
    assert_eq!(u32::from_le_bytes(rbytes[12..16].try_into().unwrap()), 0);

    let mut hdr = vec![0u8; KEYS_SPILL_HDR];
    hdr[..8].copy_from_slice(KEYS_SPILL_MAGIC);
    hdr[8..12].copy_from_slice(&1u32.to_le_bytes());
    hdr[12..16].copy_from_slice(&0u32.to_le_bytes());
    let key = std::array::from_fn(|i| (i as u8).wrapping_add(1));
    hdr.extend_from_slice(&key);
    hdr.extend_from_slice(&5u16.to_le_bytes());
    let mut hmap = Key16PackMap::default();
    fold_keys_spill_bytes(&mut hmap, &hdr).unwrap();
    assert!(is_multi_word(hmap.get(&key).copied().unwrap()));
    assert_eq!(multi_word_count(hmap.get(&key).copied().unwrap()), 5);
    assert!(matches!(
        fold_keys_spill_bytes(&mut hmap, &hdr[..15]),
        Err(StoreError::Corrupt(_))
    ));

    let mut mphf_map = Key16PackMap::default();
    insert_key_pack(&mut mphf_map, prefix_key(1), Fk(10));
    insert_key_pack(&mut mphf_map, prefix_key(2), Fk(20));
    insert_key_word(&mut mphf_map, prefix_key(3), 0);
    let mut recs = Vec::with_capacity(mphf_map.len());
    for (k, w) in &mphf_map {
        recs.push((*k, if is_multi_word(*w) { 0 } else { *w }));
    }
    let dir = TempDir::labeled("sh-map-mphf").expect("temp");
    let base = dir.join("00");
    MphfHead::write_pack8(&base, &recs).unwrap();
    let h = MphfHead::open(&base).unwrap();
    assert_eq!(
        h.get(&prefix_key(1)).unwrap().unwrap(),
        ShHeadValue::inline_one(Fk(10))
    );
    assert_eq!(
        h.get(&prefix_key(2)).unwrap().unwrap(),
        ShHeadValue::inline_one(Fk(20))
    );
    assert_eq!(h.get(&prefix_key(3)).unwrap().unwrap(), ShHeadValue::Empty);
}

#[test]
fn keys_spill_channel_writer_two_spills_and_budget() {
    let (tx, rx) = keys_spill_channel();
    let mut first = Key16PackMap::default();
    insert_key_pack(&mut first, prefix_key(1), Fk(1));
    tx.send((0, first)).unwrap();
    let mut second = Key16PackMap::default();
    insert_key_pack(&mut second, prefix_key(2), Fk(2));
    assert!(matches!(
        tx.try_send((0, second)),
        Err(mpsc::TrySendError::Full(_))
    ));
    assert_eq!(rx.recv().unwrap().0, 0);

    let dir_w = TempDir::labeled("sh-spill-writer").expect("temp");
    let seqs = [AtomicU32::new(0)];
    let err = Mutex::new(None);
    let (tx, rx) = keys_spill_channel();
    std::thread::scope(|scope| {
        scope.spawn(|| keys_spill_writer(rx, dir_w.path(), &seqs, &err));
        let tx_b = tx.clone();
        scope.spawn(move || {
            let mut map = Key16PackMap::default();
            insert_key_pack(&mut map, prefix_key(1), Fk(1));
            send_keys_spill(&tx_b, 0, map).unwrap();
        });
        let mut map = Key16PackMap::default();
        insert_key_pack(&mut map, prefix_key(2), Fk(9));
        send_keys_spill(&tx, 0, map).unwrap();
        drop(tx);
    });
    assert!(err.lock().unwrap().is_none());
    let got_w = load_keys_shard_map(dir_w.path(), 0).unwrap();
    assert_eq!(got_w.get(&prefix_key(1)).copied(), Some(1));
    assert_eq!(got_w.get(&prefix_key(2)).copied(), Some(9));

    let dir_two = TempDir::labeled("sh-two-spill").expect("temp");
    let (a, b) = (prefix_key(1), prefix_key(2));
    write_keys_spill_entries(dir_two.path(), 0, 0, &[(b, Some(Fk(5))), (a, Some(Fk(1)))]).unwrap();
    write_keys_spill_entries(dir_two.path(), 0, 1, &[(a, Some(Fk(9)))]).unwrap();
    assert!(unsorted_keys_spill_path(dir_two.path(), 0, 0).is_file());
    assert!(unsorted_keys_spill_path(dir_two.path(), 0, 1).is_file());
    assert!(unsorted_keys_path(dir_two.path(), 0).is_dir());
    let folded = load_keys_shard_map(dir_two.path(), 0).unwrap();
    assert!(
        is_multi_word(folded.get(&a).copied().unwrap()),
        "cross-spill repeat is multi"
    );
    assert_eq!(multi_word_count(folded.get(&a).copied().unwrap()), 2);
    assert_eq!(folded.get(&b).copied(), Some(5));
    assert_eq!(folded.len(), 2);

    let dir_b = TempDir::labeled("sh-spill-largest").expect("temp");
    let mut maps: Vec<Key16PackMap> = (0..3).map(|_| Key16PackMap::default()).collect();
    insert_key_pack(&mut maps[0], prefix_key(1), Fk(1));
    insert_key_pack(&mut maps[0], prefix_key(2), Fk(2));
    insert_key_pack(&mut maps[0], prefix_key(3), Fk(3));
    insert_key_pack(&mut maps[1], prefix_key(4), Fk(4));
    insert_key_pack(&mut maps[2], prefix_key(5), Fk(5));
    let seqs3: Vec<AtomicU32> = (0..3).map(|_| AtomicU32::new(0)).collect();
    let budget = 2 * KEYS_COLLECT_BYTES_PER_KEY;
    spill_largest_keys_while_over(&mut maps, budget, |si, map| {
        spill_shard_map(dir_b.path(), si, &seqs3, map)
    })
    .unwrap();
    assert!(maps[0].is_empty(), "fattest shard spilled first");
    assert!(maps[1].is_empty() ^ maps[2].is_empty());
    let leftover = if maps[1].is_empty() { 2 } else { 1 };
    assert_eq!(maps[leftover].len(), 1, "one shard stays under budget");
    assert!(unsorted_keys_spill_path(dir_b.path(), 0, 0).is_file());
    let n_files = [0, 1, 2]
        .iter()
        .filter(|si| unsorted_keys_spill_path(dir_b.path(), **si, 0).is_file())
        .count();
    assert_eq!(n_files, 2);
    assert_eq!(load_keys_shard_map(dir_b.path(), 0).unwrap().len(), 3);
}

#[test]
fn keys_spill_corrupt_leftover_and_any_unsorted() {
    let dir_lo = TempDir::labeled("sh-leftover-file").expect("temp");
    fs::create_dir_all(dir_lo.join(KEYS_SUBDIR)).unwrap();
    let lo_path = unsorted_keys_path(dir_lo.path(), 0);
    rbitcoin_store::file::write_synced_tmp_rename(&lo_path, b"not-a-spill-dir").unwrap();
    match load_keys_shard_map(dir_lo.path(), 0) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("wipe store/scripthash.unsorted"), "{m}"),
        other => panic!("must refuse leftover keys file, got {other:?}"),
    }
    assert!(leftover_legacy_unsorted(dir_lo.path()));

    let dir_bad = TempDir::labeled("sh-bad-magic").expect("temp");
    fs::create_dir_all(unsorted_keys_path(dir_bad.path(), 0)).unwrap();
    let bad_path = unsorted_keys_spill_path(dir_bad.path(), 0, 0);
    rbitcoin_store::file::write_synced_tmp_rename(&bad_path, b"SHKEYS02........").unwrap();
    match load_keys_shard_map(dir_bad.path(), 0) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("wipe store/scripthash.unsorted"), "{m}"),
        other => panic!("wrong magic must refuse, got {other:?}"),
    }

    let dir_any = TempDir::labeled("sh-any-keys").expect("temp");
    assert!(!any_unsorted_keys(dir_any.path(), 1));
    let file = unsorted_keys_path(dir_any.path(), 0);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(&file, b"x").unwrap();
    assert!(any_unsorted_keys(dir_any.path(), 1));
    fs::remove_file(&file).unwrap();
    fs::create_dir(&file).unwrap();
    assert!(any_unsorted_keys(dir_any.path(), 1));
}

#[test]
fn posts_spill_encode_merge_and_budget() {
    let (k4, k7) = (prefix_key(4), prefix_key(7));
    let mut recs = vec![(k7, 11), (k4, 3), (k7, 2), (k4, 1), (k4, 3)];
    let bytes = encode_posts_spill(&mut recs);
    assert_eq!(&bytes[0..8], POSTS_SPILL_MAGIC);
    assert_eq!(u32::from_le_bytes(bytes[8..12].try_into().unwrap()), 2);
    let mut round = PostPackMap::default();
    fold_posts_spill_bytes(&mut round, &bytes).unwrap();
    assert_eq!(round.map[&k4], [1, 3]);
    assert_eq!(round.map[&k7], [2, 11]);
    assert_eq!(round.n_fks, 4);

    let dir_m = TempDir::labeled("sh-post-merge-order").expect("temp");
    let (k8, k9) = (prefix_key(8), prefix_key(9));
    write_post_spill_entries(
        dir_m.path(),
        0,
        0,
        &[(k8, &[1u64, 5][..]), (k9, &[1, 3][..])],
    )
    .unwrap();
    write_post_spill_entries(
        dir_m.path(),
        0,
        1,
        &[(k8, &[3u64, 5, 9][..]), (k9, &[3, 5][..])],
    )
    .unwrap();
    let merged = load_post_shard_map(dir_m.path(), 0).unwrap();
    assert_eq!(
        merged.map.get(&k8).map(|v| v.as_slice()),
        Some(&[1u64, 3, 5, 9][..])
    );
    assert_eq!(
        merged.map.get(&k9).map(|v| v.as_slice()),
        Some(&[1u64, 3, 5][..])
    );
    assert_eq!(merged.n_fks, 7);

    // Three shards and one spill share the RAM, four records each. A buffer
    // spills as it fills, keeps its allocation, and never grows.
    let rec = std::mem::size_of::<PostRec>();
    let ram = 4 * 4 * rec;
    let mut bufs = PostBufs::new(3, ram as u64);
    let held = |bufs: &PostBufs| -> usize { bufs.shards.iter().map(|b| b.capacity() * rec).sum() };
    // Few shards do not make big buffers: the writer holds two more spills.
    assert!(held(&PostBufs::new(1, SH_POST_BUF_BYTES)) <= 16 << 20);
    let mainnet = held(&PostBufs::new(64, SH_POST_BUF_BYTES)) as u64;
    assert!(mainnet > SH_POST_BUF_BYTES / 10 * 9 && mainnet < SH_POST_BUF_BYTES);
    let at_start = held(&bufs);
    let mut folded: Vec<PostPackMap> = (0..3).map(|_| PostPackMap::default()).collect();
    let mut spills = [0usize; 3];
    let mut take = |si: usize, bytes: Vec<u8>| {
        assert!(at_start + bytes.len() - POSTS_SPILL_HDR <= ram);
        spills[si] += 1;
        fold_posts_spill_bytes(&mut folded[si], &bytes)
    };
    let fks: Vec<u64> = (1..=10).collect();
    for &fk in &fks {
        bufs.push(0, (k4, fk), |bytes| take(0, bytes)).unwrap();
        let single = prefix_key(100 + fk as u8);
        bufs.push(1, (single, fk), |bytes| take(1, bytes)).unwrap();
        assert_eq!(held(&bufs), at_start);
    }
    bufs.finish(&mut take).unwrap();
    assert_eq!(spills, [3, 3, 0]);
    assert_eq!(folded[0].map[&k4], fks);
    for &fk in &fks {
        assert_eq!(folded[1].map[&prefix_key(100 + fk as u8)], [fk]);
    }
}

#[test]
fn posts_spill_corrupt_padding_and_leftover_refuse() {
    let dir_lo = TempDir::labeled("sh-leftover-post").expect("temp");
    fs::create_dir_all(dir_lo.join(POST_SUBDIR)).unwrap();
    let lo_path = unsorted_post_path(dir_lo.path(), 0);
    rbitcoin_store::file::write_synced_tmp_rename(&lo_path, b"not-a-spill-dir").unwrap();
    match load_post_shard_map(dir_lo.path(), 0) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("wipe store/scripthash.unsorted"), "{m}"),
        other => panic!("must refuse leftover post file, got {other:?}"),
    }
    assert!(leftover_legacy_unsorted(dir_lo.path()));
    assert!(leftover_post_file(dir_lo.path()));

    let dir_bad = TempDir::labeled("sh-post-bad-magic").expect("temp");
    fs::create_dir_all(unsorted_post_path(dir_bad.path(), 0)).unwrap();
    let bad_path = unsorted_post_spill_path(dir_bad.path(), 0, 0);
    rbitcoin_store::file::write_synced_tmp_rename(&bad_path, b"SHPOST02........").unwrap();
    match load_post_shard_map(dir_bad.path(), 0) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("wipe store/scripthash.unsorted"), "{m}"),
        other => panic!("wrong magic must refuse, got {other:?}"),
    }

    let mut padded = encode_posts_spill(&mut vec![(prefix_key(1), 7)]);
    padded.extend_from_slice(&[0u8; 64]);
    match fold_posts_spill_bytes(&mut PostPackMap::default(), &padded) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("trailing bytes"), "{m}"),
        other => panic!("fallocate padding must refuse, got {other:?}"),
    }

    let k = prefix_key(12);
    let bytes = encode_posts_spill(&mut vec![(k, 4), (k, 9)]);
    let mut round = PostPackMap::default();
    fold_posts_spill_bytes(&mut round, &bytes).unwrap();
    assert_eq!(
        round.map.get(&k).map(|v| v.as_slice()),
        Some(&[4u64, 9][..])
    );
    match fold_posts_spill_bytes(&mut PostPackMap::default(), &bytes[..POSTS_SPILL_HDR]) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("posts spill truncated"), "{m}"),
        other => panic!("header without keys must truncate, got {other:?}"),
    }
    let mut key_only = bytes[..POSTS_SPILL_HDR].to_vec();
    key_only.extend_from_slice(&[0u8; KEY16_LEN]);
    match fold_posts_spill_bytes(&mut PostPackMap::default(), &key_only) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("uleb"), "{m}"),
        other => panic!("key16 without uleb must fail uleb, got {other:?}"),
    }
    // Neither a count past the end of the file nor an fk repeated by a zero
    // delta is a post list.
    let list = |count: &[u8], deltas: &[u8]| {
        let mut spill = bytes[..POSTS_SPILL_HDR + KEY16_LEN].to_vec();
        spill.extend_from_slice(count);
        spill.extend_from_slice(deltas);
        fold_posts_spill_bytes(&mut PostPackMap::default(), &spill)
    };
    list(&[2], &[4, 5]).unwrap();
    let huge = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f];
    for (count, deltas) in [(&huge[..], &[4u8, 5][..]), (&[2], &[4, 0]), (&[2], &[0, 4])] {
        match list(count, deltas) {
            Err(StoreError::Corrupt(m)) => assert!(m.contains("posts spill"), "{m}"),
            other => panic!("{count:?} {deltas:?}: {other:?}"),
        }
    }
    match fold_posts_spill_bytes(&mut PostPackMap::default(), &bytes[..POSTS_SPILL_HDR - 1]) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("wipe store/scripthash.unsorted"), "{m}"),
        other => panic!("short spill must refuse, got {other:?}"),
    }
    let mut bad = bytes;
    bad[0] = b'X';
    match fold_posts_spill_bytes(&mut PostPackMap::default(), &bad) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("wipe store/scripthash.unsorted"), "{m}"),
        other => panic!("bad magic must refuse, got {other:?}"),
    }
}

#[test]
fn phase_done_legacy_markers_and_collect_plan() {
    let dir_v3 = TempDir::labeled("sh-done-v3").expect("temp");
    let mut v3 = Vec::new();
    v3.extend_from_slice(b"SHUNSRT3");
    v3.extend_from_slice(&2u32.to_le_bytes());
    v3.extend_from_slice(&1u64.to_le_bytes());
    v3.extend_from_slice(&0u64.to_le_bytes());
    v3.extend_from_slice(&0u64.to_le_bytes());
    fs::write(dir_v3.join("DONE"), &v3).unwrap();
    fs::write(unsorted_shard_path(dir_v3.path(), 0), [0u8; 24]).unwrap();
    fs::write(unsorted_shard_path(dir_v3.path(), 1), []).unwrap();
    assert!(unsorted_done_last_fk(dir_v3.path(), 2).is_none());
    assert!(leftover_legacy_unsorted(dir_v3.path()));

    let dir_v2 = TempDir::labeled("sh-done-v2").expect("temp");
    let mut v2 = Vec::new();
    v2.extend_from_slice(b"SHUNSRT2");
    v2.extend_from_slice(&2u32.to_le_bytes());
    v2.extend_from_slice(&0u64.to_le_bytes());
    v2.extend_from_slice(&0u64.to_le_bytes());
    fs::write(dir_v2.join("DONE"), &v2).unwrap();
    fs::write(unsorted_shard_path(dir_v2.path(), 0), []).unwrap();
    fs::write(unsorted_shard_path(dir_v2.path(), 1), []).unwrap();
    assert!(unsorted_done_last_fk(dir_v2.path(), 2).is_none());

    let dir_p = TempDir::labeled("sh-phase-done").expect("temp");
    write_phase_done(dir_p.path(), KEYS_DONE_NAME, KEYS_DONE_MAGIC, 42, &[3, 4]).unwrap();
    assert_eq!(
        read_phase_done(dir_p.path(), KEYS_DONE_NAME, KEYS_DONE_MAGIC, 2).map(|d| d.counts),
        Some(vec![3, 4])
    );
    assert_eq!(unsorted_done_last_fk(dir_p.path(), 2), Some(42));
    let path = dir_p.join(KEYS_DONE_NAME);
    let mut bytes = fs::read(&path).unwrap();
    bytes.truncate(20);
    fs::write(&path, &bytes).unwrap();
    assert_eq!(unsorted_done_last_fk(dir_p.path(), 2), None);
    fs::write(&path, b"SHKEYS02").unwrap();
    assert_eq!(unsorted_done_last_fk(dir_p.path(), 2), None);
    write_phase_done(dir_p.path(), POST_DONE_NAME, POST_DONE_MAGIC, 7, &[]).unwrap();
    let empty = read_phase_done(dir_p.path(), POST_DONE_NAME, POST_DONE_MAGIC, 0).unwrap();
    assert_eq!(empty.last_fk, 7);
    assert!(empty.counts.is_empty());

    assert!(matches!(
        plan_unsorted_collect(None, 10, false, true),
        UnsortedCollectAction::Full
    ));
    assert!(matches!(
        plan_unsorted_collect(Some(10), 10, false, true),
        UnsortedCollectAction::Skip
    ));
    assert!(matches!(
        plan_unsorted_collect(Some(4), 10, false, true),
        UnsortedCollectAction::Append { first: 5, last: 10 }
    ));
    assert!(matches!(
        plan_unsorted_collect(Some(4), 10, true, true),
        UnsortedCollectAction::Skip
    ));
    assert!(matches!(
        plan_unsorted_collect(Some(4), 10, false, false),
        UnsortedCollectAction::Full
    ));
}

#[test]
fn spill_seq_fk_merge_and_chunk_ranges() {
    assert_eq!(parse_spill_seq("000000"), Some(0));
    assert_eq!(parse_spill_seq("000042"), Some(42));
    assert_eq!(parse_spill_seq("12345"), None);
    assert_eq!(parse_spill_seq("1234567"), None);
    assert_eq!(parse_spill_seq("00000a"), None);

    assert!(fks_strictly_increasing(&[1, 2, 9]));
    assert!(!fks_strictly_increasing(&[1, 1]));
    assert!(!fks_strictly_increasing(&[4, 3]));
    assert!(fks_strictly_increasing(&[7]));

    let mut dst = vec![1u64, 3, 8];
    merge_sorted_unique_fks(&mut dst, vec![2, 3, 9]);
    assert_eq!(dst, vec![1, 2, 3, 8, 9]);
    let mut only_dst = vec![4u64, 5];
    merge_sorted_unique_fks(&mut only_dst, vec![]);
    assert_eq!(only_dst, vec![4, 5]);
    let mut only_src = vec![];
    merge_sorted_unique_fks(&mut only_src, vec![1, 1, 2]);
    assert_eq!(only_src, vec![1, 2]);

    let chunk_ranges =
        |lo, hi, n| rbitcoin_store::txid_body::chunk_ranges(lo, hi, n).collect::<Vec<_>>();
    assert!(chunk_ranges(5, 4, 10).is_empty());
    assert_eq!(chunk_ranges(5, 5, 10), vec![(5, 5)]);
    assert_eq!(chunk_ranges(1, 10, CLASS_A_CHUNK_FKS), vec![(1, 10)]);
    assert_eq!(chunk_ranges(1, 10, 5), vec![(1, 5), (6, 10)]);
    assert_eq!(chunk_ranges(1, 11, 5), vec![(1, 5), (6, 10), (11, 11)]);
}

#[test]
fn sh_extract_worker_count_cap_and_env() {
    assert_eq!(
        rbitcoin_store::sorted_run::workers_for_free_ram(8, 3 << 30, SH_EXTRACT_WORKER_RAM_BYTES),
        2
    );
    assert_eq!(
        rbitcoin_store::sorted_run::workers_for_free_ram(16, 24 << 30, SH_EXTRACT_WORKER_RAM_BYTES),
        16
    );
    // A 16 GiB host with 10.5 GiB free: the postings buffers of every worker
    // leave 3 GiB for reads, the writer and the node.
    let free = 21 << 29;
    let workers = sh_extract_worker_count(None, 8, free) as u64;
    assert_eq!(workers, 7);
    assert!(workers * SH_POST_BUF_BYTES + (3 << 30) <= free);
    assert_eq!(sh_extract_worker_count(Some("4"), 8, 0), 4);
    assert_eq!(sh_extract_worker_count(Some("0"), 8, 0), 1);
    assert_eq!(sh_extract_worker_count(Some("9999"), 8, 0), 256);
    let free = 3 * SH_EXTRACT_WORKER_RAM_BYTES;
    let want =
        rbitcoin_store::sorted_run::workers_for_free_ram(4, free, SH_EXTRACT_WORKER_RAM_BYTES);
    assert_eq!(sh_extract_worker_count(Some("nope"), 4, free), want);
    assert_eq!(sh_extract_worker_count(None, 4, free), want);
    let raw = std::env::var("RBITCOIN_SH_MERGE_WORKERS").ok();
    let live = sh_extract_worker_count(
        raw.as_deref(),
        rbitcoin_store::sorted_run::logical_cpus(),
        rbitcoin_store::sorted_run::mem_available_bytes().unwrap_or(0),
    );
    assert_eq!(sh_extract_workers(), live);
    assert_eq!(unsorted_collect_workers(), live);
    assert_eq!(unsorted_pack_workers(), live);
}
