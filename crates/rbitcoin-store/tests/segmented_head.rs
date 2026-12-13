use crate::testutil::tmp;
use rbitcoin_primitives::Fk;
use rbitcoin_store::address_head::HeadLayout;
use rbitcoin_store::error::StoreError;
use rbitcoin_store::fuse8_filter::fuse_key_from_mixed;
use rbitcoin_store::segmented_head::*;
use std::sync::Arc;

fn mixed(i: u64) -> [u8; 32] {
    let mut m = [0u8; 32];
    m[0..8].copy_from_slice(&i.to_le_bytes());
    m[8] = 0xA5;
    m
}

#[test]
fn ensure_open_reuses_unsealed_tail_and_meta_decodes() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(10).unwrap();
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    let (bits, descs) = read_meta(&dir).unwrap();
    assert_eq!(bits, 10);
    assert!(descs.is_empty());
    let raw = std::fs::read(meta_path(&dir)).unwrap();
    assert!(matches!(
        read_meta_buf(&raw[..8]),
        Err(StoreError::Corrupt("tx.head.meta short"))
    ));
    h.ensure_open_for(1).unwrap();
    assert_eq!(h.segment_count(), 1);
    h.ensure_open_for(1).unwrap();
    assert_eq!(h.segment_count(), 1, "unsealed tail stays the open segment");
    let (bits, descs) = read_meta(&dir).unwrap();
    assert_eq!(bits, 10);
    assert_eq!(descs.len(), 1);
    assert_eq!(descs[0].first_fk, 1);
    assert_eq!(descs[0].count, 0);
    assert_eq!(descs[0].file_id, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn old_segment_without_the_mlt_bit_loads_an_empty_map() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(8).unwrap();
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    let pairs = vec![(fuse_key_from_mixed(&mixed(1)), 1u32)];
    let published = h.write_sealed_pairs(0, 1, 1, pairs).unwrap();
    let base = segment_head_path(&dir, 0);
    assert_eq!(
        std::fs::read(rbitcoin_store::tx_head_mphf::mlt_path(&base)).unwrap(),
        0u32.to_le_bytes(),
        "an empty multi-list is a renamed file"
    );
    h.install_rebuild_sealed(vec![(1, 1, published)], 2)
        .unwrap();
    let (bits, descs) = read_meta(&dir).unwrap();
    let sealed = descs.iter().find(|d| d.count == 1).unwrap();
    assert_eq!(sealed.flags & 4, 4, "seal sets the mlt flag");
    let cleared: Vec<(u64, u64, u32, u32)> = descs
        .iter()
        .map(|d| (d.first_fk, d.count, d.file_id, d.flags & !4))
        .collect();
    write_meta(&dir, bits, &cleared).unwrap();
    std::fs::remove_file(rbitcoin_store::tx_head_mphf::mlt_path(&base)).unwrap();
    drop(h);
    let h = SegmentedTxHead::open(&dir).unwrap();
    let pack = h
        .segments_snapshot()
        .iter()
        .find(|s| s.sealed)
        .unwrap()
        .pack
        .as_ref()
        .unwrap()
        .clone();
    assert!(
        pack.mlt.is_empty(),
        "a missing file without the bit is empty"
    );
    assert_eq!(h.probe_candidates(&mixed(1)).unwrap(), vec![Fk(1)]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sealed_segment_missing_mlt_is_corrupt_not_a_refuse() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(8).unwrap();
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    let pairs = vec![(fuse_key_from_mixed(&mixed(1)), 1u32)];
    let published = h.write_sealed_pairs(0, 1, 1, pairs).unwrap();
    h.install_rebuild_sealed(vec![(1, 1, published)], 2)
        .unwrap();
    let base = segment_head_path(&dir, 0);
    std::fs::remove_file(rbitcoin_store::tx_head_mphf::mlt_path(&base)).unwrap();
    drop(h);
    match SegmentedTxHead::open(&dir) {
        Err(e) => {
            assert!(!is_index_open_refuse(&e), "{e}");
            match e {
                StoreError::Corrupt(m) => assert!(m.contains("mlt"), "{m}"),
                other => panic!("{other}"),
            }
        }
        Ok(_) => panic!("a sealed segment with the bit and no .mlt opened"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn probe_candidates_batch_empty_is_empty() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(10).unwrap();
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    assert!(h.probe_candidates_batch(&[]).unwrap().is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn refuses_flat_head_layout_on_open() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(10).unwrap();
    {
        let h = SegmentedTxHead::create(&dir, layout).unwrap();
        let mut entries = Vec::new();
        for i in 0..50u64 {
            entries.push((mixed(i + 1), Fk(i + 1)));
        }
        h.insert_many(&mut entries).unwrap();
        h.flush().unwrap();
    }
    assert!(dir.join("tx.head").join("meta").is_file());
    // Flatten to legacy flat paths.
    let root = dir.join("tx.head");
    std::fs::rename(root.join("meta"), dir.join("tx.head.meta")).unwrap();
    for ent in std::fs::read_dir(&root).unwrap().flatten() {
        let name = ent.file_name();
        let s = name.to_string_lossy();
        if s == "meta" || s == "meta.tmp" {
            continue;
        }
        let dst = dir.join(format!("tx.head.{s}"));
        std::fs::rename(ent.path(), &dst).unwrap();
    }
    let _ = std::fs::remove_dir_all(&root);
    assert!(dir.join("tx.head.meta").is_file());
    assert!(!dir.join("tx.head").join("meta").exists());

    match SegmentedTxHead::open(&dir) {
        Err(StoreError::Corrupt(m)) => {
            assert_eq!(m, INDEX_REFUSE_FLAT_HEAD);
            assert!(m.contains("Class A kept"), "{m}");
        }
        Ok(_) => panic!("flat tx.head.meta must refuse open"),
        Err(other) => panic!("expected INDEX_REFUSE_FLAT_HEAD, got {other}"),
    }
    assert!(dir.join("tx.head.meta").is_file());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Class A can hold bodies the head never gets (a write that appends and
/// then rejects on the planned-fk check). The inserted fk stream then has
/// a gap. A segment must still seal exactly the fks it holds: the last
/// entries before the roll must stay findable after the seal publishes.
#[test]
fn fk_gap_before_roll_keeps_entries_findable_after_seal() {
    let dir = tmp("seghead");
    // 8-bit head: 256 slots, max_keys = floor(0.8*256) = 204.
    let layout = HeadLayout::new(8).unwrap();
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    // Production collect reads txids for the fk range from txid.body,
    // which also holds the orphan bodies the head never saw.
    let collect: SealCollect = std::sync::Arc::new(|first_fk, count| {
        Ok((0..count)
            .map(|i| (fuse_key_from_mixed(&mixed(first_fk + i)), (i as u32) + 1))
            .collect())
    });
    let orphans = 51..=60u64;
    let mut entries: Vec<_> = (1..=300u64)
        .filter(|fk| !orphans.contains(fk))
        .map(|fk| (mixed(fk), Fk(fk)))
        .collect();
    h.insert_many_with(&mut entries, collect.clone()).unwrap();
    h.flush().unwrap();
    // The next insert publishes the finished seal (OA unlinked).
    h.insert_many_with(&mut [(mixed(301), Fk(301))], collect)
        .unwrap();
    assert!(h.sealed_segment_count() >= 1, "segment 0 must have sealed");

    let mut lost = Vec::new();
    for fk in (1..=301u64).filter(|fk| !orphans.contains(fk)) {
        let cands = h.probe_candidates(&mixed(fk)).unwrap();
        if !cands.contains(&Fk(fk)) {
            lost.push(fk);
        }
    }
    assert!(
        lost.is_empty(),
        "head lost {} entries: {lost:?}",
        lost.len()
    );
    assert_eq!(h.last_inserted_fk(), 301, "coverage must reach the last fk");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A gap at the very end of a segment's span rolls on the next fk (the
/// `take == 0` path), and the result still reopens: `open` requires
/// `first_fk + count` of one segment to equal the next segment's first_fk.
#[test]
fn fk_gap_at_segment_end_rolls_and_reopens() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(8).unwrap();
    let collect: SealCollect = std::sync::Arc::new(|first_fk, count| {
        Ok((0..count)
            .map(|i| (fuse_key_from_mixed(&mixed(first_fk + i)), (i as u32) + 1))
            .collect())
    });
    // fks 195..=210 are orphans: the span of segment 0 (1..=204) ends
    // inside the gap, and 211 is the first fk past it.
    let orphan = |fk: u64| (195..=210).contains(&fk);
    {
        let h = SegmentedTxHead::create(&dir, layout).unwrap();
        let mut entries: Vec<_> = (1..=260u64)
            .filter(|fk| !orphan(*fk))
            .map(|fk| (mixed(fk), Fk(fk)))
            .collect();
        h.insert_many_with(&mut entries, collect.clone()).unwrap();
        h.flush().unwrap();
        h.insert_many_with(&mut [(mixed(261), Fk(261))], collect)
            .unwrap();
        h.flush().unwrap();
        assert_eq!(h.first_fks_snapshot(), vec![1, 195]);
        assert_eq!(h.last_inserted_fk(), 261);
    }
    let h = SegmentedTxHead::open(&dir).unwrap();
    for fk in (1..=261u64).filter(|fk| !orphan(*fk)) {
        assert!(
            h.probe_candidates(&mixed(fk)).unwrap().contains(&Fk(fk)),
            "fk={fk} lost after reopen"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A gap longer than a whole segment: the empty segments inside it must
/// roll (not spin), and entries on both sides stay findable after reopen.
#[test]
fn fk_gap_longer_than_a_segment_rolls_empty_spans() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(8).unwrap();
    let collect: SealCollect = std::sync::Arc::new(|first_fk, count| {
        Ok((0..count)
            .map(|i| (fuse_key_from_mixed(&mixed(first_fk + i)), (i as u32) + 1))
            .collect())
    });
    // max_keys = 204; orphans 150..=700 cover more than two full spans.
    let orphan = |fk: u64| (150..=700).contains(&fk);
    let live: Vec<u64> = (1..=760u64).filter(|fk| !orphan(*fk)).collect();
    {
        let h = SegmentedTxHead::create(&dir, layout).unwrap();
        let mut entries: Vec<_> = live.iter().map(|&fk| (mixed(fk), Fk(fk))).collect();
        h.insert_many_with(&mut entries, collect.clone()).unwrap();
        h.flush().unwrap();
        h.insert_many_with(&mut [(mixed(761), Fk(761))], collect)
            .unwrap();
        h.flush().unwrap();
        assert_eq!(h.last_inserted_fk(), 761);
    }
    let h = SegmentedTxHead::open(&dir).unwrap();
    for fk in live.iter().copied().chain([761]) {
        assert!(
            h.probe_candidates(&mixed(fk)).unwrap().contains(&Fk(fk)),
            "fk={fk} lost"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A later fk behind the open segment's `first_fk` is refused. Callers
/// pass non-decreasing absolute fks; this path does not reorder them.
#[test]
fn fk_behind_open_segment_is_corrupt() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(8).unwrap();
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    let collect: SealCollect = std::sync::Arc::new(|first_fk, count| {
        Ok((0..count)
            .map(|i| (fuse_key_from_mixed(&mixed(first_fk + i)), (i as u32) + 1))
            .collect())
    });
    // 300 opens the segment; 5 is behind that first_fk. max_keys = 204.
    let mut entries = [(mixed(300), Fk(300)), (mixed(5), Fk(5))];
    let err = h.insert_many_with(&mut entries, collect).unwrap_err();
    assert!(
        matches!(err, StoreError::Corrupt(m) if m == "tx.head insert fk before segment"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn seal_collect_runs_on_sidecar_not_insert_thread() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(8).unwrap();
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    let caller = std::thread::current().id();
    let collect_tid = std::sync::Arc::new(std::sync::Mutex::new(None));
    let tid = collect_tid.clone();
    let collect: SealCollect = std::sync::Arc::new(move |first_fk, count| {
        *tid.lock().unwrap_or_else(|e| e.into_inner()) = Some(std::thread::current().id());
        Ok((0..count)
            .map(|i| {
                let fk = first_fk + i;
                (fuse_key_from_mixed(&mixed(fk)), (i as u32) + 1)
            })
            .collect())
    });
    let mut entries: Vec<_> = (0..205u64).map(|i| (mixed(i + 1), Fk(i + 1))).collect();
    h.insert_many_with(&mut entries, collect).unwrap();
    h.flush().unwrap();
    let got = collect_tid
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .expect("collect ran on sidecar");
    assert_ne!(got, caller, "collect must run on the seal sidecar");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn insert_roll_seal_lookup_roundtrip() {
    let dir = tmp("seghead");
    // 10-bit head: 1024 slots, max_keys = floor(0.8*1024)=819
    let layout = HeadLayout::new(10).unwrap();
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    assert_eq!(h.max_keys, 819);

    let n = 820u64; // forces a roll (max_keys=819)
    let mut entries = Vec::with_capacity(n as usize);
    for i in 0..n {
        entries.push((mixed(i + 1), Fk(i + 1)));
    }
    h.insert_many(&mut entries).unwrap();
    assert!(h.segment_count() >= 2, "segs={}", h.segment_count());
    h.flush().unwrap();
    assert!(h.sealed_segment_count() >= 1);
    assert_eq!(
        h.sealed_fuse_resident_bytes(),
        0,
        "seal publish must map fuse, not keep the build Box"
    );

    for i in [1u64, 400, 819, 820] {
        let cands = h.probe_candidates(&mixed(i)).unwrap();
        assert!(
            cands.iter().any(|f| f.0 == i),
            "missing fk={i} cands={cands:?}"
        );
    }
    let miss = h.probe_candidates(&mixed(0xDEAD_BEEF)).unwrap();
    assert!(miss.is_empty() || !miss.iter().any(|f| f.0 == 0xDEAD_BEEF));

    h.flush().unwrap();
    drop(h);
    let h2 = SegmentedTxHead::open(&dir).unwrap();
    for i in [1u64, 500, 820] {
        let cands = h2.probe_candidates(&mixed(i)).unwrap();
        assert!(cands.iter().any(|f| f.0 == i), "reopen missing {i}");
    }
    // Sealed fuse never FN on members of first segment.
    let cands = h2.probe_candidates(&mixed(1)).unwrap();
    assert!(cands.iter().any(|f| f.0 == 1));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn seal_mphf_one_candidate_bip30_unlinks_oa() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(10).unwrap();
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    let n = 820u64;
    let mut entries: Vec<_> = (0..n).map(|i| (mixed(i + 1), Fk(i + 1))).collect();
    h.insert_many(&mut entries).unwrap();
    h.flush().unwrap();
    assert!(h.sealed_segment_count() >= 1);
    let sealed = dir.join("tx.head").join("000000");
    assert!(!sealed.is_file(), "sealed OA file must be unlinked");
    assert!(rbitcoin_store::tx_head_mphf::TxHeadMphf::exists(&sealed));
    assert!(!rbitcoin_store::tx_head_mphf::rel_path(&sealed).is_file());
    assert_eq!(
        &std::fs::read(rbitcoin_store::tx_head_mphf::mphf_path(&sealed)).unwrap()[0..4],
        b"BDZ2"
    );
    assert!(dir.join("tx.head").join("000000.fuse8").is_file());
    let cands = h.probe_candidates(&mixed(1)).unwrap();
    assert_eq!(cands.len(), 1, "cands={cands:?}");
    assert_eq!(cands[0], Fk(1));
    let mut saw_miss = false;
    for i in 0..32u64 {
        let miss = h.probe_candidates(&mixed(0xDEAD_BEEF + i)).unwrap();
        if miss.is_empty() {
            saw_miss = true;
            break;
        }
    }
    assert!(saw_miss, "a sealed unknown key is not a member");

    let k = mixed(0xB1B0);
    let collect: SealCollect = Arc::new(move |first_fk, count| {
        Ok((0..count)
            .map(|i| {
                let fk = first_fk + i;
                let m = if fk == 821 { k } else { mixed(fk) };
                (fuse_key_from_mixed(&m), (i as u32) + 1)
            })
            .collect())
    });
    h.insert_many_with(&mut [(k, Fk(821))], collect.clone())
        .unwrap();
    let mut fill: Vec<_> = (822..1639).map(|i| (mixed(i), Fk(i))).collect();
    h.insert_many_with(&mut fill, collect.clone()).unwrap();
    h.insert_many_with(&mut [(k, Fk(1639))], collect).unwrap();
    let cands = h.probe_candidates(&k).unwrap();
    assert_eq!(
        cands.first().copied(),
        Some(Fk(1639)),
        "newest first {cands:?}"
    );
    assert!(cands.iter().any(|f| f.0 == 821), "cands={cands:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Seal publish must persist sealed meta before dropping the private table.
/// A meta-persist failure mid-publish leaves that table's snapshot on disk
/// so reopen serves the segment unsealed.
#[test]
fn seal_publish_keeps_oa_when_meta_persist_fails() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(10).unwrap();
    {
        let h = SegmentedTxHead::create(&dir, layout).unwrap();
        let n = 820u64; // max_keys=819 → roll + background seal of file 000000
        let mut entries: Vec<_> = (0..n).map(|i| (mixed(i + 1), Fk(i + 1))).collect();
        h.insert_many(&mut entries).unwrap();
        // Block `meta.tmp` so persist_meta fails inside the publish.
        let block = dir.join("tx.head").join("meta.tmp");
        std::fs::create_dir(&block).unwrap();
        let err = h
            .flush()
            .expect_err("meta persist must fail during publish");
        let _ = err;
    }
    // Unblocked only after drop, so drop cannot write the `meta` the publish could not.
    std::fs::remove_dir(dir.join("tx.head").join("meta.tmp")).unwrap();
    let oa = dir.join("tx.head").join("000000");
    assert!(
        oa.is_file(),
        "OA must not be unlinked before sealed meta is durable"
    );
    let h2 = SegmentedTxHead::open(&dir).expect("reopen without rebuild");
    assert_eq!(h2.sealed_segment_count(), 0, "meta never named the seal");
    let cands = h2.probe_candidates(&mixed(1)).unwrap();
    assert!(cands.iter().any(|f| f.0 == 1), "cands={cands:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Sealed meta is renamed after the seal returns. The last directory sync
/// inside the seal must already see `.fuse8`, or a crash can keep the meta
/// and lose the filter name.
#[cfg(debug_assertions)]
#[test]
fn seal_syncs_the_directory_after_the_fuse_exists() {
    let pairs: Vec<_> = (1..=16u64)
        .map(|i| (fuse_key_from_mixed(&mixed(i)), i as u32))
        .collect();
    let mut last_sync = None;
    for skip in 0.. {
        let dir = tmp("seghead");
        let expected_dir = head_root(&dir);
        rbitcoin_store::io_handle::arm_fail_dir_sync_after(skip, 1);
        let r = build_seal_publish(&dir, 0, 1, 16, pairs.clone());
        rbitcoin_store::io_handle::disarm_thread_writes();
        let fuse = segment_fuse_path(&dir, 0).is_file();
        let _ = std::fs::remove_dir_all(&dir);
        match r {
            Ok(_) => break,
            Err(StoreError::Io { path, .. }) => last_sync = Some((fuse, path == expected_dir)),
            Err(e) => panic!("{e}"),
        }
    }
    assert_eq!(last_sync, Some((true, true)));
}

/// A meta write that fails during seal publish must not put the unsealed
/// table back. The next roll then records one unsealed non-tail, not two.
#[test]
fn failed_seal_meta_stays_sealed_for_the_next_roll() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(8).unwrap();
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    let max_keys = h.max_keys;
    let mut first: Vec<_> = (0..max_keys).map(|i| (mixed(i + 1), Fk(i + 1))).collect();
    h.insert_many(&mut first).unwrap();
    let block = dir.join("tx.head").join("meta.tmp");
    std::fs::create_dir(&block).unwrap();
    h.flush()
        .expect_err("meta persist must fail during publish");
    std::fs::remove_dir(&block).unwrap();
    let mut second: Vec<_> = (0..max_keys)
        .map(|i| {
            let fk = max_keys + 1 + i;
            (mixed(fk), Fk(fk))
        })
        .collect();
    h.insert_many(&mut second).unwrap();
    let (_bits, descs) = read_meta(&dir).unwrap();
    let unsealed_nontail = descs
        .iter()
        .enumerate()
        .filter(|(i, d)| i + 1 != descs.len() && d.flags & 1 == 0)
        .count();
    assert!(
        unsealed_nontail <= 1,
        "unsealed non-tails={unsealed_nontail} segs={}",
        descs.len()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// An untrusted tail still carries its meta count. A refill that stores only
/// a prefix must snapshot that prefix, not the old span.
#[test]
fn partial_tail_rebuild_snapshots_only_rows_held() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(10).unwrap();
    {
        let h = SegmentedTxHead::create(&dir, layout).unwrap();
        let mut entries: Vec<_> = (0..100u64).map(|i| (mixed(i + 1), Fk(i + 1))).collect();
        h.insert_many(&mut entries).unwrap();
        h.flush().unwrap();
    }
    let oa = dir.join("tx.head").join("000000");
    let mut raw = std::fs::read(&oa).unwrap();
    let gen_at = raw.len() - 8;
    raw[gen_at..].fill(0);
    std::fs::write(&oa, &raw).unwrap();
    {
        let h = SegmentedTxHead::open(&dir).unwrap();
        let first = h.open_tail_rebuild_from().unwrap().expect("untrusted tail");
        assert_eq!(first, 1);
        assert_eq!(
            h.last_inserted_fk(),
            0,
            "the meta span is not rows this process holds"
        );
        assert!(!oa.is_file(), "the untrusted image is removed");
        let mut prefix: Vec<_> = (0..10u64).map(|i| (mixed(i + 1), Fk(i + 1))).collect();
        h.insert_many(&mut prefix).unwrap();
        assert_eq!(h.last_inserted_fk(), 10);
    }
    let h2 = SegmentedTxHead::open(&dir).unwrap();
    assert_eq!(h2.last_inserted_fk(), 10);
    for i in 1..=10u64 {
        let cands = h2.probe_candidates(&mixed(i)).unwrap();
        assert!(cands.iter().any(|f| f.0 == i), "missing {i}");
    }
    assert!(
        h2.probe_candidates(&mixed(50)).unwrap().is_empty(),
        "a row never stored must not probe"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Crash between sealed-meta persist and OA unlink leaves a leftover open
/// OA next to the sealed `.mphf`. Open must discard it (sealed segments
/// never read the base file).
#[test]
fn open_discards_leftover_oa_for_sealed_segment() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(10).unwrap();
    {
        let h = SegmentedTxHead::create(&dir, layout).unwrap();
        let n = 820u64;
        let mut entries: Vec<_> = (0..n).map(|i| (mixed(i + 1), Fk(i + 1))).collect();
        h.insert_many(&mut entries).unwrap();
        h.flush().unwrap();
        assert!(h.sealed_segment_count() >= 1);
    }
    let oa = dir.join("tx.head").join("000000");
    let mphf = dir.join("tx.head").join("000000.mphf");
    assert!(!oa.is_file());
    assert!(mphf.is_file());
    let mphf_before = std::fs::read(&mphf).unwrap();
    std::fs::write(&oa, b"leftover pre-unlink OA").unwrap();
    let h2 = SegmentedTxHead::open(&dir).unwrap();
    assert!(
        !oa.is_file(),
        "leftover sealed-segment OA must be discarded on open"
    );
    assert_eq!(
        std::fs::read(&mphf).unwrap(),
        mphf_before,
        "mphf must be unchanged when discarding leftover OA"
    );
    let cands = h2.probe_candidates(&mixed(1)).unwrap();
    assert!(cands.iter().any(|f| f.0 == 1), "cands={cands:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// One seal pad, then a v1 fuse file written the way seal names `.fuse8`.
#[test]
fn v1_fuse_and_mono_head_refuse_open() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(10).unwrap();
    // 0.8 * 1024 = 819 → seal at 820.
    let n = 820u64;
    {
        let h = SegmentedTxHead::create(&dir, layout).unwrap();
        let mut entries: Vec<_> = (0..n).map(|i| (mixed(i + 1), Fk(i + 1))).collect();
        h.insert_many(&mut entries).unwrap();
        h.flush().unwrap();
        assert!(h.sealed_segment_count() >= 1);
        let fuse_path = dir.join("tx.head").join("000000.fuse8");
        assert!(
            fuse_path.is_file(),
            "seal writes 000000.fuse8, got {}",
            fuse_path.display()
        );
    }

    // Same pad: leftover v1 fuse refuses open.
    let fuse_path = dir.join("tx.head").join("000000.fuse8");
    let mut raw = Vec::from(*b"BF8R");
    raw.extend_from_slice(&1u32.to_le_bytes());
    raw.extend_from_slice(&0u64.to_le_bytes());
    std::fs::write(&fuse_path, &raw).unwrap();
    match SegmentedTxHead::open(&dir) {
        Err(StoreError::Corrupt(m)) => {
            assert_eq!(m, rbitcoin_store::fuse8_filter::INDEX_REFUSE_FUSE8_V1);
            assert!(m.contains("wipe store/tx.head"), "{m}");
            assert!(m.contains("Class A kept"), "{m}");
        }
        Ok(_) => panic!("v1 fuse must refuse SegmentedTxHead::open"),
        Err(other) => panic!("expected INDEX_REFUSE_FUSE8_V1, got {other}"),
    }

    // Same suite budget: count-only roll + mono refuse without extra full pads.
    let dir_roll = tmp("seghead");
    let layout_roll = HeadLayout::new(8).unwrap();
    let h_roll = SegmentedTxHead::create(&dir_roll, layout_roll).unwrap();
    let mut fill: Vec<_> = (0..254u64).map(|i| (mixed(i + 1), Fk(i + 1))).collect();
    h_roll.insert_many(&mut fill).unwrap();
    assert!(h_roll.segment_count() >= 2);
    h_roll.flush().unwrap();
    assert!(h_roll.sealed_segment_count() >= 1);
    assert!(h_roll
        .probe_candidates(&mixed(50))
        .unwrap()
        .iter()
        .any(|f| f.0 == 50));
    assert!(h_roll
        .probe_candidates(&mixed(220))
        .unwrap()
        .iter()
        .any(|f| f.0 == 220));

    let dir_mono = tmp("seghead");
    std::fs::write(dir_mono.join("tx.head"), b"legacy").unwrap();
    let layout_mono = HeadLayout::new(10).unwrap();
    let err = SegmentedTxHead::create(&dir_mono, layout_mono)
        .err()
        .expect("must refuse mono head");
    let s = format!("{err}");
    assert!(s.contains("legacy") || s.contains("reindex"), "{s}");

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&dir_roll);
    let _ = std::fs::remove_dir_all(&dir_mono);
}

/// Roll opens the next OA and returns without joining BDZ/fuse. The sealing
/// OA stays in the Open wave until [`SegmentedTxHead::flush`].
#[test]
fn roll_does_not_join_seal_open_probes_sealing_oa() {
    let dir = tmp("seghead");
    // 8-bit: 256 slots, max_keys = floor(0.8*256)=204.
    let layout = HeadLayout::new(8).unwrap();
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    let n = 205u64;
    let mut entries: Vec<_> = (0..n).map(|i| (mixed(i + 1), Fk(i + 1))).collect();
    h.insert_many(&mut entries).unwrap();
    assert!(h.segment_count() >= 2, "segs={}", h.segment_count());
    assert_eq!(
        h.sealed_segment_count(),
        0,
        "insert_many must not join/publish the sidecar seal"
    );
    let unsealed = h.unsealed_ranges();
    assert!(
        unsealed.len() >= 2,
        "tail + in-flight seal, unsealed={unsealed:?}"
    );
    let oa = dir.join("tx.head").join("000000");
    assert!(!oa.is_file(), "a roll keeps the sealing table in memory");
    let open = h
        .probe_candidates_batch_wave(
            &[mixed(1)],
            HeadProbeWave::Open,
            None,
            &mut rbitcoin_store::IoCtx::none(),
        )
        .unwrap();
    assert!(
        open[0].iter().any(|f| f.0 == 1),
        "Open wave must probe the sealing OA, cands={:?}",
        open[0]
    );
    assert!(h
        .probe_candidates(&mixed(1))
        .unwrap()
        .iter()
        .any(|f| f.0 == 1));
    assert!(h
        .probe_candidates(&mixed(205))
        .unwrap()
        .iter()
        .any(|f| f.0 == 205));

    h.flush().unwrap();
    assert!(h.sealed_segment_count() >= 1);
    assert!(!oa.is_file(), "flush publishes and unlinks the OA");
    assert!(rbitcoin_store::tx_head_mphf::TxHeadMphf::exists(&oa));
    let open_after = h
        .probe_candidates_batch_wave(
            &[mixed(1)],
            HeadProbeWave::Open,
            None,
            &mut rbitcoin_store::IoCtx::none(),
        )
        .unwrap();
    assert!(
        !open_after[0].iter().any(|f| f.0 == 1),
        "sealed segment leaves the Open wave, cands={:?}",
        open_after[0]
    );
    assert!(h
        .probe_candidates(&mixed(1))
        .unwrap()
        .iter()
        .any(|f| f.0 == 1));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A sealed segment probe returns `(key, cands)` only for keys with
/// candidates, not the whole wave.
#[test]
fn sealed_segment_probe_is_sized_by_active_keys() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(10).unwrap();
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    let mut entries: Vec<([u8; 32], Fk)> = (1..=820u64).map(|i| (mixed(i), Fk(i))).collect();
    h.insert_many(&mut entries).unwrap();
    h.flush().unwrap();
    assert!(h.sealed_segment_count() >= 1);

    let wave: Vec<[u8; 32]> = (0..20_000u64).map(|i| mixed(i + 1)).collect();
    let active = [4usize, 9_000];
    let mut ctx = rbitcoin_store::IoCtx::none();
    let cands = h.probe_sealed_segment(&wave, 0, &active, &mut ctx).unwrap();
    assert_eq!(cands.len(), 1, "only key 4 is in segment 0: {cands:?}");
    assert_eq!(cands[0].0, 4);
    assert!(cands[0].1.contains(&Fk(5)), "{cands:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The open tail's snapshot footer is checked before its slots are read. A
/// snapshot written with other bits is refused; one cut short is ignored
/// and the tail is rebuilt.
#[test]
fn open_tail_snapshot_footer_decides_before_load() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(10).unwrap();
    {
        let h = SegmentedTxHead::create(&dir, layout).unwrap();
        let mut entries: Vec<_> = (0..100u64).map(|i| (mixed(i + 1), Fk(i + 1))).collect();
        h.insert_many(&mut entries).unwrap();
        h.flush().unwrap();
    }
    let oa = dir.join("tx.head").join("000000");
    let good = std::fs::read(&oa).unwrap();
    {
        let other = dir.join("other-bits");
        let wide = rbitcoin_store::address_head::AddressHead::create_with_layout(
            &other,
            HeadLayout::new(11).unwrap(),
        )
        .unwrap();
        wide.write_snapshot(&oa, 100).unwrap();
    }
    match SegmentedTxHead::open(&dir) {
        Err(StoreError::Corrupt(m)) => assert_eq!(m, "tx.head segment layout mismatch"),
        Err(e) => panic!("expected layout mismatch, got {e}"),
        Ok(_) => panic!("a snapshot with other bits must not open"),
    }

    std::fs::write(&oa, &good[..good.len() - 40]).unwrap();
    let h = SegmentedTxHead::open(&dir).unwrap();
    assert_eq!(
        h.open_tail_rebuild_from().unwrap(),
        Some(1),
        "a short snapshot is not trusted"
    );

    drop(h);
    std::fs::write(&oa, &good).unwrap();
    let h = SegmentedTxHead::open(&dir).unwrap();
    assert_eq!(h.open_tail_rebuild_from().unwrap(), None);
    for i in [1u64, 50, 100] {
        let cands = h.probe_candidates(&mixed(i)).unwrap();
        assert!(cands.iter().any(|f| f.0 == i), "missing {i}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Neighborhood of slots / unsynced_first_fk / open_map_bytes / read_meta_buf.
#[test]
fn segmented_head_slot_and_meta_cells() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(10).unwrap();
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    assert_eq!(h.slots(), 1u64 << 10);
    h.ensure_open_for(1).unwrap();
    assert_eq!(h.unsynced_first_fk(), 1);
    assert!(h.open_map_bytes() > 1);
    assert_eq!(h.sealed_mphf_g_resident_bytes(), 0);
    assert_eq!(h.sealed_fuse_resident_bytes(), 0);
    let raw = std::fs::read(meta_path(&dir)).unwrap();
    let (bits, descs) = read_meta_buf(&raw).unwrap();
    assert_eq!(bits, 10);
    assert_eq!(descs.len(), 1);
    let mut bad_ver = raw.clone();
    bad_ver[8..12].copy_from_slice(&99u32.to_le_bytes());
    assert!(matches!(
        read_meta_buf(&bad_ver),
        Err(StoreError::Corrupt(_))
    ));
    let mut short = raw.clone();
    short.truncate(raw.len() - 1);
    assert!(matches!(read_meta_buf(&short), Err(StoreError::Corrupt(_))));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Only a segment's first insert writes `meta`. After it the tail's count is
/// written at a roll, on flush, and on drop. A kill after a flush reopens
/// that flush's snapshot, and the caller backfills only the creates after it.
#[test]
fn insert_defers_meta_and_a_kill_keeps_the_flushed_snapshot() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(10).unwrap();
    let rows = |r: std::ops::Range<u64>| -> Vec<_> { r.map(|i| (mixed(i), Fk(i))).collect() };
    let h = SegmentedTxHead::create(&dir, layout).unwrap();
    h.insert_many(&mut rows(1..11)).unwrap();
    assert_eq!(
        read_meta(&dir).unwrap().1[0].count,
        10,
        "first rows unnamed"
    );
    h.insert_many(&mut rows(11..51)).unwrap();
    assert_eq!(read_meta(&dir).unwrap().1[0].count, 10, "insert wrote meta");
    h.flush().unwrap();
    h.insert_many(&mut rows(51..101)).unwrap();
    // A kill: neither the snapshot nor `meta` is written.
    std::mem::forget(h);

    let h = SegmentedTxHead::open(&dir).unwrap();
    assert_eq!(
        h.open_tail_rebuild_from().unwrap(),
        None,
        "the flushed snapshot still matches meta"
    );
    assert_eq!(h.last_inserted_fk(), 50);
    assert!(h.probe_candidates(&mixed(51)).unwrap().is_empty());
    h.insert_many(&mut rows(51..101)).unwrap();
    drop(h);
    assert_eq!(read_meta(&dir).unwrap().1[0].count, 100, "drop writes meta");
    let h = SegmentedTxHead::open(&dir).unwrap();
    assert_eq!(h.open_tail_rebuild_from().unwrap(), None);
    for i in [1u64, 50, 51, 100] {
        let cands = h.probe_candidates(&mixed(i)).unwrap();
        assert!(cands.iter().any(|f| f.0 == i), "missing {i}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A requeued batch retries its segment's first `meta` write. It must not
/// return with rows that `meta` still counts as 0.
#[test]
fn a_failed_first_meta_write_is_retried_by_the_next_insert() {
    let dir = tmp("seghead");
    let rows = |r: std::ops::Range<u64>| -> Vec<_> { r.map(|i| (mixed(i), Fk(i))).collect() };
    let h = SegmentedTxHead::create(&dir, HeadLayout::new(10).unwrap()).unwrap();
    // max_keys = 819: a full segment rolls and leaves an empty tail in `meta`.
    h.insert_many(&mut rows(1..820)).unwrap();
    h.flush().unwrap();
    let block = dir.join("tx.head").join("meta.tmp");
    std::fs::create_dir(&block).unwrap();
    h.insert_many(&mut rows(820..830))
        .expect_err("meta write must fail");
    std::fs::remove_dir(&block).unwrap();
    h.insert_many(&mut rows(820..830)).unwrap();
    let (_, descs) = read_meta(&dir).unwrap();
    assert_eq!(descs.last().unwrap().count, 10, "rows left unnamed");
    drop(h);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A snapshot whose writer died before the footer commit is generation 0.
/// `meta` can hold count 0 beside it when the segment's first `meta` write
/// failed. Open must not load those slots as an empty segment's.
#[test]
fn generation_zero_snapshot_is_not_trusted_at_count_zero() {
    let dir = tmp("seghead");
    let layout = HeadLayout::new(10).unwrap();
    {
        let h = SegmentedTxHead::create(&dir, layout).unwrap();
        let mut entries: Vec<_> = (0..100u64).map(|i| (mixed(i + 1), Fk(i + 1))).collect();
        h.insert_many(&mut entries).unwrap();
    }
    let oa = dir.join("tx.head").join("000000");
    let mut raw = std::fs::read(&oa).unwrap();
    let gen_at = raw.len() - 8;
    raw[gen_at..].fill(0);
    std::fs::write(&oa, &raw).unwrap();
    let (bits, descs) = read_meta(&dir).unwrap();
    write_meta(&dir, bits, &[(1, 0, 0, descs[0].flags)]).unwrap();

    let h = SegmentedTxHead::open(&dir).unwrap();
    assert!(
        h.probe_candidates(&mixed(1)).unwrap().is_empty(),
        "rows of a torn snapshot must not probe"
    );
    // Left on disk, its generation could equal a count `meta` gets later.
    assert_eq!(h.open_tail_rebuild_from().unwrap(), None);
    assert!(!oa.is_file(), "the untrusted image is removed at count 0");
    let _ = std::fs::remove_dir_all(&dir);
}
