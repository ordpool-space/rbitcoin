use rbitcoin_primitives::Height;
use rbitcoin_store::error::StoreError;
use rbitcoin_store::file::FILE_HEADER_LEN;
use rbitcoin_store::sp_tweaks::*;
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

fn tmp_dir() -> rbitcoin_store::testutil::TempDir {
    rbitcoin_store::testutil::TempDir::labeled("sptweaks").unwrap()
}

fn set_file_hwm(path: &Path, hwm: u64) {
    let mut f = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let hwm_len = hwm.max(FILE_HEADER_LEN as u64);
    f.set_len(hwm_len).unwrap();
    // Grow fallocates from offset 0, so leave sparse capacity past the HWM
    // or a write near u32::MAX allocates the whole 4 GiB hole.
    f.set_len(hwm_len + (1 << 20)).unwrap();
    let mut hdr = [0u8; FILE_HEADER_LEN];
    f.seek(SeekFrom::Start(0)).unwrap();
    f.read_exact(&mut hdr).unwrap();
    hdr[8..16].copy_from_slice(&hwm.to_le_bytes());
    f.seek(SeekFrom::Start(0)).unwrap();
    f.write_all(&hdr).unwrap();
}

#[test]
fn put_get_len_tweak_no_txid() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    let mut tweak = [0u8; 33];
    tweak[0] = 0x02;
    tweak[32] = 0xab;
    t.put_block(Height(0), &[None, Some(tweak), None]).unwrap();

    let got = t.get_block(Height(0), 3).unwrap().expect("present");
    assert_eq!(got, vec![None, Some(tweak), None]);

    let want = SpTweaksTable::encode_records(&[None, Some(tweak), None]);
    assert_eq!(want.len(), 1 + 1 + 33 + 1);
    assert_eq!(want[0], 0);
    assert_eq!(want[1], 33);
    let raw = fs::read(SpTweaksTable::seg_dirs(&dir).body_path(0)).unwrap();
    let pub_len = t.body_logical_len() as usize;
    assert_eq!(pub_len, FILE_HEADER_LEN + want.len());
    assert_eq!(&raw[FILE_HEADER_LEN..pub_len], want.as_slice());

    // Idx slot is u32 off only (no header_fk).
    let idx = fs::read(SpTweaksTable::seg_dirs(&dir).idx_path(0)).unwrap();
    let idx_hwm = u64::from_le_bytes(idx[8..16].try_into().unwrap()) as usize;
    assert_eq!(idx_hwm, FILE_HEADER_LEN + 4);
    assert_eq!(
        u32::from_le_bytes(
            idx[FILE_HEADER_LEN..FILE_HEADER_LEN + 4]
                .try_into()
                .unwrap()
        ),
        FILE_HEADER_LEN as u32
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn put_syncs_body_then_idx() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    t.put_blocks(&[
        (Height(0), &[None] as &[Option<[u8; 33]>]),
        (Height(1), &[None, None]),
    ])
    .unwrap();
    let g = t.lock();
    let seg = &g.segs[0];
    assert!(!seg.body.pending_sync(), "body synced before its idx slots");
    assert!(!seg.idx.pending_sync(), "idx synced before put returns");
    drop(g);
    let _ = fs::remove_dir_all(&dir);
}

/// An idx slot that reached disk ahead of its body (pre-sync builds):
/// the short record's slot drops and the one before it is clean.
#[test]
fn trim_last_record_drops_a_short_record() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    let mut tw = [0u8; 33];
    tw[0] = 0x02;
    t.put_block(Height(0), &[None]).unwrap();
    t.put_block(Height(1), &[Some(tw), None]).unwrap();
    drop(t);
    let body = SpTweaksTable::seg_dirs(&dir).body_path(0);
    set_file_hwm(&body, FILE_HEADER_LEN as u64 + 1 + 10);

    let t = SpTweaksTable::open(&dir).unwrap();
    assert_eq!(t.trim_last_record(2).unwrap(), TrimLast::Dropped);
    assert_eq!(t.next_height(), Height(1));
    assert_eq!(t.trim_last_record(1).unwrap(), TrimLast::Clean);
    assert_eq!(t.get_block(Height(0), 1).unwrap().unwrap(), vec![None]);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn put_blocks_concatenates_consecutive_heights() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    let mut a = [0u8; 33];
    a[0] = 0x02;
    a[32] = 0xaa;
    let mut b = [0u8; 33];
    b[0] = 0x03;
    b[32] = 0xbb;
    t.put_blocks(&[
        (Height(0), &[None, Some(a)] as &[Option<[u8; 33]>]),
        (Height(1), &[None]),
        (Height(2), &[Some(b), None]),
    ])
    .unwrap();

    assert_eq!(t.next_height(), Height(3));
    assert_eq!(
        t.get_block(Height(0), 2).unwrap().unwrap(),
        vec![None, Some(a)]
    );
    assert_eq!(t.get_block(Height(1), 1).unwrap().unwrap(), vec![None]);
    assert_eq!(
        t.get_block(Height(2), 2).unwrap().unwrap(),
        vec![Some(b), None]
    );

    let blob0 = SpTweaksTable::encode_records(&[None, Some(a)]);
    let blob1 = SpTweaksTable::encode_records(&[None]);
    let blob2 = SpTweaksTable::encode_records(&[Some(b), None]);
    let mut want = Vec::new();
    want.extend_from_slice(&blob0);
    want.extend_from_slice(&blob1);
    want.extend_from_slice(&blob2);
    let raw = fs::read(SpTweaksTable::seg_dirs(&dir).body_path(0)).unwrap();
    let pub_len = t.body_logical_len() as usize;
    assert_eq!(pub_len, FILE_HEADER_LEN + want.len());
    assert_eq!(&raw[FILE_HEADER_LEN..pub_len], want.as_slice());

    let idx = fs::read(SpTweaksTable::seg_dirs(&dir).idx_path(0)).unwrap();
    let idx_hwm = u64::from_le_bytes(idx[8..16].try_into().unwrap()) as usize;
    assert_eq!(idx_hwm, FILE_HEADER_LEN + 12);
    let off0 = u32::from_le_bytes(
        idx[FILE_HEADER_LEN..FILE_HEADER_LEN + 4]
            .try_into()
            .unwrap(),
    );
    let off1 = u32::from_le_bytes(
        idx[FILE_HEADER_LEN + 4..FILE_HEADER_LEN + 8]
            .try_into()
            .unwrap(),
    );
    let off2 = u32::from_le_bytes(
        idx[FILE_HEADER_LEN + 8..FILE_HEADER_LEN + 12]
            .try_into()
            .unwrap(),
    );
    assert_eq!(off0, FILE_HEADER_LEN as u32);
    assert_eq!(off1, off0 + blob0.len() as u32);
    assert_eq!(off2, off1 + blob1.len() as u32);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rolls_new_segment_when_next_start_exceeds_u32() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    t.put_block(Height(0), &[None]).unwrap();
    t.flush().unwrap();
    drop(t);

    // Last (only) record lives at u32::MAX; HWM is one past so the next start rolls.
    let body = SpTweaksTable::seg_dirs(&dir).body_path(0);
    let idx = SpTweaksTable::seg_dirs(&dir).idx_path(0);
    let start = u32::MAX;
    set_file_hwm(&body, u64::from(start) + 1);
    {
        let mut f = fs::OpenOptions::new().write(true).open(&body).unwrap();
        f.seek(SeekFrom::Start(u64::from(start))).unwrap();
        f.write_all(&[0u8]).unwrap();
    }
    {
        let mut raw = fs::read(&idx).unwrap();
        raw[FILE_HEADER_LEN..FILE_HEADER_LEN + 4].copy_from_slice(&start.to_le_bytes());
        fs::write(&idx, &raw).unwrap();
    }

    let t = SpTweaksTable::open(&dir).unwrap();
    assert_eq!(t.get_block(Height(0), 1).unwrap().unwrap(), vec![None]);
    t.put_block(Height(1), &[None, None])
        .expect("must roll instead of u32-off Corrupt");
    assert!(SpTweaksTable::seg_dirs(&dir).body_path(1).is_file());
    assert_eq!(
        t.get_block(Height(1), 2).unwrap().unwrap(),
        vec![None, None]
    );
    assert_eq!(t.get_block(Height(0), 1).unwrap().unwrap(), vec![None]);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn put_block_body_may_pass_u32_if_start_fits() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    t.put_block(Height(0), &[None]).unwrap();
    t.flush().unwrap();
    drop(t);

    let body = SpTweaksTable::seg_dirs(&dir).body_path(0);
    let near = u32::MAX - 8;
    set_file_hwm(&body, u64::from(near));
    let t = SpTweaksTable::open(&dir).unwrap();
    let fat: Vec<Option<[u8; 33]>> = vec![None; 32];
    t.put_block(Height(1), &fat)
        .expect("start < 2^32 may extend body past u32::MAX");
    assert!(
        t.body_logical_len() > u32::MAX as u64,
        "this height's blob must be allowed to pass 4 GiB"
    );
    assert_eq!(t.get_block(Height(1), 32).unwrap().unwrap(), fat);
    t.put_block(Height(2), &[None])
        .expect("next start > u32::MAX must roll, not Corrupt");
    assert!(SpTweaksTable::seg_dirs(&dir).body_path(1).is_file());
    assert_eq!(t.get_block(Height(2), 1).unwrap().unwrap(), vec![None]);
    assert_eq!(t.get_block(Height(1), 32).unwrap().unwrap(), fat);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn put_blocks_rolls_mid_batch_when_next_start_exceeds_u32() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    t.put_block(Height(0), &[None]).unwrap();
    t.flush().unwrap();
    drop(t);

    let body = SpTweaksTable::seg_dirs(&dir).body_path(0);
    let near = u32::MAX - 4;
    set_file_hwm(&body, u64::from(near));
    let t = SpTweaksTable::open(&dir).unwrap();
    let fat: Vec<Option<[u8; 33]>> = vec![None; 20];
    t.put_blocks(&[
        (Height(1), fat.as_slice()),
        (Height(2), &[None] as &[Option<[u8; 33]>]),
        (Height(3), &[None, None]),
    ])
    .expect("mid-batch start past u32 must roll, not Corrupt");
    assert!(SpTweaksTable::seg_dirs(&dir).body_path(1).is_file());
    assert_eq!(t.get_block(Height(1), 20).unwrap().unwrap(), fat);
    assert_eq!(t.get_block(Height(2), 1).unwrap().unwrap(), vec![None]);
    assert_eq!(
        t.get_block(Height(3), 2).unwrap().unwrap(),
        vec![None, None]
    );
    assert_eq!(t.next_height(), Height(4));
    let _ = fs::remove_dir_all(&dir);
}

/// A plan that rolls and then is dropped gives those slots back. The empty
/// pair must not keep a `first_slot` that still counts them, or the next
/// plan stores height R where locate reads height R plus that gap.
#[test]
fn a_dropped_roll_rebases_the_empty_pair_before_the_next_plan() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    t.put_block(Height(0), &[None]).unwrap();
    t.flush().unwrap();
    drop(t);

    let body = SpTweaksTable::seg_dirs(&dir).body_path(0);
    set_file_hwm(&body, u64::from(u32::MAX - 4));
    let t = SpTweaksTable::open(&dir).unwrap();
    let fat: Vec<Option<[u8; 33]>> = vec![None; 20];
    let staged = t
        .stage_blocks(&[
            (Height(1), fat.as_slice()),
            (Height(2), &[None] as &[Option<[u8; 33]>]),
        ])
        .unwrap();
    drop(staged);
    t.put_blocks(&[
        (Height(1), fat.as_slice()),
        (Height(2), &[None] as &[Option<[u8; 33]>]),
    ])
    .unwrap();
    // Height 0's body length is the stretched file, so this pin reads only
    // the heights the dropped roll wrote.
    assert_eq!(t.get_block(Height(1), 20).unwrap().unwrap(), fat);
    assert_eq!(t.get_block(Height(2), 1).unwrap().unwrap(), vec![None]);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reorg_truncates_and_regenerates_tip_height() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    let mut a = [0u8; 33];
    a[0] = 0x02;
    let mut b = [0u8; 33];
    b[0] = 0x03;
    t.put_block(Height(0), &[Some(a)]).unwrap();
    t.put_block(Height(1), &[None, Some(a)]).unwrap();
    t.truncate_above(Height(0)).unwrap();
    assert_eq!(t.next_height(), Height(1));
    assert!(t.get_block(Height(1), 2).unwrap().is_none());
    t.put_block(Height(1), &[Some(b)]).unwrap();
    assert_eq!(t.get_block(Height(1), 1).unwrap().unwrap(), vec![Some(b)]);
    assert_eq!(t.get_eligible(Height(1), 1).unwrap().unwrap(), vec![(0, b)]);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn get_eligible_range_matches_singles_and_stops_on_hole() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    let mut a = [0u8; 33];
    a[0] = 0x02;
    let mut b = [0u8; 33];
    b[0] = 0x03;
    t.put_block(Height(0), &[None, Some(a)]).unwrap();
    t.put_block(Height(1), &[None]).unwrap();
    t.put_block(Height(2), &[Some(b), None]).unwrap();

    let got = t
        .get_eligible_range(Height(0), &[2, 1, 2])
        .unwrap()
        .expect("indexed");
    assert_eq!(
        got,
        vec![
            t.get_eligible(Height(0), 2).unwrap().unwrap(),
            t.get_eligible(Height(1), 1).unwrap().unwrap(),
            t.get_eligible(Height(2), 2).unwrap().unwrap(),
        ]
    );

    assert!(t.get_eligible_range(Height(3), &[1]).unwrap().is_none());
    assert!(t
        .get_eligible_range(Height(0), &[])
        .unwrap()
        .unwrap()
        .is_empty());

    let prefix = t
        .get_eligible_range(Height(2), &[2, 1])
        .unwrap()
        .expect("start indexed");
    assert_eq!(prefix.len(), 1);
    assert_eq!(prefix[0], vec![(0, b)]);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn hole_vs_empty_eligible() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(10)).unwrap();
    t.put_block(Height(10), &[None, None]).unwrap();
    let empty = t.get_block(Height(10), 2).unwrap().expect("present");
    assert_eq!(empty, vec![None, None]);
    assert!(t.get_block(Height(11), 1).unwrap().is_none());
    assert!(t.get_block(Height(9), 1).unwrap().is_none());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn open_reads_origin_and_refuses_a_short_meta() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(11)).unwrap();
    drop(t);
    let t = SpTweaksTable::open(&dir).unwrap();
    assert_eq!(t.origin_height(), Height(11));
    drop(t);

    set_file_hwm(
        &SpTweaksTable::meta_path(dir.path()),
        FILE_HEADER_LEN as u64 + 4,
    );
    let err = match SpTweaksTable::open(&dir) {
        Ok(_) => panic!("open accepted a short meta"),
        Err(err) => err,
    };
    assert!(
        matches!(err, StoreError::Corrupt(m) if m.contains("meta short")),
        "{err:?}"
    );
}

#[test]
fn open_refuses_a_foreign_idx_format() {
    let dir = tmp_dir();
    SpTweaksTable::create(&dir, Height(11)).unwrap();
    let meta = SpTweaksTable::meta_path(dir.path());
    let mut raw = fs::read(&meta).unwrap();
    raw[FILE_HEADER_LEN + 4..FILE_HEADER_LEN + 8].copy_from_slice(&9u32.to_le_bytes());
    fs::write(&meta, &raw).unwrap();
    let err = match SpTweaksTable::open(&dir) {
        Ok(_) => panic!("open accepted a foreign idx format"),
        Err(err) => err,
    };
    assert!(
        matches!(err, StoreError::Corrupt(m) if m.contains("idx format")),
        "{err:?}"
    );
}

#[test]
fn truncate_above_and_reopen() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    let mut a = [0u8; 33];
    a[0] = 0x03;
    t.put_block(Height(0), &[Some(a)]).unwrap();
    t.put_block(Height(1), &[None]).unwrap();
    t.put_block(Height(2), &[None, None]).unwrap();
    assert_eq!(t.next_height(), Height(3));
    t.truncate_above(Height(0)).unwrap();
    assert_eq!(t.next_height(), Height(1));
    assert!(t.get_block(Height(1), 1).unwrap().is_none());
    assert_eq!(t.get_block(Height(0), 1).unwrap().unwrap(), vec![Some(a)]);

    t.flush().unwrap();
    drop(t);
    let t = SpTweaksTable::open(&dir).unwrap();
    assert_eq!(t.origin_height(), Height(0));
    assert_eq!(t.next_height(), Height(1));
    assert_eq!(t.get_block(Height(0), 1).unwrap().unwrap(), vec![Some(a)]);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn missing_files_open_or_create_not_corrupt() {
    let dir = tmp_dir();
    let t = SpTweaksTable::open_or_create(&dir, Height(5)).unwrap();
    assert_eq!(t.origin_height(), Height(5));
    assert_eq!(t.slot_count(), 0);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn open_or_create_discards_legacy_files() {
    let dir = tmp_dir();
    fs::write(SpTweaksTable::idx_dir(&dir), b"old-idx").unwrap();
    fs::write(SpTweaksTable::body_dir(&dir), b"old-body").unwrap();
    assert!(SpTweaksTable::legacy_files_present(&dir));
    let t = SpTweaksTable::open_or_create(&dir, Height(0)).unwrap();
    assert!(!SpTweaksTable::legacy_files_present(&dir));
    assert!(SpTweaksTable::files_present(&dir).unwrap());
    t.put_block(Height(0), &[None]).unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn refuse_fat_len() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    t.put_block(Height(0), &[None]).unwrap();
    t.flush().unwrap();
    drop(t);
    let mut raw = fs::read(SpTweaksTable::seg_dirs(&dir).body_path(0)).unwrap();
    raw[FILE_HEADER_LEN] = 32;
    fs::write(SpTweaksTable::seg_dirs(&dir).body_path(0), &raw).unwrap();
    let t = SpTweaksTable::open(&dir).unwrap();
    let err = t.get_block(Height(0), 1).unwrap_err();
    assert!(
        matches!(err, StoreError::Corrupt(m) if m.contains("bad len")),
        "got {err:?}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn put_not_next_height_errors() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    let err = t.put_block(Height(2), &[None]).unwrap_err();
    assert!(matches!(err, StoreError::Corrupt(_)));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn open_or_create_repairs_incomplete_and_checks_origin() {
    let dir = tmp_dir();
    fs::create_dir_all(SpTweaksTable::idx_dir(&dir)).unwrap();
    fs::write(SpTweaksTable::idx_dir(&dir).join("partial"), b"x").unwrap();
    let t = SpTweaksTable::open_or_create(&dir, Height(3)).unwrap();
    assert_eq!(t.origin_height(), Height(3));
    drop(t);
    let Err(err) = SpTweaksTable::open_or_create(&dir, Height(9)) else {
        panic!("expected origin mismatch");
    };
    assert!(
        matches!(err, StoreError::Corrupt(m) if m.contains("origin")),
        "{err:?}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn put_below_origin_and_n_tx_mismatch() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(5)).unwrap();
    assert!(matches!(
        t.put_block(Height(4), &[None]),
        Err(StoreError::Corrupt(_))
    ));
    t.put_block(Height(5), &[None]).unwrap();
    let err = t.get_block(Height(5), 2).unwrap_err();
    assert!(matches!(err, StoreError::Corrupt(_)), "{err:?}");
    t.truncate_through_tip(None).unwrap();
    assert_eq!(t.slot_count(), 0);
    t.truncate_above(Height(99)).unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn decode_short_tweak_and_n_tx_mismatch() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    let mut tw = [0u8; 33];
    tw[0] = 0x02;
    t.put_block(Height(0), &[Some(tw)]).unwrap();
    t.flush().unwrap();
    drop(t);
    let p = SpTweaksTable::seg_dirs(&dir).body_path(0);
    let mut raw = fs::read(&p).unwrap();
    raw.truncate(FILE_HEADER_LEN + 1 + 8);
    fs::write(&p, &raw).unwrap();
    let t = SpTweaksTable::open(&dir).unwrap();
    let err = t.get_block(Height(0), 1).unwrap_err();
    assert!(matches!(err, StoreError::Corrupt(_)), "{err:?}");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn get_two_heights_uses_next_slot_off() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    t.put_block(Height(0), &[None]).unwrap();
    t.put_block(Height(1), &[None, None]).unwrap();
    assert_eq!(t.get_block(Height(0), 1).unwrap().unwrap(), vec![None]);
    assert_eq!(
        t.get_block(Height(1), 2).unwrap().unwrap(),
        vec![None, None]
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn read_offs_run_reads_the_next_slot() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    t.put_block(Height(0), &[None]).unwrap();
    t.put_block(Height(1), &[None, None]).unwrap();
    let g = t.lock();
    let seg = &g.segs[0];
    let (starts, end) = SpTweaksTable::read_offs_run(seg, 0, 1).unwrap();
    assert_eq!(starts, vec![FILE_HEADER_LEN as u32]);
    assert_eq!(end, FILE_HEADER_LEN as u64 + 1);
    let (starts, end) = SpTweaksTable::read_offs_run(seg, 1, 1).unwrap();
    assert_eq!(starts, vec![FILE_HEADER_LEN as u32 + 1]);
    assert_eq!(end, seg.body.logical_len());
    let err = match SpTweaksTable::read_offs_run(seg, 0, 3) {
        Ok(_) => panic!("run accepted a past-segment read"),
        Err(err) => err,
    };
    assert!(
        matches!(err, StoreError::Corrupt(m) if m.contains("run past segment")),
        "{err:?}"
    );
}

/// A failed put publishes nothing to readers, and readers keep the old
/// prefix. Truncate and trim wait for reopen too, as the next put does: one
/// length may be durable and the other not.
#[test]
#[cfg(debug_assertions)]
fn a_failed_put_stays_out_of_reads_and_blocks_cuts() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    let mut tweak = [0u8; 33];
    tweak[0] = 0x02;
    t.put_block(Height(0), &[Some(tweak)]).unwrap();
    {
        let inner = t.inner.lock().unwrap();
        let idx = &inner.segs.last().unwrap().idx;
        rbitcoin_store::io_handle::arm_fail_sync(idx.io_handle(), 1);
    }
    assert!(t.put_block(Height(1), &[Some(tweak)]).is_err());
    assert_eq!(t.next_height(), Height(1));
    assert!(t.get_block(Height(1), 1).unwrap().is_none());
    assert_eq!(t.get_block(Height(0), 1).unwrap(), Some(vec![Some(tweak)]));
    assert!(matches!(
        t.truncate_keep_slots(0),
        Err(rbitcoin_store::StoreError::Rejected(_))
    ));
    assert!(matches!(
        t.trim_last_record(1),
        Err(rbitcoin_store::StoreError::Rejected(_))
    ));
    assert_eq!(t.get_block(Height(0), 1).unwrap(), Some(vec![Some(tweak)]));
}

/// A crash can leave the body length durable and the idx length old. The
/// last-record fit cuts the body back, and the next put lands after it.
#[test]
fn the_fit_cuts_a_body_length_published_before_its_idx() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    let mut tweak = [0u8; 33];
    tweak[0] = 0x02;
    t.put_block(Height(0), &[Some(tweak)]).unwrap();
    let idx_path = t
        .inner
        .lock()
        .unwrap()
        .segs
        .last()
        .unwrap()
        .idx
        .path()
        .to_path_buf();
    let mut old_header = [0u8; FILE_HEADER_LEN];
    fs::File::open(&idx_path)
        .unwrap()
        .read_exact(&mut old_header)
        .unwrap();
    t.put_block(Height(1), &[Some(tweak)]).unwrap();
    drop(t);
    // The crash came after the body length and before the idx length.
    let mut idx = fs::OpenOptions::new().write(true).open(&idx_path).unwrap();
    idx.write_all(&old_header).unwrap();
    drop(idx);
    let t = SpTweaksTable::open(&dir).unwrap();
    assert_eq!(t.next_height(), Height(1));
    // Query open fits the last record to its block's `n_tx` before any use.
    assert_eq!(t.trim_last_record(1).unwrap(), TrimLast::Cut);
    assert_eq!(t.get_block(Height(0), 1).unwrap(), Some(vec![Some(tweak)]));
    let mut other = tweak;
    other[1] = 0x77;
    t.put_block(Height(1), &[Some(other)]).unwrap();
    drop(t);
    let t = SpTweaksTable::open(&dir).unwrap();
    assert_eq!(t.get_block(Height(1), 1).unwrap(), Some(vec![Some(other)]));
    assert_eq!(t.get_block(Height(0), 1).unwrap(), Some(vec![Some(tweak)]));
}

/// A put that fails after its body length is published still leaves the old
/// last record readable: its end is the body length.
#[test]
#[cfg(debug_assertions)]
fn a_put_failing_after_the_body_length_keeps_the_old_tip_readable() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    let mut tweak = [0u8; 33];
    tweak[0] = 0x02;
    t.put_block(Height(0), &[Some(tweak)]).unwrap();
    let old_len = t.body_logical_len();
    {
        let inner = t.inner.lock().unwrap();
        let idx = &inner.segs.last().unwrap().idx;
        rbitcoin_store::io_handle::arm_fail_flush(idx.io_handle(), 1);
    }
    assert!(t.put_block(Height(1), &[Some(tweak)]).is_err());
    assert_eq!(t.next_height(), Height(1));
    assert_eq!(t.get_block(Height(0), 1).unwrap(), Some(vec![Some(tweak)]));
    // The rollback is RAM-only. The body header keeps the length the commit
    // published, so it cannot fall below an idx length that landed.
    t.flush().unwrap();
    let raw = std::fs::read(SpTweaksTable::body_dir(&dir).join("000000")).unwrap();
    let on_disk = u64::from_le_bytes(raw[8..16].try_into().unwrap());
    assert!(on_disk > old_len, "the rollback shortened the body header");
}

/// A truncate to no slots whose cut fails poisons the pair, so a put
/// refuses until reopen fits the two lengths.
#[test]
#[cfg(debug_assertions)]
fn a_failed_truncate_to_empty_refuses_the_next_put() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    put_heights(&t, 2);
    {
        let inner = t.inner.lock().unwrap();
        let body = &inner.segs[0].body;
        rbitcoin_store::io_handle::arm_fail_flush(body.io_handle(), 1);
    }
    assert!(t.truncate_through_tip(None).is_err());
    assert!(matches!(
        t.put_block(t.next_height(), &[None]),
        Err(StoreError::Rejected(_))
    ));
}

/// A body an older truncate grew far past the last record is cut back to
/// the record without reading the whole tail: the trim reads at most one
/// record's cap.
#[test]
#[cfg(debug_assertions)]
fn trim_of_a_grown_body_reads_at_most_one_record() {
    let dir = tmp_dir();
    put_heights(&SpTweaksTable::create(&dir, Height(0)).unwrap(), 2);
    let body = SpTweaksTable::seg_dirs(&dir).body_path(0);
    let t = SpTweaksTable::open(&dir).unwrap();
    let end = t.body_logical_len();
    drop(t);
    let grown = 64u64 << 20;
    set_file_hwm(&body, grown);
    let t = SpTweaksTable::open(&dir).unwrap();
    // One block of two outputs: a 33-byte tweak and an empty slot.
    let off = end - 35;
    rbitcoin_store::io_handle::arm_fail_pread_len((grown - off) as usize, 1);
    let trimmed = t.trim_last_record(2);
    rbitcoin_store::io_handle::disarm_fail_pread_len();
    assert_eq!(trimmed.unwrap(), TrimLast::Cut);
    assert_eq!(t.body_logical_len(), end);
    assert!(t.get_block(Height(1), 2).unwrap().is_some());
}

/// A new table's `meta` and its two directories are durable before the
/// first put can return. A put syncs only the segment files and their own
/// directories.
#[cfg(all(unix, debug_assertions))]
#[test]
fn create_syncs_the_new_table_directories() {
    let dir = tmp_dir();
    rbitcoin_store::file::arm_fsync_dir_trace();
    let _t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    for want in [
        dir.to_path_buf(),
        SpTweaksTable::idx_dir(&dir),
        SpTweaksTable::body_dir(&dir),
    ] {
        assert!(
            synced.contains(&want),
            "{} was not synced, got {synced:?}",
            want.display()
        );
    }
}

/// A tweak put is an append under the sector rule. It arms no mark.
#[test]
fn a_tweak_put_arms_no_mark() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    let mut tweak = [0u8; 33];
    tweak[0] = 0x02;
    t.put_block(Height(0), &[Some(tweak)]).unwrap();
    t.put_block(Height(1), &[None, Some(tweak)]).unwrap();
    assert!(!dir.join("guard").exists(), "a tweak put armed a mark");
    assert_eq!(
        t.get_block(Height(1), 2).unwrap(),
        Some(vec![None, Some(tweak)])
    );
}

/// A first create that fails after its directories exist leaves no `meta`,
/// so the next `open_or_create` starts the table again instead of refusing a
/// table with no pairs.
#[test]
fn a_failed_first_create_is_retried_by_open_or_create() {
    let dir = tmp_dir();
    let dirs = SpTweaksTable::seg_dirs(&dir);
    // A directory where body 000000 goes: pair 000000 cannot be made.
    fs::create_dir_all(dirs.body_path(0)).unwrap();
    assert!(SpTweaksTable::create(&dir, Height(5)).is_err());
    assert!(
        !SpTweaksTable::files_present(&dir).unwrap(),
        "a failed create left meta"
    );
    let t = SpTweaksTable::open_or_create(&dir, Height(5)).expect("the retried create");
    t.put_block(Height(5), &[None]).unwrap();
    drop(t);
    let t = SpTweaksTable::open_or_create(&dir, Height(5)).unwrap();
    assert_eq!(t.next_height(), Height(6));
}

/// A path open cannot stat is not a missing path. With `meta` or the body
/// unreadable, open refuses and unlinks nothing: not the index, not a
/// leftover single-file body. With both back the index opens whole.
#[cfg(unix)]
#[test]
fn open_or_create_keeps_an_index_whose_meta_cannot_be_stat() {
    let dir = tmp_dir();
    let mut tweak = [0u8; 33];
    tweak[0] = 0x02;
    tweak[32] = 0xab;
    let t = SpTweaksTable::open_or_create(&dir, Height(5)).unwrap();
    t.put_block(Height(5), &[Some(tweak)]).unwrap();
    drop(t);
    let refused = |want: &Path| match SpTweaksTable::open_or_create(&dir, Height(5)) {
        Err(StoreError::Io { path, .. }) => assert_eq!(path, want),
        Err(other) => panic!("{other:?}"),
        Ok(_) => panic!("open_or_create replaced an index it could not stat"),
    };
    // A link to itself: every stat of it fails with ELOOP.
    let self_link = |p: &Path| std::os::unix::fs::symlink(p, p).unwrap();
    let meta = SpTweaksTable::meta_path(&dir);
    let meta_aside = dir.join("meta.aside");
    fs::rename(&meta, &meta_aside).unwrap();
    self_link(&meta);
    refused(&meta);

    let body = SpTweaksTable::body_dir(&dir);
    let body_aside = dir.join("body.aside");
    fs::rename(&body, &body_aside).unwrap();
    refused(&meta);
    fs::write(&body, b"leftover").unwrap();
    refused(&meta);
    assert!(body.is_file(), "a refused open dropped the leftover body");
    fs::remove_file(&body).unwrap();

    fs::remove_file(&meta).unwrap();
    self_link(&body);
    refused(&body);
    assert!(SpTweaksTable::seg_dirs(&dir).idx_path(0).is_file());
    fs::remove_file(&body).unwrap();

    fs::rename(&body_aside, &body).unwrap();
    fs::rename(&meta_aside, &meta).unwrap();
    let t = SpTweaksTable::open_or_create(&dir, Height(5)).unwrap();
    assert_eq!(t.next_height(), Height(6));
    assert_eq!(t.get_block(Height(5), 1).unwrap(), Some(vec![Some(tweak)]));
}

/// Neighborhood of `legacy_files_present` one-file vs both.
#[test]
fn sp_tweaks_legacy_files_present_either_file() {
    let dir = tmp_dir();
    fs::write(SpTweaksTable::idx_dir(&dir), b"old-idx").unwrap();
    assert!(SpTweaksTable::legacy_files_present(&dir));
    fs::remove_file(SpTweaksTable::idx_dir(&dir)).unwrap();
    fs::write(SpTweaksTable::body_dir(&dir), b"old-body").unwrap();
    assert!(SpTweaksTable::legacy_files_present(&dir));
    fs::remove_file(SpTweaksTable::body_dir(&dir)).unwrap();
    assert!(!SpTweaksTable::legacy_files_present(&dir));
}

const PAST_BODY: u32 = 16 << 20;

fn put_heights(t: &SpTweaksTable, n: u32) {
    let mut tweak = [0u8; 33];
    tweak[0] = 0x02;
    for h in 0..n {
        tweak[32] = h as u8;
        t.put_block(Height(h), &[Some(tweak), None]).unwrap();
    }
}

/// Damage idx slot `ix`'s offset, as bit rot would.
fn poke_off(dir: &Path, ix: u64, v: u32) {
    let idx = SpTweaksTable::seg_dirs(dir).idx_path(0);
    let mut f = fs::OpenOptions::new().write(true).open(idx).unwrap();
    f.seek(SeekFrom::Start(FILE_HEADER_LEN as u64 + ix * 4))
        .unwrap();
    f.write_all(&v.to_le_bytes()).unwrap();
}

fn body_file_len(dir: &Path) -> u64 {
    fs::metadata(SpTweaksTable::seg_dirs(dir).body_path(0))
        .unwrap()
        .len()
}

/// A truncate whose cut slot is damaged does not grow the body, and keeps
/// exactly the slots asked for (issue 2364). That slot also ended the kept
/// record, so only that record reads `Corrupt`.
#[test]
fn a_damaged_cut_offset_does_not_grow_the_body() {
    let dir = tmp_dir();
    put_heights(&SpTweaksTable::create(&dir, Height(0)).unwrap(), 4);
    poke_off(&dir, 2, PAST_BODY);
    let t = SpTweaksTable::open(&dir).unwrap();
    t.truncate_above(Height(1)).unwrap();
    assert!(t.body_logical_len() < u64::from(PAST_BODY));
    assert!(body_file_len(&dir) < u64::from(PAST_BODY));
    assert!(t.get_block(Height(0), 2).unwrap().is_some());
    assert!(matches!(
        t.get_block(Height(1), 2),
        Err(StoreError::Corrupt(_))
    ));
    assert!(t.get_block(Height(2), 2).unwrap().is_none());
}

/// A cut slot damaged below the kept record's start does not cut the
/// earlier records. The kept record's end lived in that slot, so only it
/// reads `Corrupt`.
#[test]
fn a_cut_offset_below_the_kept_record_keeps_the_earlier_records() {
    let dir = tmp_dir();
    put_heights(&SpTweaksTable::create(&dir, Height(0)).unwrap(), 4);
    poke_off(&dir, 2, FILE_HEADER_LEN as u32);
    let t = SpTweaksTable::open(&dir).unwrap();
    t.truncate_above(Height(1)).unwrap();
    assert!(t.get_block(Height(0), 2).unwrap().is_some());
    assert!(matches!(
        t.get_block(Height(1), 2),
        Err(StoreError::Corrupt(_))
    ));
    assert!(t.get_block(Height(2), 2).unwrap().is_none());
}

/// A record longer than the 32 MiB cap is `Corrupt` before a buffer is
/// sized from it, even when the body holds it.
#[test]
fn a_range_read_of_a_record_over_the_size_cap_is_corrupt() {
    let dir = tmp_dir();
    put_heights(&SpTweaksTable::create(&dir, Height(0)).unwrap(), 4);
    set_file_hwm(&SpTweaksTable::seg_dirs(&dir).body_path(0), 64 << 20);
    let t = SpTweaksTable::open(&dir).unwrap();
    assert!(matches!(
        t.read_height_bytes_range(Height(3), 1),
        Err(StoreError::Corrupt("sp_tweaks record too long"))
    ));
}

/// A last slot damaged below the previous record's start is dropped unread
/// and leaves the body. The next fit cuts the previous record to `n_tx`.
#[test]
fn trim_of_a_last_offset_below_the_previous_record_drops_it_unread() {
    let dir = tmp_dir();
    put_heights(&SpTweaksTable::create(&dir, Height(0)).unwrap(), 3);
    let len = SpTweaksTable::open(&dir).unwrap().body_logical_len();
    poke_off(&dir, 2, FILE_HEADER_LEN as u32);
    let t = SpTweaksTable::open(&dir).unwrap();
    assert!(matches!(t.trim_last_record(2).unwrap(), TrimLast::Dropped));
    assert_eq!(t.body_logical_len(), len);
    assert!(matches!(t.trim_last_record(2).unwrap(), TrimLast::Cut));
    assert!(t.get_block(Height(1), 2).unwrap().is_some());
    assert!(t.get_block(Height(0), 2).unwrap().is_some());
}

/// The startup fit of a torn last slot whose offset is past the body end
/// drops that slot without growing the body.
#[test]
fn trim_of_a_last_offset_past_the_body_does_not_grow_it() {
    let dir = tmp_dir();
    put_heights(&SpTweaksTable::create(&dir, Height(0)).unwrap(), 2);
    poke_off(&dir, 1, PAST_BODY);
    let t = SpTweaksTable::open(&dir).unwrap();
    assert!(matches!(t.trim_last_record(2).unwrap(), TrimLast::Dropped));
    assert!(t.body_logical_len() < u64::from(PAST_BODY));
    assert!(body_file_len(&dir) < u64::from(PAST_BODY));
}

/// A range read whose end offset is past the body is `Corrupt` before it
/// sizes a buffer from that offset.
#[test]
fn a_range_read_past_the_body_is_corrupt() {
    let dir = tmp_dir();
    put_heights(&SpTweaksTable::create(&dir, Height(0)).unwrap(), 4);
    poke_off(&dir, 2, PAST_BODY);
    let t = SpTweaksTable::open(&dir).unwrap();
    assert!(matches!(
        t.read_height_bytes_range(Height(1), 1),
        Err(StoreError::Corrupt("sp_tweaks off past body"))
    ));
}

#[test]
fn trim_prealloc_releases_body_headroom_and_tightens_future_growth() {
    let dir = tmp_dir();
    let t = SpTweaksTable::create(&dir, Height(0)).unwrap();
    put_heights(&t, 3);
    {
        let inner = t.inner.lock().unwrap();
        inner.segs[0]
            .body
            .ensure_capacity_grow(8 * 1024 * 1024)
            .unwrap();
    }
    assert_eq!(body_file_len(&dir), 8 * 1024 * 1024);

    let released = t.trim_prealloc(true).unwrap();
    let trimmed_len = body_file_len(&dir);
    assert!(released > 7 * 1024 * 1024, "released={released}");
    assert_eq!(trimmed_len % 4096, 0);
    assert!(trimmed_len <= 4096);

    // Growth after tightening uses Tight1MiB (+1 MiB), not Slab doubling.
    let four = 4 * 1024 * 1024u64;
    {
        let inner = t.inner.lock().unwrap();
        inner.segs[0].body.ensure_capacity_grow(four).unwrap();
    }
    assert_eq!(body_file_len(&dir), four + (1 << 20));
    // A newly rolled segment created after tightening also starts tight.
    {
        let mut inner = t.inner.lock().unwrap();
        t.dirs.roll(&mut inner.segs).unwrap();
        inner.segs[1].body.ensure_capacity_grow(four).unwrap();
    }
    assert_eq!(
        std::fs::metadata(t.dirs.body_path(1)).unwrap().len(),
        four + (1 << 20)
    );
    t.trim_prealloc(true).unwrap();
    drop(t);

    let reopened = SpTweaksTable::open(&dir).unwrap();
    for h in 0..3 {
        assert!(reopened.get_block(Height(h), 2).unwrap().is_some());
    }
}
