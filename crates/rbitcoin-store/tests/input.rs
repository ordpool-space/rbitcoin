use rbitcoin_primitives::Fk;
use rbitcoin_store::error::StoreError;
use rbitcoin_store::file::FILE_HEADER_LEN;
use rbitcoin_store::input::*;
use rbitcoin_store::testutil::TempDir;

fn edge(parent: u64, vout: u32) -> InputEdge {
    InputEdge {
        parent: Fk(parent),
        vout,
    }
}

#[test]
fn pack_rejects_wide_fk_and_vout() {
    let err = InputEdge {
        parent: Fk(FK_LIMIT),
        vout: 0,
    }
    .pack();
    assert!(matches!(err, Err(StoreError::Corrupt("input create_fk"))));
    let err = InputEdge {
        parent: Fk(1),
        vout: VOUT_LIMIT,
    }
    .pack();
    assert!(matches!(err, Err(StoreError::Corrupt("input vout"))));
    let err = InputEdge {
        parent: Fk::NULL,
        vout: 1,
    }
    .pack();
    assert!(matches!(
        err,
        Err(StoreError::Corrupt("input coinbase vout"))
    ));
}

/// Neighborhood of `InputEdge::unpack` 24-bit vout cells.
#[test]
fn unpack_three_byte_vout() {
    let e = InputEdge {
        parent: Fk(0x01_0203_0405),
        vout: 0x00aa_bbcc,
    };
    let packed = e.pack().unwrap();
    assert_eq!(InputEdge::unpack(packed).unwrap(), e);
    let mut high = packed;
    high[7] = 0x01;
    let got = InputEdge::unpack(high).unwrap();
    assert_eq!(got.parent, e.parent);
    // Byte 7 is the top 8 bits of the 24-bit vout, not a fourth vout byte.
    assert_eq!(got.vout, 0x0001_bbcc);
}

/// Neighborhood of `truncate_to_count` grow vs equal.
#[test]
fn truncate_to_count_equal_and_grow() {
    let dir = TempDir::labeled("input-trunc").unwrap();
    let t = Input::create(dir.path()).unwrap();
    t.append(&[vec![InputEdge::coinbase()], vec![edge(1, 0)]])
        .unwrap();
    t.truncate_to_count(2).unwrap();
    assert_eq!(t.count(), 2);
    assert!(t.truncate_to_count(3).is_err());
    t.truncate_to_count(1).unwrap();
    assert_eq!(t.count(), 1);
}

#[test]
fn unpack_keeps_each_vout_byte() {
    let mut b = [0u8; 8];
    b[0] = 1;
    b[5] = 0x03;
    b[6] = 0x02;
    b[7] = 0x01;
    let edge = InputEdge::unpack(b).unwrap();
    assert_eq!(edge.parent, Fk(1));
    assert_eq!(edge.vout, 0x01_02_03);
    assert_eq!(edge.pack().unwrap(), b);
}

#[test]
fn roundtrip_coinbase_and_parents_across_reopen() {
    let dir = TempDir::labeled("input-rt").unwrap();
    let t = Input::create(dir.path()).unwrap();
    t.append(&[
        vec![InputEdge::coinbase()],
        vec![edge(1, 0), edge(1, 3)],
        vec![],
    ])
    .unwrap();
    assert_eq!(t.n_in(Fk(1)).unwrap(), Some(1));
    assert_eq!(
        t.edges(Fk(1)).unwrap().unwrap(),
        vec![InputEdge::coinbase()]
    );
    assert_eq!(
        t.edges(Fk(2)).unwrap().unwrap(),
        vec![edge(1, 0), edge(1, 3)]
    );
    assert_eq!(t.n_in(Fk(3)).unwrap(), None);
    assert!(t.edges(Fk(3)).unwrap().is_none());
    drop(t);
    let t = Input::open(dir.path()).unwrap();
    assert_eq!(t.count(), 3);
    assert_eq!(
        t.edges(Fk(2)).unwrap().unwrap(),
        vec![edge(1, 0), edge(1, 3)]
    );
    t.truncate_to_count(1).unwrap();
    assert_eq!(t.count(), 1);
    assert!(matches!(t.edges(Fk(2)), Err(StoreError::NotFound)));
    assert_eq!(
        t.edges(Fk(1)).unwrap().unwrap(),
        vec![InputEdge::coinbase()]
    );
}

#[test]
fn window_checkpoint_serves_create_1025() {
    let dir = TempDir::labeled("input-win").unwrap();
    let t = Input::create(dir.path()).unwrap();
    let one = vec![edge(7, 1)];
    let batch = vec![one; 1025];
    t.append(&batch).unwrap();
    assert_eq!(t.edges(Fk(1)).unwrap().unwrap(), vec![edge(7, 1)]);
    assert_eq!(t.edges(Fk(1024)).unwrap().unwrap(), vec![edge(7, 1)]);
    assert_eq!(t.edges(Fk(1025)).unwrap().unwrap(), vec![edge(7, 1)]);
    drop(t);
    let t = Input::open(dir.path()).unwrap();
    assert_eq!(t.edges(Fk(1025)).unwrap().unwrap(), vec![edge(7, 1)]);
    assert_eq!(t.n_in(Fk(1025)).unwrap(), Some(1));
    assert_eq!(
        t.body_abs(1025).unwrap(),
        FILE_HEADER_LEN as u64 + 1024 * REC_LEN
    );
    t.truncate_to_count(1024).unwrap();
    assert_eq!(t.count(), 1024);
}

/// Neighborhood of `pending_sync` after an unsynced append.
#[cfg(debug_assertions)]
#[test]
fn input_pending_sync_after_append() {
    let dir = TempDir::labeled("input-pending").unwrap();
    let t = Input::create(dir.path()).unwrap();
    assert!(!t.pending_sync());
    t.append(&[vec![InputEdge::coinbase()]]).unwrap();
    assert!(t.pending_sync());
    t.flush().unwrap();
    assert!(!t.pending_sync());
}

#[test]
fn edges_span_bounds_and_mid_create() {
    let dir = TempDir::labeled("input-span-bounds").unwrap();
    let t = Input::create(dir.path()).unwrap();
    t.append(&[
        vec![edge(1, 0)],
        vec![edge(4, 1), edge(4, 2)],
        vec![edge(7, 3)],
    ])
    .unwrap();
    assert!(matches!(t.edges_span(0, 1), Err(StoreError::InvalidFk)));
    assert!(matches!(t.edges_span(3, 1), Err(StoreError::InvalidFk)));
    assert!(matches!(t.edges_span(1, 4), Err(StoreError::NotFound)));
    assert_eq!(
        t.edges_span(2, 2).unwrap(),
        vec![Some(vec![edge(4, 1), edge(4, 2)])]
    );
    assert_eq!(
        t.edges_span(1, 2).unwrap(),
        vec![Some(vec![edge(1, 0)]), Some(vec![edge(4, 1), edge(4, 2)]),]
    );
}

#[test]
fn input_append_reopen_reads_last_edges() {
    let dir = TempDir::labeled("input-reopen-last").unwrap();
    let t = Input::create(dir.path()).unwrap();
    let mut batch = Vec::with_capacity(1025);
    for i in 0..1024u32 {
        batch.push(vec![edge(1, i)]);
    }
    batch.push(vec![edge(9, 3), edge(9, 4)]);
    t.append(&batch).unwrap();
    drop(t);
    let t = Input::open(dir.path()).unwrap();
    assert_eq!(t.n_in(Fk(1025)).unwrap(), Some(2));
    assert_eq!(
        t.edges(Fk(1025)).unwrap().unwrap(),
        vec![edge(9, 3), edge(9, 4)]
    );
    assert_eq!(t.edges(Fk(1)).unwrap().unwrap(), vec![edge(1, 0)]);
}

/// Create 1025's body starts at the checkpoint open read from `input.off`.
#[test]
fn input_open_reads_the_checkpoint() {
    let dir = TempDir::labeled("input-checkpoint").unwrap();
    let t = Input::create(dir.path()).unwrap();
    let mut batch = vec![vec![edge(7, 1)]; 1024];
    batch.push(vec![edge(9, 3), edge(9, 4)]);
    t.append(&batch).unwrap();
    drop(t);
    let t = Input::open(dir.path()).unwrap();
    let cps = t.checkpoints.read().unwrap_or_else(|e| e.into_inner());
    assert_eq!(cps.as_slice(), &[FILE_HEADER_LEN as u64 + 1024 * REC_LEN]);
    drop(cps);
    assert_eq!(
        t.edges(Fk(1025)).unwrap().unwrap(),
        vec![edge(9, 3), edge(9, 4)]
    );
}

#[test]
fn new_store_creates_inputs_stems() {
    let (dir, _store) = rbitcoin_store::testutil::tiny_store_labeled("input-files");
    assert!(dir.path().join("input.loc").is_file());
    assert!(dir.path().join("input.off").is_file());
    assert!(dir.path().join("input.body").is_file());
}

#[test]
fn reopen_after_short_body_keeps_the_prefix_inputs() {
    let dir = TempDir::labeled("input-short-body").unwrap();
    let t = Input::create(dir.path()).unwrap();
    let mut batch = Vec::with_capacity(1025);
    for i in 0..1023u32 {
        batch.push(vec![edge(1, i)]);
    }
    // Create 1024 adds no body bytes. Create 1025's input is the tail a
    // second subtraction would take from create 1023.
    batch.push(vec![]);
    batch.push(vec![edge(9, 4)]);
    t.append(&batch).unwrap();
    let kept = t.edges(Fk(1023)).unwrap();
    let path = dir.path().to_path_buf();
    drop(t);

    let header = rbitcoin_store::file::FILE_HEADER_LEN as u64;
    write_hwm(&path.join("input.off"), header);
    write_hwm(&path.join("input.body"), header + 1023 * REC_LEN);
    let t = Input::open(&path).expect("a short body with a long locator opens");
    assert_eq!(t.count(), 1023);
    assert_eq!(t.body.logical_len(), header + 1023 * REC_LEN);
    assert_eq!(t.edges(Fk(1)).unwrap().unwrap(), vec![edge(1, 0)]);
    assert_eq!(t.edges(Fk(1023)).unwrap(), kept);
    drop(t);
    let t = Input::open(&path).unwrap();
    assert_eq!(t.count(), 1023);
    assert_eq!(t.edges(Fk(1023)).unwrap(), kept);
}

/// The checkpoint still names 1023 creates. The body header names 1000
/// inputs. Open keeps that covered count.
#[test]
fn open_keeps_a_body_short_of_the_checkpoint_prefix() {
    let dir = TempDir::labeled("input-short-of-prefix").unwrap();
    let t = Input::create(dir.path()).unwrap();
    let batch = vec![vec![edge(1, 0)]; 1050];
    t.append(&batch).unwrap();
    let path = dir.path().to_path_buf();
    drop(t);

    let header = rbitcoin_store::file::FILE_HEADER_LEN as u64;
    write_hwm(&path.join("input.off"), header);
    write_hwm(&path.join("input.body"), header + 1000 * REC_LEN);
    let t = Input::open(&path).expect("a short body under the checkpoint truncates");
    assert_eq!(t.count(), 1000);
    assert_eq!(t.edges(Fk(1000)).unwrap().unwrap(), vec![edge(1, 0)]);
    assert!(t.edges(Fk(1001)).is_err());
}

/// The locator header was shortened and the body was not. Open cuts the
/// body back to the prefix, so the next append is not shifted by the tail.
#[test]
fn long_body_reopen_cuts_back_to_the_locator_prefix() {
    let dir = TempDir::labeled("input-long-body").unwrap();
    let t = Input::create(dir.path()).unwrap();
    let batch: Vec<_> = (0..1024u32).map(|i| vec![edge(1, i)]).collect();
    t.append(&batch).unwrap();
    let path = dir.path().to_path_buf();
    drop(t);

    let header = rbitcoin_store::file::FILE_HEADER_LEN as u64;
    write_hwm(&path.join("input.loc"), header + 1023 * LOC_SLOT);
    let t = Input::open(&path).expect("a long body with a short locator opens");
    assert_eq!(t.count(), 1023);
    assert_eq!(t.body.logical_len(), header + 1023 * REC_LEN);
    assert_eq!(t.edges(Fk(1023)).unwrap().unwrap(), vec![edge(1, 1022)]);
    t.append(&[vec![edge(9, 4)]]).unwrap();
    assert_eq!(t.edges(Fk(1024)).unwrap().unwrap(), vec![edge(9, 4)]);
}

/// The locator still names every create. The body header names fewer
/// inputs. Open keeps the creates that header still covers.
#[test]
fn open_keeps_creates_a_short_body_header_still_names() {
    let dir = TempDir::labeled("input-short-body-truncates").unwrap();
    let t = Input::create(dir.path()).unwrap();
    let batch = vec![vec![edge(1, 0)]; 200];
    t.append(&batch).unwrap();
    let path = dir.path().to_path_buf();
    drop(t);

    let header = rbitcoin_store::file::FILE_HEADER_LEN as u64;
    write_hwm(&path.join("input.body"), header + 80 * REC_LEN);
    let t = Input::open(&path).expect("a short body header truncates the locator");
    assert_eq!(t.count(), 80);
    assert_eq!(t.edges(Fk(80)).unwrap().unwrap(), vec![edge(1, 0)]);
    assert!(t.edges(Fk(81)).is_err());
}

/// The locator and the checkpoint still name 1024 creates. The body header
/// names 100 inputs. Open cuts the locator to that prefix.
#[test]
fn open_cuts_the_locator_when_the_body_header_is_short() {
    let dir = TempDir::labeled("input-headers-agree-short-body").unwrap();
    let t = Input::create(dir.path()).unwrap();
    let batch = vec![vec![edge(1, 0)]; 1024];
    t.append(&batch).unwrap();
    let path = dir.path().to_path_buf();
    drop(t);

    let header = rbitcoin_store::file::FILE_HEADER_LEN as u64;
    write_hwm(&path.join("input.body"), header + 100 * REC_LEN);
    let t = Input::open(&path).expect("a short body header truncates the locator");
    assert_eq!(t.count(), 100);
    assert_eq!(t.edges(Fk(100)).unwrap().unwrap(), vec![edge(1, 0)]);
    assert!(t.edges(Fk(101)).is_err());
}

/// The locator was shortened inside a window, so the checkpoint did not
/// change. Open cuts the long body back before the next append.
#[test]
fn short_locator_in_one_window_cuts_the_long_body() {
    let dir = TempDir::labeled("input-same-window-long-body").unwrap();
    let t = Input::create(dir.path()).unwrap();
    let batch: Vec<_> = (0..80u32).map(|i| vec![edge(1, i)]).collect();
    t.append(&batch).unwrap();
    let path = dir.path().to_path_buf();
    drop(t);

    let header = rbitcoin_store::file::FILE_HEADER_LEN as u64;
    write_hwm(&path.join("input.loc"), header + 40 * LOC_SLOT);
    let t = Input::open(&path).expect("a long body with a short locator opens");
    assert_eq!(t.count(), 40);
    assert_eq!(t.body.logical_len(), header + 40 * REC_LEN);
    assert_eq!(t.edges(Fk(40)).unwrap().unwrap(), vec![edge(1, 39)]);
    t.append(&[vec![edge(9, 4)]]).unwrap();
    assert_eq!(t.edges(Fk(41)).unwrap().unwrap(), vec![edge(9, 4)]);
}

/// The body write runs out of space. The locator is unchanged, so reopen
/// keeps the prefix and the next append lands on it.
#[test]
fn append_body_enospc_reopens_at_the_prefix() {
    let dir = TempDir::labeled("input-body-enospc").unwrap();
    let t = Input::create(dir.path()).unwrap();
    let batch: Vec<_> = (0..10u32).map(|i| vec![edge(1, i)]).collect();
    t.append(&batch).unwrap();
    let body = t.body.io_handle();
    struct Disarm(rbitcoin_store::io_handle::IoHandle);
    impl Drop for Disarm {
        fn drop(&mut self) {
            rbitcoin_store::io_handle::disarm_pwrite(self.0);
        }
    }
    rbitcoin_store::io_handle::arm_short_pwrite(body);
    let disarm = Disarm(body);
    let more: Vec<_> = (0..5u32).map(|i| vec![edge(2, i)]).collect();
    let err = t.append(&more).expect_err("input.body disk full");
    assert!(matches!(err, StoreError::Io { .. }), "{err}");
    drop(disarm);
    assert_eq!(t.count(), 10);
    let path = dir.path().to_path_buf();
    drop(t);
    let t = Input::open(&path).expect("a failed body write reopens");
    assert_eq!(t.count(), 10);
    assert_eq!(t.edges(Fk(10)).unwrap().unwrap(), vec![edge(1, 9)]);
    t.append(&[vec![edge(9, 4)]]).unwrap();
    assert_eq!(t.edges(Fk(11)).unwrap().unwrap(), vec![edge(9, 4)]);
}

fn write_hwm(path: &std::path::Path, logical: u64) {
    use std::io::{Seek, SeekFrom, Write};
    let mut f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    f.seek(SeekFrom::Start(8)).unwrap();
    f.write_all(&logical.to_le_bytes()).unwrap();
}

#[test]
fn open_rejects_ragged_input_body() {
    let dir = TempDir::labeled("input-body-size").unwrap();
    let t = Input::create(dir.path()).unwrap();
    drop(t);
    let body = dir.path().join("input.body");
    write_hwm(&body, FILE_HEADER_LEN as u64 + 1);
    assert!(
        matches!(
            Input::open(dir.path()),
            Err(StoreError::Corrupt("invariant: input.body size"))
        ),
        "payload length that is not a multiple of REC_LEN"
    );
}

#[test]
fn append_rejects_n_in_past_u16() {
    let dir = TempDir::labeled("input-wide").unwrap();
    let t = Input::create(dir.path()).unwrap();
    let edges = vec![edge(1, 0); usize::from(u16::MAX) + 1];
    let err = t.append(&[edges]).unwrap_err();
    assert!(matches!(err, StoreError::Corrupt("input n_in")));
    assert_eq!(t.count(), 0);
}

/// Staged rows move only the RAM lengths: a reader sees them, and the
/// durable lengths stay put until `publish_staged` syncs the rows first.
/// Enough creates to cross a checkpoint window, so `input.off` is staged too.
#[test]
fn staged_rows_publish_only_after_their_sync() {
    let dir = TempDir::labeled("input-staged").unwrap();
    let t = Input::create(dir.path()).unwrap();
    t.append(&[vec![InputEdge::coinbase()]]).unwrap();
    let staged: Vec<Vec<InputEdge>> = (0..1100).map(|i| vec![edge(1, i)]).collect();
    t.append_staged(&staged).unwrap();
    assert_eq!(t.count(), 1101);
    assert_eq!(t.edges(Fk(1101)).unwrap().unwrap(), vec![edge(1, 1099)]);
    assert_eq!(
        Input::open(dir.path()).unwrap().count(),
        1,
        "nothing durable yet"
    );
    // Every file syncs before any length moves: a failed locator sync, the
    // last of the three, leaves every header on disk where it was. Read the
    // raw headers, since an open would cut a long body back to the locator.
    let header_len = |name: &str| {
        let raw = std::fs::read(dir.path().join(name)).unwrap();
        u64::from_le_bytes(raw[8..16].try_into().unwrap())
    };
    let durable: Vec<u64> = ["input.body", "input.off", "input.loc"]
        .iter()
        .map(|n| header_len(n))
        .collect();
    rbitcoin_store::io_handle::arm_fail_sync(t.loc.io_handle(), 1);
    assert!(t.publish_staged().is_err());
    for (name, want) in ["input.body", "input.off", "input.loc"]
        .iter()
        .zip(&durable)
    {
        assert_eq!(
            header_len(name),
            *want,
            "{name}: a length moved before its sync"
        );
    }
    assert_eq!(Input::open(dir.path()).unwrap().count(), 1);
    t.publish_staged().unwrap();
    let reopened = Input::open(dir.path()).unwrap();
    assert_eq!(reopened.count(), 1101);
    assert_eq!(
        reopened.edges(Fk(1101)).unwrap().unwrap(),
        vec![edge(1, 1099)]
    );
    assert_eq!(
        reopened.edges(Fk(1)).unwrap().unwrap(),
        vec![InputEdge::coinbase()]
    );
}

/// 2049 creates in one append: window 0 (ids 1..=1024) has one edge each,
/// window 1 and on two. A body offset summed from the wrong window's
/// locator then lands on the wrong record. The tests below cut this file
/// back and only read: a second append would rewrite bytes the first one
/// already logged.
fn two_window_rows() -> Vec<Vec<InputEdge>> {
    (0..2049u32)
        .map(|i| {
            if i < 1024 {
                vec![edge(1, i)]
            } else {
                vec![edge(5, i), edge(6, i)]
            }
        })
        .collect()
}

/// Kills `input.rs:169 replace > with ==` and `> with <` in
/// `Input::open_through`: the locator was cut back below a window whose
/// checkpoint already landed in `input.off`. Open must drop that checkpoint.
/// Also kills `input.rs:509` and `512 replace * with /` in `Input::body_abs`:
/// a create in window 1 reads that window's own locator slots.
#[test]
fn open_drops_checkpoints_past_a_short_locator() {
    let dir = TempDir::labeled("input-long-off").unwrap();
    let t = Input::create(dir.path()).unwrap();
    t.append(&two_window_rows()).unwrap();
    let header = FILE_HEADER_LEN as u64;
    assert_eq!(t.off.logical_len(), header + 16);
    let path = dir.path().to_path_buf();
    drop(t);

    write_hwm(&path.join("input.loc"), header + 1100 * LOC_SLOT);
    let t = Input::open(&path).expect("a long checkpoint file with a short locator opens");
    assert_eq!(t.count(), 1100);
    assert_eq!(
        t.off.logical_len(),
        header + 8,
        "only the checkpoint of window 0 is still named"
    );
    assert_eq!(t.edges(Fk(1024)).unwrap().unwrap(), vec![edge(1, 1023)]);
    assert_eq!(
        t.edges(Fk(1100)).unwrap().unwrap(),
        vec![edge(5, 1099), edge(6, 1099)]
    );
    drop(t);
    let t = Input::open(&path).unwrap();
    assert_eq!(t.count(), 1100);
    assert_eq!(t.off.logical_len(), header + 8);
    assert_eq!(
        t.edges(Fk(1025)).unwrap().unwrap(),
        vec![edge(5, 1024), edge(6, 1024)]
    );
    assert_eq!(
        t.edges(Fk(1100)).unwrap().unwrap(),
        vec![edge(5, 1099), edge(6, 1099)]
    );
}

/// Kills `input.rs:388 replace / with *` and `/ with %` in
/// `Input::truncate_to_count`: truncating back below a checkpoint window must
/// drop that window's checkpoint from `input.off` as well.
#[test]
fn truncate_drops_checkpoints_past_the_new_count() {
    let dir = TempDir::labeled("input-trunc-off").unwrap();
    let t = Input::create(dir.path()).unwrap();
    t.append(&two_window_rows()).unwrap();
    let header = FILE_HEADER_LEN as u64;
    assert_eq!(t.off.logical_len(), header + 16);
    t.truncate_to_count(1100).unwrap();
    assert_eq!(t.count(), 1100);
    assert_eq!(t.off.logical_len(), header + 8);
    assert_eq!(
        t.edges(Fk(1100)).unwrap().unwrap(),
        vec![edge(5, 1099), edge(6, 1099)]
    );
    let path = dir.path().to_path_buf();
    drop(t);
    let t = Input::open(&path).unwrap();
    assert_eq!(t.count(), 1100);
    assert_eq!(t.off.logical_len(), header + 8);
    assert_eq!(t.edges(Fk(1024)).unwrap().unwrap(), vec![edge(1, 1023)]);
    assert_eq!(
        t.edges(Fk(1100)).unwrap().unwrap(),
        vec![edge(5, 1099), edge(6, 1099)]
    );
}

#[test]
fn input_loc_and_off_use_tight_grow_policy() {
    let dir = TempDir::labeled("input-tight-loc").unwrap();
    let t = Input::create(dir.path()).unwrap();
    let four = 4 * 1024 * 1024u64;
    t.loc.ensure_capacity_grow(four).unwrap();
    t.off.ensure_capacity_grow(four).unwrap();
    let loc_len = std::fs::metadata(dir.path().join("input.loc"))
        .unwrap()
        .len();
    let off_len = std::fs::metadata(dir.path().join("input.off"))
        .unwrap()
        .len();
    assert_eq!(loc_len, four + (1 << 20));
    assert_eq!(off_len, four + (1 << 20));
    drop(t);

    let reopened = Input::open(dir.path()).unwrap();
    let need2 = loc_len + 1;
    reopened.loc.ensure_capacity_grow(need2).unwrap();
    reopened.off.ensure_capacity_grow(need2).unwrap();
    let loc_len2 = std::fs::metadata(dir.path().join("input.loc"))
        .unwrap()
        .len();
    let off_len2 = std::fs::metadata(dir.path().join("input.off"))
        .unwrap()
        .len();
    assert_eq!(loc_len2, need2 + (1 << 20));
    assert_eq!(off_len2, need2 + (1 << 20));
}
