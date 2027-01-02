use rbitcoin_store::bulk_io::*;
use rbitcoin_store::error::StoreError;
use rbitcoin_store::io_handle::IoHandle;

#[test]
fn unset_io_env_opens_a_session_except_on_darwin() {
    #[cfg(target_os = "macos")]
    assert!(!session_wanted(None), "Darwin defaults to libc pread");
    #[cfg(not(target_os = "macos"))]
    assert!(session_wanted(None));
    assert!(
        session_wanted(Some(IoToken::Pool)),
        "RBITCOIN_IO=pool still opens the pool session"
    );
    assert!(!session_wanted(Some(IoToken::Pread)));
}
use std::io::Write;

#[test]
fn unknown_io_token_takes_the_unset_default() {
    let unknown = parse_io_token_str("nonsense");
    assert_eq!(unknown, None);
    assert_eq!(session_kind_for(unknown), default_session_kind());
    assert_eq!(session_wanted(unknown), session_wanted(None));
}

/// `backend_name` is the engine the session probe built, or `pread` when no
/// session opened. With `RBITCOIN_IO` unset it is the OS default.
#[test]
fn backend_name_is_the_session_built_or_pread() {
    use rbitcoin_store::uring_session::UringSession;
    let live = backend_name();
    if io_uring_enabled() {
        let built = UringSession::try_open(32).expect("the probe opened one");
        assert_eq!(live, built.kind().name());
    } else {
        assert_eq!(live, "pread", "no session means libc pread");
    }
    if std::env::var_os("RBITCOIN_IO").is_some() {
        return;
    }
    #[cfg(target_os = "macos")]
    assert_eq!(live, "pread", "Darwin defaults to libc pread");
    #[cfg(target_os = "linux")]
    assert!(matches!(live, "io_uring" | "pread"), "{live}");
    #[cfg(windows)]
    assert!(matches!(live, "iocp" | "pool" | "pread"), "{live}");
}

fn dummy_handle() -> IoHandle {
    #[cfg(unix)]
    {
        IoHandle::from_raw_fd(0)
    }
    #[cfg(windows)]
    {
        IoHandle::from_raw_handle(0)
    }
}

#[test]
fn pwrite_batch_fail_unfilled_is_not_success() {
    let buf = [1u8; 4];
    let mut ops = [WriteOp {
        fd: dummy_handle(),
        offset: 0,
        buf: &buf,
        result: i32::MIN,
    }];
    assert!(!finish_pwrite_wave(&mut ops));
    assert_eq!(ops[0].result, -5);
    ops[0].result = 4;
    assert!(finish_pwrite_wave(&mut ops));
    ops[0].result = -1;
    assert!(
        !finish_pwrite_wave(&mut ops),
        "a negative result is a failed wave"
    );
    ops[0].result = 0;
    assert!(
        finish_pwrite_wave(&mut ops),
        "a completed nonempty write of zero bytes is not errno"
    );
    let mut empty = [WriteOp {
        fd: dummy_handle(),
        offset: 0,
        buf: &[],
        result: i32::MIN,
    }];
    assert!(!finish_pwrite_wave(&mut empty));
    assert_eq!(empty[0].result, i32::MIN);
}

/// Dense surface: empty ops, empty bufs, multi-worker fallback,
/// workers/io_uring helpers (without racing env with parallel tests for mode).
#[test]
fn bulk_io_edges_empty_serial_rmw_workers() {
    let _ = io_uring_enabled(); // may probe once
    let w = bulk_io_workers();
    assert!(w >= 1);
    if std::env::var_os("RBITCOIN_BULK_IO_WORKERS").is_none()
        && std::thread::available_parallelism()
            .map(|p| p.get())
            .unwrap_or(1)
            > 1
    {
        assert!(
            w >= 2,
            "workers follow available_parallelism on a multi-core host, got {w}"
        );
    }
    if session_wanted(parse_io_token())
        && rbitcoin_store::uring_session::UringSession::try_open(32).is_ok()
    {
        assert!(
            io_uring_enabled(),
            "a session that opens must latch the probe on"
        );
    }

    pread_batch(&mut []);
    pwrite_batch(&mut []);

    let dir = std::env::temp_dir().join(format!(
        "rbitcoin-bulk-edge-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("blob");
    let mut f = std::fs::File::create(&path).unwrap();
    let data: Vec<u8> = (0u8..=255).cycle().take(4096).collect();
    f.write_all(&data).unwrap();
    f.flush().unwrap();
    let f = std::fs::File::open(&path).unwrap();
    let fd = rbitcoin_store::io_handle::IoHandle::from_file(&f);

    let mut empty = [];
    let mut ops = [ReadOp {
        fd,
        offset: 0,
        buf: &mut empty[..],
        result: i32::MIN,
    }];
    pread_batch(&mut ops);
    assert_eq!(ops[0].result, 0);

    let mut mixed_empty = [];
    let mut mixed_got = [0u8; 8];
    {
        let mut mixed = [
            ReadOp {
                fd,
                offset: 0,
                buf: &mut mixed_empty[..],
                result: i32::MIN,
            },
            ReadOp {
                fd,
                offset: 16,
                buf: &mut mixed_got[..],
                result: i32::MIN,
            },
        ];
        pread_batch(&mut mixed);
        assert_eq!(mixed[0].result, 0);
        assert_eq!(mixed[1].result, 8);
    }
    assert_eq!(&mixed_got, &data[16..24]);

    let mut wops = [WriteOp {
        fd,
        offset: 0,
        buf: &[],
        result: i32::MIN,
    }];
    pwrite_batch(&mut wops);
    assert_eq!(wops[0].result, 0);

    // Fallback over many preads
    let mut bufs: Vec<[u8; 64]> = vec![[0u8; 64]; 16];
    let mut read_ops: Vec<ReadOp<'_>> = Vec::new();
    for (i, b) in bufs.iter_mut().enumerate() {
        read_ops.push(ReadOp {
            fd,
            offset: (i * 64) as u64,
            buf: b.as_mut_slice(),
            result: i32::MIN,
        });
    }
    pread_batch_fallback(&mut read_ops);
    for op in &read_ops {
        assert_eq!(op.result, 64, "result={}", op.result);
    }
    assert_eq!(&bufs[0][..], &data[0..64]);

    let mut past = [0u8; 16];
    let mut ro = ReadOp {
        fd,
        offset: 10_000,
        buf: &mut past,
        result: i32::MIN,
    };
    pread_one(&mut ro);
    assert_eq!(ro.result, 0);
}

/// A short first pread then EOF uses `offset + got` for the second syscall.
/// A bad fd is negated errno (`n < 0`), not a zero-length success.
#[test]
fn pread_one_short_then_eof_and_bad_fd() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("bulk-short").unwrap();

    let short = dir.join("short");
    {
        let mut sf = std::fs::File::create(&short).unwrap();
        sf.write_all(&[1, 2, 3, 4, 5, 6, 7, 8]).unwrap();
        sf.flush().unwrap();
    }
    let sf = std::fs::File::open(&short).unwrap();
    let sfd = rbitcoin_store::io_handle::IoHandle::from_file(&sf);
    let mut span0 = [0xFFu8; 16];
    let mut r0 = ReadOp {
        fd: sfd,
        offset: 0,
        buf: &mut span0,
        result: i32::MIN,
    };
    pread_one(&mut r0);
    assert_eq!(r0.result, 8, "offset 0 then EOF must not reread the file");
    assert_eq!(&span0[..8], &[1, 2, 3, 4, 5, 6, 7, 8]);

    let mid = dir.join("mid");
    {
        let mut mf = std::fs::File::create(&mid).unwrap();
        let bytes: Vec<u8> = (0u8..18).collect();
        mf.write_all(&bytes).unwrap();
        mf.flush().unwrap();
    }
    let mf = std::fs::File::open(&mid).unwrap();
    let mfd = rbitcoin_store::io_handle::IoHandle::from_file(&mf);
    let mut span1 = [0xFFu8; 16];
    let mut r1 = ReadOp {
        fd: mfd,
        offset: 10,
        buf: &mut span1,
        result: i32::MIN,
    };
    pread_one(&mut r1);
    assert_eq!(
        r1.result, 8,
        "offset 10 then EOF must not rewind into the file"
    );
    assert_eq!(&span1[..8], &[10, 11, 12, 13, 14, 15, 16, 17]);

    // A signal interrupts neither transfer.
    #[cfg(all(unix, debug_assertions))]
    {
        let mut rw = std::fs::OpenOptions::new();
        rw.read(true).write(true).create_new(true);
        let both = rw.open(dir.join("signal")).unwrap();
        let h = IoHandle::from_file(&both);
        let _disarm = rbitcoin_store::io_handle::FaultGuard::handle(h);
        rbitcoin_store::io_handle::arm_eintr(h, 2);
        assert_eq!(h.pwrite(0, b"signal"), 6);
        rbitcoin_store::io_handle::arm_eintr(h, 2);
        let mut back = [0u8; 6];
        assert_eq!(h.pread(0, &mut back), 6);
        assert_eq!(&back, b"signal");
    }

    #[cfg(unix)]
    {
        let bad = IoHandle::from_raw_fd(-1);
        let mut bbuf = [0u8; 4];
        let mut bad_read = ReadOp {
            fd: bad,
            offset: 0,
            buf: &mut bbuf,
            result: i32::MIN,
        };
        pread_one(&mut bad_read);
        assert!(
            bad_read.result < 0,
            "pread on a closed fd is negated errno, got {}",
            bad_read.result
        );
        let payload = [1u8, 2, 3, 4];
        let mut bad_write = WriteOp {
            fd: bad,
            offset: 0,
            buf: &payload,
            result: i32::MIN,
        };
        pwrite_one(&mut bad_write);
        assert!(
            bad_write.result < 0,
            "pwrite on a closed fd is negated errno, got {}",
            bad_write.result
        );
        let n = bad.pread(0, &mut bbuf);
        assert!(n < 0, "IoHandle::pread on fd -1 is negated errno, got {n}");
        let n = bad.pwrite(0, &payload);
        assert!(n < 0, "IoHandle::pwrite on fd -1 is negated errno, got {n}");
    }
}

#[test]
fn pread_batch_roundtrip_tmpfile() {
    let dir = std::env::temp_dir().join(format!(
        "rbitcoin-uring-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("blob");
    let mut f = std::fs::File::create(&path).unwrap();
    let data: Vec<u8> = (0u8..200).collect();
    f.write_all(&data).unwrap();
    f.flush().unwrap();
    let f = std::fs::File::open(&path).unwrap();
    let fd = rbitcoin_store::io_handle::IoHandle::from_file(&f);

    let mut b0 = [0u8; 50];
    let mut b1 = [0u8; 50];
    let mut b2 = [0u8; 50];
    {
        let mut ops = [
            ReadOp {
                fd,
                offset: 0,
                buf: &mut b0[..],
                result: i32::MIN,
            },
            ReadOp {
                fd,
                offset: 50,
                buf: &mut b1[..],
                result: i32::MIN,
            },
            ReadOp {
                fd,
                offset: 100,
                buf: &mut b2[..],
                result: i32::MIN,
            },
        ];
        pread_batch(&mut ops);
        for op in &ops {
            assert!(op.result >= 50, "result={}", op.result);
        }
    }
    assert_eq!(&b0[..], &data[0..50]);
    assert_eq!(&b1[..], &data[50..100]);
    assert_eq!(&b2[..], &data[100..150]);

    // Many small reads (stress completion mapping).
    let mut bufs: Vec<[u8; 1]> = (0..120).map(|_| [0u8; 1]).collect();
    {
        let mut slices: Vec<&mut [u8]> = bufs.iter_mut().map(|b| &mut b[..]).collect();
        let mut ops: Vec<ReadOp<'_>> = Vec::new();
        for (i, sl) in slices.iter_mut().enumerate() {
            ops.push(ReadOp {
                fd,
                offset: i as u64,
                buf: sl,
                result: i32::MIN,
            });
        }
        pread_batch(&mut ops);
        for (i, op) in ops.iter().enumerate() {
            assert_eq!(op.result, 1, "i={i}");
        }
    }
    for (i, b) in bufs.iter().enumerate() {
        assert_eq!(b[0], data[i], "i={i}");
    }
}

#[test]
fn pread_batch_on_pool_session() {
    let dir = std::env::temp_dir().join(format!(
        "rbitcoin-pread-pool-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("blob");
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(b"pool-session-bytes!!").unwrap();
    f.flush().unwrap();
    let f = std::fs::File::open(&path).unwrap();
    let fd = rbitcoin_store::io_handle::IoHandle::from_file(&f);
    // Held-session path (head-resolve ID / idx) on an explicit pool open.
    let mut sess = rbitcoin_store::uring_session::UringSession::try_open_kind(
        rbitcoin_store::uring_session::SessionKind::Pool,
        32,
    )
    .expect("held pool");
    let mut b2 = [0u8; 4];
    let mut ops2 = [ReadOp {
        fd,
        offset: 5,
        buf: &mut b2[..],
        result: i32::MIN,
    }];
    assert!(
        pread_batch_on_ctx(&mut rbitcoin_store::IoCtx::held(&mut sess), &mut ops2)
            .expect("held pool pread"),
        "pread_batch_on_ctx(held) must succeed on pool (not a linux-only stub)"
    );
    assert_eq!(ops2[0].result, 4);
    assert_eq!(&b2, b"sess");
    sess.drain_all().unwrap();
}

/// A sync batch that fails after it submitted reports every sync it did not
/// hear back from as failed, not done (0) and not left to the caller
/// (`i32::MIN`). A sequential retry would run on the same file description,
/// which may already have taken the writeback error, and return 0.
///
/// A stray CQE fails the batch's first harvest (`harvest_ready` Err).
#[test]
fn sync_batch_that_fails_after_submit_fails_its_syncs() {
    use rbitcoin_store::uring_session::{SessionKind, UringSession};
    let dir = rbitcoin_store::testutil::fresh_path("sync-batch-fails");
    std::fs::create_dir_all(&dir).unwrap();
    let a = std::fs::File::create(dir.join("a")).unwrap();
    let b = std::fs::File::create(dir.join("b")).unwrap();
    let (ha, hb) = (IoHandle::from_file(&a), IoHandle::from_file(&b));
    let mut sess = UringSession::try_open_kind(SessionKind::Pool, 32).expect("pool");
    // Land a CQE the batch never pushed: complete a pread, then forget its id.
    let mut stray = [0u8; 1];
    // SAFETY: the spin below waits for the CQE, so `stray` outlives the op.
    unsafe { sess.push_pread(ha, 0, &mut stray, 7) }.expect("push stray");
    sess.submit().expect("submit stray");
    while sess.pool_inflight() != 0 {
        std::thread::yield_now();
    }
    sess.pending.expect_cqe(7).expect("forget stray");
    let res = sync_data_batch_on_session(&mut sess, &[ha, hb])
        .expect("a batch that submitted its syncs fell back to a retry");
    assert!(sess.is_poisoned());
    for r in res {
        assert!(r < 0 && r != i32::MIN, "a submitted sync came back {r}");
    }
    drop((a, b));
}

/// Only a submitted sync can have taken the writeback error. One the batch
/// never pushed is left for the caller's one-at-a-time sync (`i32::MIN`),
/// so a failed push does not latch the store without an IO error.
#[test]
fn abandoned_sync_batch_fails_only_what_it_submitted() {
    let m = i32::MIN;
    assert_eq!(
        abandoned_sync_results(vec![0, -5, m, m, m], 3),
        vec![0, -5, -5, m, m]
    );
}

#[test]
fn held_pread_errno_on_live_ring_is_ok_true() {
    let dir = std::env::temp_dir().join(format!(
        "rbitcoin-held-errno-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("blob");
    {
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(b"abcd").unwrap();
        f.flush().unwrap();
    }
    let ro = std::fs::File::open(&path).unwrap();
    let wo = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    let fd_ok = rbitcoin_store::io_handle::IoHandle::from_file(&ro);
    let fd_bad = rbitcoin_store::io_handle::IoHandle::from_file(&wo);
    let mut sess = rbitcoin_store::uring_session::UringSession::try_open(32).unwrap_or_else(|_| {
        rbitcoin_store::uring_session::UringSession::try_open_kind(
            rbitcoin_store::uring_session::SessionKind::Pool,
            32,
        )
        .expect("pool")
    });
    let mut good = [0u8; 4];
    let mut bad = [0u8; 4];
    let (used, r0, r1) = {
        let mut ops = [
            ReadOp {
                fd: fd_ok,
                offset: 0,
                buf: &mut good[..],
                result: i32::MIN,
            },
            ReadOp {
                fd: fd_bad,
                offset: 0,
                buf: &mut bad[..],
                result: i32::MIN,
            },
        ];
        let used = pread_batch_on_ctx(&mut rbitcoin_store::IoCtx::held(&mut sess), &mut ops)
            .expect("per-op errno on a live ring is not session death");
        (used, ops[0].result, ops[1].result)
    };
    assert!(used);
    assert!(
        !sess.is_poisoned(),
        "write-only pread errno must not poison"
    );
    assert_eq!(r0, 4);
    assert_eq!(&good, b"abcd");
    assert!(r1 < 0, "write-only pread must be errno, got {r1}");
    sess.drain_all().unwrap();
}

#[test]
fn held_pread_poison_stays_fail_closed() {
    let dir = std::env::temp_dir().join(format!(
        "rbitcoin-held-poison-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("blob");
    {
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(b"abcd").unwrap();
        f.flush().unwrap();
    }
    let f = std::fs::File::open(&path).unwrap();
    let fd = rbitcoin_store::io_handle::IoHandle::from_file(&f);
    let mut sess = rbitcoin_store::uring_session::UringSession::try_open(32).unwrap_or_else(|_| {
        rbitcoin_store::uring_session::UringSession::try_open_kind(
            rbitcoin_store::uring_session::SessionKind::Pool,
            32,
        )
        .expect("pool")
    });
    sess.poison();
    let mut b = [0u8; 4];
    let mut ops = [ReadOp {
        fd,
        offset: 0,
        buf: &mut b[..],
        result: i32::MIN,
    }];
    match pread_batch_on_ctx(&mut rbitcoin_store::IoCtx::held(&mut sess), &mut ops) {
        Err(StoreError::Corrupt(m)) => {
            assert!(m.contains("io_uring"), "{m}");
            assert!(m.contains("poisoned"), "{m}");
        }
        other => panic!("poisoned held pread must stay fail-closed, got {other:?}"),
    }
    assert_eq!(b, [0u8; 4], "must not libc-complete on a poisoned ring");
}

#[test]
fn live_held_pread_batch_fail_is_not_recover_abort() {
    match held_pread_after_inner(false, false) {
        Ok(true) => {}
        other => panic!(
            "empty CQ / submit fail on a live ring must libc-complete (Ok(true)), got {other:?}"
        ),
    }
    match held_pread_after_inner(false, true) {
        Err(e) if e.is_uring_session_fault() => {}
        other => panic!("poisoned ring must stay fail-closed, got {other:?}"),
    }
    assert!(held_pread_after_inner(true, false).unwrap());
}

#[test]
fn empty_cq_after_wait_is_retry_not_batch_fail() {
    assert_eq!(empty_harvest_next(true), EmptyHarvest::Retry);
    assert_eq!(empty_harvest_next(false), EmptyHarvest::Fail);
}

#[test]
fn pread_batch_fallback_matches() {
    let dir = std::env::temp_dir().join(format!(
        "rbitcoin-pread-fb-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("blob");
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(b"hello-fallback-path!!").unwrap();
    f.flush().unwrap();
    let f = std::fs::File::open(&path).unwrap();
    let fd = rbitcoin_store::io_handle::IoHandle::from_file(&f);
    let mut b = [0u8; 5];
    {
        let mut ops = [ReadOp {
            fd,
            offset: 0,
            buf: &mut b[..],
            result: i32::MIN,
        }];
        pread_batch_fallback(&mut ops);
    }
    assert_eq!(&b, b"hello");
}

/// The fallback starts no thread for a batch it finishes within its inline
/// time, for one worker, or for fewer than eight unread ops. Once the time is
/// up the workers take the rest. Every op gets its own bytes and result.
#[test]
fn pread_fallback_starts_workers_only_for_a_slow_batch() {
    use std::time::Duration;
    let dir = rbitcoin_store::testutil::TempDir::labeled("pread-spread").unwrap();
    let path = dir.path().join("blob");
    let data: Vec<u8> = (0..41u8).flat_map(|i| [i; 16]).collect();
    std::fs::write(&path, &data).unwrap();
    let f = std::fs::File::open(&path).unwrap();
    let fd = rbitcoin_store::io_handle::IoHandle::from_file(&f);
    for (n, workers, inline, threads) in [
        (41usize, 4usize, Duration::MAX, 0usize),
        (41, 1, Duration::ZERO, 0),
        (8, 4, Duration::ZERO, 0),
        (9, 4, Duration::ZERO, 4),
        (9, 16, Duration::ZERO, 8),
        (41, 4, Duration::ZERO, 4),
        (0, 4, Duration::ZERO, 0),
    ] {
        let mut bufs = vec![[0xffu8; 16]; n];
        let mut ops: Vec<ReadOp<'_>> = bufs
            .iter_mut()
            .enumerate()
            .map(|(i, buf)| ReadOp {
                fd,
                // The last op of the longest batch reads past the end.
                offset: if i == 40 {
                    data.len() as u64
                } else {
                    i as u64 * 16
                },
                buf,
                result: i32::MIN,
            })
            .collect();
        let case = format!("{n} ops, {workers} workers, {inline:?} inline");
        assert_eq!(
            pread_batch_spread(&mut ops, workers, inline),
            threads,
            "{case}"
        );
        let results: Vec<i32> = ops.iter().map(|op| op.result).collect();
        for i in 0..n {
            let want = if i == 40 { (0, 0xff) } else { (16, i as u8) };
            assert_eq!(
                (results[i], bufs[i]),
                (want.0, [want.1; 16]),
                "{case}: op {i}"
            );
        }
    }
}

#[test]
fn pwrite_batch_roundtrip_tmpfile() {
    let dir = std::env::temp_dir().join(format!(
        "rbitcoin-pwrite-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("blob");
    {
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        f.set_len(300).unwrap();
    }
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let fd = rbitcoin_store::io_handle::IoHandle::from_file(&f);
    let d0 = [1u8; 50];
    let d1 = [2u8; 50];
    let d2 = [3u8; 50];
    let mut ops = [
        WriteOp {
            fd,
            offset: 0,
            buf: &d0[..],
            result: i32::MIN,
        },
        WriteOp {
            fd,
            offset: 50,
            buf: &d1[..],
            result: i32::MIN,
        },
        WriteOp {
            fd,
            offset: 100,
            buf: &d2[..],
            result: i32::MIN,
        },
    ];
    pwrite_batch(&mut ops);
    for op in &ops {
        assert!(op.result >= 50, "result={}", op.result);
    }
    let empty_w = [];
    let d3 = [9u8; 8];
    {
        let mut mixed = [
            WriteOp {
                fd,
                offset: 0,
                buf: &empty_w[..],
                result: i32::MIN,
            },
            WriteOp {
                fd,
                offset: 200,
                buf: &d3[..],
                result: i32::MIN,
            },
        ];
        pwrite_batch(&mut mixed);
        assert_eq!(mixed[0].result, 0);
        assert_eq!(mixed[1].result, 8);
    }
    let mut got = vec![0u8; 150];
    let n = fd.pread(0, &mut got);
    assert_eq!(n, 150);
    assert_eq!(&got[0..50], &d0[..]);
    assert_eq!(&got[50..100], &d1[..]);
    assert_eq!(&got[100..150], &d2[..]);
    let mut tail = [0u8; 8];
    assert_eq!(fd.pread(200, &mut tail), 8);
    assert_eq!(&tail, &d3[..]);
}

/// Multiple sequential waves on one thread reuse the TL ring and match
/// libc pread for identical ranges (batch identity under reuse).
#[test]
fn pread_batch_thread_local_reuse_matches_fallback() {
    let dir = std::env::temp_dir().join(format!(
        "rbitcoin-uring-tl-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("blob");
    let data: Vec<u8> = (0u16..512).map(|i| (i % 251) as u8).collect();
    {
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(&data).unwrap();
        f.flush().unwrap();
    }
    let f = std::fs::File::open(&path).unwrap();
    let fd = rbitcoin_store::io_handle::IoHandle::from_file(&f);

    // Three waves — first opens TL ring; later waves must reuse it correctly.
    for wave in 0..3u64 {
        let base = (wave * 64) as usize;
        let mut b0 = [0u8; 32];
        let mut b1 = [0u8; 32];
        {
            let mut ops = [
                ReadOp {
                    fd,
                    offset: base as u64,
                    buf: &mut b0[..],
                    result: i32::MIN,
                },
                ReadOp {
                    fd,
                    offset: (base + 32) as u64,
                    buf: &mut b1[..],
                    result: i32::MIN,
                },
            ];
            pread_batch(&mut ops);
            assert_eq!(ops[0].result, 32, "wave={wave}");
            assert_eq!(ops[1].result, 32, "wave={wave}");
        }
        assert_eq!(&b0[..], &data[base..base + 32], "wave={wave}");
        assert_eq!(&b1[..], &data[base + 32..base + 64], "wave={wave}");

        // Fallback path must agree (same bytes, independent of ring).
        let mut c0 = [0u8; 32];
        let mut c1 = [0u8; 32];
        let mut fops = [
            ReadOp {
                fd,
                offset: base as u64,
                buf: &mut c0[..],
                result: i32::MIN,
            },
            ReadOp {
                fd,
                offset: (base + 32) as u64,
                buf: &mut c1[..],
                result: i32::MIN,
            },
        ];
        pread_batch_fallback(&mut fops);
        assert_eq!(&c0[..], &b0[..]);
        assert_eq!(&c1[..], &b1[..]);
    }
}

/// Forces multi-fill of the ring (N > RING_ENTRIES) and checks every byte —
/// exercises pipelined refill, not just a single wave.
#[test]
fn pread_batch_pipeline_over_ring_depth() {
    const N: usize = 200;
    assert!(N > RING_ENTRIES as usize);

    let dir = std::env::temp_dir().join(format!(
        "rbitcoin-uring-pipe-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("blob");
    let data: Vec<u8> = (0..N).map(|i| (i % 251) as u8).collect();
    {
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(&data).unwrap();
        f.flush().unwrap();
    }
    let f = std::fs::File::open(&path).unwrap();
    let fd = rbitcoin_store::io_handle::IoHandle::from_file(&f);

    let mut bufs: Vec<[u8; 1]> = (0..N).map(|_| [0u8; 1]).collect();
    {
        let mut slices: Vec<&mut [u8]> = bufs.iter_mut().map(|b| &mut b[..]).collect();
        let mut ops: Vec<ReadOp<'_>> = Vec::with_capacity(N);
        for (i, sl) in slices.iter_mut().enumerate() {
            ops.push(ReadOp {
                fd,
                offset: i as u64,
                buf: sl,
                result: i32::MIN,
            });
        }
        pread_batch(&mut ops);
        for (i, op) in ops.iter().enumerate() {
            assert_eq!(op.result, 1, "i={i} result={}", op.result);
        }
    }
    for (i, b) in bufs.iter().enumerate() {
        assert_eq!(b[0], data[i], "i={i}");
    }

    // Empty buffer interleaved — must not be submitted; index mapping intact.
    let mut b0 = [0u8; 1];
    let mut empty: [u8; 0] = [];
    let mut b1 = [0u8; 1];
    {
        let mut ops2 = [
            ReadOp {
                fd,
                offset: 0,
                buf: &mut b0[..],
                result: i32::MIN,
            },
            ReadOp {
                fd,
                offset: 0,
                buf: &mut empty[..],
                result: i32::MIN,
            },
            ReadOp {
                fd,
                offset: 1,
                buf: &mut b1[..],
                result: i32::MIN,
            },
        ];
        pread_batch(&mut ops2);
        assert_eq!(ops2[0].result, 1);
        assert_eq!(ops2[1].result, 0);
        assert_eq!(ops2[2].result, 1);
    }
    assert_eq!(b0[0], data[0]);
    assert_eq!(b1[0], data[1]);
}

/// Poisoned session `begin_batch` is batch-false, not process `URING_MODE=2`.
#[test]
fn poisoned_session_batch_false_does_not_disable_uring() {
    if !io_uring_enabled() {
        return;
    }
    let mut session = rbitcoin_store::uring_session::UringSession::try_open(32).expect("session");
    session.poison();
    let dir = std::env::temp_dir().join(format!(
        "rbitcoin-mid-wave-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("blob");
    {
        let f = std::fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        f.set_len(8).unwrap();
    }
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let fd = rbitcoin_store::io_handle::IoHandle::from_file(&f);
    let payload = [0xABu8; 4];
    let mut ops = [WriteOp {
        fd,
        offset: 0,
        buf: &payload[..],
        result: i32::MIN,
    }];
    assert!(
        !pwrite_batch_on_session(&mut session, &mut ops, 1),
        "poisoned begin_batch must be batch-false"
    );
    assert!(
        io_uring_enabled(),
        "mid-wave session false must not store URING_MODE=2"
    );
    pwrite_batch_fallback(&mut ops);
    assert_eq!(ops[0].result, 4);
    let mut got = [0u8; 4];
    assert_eq!(fd.pread(0, &mut got), 4);
    assert_eq!(got, payload);
}

/// A live session stores each completion on its own slot, and one pwrite
/// lands at the offset the op named. Stopping before the harvest, dropping
/// an empty read, or writing at offset zero would not.
#[test]
fn session_batch_keeps_each_op_on_its_slot() {
    if !io_uring_enabled() {
        return;
    }
    let dir = std::env::temp_dir().join(format!(
        "rbitcoin-bulk-slot-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("blob");
    {
        let f = std::fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        f.set_len(64).unwrap();
    }
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let fd = rbitcoin_store::io_handle::IoHandle::from_file(&f);
    let left = [0x11u8; 16];
    let right = [0x22u8; 16];
    let kept = with_bulk_session(|session| {
        let mut ops = [
            WriteOp {
                fd,
                offset: 0,
                buf: &left,
                result: i32::MIN,
            },
            WriteOp {
                fd,
                offset: 16,
                buf: &right,
                result: i32::MIN,
            },
        ];
        let wrote = pwrite_batch_on_session(session, &mut ops, 2);
        if !wrote || ops[0].result != 16 || ops[1].result != 16 {
            return false;
        }
        let mut empty = [0u8; 0];
        let mut g0 = [0u8; 16];
        let mut g1 = [0u8; 16];
        let mut reads = [
            ReadOp {
                fd,
                offset: 0,
                buf: &mut empty[..],
                result: i32::MIN,
            },
            ReadOp {
                fd,
                offset: 0,
                buf: &mut g0,
                result: i32::MIN,
            },
            ReadOp {
                fd,
                offset: 16,
                buf: &mut g1,
                result: i32::MIN,
            },
        ];
        let read = pread_batch_on_session_inner(session, &mut reads, 2);
        read && reads[0].result == i32::MIN
            && reads[1].result == 16
            && reads[2].result == 16
            && g0 == left
            && g1 == right
    });
    assert_eq!(kept, Some(true), "session batch must keep each op");

    let tail = [0x33u8; 8];
    let mut one = WriteOp {
        fd,
        offset: 48,
        buf: &tail,
        result: i32::MIN,
    };
    pwrite_one(&mut one);
    assert_eq!(one.result, 8, "one pwrite reports the bytes it stored");
    let mut got = [0u8; 8];
    assert_eq!(fd.pread(48, &mut got), 8);
    assert_eq!(got, tail, "the pwrite must use the op offset");
}
