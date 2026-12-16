#![cfg(windows)]
use rbitcoin_store::io_handle::IoHandle;
use rbitcoin_store::io_session_iocp::*;
use std::os::windows::fs::OpenOptionsExt;
use std::path::Path;

const FILE_FLAG_OVERLAPPED: u32 = 0x4000_0000;

fn tmp(tag: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "rbitcoin-iocp-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ))
}

fn open_overlapped(path: &Path) -> std::fs::File {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags(FILE_FLAG_OVERLAPPED)
        .open(path)
        .expect("overlapped tmp")
}

/// Closing overlapped files leaves their HANDLE values in the bind set.
/// The next open gets one of those values for a new file. That file must be
/// bound again, or its read never posts a completion.
#[test]
fn recycled_handle_pread_completes() {
    // Fill the low free slots, bind each file, then close them. The next
    // CreateFile gets one of those values (a lower hole would already have
    // been consumed). That value is in the bind set and names a new file.
    let mut eng = IocpEngine::open(8).unwrap();
    let mut held = Vec::new();
    let mut bound = Vec::new();
    for i in 0..64 {
        let p = tmp(&format!("recycle-fill-{i}"));
        let f = open_overlapped(&p);
        let h = IoHandle::from_file(&f);
        eng.associate(h).unwrap();
        bound.push(h.as_raw_handle());
        held.push((p, f));
    }
    for (p, f) in held {
        drop(f);
        let _ = std::fs::remove_file(&p);
    }

    let path = tmp("recycle-reused");
    let f = open_overlapped(&path);
    let h = IoHandle::from_file(&f);
    assert!(
        bound.contains(&h.as_raw_handle()),
        "file HANDLE {:?} was not one of the closed values {bound:?}",
        h.as_raw_handle()
    );
    assert!(h.pwrite(0, b"hello") > 0);
    let mut buf = [0u8; 5];
    eng.push_pread(h, 0, &mut buf, 7).unwrap();
    assert!(
        eng.wait_one_cqe_timeout(2000),
        "recycled HANDLE was not rebound; the completion never arrived"
    );
    assert_eq!(eng.harvest_ready(), vec![(7, 5)]);
    assert_eq!(&buf, b"hello");
    drop(f);
    let _ = std::fs::remove_file(&path);
}

#[test]
fn associate_twice_same_port_ok() {
    let path = tmp("twice");
    let f = open_overlapped(&path);
    let h = IoHandle::from_file(&f);
    assert!(h.pwrite(0, b"ab") > 0);
    let mut eng = IocpEngine::open(8).unwrap();
    eng.associate(h).unwrap();
    eng.associate(h).unwrap();
    drop(f);
    let _ = std::fs::remove_file(&path);
}

#[test]
fn associate_non_overlapped_is_error() {
    let path = tmp("sync");
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)
        .expect("sync tmp");
    let h = IoHandle::from_file(&f);
    let mut eng = IocpEngine::open(8).unwrap();
    let err = eng.associate(h).unwrap_err();
    let s = err.to_string();
    assert!(
        s.contains("FILE_FLAG_OVERLAPPED"),
        "expected overlapped hint, got {s}"
    );
    drop(f);
    let _ = std::fs::remove_file(&path);
}

#[test]
fn positional_pread_on_associated_handle_skips_completion_port() {
    let path = tmp("xfer-skip");
    let f = open_overlapped(&path);
    let h = IoHandle::from_file(&f);
    assert!(h.pwrite(0, b"hello") > 0);
    let mut eng = IocpEngine::open(8).unwrap();
    eng.associate(h).unwrap();
    let mut buf = [0u8; 5];
    assert_eq!(h.pread(0, &mut buf), 5);
    assert_eq!(&buf, b"hello");
    let extra = eng.harvest_ready();
    assert!(
        extra.is_empty(),
        "positional xfer must not post OVERLAPPED to IOCP (harvest would Box::from_raw a stack frame): {extra:?}"
    );
    drop(f);
    let _ = std::fs::remove_file(&path);
}

#[test]
fn two_threads_bulk_pread_same_handle_completes() {
    use rbitcoin_store::bulk_io::{pread_batch, ReadOp};
    use std::sync::atomic::{AtomicU32, Ordering};

    let path = tmp("two-thread-pread");
    let f = open_overlapped(&path);
    let h = IoHandle::from_file(&f);
    assert!(h.pwrite(0, b"hello") > 0);
    let done = AtomicU32::new(0);
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                let mut buf = [0u8; 5];
                let mut ops = [ReadOp {
                    fd: h,
                    offset: 0,
                    buf: &mut buf,
                    result: i32::MIN,
                }];
                pread_batch(&mut ops);
                assert!(
                    ops[0].result >= 5,
                    "bulk pread must complete (not drain-hang) result={}",
                    ops[0].result
                );
                assert_eq!(&buf, b"hello");
                done.fetch_add(1, Ordering::Relaxed);
            });
        }
    });
    assert_eq!(done.load(Ordering::Relaxed), 2);
    drop(f);
    let _ = std::fs::remove_file(&path);
}

/// Growing `with_thread_local` `min_entries` (for example `bulk_io` 128 then
/// `index_build_uring` 256 on the same thread) must keep the same IOCP port.
/// Reopening the port leaves previously associated handles bound to the closed
/// port (`ERROR_INVALID_PARAMETER`).
#[test]
fn with_thread_local_growing_entries_keeps_iocp_port_and_handle() {
    use rbitcoin_store::bulk_io::{io_uring_enabled, resolved_session_kind};
    use rbitcoin_store::uring_session::{pack_ud, with_thread_local, SessionKind, KIND_BULK_PREAD};

    if !io_uring_enabled() {
        return;
    }
    if resolved_session_kind() != SessionKind::Iocp {
        return;
    }

    let path = tmp("grow-entries-iocp");
    let f = open_overlapped(&path);
    assert!(IoHandle::from_file(&f).pwrite(0, b"hello") > 0);
    std::thread::spawn(move || {
        let h = IoHandle::from_file(&f);
        let mut buf1 = [0u8; 5];
        with_thread_local(128, |s| {
            assert_eq!(s.kind(), SessionKind::Iocp);
            assert_eq!(s.entries(), 128);
            s.begin_batch().expect("begin 128");
            let ud = pack_ud(KIND_BULK_PREAD, s.epoch(), 0);
            // SAFETY: `buf1` lives through `drain_all` below.
            unsafe { s.push_pread(h, 0, &mut buf1, ud) }.expect("pread 128");
            s.submit().expect("submit 128");
            s.drain_all().expect("drain 128");
        })
        .expect("tls 128");
        assert_eq!(&buf1, b"hello");

        let mut buf2 = [0u8; 5];
        with_thread_local(256, |s| {
            assert_eq!(s.kind(), SessionKind::Iocp);
            assert_eq!(s.entries(), 256);
            s.begin_batch().expect("begin 256");
            let ud = pack_ud(KIND_BULK_PREAD, s.epoch(), 0);
            // SAFETY: `buf2` lives through `drain_all` below.
            unsafe { s.push_pread(h, 0, &mut buf2, ud) }.expect("pread 256 on same handle");
            s.submit().expect("submit 256");
            s.drain_all().expect("drain 256");
        })
        .expect("tls 256");
        assert_eq!(&buf2, b"hello");
        drop(f);
        let _ = std::fs::remove_file(&path);
    })
    .join()
    .expect("iocp grow-entries worker panicked");
}
