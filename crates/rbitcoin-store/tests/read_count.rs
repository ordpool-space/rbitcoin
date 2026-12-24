use rbitcoin_store::bulk_io::{pread_batch_fallback, ReadOp};
use rbitcoin_store::io_handle::IoHandle;
use rbitcoin_store::read_count::{now, pages_touched, ReadCount};
use rbitcoin_store::testutil::TempDir;
use rbitcoin_store::uring_session::{SessionKind, UringSession};
use std::io::Write;

/// A file of `len` bytes, removed with the directory when that drops.
fn file_of(label: &str, len: usize) -> (TempDir, std::fs::File) {
    let dir = TempDir::labeled(label).unwrap();
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(dir.path().join("file"))
        .unwrap();
    f.write_all(&vec![0x5au8; len]).unwrap();
    (dir, f)
}

#[test]
fn pages_are_the_4k_pages_a_range_touches() {
    assert_eq!(pages_touched(0, 0), 0);
    assert_eq!(pages_touched(0, 1), 1);
    assert_eq!(pages_touched(0, 4096), 1);
    assert_eq!(pages_touched(1, 4096), 2);
    assert_eq!(pages_touched(4095, 2), 2);
    assert_eq!(pages_touched(8192, 4097), 2);
    assert_eq!(pages_touched(4000, 10_000), 4);
}

/// A pread counts on the thread that issued it, with the bytes it got.
#[test]
fn a_pread_counts_on_its_own_thread_only() {
    let (_dir, f) = file_of("read-count-pread", 10_000);
    let fd = IoHandle::from_file(&f);
    let t0 = now();
    let mut buf = vec![0u8; 6000];
    assert_eq!(fd.pread(4000, &mut buf), 6000);
    // Past the end: 2000 bytes come back and count.
    assert_eq!(fd.pread(8000, &mut buf), 2000);
    assert_eq!(
        now().since(t0),
        ReadCount {
            reads: 2,
            bytes: 8000,
            pages: 3 + 2,
        }
    );
    let t1 = now();
    std::thread::scope(|s| {
        s.spawn(|| {
            let mut b = vec![0u8; 100];
            assert_eq!(fd.pread(0, &mut b), 100);
        });
    });
    assert_eq!(now().since(t1), ReadCount::default());
}

/// A read queued on a completion session counts on the queueing thread,
/// even though a pool worker performs it.
#[test]
fn a_queued_read_counts_on_the_thread_that_queued_it() {
    let (_dir, f) = file_of("read-count-pool", 8192);
    let fd = IoHandle::from_file(&f);
    let mut session = UringSession::try_open_kind(SessionKind::Pool, 32).expect("pool");
    let mut buf = [0u8; 4096];
    let t0 = now();
    // SAFETY: `buf` lives until `drain_all` on this session.
    unsafe { session.push_pread(fd, 2048, &mut buf, 1) }.unwrap();
    session.submit().unwrap();
    session.drain_all().expect("pool drain");
    assert_eq!(buf[0], 0x5a);
    assert_eq!(
        now().since(t0),
        ReadCount {
            reads: 1,
            bytes: 4096,
            pages: 2,
        }
    );
}

/// A read on a completion port counts once, as one that the port queues and
/// as one of a handle it cannot take, which the engine reads in place.
#[cfg(windows)]
#[test]
fn an_iocp_read_counts_once_also_without_the_port() {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_FLAG_OVERLAPPED: u32 = 0x4000_0000;
    let (dir, _f) = file_of("read-count-iocp", 8192);
    let path = dir.path().join("file");
    let queued = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_OVERLAPPED)
        .open(&path)
        .unwrap();
    let in_place = std::fs::File::open(&path).unwrap();
    for f in [&queued, &in_place] {
        let mut session = UringSession::try_open_kind(SessionKind::Iocp, 32).expect("iocp");
        let mut buf = [0u8; 4096];
        let t0 = now();
        // SAFETY: `buf` lives until `drain_all` on this session.
        unsafe { session.push_pread(IoHandle::from_file(f), 2048, &mut buf, 1) }.unwrap();
        session.submit().unwrap();
        session.drain_all().expect("iocp drain");
        assert_eq!(buf[0], 0x5a);
        assert_eq!(
            now().since(t0),
            ReadCount {
                reads: 1,
                bytes: 4096,
                pages: 2,
            }
        );
    }
}

/// The fallback batch counts every op once on the calling thread, whether
/// it runs the ops itself or on workers.
#[test]
fn a_fallback_batch_counts_each_op_once_on_the_caller() {
    let (_dir, f) = file_of("read-count-batch", 16 * 4096);
    let fd = IoHandle::from_file(&f);
    let mut bufs: Vec<Vec<u8>> = (0..16).map(|_| vec![0u8; 4096]).collect();
    let mut ops: Vec<ReadOp<'_>> = bufs
        .iter_mut()
        .enumerate()
        .map(|(i, buf)| ReadOp {
            fd,
            offset: i as u64 * 4096,
            buf: buf.as_mut_slice(),
            result: i32::MIN,
        })
        .collect();
    let t0 = now();
    pread_batch_fallback(&mut ops);
    assert!(ops.iter().all(|op| op.result == 4096));
    assert_eq!(
        now().since(t0),
        ReadCount {
            reads: 16,
            bytes: 16 * 4096,
            pages: 16,
        }
    );
}
