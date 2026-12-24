//! Reads this thread handed to the kernel for store files: positional
//! reads ([`crate::io_handle::IoHandle::pread`]) and the reads it queues on
//! a completion session (io_uring, the worker pool, IOCP). A caller takes
//! [`now`] before and after its reads and uses the difference, so the count
//! is its own without a lock.
//!
//! A read is counted on the thread that issued or queued it. A read that a
//! batch hands to worker threads (the parallel pread fallback) is counted
//! on the calling thread for the whole batch. Pages are the 4 KiB pages a
//! read's byte range touches, served from the page cache or the disk.

use std::cell::Cell;

/// Bytes of one counted page.
pub const READ_COUNT_PAGE: u64 = 4096;

/// Reads, bytes and pages a thread counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadCount {
    pub reads: u64,
    pub bytes: u64,
    pub pages: u64,
}

impl ReadCount {
    /// The reads counted since `earlier`.
    pub fn since(self, earlier: ReadCount) -> ReadCount {
        ReadCount {
            reads: self.reads.saturating_sub(earlier.reads),
            bytes: self.bytes.saturating_sub(earlier.bytes),
            pages: self.pages.saturating_sub(earlier.pages),
        }
    }
}

thread_local! {
    static COUNT: Cell<ReadCount> = const {
        Cell::new(ReadCount {
            reads: 0,
            bytes: 0,
            pages: 0,
        })
    };
}

/// Pages of 4 KiB that `len` bytes at `offset` touch.
pub fn pages_touched(offset: u64, len: u64) -> u64 {
    if len == 0 {
        return 0;
    }
    let last = offset.saturating_add(len - 1) / READ_COUNT_PAGE;
    last - offset / READ_COUNT_PAGE + 1
}

/// Count one read of `len` bytes at `offset` on this thread.
#[inline]
pub fn note(offset: u64, len: u64) {
    COUNT.with(|c| {
        let mut v = c.get();
        v.reads += 1;
        v.bytes += len;
        v.pages += pages_touched(offset, len);
        c.set(v);
    });
}

/// This thread's count so far.
pub fn now() -> ReadCount {
    COUNT.with(Cell::get)
}

/// Run `f` and leave its reads out of this thread's count.
#[cfg(any(windows, feature = "write-probe"))]
pub(crate) fn uncounted<R>(f: impl FnOnce() -> R) -> R {
    let before = now();
    let out = f();
    COUNT.with(|c| c.set(before));
    out
}
