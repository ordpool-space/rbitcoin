//! Portable positional file handle for completion-driven store IO.
//!
//! Unix: raw fd. Windows: `HANDLE`. The session never closes the handle.

use crate::durability::Durable;

/// Windows overlapped `hEvent` with the low bit set, so a completion port
/// does not queue the packet. An event that already has the bit stays set.
/// The other bits stay, including the top bit. Shifting the handle down
/// and back up drops that bit.
#[doc(hidden)]
pub fn overlapped_skip_queue_event(event: usize) -> usize {
    event | 1
}

/// Borrowed OS handle for one positional pread/pwrite. Copy, not an owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct IoHandle {
    #[cfg(unix)]
    pub fd: std::os::fd::RawFd,
    #[cfg(windows)]
    pub handle: isize,
}

impl IoHandle {
    #[cfg(unix)]
    #[inline]
    pub fn from_raw_fd(fd: std::os::fd::RawFd) -> Self {
        Self { fd }
    }

    #[cfg(unix)]
    #[inline]
    pub fn as_raw_fd(self) -> std::os::fd::RawFd {
        self.fd
    }

    #[cfg(windows)]
    #[inline]
    pub fn from_raw_handle(handle: isize) -> Self {
        Self { handle }
    }

    #[cfg(windows)]
    #[inline]
    pub fn as_raw_handle(self) -> isize {
        self.handle
    }

    /// Borrow a positional handle from an open file (does not take ownership).
    pub fn from_file(file: &std::fs::File) -> Self {
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            Self::from_raw_fd(file.as_raw_fd())
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            Self::from_raw_handle(file.as_raw_handle() as isize)
        }
    }

    /// Positional read of all of `buf`, or up to the end of the file. Returns
    /// bytes transferred or negated errno.
    pub fn pread_full(self, offset: u64, buf: &mut [u8]) -> i32 {
        let mut got = 0usize;
        while got < buf.len() {
            let n = self.pread(offset + got as u64, &mut buf[got..]);
            if n < 0 {
                return n;
            }
            if n == 0 {
                break;
            }
            got += n as usize;
        }
        got as i32
    }

    /// One-shot positional read. Returns bytes transferred or negated errno.
    pub fn pread(self, offset: u64, buf: &mut [u8]) -> i32 {
        if buf.is_empty() {
            return 0;
        }
        #[cfg(debug_assertions)]
        if let Some(d) = take_pread_delay(self) {
            std::thread::sleep(d);
        }
        #[cfg(debug_assertions)]
        if take_fail_pread(self) || take_fail_pread_after(self) || take_fail_pread_len(buf.len()) {
            return -disk_full_errno();
        }
        #[cfg(debug_assertions)]
        let buf = if buf.len() > 1 && SHORT_PREADS.load(std::sync::atomic::Ordering::Acquire) {
            let half = buf.len() / 2;
            &mut buf[..half]
        } else {
            buf
        };
        #[cfg(unix)]
        {
            let n = self.retry_eintr(|| {
                // SAFETY: `buf` is the caller's mutable slice. `self.fd` is open.
                unsafe {
                    libc::pread(
                        self.fd,
                        buf.as_mut_ptr() as *mut libc::c_void,
                        buf.len(),
                        offset as libc::off_t,
                    )
                }
            });
            if n >= 0 {
                crate::read_count::note(offset, n as u64);
            }
            n
        }
        #[cfg(windows)]
        {
            let n = win_pread(self.handle, offset, buf);
            if n > 0 {
                crate::read_count::note(offset, n as u64);
            }
            n
        }
    }

    /// [`Durable::durable_sync_data`] on the borrowed handle: `fdatasync` on
    /// Linux, `F_FULLFSYNC` on macOS, `FlushFileBuffers` on Windows. Returns 0
    /// or negated errno.
    pub fn durable_sync_data(self) -> i32 {
        self.durable_sync(Durable::durable_sync_data)
    }

    /// [`Durable::durable_sync_all`] on the borrowed handle: `fsync` on Linux,
    /// `F_FULLFSYNC` on macOS, `FlushFileBuffers` on Windows. Returns 0 or
    /// negated errno.
    pub fn durable_sync_all(self) -> i32 {
        self.durable_sync(Durable::durable_sync_all)
    }

    fn durable_sync(self, sync: impl FnOnce(&std::fs::File) -> std::io::Result<()>) -> i32 {
        #[cfg(debug_assertions)]
        if let Some(r) = injected_sync(self) {
            return r;
        }
        #[cfg(unix)]
        // SAFETY: the caller keeps the fd open; `ManuallyDrop` never closes it.
        let file = std::mem::ManuallyDrop::new(unsafe {
            <std::fs::File as std::os::fd::FromRawFd>::from_raw_fd(self.fd)
        });
        #[cfg(windows)]
        // SAFETY: the caller keeps the handle open; `ManuallyDrop` never closes it.
        let file = std::mem::ManuallyDrop::new(unsafe {
            <std::fs::File as std::os::windows::io::FromRawHandle>::from_raw_handle(
                self.handle as _,
            )
        });
        match sync(&file) {
            Ok(()) => 0,
            Err(e) => -e.raw_os_error().unwrap_or(5),
        }
    }

    /// One-shot positional write. Returns bytes transferred or negated errno.
    pub fn pwrite(self, offset: u64, buf: &[u8]) -> i32 {
        if buf.is_empty() {
            return 0;
        }
        // A tip-connect test arms one body fd. The prefix is a real pwrite;
        // the error is what a full filesystem returns after that prefix.
        // Eight-byte HWM updates stay real unless `arm_fail_pwrite` or
        // `arm_fail_hwm_pwrites` is set. An armed one fails before any byte is
        // stored, so a header retry cannot observe a short length.
        #[cfg(debug_assertions)]
        if take_fail_pwrite(self) {
            return -disk_full_errno();
        }
        #[cfg(debug_assertions)]
        if buf.len() == 8 && take_fail_hwm(self) {
            return -disk_full_errno();
        }
        #[cfg(debug_assertions)]
        if buf.len() > 8 && short_pwrite_armed(self) {
            let n = self.pwrite_sys(offset, &buf[..8]);
            if n < 0 {
                return n;
            }
            return -disk_full_errno();
        }
        self.pwrite_sys(offset, buf)
    }

    /// Run a transfer until no signal interrupts it. Returns bytes
    /// transferred or negated errno.
    #[cfg(unix)]
    fn retry_eintr(self, mut transfer: impl FnMut() -> isize) -> i32 {
        let mut once = || {
            #[cfg(debug_assertions)]
            if take_fail(self, FaultOp::Eintr) {
                return -libc::EINTR;
            }
            let n = transfer();
            if n < 0 {
                return -std::io::Error::last_os_error().raw_os_error().unwrap_or(5);
            }
            n as i32
        };
        loop {
            let n = once();
            if n != -libc::EINTR {
                return n;
            }
        }
    }

    fn pwrite_sys(self, offset: u64, buf: &[u8]) -> i32 {
        #[cfg(unix)]
        {
            self.retry_eintr(|| {
                // SAFETY: `buf` is the caller's slice. `self.fd` is open.
                unsafe {
                    libc::pwrite(
                        self.fd,
                        buf.as_ptr() as *const libc::c_void,
                        buf.len(),
                        offset as libc::off_t,
                    )
                }
            })
        }
        #[cfg(windows)]
        {
            win_pwrite(self.handle, offset, buf)
        }
    }
}

/// Which operation an injected handle fault rule intercepts.
///
/// `Flush` and `Sync` stay distinct: `page_guard::commit_appends` runs a
/// two-barrier protocol (`Sync` for the payload barrier, `Flush` for the
/// length wave), and `TableFile::persist_and_sync` checks `Flush`.
#[cfg(debug_assertions)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FaultOp {
    Pread,
    PreadDelay,
    Pwrite,
    #[cfg(unix)]
    Eintr,
    ShortPwrite,
    HwmPwrite,
    Sync,
    SyncDelay,
    Flush,
    #[cfg(target_os = "linux")]
    FallocateLimit,
    #[cfg(target_os = "linux")]
    FallocateEintr,
}

#[cfg(debug_assertions)]
#[derive(Clone, Copy, Debug)]
enum FaultAction {
    Fail {
        skip: u32,
        remaining: u32,
    },
    Sticky,
    Delay(std::time::Duration),
    #[cfg(target_os = "linux")]
    FallocateLimit {
        limit: u64,
        keep_partial: bool,
    },
}

#[cfg(debug_assertions)]
struct FaultRule {
    handle: IoHandle,
    op: FaultOp,
    action: FaultAction,
}

/// Process-wide handle fault-injection table (debug builds only).
///
/// Thread-scoped rules (`pread_len`, `pread_after`, `dir_sync`) stay in `thread_local!` cells
/// so they auto-reap on thread exit/panic and never defeat the `FAULT_COUNT`
/// fast path for other threads.
///
/// `FAULT_COUNT` mirrors `FAULTS.len()` and is updated only while holding
/// `FAULTS`, giving unarmed IO paths a lock-free fast exit.
#[cfg(debug_assertions)]
static FAULTS: std::sync::Mutex<Vec<FaultRule>> = std::sync::Mutex::new(Vec::new());
#[cfg(debug_assertions)]
static FAULT_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[cfg(debug_assertions)]
thread_local! {
    static THREAD_PREAD_LEN: std::cell::Cell<(usize, u32)> = const { std::cell::Cell::new((0, 0)) };
    /// `(handle, skip, remaining)` for [`arm_fail_pread_after`].
    static THREAD_PREAD_AFTER: std::cell::Cell<Option<(IoHandle, u32, u32)>> =
        const { std::cell::Cell::new(None) };
    /// `(skip, remaining)` for the calling thread's directory-sync arm.
    static THREAD_DIR_SYNC: std::cell::Cell<(u32, u32)> = const { std::cell::Cell::new((0, 0)) };
}

#[cfg(debug_assertions)]
fn lock_faults() -> std::sync::MutexGuard<'static, Vec<FaultRule>> {
    FAULTS.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(debug_assertions)]
fn has_faults() -> bool {
    FAULT_COUNT.load(std::sync::atomic::Ordering::Acquire) != 0
}

#[cfg(debug_assertions)]
fn set_rule(handle: IoHandle, op: FaultOp, action: Option<FaultAction>) {
    let mut rules = lock_faults();
    let before = rules.len();
    rules.retain(|r| !(r.handle == handle && r.op == op));
    if let Some(action) = action {
        rules.push(FaultRule { handle, op, action });
    }
    if rules.len() != before {
        FAULT_COUNT.store(rules.len(), std::sync::atomic::Ordering::Release);
    }
}

#[cfg(debug_assertions)]
fn arm_fail(handle: IoHandle, op: FaultOp, skip: u32, remaining: u32) {
    let action = (remaining > 0).then_some(FaultAction::Fail { skip, remaining });
    set_rule(handle, op, action);
}

#[cfg(debug_assertions)]
fn take_fail(handle: IoHandle, op: FaultOp) -> bool {
    if !has_faults() {
        return false;
    }
    let mut rules = lock_faults();
    take_fail_locked(&mut rules, handle, op)
}

#[cfg(debug_assertions)]
fn take_fail_locked(rules: &mut Vec<FaultRule>, handle: IoHandle, op: FaultOp) -> bool {
    let Some(i) = rules.iter().position(|r| r.handle == handle && r.op == op) else {
        return false;
    };
    let (fire, remove) = match &mut rules[i].action {
        FaultAction::Fail { skip, remaining } => {
            if *skip > 0 {
                *skip -= 1;
                (false, false)
            } else if *remaining == 0 {
                (false, true)
            } else {
                *remaining -= 1;
                (true, *remaining == 0)
            }
        }
        _ => (false, false),
    };
    if remove {
        rules.swap_remove(i);
        FAULT_COUNT.store(rules.len(), std::sync::atomic::Ordering::Release);
    }
    fire
}

/// Drop every process-wide fault rule armed on `handle` (all ops, including
/// `fallocate`). [`arm_fail_pread_after`] needs [`disarm_thread`].
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn disarm_handle(handle: IoHandle) {
    if !has_faults() {
        return;
    }
    let mut rules = lock_faults();
    let before = rules.len();
    rules.retain(|r| r.handle != handle);
    if rules.len() != before {
        FAULT_COUNT.store(rules.len(), std::sync::atomic::Ordering::Release);
    }
}

/// Drop every fault rule armed on the calling thread (`pread_len`,
/// `pread_after` and `dir_sync`).
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn disarm_thread() {
    THREAD_PREAD_LEN.with(|slot| slot.set((0, 0)));
    THREAD_PREAD_AFTER.with(|slot| slot.set(None));
    THREAD_DIR_SYNC.with(|slot| slot.set((0, 0)));
}

/// RAII guard that disarms all fault rules on a handle or the calling thread
/// when dropped. Drop a `FaultGuard::thread()` on the thread that armed it.
/// Drop a `FaultGuard::handle()` before the file closes: the OS reuses the
/// handle value, and the rule would fail another test's file.
#[cfg(debug_assertions)]
#[doc(hidden)]
#[must_use = "dropping FaultGuard immediately disarms the fault rule"]
pub struct FaultGuard(Option<IoHandle>);

#[cfg(debug_assertions)]
impl FaultGuard {
    pub fn handle(handle: IoHandle) -> Self {
        Self(Some(handle))
    }

    pub fn thread() -> Self {
        Self(None)
    }
}

#[cfg(debug_assertions)]
impl Drop for FaultGuard {
    fn drop(&mut self) {
        match self.0 {
            Some(handle) => disarm_handle(handle),
            None => disarm_thread(),
        }
    }
}

#[cfg(debug_assertions)]
fn disk_full_errno() -> i32 {
    #[cfg(unix)]
    {
        libc::ENOSPC
    }
    #[cfg(windows)]
    {
        112
    }
}

/// Arm `handle` so a `fallocate` to more than `limit` bytes returns ENOSPC.
/// With `keep_partial` the file is first really allocated to `limit`, so the
/// failed call leaves a longer file behind. Re-arming replaces the prior rule.
#[cfg(all(debug_assertions, target_os = "linux"))]
#[doc(hidden)]
pub fn arm_fallocate_limit(handle: IoHandle, limit: u64, keep_partial: bool) {
    set_rule(
        handle,
        FaultOp::FallocateLimit,
        Some(FaultAction::FallocateLimit {
            limit,
            keep_partial,
        }),
    );
}

/// Make the next `n` `fallocate` calls on `handle` return EINTR.
/// Re-arming replaces the prior count rather than stacking; `0` disarms.
#[cfg(all(debug_assertions, target_os = "linux"))]
#[doc(hidden)]
pub fn arm_fallocate_eintr(handle: IoHandle, n: u32) {
    arm_fail(handle, FaultOp::FallocateEintr, 0, n);
}

/// An armed fault for one `fallocate(handle, offset, len)` call, if any. `real`
/// performs the genuine syscall for the partial case.
#[cfg(all(debug_assertions, target_os = "linux"))]
pub(crate) fn injected_fallocate_fault(
    handle: IoHandle,
    offset: u64,
    len: u64,
    real: impl FnOnce(u64, u64) -> std::io::Result<()>,
) -> Option<std::io::Error> {
    if !has_faults() {
        return None;
    }
    let armed = {
        let mut rules = lock_faults();
        if take_fail_locked(&mut rules, handle, FaultOp::FallocateEintr) {
            return Some(std::io::Error::from_raw_os_error(libc::EINTR));
        }
        let end = offset.saturating_add(len);
        rules.iter().find_map(|r| match r.action {
            FaultAction::FallocateLimit {
                limit,
                keep_partial,
            } if r.handle == handle && r.op == FaultOp::FallocateLimit && end > limit => {
                Some((limit, keep_partial))
            }
            _ => None,
        })
    };
    let (limit, keep_partial) = armed?;
    if keep_partial {
        let partial = limit.saturating_sub(offset);
        if partial > 0 {
            if let Err(e) = real(offset, partial) {
                return Some(e);
            }
        }
    }
    Some(std::io::Error::from_raw_os_error(libc::ENOSPC))
}

/// Arm `handle` so later pwrites longer than the HWM unit write 8 bytes and
/// return disk-full. Stays armed until [`disarm_handle`].
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_short_pwrite(handle: IoHandle) {
    set_rule(handle, FaultOp::ShortPwrite, Some(FaultAction::Sticky));
}

/// Fail the next `n` `sync_data` calls on `handle` before the syscall.
/// Re-arming replaces any prior count or skip; `0` disarms.
///
/// The spend-marker pin uses this so a skipped barrier still publishes the
/// marker, and a barrier that runs does not.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_fail_sync(handle: IoHandle, n: u32) {
    arm_fail(handle, FaultOp::Sync, 0, n);
}

/// Let `skip` `sync_data` calls on `handle` succeed, then fail the next `n`.
/// Re-arming replaces any prior count or skip; `n == 0` disarms.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_fail_sync_after(handle: IoHandle, skip: u32, n: u32) {
    arm_fail(handle, FaultOp::Sync, skip, n);
}

/// Fail the next `n` preads of `len` bytes on this thread.
///
/// Open reads a locator slot as two bytes. The test does not have that fd
/// until open returns.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_fail_pread_len(len: usize, n: u32) {
    THREAD_PREAD_LEN.with(|slot| slot.set(if n == 0 { (0, 0) } else { (len, n) }));
}

#[cfg(debug_assertions)]
fn take_fail_pread_len(len: usize) -> bool {
    THREAD_PREAD_LEN.with(|slot| {
        let (want, n) = slot.get();
        if n == 0 || want != len {
            return false;
        }
        slot.set((want, n - 1));
        true
    })
}

/// Fail the next `n` [`crate::file::fsync_parent_dir`] calls on this
/// thread, after the rename or unlink they follow has run.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_fail_dir_sync_on_thread(n: u32) {
    THREAD_DIR_SYNC.with(|slot| slot.set((0, n)));
}

/// Let `skip` directory syncs on this thread succeed, then fail the next `n`.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_fail_dir_sync_after(skip: u32, n: u32) {
    THREAD_DIR_SYNC.with(|slot| slot.set(if n == 0 { (0, 0) } else { (skip, n) }));
}

#[cfg(debug_assertions)]
pub(crate) fn take_fail_dir_sync_on_thread() -> bool {
    THREAD_DIR_SYNC.with(|slot| {
        let (skip, n) = slot.get();
        if skip > 0 {
            slot.set((skip - 1, n));
            return false;
        }
        if n == 0 {
            return false;
        }
        slot.set((0, n - 1));
        true
    })
}

/// Make the next `n` preads and pwrites on `handle` return EINTR.
/// Re-arming replaces the prior count; `0` disarms.
#[cfg(all(debug_assertions, unix))]
#[doc(hidden)]
pub fn arm_eintr(handle: IoHandle, n: u32) {
    arm_fail(handle, FaultOp::Eintr, 0, n);
}

#[cfg(debug_assertions)]
static SHORT_PREADS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Every later pread of two bytes or more in this process returns half of
/// what it asked for. For a test that runs alone in a child process.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_short_preads_in_process() {
    SHORT_PREADS.store(true, std::sync::atomic::Ordering::Release);
}

/// Let `skip` preads this thread makes on `handle` succeed, then fail the
/// next `n`. Preads on other threads neither count nor fail, and only
/// [`disarm_thread`] on this thread drops the rule.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_fail_pread_after(handle: IoHandle, skip: u32, n: u32) {
    THREAD_PREAD_AFTER.with(|slot| slot.set(Some((handle, skip, n))));
}

#[cfg(debug_assertions)]
fn take_fail_pread_after(handle: IoHandle) -> bool {
    THREAD_PREAD_AFTER.with(|slot| match slot.get() {
        Some((h, skip, n)) if h == handle && skip > 0 => {
            slot.set(Some((h, skip - 1, n)));
            false
        }
        Some((h, 0, n)) if h == handle && n > 0 => {
            slot.set(Some((h, 0, n - 1)));
            true
        }
        _ => false,
    })
}

/// Fail the next `n` preads on `handle` before any byte is returned. Passing
/// `0` disarms this rule, not [`arm_fail_pread_after`].
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_fail_preads(handle: IoHandle, n: u32) {
    arm_fail(handle, FaultOp::Pread, 0, n);
}

/// The next `sync_data` on `handle` sleeps `delay` first, so a test can hold
/// a barrier or a batch in flight.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_sync_delay(handle: IoHandle, delay: std::time::Duration) {
    set_rule(handle, FaultOp::SyncDelay, Some(FaultAction::Delay(delay)));
}

/// The next `pread` on `handle` sleeps `delay` first, so a test can hold a
/// pooled read wave in flight.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_pread_delay(handle: IoHandle, delay: std::time::Duration) {
    set_rule(handle, FaultOp::PreadDelay, Some(FaultAction::Delay(delay)));
}

#[cfg(debug_assertions)]
fn take_delay(handle: IoHandle, op: FaultOp) -> Option<std::time::Duration> {
    if !has_faults() {
        return None;
    }
    let mut rules = lock_faults();
    let i = rules
        .iter()
        .position(|r| r.handle == handle && r.op == op)?;
    let rule = rules.swap_remove(i);
    FAULT_COUNT.store(rules.len(), std::sync::atomic::Ordering::Release);
    match rule.action {
        FaultAction::Delay(d) => Some(d),
        _ => None,
    }
}

/// Consume one armed delay on `handle`, if any.
#[cfg(debug_assertions)]
pub(crate) fn take_sync_delay(handle: IoHandle) -> Option<std::time::Duration> {
    take_delay(handle, FaultOp::SyncDelay)
}

#[cfg(debug_assertions)]
fn take_pread_delay(handle: IoHandle) -> Option<std::time::Duration> {
    take_delay(handle, FaultOp::PreadDelay)
}

/// Armed delay and failure for one `sync_data` on a session worker.
#[cfg(debug_assertions)]
fn injected_sync(handle: IoHandle) -> Option<i32> {
    if let Some(d) = take_sync_delay(handle) {
        std::thread::sleep(d);
    }
    take_fail_sync(handle).then_some(-5)
}

/// One armed `sync_data` on `handle` is consumed. Unarmed fds are untouched.
#[cfg(debug_assertions)]
pub(crate) fn take_fail_sync(handle: IoHandle) -> bool {
    take_fail(handle, FaultOp::Sync)
}

/// Fail the next `n` whole-table flushes of the file behind `handle`.
/// Re-arming replaces any prior count; `0` disarms.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_fail_flush(handle: IoHandle, n: u32) {
    arm_fail(handle, FaultOp::Flush, 0, n);
}

/// One armed table flush on `handle` is consumed. Unarmed fds are untouched.
#[cfg(debug_assertions)]
pub(crate) fn take_fail_flush(handle: IoHandle) -> bool {
    take_fail(handle, FaultOp::Flush)
}

#[cfg(debug_assertions)]
fn take_fail_pread(handle: IoHandle) -> bool {
    take_fail(handle, FaultOp::Pread)
}

/// Fail the next `n` pwrites of any length on `handle` before storing a byte.
/// Re-arming replaces any prior count; `0` disarms.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_fail_pwrite(handle: IoHandle, n: u32) {
    arm_fail(handle, FaultOp::Pwrite, 0, n);
}

#[cfg(debug_assertions)]
fn take_fail_pwrite(handle: IoHandle) -> bool {
    take_fail(handle, FaultOp::Pwrite)
}

/// Fail the next `n` eight-byte pwrites on `handle` without storing a byte.
///
/// A shrink retries the high-water persist. The first failure must not count
/// as a stored length.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_fail_hwm_pwrites(handle: IoHandle, n: u32) {
    arm_fail(handle, FaultOp::HwmPwrite, 0, n);
}

#[cfg(debug_assertions)]
fn take_fail_hwm(handle: IoHandle) -> bool {
    take_fail(handle, FaultOp::HwmPwrite)
}

#[cfg(debug_assertions)]
pub(crate) fn would_short_pwrite(handle: IoHandle, len: usize) -> bool {
    len > 8 && short_pwrite_armed(handle)
}

#[cfg(debug_assertions)]
fn short_pwrite_armed(handle: IoHandle) -> bool {
    if !has_faults() {
        return false;
    }
    lock_faults()
        .iter()
        .any(|r| r.handle == handle && r.op == FaultOp::ShortPwrite)
}

#[cfg(unix)]
impl From<std::os::fd::RawFd> for IoHandle {
    fn from(fd: std::os::fd::RawFd) -> Self {
        Self::from_raw_fd(fd)
    }
}

#[cfg(windows)]
#[doc(hidden)]
pub fn win_pread(handle: isize, offset: u64, buf: &mut [u8]) -> i32 {
    win_xfer(handle, offset, buf.as_mut_ptr(), buf.len(), false)
}

#[cfg(windows)]
#[doc(hidden)]
pub fn win_pwrite(handle: isize, offset: u64, buf: &[u8]) -> i32 {
    win_xfer(handle, offset, buf.as_ptr() as *mut u8, buf.len(), true)
}

#[cfg(windows)]
#[doc(hidden)]
pub struct PositionalXferEvent(*mut core::ffi::c_void);

#[cfg(windows)]
impl Drop for PositionalXferEvent {
    fn drop(&mut self) {
        if self.0.is_null() {
            return;
        }
        extern "system" {
            fn CloseHandle(h: *mut core::ffi::c_void) -> i32;
        }
        // SAFETY: `self.0` is the event handle this guard owns.
        unsafe {
            CloseHandle(self.0);
        }
        self.0 = core::ptr::null_mut();
    }
}

#[cfg(windows)]
thread_local! {
    static POSITIONAL_XFER_EVENT: PositionalXferEvent = {
        use std::ptr::{null, null_mut};
        extern "system" {
            fn CreateEventW(
                sec: *mut core::ffi::c_void,
                manual_reset: i32,
                initial: i32,
                name: *const u16,
            ) -> *mut core::ffi::c_void;
        }
        // SAFETY: manual-reset unnamed event. The thread-local drops it.
        PositionalXferEvent(unsafe { CreateEventW(null_mut(), 1, 0, null()) })
    };
}

#[cfg(windows)]
#[doc(hidden)]
pub fn win_xfer(handle: isize, offset: u64, ptr: *mut u8, len: usize, write: bool) -> i32 {
    #[repr(C)]
    struct Overlapped {
        internal: usize,
        internal_high: usize,
        off: u32,
        off_high: u32,
        event: *mut core::ffi::c_void,
    }
    extern "system" {
        fn ReadFile(
            h: *mut core::ffi::c_void,
            buf: *mut u8,
            n: u32,
            got: *mut u32,
            ov: *mut core::ffi::c_void,
        ) -> i32;
        fn WriteFile(
            h: *mut core::ffi::c_void,
            buf: *const u8,
            n: u32,
            got: *mut u32,
            ov: *mut core::ffi::c_void,
        ) -> i32;
        fn GetOverlappedResult(
            h: *mut core::ffi::c_void,
            ov: *mut core::ffi::c_void,
            got: *mut u32,
            wait: i32,
        ) -> i32;
        fn ResetEvent(h: *mut core::ffi::c_void) -> i32;
        fn GetLastError() -> u32;
    }
    const ERROR_IO_PENDING: u32 = 997;
    // A read at EOF returns 38 even on a synchronous handle. std `read_at`
    // turns that into `Ok(0)`. Callers treat `rc == 0` as a short read.
    const ERROR_HANDLE_EOF: u32 = 38;
    POSITIONAL_XFER_EVENT.with(|event| {
        let event = event.0;
        if event.is_null() {
            // SAFETY: reads the Win32 last-error for this thread.
            return -(unsafe { GetLastError() } as i32);
        }
        // SAFETY: `event` is the thread-local manual-reset event.
        unsafe {
            ResetEvent(event);
        }
        // SAFETY: this OVERLAPPED is stack-local. If the handle is bound to an
        // IOCP, a NULL hEvent queues the packet to the port and harvest
        // `Box::from_raw`s it (STATUS_HEAP_CORRUPTION). The low bit of hEvent
        // tells Windows not to queue (GetOverlappedResult still waits).
        let mut ov = Overlapped {
            internal: 0,
            internal_high: 0,
            off: offset as u32,
            off_high: (offset >> 32) as u32,
            event: overlapped_skip_queue_event(event as usize) as *mut core::ffi::c_void,
        };
        let mut got: u32 = 0;
        let h = handle as *mut core::ffi::c_void;
        let ovp = (&mut ov) as *mut Overlapped as *mut core::ffi::c_void;
        let ok = if write {
            // SAFETY: `ptr`/`len` is the caller buffer. `ov` is stack-local with the low event bit set.
            unsafe { WriteFile(h, ptr, len as u32, &mut got, ovp) }
        } else {
            // SAFETY: same overlapped transfer as the write arm, into the caller buffer.
            unsafe { ReadFile(h, ptr, len as u32, &mut got, ovp) }
        };
        if ok == 0 {
            // SAFETY: reads the Win32 last-error for this thread.
            let err = unsafe { GetLastError() };
            if err == ERROR_IO_PENDING {
                // SAFETY: `ov` is the stack overlapped passed to ReadFile/WriteFile. Wait is on.
                if unsafe { GetOverlappedResult(h, ovp, &mut got, 1) } == 0 {
                    // SAFETY: reads the Win32 last-error for this thread.
                    let err = unsafe { GetLastError() };
                    if !write {
                        if err == ERROR_HANDLE_EOF {
                            return 0;
                        }
                    }
                    return -(err as i32);
                }
            } else if !write {
                if err == ERROR_HANDLE_EOF {
                    return 0;
                } else {
                    return -(err as i32);
                }
            } else {
                return -(err as i32);
            }
        }
        got as i32
    })
}

/// Resize an overlapped file without `SetFilePointer` / std `Seek`.
///
/// `FILE_FLAG_OVERLAPPED` handles reject `WriteFile`/`ReadFile` with a NULL
/// `OVERLAPPED` (Windows ERROR_INVALID_PARAMETER / os error 87). `File::set_len`
/// on current rustc already uses this API; keep an explicit path so table grow
/// does not regress if std changes.
#[cfg(windows)]
pub fn win_set_eof(file: &std::fs::File, new_len: u64) -> std::io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    #[repr(C)]
    struct FileEndOfFileInfo {
        end_of_file: i64,
    }
    extern "system" {
        fn SetFileInformationByHandle(
            h: *mut core::ffi::c_void,
            class: u32,
            info: *const core::ffi::c_void,
            size: u32,
        ) -> i32;
        fn GetLastError() -> u32;
    }
    const FILE_END_OF_FILE_INFO: u32 = 6;
    let info = FileEndOfFileInfo {
        end_of_file: new_len as i64,
    };
    // SAFETY: `info` is a local end-of-file struct. `file` is open.
    let ok = unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle() as *mut core::ffi::c_void,
            FILE_END_OF_FILE_INFO,
            (&info as *const FileEndOfFileInfo).cast(),
            std::mem::size_of::<FileEndOfFileInfo>() as u32,
        )
    };
    if ok == 0 {
        Err(std::io::Error::from_raw_os_error(
            // SAFETY: reads the Win32 last-error for this thread.
            unsafe { GetLastError() } as i32,
        ))
    } else {
        Ok(())
    }
}
