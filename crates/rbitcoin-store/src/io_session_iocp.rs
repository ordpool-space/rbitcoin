//! Windows IOCP completion session.
//!
//! Associates file handles with one completion port. `push_*` issues
//! overlapped ReadFile/WriteFile; `harvest_ready` drains
//! `GetQueuedCompletionStatus`. A file joins one port for its life, and only
//! when it was opened overlapped. A transfer on any other file runs by
//! position at the push, and its result is queued.

use crate::error::StoreError;
use crate::io_handle::IoHandle;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::ptr::null_mut;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// The [`IocpEngine::id`] that last bound a file with each HANDLE value, in
/// the whole process: every thread has its own engine.
static BOUND: Mutex<BTreeMap<isize, u64>> = Mutex::new(BTreeMap::new());

pub struct IocpEngine {
    pub port: *mut core::ffi::c_void,
    pub ready: VecDeque<(u64, i32)>,
    /// Unique in the process. Port values are reused after a close.
    id: u64,
}

// SAFETY: the port is used only from the machine thread, same as the uring TLS session.
unsafe impl Send for IocpEngine {}

extern "system" {
    fn CreateIoCompletionPort(
        file: *mut core::ffi::c_void,
        existing: *mut core::ffi::c_void,
        key: usize,
        threads: u32,
    ) -> *mut core::ffi::c_void;
    fn GetQueuedCompletionStatus(
        port: *mut core::ffi::c_void,
        transferred: *mut u32,
        key: *mut usize,
        ov: *mut *mut Overlapped,
        timeout_ms: u32,
    ) -> i32;
    fn CloseHandle(h: *mut core::ffi::c_void) -> i32;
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
    fn GetLastError() -> u32;
}

#[link(name = "ntdll")]
extern "system" {
    fn NtQueryInformationFile(
        file: *mut core::ffi::c_void,
        status: *mut [usize; 2],
        info: *mut u32,
        len: u32,
        class: u32,
    ) -> i32;
}

/// One transfer by position, done on return. The byte count or `-errno`.
fn transfer_at(handle: IoHandle, offset: u64, ptr: *mut u8, len: usize, write: bool) -> i32 {
    if write {
        // SAFETY: `ptr`/`len` is the caller's buffer, live over this call.
        handle.pwrite(offset, unsafe { std::slice::from_raw_parts(ptr, len) })
    } else {
        // SAFETY: as the write arm, and no one else touches the buffer.
        handle.pread(offset, unsafe { std::slice::from_raw_parts_mut(ptr, len) })
    }
}

/// `CreateIoCompletionPort` on a file that has a port, or cannot have one.
const ERROR_INVALID_PARAMETER: u32 = 87;

/// `h` was opened without `FILE_FLAG_OVERLAPPED`, or its mode is unknown.
fn is_synchronous(h: *mut core::ffi::c_void) -> bool {
    const FILE_MODE_INFORMATION: u32 = 16;
    const FILE_SYNCHRONOUS_IO: u32 = 0x10 | 0x20;
    let mut status = [0usize; 2];
    let mut mode = 0u32;
    // SAFETY: `status` is an `IO_STATUS_BLOCK` (two pointer-sized words) and
    // `mode` the 4-byte `FILE_MODE_INFORMATION`. Both outlive the call, which
    // does not pend for this class.
    let nt = unsafe { NtQueryInformationFile(h, &mut status, &mut mode, 4, FILE_MODE_INFORMATION) };
    nt < 0 || mode & FILE_SYNCHRONOUS_IO != 0
}

#[repr(C)]
#[doc(hidden)]
pub struct Overlapped {
    pub internal: usize,
    pub internal_high: usize,
    pub off: u32,
    pub off_high: u32,
    pub event: *mut core::ffi::c_void,
    pub user_data: u64,
}

#[doc(hidden)]
pub const ERROR_IO_PENDING: u32 = 997;
/// A read that starts at or past the end of the file: 0 bytes.
const ERROR_HANDLE_EOF: u32 = 38;
#[doc(hidden)]
pub const INVALID: *mut core::ffi::c_void = -1isize as *mut core::ffi::c_void;

impl IocpEngine {
    pub fn open(_entries: u32) -> Result<Self, StoreError> {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        // SAFETY: creates a new port (`INVALID` file, null existing). One thread.
        let port = unsafe { CreateIoCompletionPort(INVALID, null_mut(), 0, 1) };
        if port.is_null() {
            return Err(StoreError::io(
                Path::new("iocp"),
                std::io::Error::from_raw_os_error(
                    // SAFETY: reads the Win32 last-error for this thread.
                    unsafe { GetLastError() } as i32,
                ),
            ));
        }
        Ok(Self {
            port,
            ready: VecDeque::new(),
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
        })
    }

    /// Bind `handle` to this port. `false` when its completions cannot come
    /// here: the file is not overlapped, or another port has it.
    #[doc(hidden)]
    pub fn associate(&mut self, handle: IoHandle) -> bool {
        let raw = handle.as_raw_handle();
        let h = raw as *mut core::ffi::c_void;
        // Held over the call, so the owner read below is the live file's.
        let mut bound = BOUND.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: `h` is the caller's handle. `self.port` is open.
        // Always call. A recorded value is not the live file: after close,
        // Windows reuses the HANDLE. Skipping the call leaves the new file
        // off this port, `ReadFile` returns `ERROR_IO_PENDING`, and the
        // packet is never queued, so `drain_all` waits until the hard cap.
        let p = unsafe { CreateIoCompletionPort(h, self.port, 0, 0) };
        if !p.is_null() {
            bound.insert(raw, self.id);
            return true;
        }
        // SAFETY: reads the Win32 last-error for this thread.
        let already_or_cannot = unsafe { GetLastError() } == ERROR_INVALID_PARAMETER;
        // A file binds once, so if the live file is bound at all, the last
        // bind of its HANDLE value was its own. A file that cannot bind may
        // still have the value of a closed one that did.
        already_or_cannot && bound.get(&raw) == Some(&self.id) && !is_synchronous(h)
    }

    pub fn push_pread(
        &mut self,
        handle: IoHandle,
        offset: u64,
        buf: &mut [u8],
        user_data: u64,
    ) -> Result<(), StoreError> {
        self.issue(
            handle,
            offset,
            buf.as_mut_ptr(),
            buf.len(),
            user_data,
            false,
        )
    }

    pub fn push_pwrite(
        &mut self,
        handle: IoHandle,
        offset: u64,
        buf: &[u8],
        user_data: u64,
    ) -> Result<(), StoreError> {
        self.issue(
            handle,
            offset,
            buf.as_ptr() as *mut u8,
            buf.len(),
            user_data,
            true,
        )
    }

    /// Windows has no overlapped `FlushFileBuffers`. Flush now and queue
    /// the completion.
    pub fn push_sync(&mut self, handle: IoHandle, user_data: u64) -> Result<(), StoreError> {
        self.ready
            .push_back((user_data, handle.durable_sync_data()));
        Ok(())
    }

    #[doc(hidden)]
    pub fn issue(
        &mut self,
        handle: IoHandle,
        offset: u64,
        ptr: *mut u8,
        len: usize,
        user_data: u64,
        write: bool,
    ) -> Result<(), StoreError> {
        if !self.associate(handle) {
            // The session counts a read it queues, this one too.
            let res = crate::read_count::uncounted(|| transfer_at(handle, offset, ptr, len, write));
            self.ready.push_back((user_data, res));
            return Ok(());
        }
        let ov = Box::into_raw(Box::new(Overlapped {
            internal: 0,
            internal_high: 0,
            off: offset as u32,
            off_high: (offset >> 32) as u32,
            event: null_mut(),
            user_data,
        }));
        let h = handle.as_raw_handle() as *mut core::ffi::c_void;
        let mut got = 0u32;
        let ovp = ov as *mut core::ffi::c_void;
        let ok = if write {
            // SAFETY: `ov` is a heap `Overlapped` live until harvest. `ptr` is the caller buffer.
            unsafe { WriteFile(h, ptr, len as u32, &mut got, ovp) }
        } else {
            // SAFETY: same as the write arm, reading into the caller buffer.
            unsafe { ReadFile(h, ptr, len as u32, &mut got, ovp) }
        };
        if ok == 0 {
            // SAFETY: reads the Win32 last-error for this thread.
            let err = unsafe { GetLastError() };
            if err != ERROR_IO_PENDING {
                // SAFETY: the issue failed before the kernel took `ov`, so we own it again.
                unsafe {
                    drop(Box::from_raw(ov));
                }
                return self.refused(user_data, err);
            }
        }
        Ok(())
    }

    /// An op the kernel did not take. Only a read fails at the end of the
    /// file, and that read is done.
    fn refused(&mut self, user_data: u64, err: u32) -> Result<(), StoreError> {
        if err != ERROR_HANDLE_EOF {
            return Err(StoreError::io(
                Path::new("iocp"),
                std::io::Error::from_raw_os_error(err as i32),
            ));
        }
        self.ready.push_back((user_data, 0));
        Ok(())
    }

    pub fn harvest_ready(&mut self) -> Vec<(u64, i32)> {
        self.poll(0);
        self.ready.drain(..).collect()
    }

    pub fn wait_one_cqe_timeout(&mut self, timeout_ms: u32) -> bool {
        if self.ready.is_empty() {
            self.poll(timeout_ms);
        }
        !self.ready.is_empty()
    }

    #[doc(hidden)]
    pub fn poll(&mut self, timeout_ms: u32) {
        loop {
            let mut xfer = 0u32;
            let mut key = 0usize;
            let mut ov: *mut Overlapped = null_mut();
            // SAFETY: `self.port` is open. `ov` is an out pointer the kernel fills.
            let ok = unsafe {
                GetQueuedCompletionStatus(self.port, &mut xfer, &mut key, &mut ov, timeout_ms)
            };
            if ov.is_null() {
                return;
            }
            // SAFETY: `ov` is the `Box<Overlapped>` from `issue`, queued until this CQE.
            let boxed = unsafe { Box::from_raw(ov) };
            let res = if ok == 0 {
                // SAFETY: reads the Win32 last-error for this thread.
                failed_result(unsafe { GetLastError() })
            } else {
                xfer as i32
            };
            self.ready.push_back((boxed.user_data, res));
            if timeout_ms == 0 {
                // drain ready without blocking again
                continue;
            }
            return;
        }
    }
}

/// The result of an op that completed with `err`. Only a read fails at the end
/// of the file, with 0 bytes.
fn failed_result(err: u32) -> i32 {
    if err == ERROR_HANDLE_EOF {
        0
    } else {
        -(err as i32)
    }
}

impl Drop for IocpEngine {
    fn drop(&mut self) {
        if !self.port.is_null() {
            // SAFETY: `self.port` is the completion port this engine owns.
            unsafe {
                CloseHandle(self.port);
            }
            self.port = null_mut();
        }
    }
}
