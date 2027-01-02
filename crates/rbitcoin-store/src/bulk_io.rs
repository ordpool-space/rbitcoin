//! Bulk table IO via **io_uring** (Linux): pipelined preads, pwrites, and
//! `fdatasync`s so the kernel can keep many independent ops in flight.
//!
//! All io_uring work is driven by [`crate::uring_session::UringSession`] (same
//! type as archive streaming head-resolve). Hot-path
//! `pread_batch` / `pwrite_batch` / page-RMW reuse a **thread-local** ring so
//! confirm-load and archive-prep waves do not `io_uring_setup`/`exit` per batch.
//! Nested bulk_io on the same thread (re-entrant) opens a temporary ring.
//! Falls back to libc `pread`/`pwrite` when uring is off.
//!
//! Used by archive head-resolve body prefixes, confirm load body batches,
//! Class C bulk slots, and the Class A barrier's overlapped syncs
//! ([`sync_data_batch`]). Completions are unordered within a submit batch.
//!
//! # Controls
//!
//! - `RBITCOIN_IO=pread` — force libc `pread`/`pwrite` fallback (see `io_backend`).
//! - `RBITCOIN_BULK_IO_WORKERS` — parallel pread workers when uring is off
//!   (default `min(CPUs, 16)`; `1` = serial). A batch starts them only once it
//!   has read for 200 µs on the calling thread and at least eight reads are
//!   left, so a batch of eight or fewer never does. Writes fall back to serial
//!   pwrite.
//!
//! Ring entries: [`crate::uring_session::DEFAULT_ENTRIES`] (128). Large waves
//! keep the ring full: submit up to depth outstanding ops, then refill as CQEs
//! complete (pipelined, not stop-and-wait chunks).
//!
//! # Non-Linux
//!
//! Darwin default is libc **pread** (kqueue is not a regular-file backend,
//! and the pool session's per-read handoff cost more than the reads in IBD);
//! `RBITCOIN_IO=pool` opens the pool session there. Windows uses IOCP.
//! Machines stay staged; they do not flatten to one-shot `pread`. See
//! `docs/io-modality.md` and `docs/concurrency.md`.

use crate::error::StoreError;
use crate::io_handle::IoHandle;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::OnceLock;

/// SQ/CQ depth for bulk batch sessions.
#[doc(hidden)]
pub const RING_ENTRIES: u32 = crate::uring_session::DEFAULT_ENTRIES;

/// One independent pread. Caller owns `buf` for the full submit/wait.
pub struct ReadOp<'a> {
    pub fd: IoHandle,
    pub offset: u64,
    pub buf: &'a mut [u8],
    /// Filled: bytes read (≥0) or negated errno on failure.
    pub result: i32,
}

/// One independent pwrite. Caller owns `buf` for the full submit/wait.
pub struct WriteOp<'a> {
    pub fd: IoHandle,
    pub offset: u64,
    pub buf: &'a [u8],
    /// Filled: bytes written (≥0) or negated errno on failure.
    pub result: i32,
}

#[doc(hidden)]
pub static URING_MODE: AtomicU8 = AtomicU8::new(0); // 0 unknown, 1 on, 2 off
#[doc(hidden)]
pub static WORKERS: AtomicUsize = AtomicUsize::new(0);
/// Engine the [`io_uring_enabled`] probe built.
#[doc(hidden)]
pub static PROBED_KIND: OnceLock<crate::uring_session::SessionKind> = OnceLock::new();
#[doc(hidden)]
pub static URING_FAIL_LOGGED: AtomicBool = AtomicBool::new(false);

/// Whether a completion session is available (uring / pool / iocp).
///
/// `RBITCOIN_IO=pread` (and aliases) disables the session. The name is
/// historical; machines run on any session backend.
pub fn io_uring_enabled() -> bool {
    match URING_MODE.load(Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => {
            if !session_wanted(parse_io_token()) {
                URING_MODE.store(2, Ordering::Relaxed);
                return false;
            }
            let probe = crate::uring_session::UringSession::try_open(32);
            if let Ok(session) = &probe {
                let _ = PROBED_KIND.set(session.kind());
            }
            let ok = probe.is_ok();
            URING_MODE.store(if ok { 1 } else { 2 }, Ordering::Relaxed);
            if !ok && !URING_FAIL_LOGGED.swap(true, Ordering::Relaxed) {
                rbitcoin_log::warn!(
                    "store: completion session unavailable — bulk reads use pread fallback \
                         (set RBITCOIN_IO=pread to silence)"
                );
            }
            ok
        }
    }
}

#[doc(hidden)]
pub fn session_wanted(token: Option<IoToken>) -> bool {
    match token {
        Some(IoToken::Pread) => false,
        Some(_) => true,
        // Darwin's only session is the worker pool. Its per-read handoff cost
        // more than the read in signet IBD (about 20% slower, warm or cold).
        None => !cfg!(target_os = "macos"),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoToken {
    Uring,
    Pool,
    Iocp,
    Pread,
}

pub fn parse_io_token_str(s: &str) -> Option<IoToken> {
    match s.trim().to_ascii_lowercase().as_str() {
        "uring" | "io_uring" => Some(IoToken::Uring),
        "pool" => Some(IoToken::Pool),
        "iocp" => Some(IoToken::Iocp),
        "pread" | "fd" | "libc" | "pwrite" => Some(IoToken::Pread),
        _ => None,
    }
}

#[doc(hidden)]
pub fn parse_io_token() -> Option<IoToken> {
    std::env::var("RBITCOIN_IO")
        .ok()
        .and_then(|s| parse_io_token_str(&s))
}

/// Backend [`crate::uring_session::UringSession::try_open`] should open.
pub fn resolved_session_kind() -> crate::uring_session::SessionKind {
    session_kind_for(parse_io_token())
}

#[doc(hidden)]
pub fn session_kind_for(token: Option<IoToken>) -> crate::uring_session::SessionKind {
    use crate::uring_session::SessionKind;
    match token {
        Some(IoToken::Pool) => SessionKind::Pool,
        Some(IoToken::Iocp) => SessionKind::Iocp,
        Some(IoToken::Uring) => SessionKind::Uring,
        Some(IoToken::Pread) => SessionKind::Pool, // unused: gate is off
        None => default_session_kind(),
    }
}

#[doc(hidden)]
pub fn default_session_kind() -> crate::uring_session::SessionKind {
    use crate::uring_session::SessionKind;
    #[cfg(target_os = "linux")]
    {
        SessionKind::Uring
    }
    #[cfg(windows)]
    {
        SessionKind::Iocp
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        SessionKind::Pool
    }
}

/// Bulk-IO backend this process uses, for the startup log: the engine the
/// session probe built, or `pread` when no session opens (asked for, or the
/// session would not open).
pub fn backend_name() -> &'static str {
    if !io_uring_enabled() {
        return "pread";
    }
    PROBED_KIND.get().map_or("pread", |kind| kind.name())
}

/// Worker count for pread fallback (cached).
pub fn bulk_io_workers() -> usize {
    let cached = WORKERS.load(Ordering::Relaxed);
    if cached > 0 {
        return cached;
    }
    let n = std::env::var("RBITCOIN_BULK_IO_WORKERS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|p| p.get())
                .unwrap_or(4)
                .clamp(1, 16)
        })
        .max(1);
    WORKERS.store(n, Ordering::Relaxed);
    n
}

/// Submit all ops; fill [`ReadOp::result`]. Prefers io_uring; else parallel pread.
pub fn pread_batch(ops: &mut [ReadOp<'_>]) {
    if ops.is_empty() {
        return;
    }
    if io_uring_enabled() && pread_batch_uring(ops) {
        return;
    }
    pread_batch_fallback(ops);
}

/// One pread (uring when available). Returns bytes read (≥0) or negated errno.
#[inline]
pub fn pread_single(fd: IoHandle, offset: u64, buf: &mut [u8]) -> i32 {
    if buf.is_empty() {
        return 0;
    }
    let mut ops = [ReadOp {
        fd,
        offset,
        buf,
        result: i32::MIN,
    }];
    pread_batch(&mut ops);
    ops[0].result
}

/// Bulk pread with an explicit backend (`mmap` is not handled here — callers
/// use map pins). `Uring` demotes to libc pread when the ring is unavailable.
pub fn pread_batch_backend(ops: &mut [ReadOp<'_>], backend: crate::io_backend::ReadIoBackend) {
    use crate::io_backend::ReadIoBackend;
    if ops.is_empty() {
        return;
    }
    match backend {
        ReadIoBackend::Uring => {
            if io_uring_enabled() && pread_batch_uring(ops) {
                return;
            }
            pread_batch_fallback(ops);
        }
        ReadIoBackend::Pread => pread_batch_fallback(ops),
    }
}

/// Submit all ops; fill [`WriteOp::result`]. Prefers io_uring; else serial pwrite.
///
/// Public counterpart of [`pread_batch`]. Used by production bulk writers
/// (e.g. `var_table`) and tests.
pub fn pwrite_batch(ops: &mut [WriteOp<'_>]) {
    if ops.is_empty() {
        return;
    }
    // The armed fd must hit `IoHandle::pwrite`. A completion submit would
    // report a full write and the partial-append fault would not run.
    #[cfg(debug_assertions)]
    if ops
        .iter()
        .any(|op| crate::io_handle::would_short_pwrite(op.fd, op.buf.len()))
    {
        pwrite_batch_fallback(ops);
        return;
    }
    if io_uring_enabled() && pwrite_batch_uring(ops) {
        return;
    }
    pwrite_batch_fallback(ops);
}

/// Thread-local bulk ring via [`crate::uring_session::with_thread_local`].
///
/// **Must not** be called while another `with_thread_local` is active on this
/// OS thread (nested TLS uring panics). Plan head-resolve streams probe/id/idx
/// SQEs on its own held session instead.
#[doc(hidden)]
pub fn with_bulk_session<R>(
    f: impl FnOnce(&mut crate::uring_session::UringSession) -> R,
) -> Option<R> {
    match crate::uring_session::with_thread_local(RING_ENTRIES, f) {
        Ok(r) => Some(r),
        Err(_) => {
            // Permanent disable only on setup failure.
            URING_MODE.store(2, Ordering::Relaxed);
            None
        }
    }
}

/// Pipelined bulk pread via thread-local [`crate::uring_session::UringSession`].
/// `user_data = op index`. Returns false → caller uses pread fallback.
#[doc(hidden)]
pub fn pread_batch_uring(ops: &mut [ReadOp<'_>]) -> bool {
    for op in ops.iter_mut() {
        op.result = if op.buf.is_empty() { 0 } else { i32::MIN };
    }
    let total_nonempty = ops.iter().filter(|o| !o.buf.is_empty()).count();
    if total_nonempty == 0 {
        return true;
    }

    // Mid-wave false (push/submit/wait fail) → fall back for *this* batch only.
    // Permanently disable uring only when the ring cannot be opened (None);
    // with_bulk_session already stores mode 2 on try_open Err for the TL path.
    match with_bulk_session(|session| pread_batch_on_session_inner(session, ops, total_nonempty)) {
        Some(true) => true,
        Some(false) => false,
        None => false,
    }
}

/// Bulk pread on a shared [`crate::IoCtx`].
///
/// - `Ok(true)`: submitted on the **held** session. Per-op short/errno and
///   live-ring batch fail (empty CQ / submit) stay on those ops; the caller
///   libc-completes them. That is **not** session death and does not consume
///   IBD uring recover credit.
/// - `Ok(false)`: no session — caller may `pread_batch` (standalone TLS, `DEPTH=0`).
/// - `Err`: held session poisoned / leftover. Do **not** open another ring
///   and do **not** libc-complete on a dirty ring.
pub fn pread_batch_on_ctx(
    ctx: &mut crate::IoCtx<'_>,
    ops: &mut [ReadOp<'_>],
) -> Result<bool, StoreError> {
    let Some(session) = ctx.session() else {
        return Ok(false);
    };
    let total_nonempty = ops.iter().filter(|o| !o.buf.is_empty()).count();
    if total_nonempty == 0 {
        for op in ops.iter_mut() {
            if op.buf.is_empty() {
                op.result = 0;
            }
        }
        return Ok(true);
    }
    for op in ops.iter_mut() {
        op.result = if op.buf.is_empty() { 0 } else { i32::MIN };
    }
    held_pread_after_inner(
        pread_batch_on_session_inner(session, ops, total_nonempty),
        session.is_poisoned(),
    )
}

#[doc(hidden)]
pub fn held_pread_after_inner(inner_ok: bool, poisoned: bool) -> Result<bool, StoreError> {
    if inner_ok {
        return Ok(true);
    }
    if poisoned {
        return Err(StoreError::Corrupt("invariant: io_uring session poisoned"));
    }
    Ok(true)
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum EmptyHarvest {
    Retry,
    Fail,
}

#[doc(hidden)]
pub fn empty_harvest_next(wait_ok: bool) -> EmptyHarvest {
    if wait_ok {
        EmptyHarvest::Retry
    } else {
        EmptyHarvest::Fail
    }
}

#[doc(hidden)]
pub fn pread_batch_on_session_inner(
    session: &mut crate::uring_session::UringSession,
    ops: &mut [ReadOp<'_>],
    total_nonempty: usize,
) -> bool {
    if session.begin_batch().is_err() {
        return false;
    }
    let epoch = session.epoch();
    let n = ops.len();
    let mut next = 0usize;
    let mut completed = 0usize;

    while completed < total_nonempty {
        while next < n {
            if session.free_sq() > 0 {
                if ops[next].buf.is_empty() {
                    next += 1;
                    continue;
                }
                let fd = ops[next].fd;
                let offset = ops[next].offset;
                let ud = crate::uring_session::pack_ud(
                    crate::uring_session::KIND_BULK_PREAD,
                    epoch,
                    next as u32,
                );
                // SAFETY: caller owns each `buf` until `pread_batch` returns.
                if unsafe { session.push_pread(fd, offset, ops[next].buf, ud) }.is_err() {
                    if session.in_flight() == 0 {
                        let _ = session.drain_all();
                        return false;
                    }
                    break;
                }
                next += 1;
            } else {
                break;
            }
        }
        session.sync_submission();

        if session.in_flight() == 0 {
            break;
        }

        let cqes = match session.harvest_ready() {
            Ok(c) => c,
            Err(_) => {
                let _ = session.drain_all();
                return false;
            }
        };
        if cqes.is_empty() {
            match empty_harvest_next(session.submit_and_wait_one().is_ok()) {
                EmptyHarvest::Retry => continue,
                EmptyHarvest::Fail => {
                    let _ = session.drain_all();
                    return false;
                }
            }
        } else if session.submit().is_err() {
            let _ = session.drain_all();
            return false;
        }

        for (ud, res) in cqes {
            let (kind, ep, slot) = crate::uring_session::unpack_ud(ud);
            if kind != crate::uring_session::KIND_BULK_PREAD {
                session.poison();
                let _ = session.drain_all();
                return false;
            }
            if ep != epoch {
                session.poison();
                let _ = session.drain_all();
                return false;
            }
            let i = slot as usize;
            if i < ops.len() {
                ops[i].result = res;
            }
            completed += 1;
        }
    }

    for op in ops.iter_mut() {
        if !op.buf.is_empty() && op.result == i32::MIN {
            op.result = -5; // EIO
        }
    }
    session.drain_all().is_ok()
}

/// Pipelined bulk pwrite — same fill/harvest shape as [`pread_batch_uring`].
#[doc(hidden)]
pub fn pwrite_batch_uring(ops: &mut [WriteOp<'_>]) -> bool {
    for op in ops.iter_mut() {
        op.result = if op.buf.is_empty() { 0 } else { i32::MIN };
    }
    let total_nonempty = ops.iter().filter(|o| !o.buf.is_empty()).count();
    if total_nonempty == 0 {
        return true;
    }

    // Same policy as pread_batch_uring: mid-wave fail does not disable uring.
    match with_bulk_session(|session| pwrite_batch_on_session(session, ops, total_nonempty)) {
        Some(true) => true,
        Some(false) => false,
        None => false,
    }
}

#[doc(hidden)]
pub fn pwrite_batch_on_session(
    session: &mut crate::uring_session::UringSession,
    ops: &mut [WriteOp<'_>],
    total_nonempty: usize,
) -> bool {
    if session.begin_batch().is_err() {
        return false;
    }
    let epoch = session.epoch();
    let n = ops.len();
    let mut next = 0usize;
    let mut completed = 0usize;

    while completed < total_nonempty {
        while next < n {
            if session.free_sq() > 0 {
                if ops[next].buf.is_empty() {
                    next += 1;
                    continue;
                }
                let fd = ops[next].fd;
                let offset = ops[next].offset;
                let ud = crate::uring_session::pack_ud(
                    crate::uring_session::KIND_BULK_PWRITE,
                    epoch,
                    next as u32,
                );
                // SAFETY: caller owns each `buf` until `pwrite_batch` returns.
                if unsafe { session.push_pwrite(fd, offset, ops[next].buf, ud) }.is_err() {
                    if session.in_flight() == 0 {
                        let _ = session.drain_all();
                        return false;
                    }
                    break;
                }
                next += 1;
            } else {
                break;
            }
        }
        session.sync_submission();

        if session.in_flight() == 0 {
            break;
        }

        let cqes = match session.harvest_ready() {
            Ok(c) => c,
            Err(_) => {
                let _ = session.drain_all();
                return false;
            }
        };
        if cqes.is_empty() {
            match empty_harvest_next(session.submit_and_wait_one().is_ok()) {
                EmptyHarvest::Retry => continue,
                EmptyHarvest::Fail => {
                    let _ = session.drain_all();
                    return false;
                }
            }
        } else if session.submit().is_err() {
            let _ = session.drain_all();
            return false;
        }

        for (ud, res) in cqes {
            let (kind, ep, slot) = crate::uring_session::unpack_ud(ud);
            if kind != crate::uring_session::KIND_BULK_PWRITE {
                session.poison();
                let _ = session.drain_all();
                return false;
            }
            if ep != epoch {
                session.poison();
                let _ = session.drain_all();
                return false;
            }
            let i = slot as usize;
            if i < ops.len() {
                ops[i].result = res;
            }
            completed += 1;
        }
    }

    let ok = finish_pwrite_wave(ops);
    if session.drain_all().is_err() {
        return false;
    }
    ok
}

/// `sync_data` every handle on the configured bulk-IO session, all in
/// flight at once: io_uring datasync `FSYNC` ops, the shared pool's workers,
/// or IOCP (which flushes inline). Returns each handle's 0 or negated errno.
///
/// `None` when no session runs (`RBITCOIN_IO=pread`, or it did not open)
/// or the batch failed before it submitted a sync; the caller syncs one at
/// a time.
///
/// A submitted sync may have taken the file description's writeback error,
/// and a retry on the same fd then returns 0. So once one is submitted, a
/// failed batch reports every submitted sync it did not hear back from as
/// EIO, and `i32::MIN` for one it never pushed (the caller syncs those).
#[doc(hidden)]
pub fn sync_data_batch(handles: &[IoHandle]) -> Option<Vec<i32>> {
    if handles.is_empty() {
        return Some(Vec::new());
    }
    if !io_uring_enabled() {
        return None;
    }
    with_bulk_session(|session| sync_data_batch_on_session(session, handles)).flatten()
}

#[doc(hidden)]
pub fn sync_data_batch_on_session(
    session: &mut crate::uring_session::UringSession,
    handles: &[IoHandle],
) -> Option<Vec<i32>> {
    use crate::uring_session::{pack_ud, unpack_ud, KIND_BULK_FSYNC};
    session.begin_batch().ok()?;
    let epoch = session.epoch();
    let n = handles.len();
    let mut res = vec![i32::MIN; n];
    let mut next = 0usize;
    let mut completed = 0usize;
    while completed < n {
        while next < n {
            if session.free_sq() > 0 {
                let ud = pack_ud(KIND_BULK_FSYNC, epoch, next as u32);
                if session.push_sync_data(handles[next], ud).is_err() {
                    if session.in_flight() == 0 {
                        return sync_batch_abandoned(session, res, next);
                    }
                    break;
                }
                next += 1;
            } else {
                break;
            }
        }
        session.sync_submission();
        let cqes = match session.harvest_ready() {
            Ok(c) => c,
            Err(_) => {
                return sync_batch_abandoned(session, res, next);
            }
        };
        if cqes.is_empty() {
            match empty_harvest_next(session.submit_and_wait_one().is_ok()) {
                EmptyHarvest::Retry => continue,
                EmptyHarvest::Fail => {
                    return sync_batch_abandoned(session, res, next);
                }
            }
        }
        for (ud, r) in cqes {
            let (kind, ep, slot) = unpack_ud(ud);
            let i = slot as usize;
            if kind != KIND_BULK_FSYNC || ep != epoch || i >= n || res[i] != i32::MIN {
                session.poison();
                return sync_batch_abandoned(session, res, next);
            }
            res[i] = r;
            completed += 1;
        }
    }
    let _ = session.drain_all();
    Some(res)
}

/// Drain a failed sync batch. Nothing submitted: `None`, the caller may
/// sync one at a time. Otherwise see [`abandoned_sync_results`].
fn sync_batch_abandoned(
    session: &mut crate::uring_session::UringSession,
    res: Vec<i32>,
    submitted: usize,
) -> Option<Vec<i32>> {
    let _ = session.drain_all();
    if submitted == 0 {
        return None;
    }
    Some(abandoned_sync_results(res, submitted))
}

/// Results of a sync batch that failed after `submitted` pushes (in index
/// order). A submitted sync with no result is EIO: it may have taken the
/// writeback error. One never pushed stays `i32::MIN`, for the caller to
/// sync itself.
#[doc(hidden)]
pub fn abandoned_sync_results(mut res: Vec<i32>, submitted: usize) -> Vec<i32> {
    for r in res.iter_mut().take(submitted) {
        if *r == i32::MIN {
            *r = -5;
        }
    }
    res
}

/// Unfilled or failed pwrite ops are not success. Caller libc-retries.
#[doc(hidden)]
pub fn finish_pwrite_wave(ops: &mut [WriteOp<'_>]) -> bool {
    let mut any_fail = false;
    for op in ops.iter_mut() {
        if !op.buf.is_empty() && op.result == i32::MIN {
            op.result = -5;
            any_fail = true;
        }
        if op.result < 0 {
            any_fail = true;
        }
    }
    !any_fail
}

/// How long a fallback batch reads on the calling thread before it starts
/// workers. Starting them costs more than a small batch of cached reads; a
/// batch that waits on the disk passes this within a few reads.
const PREAD_INLINE: std::time::Duration = std::time::Duration::from_micros(200);

/// Fewest unread ops worth a worker start.
const PREAD_SPREAD_MIN: usize = 8;

#[doc(hidden)]
pub fn pread_batch_fallback(ops: &mut [ReadOp<'_>]) {
    pread_batch_spread(ops, bulk_io_workers(), PREAD_INLINE);
}

/// Read on the calling thread for `inline`, then split what is left over
/// `workers` threads. Returns the threads started.
#[doc(hidden)]
pub fn pread_batch_spread(
    ops: &mut [ReadOp<'_>],
    workers: usize,
    inline: std::time::Duration,
) -> usize {
    let started = std::time::Instant::now();
    let mut next = 0;
    while let Some(op) = ops.get_mut(next) {
        pread_one(op);
        next += 1;
        if workers > 1 && ops.len() - next >= PREAD_SPREAD_MIN && started.elapsed() >= inline {
            break;
        }
    }
    let rest = &mut ops[next..];
    if rest.is_empty() {
        return 0;
    }
    let chunk = rest.len().div_ceil(workers);
    std::thread::scope(|scope| {
        let started: Vec<_> = rest
            .chunks_mut(chunk)
            .map(|piece| scope.spawn(|| piece.iter_mut().for_each(pread_one)))
            .collect();
        started.len()
    })
}

#[doc(hidden)]
pub fn pread_one(op: &mut ReadOp<'_>) {
    if op.buf.is_empty() {
        op.result = 0;
        return;
    }
    op.result = op.fd.pread_full(op.offset, op.buf);
}

#[doc(hidden)]
pub fn pwrite_batch_fallback(ops: &mut [WriteOp<'_>]) {
    for op in ops.iter_mut() {
        pwrite_one(op);
    }
}

#[doc(hidden)]
pub fn pwrite_one(op: &mut WriteOp<'_>) {
    if op.buf.is_empty() {
        op.result = 0;
        return;
    }
    let mut got = 0usize;
    while got < op.buf.len() {
        let n = op.fd.pwrite(op.offset + got as u64, &op.buf[got..]);
        if n < 0 {
            op.result = n;
            return;
        }
        if n == 0 {
            op.result = got as i32;
            return;
        }
        got += n as usize;
    }
    op.result = got as i32;
}
