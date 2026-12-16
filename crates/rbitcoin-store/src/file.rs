//! Growable table files with a common header — **fd-only** pread/pwrite transport.
//!
//! See [`docs/io-modality.md`](../../../../docs/io-modality.md) for the bulk-IO vs
//! table-transport split and the L0/L1/L2 RAM tiers.
//!
//! # Transport
//!
//! All payload IO uses **pread/pwrite** on a file descriptor. The process never
//! maps multi‑GiB table images (`memmap2` / `MmapMut` removed). Hot pages live in
//! the kernel page cache. Capacity grows via fallocate / `SetFileInformationByHandle`
//! (Windows) / `set_len` (Unix). Windows table handles are `FILE_FLAG_OVERLAPPED`;
//! create/open/grow never use std `Read`/`Write`/`Seek`.
//!
//! # Publish order (complete-or-fail units)
//!
//! 1. Ensure capacity (fallocate).
//! 2. Write full payload bytes (`pwrite` loop until complete or error).
//! 3. Publish `published_len` (Release) only after payload is fully written.
//! 4. Persist HWM (one 8-byte pwrite of that length).
//!
//! Readers never consume past `published_len`. A crash mid-payload leaves HWM
//! at the previous value; re-drive rebuilds from body queue / re-append.
//! A multi-file append can advance RAM without that pwrite when an earlier
//! header pwrite failed. `flush` then keeps the previous header. A locator
//! file remembers that previous end and retries it before a later append
//! publishes.
//!
//! # Concurrency
//!
//! - **Published logical length** is an `AtomicU64` (Acquire/Release).
//! - `File` is locked only for grow (fallocate / Windows EOF / `set_len`),
//!   `flush`'s `sync_data`, and fadvise. `sync_data_only` uses the read fd.
//! - Roles (see `docs/concurrency.md`): at most one appender and
//!   one annotator; N concurrent readers of published ranges.

use crate::durability::Durable as _;
use crate::error::StoreError;
use crate::io_handle::IoHandle;
use rbitcoin_primitives::{le_u64, schema_file_openable, TableKind, SCHEMA_VERSION, STORE_MAGIC};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Mutex;

pub const FILE_HEADER_LEN: usize = 16;

/// Bytes [`TableFile::create`] leaves past the header. A longer file is payload.
pub(crate) const CREATE_FILE_SLACK: u64 = 64;

/// Block multiple used when releasing excess preallocated tail bytes.
const PREALLOC_TRIM_BLOCK: u64 = 4096;

/// Sibling `{filename}.tmp` next to `path` (keeps compound suffixes like `.idx`).
pub fn tmp_sidecar_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .unwrap_or_else(|| std::ffi::OsStr::new("file"))
        .to_os_string();
    name.push(".tmp");
    match path.parent() {
        Some(parent) => parent.join(name),
        None => PathBuf::from(name),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TmpSync {
    None,
    /// File `sync_all` only. The caller syncs the parent directory.
    File,
    /// File `sync_all`, then `fsync` the parent directory.
    FileAndDir,
}

/// Write `bytes` to a sibling tmp, then rename over `path`. No `sync_all`.
pub fn write_tmp_rename(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    write_tmp_synced(path, TmpSync::None, |f| {
        f.write_all(bytes).map_err(|e| StoreError::io(path, e))
    })
}

/// Write `bytes` to a sibling tmp, `sync_all`, then rename over `path`.
pub fn write_synced_tmp_rename(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    write_synced_tmp_rename_then(path, bytes, || Ok(()))
}

/// Sync the temp file, run `after_sync`, then rename over `path`.
///
/// `after_sync` drops a page guard that still names `path`. The new bytes
/// are durable before that drop, and the live name changes only after it.
pub fn write_synced_tmp_rename_then<F>(
    path: &Path,
    bytes: &[u8],
    after_sync: F,
) -> Result<(), StoreError>
where
    F: FnOnce() -> Result<(), StoreError>,
{
    write_named_tmp(
        &tmp_sidecar_path(path),
        path,
        TmpSync::FileAndDir,
        false,
        |f| f.write_all(bytes).map_err(|e| StoreError::io(path, e)),
        after_sync,
    )
}

/// Write `bytes` to a sibling tmp and `sync_all` the file before rename.
///
/// The parent directory is left unsynced so a batch can fsync it once.
pub fn write_file_synced_tmp_rename(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    write_tmp_synced(path, TmpSync::File, |f| {
        f.write_all(bytes).map_err(|e| StoreError::io(path, e))
    })
}

/// Write a small [`TableKind::ArrayLink`] table holding `payload` after its
/// header, through a synced tmp and a rename. The name appears only with
/// its bytes durable, so a crash leaves the whole file or none.
pub fn write_meta_file(path: &Path, payload: &[u8]) -> Result<(), StoreError> {
    let logical = FILE_HEADER_LEN as u64 + payload.len() as u64;
    let mut bytes = encode_leading_header(TableKind::ArrayLink, logical).to_vec();
    bytes.extend_from_slice(payload);
    write_synced_tmp_rename(path, &bytes)
}

/// Stream `write` into a sibling tmp, `sync_all`, then rename over `path`.
///
/// The durable name is not created or truncated until rename.
pub fn write_synced_tmp_file<F>(path: &Path, write: F) -> Result<(), StoreError>
where
    F: FnOnce(&mut File) -> Result<(), StoreError>,
{
    write_tmp_synced(path, TmpSync::FileAndDir, write)
}

/// [`write_synced_tmp_file`] for a secret: on Unix the temp is created
/// `0600`, so no other user can open it before or after the first byte. A
/// stale temp is removed first; `O_CREAT` would keep its mode.
pub fn write_private_synced_tmp_file<F>(path: &Path, write: F) -> Result<(), StoreError>
where
    F: FnOnce(&mut File) -> Result<(), StoreError>,
{
    write_tmp_with(path, TmpSync::FileAndDir, true, write)
}

fn write_tmp_synced<F>(path: &Path, sync: TmpSync, write: F) -> Result<(), StoreError>
where
    F: FnOnce(&mut File) -> Result<(), StoreError>,
{
    write_tmp_with(path, sync, false, write)
}

/// Write `bytes` to `tmp`, `sync_all`, then rename over `path`.
///
/// Use when the caller may have several writers for one `path`: each passes
/// its own `tmp` name, so one writer cannot truncate another's staging file.
/// `tmp` must be on the same filesystem as `path` for the rename to be atomic.
pub fn write_synced_tmp_rename_at(tmp: &Path, path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    write_named_tmp(
        tmp,
        path,
        TmpSync::FileAndDir,
        false,
        |f| f.write_all(bytes).map_err(|e| StoreError::io(path, e)),
        || Ok(()),
    )
}

fn write_tmp_with<F>(path: &Path, sync: TmpSync, private: bool, write: F) -> Result<(), StoreError>
where
    F: FnOnce(&mut File) -> Result<(), StoreError>,
{
    write_named_tmp(&tmp_sidecar_path(path), path, sync, private, write, || {
        Ok(())
    })
}

fn write_named_tmp<F, A>(
    tmp: &Path,
    path: &Path,
    sync: TmpSync,
    private: bool,
    write: F,
    after_sync: A,
) -> Result<(), StoreError>
where
    F: FnOnce(&mut File) -> Result<(), StoreError>,
    A: FnOnce() -> Result<(), StoreError>,
{
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| StoreError::io(parent, e))?;
        }
    }
    {
        let mut f = open_tmp(tmp, private).map_err(|e| StoreError::io(tmp, e))?;
        write(&mut f)?;
        if sync != TmpSync::None {
            f.durable_sync_all().map_err(|e| StoreError::io(tmp, e))?;
        }
    }
    after_sync()?;
    std::fs::rename(tmp, path).map_err(|e| StoreError::io(path, e))?;
    if sync == TmpSync::FileAndDir {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fsync_parent_dir(parent).map_err(|e| StoreError::io(parent, e))?;
            }
        }
    }
    Ok(())
}

fn open_tmp(tmp: &Path, private: bool) -> std::io::Result<File> {
    if !private {
        return File::create(tmp);
    }
    match std::fs::remove_file(tmp) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    opts.open(tmp)
}

/// `Corrupt` when `path` is already present. `msg` names that file.
pub(crate) fn refuse_if_present(path: &Path, msg: &'static str) -> Result<(), StoreError> {
    if path.try_exists().map_err(|e| StoreError::io(path, e))? {
        return Err(StoreError::Corrupt(msg));
    }
    Ok(())
}

/// `fsync` the directory so a renamed dirent survives a crash.
///
/// Windows denies a directory handle (`ERROR_ACCESS_DENIED`), including with
/// backup semantics. The file itself was already `sync_all`'d before rename.
pub fn fsync_parent_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(debug_assertions)]
    if crate::io_handle::take_fail_dir_sync_on_thread() {
        return Err(std::io::Error::other("injected directory sync failure"));
    }
    #[cfg(unix)]
    {
        let result = std::fs::File::open(dir)?.durable_sync_all();
        #[cfg(debug_assertions)]
        if result.is_ok() {
            note_fsynced_dir(dir);
        }
        result
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

/// Record directories passed to [`fsync_parent_dir`] on this thread, and
/// table files [`TableFile::sync_data_only`] synced, in order.
///
/// Debug tests use this to check that `store/` is synced after
/// `seqsigwit.keep` exists, or that a header is synced before its name.
/// A release build does not record.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_fsync_dir_trace() {
    FSYNC_TRACE.with(|on| on.set(true));
    FSYNC_DIRS.with(|dirs| dirs.borrow_mut().clear());
}

/// Stop recording and return the directories synced since [`arm_fsync_dir_trace`].
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn take_fsynced_dirs() -> Vec<PathBuf> {
    FSYNC_TRACE.with(|on| on.set(false));
    FSYNC_DIRS.with(|dirs| std::mem::take(&mut *dirs.borrow_mut()))
}

#[cfg(debug_assertions)]
thread_local! {
    static FSYNC_TRACE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FSYNC_DIRS: std::cell::RefCell<Vec<PathBuf>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// One write [`arm_write_trace`] recorded.
#[cfg(debug_assertions)]
#[doc(hidden)]
#[derive(Clone, Debug)]
pub enum TracedWrite {
    /// A positional write of `len` bytes at `offset`.
    Write {
        path: PathBuf,
        offset: u64,
        len: u64,
    },
    /// A length change to `len`.
    SetLen { path: PathBuf, len: u64 },
}

/// Record every positional write and length change of a table file on this
/// thread. Crash tests tear the blocks these touched. A release build does
/// not record.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_write_trace() {
    WRITE_TRACE.with(|t| *t.borrow_mut() = Some(Vec::new()));
}

/// Stop recording and return the writes since [`arm_write_trace`].
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn take_write_trace() -> Vec<TracedWrite> {
    WRITE_TRACE.with(|t| t.borrow_mut().take().unwrap_or_default())
}

#[cfg(debug_assertions)]
fn note_write(w: TracedWrite) {
    WRITE_TRACE.with(|t| {
        if let Some(trace) = t.borrow_mut().as_mut() {
            trace.push(w);
        }
    });
}

#[cfg(debug_assertions)]
thread_local! {
    static WRITE_TRACE: std::cell::RefCell<Option<Vec<TracedWrite>>> =
        const { std::cell::RefCell::new(None) };
}

// Only Unix calls this. Windows `fsync_parent_dir` is a no-op, and a
// private helper with no caller fails `-D warnings` there.
#[cfg(all(debug_assertions, unix))]
fn note_fsynced_dir(dir: &Path) {
    if FSYNC_TRACE.with(|on| on.get()) {
        FSYNC_DIRS.with(|dirs| dirs.borrow_mut().push(dir.to_path_buf()));
    }
}

/// One sync barrier: the files it waits on, and the header length of each
/// watched path at the moment the wait starts.
#[cfg(debug_assertions)]
#[doc(hidden)]
#[derive(Debug)]
pub struct SyncBarrier {
    pub synced: Vec<PathBuf>,
    pub headers: Vec<(PathBuf, u64)>,
}

#[cfg(debug_assertions)]
thread_local! {
    static SYNC_BARRIER_TRACE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SYNC_BARRIER_WATCH: std::cell::RefCell<Vec<PathBuf>> =
        const { std::cell::RefCell::new(Vec::new()) };
    static SYNC_BARRIERS: std::cell::RefCell<Vec<SyncBarrier>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Record each later sync barrier on this thread until [`take_sync_barrier_trace`].
///
/// `watch` is snapshotted at every barrier, including files the barrier does
/// not sync, so a test can see a length that has not been written yet.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_sync_barrier_trace(watch: &[PathBuf]) {
    SYNC_BARRIER_TRACE.with(|on| on.set(true));
    SYNC_BARRIER_WATCH.with(|w| *w.borrow_mut() = watch.to_vec());
    SYNC_BARRIERS.with(|b| b.borrow_mut().clear());
}

/// Stop recording and return the barriers since [`arm_sync_barrier_trace`].
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn take_sync_barrier_trace() -> Vec<SyncBarrier> {
    SYNC_BARRIER_TRACE.with(|on| on.set(false));
    SYNC_BARRIERS.with(|b| std::mem::take(&mut *b.borrow_mut()))
}

#[cfg(debug_assertions)]
fn header_u64(path: &Path) -> u64 {
    use std::io::{Read, Seek, SeekFrom};
    let Ok(mut file) = std::fs::File::open(path) else {
        return 0;
    };
    if file.seek(SeekFrom::Start(8)).is_err() {
        return 0;
    }
    let mut bytes = [0u8; 8];
    if file.read_exact(&mut bytes).is_err() {
        return 0;
    }
    u64::from_le_bytes(bytes)
}

#[cfg(debug_assertions)]
fn note_sync_barrier(paths: &[&Path]) {
    if !SYNC_BARRIER_TRACE.with(|on| on.get()) {
        return;
    }
    let headers = SYNC_BARRIER_WATCH.with(|watch| {
        watch
            .borrow()
            .iter()
            .map(|path| (path.clone(), header_u64(path)))
            .collect()
    });
    SYNC_BARRIERS.with(|barriers| {
        barriers.borrow_mut().push(SyncBarrier {
            synced: paths.iter().map(|path| path.to_path_buf()).collect(),
            headers,
        });
    });
}

/// Trailing-header tables (`tx.head`): 16-byte store identity + 16-byte layout
/// extension (bits / entry width / generation). Slots still start at file offset 0
/// so probe pages stay OS-page-aligned.
pub const TRAILING_FOOTER_LEN: usize = 32;

pub struct TableFile {
    pub path: PathBuf,
    /// Grow / fsync / fadvise only — not on the pread/pwrite hot path.
    pub file: Mutex<File>,
    /// Cloned FD for lock-free [`pread`](Self::pread_at) / io_uring bulk reads.
    pub read_file: File,
    /// Logical length including header/trailer (published HWM).
    pub published_len: AtomicU64,
    /// Non-zero: `flush` persists this length instead of `published_len`.
    /// Set when RAM advances without a header write, so a later flush cannot
    /// name bytes whose locator header did not land. Zero follows `published_len`.
    header_cap: AtomicU64,
    /// File capacity. Always ≥ published; grown via fallocate without mapping.
    pub file_cap: AtomicU64,
    /// When true: [`TRAILING_FOOTER_LEN`]-byte magic+HWM+layout trailer is at
    /// **end** of published range; data starts at offset 0 (page-aligned probes).
    pub trailing_header: bool,
    /// Layout extension for trailing footers (address-head bits/gen).
    pub trailing_ext: [u8; 16],
    pub kind: TableKind,
    /// Payload/HWM written since last successful `sync_data` (Class C barrier skip).
    pub needs_sync: AtomicBool,
    /// Header still names a longer end than `published_len`. A grow must store
    /// the short end before it extends the file, or open loads the old end.
    hwm_behind: AtomicBool,
    /// A failed [`crate::page_guard::commit_appends`] may have published a
    /// length its group's other files do not match. Every write is refused
    /// until reopen; reads go on.
    poisoned: AtomicBool,
    /// One flusher at a time, so a second never returns before the first's sync.
    pub flush_lock: Mutex<()>,
    /// [`GrowPolicy`] as u8. Idx uses 1 MiB; SH body uses 64 KiB; Class A slabs.
    pub grow_policy: AtomicU8,
    /// [`ReadAdvice`] as u8: the last advice [`Self::advise_reads`] set.
    read_advice: AtomicU8,
}

/// File capacity growth. SH body must not inherit Class A 64–256 MiB slabs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum GrowPolicy {
    /// Double until 64 MiB, then 256 MiB headroom / 64 MiB steps.
    Slab = 0,
    /// `need + 1 MiB` (idx / dense u32).
    Tight1MiB = 1,
    /// Round `need` up to 64 KiB (SH shard / ovf body).
    Align64k = 2,
    /// Never reserve: the header names a logical end the file need not
    /// reach, and a write past the file's end extends it (`spent.body`).
    Sparse = 3,
}

#[cfg(windows)]
pub(crate) const FILE_FLAG_OVERLAPPED: u32 = 0x4000_0000;

#[doc(hidden)]
pub fn table_open_opts() -> OpenOptions {
    let mut o = OpenOptions::new();
    o.read(true).write(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        o.custom_flags(FILE_FLAG_OVERLAPPED);
    }
    o
}

pub fn leading_header_bytes(kind: TableKind, logical: u64) -> [u8; FILE_HEADER_LEN] {
    encode_leading_header(kind, logical)
}

#[doc(hidden)]
pub fn encode_leading_header(kind: TableKind, logical: u64) -> [u8; FILE_HEADER_LEN] {
    let mut header = [0u8; FILE_HEADER_LEN];
    header[0..4].copy_from_slice(&STORE_MAGIC);
    header[4..6].copy_from_slice(&SCHEMA_VERSION.to_le_bytes());
    header[6..8].copy_from_slice(&kind.as_u16().to_le_bytes());
    header[8..16].copy_from_slice(&logical.to_le_bytes());
    header
}

/// Complete positional write. Safe on Windows `FILE_FLAG_OVERLAPPED` handles
/// (std `Write` / `WriteFile` with a NULL `OVERLAPPED` is os error 87).
pub fn handle_pwrite_all(
    file: &File,
    path: &Path,
    offset: u64,
    bytes: &[u8],
) -> Result<(), StoreError> {
    if bytes.is_empty() {
        return Ok(());
    }
    rbitcoin_primitives::assert_not_script_worker("store write");
    #[cfg(debug_assertions)]
    note_write(TracedWrite::Write {
        path: path.to_path_buf(),
        offset,
        len: bytes.len() as u64,
    });
    let handle = IoHandle::from_file(file);
    let mut done = 0usize;
    while done < bytes.len() {
        let rc = handle.pwrite(offset + done as u64, &bytes[done..]);
        if rc < 0 {
            return Err(StoreError::io(path, std::io::Error::from_raw_os_error(-rc)));
        }
        if rc == 0 {
            return Err(StoreError::io(
                path,
                std::io::Error::new(std::io::ErrorKind::WriteZero, "pwrite returned 0"),
            ));
        }
        done += rc as usize;
    }
    Ok(())
}

/// Complete positional read. Safe on Windows `FILE_FLAG_OVERLAPPED` handles
/// (std `Read` / `ReadFile` with a NULL `OVERLAPPED` is os error 87).
pub fn handle_pread_all(
    file: &File,
    path: &Path,
    offset: u64,
    buf: &mut [u8],
) -> Result<(), StoreError> {
    if buf.is_empty() {
        return Ok(());
    }
    rbitcoin_primitives::assert_not_script_worker("store read");
    let handle = IoHandle::from_file(file);
    let mut done = 0usize;
    while done < buf.len() {
        let rc = handle.pread(offset + done as u64, &mut buf[done..]);
        if rc < 0 {
            return Err(StoreError::io(path, std::io::Error::from_raw_os_error(-rc)));
        }
        if rc == 0 {
            return Err(StoreError::io(
                path,
                std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "pread short"),
            ));
        }
        done += rc as usize;
    }
    Ok(())
}

#[doc(hidden)]
pub fn set_file_len(file: &File, path: &Path, new_len: u64) -> Result<(), StoreError> {
    #[cfg(debug_assertions)]
    note_write(TracedWrite::SetLen {
        path: path.to_path_buf(),
        len: new_len,
    });
    #[cfg(windows)]
    {
        crate::io_handle::win_set_eof(file, new_len).map_err(|e| StoreError::io(path, e))
    }
    #[cfg(not(windows))]
    {
        file.set_len(new_len).map_err(|e| StoreError::io(path, e))
    }
}

impl TableFile {
    pub fn create(path: impl Into<PathBuf>, kind: TableKind) -> Result<Self, StoreError> {
        let path = path.into();
        let file = table_open_opts()
            .create_new(true)
            .open(&path)
            .map_err(|e| StoreError::io(&path, e))?;

        let header = encode_leading_header(kind, FILE_HEADER_LEN as u64);
        let initial = FILE_HEADER_LEN as u64 + CREATE_FILE_SLACK;
        // Capacity first, then header via overlapped-safe pwrite (not std Write).
        set_file_len(&file, &path, initial)?;
        handle_pwrite_all(&file, &path, 0, &header)?;
        #[cfg(feature = "write-probe")]
        crate::write_probe::created_leading(&path);
        let read_file = file.try_clone().map_err(|e| StoreError::io(&path, e))?;

        Ok(Self {
            path,
            file: Mutex::new(file),
            read_file,
            published_len: AtomicU64::new(FILE_HEADER_LEN as u64),
            header_cap: AtomicU64::new(0),
            file_cap: AtomicU64::new(initial),
            trailing_header: false,
            trailing_ext: [0u8; 16],
            kind,
            needs_sync: AtomicBool::new(false),
            hwm_behind: AtomicBool::new(false),
            poisoned: AtomicBool::new(false),
            flush_lock: Mutex::new(()),
            grow_policy: AtomicU8::new(GrowPolicy::Slab as u8),
            read_advice: AtomicU8::new(ReadAdvice::Normal as u8),
        })
    }

    /// Create a table whose **data starts at offset 0** and a
    /// [`TRAILING_FOOTER_LEN`]-byte footer sits at the **end** of published length.
    pub fn create_trailing_header(
        path: impl Into<PathBuf>,
        kind: TableKind,
    ) -> Result<Self, StoreError> {
        let path = path.into();
        let file = table_open_opts()
            .create_new(true)
            .open(&path)
            .map_err(|e| StoreError::io(&path, e))?;
        let initial = TRAILING_FOOTER_LEN as u64;
        set_file_len(&file, &path, initial)?;
        #[cfg(feature = "write-probe")]
        crate::write_probe::created_trailing(&path);
        let read_file = file.try_clone().map_err(|e| StoreError::io(&path, e))?;
        let s = Self {
            path,
            file: Mutex::new(file),
            read_file,
            published_len: AtomicU64::new(initial),
            header_cap: AtomicU64::new(0),
            file_cap: AtomicU64::new(initial),
            trailing_header: true,
            trailing_ext: [0u8; 16],
            kind,
            needs_sync: AtomicBool::new(false),
            hwm_behind: AtomicBool::new(false),
            poisoned: AtomicBool::new(false),
            flush_lock: Mutex::new(()),
            grow_policy: AtomicU8::new(GrowPolicy::Slab as u8),
            read_advice: AtomicU8::new(ReadAdvice::Normal as u8),
        };
        s.write_trailer(initial)?;
        Ok(s)
    }

    pub fn open_trailing_header(
        path: impl Into<PathBuf>,
        kind: TableKind,
        data_bytes: u64,
    ) -> Result<(Self, [u8; 16]), StoreError> {
        let path = path.into();
        let file = table_open_opts()
            .open(&path)
            .map_err(|e| StoreError::io(&path, e))?;
        let file_len = file.metadata().map_err(|e| StoreError::io(&path, e))?.len();
        let expect = data_bytes.saturating_add(TRAILING_FOOTER_LEN as u64);
        if file_len < expect {
            return Err(StoreError::Corrupt("trailing-header table short"));
        }
        let mut footer = [0u8; TRAILING_FOOTER_LEN];
        handle_pread_all(&file, &path, data_bytes, &mut footer)?;
        if footer[0..4] != STORE_MAGIC {
            return Err(StoreError::BadMagic);
        }
        let ver = u16::from_le_bytes([footer[4], footer[5]]);
        if !schema_file_openable(ver) {
            return Err(StoreError::BadSchema(ver));
        }
        let got = u16::from_le_bytes([footer[6], footer[7]]);
        if got != kind.as_u16() {
            return Err(StoreError::BadKind {
                expected: kind.as_u16(),
                got,
            });
        }
        let mut trailing_ext = [0u8; 16];
        trailing_ext.copy_from_slice(&footer[16..32]);
        let logical = expect;
        #[cfg(feature = "write-probe")]
        crate::write_probe::opened_trailing(&path, logical);
        let read_file = file.try_clone().map_err(|e| StoreError::io(&path, e))?;
        Ok((
            Self {
                path,
                file: Mutex::new(file),
                read_file,
                published_len: AtomicU64::new(logical),
                header_cap: AtomicU64::new(0),
                file_cap: AtomicU64::new(file_len.max(logical)),
                trailing_header: true,
                trailing_ext,
                kind,
                needs_sync: AtomicBool::new(false),
                hwm_behind: AtomicBool::new(false),
                poisoned: AtomicBool::new(false),
                flush_lock: Mutex::new(()),
                grow_policy: AtomicU8::new(GrowPolicy::Slab as u8),
                read_advice: AtomicU8::new(ReadAdvice::Normal as u8),
            },
            trailing_ext,
        ))
    }

    pub fn open_trailing_header_from_end(
        path: impl Into<PathBuf>,
        kind: TableKind,
    ) -> Result<(Self, [u8; 16]), StoreError> {
        let (path, data_bytes) = Self::trailing_footer_data_bytes(path, kind)?;
        Self::open_trailing_header(path, kind, data_bytes)
    }

    #[doc(hidden)]
    pub fn trailing_footer_data_bytes(
        path: impl Into<PathBuf>,
        kind: TableKind,
    ) -> Result<(PathBuf, u64), StoreError> {
        let path = path.into();
        let file = table_open_opts()
            .open(&path)
            .map_err(|e| StoreError::io(&path, e))?;
        let file_len = file.metadata().map_err(|e| StoreError::io(&path, e))?.len();
        if file_len < TRAILING_FOOTER_LEN as u64 {
            return Err(StoreError::Corrupt("trailing-header table short"));
        }
        let mut footer = [0u8; TRAILING_FOOTER_LEN];
        handle_pread_all(
            &file,
            &path,
            file_len - TRAILING_FOOTER_LEN as u64,
            &mut footer,
        )?;
        if footer[0..4] != STORE_MAGIC {
            return Err(StoreError::BadMagic);
        }
        let ver = u16::from_le_bytes([footer[4], footer[5]]);
        if !schema_file_openable(ver) {
            return Err(StoreError::BadSchema(ver));
        }
        let got = u16::from_le_bytes([footer[6], footer[7]]);
        if got != kind.as_u16() {
            return Err(StoreError::BadKind {
                expected: kind.as_u16(),
                got,
            });
        }
        let logical = le_u64!(footer, 8);
        if logical < TRAILING_FOOTER_LEN as u64 || logical > file_len {
            return Err(StoreError::Corrupt("trailing-header logical length"));
        }
        let data_bytes = logical - TRAILING_FOOTER_LEN as u64;
        Ok((path, data_bytes))
    }

    pub fn set_trailing_ext(&mut self, ext: [u8; 16]) -> Result<(), StoreError> {
        if !self.trailing_header {
            return Err(StoreError::Corrupt(
                "set_trailing_ext on leading-header file",
            ));
        }
        self.trailing_ext = ext;
        let logical = self.published_len.load(Ordering::Acquire);
        self.write_trailer(logical)?;
        // `write_trailer` pwrites the footer and does not mark the file dirty.
        // The next `flush` must sync this extension (the snapshot generation).
        self.needs_sync.store(true, Ordering::Release);
        Ok(())
    }

    #[doc(hidden)]
    pub fn write_trailer(&self, logical: u64) -> Result<(), StoreError> {
        if logical < TRAILING_FOOTER_LEN as u64 {
            return Err(StoreError::Corrupt("trailing header logical short"));
        }
        let base = logical - TRAILING_FOOTER_LEN as u64;
        let mut footer = [0u8; TRAILING_FOOTER_LEN];
        footer[0..4].copy_from_slice(&STORE_MAGIC);
        footer[4..6].copy_from_slice(&SCHEMA_VERSION.to_le_bytes());
        footer[6..8].copy_from_slice(&self.kind.as_u16().to_le_bytes());
        footer[8..16].copy_from_slice(&logical.to_le_bytes());
        footer[16..32].copy_from_slice(&self.trailing_ext);
        self.ensure_capacity(logical)?;
        self.pwrite_length(self.header_len_to_persist(), base, &footer)
    }

    pub fn open(path: impl Into<PathBuf>, kind: TableKind) -> Result<Self, StoreError> {
        Self::open_header(path.into(), kind, true)
    }

    /// Open a [`GrowPolicy::Sparse`] file: its header names the logical end
    /// even where the file is shorter, and capacity is never reserved.
    pub fn open_sparse(path: impl Into<PathBuf>, kind: TableKind) -> Result<Self, StoreError> {
        let file = Self::open_header(path.into(), kind, false)?;
        file.set_grow_policy(GrowPolicy::Sparse);
        Ok(file)
    }

    /// [`Self::create`] for a [`GrowPolicy::Sparse`] file.
    pub fn create_sparse(path: impl Into<PathBuf>, kind: TableKind) -> Result<Self, StoreError> {
        let file = Self::create(path, kind)?;
        file.set_grow_policy(GrowPolicy::Sparse);
        Ok(file)
    }

    fn open_header(path: PathBuf, kind: TableKind, clamp: bool) -> Result<Self, StoreError> {
        let file = table_open_opts()
            .open(&path)
            .map_err(|e| StoreError::io(&path, e))?;

        let mut header = [0u8; FILE_HEADER_LEN];
        handle_pread_all(&file, &path, 0, &mut header)?;
        if header[0..4] != STORE_MAGIC {
            return Err(StoreError::BadMagic);
        }
        let ver = u16::from_le_bytes([header[4], header[5]]);
        if !schema_file_openable(ver) {
            return Err(StoreError::BadSchema(ver));
        }
        let got = u16::from_le_bytes([header[6], header[7]]);
        if got != kind.as_u16() {
            return Err(StoreError::BadKind {
                expected: kind.as_u16(),
                got,
            });
        }

        let file_len = file.metadata().map_err(|e| StoreError::io(&path, e))?.len();
        let mut logical = le_u64!(header, 8);
        #[cfg(feature = "write-probe")]
        crate::write_probe::opened_leading(&path, logical);
        if logical < FILE_HEADER_LEN as u64 {
            logical = FILE_HEADER_LEN as u64;
        }
        let hwm_behind = clamp && logical > file_len;
        if hwm_behind {
            logical = file_len;
        }

        let read_file = file.try_clone().map_err(|e| StoreError::io(&path, e))?;
        Ok(Self {
            path,
            file: Mutex::new(file),
            read_file,
            published_len: AtomicU64::new(logical),
            header_cap: AtomicU64::new(0),
            file_cap: AtomicU64::new(file_len.max(logical)),
            trailing_header: false,
            trailing_ext: [0u8; 16],
            kind,
            needs_sync: AtomicBool::new(hwm_behind),
            hwm_behind: AtomicBool::new(hwm_behind),
            poisoned: AtomicBool::new(false),
            flush_lock: Mutex::new(()),
            grow_policy: AtomicU8::new(GrowPolicy::Slab as u8),
            read_advice: AtomicU8::new(ReadAdvice::Normal as u8),
        })
    }

    pub fn logical_len(&self) -> u64 {
        self.published_len.load(Ordering::Acquire)
    }

    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// Portable handle for bulk / session IO (lock-free; do not close).
    #[inline]
    pub fn read_fd(&self) -> crate::io_handle::IoHandle {
        self.io_handle()
    }

    /// Handle of the locked write fd, the one `fallocate` runs on.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn write_handle(&self) -> crate::io_handle::IoHandle {
        crate::io_handle::IoHandle::from_file(&self.file.lock().unwrap())
    }

    /// Portable handle for the completion session (lock-free; do not close).
    #[inline]
    pub fn io_handle(&self) -> crate::io_handle::IoHandle {
        crate::io_handle::IoHandle::from_file(&self.read_file)
    }

    /// Shrink or set logical length (must be ≥ header/trailer size). Does not zero freed bytes.
    pub fn set_logical_len(&self, logical: u64) -> Result<(), StoreError> {
        self.refuse_if_poisoned()?;
        let min = if self.trailing_header {
            TRAILING_FOOTER_LEN as u64
        } else {
            FILE_HEADER_LEN as u64
        };
        if logical < min {
            return Err(StoreError::Corrupt("logical length below header"));
        }
        self.ensure_capacity(logical)?;
        if self.trailing_header {
            let _hold = self.flush_lock.lock().unwrap_or_else(|e| e.into_inner());
            // Trailer rewrite includes HWM; publish after full trailer write.
            self.write_trailer(logical)?;
            self.published_len.store(logical, Ordering::Release);
            self.header_cap.store(0, Ordering::Release);
        } else {
            self.publish_prefixed_len(logical)?;
        }
        self.needs_sync.store(true, Ordering::Release);
        Ok(())
    }

    /// Refuse every later write to this file until reopen. Set when an
    /// append group failed, or by a caller whose own commit failed after it.
    pub fn poison(&self) {
        self.poisoned.store(true, Ordering::Release);
    }

    pub fn poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    pub(crate) fn refuse_if_poisoned(&self) -> Result<(), StoreError> {
        if self.poisoned() {
            return Err(StoreError::Rejected(
                "an earlier append to this file failed; reopen the store",
            ));
        }
        Ok(())
    }

    /// Publish `logical` and drop the file allocation past it.
    ///
    /// [`Self::set_logical_len`] leaves the fallocated tail in place. Prune
    /// uses this so the bytes come back.
    pub fn release_to_len(&self, logical: u64) -> Result<(), StoreError> {
        crate::page_guard::refuse_if_latched(&self.path)?;
        self.set_logical_len(logical)?;
        let file = self.file.lock().unwrap_or_else(|e| e.into_inner());
        set_file_len(&file, &self.path, logical)?;
        drop(file);
        self.file_cap.store(logical, Ordering::Release);
        Ok(())
    }

    /// Cut the file to `len` when it is longer, without writing the header.
    ///
    /// For files whose lengths a separate commit names: a header write would
    /// rewrite the first block, and a cut on a block boundary rewrites none.
    pub fn shrink_to(&self, len: u64) -> Result<(), StoreError> {
        self.shrink_len(len).map(|_| ())
    }

    fn shrink_len(&self, len: u64) -> Result<u64, StoreError> {
        self.refuse_if_poisoned()?;
        crate::page_guard::refuse_if_latched(&self.path)?;
        let file = self.file.lock().unwrap_or_else(|e| e.into_inner());
        let now = file
            .metadata()
            .map_err(|e| StoreError::io(&self.path, e))?
            .len();
        if len >= now {
            return Ok(0);
        }
        set_file_len(&file, &self.path, len)?;
        self.file_cap.store(len, Ordering::Release);
        drop(file);
        Ok(now - len)
    }

    /// Release excess preallocated tail past the published end on a 4 KiB
    /// block boundary, without rewriting the header. Returns bytes released.
    ///
    /// Safe only when no concurrent append is active on this file.
    #[doc(hidden)]
    pub fn trim_prealloc(&self) -> Result<u64, StoreError> {
        if self.trailing_header {
            return Ok(0);
        }
        if self.grow_policy.load(Ordering::Acquire) == GrowPolicy::Sparse as u8 {
            return Ok(0);
        }
        let keep = self
            .published_len
            .load(Ordering::Acquire)
            .max(self.header_cap.load(Ordering::Acquire));
        let target = keep
            .div_ceil(PREALLOC_TRIM_BLOCK)
            .saturating_mul(PREALLOC_TRIM_BLOCK);
        self.shrink_len(target)
    }

    pub(crate) fn trim_prealloc_with_policy(&self, tighten_slab: bool) -> Result<u64, StoreError> {
        if tighten_slab {
            self.tighten_slab();
        }
        self.trim_prealloc()
    }

    /// Store `logical` as the prefixed-header length.
    ///
    /// A non-zero `header_cap` is a body end whose locator header did not
    /// land. A slot patch must not persist or extend past that cap. The
    /// flush lock covers the length and the cap so flush cannot observe a
    /// cleared cap with the withheld end.
    fn publish_prefixed_len(&self, logical: u64) -> Result<(), StoreError> {
        let _hold = self.flush_lock.lock().unwrap_or_else(|e| e.into_inner());
        let prev = self.published_len.load(Ordering::Relaxed);
        let cap = self.header_cap.load(Ordering::Relaxed);
        if cap != 0 && logical > cap {
            if logical < prev {
                self.published_len.store(logical, Ordering::Release);
            }
            return Ok(());
        }
        // Readers use this length as the next append start. A grow that
        // does not persist must not stay published. A shrink that fails
        // must stay the shorter length: putting the longer value back
        // makes the next flush record bytes the locators do not own.
        self.published_len.store(logical, Ordering::Release);
        let attempts = if logical < prev { 4 } else { 1 };
        let mut persist_err = None;
        for _ in 0..attempts {
            match self.persist_hwm(logical) {
                Ok(()) => {
                    persist_err = None;
                    break;
                }
                Err(e) => persist_err = Some(e),
            }
        }
        if let Some(e) = persist_err {
            if logical > prev {
                self.published_len.store(prev, Ordering::Release);
                return Err(e);
            }
            if logical == prev {
                return Err(e);
            }
            // Readers already append from `logical`. The header still
            // names `prev`. End the file here so open cannot load `prev`.
            self.keep_short_end(logical)?;
        }
        if cap != 0 {
            self.header_cap.store(0, Ordering::Release);
        }
        Ok(())
    }

    /// `logical` is the published shorter end. The 8-byte header write did
    /// not land. Cutting the file makes open's length clamp keep this end
    /// until a grow stores that end.
    fn keep_short_end(&self, logical: u64) -> Result<(), StoreError> {
        let file = self.file.lock().unwrap_or_else(|e| e.into_inner());
        set_file_len(&file, &self.path, logical)?;
        drop(file);
        self.file_cap.store(logical, Ordering::Release);
        match self.persist_hwm(logical) {
            Ok(()) => self.hwm_behind.store(false, Ordering::Release),
            Err(_) => self.hwm_behind.store(true, Ordering::Release),
        }
        Ok(())
    }

    /// Slot/data length excluding the header or trailing footer.
    #[inline]
    pub fn data_len(&self) -> u64 {
        let overhead = if self.trailing_header {
            TRAILING_FOOTER_LEN as u64
        } else {
            FILE_HEADER_LEN as u64
        };
        self.published_len
            .load(Ordering::Acquire)
            .saturating_sub(overhead)
    }

    /// Complete pread of `buf.len()` bytes or error (no partial success).
    #[doc(hidden)]
    pub fn pread_all(&self, offset: u64, buf: &mut [u8]) -> Result<(), StoreError> {
        handle_pread_all(&self.read_file, &self.path, offset, buf)
    }

    /// Complete pwrite of all bytes or error (no partial success returned).
    #[doc(hidden)]
    pub fn pwrite_all(&self, offset: u64, bytes: &[u8]) -> Result<(), StoreError> {
        self.pwrite_checked(self.header_len_to_persist(), offset, bytes)
    }

    /// [`Self::pwrite_all`] against a `committed` end the caller sampled.
    fn pwrite_checked(&self, committed: u64, offset: u64, bytes: &[u8]) -> Result<(), StoreError> {
        self.refuse_if_poisoned()?;
        #[cfg(feature = "write-probe")]
        let _landing = self.probe(
            committed,
            offset,
            bytes,
            crate::write_probe::WriteKind::Payload,
        );
        self.pwrite_door(committed, offset, bytes)
    }

    /// [`Self::pwrite_checked`] for the length a flush republishes. A
    /// poisoned file still takes it: an append group publishes a length only
    /// after its bytes are synced, so the RAM length names durable bytes.
    /// Nothing else may move that length: every publisher refuses a
    /// poisoned file before it changes RAM.
    fn pwrite_length(&self, committed: u64, offset: u64, bytes: &[u8]) -> Result<(), StoreError> {
        #[cfg(feature = "write-probe")]
        let landing = self.probe(
            committed,
            offset,
            bytes,
            crate::write_probe::WriteKind::Length,
        );
        let res = self.pwrite_door(committed, offset, bytes);
        #[cfg(feature = "write-probe")]
        match &res {
            Ok(()) => landing.landed(),
            Err(_) => landing.failed(),
        }
        res
    }

    /// Classify a payload write that bypasses the door (bulk io_uring) as the
    /// door would. Hold the landing until that write returns.
    #[cfg(feature = "write-probe")]
    pub(crate) fn probe_bulk_write(
        &self,
        offset: u64,
        bytes: &[u8],
    ) -> crate::write_probe::Landing {
        self.probe(
            self.header_len_to_persist(),
            offset,
            bytes,
            crate::write_probe::WriteKind::Payload,
        )
    }

    /// Write probe: the handle that holds this file's leading header. A
    /// trailing table has none.
    #[cfg(feature = "write-probe")]
    fn probe_file(&self) -> Option<&File> {
        (!self.trailing_header).then_some(&self.read_file)
    }

    /// Write probe: the leading header end this file holds now.
    #[cfg(feature = "write-probe")]
    fn probe_header(&self) -> Option<u64> {
        crate::write_probe::header_on(self.probe_file()?, &self.path)
    }

    #[cfg(feature = "write-probe")]
    fn probe(
        &self,
        committed: u64,
        offset: u64,
        bytes: &[u8],
        kind: crate::write_probe::WriteKind,
    ) -> crate::write_probe::Landing {
        // The header in the file, not the RAM length: a publish moves RAM first.
        let committed = self.probe_header().unwrap_or(committed);
        crate::write_probe::write(
            &self.path,
            committed,
            offset,
            bytes,
            self.trailing_header,
            if self.trailing_header {
                0
            } else {
                FILE_HEADER_LEN as u64
            },
            kind,
        )
    }

    fn pwrite_door(&self, committed: u64, offset: u64, bytes: &[u8]) -> Result<(), StoreError> {
        if !bytes.is_empty() {
            // Committed end is the durable header, not a RAM high-water.
            // A shared page has to be one this file's current arm names.
            crate::page_guard::check_armed_write(
                &self.path,
                committed,
                offset,
                bytes.len() as u64,
            )?;
        }
        handle_pwrite_all(&self.read_file, &self.path, offset, bytes)
    }

    /// Pread `buf` with no logical-end load.
    ///
    /// The caller already compared `offset + len` to a published end. A second
    /// `logical_len` load can disagree with that snapshot.
    pub fn pread_exact(&self, offset: u64, buf: &mut [u8]) -> Result<(), StoreError> {
        if buf.is_empty() {
            return Ok(());
        }
        self.pread_all(offset, buf)
    }

    /// Positional pread (page cache / disk). Preferred for Class A `tx.body`.
    pub fn pread_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), StoreError> {
        if buf.is_empty() {
            return Ok(());
        }
        let end = offset.saturating_add(buf.len() as u64);
        let len = self.published_len.load(Ordering::Acquire);
        if end > len {
            return Err(StoreError::Corrupt("pread past logical end"));
        }
        self.pread_all(offset, buf)
    }

    pub fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), StoreError> {
        self.pread_at(offset, buf)
    }

    /// Publish bytes below the committed end only when this file has no live
    /// `page_guard` arm or those pages are the ones it names. Bytes at or past
    /// the committed end are an append. The committed end is the durable
    /// header length, not a RAM high-water.
    pub fn write_at(&self, offset: u64, bytes: &[u8]) -> Result<(), StoreError> {
        self.write_at_pwrite(offset, bytes)
    }

    /// Bytes at or past the committed end, including the committed tail block.
    ///
    /// That is the append door (crash-recovery.md, the sector rule).
    /// `published_len` stays
    /// put until the caller commits, so a later failed write does not move
    /// readers.
    pub fn write_uncommitted(&self, offset: u64, bytes: &[u8]) -> Result<(), StoreError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let end = offset.saturating_add(bytes.len() as u64);
        self.ensure_capacity(end)?;
        self.pwrite_all(offset, bytes)?;
        self.needs_sync.store(true, Ordering::Release);
        Ok(())
    }

    /// Write `bytes` at `offset` via complete **`pwrite`**, then publish HWM.
    ///
    /// Complete-or-fail: either all bytes are written and the header names
    /// `offset+len`, or an error is returned. A payload write that fails
    /// leaves the length unchanged. A header write that fails returns an
    /// error with the RAM length already moved, as [`Self::publish_end`]
    /// does.
    pub fn write_at_pwrite(&self, offset: u64, bytes: &[u8]) -> Result<(), StoreError> {
        self.write_published(self.header_len_to_persist(), offset, bytes)
    }

    /// [`Self::write_at_pwrite`] against a `committed` end the caller sampled.
    fn write_published(&self, committed: u64, offset: u64, bytes: &[u8]) -> Result<(), StoreError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let end = offset.saturating_add(bytes.len() as u64);
        self.ensure_capacity(end)?;
        self.pwrite_checked(committed, offset, bytes)?;
        let landed = self.publish_end(end, true);
        self.needs_sync.store(true, Ordering::Release);
        if !landed {
            return Err(StoreError::io(
                &self.path,
                std::io::Error::other("header write failed"),
            ));
        }
        Ok(())
    }

    /// Advance `published_len` to `end`.
    ///
    /// `durable` persists the header with one 8-byte pwrite, the same cost as
    /// [`Self::write_at`]. Otherwise only RAM moves, and `flush` keeps the
    /// previous header. A failed header pwrite does not roll RAM back.
    /// Returns whether the on-disk header names `end` or already covered it.
    /// A poisoned file returns false and moves nothing.
    #[must_use]
    pub fn publish_end(&self, end: u64, durable: bool) -> bool {
        if self.poisoned() {
            return false;
        }
        if !durable {
            self.publish_ram_only(end);
            return false;
        }
        if !self.advance_published(end) {
            return true;
        }
        if self.header_cap.load(Ordering::Relaxed) != 0 {
            self.header_cap.store(0, Ordering::Release);
        }
        self.persist_hwm(end).is_ok()
    }

    /// Locator publish. Same one header pwrite as [`Self::publish_end`] when
    /// the write lands. A miss keeps the previous durable end so a later
    /// [`Self::catch_up_header`] can store it. The success path does not take
    /// the flush lock. A poisoned file returns false and moves nothing.
    #[must_use]
    pub fn publish_locator_end(&self, end: u64, durable: bool) -> bool {
        if self.poisoned() {
            return false;
        }
        if !durable {
            self.publish_ram_only(end);
            return false;
        }
        let prior = self.published_len.load(Ordering::Relaxed);
        if !self.advance_published(end) {
            let cap = self.header_cap.load(Ordering::Relaxed);
            return cap == 0 || cap >= end;
        }
        if self.persist_hwm(end).is_ok() {
            self.clear_header_cap();
            return true;
        }
        self.withhold_locator_header(prior)
    }

    /// Persist a locator header that an earlier pwrite missed.
    ///
    /// No IO when the header already matches RAM. A miss leaves the cap in
    /// place and returns false.
    #[must_use]
    pub fn catch_up_header(&self) -> bool {
        let end = self.published_len.load(Ordering::Acquire);
        let cap = self.header_cap.load(Ordering::Acquire);
        if cap == 0 || cap >= end {
            return true;
        }
        let _hold = self.flush_lock.lock().unwrap_or_else(|e| e.into_inner());
        let end = self.published_len.load(Ordering::Acquire);
        let cap = self.header_cap.load(Ordering::Relaxed);
        if cap == 0 || cap >= end {
            return true;
        }
        if self.persist_hwm(end).is_err() {
            return false;
        }
        self.header_cap.store(0, Ordering::Release);
        true
    }

    /// Write `end` as the header length and sync it. `end` names bytes the
    /// caller already synced. A RAM-only append past `end` stays past the
    /// header, so a later flush still cannot publish it unsynced.
    pub fn publish_synced_len(&self, end: u64) -> Result<(), StoreError> {
        {
            let _hold = self.flush_lock.lock().unwrap_or_else(|e| e.into_inner());
            let cap = self.header_cap.load(Ordering::Acquire);
            if cap != 0 && end > cap {
                self.persist_hwm(end)?;
                let ram = self.published_len.load(Ordering::Acquire);
                self.header_cap
                    .store(if ram > end { end } else { 0 }, Ordering::Release);
            }
        }
        self.sync_data_only()
    }

    /// Loc, overflow, and checkpoint headers for one locator family.
    #[must_use]
    pub(crate) fn catch_up_locator_headers(loc: &Self, ovf: &Self, off: &Self) -> bool {
        loc.catch_up_header() && ovf.catch_up_header() && off.catch_up_header()
    }

    /// Catch up a withheld header, then publish each end this batch grew.
    ///
    /// `None` skips a file this batch did not append. A failed pwrite stops
    /// the rest and returns false. RAM for a grown file still advances.
    #[must_use]
    pub(crate) fn commit_locator_file_ends(
        loc: &Self,
        ovf: &Self,
        off: &Self,
        mut durable: bool,
        loc_end: u64,
        ovf_end: Option<u64>,
        off_end: Option<u64>,
    ) -> bool {
        if durable && !Self::catch_up_locator_headers(loc, ovf, off) {
            durable = false;
        }
        durable = loc.publish_locator_end(loc_end, durable);
        if let Some(end) = ovf_end {
            durable = ovf.publish_locator_end(end, durable);
        }
        if let Some(end) = off_end {
            durable = off.publish_locator_end(end, durable);
        }
        durable
    }

    fn clear_header_cap(&self) {
        if self.header_cap.load(Ordering::Relaxed) == 0 {
            return;
        }
        let _hold = self.flush_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.header_cap.store(0, Ordering::Release);
    }

    /// `prior` is the RAM end from before this publish. The header stays there
    /// until a later [`Self::catch_up_header`]. No read: the failed pwrite is
    /// the proof the new end is not durable.
    fn withhold_locator_header(&self, prior: u64) -> bool {
        debug_assert!(!self.trailing_header);
        let _hold = self.flush_lock.lock().unwrap_or_else(|e| e.into_inner());
        let published = self.published_len.load(Ordering::Acquire);
        if prior >= published {
            self.header_cap.store(0, Ordering::Release);
            return true;
        }
        let cap = self.header_cap.load(Ordering::Relaxed);
        if cap == 0 || prior < cap {
            self.header_cap.store(prior, Ordering::Release);
        }
        false
    }

    fn advance_published(&self, end: u64) -> bool {
        let mut cur = self.published_len.load(Ordering::Relaxed);
        while end > cur {
            match self.published_len.compare_exchange_weak(
                cur,
                end,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(c) => cur = c,
            }
        }
        false
    }

    /// RAM length only. Holds the flush lock across the cap store and the
    /// RAM publish so `flush` cannot observe the new end with no cap.
    fn publish_ram_only(&self, end: u64) {
        let _hold = self.flush_lock.lock().unwrap_or_else(|e| e.into_inner());
        let prior = self.published_len.load(Ordering::Acquire);
        if end > prior && self.header_cap.load(Ordering::Relaxed) == 0 {
            self.header_cap.store(prior, Ordering::Release);
        }
        let _ = self.advance_published(end);
    }

    fn header_len_to_persist(&self) -> u64 {
        let published = self.published_len.load(Ordering::Acquire);
        let cap = self.header_cap.load(Ordering::Acquire);
        if cap == 0 {
            published
        } else {
            cap.min(published)
        }
    }

    /// Atomic little-endian `u32` load via pread (tests / diagnostics).
    #[cfg(debug_assertions)]
    pub fn load_u32_le(&self, offset: u64) -> Result<u32, StoreError> {
        if !offset.is_multiple_of(4) {
            return Err(StoreError::Corrupt("load_u32 unaligned"));
        }
        let mut buf = [0u8; 4];
        self.pread_at(offset, &mut buf)?;
        Ok(u32::from_le_bytes(buf))
    }

    /// Atomic little-endian `u64` load via pread (tests / diagnostics).
    #[cfg(debug_assertions)]
    pub fn load_u64_le(&self, offset: u64) -> Result<u64, StoreError> {
        if !offset.is_multiple_of(8) {
            return Err(StoreError::Corrupt("load_u64 unaligned"));
        }
        let mut buf = [0u8; 8];
        self.pread_at(offset, &mut buf)?;
        Ok(u64::from_le_bytes(buf))
    }

    /// Ensure the file covers at least `need` bytes (fallocate / set_len only).
    /// Idx / dense u32 tables: grow in ~1 MiB steps, not 256 MiB slabs.
    pub fn set_grow_tight(&self, tight: bool) {
        self.set_grow_policy(if tight {
            GrowPolicy::Tight1MiB
        } else {
            GrowPolicy::Slab
        });
    }

    pub fn set_grow_policy(&self, policy: GrowPolicy) {
        self.grow_policy.store(policy as u8, Ordering::Release);
    }

    pub(crate) fn tighten_slab(&self) {
        let _ = self.grow_policy.compare_exchange(
            GrowPolicy::Slab as u8,
            GrowPolicy::Tight1MiB as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    pub fn ensure_capacity(&self, need: u64) -> Result<(), StoreError> {
        if need <= self.file_cap.load(Ordering::Acquire) {
            return Ok(());
        }
        self.ensure_capacity_grow(need)
    }

    #[doc(hidden)]
    pub fn ensure_capacity_grow(&self, need: u64) -> Result<(), StoreError> {
        const DOUBLE_UNTIL: u64 = 64 * 1024 * 1024;
        let cur = self.file_cap.load(Ordering::Acquire);
        if need <= cur {
            return Ok(());
        }
        let policy = self.grow_policy.load(Ordering::Acquire);
        if policy == GrowPolicy::Sparse as u8 {
            return Ok(());
        }
        if policy == GrowPolicy::Tight1MiB as u8 {
            let target = need.saturating_add(1 << 20).max(need);
            return self.grow_to_at_least(target, need);
        }
        if policy == GrowPolicy::Align64k as u8 {
            const STEP: u64 = 64 * 1024;
            let target = need.div_ceil(STEP).saturating_mul(STEP).max(need);
            return self.grow_to_at_least(target, need);
        }
        let (headroom, step) = if cur >= 8 * 1024 * 1024 * 1024 {
            (1024 * 1024 * 1024u64, 512 * 1024 * 1024u64)
        } else if cur >= 1024 * 1024 * 1024 {
            (512 * 1024 * 1024u64, 256 * 1024 * 1024u64)
        } else {
            (256 * 1024 * 1024u64, 64 * 1024 * 1024u64)
        };
        let new_cap = if cur < DOUBLE_UNTIL {
            let mut c = cur.max(64);
            while c < need {
                c = c.saturating_mul(2).max(need);
            }
            c
        } else {
            need.saturating_add(headroom)
                .div_ceil(step)
                .saturating_mul(step)
                .max(need)
        };
        self.grow_to_at_least(new_cap, need)
    }

    /// Fallocate/`set_len` to `new_cap` and publish `file_cap`.
    #[doc(hidden)]
    pub fn grow_to(&self, new_cap: u64) -> Result<(), StoreError> {
        self.grow_to_at_least(new_cap, new_cap)
    }

    /// Grow to `new_cap`, or when the disk cannot hold that, to `need`.
    ///
    /// Fails, with the length and `file_cap` unchanged, when even `need`
    /// cannot be reserved. If the rollback truncate itself fails (after
    /// retrying EINTR) the file may stay longer than `file_cap` and that
    /// truncate error is returned instead of the allocation error. The
    /// failure holds only where `fallocate` reports it. Where `fallocate` is
    /// missing (Darwin, Windows, or a Linux filesystem answering EOPNOTSUPP,
    /// ENOSYS or EINVAL) the file is extended sparsely and a full disk shows
    /// up on a later page write.
    #[doc(hidden)]
    pub fn grow_to_at_least(&self, new_cap: u64, need: u64) -> Result<(), StoreError> {
        let need = need.min(new_cap);
        if new_cap <= self.file_cap.load(Ordering::Acquire) {
            return Ok(());
        }
        // A cut file can still carry the pre-shrink header. Extending it
        // makes that longer value loadable again.
        if self.hwm_behind.load(Ordering::Acquire) {
            let published = self.published_len.load(Ordering::Acquire);
            self.persist_hwm(published)?;
            self.hwm_behind.store(false, Ordering::Release);
        }
        let file = self.file.lock().unwrap();
        if new_cap <= self.file_cap.load(Ordering::Acquire) {
            return Ok(());
        }
        let before = file
            .metadata()
            .map_err(|e| StoreError::io(&self.path, e))?
            .len();
        // Try the slab first, then the smaller `need` that the caller must
        // have. A failed `fallocate` is not atomic: it can leave a longer
        // file with the blocks kept, so each failure is rolled back before
        // the next try, and `file_cap` never moves on a failure.
        let mut target = new_cap;
        let reached = loop {
            match try_fallocate(&file, target) {
                Ok(()) => break target,
                // No `fallocate` here: reserve nothing, extend the length.
                // This can leave a sparse file, and a later page write can
                // still hit a full disk.
                Err(e) if fallocate_unsupported(&e) => {
                    if file.metadata().map(|m| m.len()).unwrap_or(0) < target {
                        set_file_len(&file, &self.path, target)?;
                    }
                    break target;
                }
                // ENOSPC, EDQUOT or any other failure must stop here, before
                // the caller frees or overwrites anything. A sparse
                // `set_len` would defer the error to a later page write.
                Err(e) => {
                    // If the undo fails the length is unknown, so report that
                    // error rather than the allocation one.
                    rollback_len(|| file.set_len(before))
                        .map_err(|re| StoreError::io(&self.path, re))?;
                    if target > need {
                        target = need;
                        continue;
                    }
                    return Err(StoreError::io(&self.path, e));
                }
            }
        };
        drop(file);
        self.file_cap.store(reached, Ordering::Release);
        Ok(())
    }

    /// Persist 8-byte HWM field (complete pwrite of the unit). Refused on a
    /// poisoned file; only a flush republishes there.
    #[doc(hidden)]
    pub fn persist_hwm(&self, logical: u64) -> Result<(), StoreError> {
        self.refuse_if_poisoned()?;
        self.republish_hwm(logical)
    }

    /// [`Self::persist_hwm`] for the length a flush samples. A poisoned file
    /// takes it, as [`Self::pwrite_length`] says.
    fn republish_hwm(&self, logical: u64) -> Result<(), StoreError> {
        let bytes = logical.to_le_bytes();
        let hwm_off = if self.trailing_header {
            logical
                .saturating_sub(TRAILING_FOOTER_LEN as u64)
                .saturating_add(8)
        } else {
            8
        };
        self.pwrite_length(self.header_len_to_persist(), hwm_off, &bytes)
    }

    #[doc(hidden)]
    pub fn persist_logical_len(&self, logical: u64) -> Result<(), StoreError> {
        if self.trailing_header {
            // Full trailer is the durability unit (magic+schema+kind+HWM+ext).
            self.write_trailer(logical)?;
        } else {
            self.republish_hwm(logical)?;
        }
        Ok(())
    }

    #[cfg(debug_assertions)]
    pub fn pending_sync(&self) -> bool {
        self.needs_sync.load(Ordering::Acquire)
    }

    /// Device barrier for bytes already written on this file.
    ///
    /// Does not publish the high-water mark and does not clear `needs_sync`.
    /// Uses the read fd so the grow lock is not held across the wait.
    pub fn sync_data_only(&self) -> Result<(), StoreError> {
        #[cfg(debug_assertions)]
        if crate::io_handle::take_fail_sync(self.io_handle()) {
            return Err(StoreError::io(
                &self.path,
                std::io::Error::from_raw_os_error(5),
            ));
        }
        #[cfg(debug_assertions)]
        note_sync_barrier(&[&self.path]);
        #[cfg(feature = "write-probe")]
        let probe_n = crate::write_probe::sync_begin(&self.path, self.probe_file());
        self.read_file
            .durable_sync_data()
            .map_err(|e| StoreError::io(&self.path, e))?;
        #[cfg(all(unix, debug_assertions))]
        note_fsynced_dir(&self.path);
        #[cfg(feature = "write-probe")]
        crate::write_probe::synced(&self.path, probe_n);
        Ok(())
    }

    /// [`Self::sync_data_only`] on every file, with the waits overlapped.
    ///
    /// The syncs go to the configured bulk-IO session together
    /// ([`crate::bulk_io::sync_data_batch`]): one io_uring submission, the
    /// shared pool's workers, or IOCP. The filesystem can then share journal
    /// commits and device cache flushes between them. With
    /// `RBITCOIN_IO=pread`, or for a file the session never submitted, they
    /// run one after another.
    pub fn sync_data_all(files: &[&TableFile]) -> Result<(), StoreError> {
        Self::sync_data_all_with(files, &[])
    }

    /// [`Self::sync_data_all`] plus extra fds in the same bulk sync.
    ///
    /// Debug delay and fail injection stay on `files`. `extra` is the tear-guard
    /// tail that must hit disk with those stems, without a second stem sync.
    pub fn sync_data_all_with(
        files: &[&TableFile],
        extra: &[(&Path, &File)],
    ) -> Result<(), StoreError> {
        #[cfg(debug_assertions)]
        for f in files {
            if let Some(d) = crate::io_handle::take_sync_delay(f.io_handle()) {
                std::thread::sleep(d);
            }
            if crate::io_handle::take_fail_sync(f.io_handle()) {
                return Err(StoreError::io(
                    &f.path,
                    std::io::Error::from_raw_os_error(5),
                ));
            }
        }
        #[cfg(debug_assertions)]
        {
            let paths: Vec<&Path> = files.iter().map(|f| f.path.as_path()).collect();
            note_sync_barrier(&paths);
        }
        // The io_uring `Fsync` ops below never reach `Durable`.
        #[cfg(debug_assertions)]
        if crate::durability::flushes_skipped() {
            return Ok(());
        }
        Self::durable_sync_overlapped(files, extra)
    }

    /// One overlapped sync of lengths already written into the headers.
    ///
    /// `fail_flush` still applies. `fail_sync` does not: that injection is
    /// the payload barrier. A successful return clears `needs_sync`.
    pub(crate) fn sync_length_wave(files: &[&TableFile]) -> Result<(), StoreError> {
        #[cfg(debug_assertions)]
        for f in files {
            if crate::io_handle::take_fail_flush(f.io_handle()) {
                return Err(StoreError::io(
                    &f.path,
                    std::io::Error::from_raw_os_error(5),
                ));
            }
        }
        for f in files {
            f.needs_sync.store(false, Ordering::Release);
        }
        let synced = Self::sync_published_lengths(files);
        if synced.is_err() {
            for f in files {
                f.needs_sync.store(true, Ordering::Release);
            }
        }
        synced
    }

    fn sync_published_lengths(files: &[&TableFile]) -> Result<(), StoreError> {
        #[cfg(debug_assertions)]
        {
            let paths: Vec<&Path> = files.iter().map(|f| f.path.as_path()).collect();
            note_sync_barrier(&paths);
            if crate::durability::flushes_skipped() {
                return Ok(());
            }
        }
        Self::durable_sync_overlapped(files, &[])
    }

    fn durable_sync_overlapped(
        files: &[&TableFile],
        extra: &[(&Path, &File)],
    ) -> Result<(), StoreError> {
        #[cfg(feature = "write-probe")]
        let probe_n: Vec<_> = files
            .iter()
            .map(|f| crate::write_probe::sync_begin(&f.path, f.probe_file()))
            .collect();
        let mut handles: Vec<_> = files.iter().map(|f| f.io_handle()).collect();
        handles.extend(
            extra
                .iter()
                .map(|(_, file)| crate::io_handle::IoHandle::from_file(file)),
        );
        let res = crate::bulk_io::sync_data_batch(&handles)
            .unwrap_or_else(|| vec![i32::MIN; handles.len()]);
        for (f, r) in files.iter().zip(res.iter().copied()) {
            match r {
                0 => {}
                // Never submitted: sync it here.
                i32::MIN => f
                    .read_file
                    .durable_sync_data()
                    .map_err(|e| StoreError::io(&f.path, e))?,
                r => {
                    return Err(StoreError::io(
                        &f.path,
                        std::io::Error::from_raw_os_error(-r),
                    ));
                }
            }
        }
        for ((path, file), r) in extra.iter().zip(res.iter().copied().skip(files.len())) {
            match r {
                0 => {}
                i32::MIN => file
                    .durable_sync_data()
                    .map_err(|e| StoreError::io(*path, e))?,
                r => return Err(StoreError::io(*path, std::io::Error::from_raw_os_error(-r))),
            }
        }
        #[cfg(feature = "write-probe")]
        for (f, n) in files.iter().zip(probe_n) {
            crate::write_probe::synced(&f.path, n);
        }
        Ok(())
    }

    /// Persist HWM / trailer and `sync_data`.
    ///
    /// Skips entirely when no payload write has occurred since the last
    /// successful sync (Class C tip barrier: avoid fsyncing multi‑GiB tables
    /// that were not dirtied this batch).
    pub fn flush(&self) -> Result<(), StoreError> {
        self.flush_between(|_| {})
    }

    #[doc(hidden)]
    pub fn flush_between(&self, between: impl FnOnce(&Self)) -> Result<(), StoreError> {
        let _one = self.flush_lock.lock().unwrap_or_else(|e| e.into_inner());
        // Clear before reading the length: a write that lands later sets it again.
        if !self.needs_sync.swap(false, Ordering::AcqRel) {
            return Ok(());
        }
        let synced = self.persist_and_sync();
        between(self);
        if synced.is_err() {
            self.needs_sync.store(true, Ordering::Release);
        }
        synced
    }

    #[doc(hidden)]
    pub fn persist_and_sync(&self) -> Result<(), StoreError> {
        let logical = self.header_len_to_persist();
        self.persist_logical_len(logical)?;
        #[cfg(debug_assertions)]
        if crate::io_handle::take_fail_flush(self.io_handle()) {
            return Err(StoreError::io(
                &self.path,
                std::io::Error::from_raw_os_error(5),
            ));
        }
        #[cfg(debug_assertions)]
        note_sync_barrier(&[&self.path]);
        #[cfg(feature = "write-probe")]
        let probe_n = crate::write_probe::sync_begin(&self.path, self.probe_file());
        self.file
            .lock()
            .unwrap()
            .durable_sync_data()
            .map_err(|e| StoreError::io(&self.path, e))?;
        #[cfg(feature = "write-probe")]
        crate::write_probe::synced(&self.path, probe_n);
        Ok(())
    }

    /// Persist HWM / trailer without waiting on `sync_data`.
    pub fn flush_async(&self) -> Result<(), StoreError> {
        let _one = self.flush_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.persist_logical_len(self.header_len_to_persist())?;
        Ok(())
    }

    /// Walk a byte range via pread into a temporary buffer (tests only).
    ///
    /// Production Class A body inspection uses [`crate::var_table::VarTable::with_bytes_at`].
    #[cfg(debug_assertions)]
    pub fn with_bytes<R>(
        &self,
        offset: u64,
        len: u64,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<R, StoreError> {
        let end = offset.saturating_add(len);
        let logical = self.published_len.load(Ordering::Acquire);
        if end > logical {
            return Err(StoreError::Corrupt("with_bytes past logical end"));
        }
        let mut buf = vec![0u8; len as usize];
        self.pread_at(offset, &mut buf)?;
        Ok(f(&buf))
    }

    pub fn advise_dont_need(&self, offset: u64, len: u64) {
        if len == 0 {
            return;
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::io::AsRawFd;
            let file = self.file.lock().unwrap();
            let fd = file.as_raw_fd();
            // SAFETY: `fd` is the live file. `offset` and `len` are the caller's range.
            let rc = unsafe {
                libc::posix_fadvise(
                    fd,
                    offset as libc::off_t,
                    len as libc::off_t,
                    libc::POSIX_FADV_DONTNEED,
                )
            };
            if rc != 0 {
                rbitcoin_log::trace!(
                    Store,
                    "posix_fadvise(DONTNEED) failed path={} off={offset} len={len}: {}",
                    self.path.display(),
                    std::io::Error::from_raw_os_error(rc)
                );
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (offset, len);
        }
    }

    /// `posix_fadvise` over the whole file: `Random` turns the kernel's
    /// read-ahead off, `Normal` restores it. The advice belongs to the open
    /// file description that `file` and `read_file` share, so every read of
    /// this file in the process follows it until the next call. `false`
    /// where the platform has no `posix_fadvise` or the call fails; the
    /// file then reads as before.
    pub fn advise_reads(&self, advice: ReadAdvice) -> bool {
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::io::AsRawFd;
            let fd = self.read_file.as_raw_fd();
            let flag = match advice {
                ReadAdvice::Normal => libc::POSIX_FADV_NORMAL,
                ReadAdvice::Random => libc::POSIX_FADV_RANDOM,
            };
            // SAFETY: `fd` is the live read fd; offset 0 and len 0 cover the whole file.
            let rc = unsafe { libc::posix_fadvise(fd, 0, 0, flag) };
            if rc != 0 {
                rbitcoin_log::debug!(
                    Store,
                    "posix_fadvise({advice:?}) failed path={}: {}",
                    self.path.display(),
                    std::io::Error::from_raw_os_error(rc)
                );
            }
            if rc == 0 {
                self.read_advice.store(advice as u8, Ordering::SeqCst);
            }
            rc == 0
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = advice;
            false
        }
    }

    /// The read-ahead advice the file is under: the last one
    /// [`Self::advise_reads`] set, `Normal` when it never took.
    pub fn read_advice(&self) -> ReadAdvice {
        if self.read_advice.load(Ordering::SeqCst) == ReadAdvice::Random as u8 {
            ReadAdvice::Random
        } else {
            ReadAdvice::Normal
        }
    }
}

/// Read-ahead advice for [`TableFile::advise_reads`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ReadAdvice {
    /// The kernel's default read-ahead.
    Normal = 0,
    /// No read-ahead: a read brings in only the pages it asks for.
    Random = 1,
}

pub const NOFILE_SOFT_TARGET: u64 = 16_384;

/// Process-wide lock for multi-thread table stress tests.
#[cfg(debug_assertions)]
pub static TEST_MMAP_STRESS_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub fn ensure_nofile_budget() -> (u64, u64) {
    ensure_nofile_budget_at_least(NOFILE_SOFT_TARGET)
}

pub fn ensure_nofile_budget_at_least(want_soft: u64) -> (u64, u64) {
    #[cfg(unix)]
    {
        let mut rlim = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `rlim` is a local `rlimit` the call writes.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rlim) } != 0 {
            rbitcoin_log::warn!(
                "store: getrlimit(NOFILE) failed: {}",
                std::io::Error::last_os_error()
            );
            return (0, 0);
        }
        let hard = rlim.rlim_max;
        let soft = rlim.rlim_cur;
        let hard_cap = if hard == u64::MAX || rlim.rlim_max == libc::RLIM_INFINITY {
            want_soft.max(soft)
        } else {
            hard
        };
        let target = want_soft.min(hard_cap).max(soft);
        if target > soft {
            rlim.rlim_cur = target as libc::rlim_t;
            // SAFETY: `rlim` was filled by `getrlimit` and only `rlim_cur` changed.
            if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &rlim) } != 0 {
                rbitcoin_log::warn!(
                    "store: setrlimit(NOFILE) soft {soft}→{target} failed (hard={hard}): {}",
                    std::io::Error::last_os_error()
                );
                return (soft, hard);
            }
            rbitcoin_log::debug!(
                Store,
                "raised RLIMIT_NOFILE soft {soft}→{target} (hard={hard})"
            );
            return (target, hard);
        }
        if soft < want_soft {
            rbitcoin_log::warn!(
                "store: RLIMIT_NOFILE soft={soft} hard={hard} below target {want_soft}; \
                 sharded heads need ~1k+ FDs — raise hard limit (ulimit -n / LimitNOFILE) \
                 if open fails with EMFILE"
            );
        }
        (soft, hard)
    }
    #[cfg(not(unix))]
    {
        let _ = want_soft;
        (0, 0)
    }
}

/// The platform or filesystem has no `fallocate`: the non-Linux stub, or
/// `EOPNOTSUPP`, `ENOSYS`, `EINVAL`. Only these may fall back to `set_len`.
/// Any other error, ENOSPC and EDQUOT included, is a real failure.
#[doc(hidden)]
pub fn fallocate_unsupported(e: &std::io::Error) -> bool {
    if e.kind() == std::io::ErrorKind::Unsupported {
        return true;
    }
    #[cfg(unix)]
    {
        matches!(
            e.raw_os_error(),
            Some(libc::EOPNOTSUPP) | Some(libc::ENOSYS) | Some(libc::EINVAL)
        )
    }
    #[cfg(not(unix))]
    {
        false
    }
}

/// One `fallocate(2)` call, mode 0, no retry.
#[cfg(target_os = "linux")]
fn fallocate_once(file: &File, len: u64) -> std::io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let raw = |len: u64| {
        // SAFETY: `file` is open. Mode 0 allocates `[0, len)`.
        let rc = unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, len as i64) };
        if rc == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    };
    #[cfg(debug_assertions)]
    if let Some(e) = crate::io_handle::injected_fallocate_fault(IoHandle::from_file(file), len, raw)
    {
        return Err(e);
    }
    raw(len)
}

/// Run the rollback truncate, retrying when a signal interrupts it.
#[doc(hidden)]
pub fn rollback_len(mut truncate: impl FnMut() -> std::io::Result<()>) -> std::io::Result<()> {
    loop {
        match truncate() {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            r => return r,
        }
    }
}

/// Reserve `[0, len)` with `fallocate`, retrying when a signal interrupts it.
#[doc(hidden)]
pub fn try_fallocate(file: &File, len: u64) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        loop {
            match fallocate_once(file, len) {
                Err(e) if e.raw_os_error() == Some(libc::EINTR) => continue,
                r => return r,
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (file, len);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "fallocate unavailable",
        ))
    }
}
