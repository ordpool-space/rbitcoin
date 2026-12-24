//! Write probe (`write-probe` feature, CI only). Classify every TableFile
//! write that lands below the durable end, including a bulk body write that
//! bypasses the door, and every length publish, by the
//! sector rule and the sync order. One line per distinct (class, file,
//! caller) goes to `$WRITE_PROBE_OUT`. `scripts/write-probe-classify.py`
//! fails CI on a class with no reviewed reason.

#![allow(clippy::type_complexity)]

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

const SECTOR: u64 = 512;

/// What a door write carries. The caller names it: a payload can have any
/// length and offset, so the probe does not infer a publish from its shape.
#[derive(Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum WriteKind {
    Payload,
    /// A header length field or a trailing footer.
    Length,
}

/// Unsynced byte ranges per file. A landed range carries the sync epoch it
/// landed under. A pending range is still in flight: no sync clears it.
#[derive(Default)]
struct Dirty {
    epoch: u64,
    ranges: Vec<(u64, u64, u64)>,
    next_pending: u64,
    pending: Vec<(u64, u64, u64)>,
}

/// Add a landed range under `epoch`, merging adjacent or overlapping ranges
/// that share it. Writes between two syncs usually touch one contiguous span,
/// so keeping one range each turns overlap checks back into O(1).
fn add_range(ranges: &mut Vec<(u64, u64, u64)>, epoch: u64, mut from: u64, mut to: u64) {
    let mut i = 0;
    while i < ranges.len() {
        let (e, start, end) = ranges[i];
        if e == epoch && start <= to && end >= from {
            from = from.min(start);
            to = to.max(end);
            ranges.swap_remove(i);
        } else {
            i += 1;
        }
    }
    ranges.push((epoch, from, to));
}

/// Per-file probe state: the file's dirty ranges and its two length sides.
/// TableFile writes hold a reference to this directly, so the hot path
/// never hashes a path into a process-wide map.
struct ProbeInner {
    dirty: Dirty,
    trailer: Option<End>,
    header: Option<End>,
    next_version: u64,
    store_table: bool,
}

impl ProbeInner {
    fn version(&mut self) -> u64 {
        self.next_version += 1;
        self.next_version
    }

    fn side(&self, side: Side) -> Option<&End> {
        match side {
            Side::Trailer => self.trailer.as_ref(),
            Side::Header => self.header.as_ref(),
        }
    }

    fn side_mut(&mut self, side: Side) -> &mut Option<End> {
        match side {
            Side::Trailer => &mut self.trailer,
            Side::Header => &mut self.header,
        }
    }
}

#[doc(hidden)]
pub struct ProbeFile {
    path: PathBuf,
    inner: Mutex<ProbeInner>,
    /// Serializes header-door writes and the header cache they update.
    header_lock: Mutex<()>,
    /// Leading header end the door last wrote or the file held at open.
    /// `u64::MAX` makes the next probe read the file again.
    header_cache: AtomicU64,
    /// Safe classes already logged for this exact path. Their log key holds
    /// no caller frame, so once written it never needs writing again.
    logged_safe: AtomicU64,
}

const HEADER_UNKNOWN: u64 = u64::MAX;

/// Bit for a structurally safe class, or `None` for a class whose entry also
/// names its caller stack.
fn safe_bit(class: &str) -> Option<u32> {
    SAFE_CLASSES
        .iter()
        .position(|&safe| safe == class)
        .map(|i| i as u32)
}

impl ProbeFile {
    pub(crate) fn sync_begin_with(
        &self,
        read_header: bool,
        header: impl FnOnce() -> Option<u64>,
    ) -> SyncPoint {
        let mut s = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        s.dirty.epoch += 1;
        let seq = s.dirty.epoch;
        let cover = s.version();
        let trailer = s.trailer.as_ref().and_then(End::latest);
        let recorded = s.header.as_ref().and_then(End::latest);
        // A leading table whose header cannot be read still has one on disk
        // once this sync returns: at least the bare header is durable, so the
        // fresh-file exemption ends here.
        let header = if read_header {
            header()
                .or(recorded)
                .or(Some(crate::file::FILE_HEADER_LEN as u64))
        } else {
            recorded
        };
        SyncPoint {
            seq,
            cover,
            trailer,
            header,
        }
    }

    pub(crate) fn lock_header(&self) -> std::sync::MutexGuard<'_, ()> {
        self.header_lock.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Store the leading header end the door wrote, or invalidate it (`None`)
    /// after a failed or partial-overlap write. Callers hold [`Self::lock_header`].
    pub(crate) fn set_header_cache(&self, end: Option<u64>) {
        self.header_cache
            .store(end.unwrap_or(HEADER_UNKNOWN), Ordering::Release);
    }

    /// Read the file's leading header under the header lock and refresh the
    /// cache from it. A sync must not trust the door cache: a writer outside
    /// the door can change the header without touching the cache.
    pub(crate) fn read_header_for_sync(&self, file: &std::fs::File, path: &Path) -> Option<u64> {
        let _hold = self.lock_header();
        let end = header_on(file, path)?;
        self.header_cache.store(end, Ordering::Release);
        Some(end)
    }

    /// The leading header end the door last wrote, or the file when the
    /// cache is unknown (a failed or partial-overlap write invalidated it).
    pub(crate) fn header_from_file(&self, file: &std::fs::File, path: &Path) -> Option<u64> {
        let cached = self.header_cache.load(Ordering::Acquire);
        if cached != HEADER_UNKNOWN {
            return Some(cached);
        }
        let _hold = self.lock_header();
        let cached = self.header_cache.load(Ordering::Acquire);
        if cached != HEADER_UNKNOWN {
            return Some(cached);
        }
        let end = header_on(file, path)?;
        self.header_cache.store(end, Ordering::Release);
        Some(end)
    }

    pub(crate) fn synced(&self, at: SyncPoint) {
        #[cfg(debug_assertions)]
        if crate::durability::flushes_skipped() {
            return;
        }
        let mut s = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        s.dirty.ranges.retain(|&(seq, _, _)| seq >= at.seq);
        for (side, end) in [(Side::Trailer, at.trailer), (Side::Header, at.header)] {
            let slot = s.side_mut(side);
            if end.is_none() && slot.is_none() {
                continue;
            }
            slot.get_or_insert_with(End::default).cover(at.cover, end);
        }
    }

    fn opened_inner(&self, side: Side, end: u64) {
        let mut s = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        s.store_table = store_table(&self.path);
        let version = s.version();
        let rec = s.side_mut(side).get_or_insert_with(End::default);
        if rec.possible().next().is_some() || rec.fresh() {
            return;
        }
        rec.durable = Some((version, Some(end)));
    }

    /// A fresh version with no end: a sync that began on the file that was
    /// at `path` before is stale.
    fn created_inner(&self, side: Side) {
        let mut s = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        s.store_table = store_table(&self.path);
        let version = s.version();
        *s.side_mut(side) = Some(End {
            durable: Some((version, None)),
            written: Vec::new(),
            attempted: Vec::new(),
        });
    }
}

fn registry() -> &'static Mutex<HashMap<PathBuf, Arc<ProbeFile>>> {
    static R: OnceLock<Mutex<HashMap<PathBuf, Arc<ProbeFile>>>> = OnceLock::new();
    R.get_or_init(|| Mutex::new(HashMap::new()))
}

fn state_for(path: &Path) -> Arc<ProbeFile> {
    let mut r = registry().lock().unwrap_or_else(|e| e.into_inner());
    if let Some(state) = r.get(path) {
        return Arc::clone(state);
    }
    let state = Arc::new(ProbeFile {
        path: path.to_path_buf(),
        inner: Mutex::new(ProbeInner {
            dirty: Dirty::default(),
            trailer: None,
            header: None,
            next_version: 0,
            store_table: store_table(path),
        }),
        header_lock: Mutex::new(()),
        logged_safe: AtomicU64::new(0),
        header_cache: AtomicU64::new(HEADER_UNKNOWN),
    });
    r.insert(path.to_path_buf(), Arc::clone(&state));
    state
}

/// What a sync starting now covers: the writes made before it, and the
/// trailer and leading header ends it makes durable. `cover` is the version
/// it took; every end written before it carries a lower one.
#[doc(hidden)]
pub struct SyncPoint {
    seq: u64,
    cover: u64,
    trailer: Option<u64>,
    header: Option<u64>,
}

/// A sync covers only the writes that landed before it began. A write that
/// lands while it waits, or is still in flight, is not covered by it.
/// `file` is a leading-header table's handle (`None` for a trailing one):
/// its header is read here, under the lock that takes the sync's version,
/// so a sync that takes a later version never saw an older header.
#[doc(hidden)]
pub fn sync_begin(path: &Path, file: Option<&std::fs::File>) -> SyncPoint {
    let state = state_for(path);
    state.sync_begin_with(file.is_some(), || {
        file.and_then(|f| state.read_header_for_sync(f, path))
    })
}

/// A sync that began at `at` finished: the writes it covered are durable,
/// and so is the last end written before it. Ends written after it stay
/// possible. A sync that began earlier can finish after a later one; its
/// lower version leaves the later one's record alone. A barrier the debug
/// build skipped (`skip-flushes`) made nothing durable, so it records
/// nothing.
#[doc(hidden)]
pub fn synced(path: &Path, at: SyncPoint) {
    state_for(path).synced(at);
}

/// A leading-header table opened from disk: the header end it read is
/// durable, unless the probe already has a record of the path.
pub(crate) fn opened_leading(path: &Path, end: u64) -> Arc<ProbeFile> {
    let state = state_for(path);
    state.opened_inner(Side::Header, end);
    state.set_header_cache(Some(end));
    state
}

/// A leading-header table created at `path` has no durable header yet.
pub(crate) fn created_leading(path: &Path) -> Arc<ProbeFile> {
    let state = state_for(path);
    state.created_inner(Side::Header);
    state.set_header_cache(Some(crate::file::FILE_HEADER_LEN as u64));
    state
}

/// The leading header end `file` holds: bytes 8..16, read through the
/// store's portable positional read. The probe's own read is not the
/// caller's, so [`crate::read_count`] leaves it out.
pub(crate) fn header_on(file: &std::fs::File, path: &Path) -> Option<u64> {
    let mut b = [0u8; 8];
    crate::read_count::uncounted(|| crate::file::handle_pread_all(file, path, 8, &mut b)).ok()?;
    Some(u64::from_le_bytes(b))
}

/// A trailing table opened from disk: its footer end is durable, unless the
/// probe already has a record of the path (a table this process created
/// and has not synced keeps no durable end).
#[doc(hidden)]
pub fn opened_trailing(path: &Path, end: u64) -> Arc<ProbeFile> {
    let state = state_for(path);
    state.opened_inner(Side::Trailer, end);
    state.set_header_cache(None);
    state
}

/// A trailing table created at `path` has no durable end yet, whatever an
/// earlier file at that path had.
pub(crate) fn created_trailing(path: &Path) -> Arc<ProbeFile> {
    let state = state_for(path);
    state.created_inner(Side::Trailer);
    state.set_header_cache(None);
    state
}

#[derive(Clone, Copy)]
enum Side {
    Trailer,
    Header,
}

/// One file's length ends: the one a sync (or open) made durable, and the
/// ones written since that no sync has covered. A crash can leave any of
/// them on the device, so all of them are possible ends.
#[derive(Default)]
struct End {
    /// (version, end). `None` end: created this process, nothing durable.
    durable: Option<(u64, Option<u64>)>,
    /// (version, end), oldest first.
    written: Vec<(u64, u64)>,
    /// (version, end) of length writes that returned `Err`. Part of one may
    /// be on disk, so its end stays possible until a later length write that
    /// landed is synced. It is never the end a sync makes durable.
    attempted: Vec<(u64, u64)>,
}

impl End {
    /// The end a sync starting now makes durable, if any is known.
    fn latest(&self) -> Option<u64> {
        self.written
            .last()
            .map(|&(_, end)| end)
            .or_else(|| self.durable.and_then(|(_, end)| end))
    }

    fn cover(&mut self, cover: u64, end: Option<u64>) {
        if self.durable.is_some_and(|(have, _)| have >= cover) {
            return;
        }
        let end = end.or_else(|| self.durable.and_then(|(_, end)| end));
        if let Some(ok) = self
            .written
            .iter()
            .filter(|&&(v, _)| v <= cover)
            .map(|&(v, _)| v)
            .max()
        {
            self.attempted.retain(|&(v, _)| v > ok);
        }
        self.durable = Some((cover, end));
        self.written.retain(|&(v, _)| v > cover);
    }

    /// Every end a crash can leave.
    fn possible(&self) -> impl Iterator<Item = u64> + '_ {
        self.durable
            .and_then(|(_, end)| end)
            .into_iter()
            .chain(self.written.iter().map(|&(_, end)| end))
            .chain(self.attempted.iter().map(|&(_, end)| end))
    }

    /// Created this process and never synced.
    fn fresh(&self) -> bool {
        self.durable.is_some_and(|(_, end)| end.is_none())
    }
}

/// Class A stems can live in a cold directory with no `meta` beside them.
const CLASS_A_STEMS: [&str; 16] = [
    "txout.body",
    "seqsigwit.body",
    "spent.body",
    "create.loc",
    "create.loc.ovf",
    "create.off",
    "seqsigwit.loc",
    "seqsigwit.loc.ovf",
    "seqsigwit.off",
    "txid.body",
    "txstat.body",
    "txstat.ovf",
    "txstat.blk",
    "input.loc",
    "input.off",
    "input.body",
];

fn unsynced_in(d: &Dirty, from: u64, to: u64) -> bool {
    d.ranges
        .iter()
        .chain(d.pending.iter())
        .any(|&(_, s, e)| s < to && e > from)
}

/// A write [`write_table`] classified and its caller has not yet finished. Drop it
/// once the write returns, `Ok` or `Err`: a failed write may have landed
/// some bytes. A payload range takes the current sync epoch then, so a sync
/// that began while it was in flight does not clear it. A length (footer or
/// leading header) becomes a written end only through [`Landing::landed`].
/// After [`Landing::failed`] part of it may be on disk, so its end is kept
/// as possible but never made durable, and the previous ends stay.
#[must_use = "hold it until the write returns"]
#[doc(hidden)]
pub struct Landing<'a> {
    state: StateRef<'a>,
    payload: Option<u64>,
    length: Option<(Side, u64)>,
    outcome: Outcome,
}

enum StateRef<'a> {
    Borrowed(&'a ProbeFile),
    Owned(Arc<ProbeFile>),
}

impl StateRef<'_> {
    fn get(&self) -> &ProbeFile {
        match self {
            Self::Borrowed(state) => state,
            Self::Owned(state) => state,
        }
    }
}

/// How a length write ended. A Landing dropped with neither call was only a
/// classification (a probe query) and records no end.
#[derive(Clone, Copy, PartialEq)]
enum Outcome {
    Unknown,
    Landed,
    Failed,
}

impl<'a> Landing<'a> {
    /// The write returned `Ok`.
    pub fn landed(mut self) {
        self.outcome = Outcome::Landed;
    }

    /// The write returned `Err`: part of it may be on disk.
    pub fn failed(mut self) {
        self.outcome = Outcome::Failed;
    }
}

impl Drop for Landing<'_> {
    fn drop(&mut self) {
        if self.payload.is_none() && self.outcome == Outcome::Unknown && self.length.is_none() {
            return;
        }
        let state = self.state.get();
        let mut s = state.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(id) = self.payload {
            let d = &mut s.dirty;
            if let Some(i) = d.pending.iter().position(|&(p, _, _)| p == id) {
                let (_, from, to) = d.pending.swap_remove(i);
                add_range(&mut d.ranges, d.epoch, from, to);
            }
        }
        // A length that returned `Err` may have landed in part: its end
        // stays possible, but never becomes durable.
        if let Some((side, end)) = self.length {
            if self.outcome != Outcome::Unknown {
                let version = s.version();
                let rec = s.side_mut(side).get_or_insert_with(End::default);
                if self.outcome == Outcome::Landed {
                    rec.written.push((version, end));
                } else {
                    rec.attempted.push((version, end));
                }
            }
        }
    }
}

/// Called with the durable `committed` end before every TableFile pwrite,
/// and before a bulk write that bypasses the door. Hold the [`Landing`]
/// until the write returns.
#[allow(clippy::too_many_arguments)]
pub(crate) fn write_table<'a>(
    state: &'a ProbeFile,
    path: &'a Path,
    committed: u64,
    offset: u64,
    bytes: &[u8],
    trailing: bool,
    header_len: u64,
    kind: WriteKind,
) -> Landing<'a> {
    let (class, committed, landing) = classify_in(
        StateRef::Borrowed(state),
        path,
        committed,
        offset,
        bytes,
        trailing,
        header_len,
        kind,
    );
    if let Some(class) = class {
        if probe_out().is_some() {
            if let Some(bit) = safe_bit(class) {
                let flag = 1u64 << bit;
                if state.logged_safe.load(Ordering::Relaxed) & flag == 0 {
                    log(class, path, committed, offset, bytes.len() as u64);
                    state.logged_safe.fetch_or(flag, Ordering::Relaxed);
                }
            } else {
                log(class, path, committed, offset, bytes.len() as u64);
            }
        }
    }
    landing
}

/// The class of one write, the durable end it was judged against, and the
/// landing that records it.
#[doc(hidden)]
pub fn classify<'a>(
    path: &'a Path,
    committed: u64,
    offset: u64,
    bytes: &[u8],
    trailing: bool,
    header_len: u64,
    kind: WriteKind,
) -> (Option<&'static str>, u64, Landing<'a>) {
    let state = state_for(path);
    classify_in(
        StateRef::Owned(state),
        path,
        committed,
        offset,
        bytes,
        trailing,
        header_len,
        kind,
    )
}

#[allow(clippy::too_many_arguments)]
fn classify_in<'a>(
    state: StateRef<'a>,
    path: &Path,
    committed: u64,
    offset: u64,
    bytes: &[u8],
    trailing: bool,
    header_len: u64,
    kind: WriteKind,
) -> (Option<&'static str>, u64, Landing<'a>) {
    let len = bytes.len() as u64;
    if len == 0 {
        return (
            None,
            committed,
            Landing {
                state,
                payload: None,
                length: None,
                outcome: Outcome::Unknown,
            },
        );
    }
    let side = if trailing {
        Side::Trailer
    } else {
        Side::Header
    };
    let mut landing_payload = None;
    let mut landing_length = None;
    let (class, committed, store_table) = {
        let probe = state.get();
        let mut s = probe.inner.lock().unwrap_or_else(|e| e.into_inner());
        // Every end a crash can leave: the last one a sync covered, each one
        // written since, and for a leading header the end the file holds now
        // (`committed`; a publish moves RAM first). A payload below the longest
        // overwrites bytes some outcome names. A length is judged from the
        // longest too: a byte between the ends was named by an earlier length,
        // checked when it was published, or rewritten in place, classed when
        // it was written. A fresh file is one this process created and never
        // synced.
        let (committed, fresh) = {
            let rec = s.side(side);
            let leading = (!trailing).then_some(committed);
            let longest = rec.into_iter().flat_map(End::possible).chain(leading).max();
            (
                longest.unwrap_or(header_len),
                !trailing && rec.is_some_and(End::fresh),
            )
        };
        let end = offset + len;
        let len_field = kind == WriteKind::Length;
        let class = if len_field {
            // An 8-byte length field holds the new length. A trailing footer
            // ends at it.
            let new = match <[u8; 8]>::try_from(bytes) {
                Ok(field) => u64::from_le_bytes(field),
                Err(_) => end,
            };
            landing_length = Some((side, new));
            // A trailing length counts its footer, so the payload it names ends
            // one footer earlier, and starts where the old footer sat.
            let footer = if trailing {
                crate::file::TRAILING_FOOTER_LEN as u64
            } else {
                0
            };
            let (lo, hi) = (committed.saturating_sub(footer), new.saturating_sub(footer));
            // The bytes the new length names must be synced, or imaged by a live
            // mark, before the length is safe.
            let named_unsynced = unsynced_in(&s.dirty, lo, hi);
            crate::page_guard::with_armed_view(path, |armed| {
                let named_safe = !named_unsynced || armed.covers(lo, hi.saturating_sub(lo));
                if new <= committed {
                    // A length that does not grow names only durable bytes. The
                    // rewrite itself can still tear across sectors.
                    Some(in_place_class_armed(armed, offset, len))
                } else if armed.touches(lo, hi.saturating_sub(lo)) && !armed.covers(offset, len) {
                    // A restore after a crash rewrites the marked pages under the
                    // bytes this length names from the mark's images, and leaves the
                    // length. Synced or not, those bytes are the mark's, not the
                    // length's. The arm map is per file, so "the mark" is the file's
                    // live arm.
                    Some("LEN_ON_MARK")
                } else if named_safe && armed.covers(offset, len) && named_unsynced {
                    Some("LEN_ARMED")
                } else if !named_safe && !trailing && new <= SECTOR {
                    // The length field and every byte it names share sector 0, which
                    // lands whole.
                    Some("LEN_ONE_SECTOR")
                } else if !named_safe {
                    Some("LEN_BEFORE_SYNC")
                } else if offset / SECTOR != (end - 1) / SECTOR && !armed.covers(offset, len) {
                    // The named bytes are synced, but the length itself (a trailing
                    // footer) spans two sectors with no mark, and can land torn.
                    Some("LEN_MULTI_SECTOR")
                } else {
                    Some("LEN_AFTER_SYNC")
                }
            })
        } else if offset >= committed {
            None
        } else if fresh && committed <= header_len {
            // Only the header of a file nothing has synced yet.
            Some("CREATE")
        } else {
            Some(in_place_class(path, offset, len))
        };
        if !len_field {
            let d = &mut s.dirty;
            let id = d.next_pending;
            d.pending.push((id, offset, end));
            d.next_pending += 1;
            landing_payload = Some(id);
        }
        // A store writes its tables before `meta`, so a cached false may
        // become true during the store's lifetime. Only cache a true result.
        let mut in_store_table = s.store_table;
        if !in_store_table && class.is_some() {
            in_store_table = store_table(path);
            if in_store_table {
                s.store_table = true;
            }
        }
        (class, committed, in_store_table)
    };
    let class = class.map(|class| if store_table { class } else { "FIXTURE" });
    (
        class,
        committed,
        Landing {
            state,
            payload: landing_payload,
            length: landing_length,
            outcome: Outcome::Unknown,
        },
    )
}

/// A write over durable bytes: safe when a live mark images its pages or it
/// stays inside one sector.
fn in_place_class(path: &Path, offset: u64, len: u64) -> &'static str {
    crate::page_guard::with_armed_view(path, |armed| in_place_class_armed(armed, offset, len))
}

fn in_place_class_armed(
    armed: crate::page_guard::ArmedView<'_>,
    offset: u64,
    len: u64,
) -> &'static str {
    if armed.covers(offset, len) {
        "ARMED"
    } else if offset / SECTOR == (offset + len - 1) / SECTOR {
        "ONE_SECTOR"
    } else {
        "MULTI_SECTOR"
    }
}

/// A Class A stem, a file in a cold index directory, or a file in a store.
/// A split store's cold directory has no `meta`, so its tables are named.
fn store_table(path: &Path) -> bool {
    let name_in = |p: Option<&Path>, names: &[&str]| {
        p.and_then(Path::file_name)
            .and_then(|n| n.to_str())
            .is_some_and(|n| names.contains(&n))
    };
    name_in(Some(path), &CLASS_A_STEMS)
        || name_in(path.parent(), crate::store::COLD_INDEX_DIRS)
        || in_store(path)
}

/// A store has `meta` beside its files, or beside their directory.
fn in_store(path: &Path) -> bool {
    let dir = path.parent();
    dir.is_some_and(|d| d.join("meta").is_file())
        || dir
            .and_then(Path::parent)
            .is_some_and(|d| d.join("meta").is_file())
}

thread_local! {
    static SYMBOLICATIONS: Cell<u64> = const { Cell::new(0) };
}

/// How many times this thread resolved a probe stack to symbols.
///
/// A second log from the same instruction pointers must not increment it.
#[doc(hidden)]
pub fn symbolication_count() -> u64 {
    SYMBOLICATIONS.with(Cell::get)
}

/// `libc::backtrace` pointers for this thread. Resolving them to names is
/// most of the probe's cost, and one stack is logged once.
fn stack_fingerprint() -> Option<u64> {
    #[cfg(any(all(target_os = "linux", target_env = "gnu"), target_vendor = "apple",))]
    {
        use std::hash::{Hash, Hasher};
        let mut buf = [std::ptr::null_mut::<libc::c_void>(); 48];
        // SAFETY: `buf` is a local array. `backtrace` writes at most that
        // many pointers and returns how many it wrote.
        let n = unsafe { libc::backtrace(buf.as_mut_ptr(), buf.len() as libc::c_int) };
        if n <= 0 {
            return None;
        }
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        for ptr in &buf[..n as usize] {
            (*ptr as usize).hash(&mut hasher);
        }
        Some(hasher.finish())
    }
    #[cfg(not(any(all(target_os = "linux", target_env = "gnu"), target_vendor = "apple",)))]
    {
        None
    }
}

fn logged_stacks() -> std::sync::MutexGuard<'static, HashSet<String>> {
    static STACKS: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    STACKS
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

fn probe_out() -> Option<&'static std::ffi::OsStr> {
    static OUT: OnceLock<Option<std::ffi::OsString>> = OnceLock::new();
    OUT.get_or_init(|| std::env::var_os("WRITE_PROBE_OUT"))
        .as_deref()
}

#[doc(hidden)]
pub fn log(class: &str, path: &Path, committed: u64, offset: u64, len: u64) {
    let Some(out) = probe_out() else {
        return;
    };
    let strip = |s: &str| -> String { s.chars().filter(|c| !c.is_ascii_digit()).collect() };
    let name = strip(
        &path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default(),
    );
    let parent = path
        .parent()
        .and_then(|p| p.file_name())
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let parent = if parent.contains('.') || parent == "guard" {
        strip(&parent)
    } else {
        "<tmp>".to_string()
    };
    // The classifier passes these classes without reading frames, so they
    // skip the backtrace, which is most of the probe's cost.
    if SAFE_CLASSES.contains(&class) {
        write_entry(
            out,
            format!("{class} {parent}/{name}"),
            committed,
            offset,
            len,
            &[],
        );
        return;
    }
    // Class and normalized path are known without symbols. The same
    // instruction pointers already produced this entry.
    let quick = stack_fingerprint().map(|fp| format!("{class} {parent}/{name} {fp:016x}"));
    if let Some(quick) = &quick {
        if logged_stacks().contains(quick) {
            return;
        }
    }
    SYMBOLICATIONS.with(|n| n.set(n.get() + 1));
    let bt = std::backtrace::Backtrace::force_capture().to_string();
    let frames: Vec<String> = bt
        .lines()
        .map(str::trim)
        .filter(|l| l.contains("rbitcoin_"))
        .filter(|l| !l.contains("write_probe::") && !l.contains("::file::"))
        .map(|l| l.split_once(": ").map_or(l, |(_, f)| f).to_string())
        .take(8)
        .collect();
    // A write straight from a test body has no rbitcoin_ frame above it.
    let test_frame = bt
        .lines()
        .map(str::trim)
        .find(|l| l.contains("suite::") || l.contains("tests::"))
        .map(|l| l.split_once(": ").map_or(l, |(_, f)| f).to_string());
    let caller = frames
        .first()
        .cloned()
        .or_else(|| test_frame.map(|t| format!("test-body:{t}")))
        .unwrap_or_else(|| format!("?thread={}", std::thread::current().name().unwrap_or("?")));
    // Every distinct stack is its own entry: a test hook reaching a
    // production write first must not hide the production stack after it.
    let stack = {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        frames.hash(&mut h);
        h.finish()
    };
    let key = format!("{class} {parent}/{name} {caller}#{stack:016x}");
    let rest: Vec<String> = frames.into_iter().skip(1).collect();
    write_entry(out, key, committed, offset, len, &rest);
    if let Some(quick) = quick {
        logged_stacks().insert(quick);
    }
}

/// Classes `scripts/write-probe-classify.py` passes as safe by structure.
/// Keep the two lists the same.
const SAFE_CLASSES: &[&str] = &[
    "CREATE",
    "ARMED",
    "ONE_SECTOR",
    "LEN_ONE_SECTOR",
    "LEN_ARMED",
    "LEN_AFTER_SYNC",
    "FIXTURE",
];

/// Append one entry the first time its key is seen. A log that cannot be
/// written fails the run: a dropped entry would let the classifier pass
/// writes it never saw.
fn write_entry(
    out: &std::ffi::OsStr,
    key: String,
    committed: u64,
    offset: u64,
    len: u64,
    frames: &[String],
) {
    use std::io::Write as _;
    static SEEN: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let mut seen = SEEN
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if seen.contains(&key) {
        return;
    }
    let mut line = format!("PROBE {key} end={committed} off={offset} len={len}\n");
    for f in frames {
        line.push_str("    ");
        line.push_str(f);
        line.push('\n');
    }
    let wrote = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(out)
        .and_then(|mut fh| fh.write_all(line.as_bytes()));
    if let Err(e) = wrote {
        panic!(
            "write probe: cannot append to {}: {e}",
            Path::new(out).display()
        );
    }
    seen.insert(key);
}
