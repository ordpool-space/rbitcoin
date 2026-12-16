//! BIP158 basic filter index (`blockfilter.idx/` + `blockfilter.body/`).
//!
//! Additive side table: Class A is unchanged and a missing dir is "not built".
//! Slots are dense from height 0 on the best chain. A reorg truncates above
//! the new tip and those heights are written again.
//!
//! One fixed idx slot per height carries the record's offset and length, so
//! any height's hash or header is one idx pread, and any run of filters is one
//! idx pread plus one body pread per segment. The slot keeps `header_fk` so
//! open can drop slots a crash left on a stale branch.
//!
//! ```text
//! blockfilter.idx/meta      fmt:u32=1
//! blockfilter.idx/NNNNNN    slot[i] = off:u32 ‖ len:u32 ‖ header_fk:u64
//!                                     ‖ filter_hash:[u8;32] ‖ filter_header:[u8;32]
//! blockfilter.body/NNNNNN   filter bytes (Core `BlockFilter` content), records back to back
//! ```
//!
//! When the next record's **start** would exceed `u32::MAX`, a new `NNNNNN`
//! pair starts (the sp_tweaks rule).
//!
//! **Commit order:** a `put` is an append with no mark (crash-recovery.md,
//! the sector rule). Body and idx bytes are written past their ends and
//! synced, then the body length, then the idx length, each synced. `put`
//! holds its writer lock through those syncs. After power loss the idx HWM may cover a torn slot and the body
//! may hold bytes of an uncommitted record: open keeps the longest prefix of
//! slots whose records run back to back inside the body, cuts the body to its
//! end, and the caller checks `header_fk` against `confirmed[]`.
//! `clamp_torn_tail` is that stream trim.

use crate::error::StoreError;
use crate::file::{TableFile, FILE_HEADER_LEN};
use crate::page_guard::{self, Append};
use crate::seg_pair::{locate, SegDirs, SegPair, MAX_RECORD_LEN};
use crate::sp_tweaks::{SpTweaksTable, StagedBlocks};
use rbitcoin_primitives::{bytes, le_u32, le_u64, Fk, Height, TableKind};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, RwLock};

#[cfg(debug_assertions)]
static FAIL_REPAIR: Mutex<std::collections::BTreeMap<PathBuf, u8>> =
    Mutex::new(std::collections::BTreeMap::new());

/// Make the next `count` `repair_body` calls for `path` report that the
/// idx slot moved, without writing.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn fail_next_block_filter_repair(path: &Path) {
    let mut armed = FAIL_REPAIR.lock().unwrap_or_else(|e| e.into_inner());
    let n = armed.entry(path.to_path_buf()).or_default();
    *n = n.saturating_add(1);
}

#[cfg(debug_assertions)]
fn take_fail_repair(path: &Path) -> bool {
    let mut armed = FAIL_REPAIR.lock().unwrap_or_else(|e| e.into_inner());
    let Some(n) = armed.get_mut(path) else {
        return false;
    };
    *n = n.saturating_sub(1);
    if *n == 0 {
        armed.remove(path);
    }
    true
}

#[doc(hidden)]
pub const SLOT: u64 = 80;
#[doc(hidden)]
pub const IDX_FMT: u32 = 1;
#[doc(hidden)]
pub const HDR: u64 = FILE_HEADER_LEN as u64;

/// Per-height idx facts (no filter bytes).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockFilterSlot {
    pub header_fk: Fk,
    pub filter_hash: [u8; 32],
    pub filter_header: [u8; 32],
}

/// One height to append.
pub struct BlockFilterRecord<'a> {
    pub height: Height,
    pub slot: BlockFilterSlot,
    pub filter: &'a [u8],
}

#[doc(hidden)]
pub struct Inner {
    pub segs: Vec<SegPair>,
    /// Append point of the last pair: its body's logical length (`HDR` when
    /// empty).
    pub tail_end: u64,
}

impl Inner {
    #[doc(hidden)]
    pub fn next(&self) -> u64 {
        self.segs.iter().map(|s| s.n_slots).sum()
    }

    #[doc(hidden)]
    pub fn locate(&self, height: Height) -> Option<(usize, u64)> {
        locate(&self.segs, u64::from(height.0))
    }
}

/// Height-dense basic filter table.
pub struct BlockFilterTable {
    pub dirs: SegDirs,
    pub inner: RwLock<Inner>,
    /// Serializes `put` and `truncate_through` (one writer at a time).
    pub writer: Mutex<()>,
}

/// A filter's bytes and idx facts.
pub type StoredBlockFilter = (Vec<u8>, BlockFilterSlot);
/// Idx rows grouped by segment index.
#[doc(hidden)]
pub type SegRows = Vec<(usize, Vec<SlotRow>)>;

#[doc(hidden)]
pub struct SlotRow {
    pub off: u32,
    pub len: u32,
    pub slot: BlockFilterSlot,
}

#[doc(hidden)]
pub fn encode_slot(off: u32, len: u32, s: &BlockFilterSlot) -> [u8; SLOT as usize] {
    let mut b = [0u8; SLOT as usize];
    b[0..4].copy_from_slice(&off.to_le_bytes());
    b[4..8].copy_from_slice(&len.to_le_bytes());
    b[8..16].copy_from_slice(&s.header_fk.0.to_le_bytes());
    b[16..48].copy_from_slice(&s.filter_hash);
    b[48..80].copy_from_slice(&s.filter_header);
    b
}

#[doc(hidden)]
pub fn decode_slot(b: &[u8; SLOT as usize]) -> SlotRow {
    SlotRow {
        off: le_u32!(b, 0),
        len: le_u32!(b, 4),
        slot: BlockFilterSlot {
            header_fk: Fk(le_u64!(b, 8)),
            filter_hash: bytes!(b, 16, 32),
            filter_header: bytes!(b, 48, 32),
        },
    }
}

impl SlotRow {
    #[doc(hidden)]
    pub fn end(&self) -> u64 {
        u64::from(self.off) + u64::from(self.len)
    }
}

#[doc(hidden)]
pub fn read_rows(seg: &SegPair, local: u64, n: u64) -> Result<Vec<SlotRow>, StoreError> {
    let mut b = vec![0u8; (n * SLOT) as usize];
    seg.idx.read_at(HDR + local * SLOT, &mut b)?;
    Ok(b.as_chunks::<{ SLOT as usize }>()
        .0
        .iter()
        .map(decode_slot)
        .collect())
}

/// Rows a read may size its span from: each starts where the one before it
/// ends, none is longer than [`MAX_RECORD_LEN`], and the run lies inside
/// `HDR..=body_end`.
fn rows_fit(rows: &[SlotRow], body_end: u64) -> bool {
    if !rows.windows(2).all(|w| u64::from(w[1].off) == w[0].end()) {
        return false;
    }
    if !rows.iter().all(|r| u64::from(r.len) <= MAX_RECORD_LEN) {
        return false;
    }
    let (Some(first), Some(last)) = (rows.first(), rows.last()) else {
        return true;
    };
    [HDR, u64::from(first.off), last.end(), body_end].is_sorted()
}

impl BlockFilterTable {
    #[doc(hidden)]
    pub fn idx_dir(dir: &Path) -> PathBuf {
        dir.join("blockfilter.idx")
    }

    #[doc(hidden)]
    pub fn body_dir(dir: &Path) -> PathBuf {
        dir.join("blockfilter.body")
    }

    #[doc(hidden)]
    pub fn meta_path(dir: &Path) -> PathBuf {
        Self::idx_dir(dir).join("meta")
    }

    #[doc(hidden)]
    pub fn seg_dirs(dir: &Path) -> SegDirs {
        SegDirs::new(
            Self::idx_dir(dir),
            Self::body_dir(dir),
            TableKind::BlockFilter,
        )
    }

    #[doc(hidden)]
    pub fn with_segs(dir: &Path, segs: Vec<SegPair>, tail_end: u64) -> Self {
        Self {
            dirs: Self::seg_dirs(dir),
            inner: RwLock::new(Inner { segs, tail_end }),
            writer: Mutex::new(()),
        }
    }

    /// A failed put poisons its segment files, and a length may be durable in
    /// one of a pair and not the other. Reopen fits the pairs, so every put,
    /// cut, and repair waits for it.
    fn refuse_after_failed_put(&self) -> Result<(), StoreError> {
        for seg in &self.read().segs {
            seg.idx.refuse_if_poisoned()?;
            seg.body.refuse_if_poisoned()?;
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn create(dir: &Path) -> Result<Self, StoreError> {
        std::fs::create_dir_all(Self::idx_dir(dir)).map_err(|e| StoreError::io(dir, e))?;
        std::fs::create_dir_all(Self::body_dir(dir)).map_err(|e| StoreError::io(dir, e))?;
        let seg = Self::seg_dirs(dir).create(0, 0)?;
        // `meta` names a built table, so it appears last and whole: a create
        // that fails or crashes before it leaves dirs that `open_or_create`
        // starts again.
        crate::file::write_meta_file(&Self::meta_path(dir), &IDX_FMT.to_le_bytes())?;
        // The first forward commit syncs only the segment files. `meta`, the
        // segment names, and the two table directories have to be durable
        // before a put can return.
        for d in [Self::idx_dir(dir), Self::body_dir(dir), dir.to_path_buf()] {
            crate::file::fsync_parent_dir(&d).map_err(|e| StoreError::io(&d, e))?;
        }
        Ok(Self::with_segs(dir, vec![seg], HDR))
    }

    #[doc(hidden)]
    pub fn open(dir: &Path) -> Result<Self, StoreError> {
        let meta = TableFile::open(Self::meta_path(dir), TableKind::ArrayLink)?;
        if meta.logical_len() < HDR + 4 {
            return Err(StoreError::Corrupt("blockfilter.idx/meta short"));
        }
        let mut fmt = [0u8; 4];
        meta.read_at(HDR, &mut fmt)?;
        if u32::from_le_bytes(fmt) != IDX_FMT {
            return Err(StoreError::Corrupt("blockfilter idx format"));
        }
        let mut segs = Self::seg_dirs(dir).open(SLOT)?;
        // Commits only append, so only the last pair with rows and the empty
        // pairs after it can be torn: a put that fills one pair and rolls the
        // next publishes the first pair's lengths before the next pair's.
        let from = segs.iter().rposition(|s| s.n_slots > 0).unwrap_or(0);
        let mut tail_end = HDR;
        for seg in &mut segs[from..] {
            tail_end = Self::clamp_torn_tail(seg)?;
        }
        let mut first_slot = 0;
        for seg in &mut segs {
            seg.first_slot = first_slot;
            first_slot += seg.n_slots;
        }
        Ok(Self::with_segs(dir, segs, tail_end))
    }

    /// Drop trailing slots until the last one chains onto its predecessor and
    /// ends inside the body, then cut the idx and body to it.
    ///
    /// Commits only append, so a crash can only tear the tail: this reads a
    /// few slots at the end, not the whole idx.
    #[doc(hidden)]
    pub fn clamp_torn_tail(seg: &mut SegPair) -> Result<u64, StoreError> {
        let body_len = seg.body.logical_len();
        let mut keep = seg.n_slots;
        let end = loop {
            let Some(last) = keep.checked_sub(1) else {
                break HDR;
            };
            let first = last.saturating_sub(1);
            let rows = read_rows(seg, first, last - first + 1)?;
            let row = &rows[rows.len() - 1];
            let start = if last == 0 { HDR } else { rows[0].end() };
            if u64::from(row.off) == start && row.end() <= body_len {
                break row.end();
            }
            keep = last;
        };
        let idx_len = HDR + keep * SLOT;
        if keep < seg.n_slots || seg.idx.logical_len() != idx_len || body_len != end {
            rbitcoin_log::warn!(
                "blockfilter: dropping torn tail file={:06} slots {}→{} body {}→{}",
                seg.file_id,
                seg.n_slots,
                keep,
                body_len,
                end
            );
            seg.idx.set_logical_len(idx_len)?;
            seg.idx.flush()?;
            seg.body.set_logical_len(end)?;
            seg.body.flush()?;
        }
        seg.n_slots = keep;
        Ok(end)
    }

    /// Open the table under `dir`, or create an empty one. Only a `meta`
    /// that is absent starts a new table; a stat error is returned and
    /// nothing is removed.
    pub fn open_or_create(dir: impl AsRef<Path>) -> Result<Self, StoreError> {
        let dir = dir.as_ref();
        let meta = Self::meta_path(dir);
        if meta.try_exists().map_err(|e| StoreError::io(&meta, e))? {
            return Self::open(dir);
        }
        let _ = std::fs::remove_dir_all(Self::idx_dir(dir));
        let _ = std::fs::remove_dir_all(Self::body_dir(dir));
        Self::create(dir)
    }

    #[doc(hidden)]
    pub fn read(&self) -> std::sync::RwLockReadGuard<'_, Inner> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    #[doc(hidden)]
    pub fn write(&self) -> std::sync::RwLockWriteGuard<'_, Inner> {
        self.inner.write().unwrap_or_else(|e| e.into_inner())
    }

    /// Next height this table accepts (0 when empty).
    pub fn next_height(&self) -> Height {
        Height(self.read().next() as u32)
    }

    pub fn trim_prealloc(&self, tighten_slab: bool) -> Result<u64, StoreError> {
        let _writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        self.refuse_after_failed_put()?;
        let inner = self.read();
        let mut released = 0u64;
        self.dirs
            .trim_prealloc(&inner.segs, tighten_slab, &mut released)?;
        Ok(released)
    }

    /// Idx facts at `height` (one pread). `None` past the watermark.
    pub fn slot(&self, height: Height) -> Result<Option<BlockFilterSlot>, StoreError> {
        Ok(self.slots(height, height)?.and_then(|mut v| v.pop()))
    }

    /// Idx rows for `start..=end` grouped by segment (one pread each).
    #[doc(hidden)]
    pub fn rows(inner: &Inner, start: Height, end: Height) -> Result<Option<SegRows>, StoreError> {
        if start > end {
            return Ok(None);
        }
        if inner.locate(end).is_none() {
            return Ok(None);
        }
        let Some((mut si, mut local)) = inner.locate(start) else {
            return Ok(None);
        };
        let mut left = u64::from(end.0 - start.0) + 1;
        let mut out = Vec::new();
        while left > 0 {
            let seg = &inner.segs[si];
            let run = left.min(seg.n_slots - local);
            out.push((si, read_rows(seg, local, run)?));
            left -= run;
            si += 1;
            local = 0;
        }
        Ok(Some(out))
    }

    /// Filter headers at heights 1,000, 2,000, … through `stop`.
    ///
    /// One idx pread per checkpoint. `None` when `stop` is past the watermark.
    pub fn checkpoint_headers(&self, stop: Height) -> Result<Option<Vec<[u8; 32]>>, StoreError> {
        let inner = self.read();
        if inner.locate(stop).is_none() {
            return Ok(None);
        }
        if stop.0 < 1000 {
            return Ok(Some(Vec::new()));
        }
        let mut out = Vec::new();
        let mut h = 1000u32;
        while h <= stop.0 {
            let Some((si, local)) = inner.locate(Height(h)) else {
                return Ok(None);
            };
            let rows = read_rows(&inner.segs[si], local, 1)?;
            let Some(row) = rows.first() else {
                return Err(StoreError::Corrupt("blockfilter checkpoint slot missing"));
            };
            out.push(row.slot.filter_header);
            h = h.saturating_add(1000);
        }
        Ok(Some(out))
    }

    /// Idx facts for `start..=end`. `None` when `end` is past the watermark.
    pub fn slots(
        &self,
        start: Height,
        end: Height,
    ) -> Result<Option<Vec<BlockFilterSlot>>, StoreError> {
        let inner = self.read();
        Ok(Self::rows(&inner, start, end)?.map(|groups| {
            groups
                .into_iter()
                .flat_map(|(_, r)| r)
                .map(|r| r.slot)
                .collect()
        }))
    }

    /// Filters and idx facts for `start..=end`: one idx pread and one body
    /// pread per segment. `None` when `end` is past the watermark.
    pub fn filters(
        &self,
        start: Height,
        end: Height,
    ) -> Result<Option<Vec<StoredBlockFilter>>, StoreError> {
        let inner = self.read();
        let Some(groups) = Self::rows(&inner, start, end)? else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity((end.0 - start.0 + 1) as usize);
        for (si, rows) in groups {
            let lo = u64::from(rows[0].off);
            let hi = rows[rows.len() - 1].end();
            // Slots below the newest are not checked at open: a damaged one
            // must fail this read before it sizes the span.
            if !rows_fit(&rows, inner.segs[si].last_record_end()) {
                return Err(StoreError::Corrupt("blockfilter slot outside the body"));
            }
            let mut span = vec![0u8; (hi - lo) as usize];
            inner.segs[si].body.read_at(lo, &mut span)?;
            for r in rows {
                let bytes = u64::from(r.off)
                    .checked_sub(lo)
                    .and_then(|at| span.get(at as usize..at as usize + r.len as usize))
                    .ok_or(StoreError::Corrupt("blockfilter slot outside the body"))?;
                out.push((bytes.to_vec(), r.slot));
            }
        }
        Ok(Some(out))
    }

    /// Filter bytes and idx facts at `height`. `None` past the watermark.
    pub fn filter(&self, height: Height) -> Result<Option<StoredBlockFilter>, StoreError> {
        Ok(self.filters(height, height)?.and_then(|mut v| v.pop()))
    }

    /// Overwrite the body at `height` when `slot` is still that row and
    /// `filter` has the row's length.
    ///
    /// `Ok(false)` means the idx slot moved and nothing was written.
    pub fn repair_body(
        &self,
        height: Height,
        slot: &BlockFilterSlot,
        filter: &[u8],
    ) -> Result<bool, StoreError> {
        let _writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        self.refuse_after_failed_put()?;
        let inner = self.read();
        let Some((si, local)) = inner.locate(height) else {
            return Err(StoreError::NotFound);
        };
        let rows = read_rows(&inner.segs[si], local, 1)?;
        let row = rows
            .first()
            .ok_or(StoreError::Corrupt("blockfilter repair slot missing"))?;
        if row.slot != *slot {
            return Ok(false);
        }
        if filter.len() != row.len as usize {
            return Err(StoreError::Corrupt("blockfilter repair length"));
        }
        #[cfg(debug_assertions)]
        if take_fail_repair(inner.segs[si].body.path()) {
            return Ok(false);
        }
        inner.segs[si]
            .body
            .write_at_pwrite(u64::from(row.off), filter)?;
        inner.segs[si].body.flush()?;
        Ok(true)
    }

    /// Append consecutive heights starting at [`Self::next_height`], durably.
    ///
    /// The plan, the writes, and the syncs run under the read lock, so a
    /// reader of a committed height does not wait for them. The writer mutex
    /// keeps every other change out. A rolled pair stays local until the
    /// commit is done. Only then does the write lock publish the new pairs,
    /// slot counts, and tail. A failed put leaves readers on the old prefix.
    pub fn put(&self, items: &[BlockFilterRecord<'_>]) -> Result<(), StoreError> {
        self.put_with(items, page_guard::commit_appends)
    }

    /// [`Self::put`], with `commit` publishing the planned appends.
    ///
    /// The filter writer is held across `commit`. A tweak stage held by
    /// `commit` was locked first, so the pair seal does not invert that order.
    #[doc(hidden)]
    pub fn put_with(
        &self,
        items: &[BlockFilterRecord<'_>],
        commit: impl FnOnce(&[Append<'_>]) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let _writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        self.refuse_after_failed_put()?;
        struct Plan {
            si: usize,
            body_at: u64,
            body: Vec<u8>,
            idx_at: u64,
            idx: Vec<u8>,
            body_end: u64,
        }
        let (counts, mut rolled, tail_end) = {
            let inner = self.read();
            let next = inner.next();
            if items
                .iter()
                .zip(next..)
                .any(|(it, want)| u64::from(it.height.0) != want)
            {
                return Err(StoreError::Corrupt(
                    "invariant: blockfilter put not next height",
                ));
            }
            let mut counts: Vec<u64> = inner.segs.iter().map(|s| s.n_slots).collect();
            let mut rolled: Vec<SegPair> = Vec::new();
            let mut tail_end = inner.tail_end;
            let mut plans: Vec<Plan> = Vec::new();
            let mut i = 0usize;
            while i < items.len() {
                if tail_end > u64::from(u32::MAX) {
                    let file_id = u32::try_from(counts.len())
                        .map_err(|_| StoreError::Corrupt("too many segment pairs"));
                    let pair = file_id.and_then(|id| self.dirs.create(id, counts.iter().sum()));
                    match pair {
                        Ok(pair) => rolled.push(pair),
                        Err(e) => {
                            self.dirs.drop_after(&mut rolled, 0);
                            return Err(e);
                        }
                    }
                    counts.push(0);
                    tail_end = HDR;
                }
                let si = counts.len() - 1;
                let mut body = Vec::new();
                let mut idx_blob = Vec::new();
                let mut at = tail_end;
                let start_i = i;
                while i < items.len() {
                    let (Ok(off), Ok(len)) =
                        (u32::try_from(at), u32::try_from(items[i].filter.len()))
                    else {
                        break;
                    };
                    idx_blob.extend_from_slice(&encode_slot(off, len, &items[i].slot));
                    body.extend_from_slice(items[i].filter);
                    at += u64::from(len);
                    i += 1;
                }
                if i == start_i {
                    self.dirs.drop_after(&mut rolled, 0);
                    return Err(StoreError::Corrupt("blockfilter body exceeds u32 off"));
                }
                let n = (i - start_i) as u64;
                plans.push(Plan {
                    si,
                    body_at: tail_end,
                    body,
                    idx_at: HDR + counts[si] * SLOT,
                    idx: idx_blob,
                    body_end: at,
                });
                counts[si] += n;
                tail_end = at;
            }
            let pair = |si: usize| -> &SegPair {
                if si < inner.segs.len() {
                    &inner.segs[si]
                } else {
                    &rolled[si - inner.segs.len()]
                }
            };
            let index_base = plans.first().map(|p| p.si).unwrap_or(0);
            let mut writes: Vec<Append<'_>> = Vec::new();
            for p in &plans {
                let seg = pair(p.si);
                if !p.body.is_empty() {
                    writes.push(Append {
                        file: &seg.body,
                        at: p.body_at,
                        bytes: &p.body,
                        new_logical: p.body_end,
                        length_wave: 0,
                        length_order: 0,
                    });
                }
                writes.push(Append {
                    file: &seg.idx,
                    at: p.idx_at,
                    bytes: &p.idx,
                    new_logical: p.idx_at + p.idx.len() as u64,
                    length_wave: 1,
                    length_order: u32::try_from(p.si - index_base).unwrap_or(u32::MAX),
                });
            }
            // Body wave 0, idx wave 1. `commit` may add the tweak pair on
            // those same waves, so both bodies sync before either idx length.
            let committed = commit(&writes);
            drop(writes);
            // A length may be durable already, including a rolled pair's.
            // The failed group is poisoned: leave the files for reopen and
            // publish nothing. A put whose writes all went to pairs it
            // rolled drops those pairs here, so the last published pair is
            // poisoned too and the next put still waits for reopen.
            if let Err(e) = committed {
                if let Some(seg) = inner.segs.last() {
                    seg.idx.poison();
                    seg.body.poison();
                }
                return Err(e);
            }
            let tail_end = plans.last().map(|p| p.body_end);
            (counts, rolled, tail_end)
        };
        let mut inner = self.write();
        inner.segs.append(&mut rolled);
        for (seg, n) in inner.segs.iter_mut().zip(counts) {
            seg.n_slots = n;
        }
        if let Some(end) = tail_end {
            inner.tail_end = end;
        }
        Ok(())
    }

    /// Drop heights above `tip` (`None` drops every slot).
    pub fn truncate_through(&self, tip: Option<Height>) -> Result<(), StoreError> {
        let _writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        self.refuse_after_failed_put()?;
        let keep = tip.map_or(0, |h| u64::from(h.0) + 1);
        let mut inner = self.write();
        if keep >= inner.next() {
            return Ok(());
        }
        let si = match keep.checked_sub(1) {
            None => 0,
            Some(last) => inner
                .segs
                .iter()
                .position(|s| last >= s.first_slot && last < s.first_slot + s.n_slots)
                .ok_or(StoreError::Corrupt("blockfilter truncate locate"))?,
        };
        let seg = &mut inner.segs[si];
        let local_keep = keep - seg.first_slot;
        let kept_end = match local_keep.checked_sub(1) {
            None => HDR,
            Some(last) => read_rows(seg, last, 1)?[0].end(),
        };
        if local_keep < seg.n_slots {
            // In a healthy index the kept slot's end is the cut slot's start.
            // When they agree, cut there. When they differ one of those two
            // slots is damaged: the cut stays above the record before the
            // kept one, then takes the kept end, then the cut start.
            let cut = u64::from(read_rows(seg, local_keep, 1)?[0].off);
            let floor = match local_keep.checked_sub(2) {
                Some(prev) if kept_end != cut => {
                    let row = &read_rows(seg, prev, 1)?[0];
                    seg.first_inside(HDR, &[row.end(), u64::from(row.off)])
                        .unwrap_or(HDR)
                }
                _ => HDR,
            };
            let body_end = seg.cut_inside_body(floor, &[kept_end, cut], "blockfilter");
            seg.cut_to(local_keep, SLOT, body_end)?;
        }
        // Appends start at the body end: an append below it is refused.
        inner.tail_end = inner.segs[si].body.logical_len();
        self.dirs.drop_after(&mut inner.segs, si + 1);
        Ok(())
    }
}

/// Publish filter appends and an already staged tweak plan in one commit.
///
/// Both bodies are length wave 0 and both indexes are wave 1.
#[doc(hidden)]
pub fn commit_filters_with_tweaks(
    filters: &BlockFilterTable,
    filter_items: &[BlockFilterRecord<'_>],
    staged: &StagedBlocks<'_>,
) -> Result<(), StoreError> {
    filters.put_with(filter_items, |filter_writes| {
        let tweaks = staged.appends();
        let mut writes = Vec::with_capacity(filter_writes.len() + tweaks.len());
        writes.extend_from_slice(filter_writes);
        writes.extend(tweaks);
        page_guard::commit_appends(&writes)
    })
}

/// Plan tweaks, then [`commit_filters_with_tweaks`].
///
/// The tweak lock is taken before the filter writer.
#[doc(hidden)]
pub fn seal_filter_and_tweak_puts(
    filters: &BlockFilterTable,
    filter_items: &[BlockFilterRecord<'_>],
    tweaks: &SpTweaksTable,
    tweak_items: &[(Height, &[Option<[u8; 33]>])],
) -> Result<(), StoreError> {
    let staged = tweaks.stage_blocks(tweak_items)?;
    let result = commit_filters_with_tweaks(filters, filter_items, &staged);
    if result.is_ok() {
        staged.committed();
    }
    result
}
