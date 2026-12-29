use crate::error::StoreError;
use crate::file::{Landed, TableFile, FILE_HEADER_LEN};
use crate::hashhead::{initial_slots_for, HashHead, HeadScale};
use crate::page_guard;
use bitcoin_hashes::{sha256, Hash, HashEngine};
use rbitcoin_primitives::{bytes, le_i32, le_u32, le_u64, Fk, TableKind};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, RwLock};

#[cfg(debug_assertions)]
mod flush_hold {
    use std::cell::RefCell;
    use std::sync::Arc;

    use crate::array_table::TipFlushHold;

    thread_local! {
        static HOLD: RefCell<Option<Arc<TipFlushHold>>> = const { RefCell::new(None) };
    }

    pub(super) fn bind(hold: Option<Arc<TipFlushHold>>) {
        HOLD.with(|slot| *slot.borrow_mut() = hold);
    }

    pub(super) fn wait() {
        let Some(hold) = HOLD.with(|slot| slot.borrow().clone()) else {
            return;
        };
        hold.wait_while_set();
    }
}

/// Pause [`HeaderTable::flush`] while `put_lock` is still held, after the
/// body and head flushes.
#[doc(hidden)]
#[cfg(debug_assertions)]
pub fn bind_header_flush_hold(hold: Option<std::sync::Arc<crate::array_table::TipFlushHold>>) {
    flush_hold::bind(hold);
}

pub const HEADER_HEAD_DIR_REFUSE: &str =
    "header.head is a shard directory; wipe header.head and header.body and reindex";

pub const HEADER_HEAD_EMPTY_REFUSE: &str =
    "header.head is empty at target slots; wipe header.head, header.head.mlt, and header.body and reindex";

const HEADER_HEAD_AHEAD: &str =
    "header.head.ahead is a legacy page image; this open does not restore it";
const HEADER_HEAD_GEN_AHEAD: &str =
    "a header.head.gN.ahead is a legacy page image; this open does not restore it";

fn legacy_ahead(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".ahead");
    path.with_file_name(name)
}

/// Most rows one body append and head insert carry. Open looks up this many
/// tail rows, so a crash inside the last head insert loses none.
const TAIL_CHUNK: u64 = 2_000;

/// Live `header.body` record: consensus fields only. See SCHEMA.md.
pub const HEADER_RECORD_LEN: usize = 88;
/// Schema 24/25 record. Open strips the trailing `size`/`weight` back to 88.
pub const HEADER_RECORD_LEN_V24: usize = 96;

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct HeaderRecord {
    pub prev_fk: Fk,
    pub version: i32,
    pub timestamp: u32,
    pub bits: u32,
    pub nonce: u32,
    pub merkle_root: [u8; 32],
    pub hash: [u8; 32],
    /// Not written to `header.body`. Block size comes from `txstat`.
    pub size: u32,
    /// Not written to `header.body`. Block weight comes from `txstat`.
    pub weight: u32,
}

impl HeaderRecord {
    pub fn encode(&self) -> [u8; HEADER_RECORD_LEN] {
        let mut out = [0u8; HEADER_RECORD_LEN];
        out[0..8].copy_from_slice(&self.prev_fk.0.to_le_bytes());
        out[8..12].copy_from_slice(&self.version.to_le_bytes());
        out[12..16].copy_from_slice(&self.timestamp.to_le_bytes());
        out[16..20].copy_from_slice(&self.bits.to_le_bytes());
        out[20..24].copy_from_slice(&self.nonce.to_le_bytes());
        out[24..56].copy_from_slice(&self.merkle_root);
        out[56..88].copy_from_slice(&self.hash);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, StoreError> {
        let Some(buf) = buf.first_chunk::<HEADER_RECORD_LEN>() else {
            return Err(StoreError::Corrupt("short header record"));
        };
        Ok(Self {
            prev_fk: Fk(le_u64!(buf, 0)),
            version: le_i32!(buf, 8),
            timestamp: le_u32!(buf, 12),
            bits: le_u32!(buf, 16),
            nonce: le_u32!(buf, 20),
            merkle_root: bytes!(buf, 24, 32),
            hash: bytes!(buf, 56, 32),
            size: 0,
            weight: 0,
        })
    }
}

/// Double-SHA256 of a bitcoin block header (80 bytes), internal byte order.
pub fn block_header_hash(
    version: i32,
    prev_hash: &[u8; 32],
    merkle_root: &[u8; 32],
    timestamp: u32,
    bits: u32,
    nonce: u32,
) -> [u8; 32] {
    let mut ser = [0u8; 80];
    ser[0..4].copy_from_slice(&version.to_le_bytes());
    ser[4..36].copy_from_slice(prev_hash);
    ser[36..68].copy_from_slice(merkle_root);
    ser[68..72].copy_from_slice(&timestamp.to_le_bytes());
    ser[72..76].copy_from_slice(&bits.to_le_bytes());
    ser[76..80].copy_from_slice(&nonce.to_le_bytes());
    let mut eng = sha256::HashEngine::default();
    eng.input(&ser);
    let mid = sha256::Hash::from_engine(eng);
    let mut eng2 = sha256::HashEngine::default();
    eng2.input(mid.as_byte_array());
    sha256::Hash::from_engine(eng2).to_byte_array()
}

/// `header.head` plus overflow gens `header.head.g1`, `header.head.g2`, …
#[doc(hidden)]
pub struct HeaderHead {
    pub base: PathBuf,
    pub target_slots: u64,
    pub gens: RwLock<Vec<HashHead>>,
}

#[doc(hidden)]
pub fn header_head_occupied(dir: &Path) -> Result<u64, StoreError> {
    let base = dir.join("header.head");
    if !base.is_file() {
        return Ok(0);
    }
    let mut n = HashHead::open(&base)?.occupied();
    let mut i = 1usize;
    loop {
        let p = header_gen_path(&base, i);
        if !p.is_file() {
            break;
        }
        n = n.saturating_add(HashHead::open(p)?.occupied());
        i += 1;
    }
    Ok(n)
}

#[doc(hidden)]
pub fn header_gen_path(base: &Path, i: usize) -> PathBuf {
    if i == 0 {
        return base.to_path_buf();
    }
    let mut p = base.as_os_str().to_os_string();
    p.push(format!(".g{i}"));
    PathBuf::from(p)
}

impl HeaderHead {
    #[doc(hidden)]
    pub fn create(base: PathBuf, scale: HeadScale) -> Result<Self, StoreError> {
        let target_slots = initial_slots_for(scale);
        let h = HashHead::create_with_slots(&base, target_slots)?;
        Ok(Self {
            base,
            target_slots,
            gens: RwLock::new(vec![h]),
        })
    }

    #[doc(hidden)]
    pub fn open(base: PathBuf, body_count: u64, scale: HeadScale) -> Result<Self, StoreError> {
        crate::file::refuse_if_present(&legacy_ahead(&base), HEADER_HEAD_AHEAD)?;
        if base.is_dir() {
            return Err(StoreError::Layout(HEADER_HEAD_DIR_REFUSE.to_string()));
        }
        if !base.is_file() {
            return Err(StoreError::io(
                &base,
                std::io::Error::new(std::io::ErrorKind::NotFound, "header.head missing"),
            ));
        }
        crate::hashhead::discard_grow_part(&base);
        let target_slots = initial_slots_for(scale);
        let mut gens = vec![HashHead::open(&base)?];
        let mut i = 1usize;
        loop {
            let p = header_gen_path(&base, i);
            if !p.is_file() {
                break;
            }
            crate::file::refuse_if_present(&legacy_ahead(&p), HEADER_HEAD_GEN_AHEAD)?;
            gens.push(HashHead::open(p)?);
            i += 1;
        }
        if gens.len() == 1 && gens[0].slots() < target_slots {
            let g = gens.remove(0);
            gens.push(g.rewrite_to_slots(target_slots)?);
        } else if gens.len() == 1
            && gens[0].slots() >= target_slots
            && gens[0].occupied() == 0
            && (body_count > 0 || gens[0].multi_count() > 0)
        {
            return Err(StoreError::Layout(HEADER_HEAD_EMPTY_REFUSE.to_string()));
        }
        Ok(Self {
            base,
            target_slots,
            gens: RwLock::new(gens),
        })
    }

    #[doc(hidden)]
    pub fn get_all(&self, key: &[u8; 32]) -> Result<Vec<Fk>, StoreError> {
        let gens = self.gens.read().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        for h in gens.iter().rev() {
            out.extend(h.get_all(key)?);
        }
        Ok(out)
    }

    #[doc(hidden)]
    pub fn insert_many(&self, entries: &[([u8; 32], Fk)]) -> Result<(), StoreError> {
        let mut rest: Vec<([u8; 32], Fk)> = entries.to_vec();
        while !rest.is_empty() {
            let leftover = {
                let last = {
                    let gens = self.gens.read().unwrap_or_else(|e| e.into_inner());
                    gens.len().saturating_sub(1)
                };
                let gens = self.gens.read().unwrap_or_else(|e| e.into_inner());
                gens[last].insert_many_file(&rest, |_| {})?
            };
            if leftover.is_empty() {
                return Ok(());
            }
            self.roll()?;
            rest = leftover;
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn roll(&self) -> Result<(), StoreError> {
        let mut gens = self.gens.write().unwrap_or_else(|e| e.into_inner());
        // Another ensure may have rolled while we dropped the read lock.
        if gens.last().is_some_and(|h| !h.at_load_cap()) {
            return Ok(());
        }
        let i = gens.len();
        let p = header_gen_path(&self.base, i);
        // Twice the last generation: a lookup probes every generation, so
        // equal sizes would make it linear in the header count.
        let slots = gens
            .last()
            .map_or(self.target_slots, |h| h.slots().saturating_mul(2));
        gens.push(HashHead::create_with_slots(p, slots)?);
        Ok(())
    }

    #[doc(hidden)]
    pub fn flush(&self) -> Result<(), StoreError> {
        let gens = self.gens.read().unwrap_or_else(|e| e.into_inner());
        for h in gens.iter() {
            h.flush()?;
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn flush_async(&self) -> Result<(), StoreError> {
        let gens = self.gens.read().unwrap_or_else(|e| e.into_inner());
        for h in gens.iter() {
            h.flush_async()?;
        }
        Ok(())
    }
}

/// Every header row written before the flush is durable. A Class C row that
/// names a header takes this.
#[derive(Debug)]
pub struct HeadersSynced(());

impl HeadersSynced {
    fn new(_rows: Landed) -> Self {
        Self(())
    }
}

pub struct HeaderTable {
    pub body: TableFile,
    pub head: HeaderHead,
    pub count: std::sync::atomic::AtomicU64,
    /// Serializes check-then-put so two threads cannot both miss and both append
    /// the same full hash (I1 + I4).
    pub put_lock: Mutex<()>,
}

impl HeaderTable {
    pub fn create(dir: &std::path::Path) -> Result<Self, StoreError> {
        Self::create_with_scale(dir, HeadScale::Mainnet)
    }

    pub fn create_tiny(dir: &std::path::Path) -> Result<Self, StoreError> {
        Self::create_with_scale(dir, HeadScale::Tiny)
    }

    pub fn create_with_scale(dir: &std::path::Path, scale: HeadScale) -> Result<Self, StoreError> {
        let body = TableFile::create(dir.join("header.body"), TableKind::Header)?;
        let head = HeaderHead::create(dir.join("header.head"), scale)?;
        Ok(Self {
            body,
            head,
            count: std::sync::atomic::AtomicU64::new(0),
            put_lock: Mutex::new(()),
        })
    }

    pub fn open(dir: &std::path::Path) -> Result<Self, StoreError> {
        Self::open_with_scale(dir, HeadScale::Mainnet)
    }

    pub fn open_tiny(dir: &std::path::Path) -> Result<Self, StoreError> {
        Self::open_with_scale(dir, HeadScale::Tiny)
    }

    /// A `guard/header.body` flag is a first append that may not have reached
    /// the head, so an empty head beside those rows is that append, not a
    /// lost index. Open indexes the rows the head does not name, and removes
    /// the flag only once the head insert is durable. An open that stops in
    /// between leaves the flag for the next one.
    pub fn open_with_scale(dir: &std::path::Path, scale: HeadScale) -> Result<Self, StoreError> {
        let body_marked = page_guard::store_flag_armed(dir, page_guard::HEADER_BODY_MARK)?;
        page_guard::restore_store_group(dir, page_guard::HEADER_HEAD_MARK)?;
        let body = TableFile::open(dir.join("header.body"), TableKind::Header)?;
        let body_len = body.logical_len().saturating_sub(FILE_HEADER_LEN as u64);
        if body_len % HEADER_RECORD_LEN as u64 != 0 {
            return Err(StoreError::Corrupt("header body size"));
        }
        let count = body_len / HEADER_RECORD_LEN as u64;
        let named = if body_marked { 0 } else { count };
        let head = HeaderHead::open(dir.join("header.head"), named, scale)?;
        let table = Self {
            body,
            head,
            count: std::sync::atomic::AtomicU64::new(count),
            put_lock: Mutex::new(()),
        };
        table.index_unindexed_tail()?;
        if body_marked {
            page_guard::clear_store_flag(dir, page_guard::HEADER_BODY_MARK)?;
        }
        Ok(table)
    }

    /// Insert the tail rows `header.head` does not name.
    ///
    /// `ensure_chain` makes each chunk's rows and length durable before its
    /// head insert, and starts a chunk only after the one before it is in
    /// the head. A crash can leave only the last chunk partly unnamed, and in
    /// any order: a head generation flushes its slot-ordered rows and then
    /// rolls. So open looks up each of the last [`TAIL_CHUNK`] rows.
    fn index_unindexed_tail(&self) -> Result<(), StoreError> {
        let count = self.count.load(std::sync::atomic::Ordering::Acquire);
        let mut missing: Vec<([u8; 32], Fk)> = Vec::new();
        for id in count.saturating_sub(TAIL_CHUNK) + 1..=count {
            let fk = Fk(id);
            let rec = self.get(fk)?;
            if self.get_by_hash_unlocked(&rec.hash)?.is_none() {
                missing.push((rec.hash, fk));
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        rbitcoin_log::warn!(
            "store: indexing {} header rows header.head did not name",
            missing.len()
        );
        self.head.insert_many(&missing)
    }

    /// Schema 24/25 → 26: strip trailing `size`/`weight` so each row is 88 B.
    ///
    /// Writes `header.body.grow`, fsyncs, renames over `header.body`. A body
    /// that is already 88 B is left alone. Occupied `header.head` disambiguates
    /// lengths that divide both 88 and 96.
    pub fn rewrite_v24_body_to_88(dir: &Path) -> Result<(), StoreError> {
        let path = dir.join("header.body");
        if !path.is_file() {
            return Ok(());
        }
        let grow = {
            let mut p = path.as_os_str().to_os_string();
            p.push(".grow");
            PathBuf::from(p)
        };
        let _ = std::fs::remove_file(&grow);
        let src = TableFile::open(&path, TableKind::Header)?;
        let body_len = src.logical_len().saturating_sub(FILE_HEADER_LEN as u64);
        if body_len == 0 {
            return Ok(());
        }
        let n88 = body_len / HEADER_RECORD_LEN as u64;
        let n96 = body_len / HEADER_RECORD_LEN_V24 as u64;
        let aligned88 = body_len % HEADER_RECORD_LEN as u64 == 0;
        let aligned96 = body_len % HEADER_RECORD_LEN_V24 as u64 == 0;
        let n = if aligned96 && aligned88 {
            let occ = header_head_occupied(dir)?;
            if occ == n88 || occ == 0 {
                return Ok(());
            }
            if occ == n96 {
                n96
            } else {
                return Err(StoreError::Corrupt("header body size"));
            }
        } else if aligned88 {
            return Ok(());
        } else if aligned96 {
            n96
        } else {
            return Err(StoreError::Corrupt("header body size"));
        };
        let dst = TableFile::create(&grow, TableKind::Header)?;
        let mut blob = Vec::new();
        blob.try_reserve_exact(n as usize * HEADER_RECORD_LEN)
            .map_err(|_| StoreError::Corrupt("header body rewrite OOM"))?;
        for i in 0..n {
            let off = FILE_HEADER_LEN as u64 + i * HEADER_RECORD_LEN_V24 as u64;
            let mut raw = [0u8; HEADER_RECORD_LEN_V24];
            src.read_at(off, &mut raw)?;
            blob.extend_from_slice(&raw[..HEADER_RECORD_LEN]);
        }
        let new_len = FILE_HEADER_LEN as u64 + n * HEADER_RECORD_LEN as u64;
        // `header.body.grow` is not the live file. The live body stays as it
        // is until the synced temp file is renamed over it, so no mark.
        dst.write_unnamed(FILE_HEADER_LEN as u64, &blob)?;
        dst.publish_len_unsynced(new_len)?;
        let staged = dst.into_staged()?;
        drop(src);
        let renamed = staged.rename(&path).map_err(|e| StoreError::io(&path, e))?;
        renamed.sync_dir().map_err(|e| StoreError::io(dir, e))
    }

    pub fn head_target_slots(&self) -> u64 {
        self.head.target_slots
    }

    /// Write gate: at most one body row per full block hash (I1).
    ///
    /// - If `hash` already exists → return that fk (ignore caller's `prev_fk`).
    /// - Else if `prev_fk` is non-null → parent must exist and
    ///   `hash` must equal SHA256D(header fields with parent.hash as prev) (I2/I3).
    /// - Else (`prev_fk` null) → append as-is (genesis / synthetic test rows).
    ///
    /// Lookup + insert hold [`Self::put_lock`] (I4).
    pub fn ensure(&self, rec: &HeaderRecord) -> Result<Fk, StoreError> {
        let mut fks = self.ensure_rows(std::slice::from_ref(rec), None)?;
        fks.pop().ok_or(StoreError::Corrupt("ensure_rows empty"))
    }

    /// Batch [`Self::ensure`]: one `put_lock`, then one `header.body` append and
    /// head insert per [`TAIL_CHUNK`] fresh rows.
    ///
    /// Output fks align with `recs`. Duplicate hashes in the batch share one body row.
    ///
    /// `prevs` names each record's parent by hash. All zero is no parent. The
    /// parent's fk is found under `put_lock`, where neither a concurrent insert
    /// nor a duplicate in the batch can move it, and replaces the record's
    /// `prev_fk`.
    pub fn ensure_chain(
        &self,
        recs: &[HeaderRecord],
        prevs: &[[u8; 32]],
    ) -> Result<Vec<Fk>, StoreError> {
        if recs.len() != prevs.len() {
            return Err(StoreError::Rejected("one parent hash per header"));
        }
        self.ensure_rows(recs, Some(prevs))
    }

    fn ensure_rows(
        &self,
        recs: &[HeaderRecord],
        prevs: Option<&[[u8; 32]]>,
    ) -> Result<Vec<Fk>, StoreError> {
        use std::sync::atomic::Ordering;
        if recs.is_empty() {
            return Ok(Vec::new());
        }
        let _g = self.put_lock.lock().unwrap_or_else(|e| e.into_inner());
        // A failed append or head insert poisoned the body: a retry would
        // rewrite rows below a durable length or append a second row for
        // one hash. Reopen indexes what the durable length names.
        self.body.refuse_if_poisoned()?;
        let mut out = Vec::with_capacity(recs.len());
        let mut fresh: Vec<(Fk, HeaderRecord)> = Vec::new();
        let mut seen: HashMap<[u8; 32], Fk> = HashMap::with_capacity(recs.len());
        let mut next = self.count.load(Ordering::Acquire);
        for (i, rec) in recs.iter().enumerate() {
            if let Some(fk) = seen.get(&rec.hash) {
                out.push(*fk);
                continue;
            }
            if let Some((fk, _)) = self.get_by_hash_unlocked(&rec.hash)? {
                seen.insert(rec.hash, fk);
                out.push(fk);
                continue;
            }
            let prev_fk = match prevs {
                Some(prevs) => self.fk_of_parent(&prevs[i], &seen)?,
                None => rec.prev_fk,
            };
            if !prev_fk.is_null() {
                let parent = self.parent_for_batch(prev_fk, &fresh)?;
                Self::check_parent_edge(rec, &parent)?;
            }
            next = next.saturating_add(1);
            let fk = Fk(next);
            let mut stored = rec.clone();
            stored.prev_fk = prev_fk;
            fresh.push((fk, stored));
            seen.insert(rec.hash, fk);
            out.push(fk);
        }
        for chunk in fresh.chunks(TAIL_CHUNK as usize) {
            self.append_chunk(chunk)?;
        }
        Ok(out)
    }

    /// The caller holds `put_lock`. `seen` is what its batch has placed.
    fn fk_of_parent(
        &self,
        prev: &[u8; 32],
        seen: &HashMap<[u8; 32], Fk>,
    ) -> Result<Fk, StoreError> {
        if *prev == [0u8; 32] {
            return Ok(Fk::NULL);
        }
        if let Some(fk) = seen.get(prev) {
            return Ok(*fk);
        }
        let stored = self.get_by_hash_unlocked(prev)?;
        stored.map(|(fk, _)| fk).ok_or(StoreError::NotFound)
    }

    fn name_rows(
        &self,
        _rows: &page_guard::Appended,
        entries: &[([u8; 32], Fk)],
    ) -> Result<(), StoreError> {
        self.head.insert_many(entries)
    }

    /// Append one chunk of fresh rows to the body, then name them in the head.
    fn append_chunk(&self, fresh: &[(Fk, HeaderRecord)]) -> Result<(), StoreError> {
        use std::sync::atomic::Ordering;
        let base = self.count.load(Ordering::Acquire);
        let offset = FILE_HEADER_LEN as u64 + base * HEADER_RECORD_LEN as u64;
        let mut blob = Vec::with_capacity(fresh.len().saturating_mul(HEADER_RECORD_LEN));
        let mut head_entries: Vec<([u8; 32], Fk)> = Vec::with_capacity(fresh.len());
        for (fk, rec) in fresh {
            blob.extend_from_slice(&rec.encode());
            head_entries.push((rec.hash, *fk));
        }
        let Some(dir) = self.body.path().parent() else {
            return Err(StoreError::Rejected("header body has no directory"));
        };
        // Before the first row the head is empty, and open refuses an empty
        // head beside body rows as a lost index. The flag says those rows are
        // this append. Later appends need none: open indexes the tail the
        // head does not name.
        let first = base == 0;
        if first {
            // Store creation does not sync table headers. A flag over an
            // unsynced header would keep open from replacing the store as an
            // incomplete creation, so the header is durable first.
            let header = self.body.sync_data_only()?;
            page_guard::arm_store_flag(&header, dir, page_guard::HEADER_BODY_MARK)?;
        }
        // Rows, sync, then length, sync: the head insert below never names
        // a row whose bytes and length are not durable.
        let appended = page_guard::commit_appends(&[page_guard::Append {
            file: &self.body,
            at: offset,
            bytes: &blob,
            length_wave: 0,
            length_order: 0,
        }])?;
        self.count
            .store(base.saturating_add(fresh.len() as u64), Ordering::Release);
        if let Err(e) = self.name_rows(&appended, &head_entries) {
            self.body.poison();
            return Err(e);
        }
        if first {
            page_guard::clear_store_flag(dir, page_guard::HEADER_BODY_MARK)?;
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn parent_for_batch(
        &self,
        prev_fk: Fk,
        fresh: &[(Fk, HeaderRecord)],
    ) -> Result<HeaderRecord, StoreError> {
        if let Some((_, rec)) = fresh.iter().rev().find(|(fk, _)| *fk == prev_fk) {
            return Ok(rec.clone());
        }
        self.get(prev_fk)
    }

    #[doc(hidden)]
    pub fn check_parent_edge(rec: &HeaderRecord, parent: &HeaderRecord) -> Result<(), StoreError> {
        let expect = block_header_hash(
            rec.version,
            &parent.hash,
            &rec.merkle_root,
            rec.timestamp,
            rec.bits,
            rec.nonce,
        );
        if expect != rec.hash {
            return Err(StoreError::Corrupt(
                "header prev_fk does not match block hash (false parent edge)",
            ));
        }
        Ok(())
    }

    /// Rows `1..=through`, and not a row appended after the caller sampled `through`.
    pub fn for_each_record_through<F>(&self, through: u64, f: F) -> Result<(), StoreError>
    where
        F: FnMut(Fk, HeaderRecord) -> Result<(), StoreError>,
    {
        self.for_each_record_from(1, through, f)
    }

    /// Rows `from..=through` in chunked reads, stopping at `self.count()`.
    pub(crate) fn for_each_record_from<F>(
        &self,
        from: u64,
        through: u64,
        mut f: F,
    ) -> Result<(), StoreError>
    where
        F: FnMut(Fk, HeaderRecord) -> Result<(), StoreError>,
    {
        let n = self.count().min(through);
        const CHUNK: u64 = 1024;
        let mut buf = vec![0u8; CHUNK as usize * HEADER_RECORD_LEN];
        let mut id = from.max(1);
        while id <= n {
            let take = (n - id + 1).min(CHUNK);
            let nbytes = take as usize * HEADER_RECORD_LEN;
            let offset = FILE_HEADER_LEN as u64 + (id - 1) * HEADER_RECORD_LEN as u64;
            self.body.read_at(offset, &mut buf[..nbytes])?;
            for i in 0..take as usize {
                let start = i * HEADER_RECORD_LEN;
                let rec = HeaderRecord::decode(&buf[start..start + HEADER_RECORD_LEN])?;
                f(Fk(id + i as u64), rec)?;
            }
            id += take;
        }
        Ok(())
    }

    /// `nBits` of rows `1..=count` sampled once. Index `fk - 1`.
    pub fn bits_in_fk_order(&self) -> Result<Vec<u32>, StoreError> {
        let n = self.count();
        let mut bits = vec![0u32; n as usize];
        self.for_each_record_through(n, |fk, rec| {
            let i = (fk.0 - 1) as usize;
            let slot = bits.get_mut(i).ok_or(StoreError::Corrupt("header fk"))?;
            *slot = rec.bits;
            Ok(())
        })?;
        Ok(bits)
    }

    pub fn get(&self, fk: Fk) -> Result<HeaderRecord, StoreError> {
        use std::sync::atomic::Ordering;
        let id = fk.get().ok_or(StoreError::InvalidFk)?;
        let count = self.count.load(Ordering::Acquire);
        if id == 0 || id > count {
            return Err(StoreError::NotFound);
        }
        let offset = FILE_HEADER_LEN as u64 + (id - 1) * HEADER_RECORD_LEN as u64;
        let mut buf = [0u8; HEADER_RECORD_LEN];
        self.body.read_at(offset, &mut buf)?;
        HeaderRecord::decode(&buf)
    }

    pub fn get_by_hash(&self, hash: &[u8; 32]) -> Result<Option<(Fk, HeaderRecord)>, StoreError> {
        // Head reads are safe without put_lock (body append-only; head multi-list
        // is append-oriented). Callers that check-then-put must use ensure.
        self.get_by_hash_unlocked(hash)
    }

    #[doc(hidden)]
    pub fn get_by_hash_unlocked(
        &self,
        hash: &[u8; 32],
    ) -> Result<Option<(Fk, HeaderRecord)>, StoreError> {
        // 16-byte head prefix may collide — verify full hash on the body.
        for fk in self.head.get_all(hash)? {
            let rec = self.get(fk)?;
            if rec.hash == *hash {
                return Ok(Some((fk, rec)));
            }
        }
        Ok(None)
    }

    /// Number of header rows currently stored (highest fk = this value).
    pub fn count(&self) -> u64 {
        self.count.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn flush(&self) -> Result<HeadersSynced, StoreError> {
        let _g = self.put_lock.lock().unwrap_or_else(|e| e.into_inner());
        let rows = self.body.flush_synced()?.landed();
        self.head.flush()?;
        #[cfg(debug_assertions)]
        flush_hold::wait();
        Ok(HeadersSynced::new(rows))
    }

    pub fn flush_async(&self) -> Result<(), StoreError> {
        let _g = self.put_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.body.flush_async()?;
        self.head.flush_async()?;
        Ok(())
    }
}
