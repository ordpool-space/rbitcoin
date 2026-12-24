//! Row checkpoints of scripts above `--max-sh-creates` (`--sh-unspent`),
//! so a history page at any `offset` starts its walk near the row it asks
//! for, not at an end of the script's lists.
//!
//! A script's history rows, oldest first, are its strong creates and
//! spenders by height, each tx once, the genesis coinbase left out, as a
//! reader page keeps them. Its file ([`ShRowsCheckpoint`]) holds, about
//! every [`SH_ROWS_EVERY`] rows, a height and the number of rows below it,
//! up to [`crate::sh_unspent::SH_UNSPENT_ANCHOR_DEPTH`] blocks below the
//! scripthash view. A checkpoint names the hash of the block below its
//! height, so one whose blocks left the best chain is not used. The
//! background seed of the kept unspent sets moves the file forward.
//!
//! What a checkpoint cannot shorten is one height: a walk still counts
//! every row of the height that holds the row asked for.
//!
//! A checkpoint also names, for each of the script's lists (creates,
//! spend history, live spends), an interior page wholly below the
//! checkpoint's first fk ([`ShPageHint`]). A list read with a bound starts
//! at the nearest such page below the bound, so the pages it reads do not
//! grow with the bound's position in the list's linked pages.

use super::*;
use crate::scripthash::FkWalk;
use crate::sh_spend_index::{sh_spend_history_key, sh_spend_live_key};
use crate::sh_unspent::SH_UNSPENT_ANCHOR_DEPTH;
use bitcoin::hashes::{sha256, Hash};
use rbitcoin_store::scripthash_range::ShPageHint;
use std::sync::Mutex;

/// Directory of the row checkpoint files, next to the scripthash head.
/// One file per script, named by its scripthash in hex.
pub const SH_ROWS_DIR: &str = "scripthash.rows";
const SH_ROWS_MAGIC: &[u8; 8] = b"SHROWS03";
/// Lists a checkpoint names a page of: creates, spend history, live spends.
pub const SH_ROWS_LISTS: usize = 3;
/// A list's page in a checkpoint: a present flag and the hint.
const SH_ROWS_HINT_LEN: usize = 1 + ShPageHint::LEN;
/// Checkpoint: height, rows below it, hash of the block below it, and a
/// page of each list.
const SH_ROWS_RECORD_LEN: usize = 4 + 8 + 32 + SH_ROWS_LISTS * SH_ROWS_HINT_LEN;
/// Trailer: SHA-256 of everything before it.
const SH_ROWS_SUM_LEN: usize = 32;
/// Rows between two checkpoints, at least: a checkpoint goes at the first
/// height boundary this many rows after the one before.
pub const SH_ROWS_EVERY: u64 = 4096;
/// Fks per list read of a checkpoint walk.
const SH_ROWS_WINDOW: usize = 4096;

/// The rows of a script below `height`: `rows_below`, as of the best chain
/// whose block at `height - 1` is `prev_hash`; and of each list (creates,
/// spend history, live spends) the last interior page wholly below the
/// first fk at `height`, where the list has one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShRowsCheckpoint {
    pub height: u32,
    pub rows_below: u64,
    pub prev_hash: [u8; 32],
    pub pages: [Option<ShPageHint>; SH_ROWS_LISTS],
}

/// A list of a script, by its place in [`ShRowsCheckpoint::pages`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShRowsList {
    Creates = 0,
    History = 1,
    Live = 2,
}

/// A script's checkpoints, ascending, as written to its file.
pub fn sh_rows_encode(cps: &[ShRowsCheckpoint]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(8 + 4 + cps.len() * SH_ROWS_RECORD_LEN + SH_ROWS_SUM_LEN);
    buf.extend_from_slice(SH_ROWS_MAGIC);
    buf.extend_from_slice(&(cps.len() as u32).to_le_bytes());
    for cp in cps {
        buf.extend_from_slice(&cp.height.to_le_bytes());
        buf.extend_from_slice(&cp.rows_below.to_le_bytes());
        buf.extend_from_slice(&cp.prev_hash);
        for page in &cp.pages {
            match page {
                Some(h) => {
                    buf.push(1);
                    h.encode(&mut buf);
                }
                None => buf.extend_from_slice(&[0; SH_ROWS_HINT_LEN]),
            }
        }
    }
    let sum = sha256::Hash::hash(&buf).to_byte_array();
    buf.extend_from_slice(&sum);
    buf
}

/// `None` for anything [`sh_rows_encode`] did not write whole, or whose
/// checkpoints do not ascend.
pub fn sh_rows_decode(buf: &[u8]) -> Option<Vec<ShRowsCheckpoint>> {
    let (body, sum) = buf.split_at_checked(buf.len().checked_sub(SH_ROWS_SUM_LEN)?)?;
    if sha256::Hash::hash(body).to_byte_array() != sum {
        return None;
    }
    if body.get(..8)? != SH_ROWS_MAGIC {
        return None;
    }
    let n = u32::from_le_bytes(body.get(8..12)?.try_into().ok()?) as usize;
    let records = body.get(12..)?;
    if records.len() != n.checked_mul(SH_ROWS_RECORD_LEN)? {
        return None;
    }
    let mut cps: Vec<ShRowsCheckpoint> = Vec::with_capacity(n);
    for r in records.as_chunks::<SH_ROWS_RECORD_LEN>().0 {
        let mut pages = [None; SH_ROWS_LISTS];
        for (k, page) in pages.iter_mut().enumerate() {
            let at = 44 + k * SH_ROWS_HINT_LEN;
            let b = r.get(at..at + SH_ROWS_HINT_LEN)?;
            *page = match b.first()? {
                0 => None,
                1 => Some(ShPageHint::decode(b.get(1..)?)?),
                _ => return None,
            };
        }
        let cp = ShRowsCheckpoint {
            height: u32::from_le_bytes(r.get(..4)?.try_into().ok()?),
            rows_below: u64::from_le_bytes(r.get(4..12)?.try_into().ok()?),
            prev_hash: r.get(12..44)?.try_into().ok()?,
            pages,
        };
        if cps
            .last()
            .is_some_and(|l| l.height >= cp.height || l.rows_below >= cp.rows_below)
        {
            return None;
        }
        cps.push(cp);
    }
    Some(cps)
}

/// The row checkpoints in memory, loaded when `--sh-unspent` is turned on
/// and kept in step with their files.
pub struct ShRows {
    every: std::sync::atomic::AtomicU64,
    kept: Mutex<HashMap<[u8; 32], Arc<Vec<ShRowsCheckpoint>>>>,
}

impl Default for ShRows {
    fn default() -> Self {
        Self {
            every: std::sync::atomic::AtomicU64::new(SH_ROWS_EVERY),
            kept: Mutex::default(),
        }
    }
}

impl ShRows {
    pub(crate) fn kept(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<[u8; 32], Arc<Vec<ShRowsCheckpoint>>>> {
        self.kept.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Rows between two checkpoints: [`SH_ROWS_EVERY`].
    pub fn every(&self) -> u64 {
        self.every.load(AtomicOrdering::SeqCst)
    }

    /// Checkpoint closer, so a test reaches several with a few rows.
    #[doc(hidden)]
    pub fn set_every(&self, n: u64) {
        self.every.store(n.max(1), AtomicOrdering::SeqCst);
    }

    /// Scripts with checkpoints, and the checkpoints they hold.
    pub fn usage(&self) -> (usize, usize) {
        let k = self.kept();
        (k.len(), k.values().map(|c| c.len()).sum())
    }
}

impl Query {
    fn sh_rows_dir(&self) -> std::path::PathBuf {
        self.store.path().join(SH_ROWS_DIR)
    }

    fn sh_rows_path(&self, sh: &[u8; 32]) -> std::path::PathBuf {
        self.sh_rows_dir().join(rbitcoin_primitives::hex_encode(sh))
    }

    /// Load every checkpoint file; one that does not decode, or is not
    /// named by a scripthash, is removed.
    pub(crate) fn list_sh_rows(&self) {
        let mut kept = HashMap::new();
        if let Ok(dir) = std::fs::read_dir(self.sh_rows_dir()) {
            for entry in dir.flatten() {
                let sh = entry
                    .file_name()
                    .to_str()
                    .and_then(|n| rbitcoin_primitives::parse_hash32_hex(n).ok());
                let cps = std::fs::read(entry.path())
                    .ok()
                    .and_then(|b| sh_rows_decode(&b));
                match (sh, cps) {
                    (Some(sh), Some(cps)) => {
                        kept.insert(sh, Arc::new(cps));
                    }
                    _ => {
                        let _ = std::fs::remove_file(entry.path());
                    }
                }
            }
        }
        *self.sh_rows.kept() = kept;
    }

    /// The checkpoints of `sh`; `None` without `--sh-unspent` or a file.
    pub fn sh_rows_checkpoints(&self, sh: &[u8; 32]) -> Option<Arc<Vec<ShRowsCheckpoint>>> {
        if !self.sh_unspent_enabled() {
            return None;
        }
        self.sh_rows.kept().get(sh).cloned()
    }

    /// The pages the checkpoints of `sh` name in `list`, ascending; empty
    /// without `--sh-unspent` or a file.
    pub(crate) fn sh_rows_hints(&self, sh: &[u8; 32], list: ShRowsList) -> Vec<ShPageHint> {
        let Some(cps) = self.sh_rows_checkpoints(sh) else {
            return Vec::new();
        };
        let mut out: Vec<ShPageHint> = Vec::new();
        for h in cps.iter().filter_map(|cp| cp.pages[list as usize]) {
            if out.last().is_none_or(|l| l.last_fk < h.first_fk) {
                out.push(h);
            }
        }
        out
    }

    /// The free count of every body: the scripthash table's shards and
    /// overflow body, then the spend table's when it is open. For a test
    /// that a run of blocks frees no page, so checkpoint pages still count.
    #[doc(hidden)]
    pub fn sh_free_counts(&self) -> Vec<u64> {
        fn of(t: &rbitcoin_store::scripthash::ScriptHashTable, out: &mut Vec<u64>) {
            let count = |m: &std::sync::Mutex<rbitcoin_store::scripthash::AllocState>| {
                m.lock().unwrap_or_else(|e| e.into_inner()).free_seq
            };
            for i in 0..t.head_shard_count() {
                out.push(count(t.shard_alloc(i)));
            }
            out.push(count(t.ovf_alloc_mutex()));
        }
        let mut out = Vec::new();
        of(&self.store.scripthash, &mut out);
        if let Some(t) = self.sh_spend.table_read().as_ref() {
            of(t, &mut out);
        }
        out
    }

    /// Remove the checkpoints of `sh`.
    pub fn drop_sh_rows(&self, sh: &[u8; 32]) {
        let _ = std::fs::remove_file(self.sh_rows_path(sh));
        self.sh_rows.kept().remove(sh);
    }

    fn keep_sh_rows(&self, sh: &[u8; 32], cps: Vec<ShRowsCheckpoint>) -> Result<(), QueryError> {
        let dir = self.sh_rows_dir();
        std::fs::create_dir_all(&dir).map_err(|e| StoreError::io(&dir, e))?;
        rbitcoin_store::file::write_synced_tmp_rename(
            &self.sh_rows_path(sh),
            &sh_rows_encode(&cps),
        )?;
        self.sh_rows.kept().insert(*sh, Arc::new(cps));
        Ok(())
    }

    /// `cp`'s blocks are those of the best chain at or below `view`.
    fn sh_rows_live(&self, cp: &ShRowsCheckpoint, view: &ChainView) -> Result<bool, QueryError> {
        if cp.height == 0 || cp.height > view.height.0 {
            return Ok(false);
        }
        Ok(matches!(
            self.header_at_height(Height(cp.height - 1))?,
            Some((_, rec)) if rec.hash == cp.prev_hash
        ))
    }

    /// The last checkpoint of `sh` on the best chain at or below `view`
    /// with at most `row` rows below it: where an oldest-first walk to row
    /// `row` starts. `None` without one.
    pub(crate) fn sh_rows_start(
        &self,
        sh: &[u8; 32],
        view: &ChainView,
        row: u64,
    ) -> Result<Option<ShRowsCheckpoint>, QueryError> {
        let Some(cps) = self.sh_rows_checkpoints(sh) else {
            return Ok(None);
        };
        let end = cps.partition_point(|cp| cp.rows_below <= row);
        for cp in cps[..end].iter().rev() {
            if self.sh_rows_live(cp, view)? {
                return Ok(Some(*cp));
            }
        }
        Ok(None)
    }

    /// Name the pages of the checkpoints of `sh` anew
    /// (`sh_rows_renew_pages`) and move them forward to
    /// [`SH_UNSPENT_ANCHOR_DEPTH`] blocks below the scripthash view, read at
    /// that block ([`Self::sh_view_below`]): walk its lists from its last checkpoint on the best chain (from the oldest row without
    /// one) and add one at each height boundary [`ShRows::every`] rows
    /// after the one before. `step` runs after each list read; a `false`
    /// from it ends the walk and keeps nothing. `Ok(true)` once kept.
    /// [`StoreError::Stale`] when the lists changed under the view
    /// ([`Self::sh_fold_holds`]).
    pub(crate) fn sh_rows_advance(
        &self,
        sh: &[u8; 32],
        step: &mut dyn FnMut() -> Result<bool, QueryError>,
    ) -> Result<bool, QueryError> {
        let view = &self.sh_view_below(SH_UNSPENT_ANCHOR_DEPTH)?;
        let mut cps: Vec<ShRowsCheckpoint> = self
            .sh_rows
            .kept()
            .get(sh)
            .map(|c| c.as_ref().clone())
            .unwrap_or_default();
        self.sh_rows_trim(&mut cps, view)?;
        let every = self.sh_rows.every();
        let (from, mut rows) = cps.last().map_or((0, 0), |cp| (cp.height, cp.rows_below));
        let start = self.sh_fold_start()?;
        let fks = self.height_fk_range(from, view.height.0)?;
        let (gap, shared) = self.sh_spend_fold_gap(sh, view)?;
        let shared = shared || self.sh_shares_create_list(sh)?;
        let genesis = self.genesis_coinbase_fk()?;
        let keys = (sh_spend_history_key(sh), sh_spend_live_key(sh));
        if !self.sh_rows_renew_pages(sh, &keys, &mut cps, step)? {
            return Ok(false);
        }
        let mut creates = FkWalk::from(true, fks.start);
        let mut spenders = FkWalk::from(true, fks.start);
        let mut cur: Option<u32> = None;
        let mut last_rows = cps.last().map_or(0, |cp| cp.rows_below);
        let added = cps.len();
        loop {
            if !self.sh_rows_fill(sh, shared, &keys, &gap, (&mut creates, &mut spenders), step)? {
                return Ok(false);
            }
            let Some(fk) = FkWalk::next_of(&mut creates, &mut spenders) else {
                break;
            };
            if fk.0 >= fks.end {
                break;
            }
            if Some(fk) == genesis || !self.confirmed_strong_in(fk, view)? {
                continue;
            }
            let h = self
                .store
                .tx_height_get_batch(&[fk])?
                .first()
                .copied()
                .flatten()
                .unwrap_or(0);
            if cur != Some(h) {
                if cur.is_some() && rows >= last_rows.saturating_add(every) {
                    let Some((_, rec)) = self.header_at_height(Height(h - 1))? else {
                        return Err(StoreError::Stale("chain view moved"));
                    };
                    let pages = self.sh_rows_pages(sh, &keys, h, cps.last())?;
                    cps.push(ShRowsCheckpoint {
                        height: h,
                        rows_below: rows,
                        prev_hash: rec.hash,
                        pages,
                    });
                    last_rows = rows;
                }
                cur = Some(h);
            }
            rows += 1;
        }
        self.sh_fold_holds(start, view)?;
        rbitcoin_log::info!(
            "sh-rows: kept scripthash={} checkpoints={} new={} rows={rows} from={from} target={}",
            rbitcoin_primitives::hex_encode(sh),
            cps.len(),
            cps.len() - added,
            view.height.0
        );
        self.keep_sh_rows(sh, cps)?;
        Ok(true)
    }

    /// Search the pages of every checkpoint in `cps` anew when one of them
    /// was named before its body freed a page: reads start at none of those
    /// again. `Ok(false)` as soon as `step`, run after each checkpoint, is
    /// `false`.
    fn sh_rows_renew_pages(
        &self,
        sh: &[u8; 32],
        keys: &([u8; 32], [u8; 32]),
        cps: &mut [ShRowsCheckpoint],
        step: &mut dyn FnMut() -> Result<bool, QueryError>,
    ) -> Result<bool, QueryError> {
        if self.sh_rows_pages_current(sh, keys, cps)? {
            return Ok(true);
        }
        for i in 0..cps.len() {
            let (done, rest) = cps.split_at_mut(i);
            rest[0].pages = self.sh_rows_pages(sh, keys, rest[0].height, done.last())?;
            if !step()? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Every page `cps` name still applies to its list's body.
    fn sh_rows_pages_current(
        &self,
        sh: &[u8; 32],
        (history, live): &([u8; 32], [u8; 32]),
        cps: &[ShRowsCheckpoint],
    ) -> Result<bool, QueryError> {
        let guard = self.sh_spend.table_read();
        for (key, table, list) in [
            (sh, Some(&self.store.scripthash), ShRowsList::Creates),
            (history, guard.as_ref(), ShRowsList::History),
            (live, guard.as_ref(), ShRowsList::Live),
        ] {
            let mut hints = cps.iter().filter_map(|cp| cp.pages[list as usize]);
            let Some(table) = table else {
                continue;
            };
            let now = table.page_hint_stamp(key)?;
            if hints.any(|h| Some((h.body, h.free_seq)) != now) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Drop the checkpoints at the end of `cps` above `view` or whose
    /// blocks left the best chain.
    fn sh_rows_trim(
        &self,
        cps: &mut Vec<ShRowsCheckpoint>,
        view: &ChainView,
    ) -> Result<(), QueryError> {
        while let Some(last) = cps.last() {
            if self.sh_rows_live(last, view)? {
                break;
            }
            cps.pop();
        }
        Ok(())
    }

    /// Read the next window of each of `sh`'s creates (its own ones on a
    /// `shared` list) and spenders walks that has none left, and run `step`
    /// after each read. `Ok(false)` as soon as `step` is `false`.
    fn sh_rows_fill(
        &self,
        sh: &[u8; 32],
        shared: bool,
        keys: &([u8; 32], [u8; 32]),
        gap: &[Fk],
        (creates, spenders): (&mut FkWalk, &mut FkWalk),
        step: &mut dyn FnMut() -> Result<bool, QueryError>,
    ) -> Result<bool, QueryError> {
        if creates.needs_fill() {
            let mut stopped = false;
            creates.fill_with(SH_ROWS_WINDOW, &mut |b, n| {
                let own = self.own_sh_create_fks(sh, shared, true, b, n, step)?;
                stopped = own.is_none();
                Ok(own.unwrap_or_default())
            })?;
            if stopped {
                return Ok(false);
            }
        }
        if spenders.needs_fill() {
            spenders.fill_with(SH_ROWS_WINDOW, &mut |b, n| {
                self.sh_spend_window(sh, keys, gap, b, n)
            })?;
            if !step()? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Of each list of `sh`, the last interior page wholly below the first
    /// fk at `height`, walked on from `prev`'s pages.
    fn sh_rows_pages(
        &self,
        sh: &[u8; 32],
        (history, live): &([u8; 32], [u8; 32]),
        height: u32,
        prev: Option<&ShRowsCheckpoint>,
    ) -> Result<[Option<ShPageHint>; SH_ROWS_LISTS], QueryError> {
        let at = self.first_fk_at(height)?;
        let from = |l: ShRowsList| prev.and_then(|p| p.pages[l as usize]);
        let creates = self
            .store
            .scripthash
            .page_hint(sh, at, from(ShRowsList::Creates))?;
        let guard = self.sh_spend.table_read();
        let Some(table) = guard.as_ref() else {
            return Ok([creates, None, None]);
        };
        Ok([
            creates,
            table.page_hint(history, at, from(ShRowsList::History))?,
            table.page_hint(live, at, from(ShRowsList::Live))?,
        ])
    }

    /// [`Self::sh_rows_pages`] searched afresh, for a test to compare a
    /// checkpoint's pages with.
    #[doc(hidden)]
    pub fn sh_rows_fresh_pages(
        &self,
        sh: &[u8; 32],
        height: u32,
    ) -> Result<[Option<ShPageHint>; SH_ROWS_LISTS], QueryError> {
        let keys = (sh_spend_history_key(sh), sh_spend_live_key(sh));
        self.sh_rows_pages(sh, &keys, height, None)
    }

    /// Keep `cps` as the checkpoints of `sh`, for a test that changes what
    /// they name.
    #[doc(hidden)]
    pub fn set_sh_rows_checkpoints(
        &self,
        sh: &[u8; 32],
        cps: Vec<ShRowsCheckpoint>,
    ) -> Result<(), QueryError> {
        self.keep_sh_rows(sh, cps)
    }

    /// The first fk of the block at `height` on the best chain.
    fn first_fk_at(&self, height: u32) -> Result<u64, QueryError> {
        self.height_first_fk(height)?
            .ok_or(StoreError::Stale("chain view moved"))
    }
}
