//! Spend postings of the scripts above a create threshold
//! (`--sh-spend-index`).
//!
//! For each tracked script the node keeps, in a second scripthash table
//! ([`ShFiles::SPENDS`]), the fks of the best-chain transactions that spend
//! an output of the script. A script is tracked from a height `L`, its
//! `live_from`: its live list ([`sh_spend_live_key`]) holds exactly the
//! spending transactions at heights above `L`, once per transaction, in fk
//! order. Spends at or below `L` are the script's history, filled by the
//! backfill.
//!
//! The scripthash write-behind keeps the live lists. After it appends a
//! block's creates, every untracked script the block paid whose create
//! count is now above the threshold becomes tracked with `L` = that block's
//! height ([`Query::sh_spend_apply`]). Then the block's spends of tracked
//! scripts are appended, read with the per-block collector
//! [`Query::sh_block_rows`]. A disconnect unlinks the block's spends from
//! the live lists and lowers every `L` at or above the block to the height
//! below it ([`Query::sh_spend_undo`]).
//!
//! Scripts already above the threshold when the index is turned on are
//! found by a throttled background scan of the create index
//! ([`Query::sh_spend_activate`]). It runs beside block connects; the
//! scripts it finds are tracked from the scripthash watermark at the moment
//! the scan ends, taken under the appender lock.
//!
//! The tracked scripts, their `L` and the threshold are in
//! [`SH_SPEND_KEYS_NAME`], written before the scripthash `include_hwm`
//! moves, as the totals are. Appends skip fks at or below a list's last one,
//! so a replay after a restart adds nothing twice. A script that becomes
//! tracked has its live list emptied first, so a list left from a run whose
//! keys file was not written cannot hold spends at or below the new `L`.
//!
//! An error in this index never fails a block or the create index: the
//! index is turned off for the rest of the run, the reason is kept for
//! `getindexinfo`, and the keys file is removed, so the next start builds
//! the index again from the scan.

use super::*;
use crate::sh_spend_backfill::{throttle_wait, ShSpendBackfillThrottle};
use rbitcoin_store::scripthash::{ScriptHashTable, ShFiles};
use rbitcoin_store::sh_census::{sh_census_paced, ShCensusOpts, DEFAULT_GROUP_CREATES};
use rbitcoin_store::{script_hash, ScriptHashRecord};
use std::sync::atomic::AtomicU64;
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

/// Tracked scripts and the threshold, next to the scripthash head.
pub const SH_SPEND_KEYS_NAME: &str = "scripthash_spend.keys";
const SH_SPEND_KEYS_MAGIC: &[u8; 8] = b"SHSPKEY1";
/// Header: magic, threshold, scan done, record count.
const SH_SPEND_KEYS_HEAD_LEN: usize = 8 + 4 + 1 + 4;
/// Record: scripthash, `live_from`.
const SH_SPEND_KEYS_RECORD_LEN: usize = 32 + 4;
/// Domain of the live-list key in the spend table.
const SH_SPEND_LIVE_TAG: &[u8] = b"rbitcoin/sh-spend/live";

/// The spend table key of a script's live list: SHA256 of a tag and the
/// scripthash, so the backfilled history of the same script can live under
/// a key of its own in the same table.
pub fn sh_spend_live_key(scripthash: &[u8; 32]) -> [u8; 32] {
    let mut buf = Vec::with_capacity(SH_SPEND_LIVE_TAG.len() + 32);
    buf.extend_from_slice(SH_SPEND_LIVE_TAG);
    buf.extend_from_slice(scripthash);
    script_hash(&buf)
}

/// The tracked scripts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShSpendKeys {
    /// A script with more creates than this is tracked. Fixed when the
    /// index is first built.
    pub threshold: u32,
    /// The background scan for scripts already above the threshold ended.
    pub scan_done: bool,
    /// Scripthash to `live_from`.
    pub keys: HashMap<[u8; 32], u32>,
}

impl ShSpendKeys {
    #[doc(hidden)]
    pub fn encode(&self) -> Vec<u8> {
        let mut keys: Vec<(&[u8; 32], &u32)> = self.keys.iter().collect();
        keys.sort_unstable();
        let mut buf =
            Vec::with_capacity(SH_SPEND_KEYS_HEAD_LEN + keys.len() * SH_SPEND_KEYS_RECORD_LEN);
        buf.extend_from_slice(SH_SPEND_KEYS_MAGIC);
        buf.extend_from_slice(&self.threshold.to_le_bytes());
        buf.push(u8::from(self.scan_done));
        buf.extend_from_slice(&(keys.len() as u32).to_le_bytes());
        for (key, live_from) in keys {
            buf.extend_from_slice(key);
            buf.extend_from_slice(&live_from.to_le_bytes());
        }
        buf
    }

    fn decode(buf: &[u8]) -> Option<Self> {
        let head = buf.get(..SH_SPEND_KEYS_HEAD_LEN)?;
        if &head[..8] != SH_SPEND_KEYS_MAGIC || head[12] > 1 {
            return None;
        }
        let u32_at =
            |b: &[u8], at: usize| u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]]);
        let n = u32_at(head, 13) as usize;
        let body = &buf[SH_SPEND_KEYS_HEAD_LEN..];
        if body.len() != n.checked_mul(SH_SPEND_KEYS_RECORD_LEN)? {
            return None;
        }
        let mut keys = HashMap::with_capacity(n);
        for r in body.as_chunks::<SH_SPEND_KEYS_RECORD_LEN>().0 {
            let mut key = [0u8; 32];
            key.copy_from_slice(&r[..32]);
            keys.insert(key, u32_at(r, 32));
        }
        Some(Self {
            threshold: u32_at(head, 8),
            scan_done: head[12] == 1,
            keys,
        })
    }
}

/// Work the index added to the scripthash write-behind since the start.
#[derive(Default)]
pub struct ShSpendWork {
    pub blocks: AtomicU64,
    /// Untracked scripts whose create count was read after an append.
    pub counted: AtomicU64,
    pub crossings: AtomicU64,
    pub postings: AtomicU64,
    pub count_ns: AtomicU64,
    pub rows_ns: AtomicU64,
    pub append_ns: AtomicU64,
}

/// Counters of [`ShSpendWork`] at one moment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShSpendWorkSnapshot {
    pub blocks: u64,
    pub counted: u64,
    pub crossings: u64,
    pub postings: u64,
    pub count_ns: u64,
    pub rows_ns: u64,
    pub append_ns: u64,
}

/// What `getindexinfo` shows of the index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShSpendInfo {
    /// The tracked set is complete and the write-behind is at the tip.
    pub synced: bool,
    pub best_block_height: u32,
    pub threshold: u32,
    pub scan_done: bool,
    pub tracked: u64,
    /// Bytes of the spend table and the keys file on disk.
    pub disk_bytes: u64,
    pub work: ShSpendWorkSnapshot,
    /// Why the index is off for the rest of the run.
    pub disabled_reason: Option<String>,
}

/// What one activation scan found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShSpendScan {
    /// Keys above the threshold in the create index.
    pub listed: u64,
    /// Of those, keys whose script could not be named.
    pub unresolved: u64,
    /// Scripts the scan added to the tracked set.
    pub added: u64,
    /// The `live_from` of the added scripts.
    pub live_from: u32,
    pub read_bytes: u64,
    pub elapsed: Duration,
}

/// The spend index of one node.
#[derive(Default)]
pub struct ShSpendIndex {
    /// `--sh-spend-index` was given, whether or not the index is still on.
    wanted: AtomicBool,
    table: RwLock<Option<ScriptHashTable>>,
    keys: RwLock<Option<ShSpendKeys>>,
    dirty: AtomicBool,
    disabled: Mutex<Option<String>>,
    pub work: ShSpendWork,
}

impl ShSpendIndex {
    fn keys_read(&self) -> std::sync::RwLockReadGuard<'_, Option<ShSpendKeys>> {
        self.keys.read().unwrap_or_else(|e| e.into_inner())
    }

    fn keys_write(&self) -> std::sync::RwLockWriteGuard<'_, Option<ShSpendKeys>> {
        self.keys.write().unwrap_or_else(|e| e.into_inner())
    }

    fn table_read(&self) -> std::sync::RwLockReadGuard<'_, Option<ScriptHashTable>> {
        self.table.read().unwrap_or_else(|e| e.into_inner())
    }

    /// A copy of the tracked set, `None` while the index is off.
    pub fn snapshot(&self) -> Option<ShSpendKeys> {
        self.keys_read().clone()
    }

    pub fn work_snapshot(&self) -> ShSpendWorkSnapshot {
        let w = &self.work;
        let l = |a: &AtomicU64| a.load(AtomicOrdering::Relaxed);
        ShSpendWorkSnapshot {
            blocks: l(&w.blocks),
            counted: l(&w.counted),
            crossings: l(&w.crossings),
            postings: l(&w.postings),
            count_ns: l(&w.count_ns),
            rows_ns: l(&w.rows_ns),
            append_ns: l(&w.append_ns),
        }
    }
}

/// A scripthash as the `/scripthash/:hash` routes and Electrum write it:
/// the SHA256 bytes reversed, in hex.
fn scripthash_hex(sh: &[u8; 32]) -> String {
    sh.iter().rev().map(|b| format!("{b:02x}")).collect()
}

fn add_ns(a: &AtomicU64, t0: Instant) {
    a.fetch_add(t0.elapsed().as_nanos() as u64, AtomicOrdering::Relaxed);
}

impl Query {
    fn sh_spend_keys_path(&self) -> std::path::PathBuf {
        self.store.path().join(SH_SPEND_KEYS_NAME)
    }

    /// Turn the index on (`--sh-spend-index`). Opens the spend table and the
    /// tracked set. Without a readable keys file, or when the table does not
    /// open, every file of the index is removed and it starts empty, with
    /// the threshold `--max-sh-creates`, waiting for its scan. Cheap: no
    /// scan runs here.
    pub fn set_sh_spend_index(&self, on: bool) -> Result<(), QueryError> {
        self.sh_spend.wanted.store(on, AtomicOrdering::SeqCst);
        if !on {
            *self.sh_spend.keys_write() = None;
            *self
                .sh_spend
                .table
                .write()
                .unwrap_or_else(|e| e.into_inner()) = None;
            return Ok(());
        }
        let dir = self.store.path().to_path_buf();
        let loaded = std::fs::read(self.sh_spend_keys_path())
            .ok()
            .and_then(|buf| ShSpendKeys::decode(&buf));
        let scale = self.store.head_scale();
        let opened = match &loaded {
            Some(_) if ShFiles::SPENDS.body_dir(&dir).exists() => {
                match ScriptHashTable::open_with_scale(&dir, ShFiles::SPENDS, scale) {
                    Ok(t) => Some(t),
                    Err(e) => {
                        rbitcoin_log::warn!(
                            "sh-spend-index: spend table does not open ({e}); building it again"
                        );
                        None
                    }
                }
            }
            _ => None,
        };
        let (table, keys) = match (opened, loaded) {
            (Some(t), Some(k)) => (t, k),
            _ => {
                remove_sh_spend_files(&dir, &self.sh_spend_keys_path())?;
                let t = ScriptHashTable::create_with_scale(&dir, ShFiles::SPENDS, scale)?;
                let k = ShSpendKeys {
                    threshold: self.max_sh_creates(),
                    ..ShSpendKeys::default()
                };
                rbitcoin_store::file::write_synced_tmp_rename(
                    &self.sh_spend_keys_path(),
                    &k.encode(),
                )?;
                (t, k)
            }
        };
        if keys.threshold != self.max_sh_creates() {
            rbitcoin_log::info!(
                "sh-spend-index: tracks scripts above {} creates, the threshold it was built with \
                 (--max-sh-creates is {})",
                keys.threshold,
                self.max_sh_creates()
            );
        }
        *self
            .sh_spend
            .table
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(table);
        *self.sh_spend.keys_write() = Some(keys);
        *self
            .sh_spend
            .disabled
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        Ok(())
    }

    /// The index is on and has not been turned off by an error.
    pub fn sh_spend_index_enabled(&self) -> bool {
        self.sh_spend.keys_read().is_some() && self.sh_index_enabled()
    }

    /// Turn the index off for the rest of the run after an error. The keys
    /// file goes, so the next start builds the index again.
    fn disable_sh_spend(&self, what: &str, e: &dyn std::fmt::Display) {
        let reason = format!("{what}: {e}");
        rbitcoin_log::warn!(
            "sh-spend-index: {reason}; the index is off until the next start rebuilds it"
        );
        *self.sh_spend.keys_write() = None;
        *self
            .sh_spend
            .table
            .write()
            .unwrap_or_else(|e| e.into_inner()) = None;
        let _ = std::fs::remove_file(self.sh_spend_keys_path());
        *self
            .sh_spend
            .disabled
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(reason);
    }

    /// The activation scan failed: the index goes off with the error.
    pub fn sh_spend_scan_failed(&self, e: &dyn std::fmt::Display) {
        self.disable_sh_spend("scan", e);
    }

    /// Empty the live lists of scripts about to be tracked.
    fn clear_sh_spend_live(
        &self,
        table: &ScriptHashTable,
        scripts: &[[u8; 32]],
    ) -> Result<(), QueryError> {
        let mut groups = Vec::new();
        for sh in scripts {
            let key = sh_spend_live_key(sh);
            let fks = table.create_fks(&key)?;
            if !fks.is_empty() {
                groups.push((key, fks));
            }
        }
        if !groups.is_empty() {
            table.unlink_creates_batch(&groups)?;
            table.commit_deferred_empty_heads()?;
        }
        Ok(())
    }

    /// The write-behind applied the block at `height`, whose creates are
    /// `creates`: track the scripts it pushed above the threshold, then
    /// append its spends of tracked scripts. Holds the appender lock.
    #[doc(hidden)]
    pub fn sh_spend_apply(&self, height: Height, header_fk: Fk, creates: &[ScriptHashRecord]) {
        if !self.sh_spend_index_enabled() {
            return;
        }
        if let Err(e) = self.sh_spend_apply_inner(height, header_fk, creates) {
            self.disable_sh_spend(&format!("apply at height {}", height.0), &e);
        }
    }

    fn sh_spend_apply_inner(
        &self,
        height: Height,
        header_fk: Fk,
        creates: &[ScriptHashRecord],
    ) -> Result<(), QueryError> {
        let table_guard = self.sh_spend.table_read();
        let Some(table) = table_guard.as_ref() else {
            return Ok(());
        };
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(());
        };
        let work = &self.sh_spend.work;
        work.blocks.fetch_add(1, AtomicOrdering::Relaxed);

        let t0 = Instant::now();
        let mut paid: Vec<[u8; 32]> = creates
            .iter()
            .map(|r| r.scripthash)
            .filter(|sh| !keys.keys.contains_key(sh))
            .collect();
        paid.sort_unstable();
        paid.dedup();
        let mut crossed = Vec::new();
        for sh in &paid {
            if self.store.scripthash.create_count(sh)? > keys.threshold {
                crossed.push(*sh);
            }
        }
        work.counted
            .fetch_add(paid.len() as u64, AtomicOrdering::Relaxed);
        add_ns(&work.count_ns, t0);
        if !crossed.is_empty() {
            self.clear_sh_spend_live(table, &crossed)?;
            let mut g = self.sh_spend.keys_write();
            if let Some(k) = g.as_mut() {
                for sh in &crossed {
                    k.keys.insert(*sh, height.0);
                }
            }
            drop(g);
            self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
            work.crossings
                .fetch_add(crossed.len() as u64, AtomicOrdering::Relaxed);
            for sh in &crossed {
                rbitcoin_log::info!(
                    "sh-spend-index: script {} crossed {} creates at height {}; live from there",
                    scripthash_hex(sh),
                    keys.threshold,
                    height.0
                );
            }
        }

        let live: HashSet<[u8; 32]> = keys
            .keys
            .iter()
            .filter(|(_, l)| **l < height.0)
            .map(|(k, _)| *k)
            .collect();
        if live.is_empty() {
            return Ok(());
        }
        let t1 = Instant::now();
        let fks = self
            .header_tx_fks(header_fk, None)?
            .ok_or(StoreError::Corrupt("confirmed header missing body list"))?;
        let rows = self.sh_block_rows(&fks, |k| live.contains(k))?;
        add_ns(&work.rows_ns, t1);
        let mut recs = Vec::new();
        for (sh, block) in rows {
            let key = sh_spend_live_key(&sh);
            let mut spenders: Vec<Fk> = block.spends.iter().map(|s| s.spender_fk).collect();
            spenders.sort_unstable_by_key(|f| f.0);
            spenders.dedup();
            recs.extend(
                spenders
                    .into_iter()
                    .map(|fk| ScriptHashRecord::from_fk(key, fk)),
            );
        }
        if recs.is_empty() {
            return Ok(());
        }
        let t2 = Instant::now();
        let (n, _) = table.put_create_batch_append(&recs)?;
        add_ns(&work.append_ns, t2);
        work.postings.fetch_add(n as u64, AtomicOrdering::Relaxed);
        Ok(())
    }

    /// A disconnect removes the block at `height`, whose transactions are
    /// `tx_fks` and still readable: unlink its spends from the live lists
    /// and lower every `live_from` at or above `height` to the height below.
    /// Holds the appender lock.
    #[doc(hidden)]
    pub fn sh_spend_undo(&self, height: Height, tx_fks: &[Fk]) {
        if !self.sh_spend_index_enabled() {
            return;
        }
        if let Err(e) = self.sh_spend_undo_inner(height, tx_fks) {
            self.disable_sh_spend(&format!("disconnect at height {}", height.0), &e);
        }
    }

    fn sh_spend_undo_inner(&self, height: Height, tx_fks: &[Fk]) -> Result<(), QueryError> {
        let table_guard = self.sh_spend.table_read();
        let Some(table) = table_guard.as_ref() else {
            return Ok(());
        };
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(());
        };
        let live: HashSet<[u8; 32]> = keys
            .keys
            .iter()
            .filter(|(_, l)| **l < height.0)
            .map(|(k, _)| *k)
            .collect();
        if !live.is_empty() {
            let rows = self.sh_block_rows(tx_fks, |k| live.contains(k))?;
            let groups: Vec<([u8; 32], Vec<Fk>)> = rows
                .into_iter()
                .filter(|(_, b)| !b.spends.is_empty())
                .map(|(sh, b)| {
                    (
                        sh_spend_live_key(&sh),
                        b.spends.iter().map(|s| s.spender_fk).collect(),
                    )
                })
                .collect();
            if !groups.is_empty() {
                table.unlink_creates_batch(&groups)?;
                table.commit_deferred_empty_heads()?;
            }
        }
        let below = height.0.saturating_sub(1);
        let mut g = self.sh_spend.keys_write();
        if let Some(k) = g.as_mut() {
            for l in k.keys.values_mut() {
                if *l >= height.0 {
                    *l = below;
                }
            }
        }
        drop(g);
        self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
        Ok(())
    }

    /// Sync the spend table and write the tracked set, before the
    /// scripthash `include_hwm` moves past what they hold.
    pub(crate) fn persist_sh_spend(&self) {
        if !self.sh_spend_index_enabled() {
            return;
        }
        if let Err(e) = self.persist_sh_spend_inner() {
            self.disable_sh_spend("sync", &e);
        }
    }

    fn persist_sh_spend_inner(&self) -> Result<(), QueryError> {
        if let Some(table) = self.sh_spend.table_read().as_ref() {
            table.flush()?;
        }
        if !self.sh_spend.dirty.swap(false, AtomicOrdering::SeqCst) {
            return Ok(());
        }
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(());
        };
        if let Err(e) = rbitcoin_store::file::write_synced_tmp_rename(
            &self.sh_spend_keys_path(),
            &keys.encode(),
        ) {
            self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
            return Err(e);
        }
        Ok(())
    }

    /// The live list of a tracked script: its spending transactions above
    /// its `live_from`, in fk order. `None` when the script is not tracked.
    pub fn sh_spend_live(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<Option<(u32, Vec<Fk>)>, QueryError> {
        let Some(live_from) = self
            .sh_spend
            .keys_read()
            .as_ref()
            .and_then(|k| k.keys.get(scripthash).copied())
        else {
            return Ok(None);
        };
        let table = self.sh_spend.table_read();
        let Some(table) = table.as_ref() else {
            return Ok(None);
        };
        Ok(Some((
            live_from,
            table.create_fks(&sh_spend_live_key(scripthash))?,
        )))
    }

    /// Find the scripts above the threshold in the create index and track
    /// them from the scripthash watermark. Reads at most
    /// `throttle.read_kib_s` on average and stops early when `stop` is set.
    /// Runs beside block connects; only the final insert takes the appender
    /// lock. Does nothing once a scan has ended.
    pub fn sh_spend_activate(
        &self,
        throttle: ShSpendBackfillThrottle,
        stop: &AtomicBool,
    ) -> Result<Option<ShSpendScan>, QueryError> {
        self.sh_spend_activate_with(throttle, stop, &mut || {})
    }

    /// [`Self::sh_spend_activate`] with `between` run after the create index
    /// is listed and before the listed keys are named and tracked.
    #[doc(hidden)]
    pub fn sh_spend_activate_with(
        &self,
        throttle: ShSpendBackfillThrottle,
        stop: &AtomicBool,
        between: &mut dyn FnMut(),
    ) -> Result<Option<ShSpendScan>, QueryError> {
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(None);
        };
        if keys.scan_done || !self.sh_spend_index_enabled() {
            return Ok(None);
        }
        let t0 = Instant::now();
        let mut read = 0u64;
        let pace = |bytes: u64, read: &mut u64| -> bool {
            *read = bytes;
            let wait = throttle_wait(bytes, t0.elapsed(), throttle.read_kib_s);
            if !wait.is_zero() {
                std::thread::sleep(wait);
            }
            !stop.load(AtomicOrdering::SeqCst)
        };
        let opts = ShCensusOpts {
            min_creates: keys.threshold,
            count_spends: false,
            walk_unstamped: true,
            large_key_spends: false,
            list_large_keys: true,
            group_creates: DEFAULT_GROUP_CREATES,
        };
        let census = match sh_census_paced(
            self.store.path(),
            None,
            opts,
            &mut |line| rbitcoin_log::debug!(Query, "{line}"),
            &mut |bytes| pace(bytes, &mut read),
        ) {
            Ok(c) => c,
            Err(StoreError::Cancelled(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        let head_bytes = read;
        between();
        let mut found = Vec::with_capacity(census.large_keys.len());
        let mut unresolved = 0u64;
        for (i, key) in census.large_keys.iter().enumerate() {
            let sh = match key.first_create_fks() {
                Some(first) => self.sh_of_listed_creates(&first)?,
                None => None,
            };
            match sh {
                Some(sh) => found.push(sh),
                None => unresolved += 1,
            }
            // One body read per resolved create and one head page per candidate.
            let bytes = head_bytes + (i as u64 + 1) * 17 * 4096;
            if !pace(bytes, &mut read) {
                return Ok(None);
            }
        }
        let _appender = self.sh.appender.lock().unwrap();
        let Some(live_from) = self.sh_indexed_through_height() else {
            return Ok(None);
        };
        let table_guard = self.sh_spend.table_read();
        let Some(table) = table_guard.as_ref() else {
            return Ok(None);
        };
        let tracked = self.sh_spend.snapshot().unwrap_or_default();
        found.sort_unstable();
        found.dedup();
        found.retain(|sh| !tracked.keys.contains_key(sh));
        self.clear_sh_spend_live(table, &found)?;
        let mut g = self.sh_spend.keys_write();
        let Some(k) = g.as_mut() else {
            return Ok(None);
        };
        for sh in &found {
            k.keys.insert(*sh, live_from);
        }
        k.scan_done = true;
        drop(g);
        self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
        let scan = ShSpendScan {
            listed: census.large_keys.len() as u64,
            unresolved,
            added: found.len() as u64,
            live_from,
            read_bytes: read,
            elapsed: t0.elapsed(),
        };
        rbitcoin_log::info!(
            "sh-spend-index: scan done keys_above={} threshold={} unresolved={} added={} \
             live_from={} read_bytes={} elapsed_ms={}",
            scan.listed,
            keys.threshold,
            scan.unresolved,
            scan.added,
            scan.live_from,
            scan.read_bytes,
            scan.elapsed.as_millis()
        );
        Ok(Some(scan))
    }

    /// The index as `getindexinfo` reports it. `None` without
    /// `--sh-spend-index`.
    pub fn sh_spend_info(&self) -> Option<ShSpendInfo> {
        if !self.sh_spend.wanted.load(AtomicOrdering::SeqCst) {
            return None;
        }
        let disabled_reason = self
            .sh_spend
            .disabled
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let keys = self.sh_spend.snapshot();
        let best = self.sh_indexed_through_height();
        let at_tip = best.is_some() && best == self.tip_height().map(|h| h.0);
        let scan_done = keys.as_ref().is_some_and(|k| k.scan_done);
        Some(ShSpendInfo {
            synced: scan_done && at_tip && disabled_reason.is_none(),
            best_block_height: best.unwrap_or(0),
            threshold: keys.as_ref().map_or(0, |k| k.threshold),
            scan_done,
            tracked: keys.as_ref().map_or(0, |k| k.keys.len() as u64),
            disk_bytes: sh_spend_disk_bytes(self.store.path(), &self.sh_spend_keys_path()),
            work: self.sh_spend.work_snapshot(),
            disabled_reason,
        })
    }
}

fn dir_bytes(p: &std::path::Path) -> u64 {
    let Ok(meta) = std::fs::symlink_metadata(p) else {
        return 0;
    };
    if meta.is_file() {
        // Allocated 512-byte blocks where the platform reports them, the
        // length elsewhere.
        #[cfg(unix)]
        return std::os::unix::fs::MetadataExt::blocks(&meta) * 512;
        #[cfg(not(unix))]
        return meta.len();
    }
    if !meta.is_dir() {
        return 0;
    }
    std::fs::read_dir(p)
        .map(|rd| rd.flatten().map(|e| dir_bytes(&e.path())).sum())
        .unwrap_or(0)
}

/// Allocated bytes of every file of the index.
fn sh_spend_disk_bytes(dir: &std::path::Path, keys: &std::path::Path) -> u64 {
    let f = ShFiles::SPENDS;
    dir_bytes(&f.body_dir(dir))
        + dir_bytes(&f.head(dir))
        + dir_bytes(&f.ovf_dir(dir))
        + dir_bytes(&f.dirty(dir))
        + dir_bytes(keys)
}

/// Remove every file of the index.
fn remove_sh_spend_files(dir: &std::path::Path, keys: &std::path::Path) -> Result<(), QueryError> {
    let f = ShFiles::SPENDS;
    for p in [f.body_dir(dir), f.head(dir), f.ovf_dir(dir)] {
        match std::fs::remove_dir_all(&p) {
            Err(e) if e.kind() == std::io::ErrorKind::NotADirectory => {
                std::fs::remove_file(&p).map_err(|e| StoreError::io(&p, e))?
            }
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(StoreError::io(&p, e))
            }
            _ => {}
        }
    }
    for p in [f.dirty(dir), keys.to_path_buf()] {
        match std::fs::remove_file(&p) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(StoreError::io(&p, e))
            }
            _ => {}
        }
    }
    Ok(())
}
