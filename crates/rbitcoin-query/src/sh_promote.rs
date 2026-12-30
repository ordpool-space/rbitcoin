//! Resumable, per-key background promotion from `ver=2` extent keys to `ver=3` history lists.
//!
//! Keys already on a `ver=3` page are finished and skipped. Each candidate
//! megakey (`>= 257` creates) is collected independently from its own
//! `create_fks` list and `spenders_create` slots, so work scales with megakey
//! rows rather than full-chain scans, peak RAM holds only one key at a time,
//! the UTXO checkpoint pack is built in the same pass, and every installed key
//! persists progress immediately across restarts.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_store::scripthash::{
    utxo_install_ckpt, utxo_track_keeps_pack, PackedExtent, ReservedUtxo,
};
use rbitcoin_store::scripthash_pages::{ShHistoryStats, SH_FLAG_BIT};
use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
use rbitcoin_store::{script_hash, Store, StoreError};

use crate::scripthash::electrs_skips_script;
use crate::utxo_ckpt::SH_UTXO_REORG_LAG;
use crate::{Query, QueryError};

/// Bit 63 of an in-RAM row word: set when the tx created an output paying
/// this script. Stripped before writing `ver=3` history pages.
const PAYS_BIT: u64 = SH_FLAG_BIT;

/// A key to promote and its creates.
type PromoteCandidate = ([u8; 32], u32);

/// Creates of one key read ahead at a time. Bounds how far the helpers run in
/// front of the collecting thread, and how long a stop waits for them.
const READ_AHEAD_CREATES: usize = 4096;

/// Threads that read one chunk ahead.
const READ_AHEAD_THREADS: usize = 8;

/// Shortest time between two progress lines of a pass.
const STATUS_INTERVAL: Duration = Duration::from_secs(10);

/// Log line of the search for keys to promote. The number of keys is unknown
/// until the search ends, so it has no `/progress` stage.
struct SearchStatus {
    started: Instant,
    last_status: Instant,
}

impl SearchStatus {
    fn begin() -> Self {
        let now = Instant::now();
        Self {
            started: now,
            last_status: now,
        }
    }

    fn note(&mut self, step: &str, lists: usize) {
        if self.last_status.elapsed() >= STATUS_INTERVAL {
            self.last_status = Instant::now();
            rbitcoin_log::info!(
                "scripthash history upgrade search {step}={lists} elapsed={:?}",
                self.started.elapsed()
            );
        }
    }
}

/// `/progress` stage and log lines of one pass over the keys to promote. The
/// unit is the create, since a key's work grows with its creates.
struct PassProgress {
    live: rbitcoin_log::progress::Stage,
    keys: usize,
    creates: u64,
    keys_done: usize,
    creates_done: u64,
    started: Instant,
    last_status: Instant,
}

impl PassProgress {
    fn begin(candidates: &[PromoteCandidate]) -> Self {
        let creates = candidates.iter().map(|(_, n)| u64::from(*n)).sum();
        let keys = candidates.len();
        rbitcoin_log::info!("scripthash history upgrade start keys={keys} creates={creates}");
        let now = Instant::now();
        Self {
            live: rbitcoin_log::progress::begin("scripthash history upgrade", creates),
            keys,
            creates,
            keys_done: 0,
            creates_done: 0,
            started: now,
            last_status: now,
        }
    }

    /// `creates` of the current key are read.
    fn note_creates(&mut self, creates: usize) {
        let done = self
            .creates_done
            .saturating_add(creates as u64)
            .min(self.creates);
        self.live.set_done(done);
        if self.last_status.elapsed() >= STATUS_INTERVAL {
            self.last_status = Instant::now();
            rbitcoin_log::info!(
                "scripthash history upgrade creates={done}/{} keys={}/{} elapsed={:?}",
                self.creates,
                self.keys_done,
                self.keys,
                self.started.elapsed()
            );
        }
    }

    fn note_key(&mut self, creates: u32) {
        self.creates_done = self.creates_done.saturating_add(u64::from(creates));
        self.keys_done += 1;
        self.note_creates(0);
    }

    /// The pass ended with keys left. The next pass counts only those.
    fn paused(self) {
        rbitcoin_log::info!(
            "scripthash history upgrade paused keys={}/{} elapsed={:?}",
            self.keys_done,
            self.keys,
            self.started.elapsed()
        );
    }

    fn complete(self) {
        rbitcoin_log::info!(
            "scripthash history upgrade complete keys={} creates={} elapsed={:?}",
            self.keys,
            self.creates,
            self.started.elapsed()
        );
    }
}

/// Result of one [`Query::index_sh_spends_until`] pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PromoteOutcome {
    /// All discovered candidates are promoted (or `spend_index` is off).
    Complete,
    /// Work remains, but spend annotations or the SH watermark are not ready.
    Deferred,
    /// `stop` was set or the scripthash index is degraded.
    Stopped,
}

#[cfg(all(debug_assertions, feature = "testutil"))]
type HistoryScanHook = Box<dyn FnMut(u32)>;

#[cfg(all(debug_assertions, feature = "testutil"))]
thread_local! {
    static HISTORY_SCAN_HOOK: std::cell::RefCell<Option<HistoryScanHook>> =
        std::cell::RefCell::new(None);
}

/// Test stand-in for a reorg between two heights of the unlocked walk.
#[cfg(all(debug_assertions, feature = "testutil"))]
#[doc(hidden)]
pub fn set_history_scan_hook(hook: Option<HistoryScanHook>) {
    HISTORY_SCAN_HOOK.with(|slot| *slot.borrow_mut() = hook);
}

#[cfg(all(debug_assertions, feature = "testutil"))]
fn run_history_scan_hook(height: u32) {
    let hook = HISTORY_SCAN_HOOK.with(|slot| slot.borrow_mut().take());
    let Some(mut hook) = hook else {
        return;
    };
    hook(height);
    HISTORY_SCAN_HOOK.with(|slot| {
        if slot.borrow().is_none() {
            *slot.borrow_mut() = Some(hook);
        }
    });
}

#[cfg(all(debug_assertions, feature = "testutil"))]
type HistoryRowHook = Box<dyn FnMut()>;

#[cfg(all(debug_assertions, feature = "testutil"))]
thread_local! {
    static HISTORY_ROW_HOOK: std::cell::RefCell<Option<HistoryRowHook>> =
        std::cell::RefCell::new(None);
}

/// Test stand-in for shutdown or new blocks between two key installs.
#[cfg(all(debug_assertions, feature = "testutil"))]
#[doc(hidden)]
pub fn set_history_row_hook(hook: Option<HistoryRowHook>) {
    HISTORY_ROW_HOOK.with(|slot| *slot.borrow_mut() = hook);
}

#[cfg(all(debug_assertions, feature = "testutil"))]
fn run_history_row_hook() {
    let hook = HISTORY_ROW_HOOK.with(|slot| slot.borrow_mut().take());
    let Some(mut hook) = hook else {
        return;
    };
    hook();
    HISTORY_ROW_HOOK.with(|slot| {
        if slot.borrow().is_none() {
            *slot.borrow_mut() = Some(hook);
        }
    });
}

#[cfg(all(debug_assertions, feature = "testutil"))]
use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

/// Wakeup latch for [`spawn_sh_promote_supervisor`].
///
/// Starts pending (`true`) so upgrades from schema 31 and restarts after an
/// interrupted promotion pass run automatically with no extra flags.
pub struct ShPromoteTrigger {
    pending: Mutex<bool>,
    cv: Condvar,
}

impl Default for ShPromoteTrigger {
    fn default() -> Self {
        Self::new_pending()
    }
}

impl ShPromoteTrigger {
    /// Construct a trigger armed for an initial startup promotion pass.
    pub fn new_pending() -> Self {
        Self {
            pending: Mutex::new(true),
            cv: Condvar::new(),
        }
    }

    /// Arm the trigger and wake the supervisor.
    pub fn request(&self) {
        let mut g = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        *g = true;
        self.cv.notify_all();
    }

    /// Re-arm without notifying (the caller waits afterwards).
    fn rearm(&self) {
        let mut g = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        *g = true;
    }

    /// Wake the supervisor (for example after setting `stop` or clearing
    /// `spend_annotate_pending`) without arming a new discovery scan.
    pub fn wake(&self) {
        let _g = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        self.cv.notify_all();
    }

    fn take_or_wait(&self, stop: &AtomicBool, timeout: Duration) -> bool {
        let mut g = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        while !*g && !stop.load(Ordering::Relaxed) {
            let (next, res) = self
                .cv
                .wait_timeout(g, timeout)
                .unwrap_or_else(|e| e.into_inner());
            g = next;
            if res.timed_out() {
                break;
            }
        }
        if stop.load(Ordering::Relaxed) || !*g {
            return false;
        }
        *g = false;
        true
    }

    fn wait_retry(&self, stop: &AtomicBool, delay: Duration) {
        let g = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if stop.load(Ordering::Relaxed) {
            return;
        }
        let _ = self.cv.wait_timeout(g, delay);
    }
}

struct RowMark {
    word: u64,
    height: u32,
}

/// Compact accumulator for one candidate key: 8 B/row + 4 scalar pin counters.
struct KeyAcc {
    rows: Vec<u64>,
    pack_fks: Vec<u64>,
    disordered: bool,
    chain_max: u64,
    pin_funded: u32,
    pin_spent: u32,
    pin_rows: u32,
    pin_fk: u64,
    funded_n: u32,
    funded_sum: i64,
    spent_n: u32,
    spent_sum: i64,
}

impl KeyAcc {
    fn from_marks(
        mut marks: Vec<RowMark>,
        pack_fks: Vec<u64>,
        pin_h: u32,
        stats: (u32, i64, u32, i64, u32, u32),
    ) -> Self {
        marks.sort_unstable_by_key(|m| (m.word & !PAYS_BIT, m.height));
        let mut rows: Vec<u64> = Vec::with_capacity(marks.len());
        let mut disordered = false;
        let mut prev_h: Option<u32> = None;
        let mut pin_rows = 0u32;
        let mut pin_fk = 0u64;
        for m in marks {
            let fk = m.word & !PAYS_BIT;
            let pays = (m.word & PAYS_BIT) != 0;
            if let Some(last) = rows.last_mut().filter(|w| (**w & !PAYS_BIT) == fk) {
                if pays {
                    *last |= PAYS_BIT;
                }
                continue;
            }
            if prev_h.is_some_and(|ph| ph > m.height) {
                disordered = true;
            }
            prev_h = Some(m.height);
            rows.push(m.word);
            if m.height <= pin_h {
                pin_rows = pin_rows.saturating_add(1);
                pin_fk = fk;
            }
        }
        let chain_max = rows.last().map(|&w| w & !PAYS_BIT).unwrap_or(0);
        Self {
            rows,
            pack_fks,
            disordered,
            chain_max,
            pin_funded: stats.4,
            pin_spent: stats.5,
            pin_rows,
            pin_fk,
            funded_n: stats.0,
            funded_sum: stats.1,
            spent_n: stats.2,
            spent_sum: stats.3,
        }
    }

    /// Append a row from a block strictly above `wm_before` (so `pin_*` and
    /// `pack_fks` stay untouched).
    fn note_tail_row(&mut self, fk: Fk, value: u64, pays: bool) -> Result<(), StoreError> {
        if fk.0 == 0 || (fk.0 & PAYS_BIT) != 0 {
            return Err(StoreError::Corrupt("scripthash history fk out of range"));
        }
        if self.disordered {
            return Ok(());
        }
        if self.chain_max != 0 && fk.0 < self.chain_max {
            self.disordered = true;
            return Ok(());
        }
        self.chain_max = fk.0;
        if let Some(last) = self.rows.last_mut().filter(|w| (**w & !PAYS_BIT) == fk.0) {
            if pays {
                *last |= PAYS_BIT;
            }
        } else {
            self.rows.push(if pays { fk.0 | PAYS_BIT } else { fk.0 });
        }
        let sat =
            i64::try_from(value).map_err(|_| StoreError::Corrupt("output value too large"))?;
        if pays {
            self.funded_n = checked_inc(self.funded_n)?;
            self.funded_sum = checked_add_sat(self.funded_sum, sat)?;
        } else {
            self.spent_n = checked_inc(self.spent_n)?;
            self.spent_sum = checked_add_sat(self.spent_sum, sat)?;
        }
        Ok(())
    }

    fn live_at_pin(&self) -> u32 {
        self.pin_funded.saturating_sub(self.pin_spent)
    }

    fn fks_and_creates(&self) -> (Vec<Fk>, u32) {
        let mut creates = 0u32;
        let mut fks = Vec::with_capacity(self.rows.len());
        for &word in &self.rows {
            if (word & PAYS_BIT) != 0 {
                creates = creates.saturating_add(1);
            }
            fks.push(Fk(word & !PAYS_BIT));
        }
        (fks, creates)
    }
}

fn checked_inc(n: u32) -> Result<u32, StoreError> {
    n.checked_add(1)
        .ok_or(StoreError::Corrupt("scripthash history stat overflow"))
}

fn checked_add_sat(sum: i64, sat: i64) -> Result<i64, StoreError> {
    sum.checked_add(sat)
        .ok_or(StoreError::Corrupt("scripthash history stat overflow"))
}

impl Query {
    /// Promote create-only `ver=2` extent keys (`>= 257` creates) to `ver=3`
    /// history lists one key at a time.
    pub fn index_sh_spends(&self) -> Result<(), QueryError> {
        self.index_sh_spends_until(&AtomicBool::new(false))
            .map(|_| ())
    }

    /// [`Self::index_sh_spends`], returning once `stop` is set or reporting
    /// [`PromoteOutcome::Deferred`] when spend annotations or the SH watermark
    /// are not yet ready.
    #[doc(hidden)]
    pub fn index_sh_spends_until(&self, stop: &AtomicBool) -> Result<PromoteOutcome, QueryError> {
        if self.sh_degraded() || stop.load(Ordering::Relaxed) {
            return Ok(PromoteOutcome::Stopped);
        }
        if !self.spend_index_enabled() {
            return Ok(PromoteOutcome::Complete);
        }
        let Some(wm) = self.sh_indexed_through_height() else {
            return Ok(PromoteOutcome::Deferred);
        };
        if self.store.spend_annotate_pending().is_some_and(|h| h <= wm) {
            return Ok(PromoteOutcome::Deferred);
        }
        let Some(candidates) = self.discover_promote_candidates(stop)? else {
            return Ok(PromoteOutcome::Stopped);
        };
        if candidates.is_empty() {
            return Ok(PromoteOutcome::Complete);
        }
        let mut pass = PassProgress::begin(&candidates);
        let outcome = self.promote_candidates(candidates, stop, &mut pass)?;
        match outcome {
            PromoteOutcome::Complete => pass.complete(),
            PromoteOutcome::Deferred | PromoteOutcome::Stopped => pass.paused(),
        }
        Ok(outcome)
    }

    fn promote_candidates(
        &self,
        candidates: Vec<PromoteCandidate>,
        stop: &AtomicBool,
        pass: &mut PassProgress,
    ) -> Result<PromoteOutcome, QueryError> {
        for (key, creates) in candidates {
            #[cfg(all(debug_assertions, feature = "testutil"))]
            run_history_row_hook();
            if self.sh_degraded() || stop.load(Ordering::Relaxed) {
                return Ok(PromoteOutcome::Stopped);
            }
            match self.promote_one_key(&key, stop, pass)? {
                PromoteOutcome::Complete => pass.note_key(creates),
                other => return Ok(other),
            }
        }
        Ok(PromoteOutcome::Complete)
    }

    /// The keys to promote, in key order.
    fn discover_promote_candidates(
        &self,
        stop: &AtomicBool,
    ) -> Result<Option<Vec<PromoteCandidate>>, QueryError> {
        let mut search = SearchStatus::begin();
        let Some(keys) = self.collect_paged_head_keys(stop, &mut search)? else {
            return Ok(None);
        };
        let Some(packed) = self.collect_packed_extents(stop, &mut search)? else {
            return Ok(None);
        };
        let mut by_prefix: HashMap<[u8; 16], PromoteCandidate> = HashMap::new();
        for (i, key) in keys.into_iter().enumerate() {
            if stop.load(Ordering::Relaxed) {
                return Ok(None);
            }
            search.note("checked", i);
            if let Some(creates) = self.head_key_needs_promote(&key)? {
                by_prefix.insert(prefix_of(&key), (key, creates));
            }
        }
        for (i, ext) in packed.into_iter().enumerate() {
            if stop.load(Ordering::Relaxed) {
                return Ok(None);
            }
            search.note("checked", i);
            if let Some((key, creates)) = self.packed_extent_needs_promote(&ext)? {
                by_prefix.entry(prefix_of(&key)).or_insert((key, creates));
            }
        }
        let mut out: Vec<PromoteCandidate> = by_prefix.into_values().collect();
        out.sort();
        Ok(Some(out))
    }

    fn collect_paged_head_keys(
        &self,
        stop: &AtomicBool,
        search: &mut SearchStatus,
    ) -> Result<Option<Vec<[u8; 32]>>, QueryError> {
        let mut keys = Vec::new();
        let mut heads = 0usize;
        let res = self.store.scripthash.for_each_head(|key, val| {
            if stop.load(Ordering::Relaxed) {
                return Err(StoreError::Cancelled("scripthash history upgrade stopped"));
            }
            if val.is_paged() {
                keys.push(*key);
            }
            heads += 1;
            if heads & 4095 == 0 {
                search.note("heads", heads);
            }
            Ok(())
        });
        match res {
            Ok(()) => {
                let mut seen = HashSet::new();
                keys.retain(|key| seen.insert(*key));
                Ok(Some(keys))
            }
            Err(StoreError::Cancelled(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn collect_packed_extents(
        &self,
        stop: &AtomicBool,
        search: &mut SearchStatus,
    ) -> Result<Option<Vec<PackedExtent>>, QueryError> {
        let mut packed = Vec::new();
        let res = self.store.scripthash.for_each_packed_extent(|ext| {
            if stop.load(Ordering::Relaxed) {
                return Err(StoreError::Cancelled("scripthash history upgrade stopped"));
            }
            packed.push(ext);
            search.note("lists", packed.len());
            Ok(())
        });
        match res {
            Ok(()) => Ok(Some(packed)),
            Err(StoreError::Cancelled(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The key's creates when it needs promotion.
    fn head_key_needs_promote(&self, key: &[u8; 32]) -> Result<Option<u32>, QueryError> {
        if self
            .sh_read_latching(|| self.store.scripthash.history_stats(key))?
            .is_some()
        {
            return Ok(None);
        }
        let creates = self.sh_read_latching(|| self.store.scripthash.create_count(key))?;
        if creates < SH_MEGAKEY_MIN_FKS {
            return Ok(None);
        }
        // Read `last_create_fk` under SH latching, but read Class A outputs
        // outside so a Class A error never degrades the scripthash index.
        let Some(fk) = self.sh_read_latching(|| self.store.scripthash.last_create_fk(key))? else {
            return Ok(None);
        };
        Ok((!electrs_key_at_fk(&self.store, key, fk)?).then_some(creates))
    }

    fn packed_extent_needs_promote(
        &self,
        ext: &PackedExtent,
    ) -> Result<Option<PromoteCandidate>, QueryError> {
        if ext.history {
            return Ok(None);
        }
        // Read Class A outputs outside `sh_read_latching` so a Class A error
        // never triggers `mark_sh_degraded`.
        let Some(key) = packed_key(self, ext)? else {
            return Ok(None);
        };
        let Some(fk) = self.sh_read_latching(|| self.store.scripthash.last_create_fk(&key))? else {
            return Ok(None);
        };
        if electrs_key_at_fk(&self.store, &key, fk)? {
            return Ok(None);
        }
        let creates = self.sh_read_latching(|| self.store.scripthash.create_count(&key))?;
        if creates < SH_MEGAKEY_MIN_FKS {
            return Ok(None);
        }
        Ok(Some((key, creates)))
    }

    /// Collect, catch up, and install one candidate key. Retries only this key
    /// if a concurrent reorg moves the anchor.
    fn promote_one_key(
        &self,
        key: &[u8; 32],
        stop: &AtomicBool,
        pass: &mut PassProgress,
    ) -> Result<PromoteOutcome, QueryError> {
        loop {
            match self.promote_one_key_step(key, stop, pass)? {
                KeyStep::Done => return Ok(PromoteOutcome::Complete),
                KeyStep::Retry => continue,
                KeyStep::Deferred => return Ok(PromoteOutcome::Deferred),
                KeyStep::Stopped => return Ok(PromoteOutcome::Stopped),
            }
        }
    }

    fn promote_key_ready(
        &self,
        key: &[u8; 32],
        stop: &AtomicBool,
    ) -> Result<Result<HistoryAnchor, KeyStep>, QueryError> {
        if self.sh_degraded() || stop.load(Ordering::Relaxed) {
            return Ok(Err(KeyStep::Stopped));
        }
        if self
            .sh_read_latching(|| self.store.scripthash.history_stats(key))?
            .is_some()
        {
            return Ok(Err(KeyStep::Done));
        }
        let Some(anchor) = self.history_anchor(stop)? else {
            return Ok(Err(KeyStep::Deferred));
        };
        if let Some(step) = self.wait_spend_annotate_ready(anchor.height, stop) {
            return Ok(Err(step));
        }
        Ok(Ok(anchor))
    }

    fn wait_spend_annotate_ready(&self, anchor_height: u32, stop: &AtomicBool) -> Option<KeyStep> {
        if !self
            .store
            .spend_annotate_pending()
            .is_some_and(|h| h <= anchor_height)
        {
            return None;
        }
        // Wait in place so this key retries without discarding the discovered
        // candidate list.
        self.sh_promote_trigger
            .wait_retry(stop, Duration::from_millis(100));
        if stop.load(Ordering::Relaxed) || self.sh_degraded() {
            Some(KeyStep::Stopped)
        } else {
            Some(KeyStep::Retry)
        }
    }

    fn promote_one_key_step(
        &self,
        key: &[u8; 32],
        stop: &AtomicBool,
        pass: &mut PassProgress,
    ) -> Result<KeyStep, QueryError> {
        let gen = self.disconnect_gen.load(Ordering::Acquire);
        let anchor = match self.promote_key_ready(key, stop)? {
            Ok(anchor) => anchor,
            Err(step) => return Ok(step),
        };
        let tip = self.tip_height().map(|h| h.0).unwrap_or(anchor.height);
        let pin_h = tip.saturating_sub(SH_UTXO_REORG_LAG).min(anchor.height);
        let Some(mut acc) = self.collect_key_history(key, anchor.height, pin_h, stop, pass)? else {
            return Ok(KeyStep::Stopped);
        };
        if acc.disordered || acc.rows.len() < SH_MEGAKEY_MIN_FKS as usize {
            return Ok(KeyStep::Done);
        }
        let mut cursor = (anchor.height, anchor.header_fk);
        if !self.catch_up_unlocked(key, &mut acc, &mut cursor, gen, stop)? {
            return Ok(KeyStep::Retry);
        }
        if stop.load(Ordering::Relaxed) || self.sh_degraded() {
            return Ok(KeyStep::Stopped);
        }
        self.install_promoted_key(key, &mut acc, &mut cursor, pin_h, gen, stop)
    }

    /// Collect one key's history and pin-time live UTXO pack from `create_fks`
    /// and `spenders_create` without holding `sh.appender`.
    fn collect_key_history(
        &self,
        key: &[u8; 32],
        through_h: u32,
        pin_h: u32,
        stop: &AtomicBool,
        pass: &mut PassProgress,
    ) -> Result<Option<KeyAcc>, QueryError> {
        let create_fks = self.sh_read_latching(|| self.store.scripthash.create_fks(key))?;
        let heights = self.store.tx_height_get_batch(&create_fks)?;
        let genesis = self.genesis_coinbase_fk()?;
        let mut state =
            CollectState::new(prefix_of(key), through_h, pin_h, genesis, create_fks.len());

        #[cfg(all(debug_assertions, feature = "testutil"))]
        let mut last_hook_h: Option<u32> = None;

        for (i, (&fk, &height)) in create_fks.iter().zip(&heights).enumerate() {
            if i & 63 == 0 {
                if stop.load(Ordering::Relaxed) {
                    return Ok(None);
                }
                pass.note_creates(i);
            }
            if i % READ_AHEAD_CREATES == 0 {
                let end = create_fks.len().min(i + READ_AHEAD_CREATES);
                self.read_creates_ahead(&state, &create_fks[i..end], &heights[i..end], stop);
            }
            let Some(c_height) = height else {
                continue;
            };
            #[cfg(all(debug_assertions, feature = "testutil"))]
            if last_hook_h != Some(c_height) {
                last_hook_h = Some(c_height);
                run_history_scan_hook(c_height);
            }
            self.collect_key_tx(&mut state, fk, c_height)?;
        }
        Ok(Some(state.finish()))
    }

    /// Read what [`Self::collect_key_tx`] is about to read for these creates
    /// from several threads, so that the one collecting thread finds it in the
    /// page cache instead of waiting for the disk once per read.
    ///
    /// The rows are dropped. An error or a panic in a helper, or a thread that
    /// does not start, only leaves more reads to the collecting thread, which
    /// reads every row itself and reports what is wrong with it.
    fn read_creates_ahead(
        &self,
        state: &CollectState,
        fks: &[Fk],
        heights: &[Option<u32>],
        stop: &AtomicBool,
    ) {
        let next = AtomicUsize::new(0);
        let read = || {
            while !stop.load(Ordering::Relaxed) {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let (Some(&fk), Some(&height)) = (fks.get(i), heights.get(i)) else {
                    return;
                };
                if height.is_some_and(|h| state.collects(fk, h)) {
                    let _ = self.read_create_ahead(state, fk);
                }
            }
        };
        std::thread::scope(|scope| {
            let helpers: Vec<_> = (0..READ_AHEAD_THREADS.min(fks.len()))
                .filter_map(|_| {
                    std::thread::Builder::new()
                        .name("rbtc-sh-ahead".into())
                        .spawn_scoped(scope, read)
                        .ok()
                })
                .collect();
            for helper in helpers {
                let _ = helper.join();
            }
        });
    }

    /// The reads of [`Self::collect_key_tx`] for one create.
    fn read_create_ahead(&self, state: &CollectState, fk: Fk) -> Result<(), StoreError> {
        let (_tx, outs) = self.store.get_tx_meta_and_outputs(fk)?;
        for (vout, out) in outs.iter().enumerate() {
            if state.pays_key(&out.script) {
                self.store.spenders_create(fk, vout as u32)?;
            }
        }
        Ok(())
    }

    fn collect_key_tx(
        &self,
        state: &mut CollectState,
        fk: Fk,
        c_height: u32,
    ) -> Result<(), QueryError> {
        if !state.collects(fk, c_height) {
            return Ok(());
        }
        let (_tx, outs) = self.store.get_tx_meta_and_outputs(fk)?;
        let mut tx_paid = false;
        let mut unspent_at_pin = false;
        for (vout, out) in outs.iter().enumerate() {
            if let Some(pin_live) = self.record_collected_output(state, fk, c_height, vout, out)? {
                tx_paid = true;
                unspent_at_pin |= pin_live;
            }
        }
        if tx_paid {
            state.marks.push(RowMark {
                word: fk.0 | PAYS_BIT,
                height: c_height,
            });
        }
        if unspent_at_pin {
            state.pack_fks.push(fk.0);
        }
        Ok(())
    }

    fn record_collected_output(
        &self,
        state: &mut CollectState,
        fk: Fk,
        c_height: u32,
        vout: usize,
        out: &rbitcoin_store::OutputRecord,
    ) -> Result<Option<bool>, QueryError> {
        if !state.pays_key(&out.script) {
            return Ok(None);
        }
        checked_history_fk(fk)?;
        state.funded_n = checked_inc(state.funded_n)?;
        let sat =
            i64::try_from(out.value).map_err(|_| StoreError::Corrupt("output value too large"))?;
        state.funded_sum = checked_add_sat(state.funded_sum, sat)?;
        let at_pin = c_height <= state.pin_h;
        if at_pin {
            state.pin_funded = state.pin_funded.saturating_add(1);
        }
        let unspent_at_pin =
            match self.active_spender_through(fk, vout as u32, state.through_h, state.genesis)? {
                Some((s_fk, s_height)) => state.record_spend(s_fk, s_height, sat, at_pin)?,
                None => at_pin,
            };
        Ok(Some(unspent_at_pin))
    }

    /// Best-effort unlocked extension from `cursor` to the current watermark
    /// so `sh.appender` only covers the last few blocks (if any).
    /// Returns `false` if the anchor moved and the key should retry.
    fn catch_up_unlocked(
        &self,
        key: &[u8; 32],
        acc: &mut KeyAcc,
        cursor: &mut (u32, Fk),
        gen: u64,
        stop: &AtomicBool,
    ) -> Result<bool, QueryError> {
        let Some(wm) = self.sh_indexed_through_height() else {
            return Ok(true);
        };
        if self.disconnect_gen.load(Ordering::Acquire) != gen {
            return Ok(false);
        }
        if self.store.confirmed.get(Height(cursor.0))? != Some(cursor.1) {
            return Ok(false);
        }
        if wm <= cursor.0 {
            return Ok(true);
        }
        match self.scan_key_blocks(key, acc, cursor.0.saturating_add(1), wm, stop, cursor) {
            Ok(true) => Ok(true),
            Ok(false) => Ok(true),
            Err(StoreError::Stale(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn install_promoted_key(
        &self,
        key: &[u8; 32],
        acc: &mut KeyAcc,
        cursor: &mut (u32, Fk),
        pin_h: u32,
        gen: u64,
        stop: &AtomicBool,
    ) -> Result<KeyStep, QueryError> {
        let Some(_owner) = self.history_write_owner(stop)? else {
            return Ok(KeyStep::Stopped);
        };
        let in_band = acc.pin_rows > 0
            && utxo_track_keeps_pack(
                false,
                acc.live_at_pin(),
                acc.pin_rows,
                self.utxo_track_max(),
            );
        let slot = if in_band {
            match self.reserve_promoted_pack(key, &acc.pack_fks, stop)? {
                ReservedPack::Stop => return Ok(KeyStep::Stopped),
                ReservedPack::Slot(slot) => slot,
            }
        } else {
            None
        };
        if let Some(slot) = &slot {
            self.write_promoted_pack(key, slot, &acc.pack_fks)?;
        }
        let _appender = self.sh.appender.lock().unwrap();
        match self.validate_and_extend_inner(key, acc, cursor, gen, stop) {
            Ok(Some(step)) => {
                self.abandon_promoted(key, slot.as_ref())?;
                return Ok(step);
            }
            Ok(None) => {}
            Err(e) => {
                self.abandon_promoted(key, slot.as_ref())?;
                return Err(e);
            }
        }
        let (fks, creates) = acc.fks_and_creates();
        let stats = ShHistoryStats {
            tx_count: fks.len() as u32,
            funded_txo_count: acc.funded_n,
            funded_txo_sum: acc.funded_sum,
            spent_txo_count: acc.spent_n,
            spent_txo_sum: acc.spent_sum,
        };
        let ckpt = if in_band {
            Some(utxo_install_ckpt(
                slot.as_ref(),
                &acc.pack_fks,
                acc.pin_fk,
                pin_h,
                acc.pin_rows,
            )?)
        } else {
            None
        };
        if let Err(e) = self.store.scripthash.install_history_around(
            key,
            &fks,
            creates,
            &stats,
            ckpt.as_ref(),
            &mut |publish| {
                let _seq = self.enter_sh_publish();
                publish()
            },
        ) {
            self.mark_sh_degraded(&format!("scripthash history install: {e}"));
            return Err(e);
        }
        self.sh_promote_keys_promoted
            .fetch_add(1, Ordering::Relaxed);
        drop(_appender);
        self.finish_utxo_slab_retirement()?;
        Ok(KeyStep::Done)
    }

    fn validate_and_extend_inner(
        &self,
        key: &[u8; 32],
        acc: &mut KeyAcc,
        cursor: &mut (u32, Fk),
        gen: u64,
        stop: &AtomicBool,
    ) -> Result<Option<KeyStep>, QueryError> {
        if self.promotion_halted(stop) {
            return Ok(Some(KeyStep::Stopped));
        }
        if self.disconnect_gen.load(Ordering::Acquire) != gen {
            return Ok(Some(KeyStep::Retry));
        }
        // O(1) last-header check (headers are chained and disconnect_gen is checked above).
        if self.store.confirmed.get(Height(cursor.0))? != Some(cursor.1) {
            return Ok(Some(KeyStep::Retry));
        }
        let Some(wm) = self.sh_indexed_through_height() else {
            return Ok(Some(KeyStep::Deferred));
        };
        if cursor.0 > wm {
            return Ok(Some(KeyStep::Retry));
        }
        if self.store.scripthash.history_stats(key)?.is_some() {
            return Ok(Some(KeyStep::Done));
        }
        if wm > cursor.0 {
            let ext = self.scan_key_blocks(key, acc, cursor.0.saturating_add(1), wm, stop, cursor);
            match ext {
                Ok(true) => {}
                Ok(false) => return Ok(Some(KeyStep::Stopped)),
                Err(StoreError::Stale(_)) => return Ok(Some(KeyStep::Retry)),
                Err(e) => return Err(e),
            }
        }
        if acc.disordered || acc.rows.len() < SH_MEGAKEY_MIN_FKS as usize {
            return Ok(Some(KeyStep::Done));
        }
        Ok(None)
    }

    fn scan_key_blocks(
        &self,
        key: &[u8; 32],
        acc: &mut KeyAcc,
        from: u32,
        to: u32,
        stop: &AtomicBool,
        cursor: &mut (u32, Fk),
    ) -> Result<bool, QueryError> {
        if from == 0 || from > to {
            return Ok(true);
        }
        let prefix = prefix_of(key);
        let genesis = self.genesis_coinbase_fk()?;
        for h in from..=to {
            if stop.load(Ordering::Relaxed) {
                return Ok(false);
            }
            let Some(header_fk) = self.store.confirmed.get(Height(h))? else {
                return Err(StoreError::Stale(
                    "scripthash history upgrade height has no header",
                ));
            };
            let Some((first, n)) = self.store.header_txs.get_range(header_fk)? else {
                return Err(StoreError::Corrupt(
                    "scripthash history upgrade height has no txs",
                ));
            };
            for i in 0..n {
                let fk = Fk(first.0.saturating_add(u64::from(i)));
                self.scan_key_tx(&prefix, acc, fk, genesis)?;
            }
            *cursor = (h, header_fk);
        }
        Ok(true)
    }

    fn scan_key_tx(
        &self,
        prefix: &[u8; 16],
        acc: &mut KeyAcc,
        fk: Fk,
        genesis: Option<Fk>,
    ) -> Result<(), QueryError> {
        if Some(fk) == genesis {
            return Ok(());
        }
        let (_tx, outs) = self.store.get_tx_meta_and_outputs(fk)?;
        for out in &outs {
            if crate::scripthash::history_script_pays_script(&out.script)
                && prefix_of(&script_hash(&out.script)) == *prefix
            {
                acc.note_tail_row(fk, out.value, true)?;
            }
        }
        let (_meta, prevs) = self.store.get_tx_meta_and_prevouts(fk)?;
        for (create_fk, vout) in prevs {
            if create_fk.is_null() {
                continue;
            }
            let parent = self.tx_output_run_class_a(create_fk)?;
            let Some(out) = parent.get(vout as usize) else {
                return Err(StoreError::Corrupt("scripthash history spend vout"));
            };
            if crate::scripthash::history_script_pays_script(&out.script)
                && prefix_of(&script_hash(&out.script)) == *prefix
            {
                acc.note_tail_row(fk, out.value, false)?;
            }
        }
        Ok(())
    }

    fn abandon_promoted(
        &self,
        key: &[u8; 32],
        slot: Option<&ReservedUtxo>,
    ) -> Result<(), QueryError> {
        if let Some(slot) = slot {
            if let Err(e) = self.store.scripthash.abandon_reserved_utxo(key, slot) {
                // `abandon_reserved_utxo` can leave `scripthash.dirty` held on
                // failure; degrade so the next start rebuilds instead of refusing.
                self.mark_sh_degraded(&format!("scripthash utxo abandon: {e}"));
                return Err(e);
            }
        }
        Ok(())
    }

    fn reserve_promoted_pack(
        &self,
        key: &[u8; 32],
        fks: &[u64],
        stop: &AtomicBool,
    ) -> Result<ReservedPack, QueryError> {
        let _appender = self.sh.appender.lock().unwrap();
        if self.promotion_halted(stop) {
            return Ok(ReservedPack::Stop);
        }
        match self.store.scripthash.reserve_promoted_pack(key, fks) {
            Ok(slot) => Ok(ReservedPack::Slot(slot)),
            Err(e) => {
                // `reserve_promoted_pack` holds `scripthash.dirty` on error;
                // degrade so the next start rebuilds instead of refusing.
                self.mark_sh_degraded(&format!("scripthash utxo reserve: {e}"));
                Err(e)
            }
        }
    }

    fn write_promoted_pack(
        &self,
        key: &[u8; 32],
        slot: &ReservedUtxo,
        fks: &[u64],
    ) -> Result<(), QueryError> {
        if let Err(e) = self.store.scripthash.write_reserved_utxo(key, slot, fks) {
            let _appender = self.sh.appender.lock().unwrap();
            if let Err(abandon) = self.store.scripthash.abandon_reserved_utxo(key, slot) {
                self.mark_sh_degraded(&format!("scripthash utxo write: {e}; abandon: {abandon}"));
                return Err(abandon);
            }
            self.mark_sh_degraded(&format!("scripthash utxo write: {e}"));
            return Err(e);
        }
        Ok(())
    }

    fn promotion_halted(&self, stop: &AtomicBool) -> bool {
        self.sh_degraded() || stop.load(Ordering::Relaxed)
    }

    fn history_write_owner(
        &self,
        stop: &AtomicBool,
    ) -> Result<Option<crate::sh_degraded::ShBuildGuard<'_>>, QueryError> {
        if self.sh_degraded() || stop.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let guard = match self.sh_build_acquire(Some(stop)) {
            Ok(guard) => guard,
            Err(StoreError::Cancelled(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        if self.sh_degraded() || stop.load(Ordering::Relaxed) {
            return Ok(None);
        }
        Ok(Some(guard))
    }

    fn history_anchor(&self, stop: &AtomicBool) -> Result<Option<HistoryAnchor>, QueryError> {
        loop {
            if stop.load(Ordering::Relaxed) {
                return Err(StoreError::Cancelled("scripthash history upgrade stopped"));
            }
            let Some(height) = self.sh_indexed_through_height() else {
                return Ok(None);
            };
            let Some(header_fk) = self.store.confirmed.get(Height(height))? else {
                if self.sh_indexed_through_height() != Some(height) {
                    continue;
                }
                std::thread::sleep(Duration::from_millis(2));
                continue;
            };
            let Some((_first, n)) = self.store.header_txs.get_range(header_fk)? else {
                return Err(StoreError::Corrupt(
                    "scripthash history upgrade height has no txs",
                ));
            };
            if n == 0 {
                return Ok(None);
            }
            return Ok(Some(HistoryAnchor { height, header_fk }));
        }
    }
}

/// Spawn the background promotion supervisor.
///
/// Runs automatically on startup (to resume schema-31 upgrades or interrupted
/// passes), after IBD finalize, after rebuild publish, and when live promotion
/// skips due to `spend_annotate_pending`. Exits promptly once `stop` is set and
/// [`Query::wake_for_stop`] is called.
pub fn spawn_sh_promote_supervisor(query: Arc<Query>, stop: Arc<AtomicBool>) -> JoinHandle<()> {
    std::thread::Builder::new()
        .name("rbtc-sh-promote".into())
        .spawn(move || sh_promote_supervisor(&query, &stop))
        .expect("spawn sh history promotion")
}

fn sh_promote_supervisor(query: &Query, stop: &AtomicBool) {
    let mut backoff = Duration::from_secs(1);
    while !stop.load(Ordering::Relaxed) {
        if !query
            .sh_promote_trigger
            .take_or_wait(stop, Duration::from_millis(250))
        {
            continue;
        }
        match query.index_sh_spends_until(stop) {
            Ok(PromoteOutcome::Complete) => backoff = Duration::from_secs(1),
            Ok(PromoteOutcome::Stopped) => {}
            Ok(PromoteOutcome::Deferred) => {
                query.sh_promote_trigger.rearm();
                query
                    .sh_promote_trigger
                    .wait_retry(stop, Duration::from_millis(100));
            }
            Err(e) => {
                rbitcoin_log::error!("scripthash history promotion failed: {e}");
                query.sh_promote_trigger.rearm();
                query.sh_promote_trigger.wait_retry(stop, backoff);
                backoff = (backoff * 2).min(Duration::from_secs(60));
            }
        }
    }
}

fn prefix_of(hash: &[u8; 32]) -> [u8; 16] {
    let mut prefix = [0u8; 16];
    prefix.copy_from_slice(&hash[..16]);
    prefix
}

struct HistoryAnchor {
    height: u32,
    header_fk: Fk,
}

enum KeyStep {
    Done,
    Retry,
    Deferred,
    Stopped,
}

enum ReservedPack {
    Stop,
    Slot(Option<ReservedUtxo>),
}

struct CollectState {
    prefix: [u8; 16],
    through_h: u32,
    pin_h: u32,
    genesis: Option<Fk>,
    marks: Vec<RowMark>,
    pack_fks: Vec<u64>,
    funded_n: u32,
    funded_sum: i64,
    spent_n: u32,
    spent_sum: i64,
    pin_funded: u32,
    pin_spent: u32,
}

impl CollectState {
    fn new(prefix: [u8; 16], through_h: u32, pin_h: u32, genesis: Option<Fk>, cap: usize) -> Self {
        Self {
            prefix,
            through_h,
            pin_h,
            genesis,
            marks: Vec::with_capacity(cap),
            pack_fks: Vec::new(),
            funded_n: 0,
            funded_sum: 0,
            spent_n: 0,
            spent_sum: 0,
            pin_funded: 0,
            pin_spent: 0,
        }
    }

    /// Whether the walk covers the create `fk` at `c_height`.
    fn collects(&self, fk: Fk, c_height: u32) -> bool {
        c_height <= self.through_h && Some(fk) != self.genesis
    }

    /// Whether `script` is the script of this key.
    fn pays_key(&self, script: &[u8]) -> bool {
        crate::scripthash::history_script_pays_script(script)
            && prefix_of(&script_hash(script)) == self.prefix
    }

    fn record_spend(
        &mut self,
        s_fk: Fk,
        s_height: u32,
        sat: i64,
        at_pin: bool,
    ) -> Result<bool, QueryError> {
        checked_history_fk(s_fk)?;
        self.spent_n = checked_inc(self.spent_n)?;
        self.spent_sum = checked_add_sat(self.spent_sum, sat)?;
        let unspent_at_pin = if s_height <= self.pin_h {
            self.pin_spent = self.pin_spent.saturating_add(1);
            false
        } else {
            at_pin
        };
        self.marks.push(RowMark {
            word: s_fk.0,
            height: s_height,
        });
        Ok(unspent_at_pin)
    }

    fn finish(mut self) -> KeyAcc {
        self.pack_fks.sort_unstable();
        self.pack_fks.dedup();
        KeyAcc::from_marks(
            self.marks,
            self.pack_fks,
            self.pin_h,
            (
                self.funded_n,
                self.funded_sum,
                self.spent_n,
                self.spent_sum,
                self.pin_funded,
                self.pin_spent,
            ),
        )
    }
}

fn checked_history_fk(fk: Fk) -> Result<(), QueryError> {
    if fk.0 == 0 || (fk.0 & PAYS_BIT) != 0 {
        return Err(StoreError::Corrupt("scripthash history fk out of range"));
    }
    Ok(())
}

fn packed_key(query: &Query, ext: &PackedExtent) -> Result<Option<[u8; 32]>, QueryError> {
    let (_tx, outs) = query.store.get_tx_meta_and_outputs(ext.last_fk)?;
    for out in &outs {
        if electrs_skips_script(&out.script) {
            continue;
        }
        let hash = script_hash(&out.script);
        if query.sh_read_latching(|| query.store.scripthash.same_packed_extent(&hash, ext))? {
            return Ok(Some(hash));
        }
    }
    Ok(None)
}

fn electrs_key_at_fk(store: &Store, key: &[u8; 32], fk: Fk) -> Result<bool, StoreError> {
    let (_tx, outs) = store.get_tx_meta_and_outputs(fk)?;
    let Some(script) = outs.iter().find_map(|out| {
        let hash = script_hash(&out.script);
        (hash[..16] == key[..16]).then_some(out.script.as_slice())
    }) else {
        return Ok(true);
    };
    Ok(electrs_skips_script(script))
}

/// The library target disables unit tests. The suite calls this to prove a
/// suffix block scan records a spend of an output created before that suffix.
#[cfg(all(debug_assertions, feature = "testutil"))]
#[doc(hidden)]
pub fn prove_history_suffix_keeps_an_earlier_spend() {
    use crate::testutil::{tiny_query_labeled, FixtureChain};

    const COIN: u64 = 50_0000_0000;
    let script_a = vec![0x51];
    let script_f = vec![0x53];
    let script_other = vec![0x55];
    let (dir, q) = tiny_query_labeled("sh-history-suffix-scan");
    let _keep = dir;

    let header0 = suffix_header(0, Fk::NULL, None);
    let genesis = suffix_tx(
        0,
        0xcb,
        vec![suffix_coinbase(0)],
        vec![OutputRecord::unspent(COIN, script_a.clone())],
    );
    q.set_genesis_coinbase_txid(genesis.tx.txid);
    let prev0 = q
        .connect_block(Height(0), &header0, &[genesis])
        .expect("genesis");

    let fund = suffix_tx(
        0,
        0xcc,
        vec![suffix_coinbase(1)],
        vec![OutputRecord::unspent(COIN, script_f.clone())],
    );
    let fund_txid = fund.tx.txid;
    let payer = suffix_tx(
        1,
        0xcc,
        vec![InputRecord {
            prev_txid: fund_txid,
            parent: rbitcoin_store::InputParent::Prevout {
                create_fk: Fk(1),
                vout: 0,
            },
            sequence: u32::MAX,
            script_sig: vec![1],
            witness: vec![],
        }],
        vec![OutputRecord::unspent(COIN, script_a.clone())],
    );
    let payer_txid = payer.tx.txid;
    let header1 = suffix_header(1, prev0, Some(header0.hash));
    let prev1 = q
        .connect_block(Height(1), &header1, &[fund, payer])
        .expect("payer");

    let spend = suffix_tx(
        2,
        0xcd,
        vec![InputRecord {
            prev_txid: payer_txid,
            parent: rbitcoin_store::InputParent::Prevout {
                create_fk: Fk(1),
                vout: 0,
            },
            sequence: u32::MAX,
            script_sig: vec![2],
            witness: vec![],
        }],
        vec![OutputRecord::unspent(COIN, script_other)],
    );
    let spend_txid = spend.tx.txid;
    let header2 = suffix_header(2, prev1, Some(header1.hash));
    q.connect_block(
        Height(2),
        &header2,
        &[
            suffix_tx(
                0,
                0xcd,
                vec![suffix_coinbase(2)],
                vec![OutputRecord::unspent(COIN, script_f)],
            ),
            spend,
        ],
    )
    .expect("spend");

    let spend_fk = q
        .store
        .get_fk_by_txid_tip(&spend_txid)
        .expect("spend fk")
        .expect("spend confirmed");
    let hash = script_hash(&script_a);
    let mut acc = KeyAcc::from_marks(Vec::new(), Vec::new(), 1, (0, 0, 0, 0, 0, 0));
    let mut cursor = (0, prev0);
    let stop = AtomicBool::new(false);
    assert!(q
        .scan_key_blocks(&hash, &mut acc, 1, 1, &stop, &mut cursor)
        .expect("prefix"));
    assert!(
        !acc.rows.iter().any(|&w| (w & !PAYS_BIT) == spend_fk.0),
        "height 1 ends before the spend"
    );
    assert_eq!(acc.spent_n, 0);
    assert!(q
        .scan_key_blocks(&hash, &mut acc, 2, 2, &stop, &mut cursor)
        .expect("suffix"));
    let spend_word = acc
        .rows
        .iter()
        .copied()
        .find(|&w| (w & !PAYS_BIT) == spend_fk.0)
        .expect("spend row present");
    assert_eq!(spend_word & PAYS_BIT, 0);
    assert_eq!(acc.spent_n, 1);
}

#[cfg(all(debug_assertions, feature = "testutil"))]
fn suffix_tx(
    i: u32,
    mark: u8,
    inputs: Vec<InputRecord>,
    outputs: Vec<OutputRecord>,
) -> crate::TxApply {
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&i.to_le_bytes());
    txid[31] = mark;
    crate::TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: inputs.len() as u32,
            output_count: outputs.len() as u32,
        },
        inputs,
        outputs,
    }
}

#[cfg(all(debug_assertions, feature = "testutil"))]
fn suffix_header(h: u32, prev: Fk, parent_hash: Option<[u8; 32]>) -> HeaderRecord {
    let mut merkle = [0u8; 32];
    merkle[0..4].copy_from_slice(&h.to_le_bytes());
    merkle[4] = 0xcd;
    let bits = rbitcoin_consensus::REGTEST_POW_BITS;
    let hash = match parent_hash {
        None => merkle,
        Some(ph) => rbitcoin_store::block_header_hash(1, &ph, &merkle, h + 1, bits, h),
    };
    HeaderRecord {
        prev_fk: prev,
        version: 1,
        timestamp: h + 1,
        bits,
        nonce: h,
        merkle_root: merkle,
        hash,
        size: 0,
        weight: 0,
    }
}

#[cfg(all(debug_assertions, feature = "testutil"))]
fn suffix_coinbase(h: u32) -> InputRecord {
    InputRecord {
        prev_txid: [0u8; 32],
        parent: rbitcoin_store::InputParent::Coinbase,
        sequence: u32::MAX,
        script_sig: vec![h as u8],
        witness: vec![],
    }
}
