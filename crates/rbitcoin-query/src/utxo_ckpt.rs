//! One checkpoint and extent-maintenance worker. Connect and queries only enqueue.
//!
//! Class A runs without the scripthash appender. Reserve and the stamp take
//! that lock. The payload write stays outside it. A miss retires the slot.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::Duration;

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_store::scripthash::UtxoInstallCkpt;

use crate::scripthash::history_script_pays_script;
use crate::{Query, QueryError};

/// Blocks a checkpoint stays behind the tip. A disconnect inside this window
/// keeps the pack.
pub(crate) const SH_UTXO_REORG_LAG: u32 = 6;
/// Minimum history rows past the checkpoint before compaction is worth doing.
pub(crate) const SH_UTXO_COMPACT_FLOOR: u32 = 256;
/// Default linked tail page count above which a `ver=3` extent is queued for
/// contiguous background repack.
pub(crate) const SH_HISTORY_REPACK_TAIL_PAGES: u32 = 64;

const UTXO_CKPT_QUEUE_CAP: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum UtxoCkptOp {
    Reseed,
    Compact,
    RepairCkptPage,
    RepackExtent,
}

enum CkptJobResult {
    Done,
    Defer,
}

enum PinCheck {
    Hold,
    Stale,
    Defer,
}

struct CompactInput {
    stamp_fk: u64,
    stamp_rows: u32,
    tail: Option<Vec<Fk>>,
    pack: Vec<Fk>,
}

struct PendingCkpt<'a> {
    fks: &'a [u64],
    ckpt_fk: u64,
    pin: u32,
    rows: u32,
    slot: Option<&'a rbitcoin_store::scripthash::ReservedUtxo>,
}

struct UtxoCkptInner {
    jobs: VecDeque<([u8; 32], UtxoCkptOp)>,
    seen: HashSet<([u8; 32], u8)>,
}

pub struct UtxoCkptQueue {
    inner: Mutex<UtxoCkptInner>,
    /// Held for one job, and across a rebuild wipe.
    exec: Mutex<()>,
    pause: AtomicBool,
}

impl Default for UtxoCkptQueue {
    fn default() -> Self {
        Self {
            inner: Mutex::new(UtxoCkptInner {
                jobs: VecDeque::new(),
                seen: HashSet::new(),
            }),
            exec: Mutex::new(()),
            pause: AtomicBool::new(false),
        }
    }
}

fn op_tag(op: UtxoCkptOp) -> u8 {
    match op {
        UtxoCkptOp::Reseed => 1,
        UtxoCkptOp::Compact => 2,
        UtxoCkptOp::RepairCkptPage => 3,
        UtxoCkptOp::RepackExtent => 4,
    }
}

impl UtxoCkptQueue {
    pub fn try_push(&self, key: &[u8; 32], op: UtxoCkptOp) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let tag = (*key, op_tag(op));
        if inner.seen.contains(&tag) || inner.jobs.len() >= UTXO_CKPT_QUEUE_CAP {
            return false;
        }
        inner.seen.insert(tag);
        inner.jobs.push_back((*key, op));
        true
    }

    pub fn reseed_queued(&self, key: &[u8; 32]) -> bool {
        self.op_queued(key, UtxoCkptOp::Reseed)
    }

    pub fn op_queued(&self, key: &[u8; 32], op: UtxoCkptOp) -> bool {
        self.inner
            .lock()
            .unwrap()
            .seen
            .contains(&(*key, op_tag(op)))
    }

    fn pop(&self) -> Option<([u8; 32], UtxoCkptOp)> {
        let mut inner = self.inner.lock().unwrap();
        let job = inner.jobs.pop_front()?;
        inner.seen.remove(&(job.0, op_tag(job.1)));
        Some(job)
    }

    /// Re-insert a just-popped deferred job at the front without dropping it
    /// even if other producers filled the queue cap in the meantime.
    fn requeue_front(&self, key: &[u8; 32], op: UtxoCkptOp) {
        let mut inner = self.inner.lock().unwrap();
        let tag = (*key, op_tag(op));
        if inner.seen.insert(tag) {
            inner.jobs.push_front((*key, op));
        }
    }

    /// Block a new job and wait until the current one returns.
    pub fn enter_rebuild(&self) -> MutexGuard<'_, ()> {
        self.pause.store(true, Ordering::Release);
        self.exec.lock().unwrap()
    }

    pub fn leave_rebuild(&self, guard: MutexGuard<'_, ()>) {
        drop(guard);
        self.pause.store(false, Ordering::Release);
    }
}

impl Query {
    /// Queue a re-seed when this `NONE` key is inside the enter band.
    /// Does not walk and does not wait.
    pub(crate) fn note_utxo_reseed(&self, key: &[u8; 32]) -> Result<(), QueryError> {
        if self
            .store
            .scripthash
            .utxo_reseed_ready(key, self.utxo_track_max())?
        {
            self.utxo_ckpt.try_push(key, UtxoCkptOp::Reseed);
        }
        Ok(())
    }

    /// Queue compaction from the header counts. Does not walk and does not wait.
    pub(crate) fn note_utxo_compact(&self, key: &[u8; 32]) -> Result<(), QueryError> {
        let Some(stats) = self.store.scripthash.history_stats(key)? else {
            return Ok(());
        };
        let stamp = self.store.scripthash.utxo_ckpt_stamp(key)?;
        if stamp.height == u32::MAX {
            return Ok(());
        }
        let live = stats.funded_txo_count.saturating_sub(stats.spent_txo_count);
        let behind = stats.tx_count.saturating_sub(stamp.rows);
        let floor = SH_UTXO_COMPACT_FLOOR;
        let needs = behind >= floor.max(live) || stamp.len > floor.max(live.saturating_mul(2));
        if needs {
            self.utxo_ckpt.try_push(key, UtxoCkptOp::Compact);
        }
        Ok(())
    }

    /// Queue a contiguous extent repack when a `ver=3` key's linked tail
    /// reaches [`Self::history_repack_tail_pages`]. Does not walk or wait.
    pub(crate) fn note_history_repack(&self, key: &[u8; 32]) -> Result<(), QueryError> {
        let thresh = self.history_repack_tail_pages();
        if thresh == 0 {
            return Ok(());
        }
        if self.store.scripthash.extent_tail_page_count(key)? >= thresh {
            self.utxo_ckpt.try_push(key, UtxoCkptOp::RepackExtent);
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn utxo_reseed_queued(&self, key: &[u8; 32]) -> bool {
        self.utxo_ckpt.reseed_queued(key)
    }

    #[doc(hidden)]
    pub fn utxo_ckpt_queued(&self, key: &[u8; 32], op: UtxoCkptOp) -> bool {
        self.utxo_ckpt.op_queued(key, op)
    }

    /// Run one queued checkpoint job. `false` when the queue is empty or a
    /// rebuild holds the worker. The Class A walk does not hold the appender.
    #[doc(hidden)]
    pub fn run_utxo_ckpt_once(&self) -> Result<bool, QueryError> {
        self.run_utxo_ckpt_once_until(&AtomicBool::new(false))
    }

    /// Like [`Self::run_utxo_ckpt_once`], passing `stop` into long Class A
    /// walks so shutdown and rebuild drain return promptly.
    #[doc(hidden)]
    pub fn run_utxo_ckpt_once_until(&self, stop: &AtomicBool) -> Result<bool, QueryError> {
        let _exec = self.utxo_ckpt.exec.lock().unwrap();
        if self.utxo_ckpt.pause.load(Ordering::Acquire) || stop.load(Ordering::Relaxed) {
            return Ok(false);
        }
        // Rebuild drains readers before it takes `exec` and the appender.
        // This guard is taken before the appender, and dropped before the
        // reclaim below, so a slab or page this job just retired can be freed.
        let Some(_reader) = self.sh_read_enter() else {
            return Ok(false);
        };
        let Some((key, op)) = self.utxo_ckpt.pop() else {
            return Ok(false);
        };
        let result = match op {
            UtxoCkptOp::Reseed => self.reseed_utxo_key(&key, stop),
            UtxoCkptOp::Compact => self.compact_utxo_key(&key, stop),
            UtxoCkptOp::RepairCkptPage => self
                .repair_ckpt_page_key(&key)
                .map(|()| CkptJobResult::Done),
            UtxoCkptOp::RepackExtent => self
                .repack_history_extent_key(&key)
                .map(|()| CkptJobResult::Done),
        };
        if matches!(result, Ok(CkptJobResult::Defer)) {
            self.utxo_ckpt.requeue_front(&key, op);
        }
        drop(_reader);
        let outcome = result?;
        self.finish_utxo_slab_retirement()?;
        Ok(matches!(outcome, CkptJobResult::Done))
    }

    fn utxo_ckpt_cancelled(&self, stop: &AtomicBool) -> bool {
        stop.load(Ordering::Relaxed) || self.utxo_ckpt.pause.load(Ordering::Acquire)
    }

    fn utxo_can_read_spends(&self, pin: u32) -> bool {
        self.spend_index_enabled() && self.store.spend_annotate_pending().is_none_or(|h| h > pin)
    }

    fn utxo_worker_pin(&self) -> Option<u32> {
        let tip = self.tip_height()?.0;
        let through = self.sh_indexed_through_height()?;
        Some(tip.saturating_sub(SH_UTXO_REORG_LAG).min(through))
    }

    /// Unspent create fks at or below `pin`, plus the history fk and row
    /// count the stamp records. No appender. Returns `Ok(None)` if cancelled.
    fn reseed_unspent_at(
        &self,
        key: &[u8; 32],
        pin: u32,
        stop: &AtomicBool,
    ) -> Result<Option<(Vec<u64>, u64, u32)>, QueryError> {
        let fks = self.sh_create_fks(key)?;
        let heights = self.store.tx_height_get_batch(&fks)?;
        let mut kept = Vec::new();
        let mut ckpt_fk = 0u64;
        let mut rows = 0u32;
        for (i, (fk, height)) in fks.iter().zip(heights).enumerate() {
            if i & 63 == 0 && self.utxo_ckpt_cancelled(stop) {
                return Ok(None);
            }
            let Some(height) = height else {
                continue;
            };
            if height > pin {
                break;
            }
            rows = rows.saturating_add(1);
            ckpt_fk = fk.0;
            if !self.output_unspent_for_key(key, *fk, pin)? {
                continue;
            }
            kept.push(fk.0);
        }
        Ok(Some((kept, ckpt_fk, rows)))
    }

    pub(crate) fn output_unspent_for_key(
        &self,
        key: &[u8; 32],
        fk: Fk,
        pin: u32,
    ) -> Result<bool, QueryError> {
        let (_tx, outputs) = self.store.get_tx_meta_and_outputs(fk)?;
        for (vout, output) in outputs.iter().enumerate() {
            if rbitcoin_store::script_hash(&output.script) != *key
                || !history_script_pays_script(&output.script)
            {
                continue;
            }
            let vout = u32::try_from(vout).unwrap_or(u32::MAX);
            let spent =
                self.store
                    .has_confirmed_strong_spender_create_at(fk, vout, None, Some(pin))?;
            if !spent {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn reseed_utxo_key(
        &self,
        key: &[u8; 32],
        stop: &AtomicBool,
    ) -> Result<CkptJobResult, QueryError> {
        let gen = self.disconnect_gen.load(Ordering::Acquire);
        let Some(pin) = self.utxo_worker_pin() else {
            return Ok(CkptJobResult::Done);
        };
        if !self.utxo_can_read_spends(pin) {
            return Ok(CkptJobResult::Defer);
        }
        let before = self
            .header_at_height(Height(pin))?
            .map(|(_, header)| header.hash);
        let Some((fks, ckpt_fk, rows)) = self.reseed_unspent_at(key, pin, stop)? else {
            return Ok(CkptJobResult::Defer);
        };
        let slot = {
            let _appender = self.sh.appender.lock().unwrap();
            match self.reseed_pin_holds(key, pin, gen, before)? {
                PinCheck::Hold => self.reserve_pack_or_degrade(key, &fks)?,
                PinCheck::Defer => return Ok(CkptJobResult::Defer),
                PinCheck::Stale => return Ok(CkptJobResult::Done),
            }
        };
        if let Some(slot) = &slot {
            self.write_pack_or_degrade(key, slot, &fks)?;
        }
        let outcome = {
            let _appender = self.sh.appender.lock().unwrap();
            let check = self.recheck_pin_check(
                key,
                slot.as_ref(),
                self.reseed_pin_holds(key, pin, gen, before),
            )?;
            let keep = matches!(check, PinCheck::Hold);
            self.finish_reserved_pack(
                key,
                PendingCkpt {
                    fks: &fks,
                    ckpt_fk,
                    pin,
                    rows,
                    slot: slot.as_ref(),
                },
                keep,
            )?;
            if matches!(check, PinCheck::Defer) {
                CkptJobResult::Defer
            } else {
                CkptJobResult::Done
            }
        };
        Ok(outcome)
    }

    /// Stamp a reserved pack. The caller holds `sh.appender`. The page walk
    /// finishes before the sequence goes odd.
    fn stamp_reserved_utxo(
        &self,
        key: &[u8; 32],
        fks: &[u64],
        ckpt_fk: u64,
        height: u32,
        rows: u32,
        slot: Option<&rbitcoin_store::scripthash::ReservedUtxo>,
    ) -> Result<(), QueryError> {
        let page = self.utxo_page_for_publish(key, ckpt_fk, height)?;
        let ckpt = rbitcoin_store::scripthash::utxo_install_ckpt(slot, fks, ckpt_fk, height, rows)?;
        let _seq = self.enter_sh_publish();
        self.store
            .scripthash
            .publish_reserved_utxo(key, &ckpt, page)?;
        Ok(())
    }

    /// Page word for a stamp. `0` when the checkpoint is `NONE` or the fk is
    /// on the last page. Called under the appender and before the sequence
    /// bracket.
    fn utxo_page_for_publish(
        &self,
        key: &[u8; 32],
        ckpt_fk: u64,
        height: u32,
    ) -> Result<u64, QueryError> {
        if height == u32::MAX {
            return Ok(0);
        }
        Ok(self
            .store
            .scripthash
            .utxo_page_word_for_fk(key, ckpt_fk)?
            .unwrap_or(0))
    }

    /// Lag pin, or the watermark when the rows after `tip - 6` exceed `max(K, U)`.
    fn compact_cutoff(&self, key: &[u8; 32]) -> Result<Option<u32>, QueryError> {
        let Some(tip) = self.tip_height() else {
            return Ok(None);
        };
        let Some(through) = self.sh_indexed_through_height() else {
            return Ok(None);
        };
        let tip = tip.0;
        let lag_edge = tip.saturating_sub(SH_UTXO_REORG_LAG);
        let Some(stats) = self.store.scripthash.history_stats(key)? else {
            return Ok(None);
        };
        let live = stats.funded_txo_count.saturating_sub(stats.spent_txo_count);
        let bound = SH_UTXO_COMPACT_FLOOR.max(live);
        if self.rows_above_lag(key, lag_edge, bound)? > bound {
            return Ok(Some(tip.min(through)));
        }
        Ok(Some(lag_edge.min(through)))
    }

    /// Rows with height above `lag_edge`. A checkpoint at or below that height
    /// counts the tail from `ckpt_page` instead of the whole list.
    fn rows_above_lag(&self, key: &[u8; 32], lag_edge: u32, bound: u32) -> Result<u32, QueryError> {
        let stamp = self.store.scripthash.utxo_ckpt_stamp(key)?;
        if stamp.height != u32::MAX && stamp.height <= lag_edge {
            if let Some(tail) = self
                .store
                .scripthash
                .utxo_tail_fks(key, stamp.fk, stamp.page)?
            {
                let n = u32::try_from(tail.fks.len()).unwrap_or(u32::MAX);
                if n <= bound {
                    return Ok(n);
                }
                let heights = self.store.tx_height_get_batch(&tail.fks)?;
                let mut above = 0u32;
                for found in heights.into_iter().flatten() {
                    if found > lag_edge {
                        above = above.saturating_add(1);
                    }
                }
                return Ok(above);
            }
        }
        self.history_rows_above(key, lag_edge)
    }

    fn history_rows_above(&self, key: &[u8; 32], height: u32) -> Result<u32, QueryError> {
        let fks = self.sh_create_fks(key)?;
        let heights = self.store.tx_height_get_batch(&fks)?;
        let mut n = 0u32;
        for found in heights.into_iter().flatten() {
            if found > height {
                n = n.saturating_add(1);
            }
        }
        Ok(n)
    }

    /// Pack plus the tail through `pin`, filtered by Class A. No appender.
    /// `tail` and `pack` were copied from one stable header.
    fn compact_candidates(
        &self,
        key: &[u8; 32],
        input: CompactInput,
        pin: u32,
        stop: &AtomicBool,
    ) -> Result<Option<(Vec<u64>, u64, u32)>, QueryError> {
        let Some(tail) = input.tail else {
            return self.reseed_unspent_at(key, pin, stop);
        };
        let mut kept = Vec::new();
        for (i, fk) in input.pack.into_iter().enumerate() {
            if i & 63 == 0 && self.utxo_ckpt_cancelled(stop) {
                return Ok(None);
            }
            if fk.0 > input.stamp_fk {
                continue;
            }
            if self.output_unspent_for_key(key, fk, pin)? {
                kept.push(fk.0);
            }
        }
        let mut ckpt_fk = input.stamp_fk;
        let mut rows = input.stamp_rows;
        let heights = self.store.tx_height_get_batch(&tail)?;
        for (i, (fk, height)) in tail.iter().zip(heights).enumerate() {
            if i & 63 == 0 && self.utxo_ckpt_cancelled(stop) {
                return Ok(None);
            }
            let Some(height) = height else {
                continue;
            };
            if height > pin {
                break;
            }
            rows = rows.saturating_add(1);
            ckpt_fk = fk.0;
            if self.output_unspent_for_key(key, *fk, pin)? {
                kept.push(fk.0);
            }
        }
        kept.sort_unstable();
        kept.dedup();
        Ok(Some((kept, ckpt_fk, rows)))
    }

    fn compact_utxo_key(
        &self,
        key: &[u8; 32],
        stop: &AtomicBool,
    ) -> Result<CkptJobResult, QueryError> {
        let gen = self.disconnect_gen.load(Ordering::Acquire);
        let tip = self.tip_height();
        let tip_hash = match tip {
            Some(height) => self
                .header_at_height(height)?
                .map(|(_, header)| header.hash),
            None => None,
        };
        let Some(pin) = self.compact_cutoff(key)? else {
            return Ok(CkptJobResult::Done);
        };
        if !self.utxo_can_read_spends(pin) {
            return Ok(CkptJobResult::Defer);
        }
        let copied = self.read_stable_sh_publish(|q| {
            let stamp = q.store.scripthash.utxo_ckpt_stamp(key)?;
            if stamp.height == u32::MAX || pin <= stamp.height {
                return Ok(None);
            }
            let (tail, stale_page) = match q
                .store
                .scripthash
                .utxo_tail_fks(key, stamp.fk, stamp.page)?
            {
                Some(read) => (Some(read.fks), read.stale_page),
                None => (None, true),
            };
            Ok(Some((stamp, tail, stale_page)))
        })?;
        let Some((stamp, tail, stale_page)) = copied else {
            return Ok(CkptJobResult::Done);
        };
        if stale_page {
            self.utxo_ckpt.try_push(key, UtxoCkptOp::RepairCkptPage);
        }
        let before = if tip.is_some_and(|height| height.0 == pin) {
            tip_hash
        } else {
            self.header_at_height(Height(pin))?
                .map(|(_, header)| header.hash)
        };
        let pack = self
            .store
            .scripthash
            .read_utxo_pack_word(key, stamp.pack8, stamp.len)?;
        let Some((fks, ckpt_fk, rows)) = self.compact_candidates(
            key,
            CompactInput {
                stamp_fk: stamp.fk,
                stamp_rows: stamp.rows,
                tail,
                pack,
            },
            pin,
            stop,
        )?
        else {
            return Ok(CkptJobResult::Defer);
        };
        let slot = {
            let _appender = self.sh.appender.lock().unwrap();
            match self.compact_pin_holds(key, pin, gen, before)? {
                PinCheck::Hold => self.reserve_pack_or_degrade(key, &fks)?,
                PinCheck::Defer => return Ok(CkptJobResult::Defer),
                PinCheck::Stale => return Ok(CkptJobResult::Done),
            }
        };
        if let Some(slot) = &slot {
            self.write_pack_or_degrade(key, slot, &fks)?;
        }
        let outcome = {
            let _appender = self.sh.appender.lock().unwrap();
            let check = self.recheck_pin_check(
                key,
                slot.as_ref(),
                self.compact_pin_holds(key, pin, gen, before),
            )?;
            let keep = matches!(check, PinCheck::Hold);
            self.finish_reserved_pack(
                key,
                PendingCkpt {
                    fks: &fks,
                    ckpt_fk,
                    pin,
                    rows,
                    slot: slot.as_ref(),
                },
                keep,
            )?;
            if matches!(check, PinCheck::Defer) {
                CkptJobResult::Defer
            } else {
                CkptJobResult::Done
            }
        };
        Ok(outcome)
    }

    /// Point `ckpt_page` at the page that holds `ckpt_fk`. Writes no pack bytes.
    fn repair_ckpt_page_key(&self, key: &[u8; 32]) -> Result<(), QueryError> {
        let stamp = self.store.scripthash.utxo_ckpt_stamp(key)?;
        if stamp.height == u32::MAX {
            return Ok(());
        }
        let gen = self.disconnect_gen.load(Ordering::Acquire);
        let _appender = self.sh.appender.lock().unwrap();
        if self.sh_degraded() || self.disconnect_gen.load(Ordering::Acquire) != gen {
            return Ok(());
        }
        let now = self.store.scripthash.utxo_ckpt_stamp(key)?;
        if now.fk != stamp.fk || now.height == u32::MAX {
            return Ok(());
        }
        let Some(page) = self.store.scripthash.utxo_page_word_for_fk(key, now.fk)? else {
            return Ok(());
        };
        if now.page == page {
            return Ok(());
        }
        let _seq = self.enter_sh_publish();
        self.store.scripthash.set_utxo_ckpt_page(key, page)?;
        Ok(())
    }

    /// Rewrite a `ver=3` history extent contiguously when its linked tail
    /// reaches [`Self::history_repack_tail_pages`], preserving any existing
    /// checkpoint pack while updating `utxo_ckpt_page` under `publish_seq`.
    fn repack_history_extent_key(&self, key: &[u8; 32]) -> Result<(), QueryError> {
        let gen = self.disconnect_gen.load(Ordering::Acquire);
        let thresh = self.history_repack_tail_pages();
        if thresh == 0 {
            return Ok(());
        }
        let snap = self.read_stable_sh_publish(|q| {
            let Some(stats) = q.store.scripthash.history_stats(key)? else {
                return Ok(None);
            };
            if q.store.scripthash.extent_tail_page_count(key)? < thresh {
                return Ok(None);
            }
            let stamp = q.store.scripthash.utxo_ckpt_stamp(key)?;
            let rows = q.store.scripthash.create_fks(key)?;
            let creates = if stats.funded_txo_count == 0 {
                0
            } else {
                q.store.scripthash.create_count(key)?
            };
            let indexed = q.sh_indexed_through_height();
            Ok(Some((stats, stamp, rows, creates, indexed)))
        })?;
        let Some((stats, stamp, rows, creates, indexed)) = snap else {
            return Ok(());
        };
        let _appender = self.sh.appender.lock().unwrap();
        if self.sh_degraded()
            || self.disconnect_gen.load(Ordering::Acquire) != gen
            || self.sh_indexed_through_height() != indexed
        {
            return Ok(());
        }
        if self.store.scripthash.history_stats(key)? != Some(stats)
            || self.store.scripthash.utxo_ckpt_stamp(key)? != stamp
            || self.store.scripthash.extent_tail_page_count(key)? < thresh
        {
            return Ok(());
        }
        let ckpt = (stamp.height != u32::MAX).then_some(UtxoInstallCkpt {
            pack8: stamp.pack8,
            ckpt_fk: stamp.fk,
            ckpt_height: stamp.height,
            ckpt_rows: stamp.rows,
            ckpt_len: stamp.len,
        });
        if let Err(e) = self.store.scripthash.install_history_around(
            key,
            &rows,
            creates,
            &stats,
            ckpt.as_ref(),
            &mut |publish| {
                let _seq = self.enter_sh_publish();
                publish()
            },
        ) {
            self.mark_sh_degraded(&format!("scripthash history repack: {e}"));
            return Err(e);
        }
        Ok(())
    }

    /// Tag and free retired slabs. The caller already holds `sh.appender`.
    pub(crate) fn retire_utxo_slabs_locked(&self) -> Result<(), QueryError> {
        self.pin_retired_epoch();
        self.store
            .scripthash
            .reclaim_retired_utxo(|tag| self.sh_epochs_through_empty(tag))?;
        Ok(())
    }

    /// Tag slabs the last publish stopped naming, then free those whose
    /// reader epoch is empty. Does not wait on a guard. Takes the appender so
    /// a wipe cannot reset the freelist under this free. A free that fails
    /// marks the index degraded before the lock drops, so the next start
    /// rebuilds instead of refusing a dirty file.
    #[doc(hidden)]
    pub fn finish_utxo_slab_retirement(&self) -> Result<(), QueryError> {
        let _appender = self.sh.appender.lock().unwrap();
        if let Err(e) = self.retire_utxo_slabs_locked() {
            self.mark_sh_degraded(&format!("scripthash utxo reclaim: {e}"));
            return Err(e);
        }
        Ok(())
    }

    /// The pin header is still the one copied before the unspent walk, and
    /// the history watermark covers that pin.
    fn reseed_pin_holds(
        &self,
        key: &[u8; 32],
        pin: u32,
        gen: u64,
        before: Option<[u8; 32]>,
    ) -> Result<PinCheck, QueryError> {
        if self.sh_degraded() || self.disconnect_gen.load(Ordering::Acquire) != gen {
            return Ok(PinCheck::Stale);
        }
        if !self.utxo_can_read_spends(pin) {
            return Ok(PinCheck::Defer);
        }
        if before.is_none() {
            return Ok(PinCheck::Stale);
        }
        let after = self
            .header_at_height(Height(pin))?
            .map(|(_, header)| header.hash);
        if before != after {
            return Ok(PinCheck::Stale);
        }
        let Some(through) = self.sh_indexed_through_height() else {
            return Ok(PinCheck::Stale);
        };
        if through < pin {
            return Ok(PinCheck::Stale);
        }
        Ok(
            if self
                .store
                .scripthash
                .utxo_reseed_ready(key, self.utxo_track_max())?
            {
                PinCheck::Hold
            } else {
                PinCheck::Stale
            },
        )
    }

    /// The pin header is unchanged and the key still wants a pack.
    fn compact_pin_holds(
        &self,
        key: &[u8; 32],
        pin: u32,
        gen: u64,
        before: Option<[u8; 32]>,
    ) -> Result<PinCheck, QueryError> {
        if self.sh_degraded() || self.disconnect_gen.load(Ordering::Acquire) != gen {
            return Ok(PinCheck::Stale);
        }
        if !self.utxo_can_read_spends(pin) {
            return Ok(PinCheck::Defer);
        }
        let after = self
            .header_at_height(Height(pin))?
            .map(|(_, header)| header.hash);
        if before != after {
            return Ok(PinCheck::Stale);
        }
        let Some(stats) = self.store.scripthash.history_stats(key)? else {
            return Ok(PinCheck::Stale);
        };
        let live = stats.funded_txo_count.saturating_sub(stats.spent_txo_count);
        if !rbitcoin_store::scripthash::utxo_track_keeps_pack(
            true,
            live,
            stats.tx_count,
            self.utxo_track_max(),
        ) {
            return Ok(PinCheck::Stale);
        }
        Ok(if pin > self.store.scripthash.utxo_ckpt_height(key)? {
            PinCheck::Hold
        } else {
            PinCheck::Stale
        })
    }

    fn reserve_pack_or_degrade(
        &self,
        key: &[u8; 32],
        fks: &[u64],
    ) -> Result<Option<rbitcoin_store::scripthash::ReservedUtxo>, QueryError> {
        match self.store.scripthash.reserve_utxo_pack(key, fks) {
            Ok(slot) => Ok(slot),
            Err(e) => {
                self.mark_sh_degraded(&format!("scripthash utxo reserve: {e}"));
                Err(e)
            }
        }
    }

    fn write_pack_or_degrade(
        &self,
        key: &[u8; 32],
        slot: &rbitcoin_store::scripthash::ReservedUtxo,
        fks: &[u64],
    ) -> Result<(), QueryError> {
        if let Err(e) = self.store.scripthash.write_reserved_utxo(key, slot, fks) {
            let _appender = self.sh.appender.lock().unwrap();
            self.degrade_reserved_utxo(key, Some(slot), &format!("scripthash utxo write: {e}"))?;
            return Err(e);
        }
        Ok(())
    }

    /// `still` ran under the appender the caller is holding.
    fn recheck_pin_check(
        &self,
        key: &[u8; 32],
        slot: Option<&rbitcoin_store::scripthash::ReservedUtxo>,
        still: Result<PinCheck, QueryError>,
    ) -> Result<PinCheck, QueryError> {
        match still {
            Ok(check) => Ok(check),
            Err(e) => {
                self.degrade_reserved_utxo(key, slot, &format!("scripthash utxo recheck: {e}"))?;
                Err(e)
            }
        }
    }

    /// Stamp or drop the reserve. The caller holds `sh.appender`. A stamp
    /// error leaves the named slab in place.
    fn finish_reserved_pack(
        &self,
        key: &[u8; 32],
        ckpt: PendingCkpt<'_>,
        keep: bool,
    ) -> Result<(), QueryError> {
        if !keep {
            return self.abandon_pack_or_degrade(key, ckpt.slot);
        }
        if let Err(e) =
            self.stamp_reserved_utxo(key, ckpt.fks, ckpt.ckpt_fk, ckpt.pin, ckpt.rows, ckpt.slot)
        {
            self.mark_sh_degraded(&format!("scripthash utxo stamp: {e}"));
            return Err(e);
        }
        Ok(())
    }

    fn abandon_pack_or_degrade(
        &self,
        key: &[u8; 32],
        slot: Option<&rbitcoin_store::scripthash::ReservedUtxo>,
    ) -> Result<(), QueryError> {
        let Some(slot) = slot else {
            return Ok(());
        };
        if let Err(e) = self.store.scripthash.abandon_reserved_utxo(key, slot) {
            self.mark_sh_degraded(&format!("scripthash utxo abandon: {e}"));
            return Err(e);
        }
        Ok(())
    }

    /// Drop a reserve that will not be stamped and mark the index degraded.
    /// The caller holds `sh.appender`.
    fn degrade_reserved_utxo(
        &self,
        key: &[u8; 32],
        slot: Option<&rbitcoin_store::scripthash::ReservedUtxo>,
        why: &str,
    ) -> Result<(), QueryError> {
        if let Some(slot) = slot {
            if let Err(abandon) = self.store.scripthash.abandon_reserved_utxo(key, slot) {
                self.mark_sh_degraded(&format!("{why}; abandon: {abandon}"));
                return Err(abandon);
            }
        }
        self.mark_sh_degraded(why);
        Ok(())
    }
}

/// Background drain. Stops when `stop` is set, between jobs.
pub fn utxo_ckpt_worker(query: &Query, stop: &AtomicBool) {
    while !stop.load(Ordering::Relaxed) {
        match query.run_utxo_ckpt_once_until(stop) {
            Ok(true) => {}
            Ok(false) => std::thread::sleep(Duration::from_millis(50)),
            Err(e) => {
                rbitcoin_log::warn!("scripthash utxo checkpoint: {e}");
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

/// Spawn [`utxo_ckpt_worker`]. The caller joins the handle at shutdown.
pub fn spawn_utxo_ckpt_worker(
    query: std::sync::Arc<Query>,
    stop: std::sync::Arc<AtomicBool>,
) -> JoinHandle<()> {
    std::thread::Builder::new()
        .name("rbtc-sh-utxo".into())
        .spawn(move || utxo_ckpt_worker(&query, &stop))
        .expect("spawn sh utxo checkpoint")
}
