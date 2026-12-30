//! Index modes: Direct (IBD live heads/spends) and Tip (steady-state).
//!
//! Spentness truth for both: durable confirmed-strong spend annotations.
//! SH: Direct defers until post-IBD Class A collect; Tip write-behind if a
//! durable head already exists.

use super::*;
use std::sync::atomic::Ordering;

/// Index / spentness mode.
///
/// | Mode | Durable `tx.head` | Durable spends | SH |
/// |------|-------------------|----------------|-----|
/// | [`Direct`](IndexMode::Direct) | archive live | confirm batch after Class C | Class A collect → unsorted shards → seal at tip |
/// | [`Tip`](IndexMode::Tip) | live | confirm batch after Class C | durable write-through after bulk |
///
/// Open defaults to `Tip` until the node calls [`Query::enter_direct_index_mode`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum IndexMode {
    /// IBD: archive writes `tx.head`; confirm batch-writes spend annotations.
    Direct = 1,
    /// Steady-state / Electrum: durable points + `tx.head` (+ SH materialized).
    Tip = 2,
}

impl IndexMode {
    pub fn is_direct(self) -> bool {
        matches!(self, Self::Direct)
    }
    pub fn is_tip(self) -> bool {
        matches!(self, Self::Tip)
    }

    /// Confirm enqueues SH write-behind in Tip when `--shindex` is on.
    pub fn enqueues_sh_writebehind(self, sh_index: bool) -> bool {
        sh_index && self.is_tip()
    }
    #[doc(hidden)]
    pub fn from_u8(v: u8) -> Result<Self, StoreError> {
        match v {
            1 => Ok(Self::Direct),
            2 => Ok(Self::Tip),
            _ => Err(StoreError::Corrupt("index mode byte")),
        }
    }
}

impl Query {
    /// Current index / spentness mode ([`IndexMode`]).
    ///
    /// The in-memory cell is only Direct (`1`) or Tip (`2`). Any other byte is corrupt.
    #[inline]
    pub fn index_mode(&self) -> Result<IndexMode, QueryError> {
        IndexMode::from_u8(self.index_mode_cell.load(Ordering::SeqCst))
    }

    #[doc(hidden)]
    pub fn set_index_mode(&self, mode: IndexMode) {
        self.index_mode_cell.store(mode as u8, Ordering::SeqCst);
    }

    /// Whether Class C builds scripthash (runs in Direct; durable write-through in Tip).
    ///
    /// Operator `--shindex` / conf `shindex=1`. Library default is **on** so unit
    /// tests that call [`Self::enter_direct_index_mode`] keep SH. The node sets
    /// this **off** when shindex is disabled before Direct enter.
    #[inline]
    pub fn sh_index_enabled(&self) -> bool {
        self.sh_index_enabled.load(Ordering::SeqCst)
    }

    /// Confirm SH write-behind enqueue: Tip + shindex on.
    /// False while the index is degraded: SH work is deferred.
    #[inline]
    pub fn enqueues_sh_writebehind(&self) -> bool {
        !self.sh_degraded() && self.sh_writebehind_wanted()
    }

    /// Tip + shindex on, ignoring a degraded index. The appender thread is
    /// started on this so a rebuild has an appender to hand back to.
    pub fn sh_writebehind_wanted(&self) -> bool {
        self.index_mode()
            .expect("index mode cell")
            .enqueues_sh_writebehind(self.sh_index_enabled())
    }

    /// Enable or disable scripthash indexing for subsequent Class C / tip work.
    pub fn set_sh_index_enabled(&self, on: bool) {
        self.sh_index_enabled.store(on, Ordering::SeqCst);
    }

    /// Tip SH finalize wipes the durable head and recollects all of Class A
    /// (the node's `RBITCOIN_SH_FORCE_REBUILD`). Off by default.
    pub fn set_sh_force_rebuild(&self, on: bool) {
        self.sh_force_rebuild.store(on, Ordering::SeqCst);
    }

    /// The operator flag, or a torn slab the write-behind apply found.
    pub fn sh_force_rebuild(&self) -> bool {
        self.sh_force_rebuild.load(Ordering::SeqCst)
            || rbitcoin_store::scripthash::sh_rebuild_marked(self.store.path())
    }

    /// Enter **direct** IBD with scripthash indexing **on** (library / test default).
    ///
    /// Prefer [`Self::enter_direct_index_mode_sh`] when the operator knobs `shindex`.
    pub fn enter_direct_index_mode(&self) -> Result<(), QueryError> {
        self.enter_direct_index_mode_sh(true)
    }

    /// Enter **direct** IBD: durable `tx.head` on archive, spend annotations on
    /// confirm (batch). Confirm does **not** enqueue SH runs or write the durable
    /// head — unsorted Class A collect + pack is tip finalize / `--shindex` only.
    ///
    /// Best-effort removes leftover `ibd_utxo.map` / point+tx run dirs from old
    /// Catchup datadirs. When the durable SH head already covers tip creates
    /// (`include_hwm` / SEAL), SEAL is raised to HWM so restart does not re-scan.
    pub fn enter_direct_index_mode_sh(&self, shindex: bool) -> Result<(), QueryError> {
        self.set_sh_index_enabled(shindex);
        self.set_index_mode(IndexMode::Direct);
        self.set_spend_index(true);
        self.set_tx_index(true);
        self.drop_legacy_catchup_artifacts()?;
        if !shindex {
            rbitcoin_log::info!(
                "ibd: IndexMode::Direct without scripthash index (shindex off; no SH runs)"
            );
            return Ok(());
        }
        rbitcoin_log::info!("ibd: IndexMode::Direct (shindex on; SH collect only at tip finalize)");
        let _ = self.sync_sh_seal_from_include_hwm();
        Ok(())
    }

    /// Flip durable index flags on for tip-follow (after SH bulk when shindex on).
    ///
    /// Does **not** require scripthash readiness — tip follow and mempool relay
    /// use Class A + spends only.
    pub fn enter_tip_index_mode(&self) {
        self.set_index_mode(IndexMode::Tip);
        self.set_spend_index(true);
        self.set_tx_index(true);
    }

    /// True when a durable SH head already exists — catch-up / restart must
    /// **write-behind** (same as tip follow), never Class A catalog recollect or WarmOnly.
    ///
    /// Residual `scripthash.runs` next to a live head are leftover (cancelled
    /// WarmOnly / crash); they are discarded, not merged.
    pub fn sh_use_writebehind(&self) -> bool {
        self.sh_index_enabled() && self.store.scripthash.has_durable_index()
    }

    /// True when durable SH already covers the confirmed tip (safe to stay in
    /// Tip mode on restart — no Direct recollect / bulk materialize).
    ///
    /// Requires a non-empty durable head, no residual on-disk runs, and
    /// `include_hwm`/SEAL **≥** the confirmed chain's max create fk (strict; not
    /// memtable lag). Comparing against the connected fence rather than
    /// `settled_count` keeps reconnected archived blocks tip-ready once indexed,
    /// even when disconnected forks remain higher in Class A.
    pub fn sh_is_tip_ready(&self) -> bool {
        !self.sh_degraded()
            && !self.sh_degraded_marker_present()
            && !rbitcoin_store::scripthash::sh_rebuild_marked(self.store.path())
            && !matches!(
                rbitcoin_store::sh_v3_upgrade_needed(self.store.path()),
                Ok(true) | Err(_)
            )
            && self.sh_covers_tip()
    }

    /// [`Self::sh_is_tip_ready`] without the degraded gate. The rebuild's own
    /// materialize / backfill loops ask this one.
    #[doc(hidden)]
    pub fn sh_covers_tip(&self) -> bool {
        self.sample_sh_coverage().covers
    }

    fn sample_sh_coverage(&self) -> ShCoverage {
        use crate::sh_builder::durable_sh_inclusion_floor;

        let durable = self.store.scripthash.has_durable_index();
        let no_runs = self.sh_run.on_disk_run_count() == 0;
        self.sh_run.refresh_seal();
        let seal = self.sh_run.sealed_max_create_fk();
        let hwm = self.store.scripthash.include_hwm();
        let tip_max = self.store.fence_max_connected_fk();
        let settled = self.store.txs.settled_count();
        let count = self.store.txs.count();
        let target = if self.store.scripthash.utxo_side_exists() {
            settled.min(tip_max)
        } else {
            settled
        };
        let floor = durable_sh_inclusion_floor(hwm, seal);
        let covers =
            durable && no_runs && hwm.max(seal) <= count && tip_max > 0 && floor >= tip_max;
        ShCoverage {
            durable,
            hwm,
            target,
            covers,
        }
    }

    /// Sync SEAL up to durable `include_hwm` when the head is ahead of the run
    /// catalog watermark (tip-follow without Direct). Idempotent.
    pub fn sync_sh_seal_from_include_hwm(&self) -> Result<(), QueryError> {
        let _appender = self.sh.appender.lock().unwrap();
        self.sync_sh_seal_from_include_hwm_locked()
    }

    pub(crate) fn sync_sh_seal_from_include_hwm_locked(&self) -> Result<(), QueryError> {
        self.sh_run.refresh_seal();
        let seal = self.sh_run.sealed_max_create_fk();
        let include_hwm = self.store.scripthash.include_hwm();
        if include_hwm > seal {
            self.sh_run.publish_seal_watermark(include_hwm)?;
        }
        Ok(())
    }

    /// Remove leftover Catchup artifacts (light UTXO map, point/tx run dirs).
    #[doc(hidden)]
    pub fn drop_legacy_catchup_artifacts(&self) -> Result<(), QueryError> {
        let path = self.store.path().join("ibd_utxo.map");
        if path.exists() {
            std::fs::remove_file(&path).map_err(|e| StoreError::io(&path, e))?;
            rbitcoin_log::info!(
                "store: removed leftover light UTXO map {} (direct index mode)",
                path.display()
            );
        }
        for name in ["point.runs", "tx.runs"] {
            let dir = self.store.path().join(name);
            if dir.is_dir() {
                match std::fs::remove_dir_all(&dir) {
                    Ok(()) => rbitcoin_log::info!(
                        "store: removed leftover catch-up run dir {}",
                        dir.display()
                    ),
                    Err(e) => rbitcoin_log::warn!(
                        "store: could not remove leftover run dir {}: {e}",
                        dir.display()
                    ),
                }
            }
        }
        Ok(())
    }

    /// Delete a pack-complete head that has neither an include mark nor a
    /// SEAL, or any head or unfinished collect whose marks name creates the
    /// archive does not hold, so the next materialize scans Class A.
    ///
    /// Append only adds creates past each key's tail. Replaying every height
    /// from 0 cannot fill a hole under a later append, and on a long chain it
    /// is the slow path. A SEAL still names the prefix when the mark file is
    /// missing. A mark past the create count comes from an older binary that
    /// named creates no block range committed, which open then cut: their
    /// postings would attach to the creates that take those numbers, and a
    /// resumed collect would skip them. Start runs this before any append
    /// reuses a cut number, so that case goes with `--sh-index` off too: once
    /// a later run has reused the numbers, nothing shows it any more. An index
    /// that lacks only its marks stays in place with the flag off.
    pub fn discard_unproven_scripthash_head(&self) -> Result<(), QueryError> {
        let count = self.store.txs.count();
        let unsorted = rbitcoin_store::unsorted_shard_dir(self.store.path());
        let collected = rbitcoin_store::unsorted_marks_last_fk(
            &unsorted,
            self.store.scripthash.head_shard_count(),
        );
        let durable = self.store.scripthash.has_durable_index();
        self.sh_run.refresh_seal();
        let include_hwm = self.store.scripthash.include_hwm();
        let seal = self.sh_run.sealed_max_create_fk();
        let floor = crate::sh_builder::durable_sh_inclusion_floor(include_hwm, seal);
        let named = include_hwm.max(seal).max(collected);
        if named > count {
            rbitcoin_log::warn!(
                "scripthash index names creates through {named} but the archive \
                 holds {count}; deleting it so tip entry can materialize from Class A"
            );
        } else if !self.sh_index_enabled() || !durable || count == 0 || floor > 0 {
            return Ok(());
        } else {
            rbitcoin_log::warn!(
                "scripthash head has no include mark and no SEAL; deleting it so \
                 tip entry can materialize from Class A"
            );
        }
        rbitcoin_store::clear_unsorted_shard_dir(&unsorted);
        self.sh_run.prepare_force_full_rebuild(&self.store)?;
        self.set_sh_indexed_through_height(None);
        self.sh.applied_max_fk.store(0, Ordering::Release);
        self.sh.pending.lock().unwrap().clear();
        *self.sh.applying.lock().unwrap() = None;
        self.sh.ram_head.lock().unwrap().clear();
        Ok(())
    }

    /// Cold bulk-load durable scripthash tables (tip entry).
    ///
    /// Direct IBD defers SH. Tip: two Class A scans (identity-map keys, then
    /// fuse-hit postings) into `scripthash.unsorted`, then pack and seal.
    ///
    /// **[`Self::set_sh_force_rebuild`]:** wipe SH head/runs/SEAL/HWM, then
    /// full unsorted Class A collect + pack (not a catch-up tail).
    pub fn finalize_sh_runs(&self) -> Result<u64, QueryError> {
        self.finalize_sh_runs_cancellable(None)
    }

    /// Like [`Self::finalize_sh_runs`] with cooperative cancel (SIGINT keeps sealed shards).
    pub fn finalize_sh_runs_cancellable(
        &self,
        cancel: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<u64, QueryError> {
        self.finalize_sh_runs_observed(cancel, |_| {})
    }

    /// Like [`Self::finalize_sh_runs_cancellable`], invoking `on_ready` right
    /// after a tail backfill pass reports tip-ready.
    #[doc(hidden)]
    pub fn finalize_sh_runs_observed(
        &self,
        cancel: Option<&std::sync::atomic::AtomicBool>,
        mut on_ready: impl FnMut(&Self),
    ) -> Result<u64, QueryError> {
        let n = self.finalize_sh_runs_inner(cancel, &mut on_ready)?;
        // The index is built. A marker that cannot be settled stays, and the
        // next open wipes a healthy head, which is safe.
        if let Err(e) = self.settle_sh_marker_after_finalize() {
            rbitcoin_log::warn!("scripthash degraded marker kept: {e}");
        }
        Ok(n)
    }

    fn finalize_sh_runs_inner(
        &self,
        cancel: Option<&std::sync::atomic::AtomicBool>,
        on_ready: &mut dyn FnMut(&Self),
    ) -> Result<u64, QueryError> {
        self.discard_unproven_scripthash_head()?;
        if !self.sh_force_rebuild() && self.sh_use_writebehind() {
            if self.store.scripthash.unsealed_main_shards().is_empty() {
                let residual = self.sh_run.on_disk_run_count();
                self.sh_run.discard_residual_runs();
                if residual > 0 {
                    rbitcoin_log::info!(
                        "node: scripthash durable head — discarding {residual} leftover run(s); \
                     gap uses write-behind (no Class A recollect / WarmOnly)"
                    );
                }
                // Legacy head without include_hwm: SEAL is the inclusion floor.
                {
                    let _appender = self.sh.appender.lock().unwrap();
                    self.sh_run.refresh_seal();
                    let seal = self.sh_run.sealed_max_create_fk();
                    if self.store.scripthash.include_hwm() == 0 && seal > 0 {
                        self.store.scripthash.note_include_hwm(seal)?;
                    }
                    self.sync_sh_seal_from_include_hwm_locked()?;
                }
                let direct = self.index_mode()?.is_direct();
                let direct_tail_pending =
                    direct && self.store.scripthash.include_hwm() < self.store.txs.settled_count();
                if self.sh_covers_tip() && !direct_tail_pending {
                    rbitcoin_log::info!(
                        "node: scripthash already tip-ready (durable head covers tip) — \
                     skip Class A recollect and bulk materialize"
                    );
                    self.sync_sh_indexed_through_from_floor()?;
                } else if direct {
                    rbitcoin_log::info!(
                        "node: scripthash durable head with HWM/SEAL lag while Direct — \
                     Class A tail backfill (write-behind no-ops until Tip)"
                    );
                    self.backfill_until_sh_tip_ready(
                        "scripthash Class A tail backfill left include_hwm short of tip",
                        on_ready,
                    )?;
                    self.sync_sh_indexed_through_from_floor()?;
                } else {
                    rbitcoin_log::info!(
                        "node: scripthash durable head with HWM/SEAL lag — skip collect; \
                     recover/write-behind fills the height gap"
                    );
                }
                return Ok(0);
            }
            rbitcoin_log::info!(
                "node: scripthash unsorted-shards resume unsealed={} (partial sealed head)",
                self.store.scripthash.unsealed_main_shards().len()
            );
        }

        self.finalize_sh_unsorted_observed(cancel, on_ready)
    }

    #[doc(hidden)]
    pub fn finalize_sh_unsorted_cancellable(
        &self,
        cancel: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<u64, QueryError> {
        self.finalize_sh_unsorted_observed(cancel, |_| {})
    }

    /// Like [`Self::finalize_sh_unsorted_cancellable`], invoking `on_ready`
    /// right after each tail backfill pass reports tip-ready.
    #[doc(hidden)]
    pub fn finalize_sh_unsorted_observed(
        &self,
        cancel: Option<&std::sync::atomic::AtomicBool>,
        mut on_ready: impl FnMut(&Self),
    ) -> Result<u64, QueryError> {
        let forced = self.sh_force_rebuild();
        let n = self.finalize_sh_unsorted_inner(cancel, &mut on_ready)?;
        if forced {
            // The rebuild finished; a crash before this wipes and rebuilds again.
            rbitcoin_store::scripthash::clear_sh_rebuild(self.store.path())?;
        }
        Ok(n)
    }

    fn finalize_sh_unsorted_inner(
        &self,
        cancel: Option<&std::sync::atomic::AtomicBool>,
        on_ready: &mut dyn FnMut(&Self),
    ) -> Result<u64, QueryError> {
        if self.sh_force_rebuild() {
            rbitcoin_log::info!(
                "node: scripthash FORCE_REBUILD + unsorted-shards — wipe head then Class A collect"
            );
            self.sh_run.prepare_force_full_rebuild(&self.store)?;
            rbitcoin_store::clear_unsorted_shard_dir(&rbitcoin_store::unsorted_shard_dir(
                self.store.path(),
            ));
        }
        let tip_max = self.store.txs.count();
        let v3_cfg = self.bulk_sh_v3_config()?;
        let n = self
            .sh_run
            .finalize_and_unsorted_materialize_with_v3_cancellable(&self.store, v3_cfg, cancel)?;
        if n == 0 && !self.store.scripthash.has_durable_index() && tip_max > 0 {
            return Err(StoreError::Corrupt(
                        "scripthash unsorted-shards materialize finished empty while Class A creates remain",
                    ));
        }
        if self.store.fence_max_connected_fk() > 0 {
            let mut n = n;
            // A create can land after the chase samples readiness and before
            // this check. The watermark is then behind the settled count, so
            // scan again. A watermark that already covers it is a real gap.
            const GAP: &str =
                "scripthash unsorted-shards create gap remain after materialize drain \
                     (refuse tip-follow / Electrum)";
            loop {
                // One consistent snapshot so neither a concurrent connect nor
                // disconnect can split `covers` and `target` across two tips.
                let cov = self.sample_sh_coverage();
                if cov.covers && cov.hwm >= cov.target {
                    break;
                }
                if !cov.durable || (!cov.covers && cov.hwm >= cov.target) {
                    return Err(StoreError::Corrupt(GAP));
                }
                rbitcoin_log::info!(
                    "node: scripthash unsorted-shards post-materialize Class A tail backfill"
                );
                n = n.saturating_add(self.backfill_until_sh_tip_ready(GAP, on_ready)?);
            }
            self.sync_sh_indexed_through_from_floor()?;
            return Ok(n);
        }
        Ok(n)
    }

    /// Run one Class A tail backfill step and report `Done(n)` when the index
    /// now covers the tip, or `Continue(n)` when another pass is needed.
    fn sh_tail_backfill_step(&self, gap: &'static str) -> Result<ShBackfillStep, QueryError> {
        let n = self.backfill_sh_creates_from_class_a()?;
        let cov = self.sample_sh_coverage();
        if cov.covers {
            return Ok(ShBackfillStep::Done(n));
        }
        if cov.hwm >= cov.target {
            return Err(StoreError::Corrupt(gap));
        }
        Ok(ShBackfillStep::Continue(n))
    }

    /// Keep scanning Class A until the inclusion watermark covers the tip.
    ///
    /// A create that lands after one pass is another pass. When the watermark
    /// already covers every create and the tip is still short, `gap` is the
    /// corrupt record.
    fn backfill_until_sh_tip_ready(
        &self,
        gap: &'static str,
        on_ready: &mut dyn FnMut(&Self),
    ) -> Result<u64, QueryError> {
        let mut total = 0u64;
        loop {
            match self.sh_tail_backfill_step(gap)? {
                ShBackfillStep::Done(n) => {
                    on_ready(self);
                    return Ok(total.saturating_add(n));
                }
                ShBackfillStep::Continue(n) => total = total.saturating_add(n),
            }
        }
    }

    /// Sample the current disconnect generation and Class A settled count for
    /// one tail-backfill pass.
    #[doc(hidden)]
    pub fn sample_sh_backfill_tail(&self) -> Result<ShBackfillSample, QueryError> {
        let gen_before = self.disconnect_gen.load(Ordering::Acquire);
        let last = self.store.txs.settled_count();
        // `include_hwm` names creates through `last`; they reach the device first.
        self.store.txs.sync_class_a_named(last)?;
        Ok(ShBackfillSample {
            gen_before,
            last,
            chunk: 64_000,
        })
    }

    /// Apply one sampled tail-backfill pass under `sh.appender`.
    #[doc(hidden)]
    pub fn apply_sh_backfill_sample(
        &self,
        sample: ShBackfillSample,
    ) -> Result<ShBackfillStep, QueryError> {
        use crate::sh_builder::durable_sh_inclusion_floor;

        let ShBackfillSample {
            gen_before,
            last,
            chunk,
        } = sample;
        let mut added = 0u64;
        // Hold `sh.appender` from floor sample through flush and
        // watermark publication so a concurrent disconnect cannot
        // unlink and clamp between append and publish.
        let _appender = self.sh.appender.lock().unwrap();
        if self.disconnect_gen.load(Ordering::Acquire) != gen_before {
            if self.sh_covers_tip() {
                return Ok(ShBackfillStep::Done(0));
            }
            return Ok(ShBackfillStep::Continue(0));
        }
        self.sh_run.refresh_seal();
        let floor = durable_sh_inclusion_floor(
            self.store.scripthash.include_hwm(),
            self.sh_run.sealed_max_create_fk(),
        );
        let first = if floor == 0 {
            1
        } else {
            floor.saturating_add(1)
        };
        if last < first {
            if self.store.txs.settled_count() <= last {
                return Ok(ShBackfillStep::Done(0));
            }
            return Ok(ShBackfillStep::Continue(0));
        }
        rbitcoin_log::info!("node: scripthash Class A tail backfill first={first} last={last}");
        if self.store.scripthash.utxo_side_exists() {
            let max_conn = self.store.fence_max_connected_fk();
            let target = last.min(max_conn);
            if target >= first {
                added = self.backfill_v3_tail_by_height_locked(first, target)?;
            }
            if self.store.txs.settled_count() <= last || target < last {
                return Ok(ShBackfillStep::Done(added));
            }
            return Ok(ShBackfillStep::Continue(added));
        }
        let mut lo = first;
        while lo <= last {
            let hi = lo.saturating_add(chunk.saturating_sub(1)).min(last);
            let mut recs = Vec::new();
            self.store
                .txs
                .for_each_script_hashes_in_fk_span(lo, hi, |fk, sh| {
                    recs.push(ScriptHashRecord::from_fk(sh, fk));
                    Ok(())
                })?;
            if !recs.is_empty() {
                added = added.saturating_add(recs.len() as u64);
                self.store.scripthash.put_create_batch_append(&recs)?;
            }
            // Per chunk, so a restart does not replay the ones that landed.
            self.store.scripthash.flush()?;
            self.store.scripthash.note_include_hwm(hi)?;
            self.sh_run.publish_seal_watermark(hi)?;
            lo = hi.saturating_add(1);
        }
        if self.store.txs.settled_count() <= last {
            Ok(ShBackfillStep::Done(added))
        } else {
            Ok(ShBackfillStep::Continue(added))
        }
    }

    fn backfill_v3_tail_by_height_locked(&self, first: u64, last: u64) -> Result<u64, QueryError> {
        let mut h = self.store.fence().height_of(Fk(first)).unwrap_or(0);
        let mut added = 0u64;
        while let Some(hfk) = self.store.confirmed.get(Height(h))? {
            let Some((blk_first, blk_n)) = self.store.header_txs.get_range(hfk)? else {
                h = h.saturating_add(1);
                continue;
            };
            if blk_first.0 > last {
                break;
            }
            if blk_n > 0 {
                let blk_hi = blk_first.0.saturating_add(u64::from(blk_n - 1)).min(last);
                if blk_hi >= first {
                    added = added.saturating_add(self.apply_sh_backfill_block_locked(
                        hfk,
                        Height(h),
                        first,
                        last,
                    )?);
                    self.store.scripthash.flush()?;
                    self.store.scripthash.note_include_hwm(blk_hi)?;
                    self.sh_run.publish_seal_watermark(blk_hi)?;
                }
            }
            if h == u32::MAX {
                break;
            }
            h += 1;
        }
        Ok(added)
    }

    /// Append Class A creates after the durable inclusion floor onto a live SH head.
    ///
    /// Confirm keeps appending while this runs (`submitblock` during
    /// materialize). Each pass samples `txs.settled_count()` and, when that count
    /// grew, scans the new tail before publishing the watermark.
    ///
    /// The chunk append holds `sh.appender`, the same mutex as
    /// [`Query::apply_sh_job_inner`](crate::Query::apply_sh_job_inner).
    /// `RBITCOIN_SH_FORCE_REBUILD` enters Tip before this tail, so
    /// write-behind can be live. Two overlapping `put_create_batch_append`
    /// calls on one scripthash corrupt the chain.
    #[doc(hidden)]
    pub fn backfill_sh_creates_from_class_a(&self) -> Result<u64, QueryError> {
        let mut total = 0u64;
        loop {
            let sample = self.sample_sh_backfill_tail()?;
            match self.apply_sh_backfill_sample(sample)? {
                ShBackfillStep::Done(n) => return Ok(total.saturating_add(n)),
                ShBackfillStep::Continue(n) => total = total.saturating_add(n),
            }
        }
    }

    fn sync_sh_indexed_through_from_floor(&self) -> Result<(), QueryError> {
        let _appender = self.sh.appender.lock().unwrap();
        let recovered = self.recover_sh_indexed_through()?;
        self.set_sh_indexed_through_height(recovered);
        Ok(())
    }

    fn last_connected_fk_at(&self, through_height: u32) -> Result<u64, QueryError> {
        let mut h = through_height;
        loop {
            if let Some(hfk) = self.store.confirmed.get(Height(h))? {
                if let Some((first, count)) = self.store.header_txs.get_range(hfk)? {
                    if count > 0 {
                        return Ok(first.0.saturating_add(u64::from(count - 1)));
                    }
                }
            }
            if h == 0 {
                return Ok(0);
            }
            h -= 1;
        }
    }

    fn bulk_sh_v3_config(&self) -> Result<Option<rbitcoin_store::ShBulkV3Config>, QueryError> {
        if !self.spend_index_enabled() {
            return Ok(None);
        }
        let Some(through_height) = self.tip_height().map(|h| h.0) else {
            return Ok(None);
        };
        if self
            .store
            .spend_annotate_pending()
            .is_some_and(|h| h <= through_height)
        {
            return Ok(None);
        }
        let last_fk = self.last_connected_fk_at(through_height)?;
        if last_fk == 0 {
            return Ok(None);
        }
        Ok(Some(rbitcoin_store::ShBulkV3Config {
            through_height,
            last_fk,
            genesis_fk: self.genesis_coinbase_fk()?,
            utxo_track_max: self.utxo_track_max(),
            reorg_lag: crate::utxo_ckpt::SH_UTXO_REORG_LAG,
        }))
    }

    /// Run the postings-only partial `ver=2 -> ver=3` megakey upgrade after a
    /// schema `<= 31 -> 32` open. Keeps `scripthash.head/NN` MPHF and `< 257`
    /// keys untouched. Leaves `scripthash.v3_upgrade` on disk if cancelled or
    /// interrupted so the next start resumes with only remaining `ver=2` keys.
    pub fn upgrade_sh_megakeys_to_v3_cancellable(
        &self,
        cancel: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<rbitcoin_store::ShV3UpgradeReport, QueryError> {
        if !self.spend_index_enabled() {
            return Ok(rbitcoin_store::ShV3UpgradeReport::default());
        }
        let _appender = self.sh.appender.lock().unwrap();
        if self.sh_indexed_through_height().is_none() {
            let recovered = self.recover_sh_indexed_through()?;
            self.set_sh_indexed_through_height(recovered);
        }
        let Some(through_height) = self.sh_indexed_through_height() else {
            if !self.store.scripthash.has_durable_index()
                && self.store.scripthash.entry_count() == 0
            {
                rbitcoin_store::clear_sh_v3_upgrade(self.store.path())?;
                return Ok(rbitcoin_store::ShV3UpgradeReport::default());
            }
            return Err(StoreError::Corrupt(
                "scripthash watermark missing for v3 upgrade",
            ));
        };
        if self
            .store
            .spend_annotate_pending()
            .is_some_and(|h| h <= through_height)
        {
            return Err(StoreError::Corrupt(
                "spend annotations pending for scripthash v3 upgrade",
            ));
        }
        let last_fk = self.last_connected_fk_at(through_height)?;
        let cfg = rbitcoin_store::ShBulkV3Config {
            through_height,
            last_fk,
            genesis_fk: self.genesis_coinbase_fk()?,
            utxo_track_max: self.utxo_track_max(),
            reorg_lag: crate::utxo_ckpt::SH_UTXO_REORG_LAG,
        };
        let workers = rbitcoin_store::unsorted_collect_workers();
        rbitcoin_store::upgrade_sh_megakeys_to_v3(&self.store, &cfg, workers, cancel)
    }

    /// On-disk scripthash sorted-run count (Direct IBD cache).
    pub fn scripthash_run_count(&self) -> usize {
        self.sh_run.on_disk_run_count()
    }

    /// Whether the Direct-IBD SH run worker is currently enabled.
    pub fn sh_run_enabled(&self) -> bool {
        self.sh_run.is_enabled()
    }
}

/// One consistent coverage snapshot for tail-backfill loops.
struct ShCoverage {
    durable: bool,
    hwm: u64,
    target: u64,
    covers: bool,
}

/// Snapshot sampled before acquiring `sh.appender` for one tail-backfill pass.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShBackfillSample {
    gen_before: u64,
    last: u64,
    /// Creates scanned, appended and recorded at a time.
    pub chunk: u64,
}

/// Result of one tail-backfill pass.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShBackfillStep {
    Done(u64),
    Continue(u64),
}
