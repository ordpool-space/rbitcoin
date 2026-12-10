//! Write / Class C commit stage.

use super::phases::{class_c_commit, post_commit, structural_run};
use super::*;
use rbitcoin_primitives::Fk;
use std::cell::RefCell;

thread_local! {
    static WRITE_REUSE: RefCell<super::phases::StructuralReuse> =
        RefCell::new(super::phases::StructuralReuse::default());
}

#[cfg(debug_assertions)]
thread_local! {
    static SPINDLE_TRACE_ON: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SPINDLE_TRACE: RefCell<Vec<&'static str>> = const { RefCell::new(Vec::new()) };
}

#[doc(hidden)]
pub fn spindle_mark(_ev: &'static str) {
    #[cfg(debug_assertions)]
    if SPINDLE_TRACE_ON.with(|on| on.get()) {
        SPINDLE_TRACE.with(|trace| trace.borrow_mut().push(_ev));
    }
}

/// Start recording on this thread, from an empty trace. A debug node runs
/// `spindle_mark` on every batch and nothing in the node reads the trace, so
/// it records only after this call.
#[cfg(debug_assertions)]
pub fn spindle_trace_arm() {
    SPINDLE_TRACE.with(|trace| trace.borrow_mut().clear());
    SPINDLE_TRACE_ON.with(|on| on.set(true));
}

/// Stop recording on this thread and drop what was recorded.
#[cfg(debug_assertions)]
pub fn spindle_trace_clear() {
    SPINDLE_TRACE_ON.with(|on| on.set(false));
    SPINDLE_TRACE.with(|trace| trace.borrow_mut().clear());
}

#[cfg(debug_assertions)]
pub fn spindle_trace_snapshot() -> Vec<&'static str> {
    SPINDLE_TRACE.with(|trace| trace.borrow().clone())
}

#[doc(hidden)]
pub struct SpindleScope<'a> {
    pub _hold: rbitcoin_store::SpindleHold<'a>,
    pub armed: bool,
}

impl Drop for SpindleScope<'_> {
    fn drop(&mut self) {
        if self.armed {
            spindle_mark("release");
        }
    }
}

#[doc(hidden)]
pub fn hold_spindle(query: &Query) -> SpindleScope<'_> {
    let armed = query.store().datadir_hdd();
    let scope = SpindleScope {
        _hold: query.store().spindle_hold(),
        armed,
    };
    if armed {
        spindle_mark("hold");
    }
    scope
}

/// `Some` returns that batch. `None` is empty.
pub fn take_queued_batch(
    queued: &mut Option<Vec<([u8; 32], rbitcoin_primitives::Fk)>>,
) -> Vec<([u8; 32], rbitcoin_primitives::Fk)> {
    queued.take().unwrap_or_default()
}

#[doc(hidden)]
pub fn submit_queued<'a>(
    query: &'a Query,
    queued: Vec<([u8; 32], rbitcoin_primitives::Fk)>,
) -> super::head_drain::HeadDrainHandle<'a> {
    spindle_mark("head");
    let t_head = std::time::Instant::now();
    let drain = super::head_drain::submit_head_insert(query.store(), queued);
    let head_sub_ns = t_head.elapsed().as_nanos() as u64;
    if head_sub_ns > 0 {
        crate::note_confirm(&query.confirm_stats().write_head_sub_ns, head_sub_ns);
    }
    drain
}

fn join_head_drain(
    query: &Query,
    drain: super::head_drain::HeadDrainHandle<'_>,
) -> (
    Result<u64, rbitcoin_store::StoreError>,
    Vec<super::head_drain::HeadInsert>,
) {
    spindle_mark("join");
    let t_join = Instant::now();
    let joined = drain.join_restore();
    let drain_join_ns = t_join.elapsed().as_nanos() as u64;
    if drain_join_ns > 0 {
        crate::note_confirm(&query.confirm_stats().write_drain_join_ns, drain_join_ns);
    }
    joined
}

pub fn write_height_needed(tip: Option<u32>, height: u32) -> bool {
    match tip {
        None => true,
        Some(t) => height > t,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteBatchVsTip {
    AllOld,
    AllNew,
    SpansTip,
}

pub fn write_batch_vs_tip(
    tip: Option<u32>,
    heights: impl IntoIterator<Item = u32>,
) -> WriteBatchVsTip {
    let mut any_old = false;
    let mut any_new = false;
    for h in heights {
        if write_height_needed(tip, h) {
            any_new = true;
        } else {
            any_old = true;
        }
        if any_old && any_new {
            return WriteBatchVsTip::SpansTip;
        }
    }
    if any_new {
        WriteBatchVsTip::AllNew
    } else {
        WriteBatchVsTip::AllOld
    }
}

#[doc(hidden)]
pub fn finish_already_committed_write(
    query: &Query,
    batch: &ScriptOkBatch,
) -> Result<Vec<rbitcoin_primitives::Fk>, ConfirmError> {
    let items: Vec<(u32, [u8; 32])> = batch
        .prepared
        .iter()
        .map(|p| (p.height.0, p.hash))
        .collect();
    if query.prune_seqsigwit() {
        let mut wrote = false;
        for p in &batch.prepared {
            if !query
                .pruned_spill_covers(p.header_fk)
                .map_err(ConfirmError::from)?
            {
                query
                    .note_seqsigwit_ram_at(p.height, p.hash, &p.tx_fks)
                    .map_err(ConfirmError::from)?;
                wrote = true;
            }
        }
        if wrote {
            query.sync_spill_dir().map_err(ConfirmError::from)?;
        }
    }
    finish_post_commit_hashes(query, &items)?;
    if let Some(h) = items.iter().map(|(h, _)| *h).max() {
        query.prune_write_create_loc(h);
    }
    Ok(Vec::new())
}

#[doc(hidden)]
pub struct ArchivePlanNs {
    pub pins: FkMap<crate::CreatePin>,
    pub header_ranges: Vec<(rbitcoin_primitives::Fk, rbitcoin_primitives::Fk, u32)>,
    pub class_a_ns: u64,
    pub ensure_ns: u64,
    pub plan_take_ns: u64,
    pub create_map_ns: u64,
    pub appended: Appended,
}

/// The rows this batch's Class A appended, with the ranges the append gave
/// them. Their spent slots lie at or past the published end the batch
/// started from, which only moves back at open, so no note names them.
#[derive(Debug, Default)]
pub struct Appended {
    /// The first appended row. Class A allocates the rest after it in order.
    first: u64,
    loc: Vec<rbitcoin_store::CreateLocPair>,
}

impl Appended {
    /// `spent.body` range of `fk` when this batch appended it.
    fn spent(&self, fk: rbitcoin_primitives::Fk) -> Option<(u64, u64)> {
        let at = usize::try_from(fk.get()?.checked_sub(self.first)?).ok()?;
        self.loc.get(at).map(|pair| pair.spent)
    }

    /// This batch's Class A append created `fk`. A reconnect keeps the old fk
    /// and is not in this set.
    pub(crate) fn contains(&self, fk: rbitcoin_primitives::Fk) -> bool {
        self.spent(fk).is_some()
    }
}

#[doc(hidden)]
pub fn apply_archive_plan(
    query: &Query,
    batch: &mut ScriptOkBatch,
) -> Result<ArchivePlanNs, ConfirmError> {
    let mut ns = ArchivePlanNs {
        pins: FkMap::default(),
        header_ranges: Vec::new(),
        class_a_ns: 0,
        ensure_ns: 0,
        plan_take_ns: 0,
        create_map_ns: 0,
        appended: Appended::default(),
    };
    let Some(mut plan) = batch.archive_plan.take() else {
        return Ok(ns);
    };
    if plan.is_empty() {
        return Ok(ns);
    }
    let t_take = Instant::now();
    let planned_fks = plan.planned_fks.clone();
    if plan.batch_pin.len() != plan.planned_fks.len() {
        return Err(ConfirmError::Store(StoreError::Corrupt(
            "invariant: batch_pin length",
        )));
    }
    let packed_pins: Vec<crate::CreatePin> = std::mem::take(&mut plan.batch_pin);
    ns.plan_take_ns = t_take.elapsed().as_nanos() as u64;
    let t_ca = Instant::now();
    let (committed, loc, header_ranges) = {
        let _gate = hold_spindle(query);
        spindle_mark("class-a");
        query
            .archive_commit_plan_defer_head_parents(plan)
            .map_err(ConfirmError::from)?
    };
    ns.header_ranges = header_ranges;
    ns.class_a_ns = t_ca.elapsed().as_nanos() as u64;
    if !committed {
        return Ok(ns);
    }
    let pack_hi = batch.prepared.last().map(|p| p.height.0).unwrap_or(0);
    query.note_write_create_loc(&planned_fks, &loc, pack_hi);
    if query.index_mode()?.is_tip() {
        let t_map = Instant::now();
        ns.pins.reserve(planned_fks.len());
        for (fk, pin) in planned_fks.iter().zip(packed_pins.iter()) {
            ns.pins.insert(*fk, std::sync::Arc::clone(pin));
        }
        ns.create_map_ns = t_map.elapsed().as_nanos() as u64;
    }
    let t_ens = Instant::now();
    if let Err(e) = fill_planned_create_layout_after_commit(
        query,
        &mut batch.batch_parents,
        &planned_fks,
        &loc,
        &packed_pins,
        &batch.prepared,
    ) {
        // Class A is already appended. `header_txs` is what a retry uses to
        // skip that append. Store it even though this phase failed.
        publish_archived_header_ranges(query, &ns.header_ranges)?;
        return Err(e);
    }
    ns.ensure_ns = t_ens.elapsed().as_nanos() as u64;
    #[cfg(debug_assertions)]
    if let Some(last) = batch.prepared.last() {
        query.set_class_a_hi(Some(last.height.0));
    }
    ns.appended = Appended {
        first: planned_fks.first().and_then(|fk| fk.get()).unwrap_or(0),
        loc,
    };
    Ok(ns)
}

/// COMMIT STAGE: optional Class A plan commit → structural → class_c → spend annotate → tip GC
/// → live filter and tweak append when `index_live` assembled this batch.
///
/// When `batch.archive_plan` is set (wire lookup/load path), Class A is appended in this
/// same stage before structural/annotate — single ordered commit era.
/// **Class A never leads tip** (no dual-track archive-ahead / body DONTNEED lead).
///
/// Accrues window timers on [`Query::confirm_stats`].
pub fn confirm_write_phase(
    query: &Query,
    params: &ChainParams,
    milestone: Milestone,
    batch: ScriptOkBatch,
) -> Result<Vec<rbitcoin_primitives::Fk>, ConfirmError> {
    confirm_write_phase_or_return(query, params, milestone, batch).map_err(|(e, _)| e)
}

/// [`confirm_write_phase`] that hands the batch back on error, so a caller
/// that retries the wave can offer its bodies back.
#[allow(clippy::result_large_err)] // the batch is the point of the error
pub fn confirm_write_phase_or_return(
    query: &Query,
    params: &ChainParams,
    milestone: Milestone,
    mut batch: ScriptOkBatch,
) -> Result<Vec<rbitcoin_primitives::Fk>, (ConfirmError, ScriptOkBatch)> {
    write_phase(query, params, milestone, &mut batch).map_err(|e| (e, batch))
}

#[doc(hidden)]
pub fn write_phase(
    query: &Query,
    params: &ChainParams,
    milestone: Milestone,
    batch: &mut ScriptOkBatch,
) -> Result<Vec<rbitcoin_primitives::Fk>, ConfirmError> {
    let ids: Vec<(u32, [u8; 32])> = batch
        .prepared
        .iter()
        .map(|p| (p.height.0, p.hash))
        .collect();
    let scope = super::TrustScope::enter(query);
    let result = write_phase_inner(query, params, milestone, batch);
    // Script warns stay quiet until this batch connects. A failed write logs
    // only its own hard reason.
    if result.is_ok() {
        if !batch.trust_script_warns.is_empty() {
            for (h, err) in std::mem::take(&mut batch.trust_script_warns) {
                let _ = rbitcoin_consensus::soften_at(Some(h), err);
            }
        }
    }
    scope.finish(&ids, result.as_ref().err(), true);
    result
}

fn write_phase_inner(
    query: &Query,
    params: &ChainParams,
    milestone: Milestone,
    batch: &mut ScriptOkBatch,
) -> Result<Vec<rbitcoin_primitives::Fk>, ConfirmError> {
    let tip = query.tip_height().map(|h| h.0);
    match write_batch_vs_tip(tip, batch.prepared.iter().map(|p| p.height.0)) {
        WriteBatchVsTip::AllOld => return finish_already_committed_write(query, batch),
        WriteBatchVsTip::SpansTip => {
            return Err(ConfirmError::Store(rbitcoin_store::StoreError::Corrupt(
                "invariant: write batch spans tip",
            )));
        }
        WriteBatchVsTip::AllNew => {}
    }
    annotate_pending_spends(query)?;

    let ArchivePlanNs {
        pins: write_create_pins,
        header_ranges,
        class_a_ns,
        mut ensure_ns,
        plan_take_ns,
        create_map_ns,
        appended,
    } = apply_archive_plan(query, batch)?;
    let t_ens = Instant::now();
    let abs_jobs = match super::collect_spend_abs_after_fill(&batch.batch_parents, &batch.prepared)
    {
        Ok(jobs) => jobs,
        Err(e) => {
            publish_archived_header_ranges(query, &header_ranges)?;
            return Err(e);
        }
    };
    ensure_ns = ensure_ns.saturating_add(t_ens.elapsed().as_nanos() as u64);
    if class_a_ns > 0 {
        crate::note_confirm(&query.confirm_stats().class_a_ns, class_a_ns);
    }
    if ensure_ns > 0 {
        crate::note_confirm(&query.confirm_stats().ensure_layout_ns, ensure_ns);
    }
    if plan_take_ns > 0 {
        crate::note_confirm(&query.confirm_stats().write_plan_take_ns, plan_take_ns);
    }
    if create_map_ns > 0 {
        crate::note_confirm(&query.confirm_stats().write_create_map_ns, create_map_ns);
    }

    // Flag off: tx.head insert overlaps structural, Class C, and annotate.
    // Flag on: the keys stay in this Vec until annotate returns, then insert.
    let queued = query.store().txs.take_pending_queued();
    let drain_max_fk = queued.iter().filter_map(|(_, fk)| fk.get()).max();
    let mut queued = Some(queued);
    let early_drain = if query.store().datadir_hdd() {
        None
    } else {
        Some(submit_queued(query, take_queued_batch(&mut queued)))
    };

    let overlap = (|| -> Result<_, ConfirmError> {
        let mut slots = WRITE_REUSE.with(|reuse| {
            structural_run(
                query,
                params,
                milestone,
                &batch.prepared,
                &batch.wire_blocks,
                &batch.batch_parents,
                &abs_jobs,
                &appended,
                &mut reuse.borrow_mut(),
            )
        })?;
        push_same_block_spends(query, &batch.prepared, &appended, &mut slots)?;

        let n_blocks = batch.prepared.len();
        let pending_token = batch
            .prepared
            .first()
            .map(|first| query.store().note_spend_annotate_pending(first.height.0));
        let cc0 = query.confirm_stats().class_c_ns.load(Ordering::Relaxed);
        let wait0 = query
            .confirm_stats()
            .write_tip_flush_wait_ns
            .load(Ordering::Relaxed);
        let t_cc = Instant::now();
        let out = class_c_commit(
            query,
            &mut batch.prepared,
            &write_create_pins,
            &header_ranges,
        )?;
        super::phases::remember_connected_bip34(query, params, &batch.prepared);
        let class_c_wall_ns = t_cc.elapsed().as_nanos() as u64;
        let class_c_ns = query
            .confirm_stats()
            .class_c_ns
            .load(Ordering::Relaxed)
            .saturating_sub(cc0);
        let tip_flush_wait_ns = query
            .confirm_stats()
            .write_tip_flush_wait_ns
            .load(Ordering::Relaxed)
            .saturating_sub(wait0);
        let class_c_join_ns = class_c_wall_ns
            .saturating_sub(class_c_ns)
            .saturating_sub(tip_flush_wait_ns);
        if class_c_join_ns > 0 {
            crate::note_confirm(
                &query.confirm_stats().write_class_c_join_ns,
                class_c_join_ns,
            );
        }

        let seal = std::mem::take(&mut batch.index_seal);
        let idx_put_ns = super::index::seal_live_indexes(query, seal)?;
        // The tip is already published. Prune only once the rows just sealed
        // cover the height that prune would drop.
        query.prune_seqsigwit_after_tweak_seal()?;
        if idx_put_ns > 0 {
            crate::note_confirm(&query.confirm_stats().idx_put_ns, idx_put_ns);
            crate::note_confirm(&query.confirm_stats().blockfilter_ns, idx_put_ns);
        }

        // Historical slots are a directory insert. The tail page is one
        // append, not a random sweep, so this does not take the spindle.
        spindle_mark("ann-begin");
        post_commit(query, &slots)?;
        spindle_mark("ann-end");
        if let Some(token) = pending_token {
            query.store().clear_spend_annotate_pending(token);
        }
        if let Some(tip) = query.tip_height() {
            query.store().note_spend_snapshot(tip.0);
        }
        Ok((out, n_blocks))
    })();

    let drain = if let Some(drain) = early_drain {
        drain
    } else {
        submit_queued(query, take_queued_batch(&mut queued))
    };
    let (drain_res, restore) = join_head_drain(query, drain);
    // The insert ran whether or not the checks below reject: a reject after
    // the Class A append leaves these keys in `tx.head`, and an archived
    // retry of the same blocks queues none. Note the drain on every joined
    // insert, or the drain stays behind the fence until a fresh write.
    match (&drain_res, drain_max_fk) {
        (Ok(_), Some(fk)) => query.note_head_drain_fk(fk),
        (Ok(_), None) => {}
        (Err(_), _) => query.store().txs.head_note_pending(&restore),
    }
    let (out, n_blocks) = match overlap {
        Ok(v) => v,
        Err(e) => {
            // Success stores these inside `class_c_commit` after the same join.
            // A reject before that still has to leave `header_txs` behind, or
            // the next batch mixes a connected block with this partial append.
            publish_archived_header_ranges(query, &header_ranges)?;
            return Err(e);
        }
    };
    drain_res.map_err(ConfirmError::from)?;

    // No tip GC of sparse pins (dropped with ScriptOkBatch).
    if let Some(h) = batch.prepared.iter().map(|p| p.height.0).max() {
        query.prune_write_create_loc(h);
    }
    crate::note_confirm(&query.confirm_stats().phase_blocks, n_blocks as u64);
    Ok(out)
}

/// Store header ranges after the in-flight tip flush joins.
///
/// The success path does this inside `class_c_commit`. This is the same put
/// for a write that appended Class A and then rejected, so `has_body` matches
/// that append. It does not flush: the next successful commit still flushes
/// Class C once.
fn publish_archived_header_ranges(
    query: &Query,
    ranges: &[(rbitcoin_primitives::Fk, rbitcoin_primitives::Fk, u32)],
) -> Result<(), ConfirmError> {
    if ranges.is_empty() {
        return Ok(());
    }
    let _commit = query.lock_tip_commit()?;
    let write = rbitcoin_store::ClassCWrite::new();
    query
        .store
        .put_header_ranges(&write, ranges)
        .map_err(ConfirmError::from)
}

/// Replay spend annotate + `tx.head` drain after Class C already committed.
///
/// Session-fault retry must not skip this: `height_of_hash` matching is not
/// "write finished."
pub fn finish_post_commit(query: &Query, height: u32, hash: &[u8; 32]) -> Result<(), ConfirmError> {
    finish_post_commit_hashes(query, &[(height, *hash)])
}

/// IBD write-thread in-place retry: `(height, hash)` must already be connected
/// at that height.
pub fn finish_post_commit_hashes(
    query: &Query,
    items: &[(u32, [u8; 32])],
) -> Result<(), ConfirmError> {
    finish_post_commit_hashes_checked(query, items).map(|_| ())
}

fn finish_post_commit_hashes_checked(
    query: &Query,
    items: &[(u32, [u8; 32])],
) -> Result<bool, ConfirmError> {
    let pending_token = query.store().spend_annotate_token();
    let pending_height = query.store().spend_annotate_pending();
    let queued = query.store().txs.take_pending_queued();
    if queued.is_empty() && !query.spend_index_enabled() && pending_height.is_none() {
        return Ok(true);
    }
    let drain_max_fk = queued.iter().filter_map(|(_, fk)| fk.get()).max();
    let mut queued = Some(queued);
    let queued_empty = match queued.as_ref() {
        Some(batch) => batch.is_empty(),
        None => true,
    };
    let early_drain = if query.store().datadir_hdd() || queued_empty {
        None
    } else {
        Some(submit_queued(query, take_queued_batch(&mut queued)))
    };

    let annotate_res = {
        spindle_mark("ann-begin");
        let res = (|| -> Result<bool, ConfirmError> {
            if !query.spend_index_enabled() {
                return Ok(true);
            }
            let mut slots = crate::block_pipeline::AnnotateSlots::default();
            let mut all_active = true;
            for &(height, hash) in items {
                if !annotate_slots_from_connected_hash(query, height, &hash, &mut slots)? {
                    all_active = false;
                }
            }
            post_commit(query, &slots)?;
            Ok(all_active)
        })();
        spindle_mark("ann-end");
        res
    };

    let drain = if let Some(drain) = early_drain {
        Some(drain)
    } else {
        let batch = take_queued_batch(&mut queued);
        if batch.is_empty() {
            None
        } else {
            Some(submit_queued(query, batch))
        }
    };

    let all_active = if let Some(drain) = drain {
        let (drain_res, restore) = join_head_drain(query, drain);
        match (&drain_res, drain_max_fk) {
            (Ok(_), Some(fk)) => query.note_head_drain_fk(fk),
            (Ok(_), None) => {}
            (Err(_), _) => query.store().txs.head_note_pending(&restore),
        }
        let all_active = annotate_res?;
        drain_res.map_err(ConfirmError::from)?;
        all_active
    } else {
        annotate_res?
    };
    if let Some(pending_h) = pending_height {
        let contiguous = items.windows(2).all(|w| w[1].0 == w[0].0.saturating_add(1));
        let covers_start = items.first().is_some_and(|&(h, _)| h <= pending_h);
        let covers_tip = items
            .last()
            .is_some_and(|&(h, _)| query.tip_height().is_some_and(|tip| h >= tip.0));
        if all_active && contiguous && covers_start && covers_tip {
            query.store().clear_spend_annotate_pending(pending_token);
        }
    }
    Ok(all_active)
}

#[doc(hidden)]
pub const REPLAY_BATCH: usize = 8;
#[doc(hidden)]
pub const REPLAY_STATUS_MS: u64 = 10_000;

/// Rewrite spend annotations the durable marker does not cover, then `sync_data` and advance it.
///
/// Idempotent. A missing marker has no device-flushed cursor, so every height
/// above genesis is rewritten before the marker is published at the surviving tip.
/// A marker ahead of the spend-delta commit's sealed tip rewrites from that
/// tip: the commit does not hold the spends in between. Returns how many
/// heights were rewritten. Call this on process open after tip-window
/// revalidation.
pub fn replay_spend_annotations(query: &Query) -> Result<u32, ConfirmError> {
    // Before any return: a crash can leave no block at all, and every delta
    // spend is then above the tip.
    query
        .store()
        .drop_spends_above_tip()
        .map_err(ConfirmError::from)?;
    let Some(tip) = query.tip_height().map(|h| h.0) else {
        return Ok(0);
    };
    // A marker above the tip is not a cursor for this chain. Shrink and a
    // crash between the tip flush and the clamp both leave that file behind.
    // Lower it before the `a == tip` skip, or the next confirm's spends are
    // never rewritten.
    let annotated = query
        .store()
        .spend_annotated_through()
        .map_err(ConfirmError::from)?;
    if annotated.is_some_and(|h| h > tip) {
        query
            .store()
            .clamp_spend_durable()
            .map_err(ConfirmError::from)?;
    }
    let annotated = query
        .store()
        .spend_annotated_through()
        .map_err(ConfirmError::from)?;
    let a = match annotated {
        Some(h) => {
            let marker = h.min(tip);
            let floor = query.store().spend_replay_floor(marker);
            if floor < marker {
                rbitcoin_log::info!(
                    "store: spend durable marker {marker} is ahead of spent.delta sealed tip {floor}; replaying ({floor}, {tip}]"
                );
            }
            floor
        }
        None => {
            rbitcoin_log::info!("store: no spend durable marker; replaying (0, {tip}]");
            0
        }
    };
    if a == tip {
        return Ok(0);
    }
    rewrite_spend_heights(query, a, tip)
}

#[doc(hidden)]
pub fn publish_spend_marker(query: &Query, tip: u32) -> Result<(), ConfirmError> {
    let sync_ns = query
        .store()
        .sync_spend_durable(tip)
        .map_err(ConfirmError::from)?;
    crate::note_confirm(&query.confirm_stats().spend_durable_ns, sync_ns);
    Ok(())
}

#[doc(hidden)]
pub fn rewrite_spend_heights(query: &Query, annotated: u32, tip: u32) -> Result<u32, ConfirmError> {
    rbitcoin_log::info!("store: replay spend annotations ({annotated}, {tip}]");
    let (replayed, all_active) =
        annotate_spend_heights_with(query, annotated + 1, tip, |height| {
            checkpoint_replay_chunk(query, height)
        })?;
    if !all_active {
        return Err(ConfirmError::Store(StoreError::Corrupt(
            "invariant: spend replay skipped active height",
        )));
    }
    publish_spend_marker(query, tip)?;
    Ok(replayed)
}

/// Publish and fold when the open directory is already at the edge cap.
///
/// Startup replay runs before the sync thread exists, so nothing else drains
/// these notes. The marker moves to this chunk. A crash resumes above it.
/// The following checkpoint folds the generation this one published. This
/// does not wait. Pending recovery uses [`annotate_spend_heights`] and does
/// not take this path: that publish can sit above the capped marker.
fn checkpoint_replay_chunk(query: &Query, height: u32) -> Result<(), ConfirmError> {
    if !query.store().spend_checkpoint_early() {
        return Ok(());
    }
    query
        .store()
        .checkpoint_spend_through(height)
        .map_err(ConfirmError::from)?;
    query.store().relax_spend_pace();
    Ok(())
}

/// Finish the spend annotate a failed confirm write left after its tip commit.
///
/// The next batch's spentness reads those slots, so it must not run until they
/// are written. A replay that fails returns the error and the batch does not run.
#[doc(hidden)]
pub fn annotate_pending_spends(query: &Query) -> Result<(), ConfirmError> {
    let token = query.store().spend_annotate_token();
    let Some(from) = query.store().spend_annotate_pending() else {
        return Ok(());
    };
    if let Some(tip) = query.tip_height().map(|h| h.0).filter(|&t| t >= from) {
        rbitcoin_log::warn!(
            "confirm: replay spend annotations [{from}, {tip}] after a failed write"
        );
        let t = Instant::now();
        let (_, all_active) = annotate_spend_heights(query, from, tip)?;
        crate::note_confirm(
            &query.confirm_stats().spend_replay_ns,
            t.elapsed().as_nanos() as u64,
        );
        if !all_active || query.tip_height().is_none_or(|now| now.0 > tip) {
            return Err(ConfirmError::Store(StoreError::Stale("chain view moved")));
        }
    }
    query.store().clear_spend_annotate_pending(token);
    Ok(())
}

#[doc(hidden)]
pub fn annotate_spend_heights(
    query: &Query,
    start: u32,
    tip: u32,
) -> Result<(u32, bool), ConfirmError> {
    annotate_spend_heights_with(query, start, tip, |_| Ok(()))
}

fn annotate_spend_heights_with(
    query: &Query,
    start: u32,
    tip: u32,
    mut after_chunk: impl FnMut(u32) -> Result<(), ConfirmError>,
) -> Result<(u32, bool), ConfirmError> {
    let heights: Vec<u32> = (start..=tip).collect();
    let replayed = heights.len() as u32;
    let started = std::time::Instant::now();
    let mut logged_at = started;
    let mut done = 0u32;
    for chunk in heights.chunks(REPLAY_BATCH) {
        let mut items = Vec::with_capacity(chunk.len());
        for &h in chunk {
            let Some((_, rec)) = query
                .header_at_height(rbitcoin_primitives::Height(h))
                .map_err(ConfirmError::from)?
            else {
                return Err(ConfirmError::Store(StoreError::Corrupt(
                    "invariant: spend replay missing header",
                )));
            };
            items.push((h, rec.hash));
        }
        if !finish_post_commit_hashes_checked(query, &items)? {
            return Ok((done, false));
        }
        let height = *chunk.last().unwrap_or(&tip);
        after_chunk(height)?;
        done = done.saturating_add(chunk.len() as u32);
        let elapsed = logged_at.elapsed().as_millis() as u64;
        if elapsed >= REPLAY_STATUS_MS {
            rbitcoin_log::info!(
                "store: replay spend annotations {done}/{replayed} height={height}"
            );
            logged_at = std::time::Instant::now();
        }
    }
    Ok((replayed, true))
}

#[doc(hidden)]
pub fn annotate_slots_from_connected_hash(
    query: &Query,
    height: u32,
    hash: &[u8; 32],
    slots: &mut crate::block_pipeline::AnnotateSlots,
) -> Result<bool, ConfirmError> {
    match query.height_of_hash(hash).map_err(ConfirmError::from)? {
        Some(h) if h.0 == height => {}
        _ => return Ok(false),
    }
    let Some((hfk, _)) = query.get_header_by_hash(hash).map_err(ConfirmError::from)? else {
        return Err(ConfirmError::Store(StoreError::Corrupt(
            "invariant: spend replay missing connected header",
        )));
    };
    let Some(tx_fks) = query
        .store()
        .header_txs
        .get_list(hfk)
        .map_err(ConfirmError::from)?
    else {
        return Err(ConfirmError::Store(StoreError::Corrupt(
            "invariant: spend replay missing header_txs",
        )));
    };
    for (tx_i, &spend_fk) in tx_fks.iter().enumerate() {
        // Parent edges live in `input`. Script and witness may be pruned.
        let edges = query
            .store()
            .input_edges(spend_fk)
            .map_err(ConfirmError::from)?
            .ok_or(ConfirmError::Store(StoreError::Corrupt(
                "invariant: spend replay missing input edges",
            )))?;
        if tx_i == 0 {
            let coinbase = edges.len() == 1 && edges[0].parent.is_null();
            if !coinbase {
                return Err(ConfirmError::Store(StoreError::Corrupt(
                    "invariant: coinbase input edge",
                )));
            }
            continue;
        }
        for (inp_i, edge) in edges.iter().enumerate() {
            if edge.parent.is_null() {
                return Err(ConfirmError::Store(StoreError::Corrupt(
                    "invariant: non-coinbase input edge",
                )));
            }
            let create_fk = edge.parent;
            let vout = edge.vout;
            let (off, len) = query
                .store()
                .tx_spent_range(create_fk)
                .map_err(ConfirmError::from)?;
            let abs = rbitcoin_store::spent_abs(off, vout);
            if abs.saturating_add(rbitcoin_store::OutputRecord::SPENT_SLOT_LEN as u64)
                > off.saturating_add(len)
            {
                return Err(ConfirmError::Store(StoreError::Corrupt(
                    "invariant: finish_post_commit spent slot OOB",
                )));
            }
            let (multi, field, field_vin) = query
                .store()
                .txs
                .get_output_spender_meta(create_fk, vout)
                .map_err(ConfirmError::from)?;
            let flags = if multi {
                rbitcoin_store::output_flags::MULTI_SPENDER
            } else {
                0
            };
            slots.push(
                (abs, create_fk, vout, spend_fk, inp_i as u32),
                (field, flags, field_vin),
            );
        }
    }
    Ok(true)
}

/// Annotate slots for the same-block spends of each block.
///
/// Structural has no job for a parent earlier in the same block. Class A
/// writes no `spent.body` bytes, so the delta note this writes is the only
/// record of that spend, as open replay writes it from `input_edges`.
///
/// A parent this batch appended takes its range from the append and an
/// empty slot, reading nothing. A parent archived earlier (a reconnect)
/// reads its range from `create.loc` and its slot, which may hold that
/// block's note from when it was last connected.
fn push_same_block_spends(
    query: &Query,
    prepared: &[Prepared],
    appended: &Appended,
    slots: &mut crate::block_pipeline::AnnotateSlots,
) -> Result<(), ConfirmError> {
    if !query.spend_index_enabled() {
        return Ok(());
    }
    let mut archived = Vec::new();
    for p in prepared {
        if !p
            .spends
            .iter()
            .any(|&(_, _, _, create_fk, _)| create_fk.is_null())
        {
            continue;
        }
        let tx_at: crate::TxidMap<usize> =
            p.txids.iter().enumerate().map(|(i, t)| (*t, i)).collect();
        for &(parent_txid, vout, spend_fk, create_fk, vin) in &p.spends {
            if !create_fk.is_null() {
                continue;
            }
            let parent = tx_at
                .get(&parent_txid)
                .and_then(|&i| p.tx_fks.get(i))
                .copied()
                .ok_or(ConfirmError::Store(StoreError::Corrupt(
                    "invariant: same-block spend parent not in its block",
                )))?;
            match appended.spent(parent) {
                Some(range) => {
                    let abs = same_block_slot(range, vout)?;
                    slots.push((abs, parent, vout, spend_fk, vin), (Fk::NULL, 0, 0));
                }
                None => archived.push((parent, vout, spend_fk, vin)),
            }
        }
    }
    if archived.is_empty() {
        return Ok(());
    }
    let t_meta = Instant::now();
    let parents: Vec<Fk> = archived.iter().map(|e| e.0).collect();
    let ranges = query
        .store()
        .tx_spent_range_batch(&parents)
        .map_err(ConfirmError::from)?;
    let mut offs = Vec::with_capacity(archived.len());
    for (&(_, vout, _, _), range) in archived.iter().zip(ranges) {
        let range = range.ok_or(ConfirmError::Store(StoreError::Corrupt(
            "invariant: same-block spend parent without spent range",
        )))?;
        offs.push(same_block_slot(range, vout)?);
    }
    let metas = query
        .store()
        .get_spender_meta_at_abs_batch(&offs)
        .map_err(ConfirmError::from)?;
    let meta_ns = t_meta.elapsed().as_nanos() as u64;
    crate::note_confirm(&query.confirm_stats().spend_meta_ns, meta_ns);
    crate::note_confirm(&query.confirm_stats().spend_meta_n, offs.len() as u64);
    for (((parent, vout, spend_fk, vin), abs), meta) in archived.into_iter().zip(offs).zip(metas) {
        let known = meta.ok_or(ConfirmError::Store(StoreError::Corrupt(
            "invariant: same-block spent slot short, undecodable, or past the published body",
        )))?;
        slots.push((abs, parent, vout, spend_fk, vin), known);
    }
    Ok(())
}

/// Absolute slot of `vout` in a parent's `spent.body` range.
fn same_block_slot((off, len): (u64, u64), vout: u32) -> Result<u64, ConfirmError> {
    let abs = rbitcoin_store::spent_abs(off, vout);
    if abs.saturating_add(rbitcoin_store::OutputRecord::SPENT_SLOT_LEN as u64)
        > off.saturating_add(len)
    {
        return Err(ConfirmError::Store(StoreError::Corrupt(
            "invariant: same-block spent slot OOB",
        )));
    }
    Ok(abs)
}

/// After Class A commit, stamp spend creates from append RAM loc
/// (this pack + just-written packs still in the write loc window).
/// This fill never preads `create.loc`.
pub fn fill_planned_create_layout_after_commit(
    query: &Query,
    batch_parents: &mut crate::BatchParents,
    planned_fks: &[rbitcoin_primitives::Fk],
    loc: &[rbitcoin_store::CreateLocPair],
    packed: &[crate::CreatePin],
    prepared: &[Prepared],
) -> Result<(), ConfirmError> {
    let mut need: U64Map<Vec<u32>> = U64Map::default();
    for p in prepared {
        for &(_txid, vout, sfk, cfk, _vin) in &p.spends {
            if sfk.is_null() {
                continue;
            }
            if cfk.is_null() {
                continue;
            }
            if batch_parents.get_spender_abs(cfk, vout).is_some() {
                continue;
            }
            if let Some(id) = cfk.get() {
                need.entry(id).or_default().push(vout);
            }
        }
    }
    if need.is_empty() {
        return Ok(());
    }
    if !planned_fks.is_empty() {
        if loc.len() != planned_fks.len() {
            return Err(ConfirmError::Store(StoreError::Corrupt(
                "invariant: append loc length",
            )));
        }
        if packed.len() != planned_fks.len() {
            return Err(ConfirmError::Store(StoreError::Corrupt(
                "invariant: append loc length",
            )));
        }
        for (fk, (pair, pin)) in planned_fks.iter().zip(loc.iter().zip(packed.iter())) {
            let Some(id) = fk.get() else { continue };
            let Some(vouts) = need.get(&id) else { continue };
            if pair.n_out != pin.n_out() as u32 {
                return Err(ConfirmError::Store(StoreError::Corrupt(
                    "invariant: append loc length",
                )));
            }
            if batch_parents.contains(*fk) {
                batch_parents.set_body_range_only(*fk, pair.txout);
                batch_parents.set_spent_range_only(*fk, pair.spent);
                continue;
            }
            let mut checked = vouts.clone();
            checked.sort_unstable();
            checked.dedup();
            let cb = if pin.tx().input_count > 1 {
                Some(false)
            } else {
                None
            };
            batch_parents.insert_create_pin(
                *fk,
                std::sync::Arc::clone(pin),
                checked,
                cb,
                Some(pair.txout),
                Vec::new(),
            );
            batch_parents.set_spent_range_only(*fk, pair.spent);
        }
    }
    for id in need.keys() {
        let fk = rbitcoin_primitives::Fk(*id);
        if !batch_parents.contains(fk) || batch_parents.has_abs_layout(fk) {
            continue;
        }
        let Some(pair) = query.write_create_loc(fk) else {
            continue;
        };
        batch_parents.set_body_range_only(fk, pair.txout);
        batch_parents.set_spent_range_only(fk, pair.spent);
    }
    Ok(())
}
