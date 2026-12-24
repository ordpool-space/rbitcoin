//! The shared seed pass of the kept totals (`--sh-totals`).
//!
//! One pass seeds the kept totals of a fixed set of scripts, the pass's
//! scripts, at once, at one anchor block `A` (the pinned scripthash view
//! when the pass starts). It reads every output of the chain in fk order,
//! as the spend index's history pass does ([`crate::sh_spend_history`]):
//! for each chunk of creates up to the highest connected fk at the start,
//!
//! 1. reads the chunk's `txout.body` range in one span and decodes each
//!    output's value and script
//!    (`TxTable::for_each_output_in_fk_span`);
//! 2. for each output paying a pass script, created by a transaction
//!    confirmed-strong at or below `A` and not the genesis coinbase, adds
//!    the output to the script's funded count and sum unless it is
//!    unspendable, and notes the transaction as an edge (script index,
//!    create fk);
//! 3. reads the spend slot of each such spendable output
//!    (`TxTable::get_spender_meta_at_abs_batch`, and `spent.ovf` for a slot
//!    flagged `MULTI_SPENDER`), and for each spender confirmed-strong at or
//!    below `A` adds the output to the spent count and sum and notes the
//!    spender as an edge.
//!
//! These are the reads, outputs and spenders of the per-script seed
//! ([`Query::sh_totals_fold`]) and of the join, so the stats are the same.
//! The transaction count is the number of distinct transactions among a
//! script's edges. Edges collect in RAM up to [`SH_SPEND_PASS_SPILL_EDGES`]
//! and go sorted and deduplicated into a run file under
//! [`SH_TOTALS_PASS_DIR`]; after the last create a merge of the runs counts
//! each script's distinct transactions.
//!
//! The pass is resumable. Its state file names the anchor, the scripts and
//! their funded and spent counts and sums, the last fk the pass reads and
//! the next fk not yet in a run. The state moves only after a run is
//! synced, so a restart reads again from the first create whose edges were
//! only in RAM. A pass whose anchor left the best chain starts over.
//!
//! The merged stats go into the state file. From then on they hold for `A`
//! whether or not it stays on the best chain, and the runs are no longer
//! needed. The stats are then moved to the block of the kept totals, one
//! read per block for every script (`Query::keep_sh_totals`); a stop keeps
//! how far they came. Once the kept totals are on disk the directory is
//! removed, the state file first.
//!
//! Reads go first: between chunks the pass seeds the scripts reads queued
//! (`Query::sh_totals_seed`), except a pass script whose creates would
//! read more than the rest of the pass; that one waits for the pass.

use super::*;
use crate::scripthash::ScriptHashChainStats;
use crate::sh_spend_backfill::{ReadPace, ShSpendBackfillThrottle, ShSpendPacer};
use crate::sh_spend_history::{
    remove_pass, run_path, write_run, RunReader, SH_SPEND_PASS_CHUNK, SH_SPEND_PASS_SPILL_EDGES,
};
use crate::sh_spend_index::{
    sh_spend_history_path_for, sh_spend_run_eta, ShSpendHistoryPath, SH_SPEND_PROGRESS_EVERY,
};
use rbitcoin_store::{output_flags, script_hash, spent_abs};
use std::collections::BinaryHeap;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Directory of the shared pass's state and runs, next to the scripthash
/// head. Removed when the pass is done.
pub const SH_TOTALS_PASS_DIR: &str = "scripthash.totals.pass";
const SH_TOTALS_PASS_STATE: &str = "state";
const SH_TOTALS_PASS_MAGIC: &[u8; 8] = b"SHTOTPS1";
/// Header: magic, anchor height, anchor hash, last fk, next fk, runs,
/// script count.
const SH_TOTALS_PASS_HEAD_LEN: usize = 8 + 4 + 32 + 8 + 8 + 4 + 4;
/// Record: scripthash, funded and spent counts, funded and spent sums,
/// transaction count.
const SH_TOTALS_PASS_RECORD_LEN: usize = 32 + 4 + 4 + 8 + 8 + 4;
/// Edges read from the runs between two paces of the merge.
const SH_TOTALS_MERGE_PACE_EDGES: u64 = 1 << 20;

/// The persisted state of a shared pass.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShTotalsPassState {
    /// Height and hash of the block the stats are taken at.
    pub anchor: (u32, [u8; 32]),
    /// The last fk the pass reads.
    pub last_fk: u64,
    /// The first fk whose edges are not yet in a run. Past `last_fk` the
    /// pass merges.
    pub next_fk: u64,
    /// Run files `run.0` to `run.<runs-1>`; 0 once they are merged.
    pub runs: u32,
    /// The pass's scripts, sorted; an edge names one by its index here.
    pub scripts: Vec<[u8; 32]>,
    /// Funded and spent counts and sums of each script over the creates
    /// before `next_fk`; `tx_count` is 0 until the merge.
    pub stats: Vec<ScriptHashChainStats>,
}

impl ShTotalsPassState {
    #[doc(hidden)]
    pub fn encode(&self) -> Vec<u8> {
        let n = self.scripts.len();
        let mut buf = Vec::with_capacity(SH_TOTALS_PASS_HEAD_LEN + n * SH_TOTALS_PASS_RECORD_LEN);
        buf.extend_from_slice(SH_TOTALS_PASS_MAGIC);
        buf.extend_from_slice(&self.anchor.0.to_le_bytes());
        buf.extend_from_slice(&self.anchor.1);
        buf.extend_from_slice(&self.last_fk.to_le_bytes());
        buf.extend_from_slice(&self.next_fk.to_le_bytes());
        buf.extend_from_slice(&self.runs.to_le_bytes());
        buf.extend_from_slice(&(n as u32).to_le_bytes());
        for (sh, st) in self.scripts.iter().zip(&self.stats) {
            buf.extend_from_slice(sh);
            buf.extend_from_slice(&st.funded_txo_count.to_le_bytes());
            buf.extend_from_slice(&st.spent_txo_count.to_le_bytes());
            buf.extend_from_slice(&st.funded_txo_sum.to_le_bytes());
            buf.extend_from_slice(&st.spent_txo_sum.to_le_bytes());
            buf.extend_from_slice(&st.tx_count.to_le_bytes());
        }
        buf
    }

    /// `None` unless the bytes are a whole state with sorted, distinct
    /// scripts.
    #[doc(hidden)]
    pub fn decode(buf: &[u8]) -> Option<Self> {
        let head = buf.get(..SH_TOTALS_PASS_HEAD_LEN)?;
        if &head[..8] != SH_TOTALS_PASS_MAGIC {
            return None;
        }
        let mut b4 = [0u8; 4];
        let mut b8 = [0u8; 8];
        let u32_at = |b: &[u8], at: usize, w: &mut [u8; 4]| {
            w.copy_from_slice(&b[at..at + 4]);
            u32::from_le_bytes(*w)
        };
        let u64_at = |b: &[u8], at: usize, w: &mut [u8; 8]| {
            w.copy_from_slice(&b[at..at + 8]);
            u64::from_le_bytes(*w)
        };
        let mut hash = [0u8; 32];
        hash.copy_from_slice(&head[12..44]);
        let n = u32_at(head, 64, &mut b4) as usize;
        let body = &buf[SH_TOTALS_PASS_HEAD_LEN..];
        if body.len() != n.checked_mul(SH_TOTALS_PASS_RECORD_LEN)? {
            return None;
        }
        let mut scripts = Vec::with_capacity(n);
        let mut stats = Vec::with_capacity(n);
        for r in body.as_chunks::<SH_TOTALS_PASS_RECORD_LEN>().0 {
            let mut sh = [0u8; 32];
            sh.copy_from_slice(&r[..32]);
            scripts.push(sh);
            stats.push(ScriptHashChainStats {
                tx_count: u32_at(r, 56, &mut b4),
                funded_txo_count: u32_at(r, 32, &mut b4),
                spent_txo_count: u32_at(r, 36, &mut b4),
                funded_txo_sum: u64_at(r, 40, &mut b8) as i64,
                spent_txo_sum: u64_at(r, 48, &mut b8) as i64,
            });
        }
        if scripts.windows(2).any(|w| w[0] >= w[1]) {
            return None;
        }
        Some(Self {
            anchor: (u32_at(head, 8, &mut b4), hash),
            last_fk: u64_at(head, 44, &mut b8),
            next_fk: u64_at(head, 52, &mut b8),
            runs: u32_at(head, 60, &mut b4),
            scripts,
            stats,
        })
    }

    /// The pass has read its last create.
    pub fn merging(&self) -> bool {
        self.next_fk > self.last_fk
    }

    /// The runs are merged: the stats are whole at the anchor.
    pub fn merged(&self) -> bool {
        self.merging() && self.runs == 0
    }
}

/// What one call of [`Query::sh_totals_pass_run`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShTotalsPassRun {
    /// Creates read: each create's outputs once, whatever the number of
    /// pass scripts.
    pub creates: u64,
    /// Outputs decoded: every output of those creates once.
    pub outputs: u64,
    /// Outputs paying a pass script.
    pub outs: u64,
    /// Spend slots read: one per such output that funds a coin.
    pub slots: u64,
    /// Edges kept, before the runs' deduplication.
    pub edges: u64,
    /// Runs written.
    pub runs: u32,
    /// Bytes written to runs.
    pub run_bytes: u64,
    /// Scripts whose totals the pass stored.
    pub kept: u64,
    /// Queued scripts seeded on their own during the pass.
    pub reads_served: u64,
    pub read_bytes: u64,
    pub slept: Duration,
    pub elapsed: Duration,
    /// The anchor left the best chain before the last create was read, or a
    /// run does not read; the pass starts over.
    pub restarted: bool,
    /// Every create is read, the runs merged, the totals on disk and the
    /// pass files gone.
    pub done: bool,
}

/// Where the shared pass is, for the status and the progress line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ShTotalsPassLive {
    scripts: u64,
    /// Bytes of `txout.body` plus `spent.body` up to the position, and to
    /// the last create of the pass.
    at: (u64, u64),
    started: Instant,
    at_start: u64,
    merging: bool,
    logged: Option<Instant>,
}

/// The shared pass's position in RAM, and its sizes and path for tests.
#[derive(Default)]
pub struct ShTotalsPassCtl {
    live: Mutex<Option<ShTotalsPassLive>>,
    chunk: AtomicU64,
    spill: AtomicU64,
    /// 0: chosen by cost, 1: per script, 2: shared.
    force: AtomicU64,
}

impl ShTotalsPassCtl {
    fn live(&self) -> std::sync::MutexGuard<'_, Option<ShTotalsPassLive>> {
        self.live.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// The kept totals' readiness, for the health `/progress` route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShTotalsProgress {
    /// Scripts the kept totals hold.
    pub kept: u64,
    /// Tracked scripts a seed found electrs does not index
    /// ([`crate::scripthash::electrs_skips_script`]): they get no kept
    /// totals, as their stats are zero. Each pass over the tracked scripts
    /// checks every tracked script with a complete spend history.
    pub skipped: u64,
    /// The shared pass under way in this run; `None` without one.
    pub pass: Option<ShTotalsPassProgress>,
}

/// Position of the shared pass.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShTotalsPassProgress {
    pub scripts: u64,
    /// Bytes of `txout.body` plus `spent.body` before the position, and
    /// before the end of the pass's last create.
    pub done: u64,
    pub total: u64,
    /// The rest at the rate since the pass's run began; `None` before it is
    /// [`crate::sh_spend_index::SH_SPEND_SCAN_ETA_AFTER`] old.
    pub eta: Option<Duration>,
    /// Every create is read and the runs are being merged.
    pub merging: bool,
}

/// The progress line of the shared pass.
fn pass_line(live: &ShTotalsPassLive, runs: u32, now: Instant) -> String {
    let (at, total) = live.at;
    let pct = if total > 0 {
        format!(" ({:.1}%)", at as f64 * 100.0 / total as f64)
    } else {
        String::new()
    };
    let eta =
        live_eta(live, now).map_or_else(|| "unknown".to_string(), |d| d.as_secs().to_string());
    format!(
        "sh-totals: shared pass scripts={} at_bytes={at} of {total}{pct} eta_s={eta} runs={runs} merging={}",
        live.scripts, live.merging
    )
}

fn live_eta(live: &ShTotalsPassLive, now: Instant) -> Option<Duration> {
    let (at, total) = live.at;
    sh_spend_run_eta(
        at.saturating_sub(live.at_start),
        total.saturating_sub(at),
        now.saturating_duration_since(live.started),
    )
}

/// A run file is gone, short or names a script the pass does not have.
fn run_lost(e: &StoreError) -> bool {
    use std::io::ErrorKind::{NotFound, UnexpectedEof};
    match e {
        StoreError::Corrupt(_) => true,
        StoreError::Io { source, .. } => matches!(source.kind(), NotFound | UnexpectedEof),
        _ => false,
    }
}

impl Query {
    fn sh_totals_pass_dir(&self) -> PathBuf {
        self.store.path().join(SH_TOTALS_PASS_DIR)
    }

    fn sh_totals_pass_state_path(&self) -> PathBuf {
        self.sh_totals_pass_dir().join(SH_TOTALS_PASS_STATE)
    }

    /// A shared pass is under way: its state file is there.
    pub fn sh_totals_pass_pending(&self) -> bool {
        self.sh_totals_pass_state_path().exists()
    }

    /// The state of the pass under way. A state that does not read is
    /// removed with its runs, so the next pass starts over.
    #[doc(hidden)]
    pub fn sh_totals_pass_state(&self) -> Result<Option<ShTotalsPassState>, QueryError> {
        let path = self.sh_totals_pass_state_path();
        match std::fs::read(&path) {
            Ok(buf) => match ShTotalsPassState::decode(&buf) {
                Some(s) => Ok(Some(s)),
                None => {
                    rbitcoin_log::warn!(
                        "sh-totals: shared pass state does not read, starting over"
                    );
                    self.sh_totals_pass_remove()?;
                    Ok(None)
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(StoreError::io(&path, e)),
        }
    }

    fn sh_totals_pass_write(&self, state: &ShTotalsPassState) -> Result<(), QueryError> {
        rbitcoin_store::file::write_synced_tmp_rename(
            &self.sh_totals_pass_state_path(),
            &state.encode(),
        )?;
        Ok(())
    }

    fn sh_totals_pass_remove(&self) -> Result<(), QueryError> {
        *self.sh_totals.pass.live() = None;
        remove_pass(&self.sh_totals_pass_dir(), SH_TOTALS_PASS_STATE)
    }

    /// Size the shared pass's chunks (creates) and runs (edges); 0 keeps
    /// the default.
    #[doc(hidden)]
    pub fn set_sh_totals_pass_sizes(&self, chunk: u64, spill: u64) {
        let ctl = &self.sh_totals.pass;
        ctl.chunk.store(chunk, AtomicOrdering::Relaxed);
        ctl.spill.store(spill, AtomicOrdering::Relaxed);
    }

    /// Take `path` for the tracked scripts instead of the one their cost
    /// picks; `None` restores the choice.
    #[doc(hidden)]
    pub fn force_sh_totals_path(&self, path: Option<ShSpendHistoryPath>) {
        let v = match path {
            None => 0,
            Some(ShSpendHistoryPath::PerScript) => 1,
            Some(ShSpendHistoryPath::Sequential) => 2,
        };
        self.sh_totals.pass.force.store(v, AtomicOrdering::Relaxed);
    }

    /// The tracked scripts, `creates` creates together, cost more seeded
    /// one at a time than one shared pass: the per-script seed reads at
    /// least [`crate::sh_spend_index::SH_SPEND_RANDOM_PAGES_PER_CREATE`] random pages per create,
    /// the pass [`Query::sh_spend_pass_bytes`] in sequence
    /// ([`sh_spend_history_path_for`]).
    pub(crate) fn sh_totals_pass_wanted(&self, creates: u64) -> bool {
        let path = match self.sh_totals.pass.force.load(AtomicOrdering::Relaxed) {
            1 => ShSpendHistoryPath::PerScript,
            2 => ShSpendHistoryPath::Sequential,
            _ => sh_spend_history_path_for(creates, self.sh_spend_pass_bytes()),
        };
        path == ShSpendHistoryPath::Sequential
    }

    /// Start a shared pass over `scripts` (sorted): anchored at the pinned
    /// scripthash view, reading up to the highest connected fk. Any earlier
    /// pass files are removed first. Nothing without a scripthash view.
    pub fn sh_totals_pass_start(&self, scripts: &[[u8; 32]]) -> Result<(), QueryError> {
        let Some(view) = self.pin_sh_chain_view()? else {
            return Ok(());
        };
        let dir = self.sh_totals_pass_dir();
        self.sh_totals_pass_remove()?;
        std::fs::create_dir_all(&dir).map_err(|e| StoreError::io(&dir, e))?;
        let state = ShTotalsPassState {
            anchor: (view.height.0, view.hash),
            last_fk: self.store.fence_max_connected_fk(),
            next_fk: 1,
            runs: 0,
            scripts: scripts.to_vec(),
            stats: vec![ScriptHashChainStats::default(); scripts.len()],
        };
        self.sh_totals_pass_write(&state)?;
        rbitcoin_log::info!(
            "sh-totals: shared pass started scripts={} anchor_height={} last_fk={}",
            state.scripts.len(),
            state.anchor.0,
            state.last_fk
        );
        Ok(())
    }

    /// Outputs, stats and edges of creates `first..=last` for the scripts
    /// of `index`, at anchor height `anchor`. Returns (outputs paying a
    /// pass script, spend slots read, outputs decoded).
    #[allow(clippy::too_many_arguments)]
    #[doc(hidden)]
    pub fn sh_totals_pass_chunk(
        &self,
        index: &HashMap<[u8; 32], u32>,
        anchor: u32,
        genesis: Option<Fk>,
        first: u64,
        last: u64,
        stats: &mut [ScriptHashChainStats],
        edges: &mut Vec<u128>,
    ) -> Result<(u64, u64, u64), QueryError> {
        let fks: Vec<Fk> = (first..=last).map(Fk).collect();
        let mut locs = Vec::with_capacity(fks.len());
        for pair in self.store.txs.create_loc.range_batch(&fks)? {
            locs.push(pair.ok_or(StoreError::Corrupt(
                "invariant: create.loc missing in sh-totals pass",
            ))?);
        }
        // (create fk, vout, script index, value, unspendable)
        let mut hits: Vec<(Fk, u32, u32, i64, bool)> = Vec::new();
        let mut seen = 0u64;
        let mut cur = Fk::NULL;
        let mut vout = 0u32;
        self.store
            .txs
            .for_each_output_in_fk_span(first, last, |fk, value, script| {
                if fk != cur {
                    cur = fk;
                    vout = 0;
                }
                if let Some(&i) = index.get(&script_hash(script)) {
                    let unspendable = rbitcoin_consensus::policy::is_unspendable(script);
                    hits.push((fk, vout, i, value as i64, unspendable));
                }
                vout += 1;
                seen += 1;
                Ok(())
            })?;
        let outs: u64 = locs.iter().map(|p| u64::from(p.n_out)).sum();
        if seen != outs {
            return Err(StoreError::Corrupt(
                "invariant: sh-totals pass output count",
            ));
        }
        let mut strong: Option<(Fk, bool)> = None;
        let mut coins: Vec<(Fk, u32, u32, i64)> = Vec::new();
        let n_hits = hits.len() as u64;
        for (fk, vout, i, value, unspendable) in hits {
            let ok = match strong {
                Some((f, ok)) if f == fk => ok,
                _ => {
                    let ok = Some(fk) != genesis
                        && self.store.is_confirmed_strong_at(fk, Some(anchor))?;
                    strong = Some((fk, ok));
                    ok
                }
            };
            if !ok {
                continue;
            }
            let edge = (u128::from(i) << 64) | u128::from(fk.0);
            if edges.last() != Some(&edge) {
                edges.push(edge);
            }
            if unspendable {
                continue;
            }
            let st = &mut stats[i as usize];
            st.funded_txo_count = st.funded_txo_count.saturating_add(1);
            st.funded_txo_sum = st.funded_txo_sum.saturating_add(value);
            coins.push((fk, vout, i, value));
        }
        let abs: Vec<u64> = coins
            .iter()
            .map(|(fk, vout, _, _)| spent_abs(locs[(fk.0 - first) as usize].spent.0, *vout))
            .collect();
        let metas = self.store.txs.get_spender_meta_at_abs_batch(&abs)?;
        for ((fk, vout, i, value), meta) in coins.iter().zip(metas) {
            let Some((field, flags, _vin)) = meta else {
                continue;
            };
            if field.is_null() {
                continue;
            }
            let candidates = if flags & output_flags::MULTI_SPENDER != 0 {
                self.store.spenders_create(*fk, *vout)?
            } else {
                vec![field]
            };
            for s in candidates {
                if self.store.is_confirmed_strong_at(s, Some(anchor))? {
                    let st = &mut stats[*i as usize];
                    st.spent_txo_count = st.spent_txo_count.saturating_add(1);
                    st.spent_txo_sum = st.spent_txo_sum.saturating_add(*value);
                    edges.push((u128::from(*i) << 64) | u128::from(s.0));
                }
            }
        }
        Ok((n_hits, abs.len() as u64, seen))
    }

    /// Run the shared pass under way until it is done or `pacer` is
    /// cancelled: read the creates from the state's next fk to its last,
    /// merge the runs, store the totals. Paced after each chunk as the
    /// spend index's history pass is. Does nothing without a pass or with
    /// the totals off.
    pub fn sh_totals_pass_run(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<ShTotalsPassRun, QueryError> {
        let t0 = Instant::now();
        let mut run = ShTotalsPassRun::default();
        if !self.sh_totals_passes() {
            return Ok(run);
        }
        let Some(mut state) = self.sh_totals_pass_state()? else {
            return Ok(run);
        };
        let mut pace = ReadPace::new(throttle, pacer);
        let result = self.sh_totals_pass_steps(&mut state, throttle, pacer, &mut run, &mut pace);
        run.elapsed = t0.elapsed();
        run.read_bytes = pace.io_since_start(pacer).map_or(0, |io| io.read_bytes);
        result?;
        rbitcoin_log::info!(
            "sh-totals: shared pass {} creates={} outputs={} outs={} slots={} edges={} runs={} run_bytes={} \
             kept={} reads_served={} read_bytes={} slept_ms={} elapsed_ms={}",
            if run.done {
                "done"
            } else if run.restarted {
                "restarted"
            } else {
                "stopped"
            },
            run.creates,
            run.outputs,
            run.outs,
            run.slots,
            run.edges,
            run.runs,
            run.run_bytes,
            run.kept,
            run.reads_served,
            run.read_bytes,
            run.slept.as_millis(),
            run.elapsed.as_millis()
        );
        Ok(run)
    }

    fn sh_totals_pass_steps(
        &self,
        state: &mut ShTotalsPassState,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
        run: &mut ShTotalsPassRun,
        pace: &mut ReadPace,
    ) -> Result<(), QueryError> {
        if !state.merging() && !self.sh_totals_pass_read(state, throttle, pacer, run, pace)? {
            return Ok(());
        }
        if !state.merged() {
            match self.sh_totals_pass_merge(state, pacer, run, pace) {
                Ok(true) => {}
                Ok(false) => return Ok(()),
                Err(e) if run_lost(&e) => {
                    return self.sh_totals_pass_restart(run, &format!("a run does not read ({e})"))
                }
                Err(e) => return Err(e),
            }
        }
        if let Some(kept) = self.sh_totals_pass_finish(state, pacer, pace)? {
            run.kept = kept;
            self.sh_totals_pass_remove()?;
            run.done = true;
        }
        Ok(())
    }

    /// Read the creates from the state's next fk to its last into runs.
    /// `false` when cancelled, with the edges read so far in a run, or when
    /// the anchor left the best chain, which starts the pass over.
    fn sh_totals_pass_read(
        &self,
        state: &mut ShTotalsPassState,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
        run: &mut ShTotalsPassRun,
        pace: &mut ReadPace,
    ) -> Result<bool, QueryError> {
        const REORG: &str = "its anchor left the best chain";
        if !self.on_best_chain(state.anchor)? {
            self.sh_totals_pass_restart(run, REORG)?;
            return Ok(false);
        }
        self.spend_slots_written(state.anchor.0)?;
        let index: HashMap<[u8; 32], u32> = state
            .scripts
            .iter()
            .enumerate()
            .map(|(i, sh)| (*sh, i as u32))
            .collect();
        let ctl = &self.sh_totals.pass;
        let chunk = match ctl.chunk.load(AtomicOrdering::Relaxed) {
            0 => SH_SPEND_PASS_CHUNK,
            n => n,
        };
        let spill = match ctl.spill.load(AtomicOrdering::Relaxed) {
            0 => SH_SPEND_PASS_SPILL_EDGES as u64,
            n => n,
        };
        let genesis = self.genesis_coinbase_fk()?;
        let mut stats = state.stats.clone();
        let mut edges: Vec<u128> = Vec::new();
        let mut cursor = state.next_fk.max(1);
        self.sh_totals_pass_note(state, cursor.saturating_sub(1), true)?;
        while cursor <= state.last_fk {
            if pacer.cancelled() || !self.sh_totals_passes() {
                if cursor > state.next_fk
                    && !self.sh_totals_pass_spill(state, cursor, &stats, &mut edges, run)?
                {
                    self.sh_totals_pass_restart(run, REORG)?;
                }
                return Ok(false);
            }
            self.sh_totals_pass_serve_reads(state, cursor, throttle, pacer, run)?;
            let first = cursor;
            let last = (first + chunk - 1).min(state.last_fk);
            cursor = last + 1;
            let n = edges.len();
            let (outs, slots, outputs) = self.sh_totals_pass_chunk(
                &index,
                state.anchor.0,
                genesis,
                first,
                last,
                &mut stats,
                &mut edges,
            )?;
            run.creates += last - first + 1;
            run.outputs += outputs;
            run.outs += outs;
            run.slots += slots;
            run.edges += (edges.len() - n) as u64;
            if (edges.len() as u64 >= spill || last == state.last_fk)
                && !self.sh_totals_pass_spill(state, cursor, &stats, &mut edges, run)?
            {
                self.sh_totals_pass_restart(run, REORG)?;
                return Ok(false);
            }
            self.sh_totals_pass_note(state, last, false)?;
            run.slept += pace.wait(pacer);
        }
        Ok(true)
    }

    /// Write `edges` as the next run, then the state with every create
    /// before `next` read. `false`, and nothing written, when the anchor
    /// left the best chain.
    fn sh_totals_pass_spill(
        &self,
        state: &mut ShTotalsPassState,
        next: u64,
        stats: &[ScriptHashChainStats],
        edges: &mut Vec<u128>,
        run: &mut ShTotalsPassRun,
    ) -> Result<bool, QueryError> {
        if !self.on_best_chain(state.anchor)? {
            return Ok(false);
        }
        run.run_bytes += write_run(&run_path(&self.sh_totals_pass_dir(), state.runs), edges)?;
        run.runs += 1;
        state.runs += 1;
        state.next_fk = next;
        state.stats.clone_from_slice(stats);
        self.sh_totals_pass_write(state)?;
        Ok(true)
    }

    /// Drop the pass's files; the next pass starts over.
    fn sh_totals_pass_restart(
        &self,
        run: &mut ShTotalsPassRun,
        why: &str,
    ) -> Result<(), QueryError> {
        rbitcoin_log::warn!("sh-totals: shared pass starts over: {why}");
        self.sh_totals_pass_remove()?;
        self.sh_totals.tracked_reset();
        run.restarted = true;
        Ok(())
    }

    /// Seed the scripts reads queued, each on its own, before the pass goes
    /// on at create `cursor`. A pass script whose creates would read more
    /// than the rest of the pass leaves the queue unseeded: the pass keeps
    /// it sooner, and a read meanwhile is 503 seeding again. So does any
    /// other script whose creates would read more than a pass, for the next.
    fn sh_totals_pass_serve_reads(
        &self,
        state: &ShTotalsPassState,
        cursor: u64,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
        run: &mut ShTotalsPassRun,
    ) -> Result<(), QueryError> {
        while let Some(sh) = self.sh_totals.take_seed() {
            let res = self.sh_totals_pass_serve_one(state, cursor, &sh, throttle, pacer, run);
            self.sh_totals.seed_done(&sh);
            match res {
                Ok(()) => {}
                Err(e) => rbitcoin_log::warn!("sh-totals: seed failed ({e})"),
            }
            if pacer.cancelled() {
                break;
            }
        }
        Ok(())
    }

    fn sh_totals_pass_serve_one(
        &self,
        state: &ShTotalsPassState,
        cursor: u64,
        sh: &[u8; 32],
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
        run: &mut ShTotalsPassRun,
    ) -> Result<(), QueryError> {
        if state.scripts.binary_search(sh).is_ok() {
            let creates = u64::from(self.scripthash_create_count(sh)?);
            let rest = self
                .sh_spend_pass_at_bytes(cursor.saturating_sub(1).max(1), state.last_fk)?
                .map_or(u64::MAX, |(at, total)| total.saturating_sub(at));
            if sh_spend_history_path_for(creates, rest) == ShSpendHistoryPath::Sequential {
                return Ok(());
            }
        } else if self.sh_totals_left_to_pass(sh)? {
            return Ok(());
        }
        self.sh_totals_seed(sh, throttle, pacer)?;
        run.reads_served += 1;
        Ok(())
    }

    /// Count each script's distinct transactions over the runs and write the
    /// merged state. `false` when cancelled.
    fn sh_totals_pass_merge(
        &self,
        state: &mut ShTotalsPassState,
        pacer: &mut dyn ShSpendPacer,
        run: &mut ShTotalsPassRun,
        pace: &mut ReadPace,
    ) -> Result<bool, QueryError> {
        let dir = self.sh_totals_pass_dir();
        self.sh_totals_pass_note(state, state.last_fk, true)?;
        let mut readers = Vec::with_capacity(state.runs as usize);
        for i in 0..state.runs {
            readers.push(RunReader::open(run_path(&dir, i))?);
        }
        let mut heap = BinaryHeap::new();
        for (r, reader) in readers.iter_mut().enumerate() {
            if let Some((idx, fk)) = reader.next()? {
                heap.push(std::cmp::Reverse((idx, fk, r)));
            }
        }
        let mut counts = vec![0u64; state.scripts.len()];
        let mut last: Option<(u32, u64)> = None;
        let mut read = 0u64;
        while let Some(std::cmp::Reverse((idx, fk, r))) = heap.pop() {
            if let Some(next) = readers[r].next()? {
                heap.push(std::cmp::Reverse((next.0, next.1, r)));
            }
            let Some(count) = counts.get_mut(idx as usize) else {
                return Err(StoreError::Corrupt("sh-totals pass edge past its scripts"));
            };
            if last != Some((idx, fk)) {
                *count += 1;
                last = Some((idx, fk));
            }
            read += 1;
            if read.is_multiple_of(SH_TOTALS_MERGE_PACE_EDGES) {
                if pacer.cancelled() || !self.sh_totals_passes() {
                    return Ok(false);
                }
                run.slept += pace.wait(pacer);
            }
        }
        for (st, n) in state.stats.iter_mut().zip(counts) {
            st.tx_count = u32::try_from(n).unwrap_or(u32::MAX);
        }
        state.runs = 0;
        self.sh_totals_pass_write(state)?;
        Ok(true)
    }

    /// Move the merged stats of the scripts still above the cap and without
    /// kept totals to the block of the kept totals and store them
    /// ([`Self::keep_sh_totals`]). `None` when cancelled, with the state at
    /// the block they came to. [`StoreError::Stale`] while the scripthash
    /// index is rebuilt.
    fn sh_totals_pass_finish(
        &self,
        state: &mut ShTotalsPassState,
        pacer: &mut dyn ShSpendPacer,
        pace: &mut ReadPace,
    ) -> Result<Option<u64>, QueryError> {
        let epoch = self.sh_epoch()?;
        let cap = self.max_sh_creates();
        let mut stats: HashMap<[u8; 32], ScriptHashChainStats> = HashMap::new();
        for (sh, st) in state.scripts.iter().zip(&state.stats) {
            if !self.sh_totals.holds(sh) && cap > 0 && self.scripthash_create_count(sh)? > cap {
                stats.insert(*sh, st.clone());
            }
        }
        // The create counts are 0 while the scripthash index is rebuilt: the
        // pass keeps its state and finishes after it.
        self.sh_epoch_holds(epoch)?;
        let mut at = state.anchor;
        let kept = self.keep_sh_totals(&mut stats, &mut at, pace, pacer);
        if !matches!(kept, Ok(Some(_))) && at != state.anchor {
            state.anchor = at;
            (state.scripts, state.stats) = std::collections::BTreeMap::from_iter(stats)
                .into_iter()
                .unzip();
            self.sh_totals_pass_write(state)?;
        }
        kept
    }

    /// Keep the position of the pass after create `fk` for the status, and
    /// log it when `phase` changed or [`SH_SPEND_PROGRESS_EVERY`] passed
    /// since the last line. Returns the line it logged.
    fn sh_totals_pass_note(
        &self,
        state: &ShTotalsPassState,
        fk: u64,
        phase: bool,
    ) -> Result<Option<String>, QueryError> {
        let at = if fk == 0 {
            Some((
                0,
                self.sh_spend_pass_at_bytes(state.last_fk, state.last_fk)?
                    .map_or(0, |(_, t)| t),
            ))
        } else {
            self.sh_spend_pass_at_bytes(fk.min(state.last_fk), state.last_fk)?
        };
        let at = at.unwrap_or((0, 0));
        let now = Instant::now();
        let mut live = self.sh_totals.pass.live();
        let cur = live.get_or_insert(ShTotalsPassLive {
            scripts: state.scripts.len() as u64,
            at,
            started: now,
            at_start: at.0,
            merging: false,
            logged: None,
        });
        cur.at = at;
        cur.merging = state.merging();
        let due = phase
            || cur
                .logged
                .is_none_or(|t| now.saturating_duration_since(t) >= SH_SPEND_PROGRESS_EVERY);
        if !due {
            return Ok(None);
        }
        cur.logged = Some(now);
        let line = pass_line(cur, state.runs, now);
        drop(live);
        rbitcoin_log::info!("{line}");
        Ok(Some(line))
    }

    /// The kept totals' readiness; `None` without `--sh-totals`. Reads
    /// memory only.
    pub fn sh_totals_progress(&self) -> Option<ShTotalsProgress> {
        self.sh_totals_progress_at(Instant::now())
    }

    /// [`Self::sh_totals_progress`] with the time the rate is taken at.
    #[doc(hidden)]
    pub fn sh_totals_progress_at(&self, now: Instant) -> Option<ShTotalsProgress> {
        if !self.sh_totals_enabled() {
            return None;
        }
        let pass = (*self.sh_totals.pass.live()).map(|l| ShTotalsPassProgress {
            scripts: l.scripts,
            done: l.at.0,
            total: l.at.1,
            eta: live_eta(&l, now),
            merging: l.merging,
        });
        let skipped = self.sh_spend.snapshot().map_or(0, |keys| {
            keys.keys
                .keys()
                .filter(|sh| self.sh_seed_skip_known(sh))
                .count() as u64
        });
        Some(ShTotalsProgress {
            kept: self.sh_totals.kept_len() as u64,
            skipped,
            pass,
        })
    }
}
