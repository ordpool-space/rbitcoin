//! The sequential history pass of the spend index.
//!
//! One pass fills the histories of a fixed set of tracked scripts, the
//! pass's scripts, at once. It reads every output of the chain in fk order,
//! the same order `txout.body` and `spent.body` hold them in: `create.loc`
//! gives each create its `txout.body` range and its first `spent.body`
//! slot, and the slot of output `vout` is the one `vout` slots after it.
//! For each chunk of [`SH_SPEND_PASS_CHUNK`] creates the pass
//!
//! 1. reads the chunk's `txout.body` range in one span and hashes every
//!    output script (`TxTable::for_each_script_hashes_in_fk_span`);
//! 2. reads the spend slot of each output paying a pass script through the
//!    reader the join uses (`TxTable::get_spender_meta_at_abs_batch`: the
//!    spend delta first, `spent.body` only on a page a fold wrote), and the
//!    multi-spender list (`spent.ovf`) for a slot flagged `MULTI_SPENDER`;
//! 3. keeps each spender that is confirmed-strong at or below the script's
//!    `live_from` of that moment, as an edge (script index, spender fk).
//!
//! An output script that is not a pass script but has a pass script's head
//! word (`Query::sh_same_head_word`) shares that script's create list; the
//! chunk tracks it if it is not tracked.
//!
//! A script's history list takes spender fks in ascending order only, and
//! the pass meets them in create order. So edges collect in RAM up to
//! [`SH_SPEND_PASS_SPILL_EDGES`], then go sorted and deduplicated into a run
//! file under [`SH_SPEND_PASS_DIR`]. After the last create a merge of the
//! runs hands each script its spenders in fk order to
//! `Query::sh_spend_history_append`, which checks each one again against
//! the `live_from` of that moment, and marks the script done.
//!
//! The pass is resumable. Its state file names the scripts, the last fk the
//! pass reads (the highest connected fk when it started, so every create at
//! or below any of its scripts' `live_from` is in range) and the next fk
//! not yet in a run. The state moves only after a run is synced, so a
//! restart reads again from the first create whose edges were only in RAM.
//! In the merge, a script already marked done is skipped and any other has
//! its list emptied before it is filled.
//!
//! Scripts tracked after the pass started are not in it; a later round
//! takes them.

use super::*;
use crate::sh_spend_backfill::{throttle_wait, ShSpendBackfillThrottle, ShSpendPacer};
use crate::sh_spend_index::{ShSpendKeys, ShSpendPhase, ShSpendSweepAt};
use rbitcoin_store::durability::Durable as _;
use rbitcoin_store::{output_flags, spent_abs};
use std::collections::BinaryHeap;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering as AtomicOrdering;
use std::time::{Duration, Instant};

/// Directory of the pass state and its runs, next to the scripthash head.
pub const SH_SPEND_PASS_DIR: &str = "scripthash_spend.pass";
const SH_SPEND_PASS_STATE: &str = "state";
const SH_SPEND_PASS_MAGIC: &[u8; 8] = b"SHSPPAS1";
/// Header: magic, last fk, next fk, runs, script count.
const SH_SPEND_PASS_HEAD_LEN: usize = 8 + 8 + 8 + 4 + 4;
/// Creates per read step of the pass.
pub const SH_SPEND_PASS_CHUNK: u64 = 65_536;
/// Edges held in RAM before they go to a run: 16 B each, so 128 MiB.
pub const SH_SPEND_PASS_SPILL_EDGES: usize = 1 << 23;
/// Bytes of one edge in a run file: script index (u32), spender fk (u64).
pub const SH_SPEND_PASS_EDGE_LEN: usize = 4 + 8;
/// Read buffer of each run in the merge.
const SH_SPEND_PASS_MERGE_BUF: usize = 256 * 1024;

/// The persisted state of a pass.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShSpendPassState {
    /// The last fk the pass reads.
    pub last_fk: u64,
    /// The first fk whose edges are not yet in a run. Past `last_fk` the
    /// pass merges.
    pub next_fk: u64,
    /// Run files `run.0` to `run.<runs-1>`.
    pub runs: u32,
    /// The pass's scripts, sorted; an edge names one by its index here.
    pub scripts: Vec<[u8; 32]>,
}

impl ShSpendPassState {
    #[doc(hidden)]
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(SH_SPEND_PASS_HEAD_LEN + self.scripts.len() * 32);
        buf.extend_from_slice(SH_SPEND_PASS_MAGIC);
        buf.extend_from_slice(&self.last_fk.to_le_bytes());
        buf.extend_from_slice(&self.next_fk.to_le_bytes());
        buf.extend_from_slice(&self.runs.to_le_bytes());
        buf.extend_from_slice(&(self.scripts.len() as u32).to_le_bytes());
        for sh in &self.scripts {
            buf.extend_from_slice(sh);
        }
        buf
    }

    #[doc(hidden)]
    pub fn decode(buf: &[u8]) -> Option<Self> {
        let head = buf.get(..SH_SPEND_PASS_HEAD_LEN)?;
        if &head[..8] != SH_SPEND_PASS_MAGIC {
            return None;
        }
        let u64_at = |at: usize| u64::from_le_bytes(head[at..at + 8].try_into().unwrap());
        let u32_at = |at: usize| u32::from_le_bytes(head[at..at + 4].try_into().unwrap());
        let n = u32_at(28) as usize;
        let body = &buf[SH_SPEND_PASS_HEAD_LEN..];
        if body.len() != n.checked_mul(32)? {
            return None;
        }
        let scripts: Vec<[u8; 32]> = body.as_chunks::<32>().0.to_vec();
        if scripts.windows(2).any(|w| w[0] >= w[1]) {
            return None;
        }
        Some(Self {
            last_fk: u64_at(8),
            next_fk: u64_at(16),
            runs: u32_at(24),
            scripts,
        })
    }

    /// The pass has read its last create.
    pub fn merging(&self) -> bool {
        self.next_fk > self.last_fk
    }
}

/// The pass under way, for `getindexinfo`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShSpendPassInfo {
    pub scripts: u64,
    pub next_fk: u64,
    pub last_fk: u64,
    pub runs: u32,
    pub merging: bool,
}

/// What one call of [`Query::sh_spend_history_pass`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShSpendPassRun {
    /// Creates read.
    pub creates: u64,
    /// Outputs paying a pass script.
    pub outs: u64,
    /// Spenders kept as edges, before the run's deduplication.
    pub edges: u64,
    /// Runs written.
    pub runs: u32,
    /// Bytes written to runs.
    pub run_bytes: u64,
    /// Scripts the merge completed.
    pub scripts_done: u64,
    /// Spending transactions the merge appended.
    pub spenders: u64,
    pub read_bytes: u64,
    pub slept: Duration,
    pub elapsed: Duration,
    /// Every pass script is done and the pass files are gone.
    pub done: bool,
}

pub(crate) fn run_path(dir: &Path, i: u32) -> PathBuf {
    dir.join(format!("run.{i}"))
}

/// Sort, deduplicate and write `edges` (script index in the high 64 bits,
/// spender fk in the low) as a synced run file. Its bytes.
pub(crate) fn write_run(path: &Path, edges: &mut Vec<u128>) -> Result<u64, QueryError> {
    edges.sort_unstable();
    edges.dedup();
    let file = std::fs::File::create(path).map_err(|e| StoreError::io(path, e))?;
    let mut w = BufWriter::with_capacity(1 << 20, file);
    for e in edges.iter() {
        let idx = (*e >> 64) as u32;
        let fk = *e as u64;
        w.write_all(&idx.to_le_bytes())
            .and_then(|_| w.write_all(&fk.to_le_bytes()))
            .map_err(|e| StoreError::io(path, e))?;
    }
    let file = w
        .into_inner()
        .map_err(|e| StoreError::io(path, e.into_error()))?;
    file.durable_sync_all()
        .map_err(|e| StoreError::io(path, e))?;
    let bytes = (edges.len() * SH_SPEND_PASS_EDGE_LEN) as u64;
    edges.clear();
    Ok(bytes)
}

/// One run in the merge.
pub(crate) struct RunReader {
    r: BufReader<std::fs::File>,
    path: PathBuf,
}

impl RunReader {
    /// Open the run at `path` for a merge.
    pub(crate) fn open(path: PathBuf) -> Result<Self, QueryError> {
        let f = std::fs::File::open(&path).map_err(|e| StoreError::io(&path, e))?;
        Ok(Self {
            r: BufReader::with_capacity(SH_SPEND_PASS_MERGE_BUF, f),
            path,
        })
    }

    pub(crate) fn next(&mut self) -> Result<Option<(u32, u64)>, QueryError> {
        let mut buf = [0u8; SH_SPEND_PASS_EDGE_LEN];
        let mut got = 0;
        while got < buf.len() {
            match self.r.read(&mut buf[got..]) {
                Ok(0) => break,
                Ok(n) => got += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(StoreError::io(&self.path, e)),
            }
        }
        match got {
            0 => Ok(None),
            SH_SPEND_PASS_EDGE_LEN => Ok(Some((
                u32::from_le_bytes(buf[..4].try_into().unwrap()),
                u64::from_le_bytes(buf[4..].try_into().unwrap()),
            ))),
            _ => Err(StoreError::Corrupt("sh-spend pass run short")),
        }
    }
}

impl Query {
    fn sh_spend_pass_dir(&self) -> PathBuf {
        self.store.path().join(SH_SPEND_PASS_DIR)
    }

    fn sh_spend_pass_state(&self) -> Result<Option<ShSpendPassState>, QueryError> {
        let path = self.sh_spend_pass_dir().join(SH_SPEND_PASS_STATE);
        match std::fs::read(&path) {
            Ok(buf) => match ShSpendPassState::decode(&buf) {
                Some(s) => Ok(Some(s)),
                None => Err(StoreError::Corrupt("sh-spend pass state")),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(StoreError::io(&path, e)),
        }
    }

    fn sh_spend_pass_write(&self, state: &ShSpendPassState) -> Result<(), QueryError> {
        rbitcoin_store::file::write_synced_tmp_rename(
            &self.sh_spend_pass_dir().join(SH_SPEND_PASS_STATE),
            &state.encode(),
        )?;
        Ok(())
    }

    /// A pass is under way.
    pub fn sh_spend_pass_pending(&self) -> Result<bool, QueryError> {
        Ok(self.sh_spend_pass_state()?.is_some())
    }

    /// The pass under way, `None` without one or when its state does not
    /// read.
    pub fn sh_spend_pass_info(&self) -> Option<ShSpendPassInfo> {
        let s = self.sh_spend_pass_state().ok().flatten()?;
        Some(ShSpendPassInfo {
            scripts: s.scripts.len() as u64,
            next_fk: s.next_fk,
            last_fk: s.last_fk,
            runs: s.runs,
            merging: s.merging(),
        })
    }

    /// Start a pass over `scripts` (sorted, tracked, history not done):
    /// under the appender lock, write the keys file and then the state, with
    /// the highest connected fk as the last one to read. The merge empties
    /// each script's history list before it fills it.
    pub fn sh_spend_pass_start(&self, scripts: &[[u8; 32]]) -> Result<(), QueryError> {
        let dir = self.sh_spend_pass_dir();
        let _appender = self.sh.appender.lock().unwrap();
        if !self.sh_spend_index_enabled() {
            return Ok(());
        }
        // The keys file names every pass script before the state does.
        self.persist_sh_spend_inner()?;
        match std::fs::remove_dir_all(&dir) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(StoreError::io(&dir, e))
            }
            _ => {}
        }
        std::fs::create_dir_all(&dir).map_err(|e| StoreError::io(&dir, e))?;
        let state = ShSpendPassState {
            last_fk: self.store.fence_max_connected_fk(),
            next_fk: 1,
            runs: 0,
            scripts: scripts.to_vec(),
        };
        self.sh_spend_pass_write(&state)?;
        rbitcoin_log::info!(
            "sh-spend-index: history pass started scripts={} last_fk={}",
            state.scripts.len(),
            state.last_fk
        );
        Ok(())
    }

    /// The pass read's position after create `fk` and its end after
    /// `last_fk`: the bytes of `txout.body` plus `spent.body` up to the end
    /// of each create, from `create.loc`.
    #[doc(hidden)]
    pub fn sh_spend_pass_at_bytes(
        &self,
        fk: u64,
        last_fk: u64,
    ) -> Result<Option<(u64, u64)>, QueryError> {
        let pairs = self
            .store
            .txs
            .create_loc
            .range_batch(&[Fk(fk), Fk(last_fk)])?;
        let end = |p: &Option<rbitcoin_store::CreateLocPair>| {
            p.map(|p| p.txout.0 + p.txout.1 + p.spent.0 + p.spent.1)
        };
        Ok(
            match (pairs.first().and_then(end), pairs.get(1).and_then(end)) {
                (Some(at), Some(total)) => Some((at, total)),
                _ => None,
            },
        )
    }

    /// Edges of creates `first..=last`: for each output paying a pass
    /// script, its spenders confirmed-strong at or below that script's
    /// `live_from` now. Returns (outputs paying a pass script, edges).
    /// Output scripts with a pass script's head word that are not pass
    /// scripts are tracked.
    #[doc(hidden)]
    pub fn sh_spend_pass_chunk(
        &self,
        index: &HashMap<[u8; 32], u32>,
        live_from: &[Option<u32>],
        first: u64,
        last: u64,
        edges: &mut Vec<u128>,
    ) -> Result<(u64, u64), QueryError> {
        use rbitcoin_store::scripthash_layout::head_key_from_full;
        use rbitcoin_store::scripthash_mphf::mix_key16;
        let mut tags: HashMap<u64, Vec<[u8; 32]>> = HashMap::new();
        for sh in index.keys() {
            tags.entry(mix_key16(&head_key_from_full(sh)))
                .or_default()
                .push(*sh);
        }
        let mut near: Vec<([u8; 32], u64)> = Vec::new();
        let fks: Vec<Fk> = (first..=last).map(Fk).collect();
        let mut locs = Vec::with_capacity(fks.len());
        for pair in self.store.txs.create_loc.range_batch(&fks)? {
            locs.push(pair.ok_or(StoreError::Corrupt(
                "invariant: create.loc missing in sh-spend pass",
            ))?);
        }
        let mut hits: Vec<(Fk, u32, u32)> = Vec::new();
        let mut seen = 0u64;
        let mut cur = Fk::NULL;
        let mut vout = 0u32;
        self.store
            .txs
            .for_each_script_hashes_in_fk_span(first, last, |fk, sh| {
                if fk != cur {
                    cur = fk;
                    vout = 0;
                }
                if let Some(&i) = index.get(&sh) {
                    hits.push((fk, vout, i));
                } else {
                    let tag = mix_key16(&head_key_from_full(&sh));
                    if tags.contains_key(&tag) && !near.iter().any(|(n, _)| *n == sh) {
                        near.push((sh, tag));
                    }
                }
                vout += 1;
                seen += 1;
                Ok(())
            })?;
        let outs: u64 = locs.iter().map(|p| u64::from(p.n_out)).sum();
        if seen != outs {
            return Err(StoreError::Corrupt("invariant: sh-spend pass output count"));
        }
        let mut siblings = Vec::new();
        for (sh, tag) in &near {
            for s in tags.get(tag).into_iter().flatten() {
                if self.sh_same_head_word(s, sh)? {
                    siblings.push(*sh);
                    break;
                }
            }
        }
        self.sh_spend_track_siblings(&siblings)?;
        let abs: Vec<u64> = hits
            .iter()
            .map(|(fk, vout, _)| spent_abs(locs[(fk.0 - first) as usize].spent.0, *vout))
            .collect();
        let metas = self.store.txs.get_spender_meta_at_abs_batch(&abs)?;
        let before = edges.len();
        for ((fk, vout, i), meta) in hits.iter().zip(metas) {
            let Some(l) = live_from[*i as usize] else {
                continue;
            };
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
                if self.store.is_confirmed_strong_at(s, Some(l))? {
                    edges.push((u128::from(*i) << 64) | u128::from(s.0));
                }
            }
        }
        Ok((hits.len() as u64, (edges.len() - before) as u64))
    }

    /// Run the pass under way until it is done or `pacer` is cancelled: read
    /// the creates from the state's next fk to its last, then merge. Paced
    /// after each chunk and each merged script as the per-script backfill
    /// is. Does nothing without a pass, and stops before it reads anything
    /// while spend slots at or below a script's `live_from` are unwritten
    /// ([`Self::sh_spend_backfill_round`] runs it again).
    pub fn sh_spend_history_pass(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<ShSpendPassRun, QueryError> {
        let t0 = Instant::now();
        let mut run = ShSpendPassRun::default();
        let Some(mut state) = self.sh_spend_pass_state()? else {
            return Ok(run);
        };
        // Once is enough: a block published later is above every `live_from`.
        let live_from = self.sh_spend_pass_live_from(&state.scripts);
        if let Some(top) = live_from.into_iter().flatten().max() {
            if let Err(e) = self.spend_slots_written(top) {
                rbitcoin_log::info!("sh-spend-index: history pass waits ({e})");
                return Ok(run);
            }
        }
        let dir = self.sh_spend_pass_dir();
        let start = pacer.io();
        let mut pace = |pacer: &mut dyn ShSpendPacer, run: &mut ShSpendPassRun| {
            let read = match (start, pacer.io()) {
                (Some(a), Some(b)) => b.since(a).read_bytes,
                _ => 0,
            };
            let wait = throttle_wait(read, pacer.elapsed(), throttle.read_kib_s) + throttle.pause;
            if !wait.is_zero() {
                pacer.sleep(wait);
                run.slept += wait;
            }
        };
        let index: HashMap<[u8; 32], u32> = state
            .scripts
            .iter()
            .enumerate()
            .map(|(i, sh)| (*sh, i as u32))
            .collect();
        let chunk = match self.sh_spend.pass_chunk.load(AtomicOrdering::Relaxed) {
            0 => SH_SPEND_PASS_CHUNK,
            n => n,
        };
        let spill = match self.sh_spend.pass_spill.load(AtomicOrdering::Relaxed) {
            0 => SH_SPEND_PASS_SPILL_EDGES as u64,
            n => n,
        };
        let mut edges: Vec<u128> = Vec::new();
        let mut cancelled = false;
        let mut cursor = state.next_fk.max(1);
        while cursor <= state.last_fk {
            if pacer.cancelled() || !self.sh_spend_index_enabled() {
                cancelled = true;
                break;
            }
            let first = cursor;
            let last = (first + chunk - 1).min(state.last_fk);
            cursor = last + 1;
            let live_from = self.sh_spend_pass_live_from(&state.scripts);
            let (outs, n) =
                self.sh_spend_pass_chunk(&index, &live_from, first, last, &mut edges)?;
            run.creates += last - first + 1;
            run.outs += outs;
            run.edges += n;
            let end = last == state.last_fk;
            if edges.len() as u64 >= spill || end {
                run.run_bytes += write_run(&run_path(&dir, state.runs), &mut edges)?;
                run.runs += 1;
                state.runs += 1;
                state.next_fk = last + 1;
                self.sh_spend_pass_write(&state)?;
                rbitcoin_log::info!(
                    "sh-spend-index: history pass run {} written next_fk={} last_fk={}",
                    state.runs,
                    state.next_fk,
                    state.last_fk
                );
            }
            self.sh_spend_progress_now(
                ShSpendPhase::Pass,
                self.sh_spend_pass_at_bytes(last, state.last_fk)?,
            );
            pace(pacer, &mut run);
        }
        if !cancelled && state.merging() {
            cancelled = self.sh_spend_pass_merge(&state, &dir, &mut run, &mut pace, pacer)?;
        }
        if !cancelled {
            match std::fs::remove_dir_all(&dir) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    return Err(StoreError::io(&dir, e))
                }
                _ => {}
            }
            run.done = true;
        }
        run.elapsed = t0.elapsed();
        run.read_bytes = match (start, pacer.io()) {
            (Some(a), Some(b)) => b.since(a).read_bytes,
            _ => 0,
        };
        let work = &self.sh_spend.work;
        work.history_read_bytes
            .fetch_add(run.read_bytes, AtomicOrdering::Relaxed);
        work.history_ns
            .fetch_add(run.elapsed.as_nanos() as u64, AtomicOrdering::Relaxed);
        rbitcoin_log::info!(
            "sh-spend-index: history pass {} creates={} outs={} edges={} runs={} run_bytes={} \
             scripts_done={} spenders={} read_bytes={} slept_ms={} elapsed_ms={}",
            if run.done { "done" } else { "stopped" },
            run.creates,
            run.outs,
            run.edges,
            run.runs,
            run.run_bytes,
            run.scripts_done,
            run.spenders,
            run.read_bytes,
            run.slept.as_millis(),
            run.elapsed.as_millis()
        );
        Ok(run)
    }

    /// `live_from` of each pass script that is tracked and not done.
    fn sh_spend_pass_live_from(&self, scripts: &[[u8; 32]]) -> Vec<Option<u32>> {
        scripts
            .iter()
            .map(|sh| self.sh_spend_live_from_pending(sh))
            .collect()
    }

    /// Merge the runs and fill each pass script's history. `true` when
    /// cancelled.
    fn sh_spend_pass_merge(
        &self,
        state: &ShSpendPassState,
        dir: &Path,
        run: &mut ShSpendPassRun,
        pace: &mut dyn FnMut(&mut dyn ShSpendPacer, &mut ShSpendPassRun),
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<bool, QueryError> {
        let mut readers = Vec::with_capacity(state.runs as usize);
        for i in 0..state.runs {
            readers.push(RunReader::open(run_path(dir, i))?);
        }
        let mut heap = BinaryHeap::new();
        for (r, reader) in readers.iter_mut().enumerate() {
            if let Some((idx, fk)) = reader.next()? {
                heap.push(std::cmp::Reverse((idx, fk, r)));
            }
        }
        let mut chunk: Vec<Fk> = Vec::new();
        // The merge's position: tracked scripts with a complete history,
        // of all tracked, counted once here and then per script it marks.
        let (mut done, tracked) = self
            .sh_spend_info()
            .map_or((0, 0), |i| (i.history_done, i.tracked));
        for (idx, sh) in state.scripts.iter().enumerate() {
            let idx = idx as u32;
            if pacer.cancelled() || !self.sh_spend_index_enabled() {
                return Ok(true);
            }
            self.sh_spend_progress_now(ShSpendPhase::Merge, Some((done, tracked.max(done))));
            let pending = self.sh_spend_live_from_pending(sh).is_some();
            if pending {
                let _appender = self.sh.appender.lock().unwrap();
                if !self.sh_spend_history_clear_locked(sh)? {
                    return Ok(true);
                }
            }
            let mut last: Option<u64> = None;
            let mut appended = Some(0u64);
            while let Some(std::cmp::Reverse((i, fk, r))) = heap.peek().copied() {
                if i != idx {
                    break;
                }
                heap.pop();
                if let Some(next) = readers[r].next()? {
                    heap.push(std::cmp::Reverse((next.0, next.1, r)));
                }
                if !pending || last == Some(fk) {
                    continue;
                }
                last = Some(fk);
                chunk.push(Fk(fk));
                if chunk.len() == SH_SPEND_PASS_CHUNK as usize {
                    appended = add(appended, self.sh_spend_history_append(sh, &chunk)?);
                    chunk.clear();
                }
            }
            if !pending {
                continue;
            }
            appended = add(appended, self.sh_spend_history_append(sh, &chunk)?);
            chunk.clear();
            if let Some(n) = appended {
                if self.sh_spend_history_mark_done(sh)?.is_some() {
                    done += 1;
                    run.scripts_done += 1;
                    run.spenders += n;
                    rbitcoin_log::debug!(
                        Query,
                        "sh-spend-index: history pass script {} of {} done spenders={}",
                        idx + 1,
                        state.scripts.len(),
                        n
                    );
                }
            }
            pace(pacer, run);
        }
        if let Some(std::cmp::Reverse((i, _, _))) = heap.peek() {
            if *i as usize >= state.scripts.len() {
                return Err(StoreError::Corrupt("sh-spend pass edge past its scripts"));
            }
        }
        Ok(false)
    }
}

/// Chunks of the sibling sweep between two writes of the keys file.
pub const SH_SPEND_SWEEP_PERSIST_CHUNKS: u64 = 64;

/// What one call of [`Query::sh_spend_sibling_sweep`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShSpendSweepRun {
    /// Creates read.
    pub creates: u64,
    /// Scripts the sweep tracked.
    pub tracked: u64,
    pub read_bytes: u64,
    pub slept: Duration,
    pub elapsed: Duration,
    /// The sweep ended, or none was pending.
    pub done: bool,
}

impl Query {
    /// The bytes the sibling sweep reads for creates `1..=last_fk`:
    /// `txout.body` through the end of create `last_fk`, and
    /// [`rbitcoin_store::create_loc::SLOT`] bytes of `create.loc` per
    /// create. `None` when `create.loc` has no `last_fk`.
    pub fn sh_spend_sweep_bytes(&self, last_fk: u64) -> Result<Option<u64>, QueryError> {
        if last_fk == 0 {
            return Ok(Some(0));
        }
        let pairs = self.store.txs.create_loc.range_batch(&[Fk(last_fk)])?;
        Ok(pairs.first().copied().flatten().map(|p| {
            (p.txout.0 + p.txout.1)
                .saturating_add(last_fk.saturating_mul(rbitcoin_store::create_loc::SLOT))
        }))
    }

    /// Run the sibling sweep ([`ShSpendSweepAt`]) until it ends or `pacer`
    /// is cancelled. Its first call fixes the last fk and logs the bytes
    /// the sweep reads and their time at the read budget. Per chunk of
    /// [`SH_SPEND_PASS_CHUNK`] creates it hashes every output script, as
    /// the history pass does, and tracks each output script that is not
    /// tracked and has a tracked script's head word
    /// ([`Query::sh_same_head_word`]); its position goes to the keys file
    /// every [`SH_SPEND_SWEEP_PERSIST_CHUNKS`] chunks, so a restart reads
    /// again from there. Paced as the pass is. Does nothing without a
    /// pending sweep.
    pub fn sh_spend_sibling_sweep(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<ShSpendSweepRun, QueryError> {
        let t0 = Instant::now();
        let mut run = ShSpendSweepRun::default();
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(run);
        };
        let Some(mut at) = self.sh_spend_sweep_begin(&keys, throttle)? else {
            run.done = keys.sibling_sweep.is_none();
            return Ok(run);
        };
        let tags = sweep_tags(&keys);
        let chunk = match self.sh_spend.pass_chunk.load(AtomicOrdering::Relaxed) {
            0 => SH_SPEND_PASS_CHUNK,
            n => n,
        };
        let start = pacer.io();
        let mut chunks = 0u64;
        let mut cancelled = false;
        while at.next_fk <= at.last_fk {
            if pacer.cancelled()
                || !self.sh_spend_sweep_step(&tags, &mut at, chunk, &mut run, &mut chunks)?
            {
                cancelled = true;
                break;
            }
            run.slept += sweep_pace(pacer, start, throttle);
        }
        run.done = if cancelled {
            self.sh_spend_sweep_note(Some(at), true)?;
            false
        } else {
            self.sh_spend_sweep_note(None, true)?
        };
        run.elapsed = t0.elapsed();
        run.read_bytes = match (start, pacer.io()) {
            (Some(a), Some(b)) => b.since(a).read_bytes,
            _ => 0,
        };
        log_sweep_end(&run, at);
        Ok(run)
    }

    /// The sweep's position, its last fk fixed on its first call, after
    /// the line naming the bytes it reads and their time at the budget.
    /// `None` without a pending sweep or with the index off.
    fn sh_spend_sweep_begin(
        &self,
        keys: &ShSpendKeys,
        throttle: ShSpendBackfillThrottle,
    ) -> Result<Option<ShSpendSweepAt>, QueryError> {
        let Some(mut at) = keys.sibling_sweep else {
            return Ok(None);
        };
        if at.last_fk == 0 {
            at = ShSpendSweepAt {
                next_fk: 1,
                last_fk: self.store.fence_max_connected_fk(),
            };
            if !self.sh_spend_sweep_note(Some(at), true)? {
                return Ok(None);
            }
        }
        let bytes = self.sh_spend_sweep_bytes(at.last_fk)?;
        let done = self.sh_spend_sweep_bytes(at.next_fk.saturating_sub(1))?;
        let eta = match (bytes, done) {
            (Some(b), Some(d)) if throttle.read_kib_s > 0 => {
                (b.saturating_sub(d) / (throttle.read_kib_s * 1024)).to_string()
            }
            _ => "unknown".to_string(),
        };
        rbitcoin_log::info!(
            "sh-spend-index: sibling sweep scripts={} next_fk={} last_fk={} bytes={} \
             read_kib_s={} eta_s={eta}",
            keys.keys.len(),
            at.next_fk,
            at.last_fk,
            bytes.map_or("unknown".to_string(), |b| b.to_string()),
            throttle.read_kib_s
        );
        Ok(Some(at))
    }

    /// One chunk of the sweep from `at.next_fk`: track the siblings it
    /// finds, move `at`, and write the keys file every
    /// [`SH_SPEND_SWEEP_PERSIST_CHUNKS`] chunks. `false` when the index
    /// went off.
    fn sh_spend_sweep_step(
        &self,
        tags: &HashMap<u64, Vec<[u8; 32]>>,
        at: &mut ShSpendSweepAt,
        chunk: u64,
        run: &mut ShSpendSweepRun,
        chunks: &mut u64,
    ) -> Result<bool, QueryError> {
        let first = at.next_fk.max(1);
        let last = (first + chunk - 1).min(at.last_fk);
        let siblings = self.sh_spend_sweep_chunk(tags, first, last)?;
        let before = self.sh_spend.tracked_len();
        self.sh_spend_track_siblings(&siblings)?;
        run.tracked += self.sh_spend.tracked_len().saturating_sub(before) as u64;
        run.creates += last - first + 1;
        at.next_fk = last + 1;
        *chunks += 1;
        let persist = (*chunks).is_multiple_of(SH_SPEND_SWEEP_PERSIST_CHUNKS);
        if !self.sh_spend_sweep_note(Some(*at), persist)? {
            return Ok(false);
        }
        self.sh_spend_progress_now(
            ShSpendPhase::Sweep,
            self.sh_spend_sweep_bytes(last)?
                .zip(self.sh_spend_sweep_bytes(at.last_fk)?),
        );
        Ok(true)
    }

    /// The output scripts of creates `first..=last` that are not tracked
    /// and have the head word of a script in `tags` (tracked scripts by
    /// their `mix_key16`). Every create's outputs are read, or it is an
    /// error.
    fn sh_spend_sweep_chunk(
        &self,
        tags: &HashMap<u64, Vec<[u8; 32]>>,
        first: u64,
        last: u64,
    ) -> Result<Vec<[u8; 32]>, QueryError> {
        use rbitcoin_store::scripthash_layout::head_key_from_full;
        use rbitcoin_store::scripthash_mphf::mix_key16;
        let fks: Vec<Fk> = (first..=last).map(Fk).collect();
        let mut outs = 0u64;
        for pair in self.store.txs.create_loc.range_batch(&fks)? {
            outs += u64::from(
                pair.ok_or(StoreError::Corrupt(
                    "invariant: create.loc missing in sh-spend sweep",
                ))?
                .n_out,
            );
        }
        let mut near: Vec<([u8; 32], u64)> = Vec::new();
        let mut seen = 0u64;
        self.store
            .txs
            .for_each_script_hashes_in_fk_span(first, last, |_fk, sh| {
                seen += 1;
                let tag = mix_key16(&head_key_from_full(&sh));
                if tags.get(&tag).is_some_and(|g| !g.contains(&sh))
                    && !near.iter().any(|(n, _)| *n == sh)
                {
                    near.push((sh, tag));
                }
                Ok(())
            })?;
        if seen != outs {
            return Err(StoreError::Corrupt(
                "invariant: sh-spend sweep output count",
            ));
        }
        let mut siblings = Vec::new();
        for (sh, tag) in &near {
            for s in tags.get(tag).into_iter().flatten() {
                if self.sh_same_head_word(s, sh)? {
                    siblings.push(*sh);
                    break;
                }
            }
        }
        Ok(siblings)
    }

    /// Set the sibling sweep in the keys, under the appender lock, and
    /// write the keys file when `persist`. `false` when the index is off.
    fn sh_spend_sweep_note(
        &self,
        at: Option<ShSpendSweepAt>,
        persist: bool,
    ) -> Result<bool, QueryError> {
        let _appender = self.sh.appender.lock().unwrap();
        if !self.sh_spend_index_enabled() {
            return Ok(false);
        }
        {
            let mut g = self.sh_spend.keys_write();
            let Some(k) = g.as_mut() else {
                return Ok(false);
            };
            k.sibling_sweep = at;
        }
        self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
        if persist {
            self.persist_sh_spend_inner()?;
        }
        Ok(true)
    }
}

/// The tracked scripts by their `mix_key16`.
fn sweep_tags(keys: &ShSpendKeys) -> HashMap<u64, Vec<[u8; 32]>> {
    use rbitcoin_store::scripthash_layout::head_key_from_full;
    use rbitcoin_store::scripthash_mphf::mix_key16;
    let mut tags: HashMap<u64, Vec<[u8; 32]>> = HashMap::new();
    for sh in keys.keys.keys() {
        tags.entry(mix_key16(&head_key_from_full(sh)))
            .or_default()
            .push(*sh);
    }
    tags
}

/// Sleep for the read budget and the pause, as the pass does; the time
/// slept.
pub(crate) fn sweep_pace(
    pacer: &mut dyn ShSpendPacer,
    start: Option<crate::sh_spend_backfill::ProcIo>,
    throttle: ShSpendBackfillThrottle,
) -> Duration {
    let read = match (start, pacer.io()) {
        (Some(a), Some(b)) => b.since(a).read_bytes,
        _ => 0,
    };
    let wait = throttle_wait(read, pacer.elapsed(), throttle.read_kib_s) + throttle.pause;
    if !wait.is_zero() {
        pacer.sleep(wait);
    }
    wait
}

fn log_sweep_end(run: &ShSpendSweepRun, at: ShSpendSweepAt) {
    rbitcoin_log::info!(
        "sh-spend-index: sibling sweep {} creates={} tracked={} next_fk={} last_fk={} \
         read_bytes={} slept_ms={} elapsed_ms={}",
        if run.done { "done" } else { "stopped" },
        run.creates,
        run.tracked,
        at.next_fk,
        at.last_fk,
        run.read_bytes,
        run.slept.as_millis(),
        run.elapsed.as_millis()
    );
}

fn add(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    Some(a? + b?)
}
