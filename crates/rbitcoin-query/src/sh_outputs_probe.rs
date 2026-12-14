//! The dry run of the extra-outputs count (`--sh-outputs-probe`).
//!
//! A script's create count counts each transaction paying it once; an
//! unpaged read counts every output paying it against `--max-sh-creates`.
//! A transaction that pays a script several times adds one create and
//! several outputs, so a script at or below the cap in creates can be
//! above it in outputs, and the census, which counts creates, does not
//! list it.
//!
//! The probe reads every output of the chain once, in fk order, in chunks
//! of [`SH_SPEND_PASS_CHUNK`] creates, as the sibling sweep does
//! (`TxTable::for_each_script_hashes_in_fk_span`), paced as the sweep is.
//! For each transaction it keeps, per script it pays more than once, the
//! outputs beyond the first: the script's extra outputs. A script's outputs
//! are its creates plus its extra outputs. After the last create it reads
//! the create count of every script in the map and counts the ones at or
//! below the cap in creates and above it in outputs. It writes nothing.
//!
//! The map holds one entry per script some transaction pays twice or more,
//! so at most half the outputs read; the report gives its entries and the
//! bytes of its table ([`sh_outputs_table_bytes`]).

use super::*;
use crate::sh_spend_backfill::{ShSpendBackfillThrottle, ShSpendPacer};
use crate::sh_spend_history::{sweep_pace, SH_SPEND_PASS_CHUNK};
use std::time::{Duration, Instant};

/// Create counts read between two paces of the probe's last step.
const SH_OUTPUTS_COUNT_STEP: usize = 4096;

/// The bytes of a [`HashMap`] table of `capacity` entries of `entry` bytes:
/// one slot and one control byte per bucket, without the table's fixed tail
/// of one control group (at most 16 bytes) and its alignment padding. The
/// buckets follow the std table's sizing: a power of two of which seven
/// eighths are usable, or `capacity + 1` below eight.
#[doc(hidden)]
pub fn sh_outputs_table_bytes(capacity: usize, entry: usize) -> u64 {
    let buckets = match capacity {
        0 => 0,
        c if c < 8 => c + 1,
        c => c / 7 * 8,
    };
    (buckets as u64).saturating_mul(entry as u64 + 1)
}

/// What one run of [`Query::sh_outputs_probe`] read and found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShOutputsProbeReport {
    /// `--max-sh-creates` the scripts were compared with.
    pub cap: u32,
    /// The last fk the probe reads: the highest connected fk at its start.
    pub last_fk: u64,
    /// Creates read.
    pub creates: u64,
    /// Outputs read.
    pub outputs: u64,
    /// Scripts with extra outputs: the map's entries.
    pub entries: u64,
    /// Extra outputs of all scripts.
    pub extra: u64,
    /// The map's capacity at the end, when it was largest.
    pub capacity: u64,
    /// [`sh_outputs_table_bytes`] of that capacity.
    pub table_bytes: u64,
    /// Scripts at or below the cap in creates and above it in outputs.
    pub over_cap: u64,
    /// The most outputs one of those scripts has; 0 without one.
    pub over_cap_max_outputs: u64,
    /// Process read bytes during the probe, when the platform reports them.
    pub read_bytes: Option<u64>,
    pub slept: Duration,
    pub elapsed: Duration,
    /// The pacer was cancelled before the probe ended; the counts cover
    /// what it read.
    pub cancelled: bool,
}

impl std::fmt::Display for ShOutputsProbeReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "sh-outputs probe: {} cap={} last_fk={} creates={} outputs={} entries={} extra={} \
             capacity={} table_bytes={} over_cap={} over_cap_max_outputs={} read_bytes={} \
             slept_ms={} elapsed_ms={}",
            if self.cancelled { "stopped" } else { "done" },
            self.cap,
            self.last_fk,
            self.creates,
            self.outputs,
            self.entries,
            self.extra,
            self.capacity,
            self.table_bytes,
            self.over_cap,
            self.over_cap_max_outputs,
            self.read_bytes
                .map_or("unknown".to_string(), |b| b.to_string()),
            self.slept.as_millis(),
            self.elapsed.as_millis(),
        )
    }
}

/// Add the extra outputs of one transaction's output scripts to `extra`.
fn add_tx_extra(scripts: &mut [[u8; 32]], extra: &mut HashMap<[u8; 32], u32>) -> u64 {
    scripts.sort_unstable();
    let mut added = 0u64;
    for run in scripts.chunk_by(|a, b| a == b) {
        if run.len() > 1 {
            let more = u32::try_from(run.len() - 1).unwrap_or(u32::MAX);
            let e = extra.entry(run[0]).or_insert(0);
            *e = e.saturating_add(more);
            added += u64::from(more);
        }
    }
    added
}

impl Query {
    /// Run the probe (module docs) over creates `1..=` the highest connected
    /// fk, against `--max-sh-creates`. Stops at the next chunk when `pacer`
    /// is cancelled and reports what it read.
    pub fn sh_outputs_probe(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<ShOutputsProbeReport, QueryError> {
        let t0 = Instant::now();
        let start = pacer.io();
        let mut r = ShOutputsProbeReport {
            cap: self.max_sh_creates(),
            last_fk: self.store.fence_max_connected_fk(),
            ..Default::default()
        };
        let chunk = match self
            .sh_spend
            .pass_chunk
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            0 => SH_SPEND_PASS_CHUNK,
            n => n,
        };
        let mut extra: HashMap<[u8; 32], u32> = HashMap::new();
        let mut next = 1u64;
        while next <= r.last_fk {
            if pacer.cancelled() {
                r.cancelled = true;
                break;
            }
            let last = next.saturating_add(chunk - 1).min(r.last_fk);
            self.sh_outputs_probe_chunk(next, last, &mut extra, &mut r)?;
            next = last + 1;
            r.slept += sweep_pace(pacer, start, throttle);
        }
        r.entries = extra.len() as u64;
        r.capacity = extra.capacity() as u64;
        r.table_bytes = sh_outputs_table_bytes(extra.capacity(), size_of::<([u8; 32], u32)>());
        if !r.cancelled {
            let cap = u64::from(r.cap);
            for (i, (sh, more)) in extra.iter().enumerate() {
                if i > 0 && i % SH_OUTPUTS_COUNT_STEP == 0 {
                    r.slept += sweep_pace(pacer, start, throttle);
                    if pacer.cancelled() {
                        r.cancelled = true;
                        break;
                    }
                }
                let creates = u64::from(self.scripthash_create_count(sh)?);
                let outputs = creates + u64::from(*more);
                if r.cap > 0 && creates <= cap && outputs > cap {
                    r.over_cap += 1;
                    r.over_cap_max_outputs = r.over_cap_max_outputs.max(outputs);
                }
            }
        }
        r.read_bytes = match (start, pacer.io()) {
            (Some(a), Some(b)) => Some(b.since(a).read_bytes),
            _ => None,
        };
        r.elapsed = t0.elapsed();
        Ok(r)
    }

    /// Creates `first..=last`: count them and their outputs into `r`, and
    /// each transaction's extra outputs into `extra`. Every create's outputs
    /// are read, or it is an error.
    fn sh_outputs_probe_chunk(
        &self,
        first: u64,
        last: u64,
        extra: &mut HashMap<[u8; 32], u32>,
        r: &mut ShOutputsProbeReport,
    ) -> Result<(), QueryError> {
        let fks: Vec<Fk> = (first..=last).map(Fk).collect();
        let mut outs = 0u64;
        for pair in self.store.txs.create_loc.range_batch(&fks)? {
            outs += u64::from(
                pair.ok_or(StoreError::Corrupt(
                    "invariant: create.loc missing in sh-outputs probe",
                ))?
                .n_out,
            );
        }
        let mut seen = 0u64;
        let mut tx: Option<Fk> = None;
        let mut scripts: Vec<[u8; 32]> = Vec::new();
        self.store
            .txs
            .for_each_script_hashes_in_fk_span(first, last, |fk, sh| {
                seen += 1;
                if tx != Some(fk) {
                    r.extra += add_tx_extra(&mut scripts, extra);
                    scripts.clear();
                    tx = Some(fk);
                }
                scripts.push(sh);
                Ok(())
            })?;
        r.extra += add_tx_extra(&mut scripts, extra);
        if seen != outs {
            return Err(StoreError::Corrupt(
                "invariant: sh-outputs probe output count",
            ));
        }
        r.creates += last - first + 1;
        r.outputs += outs;
        Ok(())
    }
}
