//! The read loop of the scripthash spend backfill, and its dry run.
//!
//! A script above `--max-sh-creates` gets its spends from a backfill that
//! reads every create of the script once: the create's outputs paying the
//! script ([`Query::expand_create_fks_wave`]) and their spenders
//! ([`Query::join_spends_wave`]), the same reads, in the same waves, as an
//! unpaged [`Query::sh_join`]. [`Query::sh_spend_backfill_pass`] is that
//! loop. A caller sees each wave's joined outputs; the dry run
//! ([`Query::sh_spend_backfill_probe`], `--sh-spend-backfill-probe`) only
//! counts them and writes nothing.
//!
//! The loop is paced by the process's disk reads: after each wave it sleeps
//! until `read_bytes` since the start, divided by the time since the start,
//! is at most the read budget, then for the fixed pause. `read_bytes` is the
//! whole process's, so reads of the node beside the loop slow it further.
//! Without `/proc/self/io` only the pause applies.

use super::*;
use crate::scripthash::{ShJoinNeed, ShJoinedOut, SH_JOIN_WAVE};
use rbitcoin_store::file::ReadAdvice;
use rbitcoin_store::scripthash::{HeadWordAt, ShFiles};
use rbitcoin_store::scripthash_layout::head_key_from_full;
use rbitcoin_store::scripthash_mphf::mix_key16;
use rbitcoin_store::sh_census::{KeyNow, LargeKey};
use rbitcoin_store::{script_hash, IdxBodyMode};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Default read budget of the backfill, KiB per second: 256 pages of 4 KiB.
/// Deliberately low until a throttled mainnet run sets it.
pub const DEFAULT_SH_SPEND_BACKFILL_READ_KIB_S: u64 = 1024;

/// Reads of a listed key's head word that differ, before naming gives up
/// on it ([`Query::sh_name_large_key`]).
const SH_NAME_UNSTABLE_TRIES: u32 = 20;

/// Wait before reading a word in flux again, times the try (at most 1 s).
const SH_NAME_BACKOFF: Duration = Duration::from_millis(50);

/// How fast the backfill may read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShSpendBackfillThrottle {
    /// Disk reads, KiB per second, averaged from the start: the process's
    /// for the backfill, those of [`ShSpendScanMeter`] for the scan.
    pub read_kib_s: u64,
    /// Sleep after every wave.
    pub pause: Duration,
}

impl Default for ShSpendBackfillThrottle {
    fn default() -> Self {
        Self {
            read_kib_s: DEFAULT_SH_SPEND_BACKFILL_READ_KIB_S,
            pause: Duration::ZERO,
        }
    }
}

/// Read counters of `/proc/self/io`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProcIo {
    /// Bytes returned by read syscalls, page cache hits included.
    pub rchar: u64,
    /// Read syscalls.
    pub syscr: u64,
    /// Bytes the process caused to be read from storage.
    pub read_bytes: u64,
}

impl ProcIo {
    /// Parse the text of `/proc/<pid>/io`. `None` unless all three counters
    /// are there.
    pub fn parse(text: &str) -> Option<Self> {
        let (mut rchar, mut syscr, mut read_bytes) = (None, None, None);
        for line in text.lines() {
            let Some((k, v)) = line.split_once(':') else {
                continue;
            };
            let v = v.trim().parse::<u64>().ok();
            match k.trim() {
                "rchar" => rchar = v,
                "syscr" => syscr = v,
                "read_bytes" => read_bytes = v,
                _ => {}
            }
        }
        Some(Self {
            rchar: rchar?,
            syscr: syscr?,
            read_bytes: read_bytes?,
        })
    }

    /// This process's counters, `None` where `/proc/self/io` does not read.
    pub fn sample() -> Option<Self> {
        Self::parse(&std::fs::read_to_string("/proc/self/io").ok()?)
    }

    /// The calling thread's counters, `None` where `/proc/thread-self/io`
    /// does not read.
    pub fn sample_thread() -> Option<Self> {
        Self::parse(&std::fs::read_to_string("/proc/thread-self/io").ok()?)
    }

    /// Counters since `start`.
    pub fn since(self, start: Self) -> Self {
        Self {
            rchar: self.rchar.saturating_sub(start.rchar),
            syscr: self.syscr.saturating_sub(start.syscr),
            read_bytes: self.read_bytes.saturating_sub(start.read_bytes),
        }
    }
}

/// Time still owed to the read budget after `bytes` read in `elapsed`.
pub fn throttle_wait(bytes: u64, elapsed: Duration, read_kib_s: u64) -> Duration {
    if read_kib_s == 0 {
        return Duration::ZERO;
    }
    let due = Duration::from_secs_f64(bytes as f64 / (read_kib_s as f64 * 1024.0));
    due.saturating_sub(elapsed)
}

/// Clock, sleep, read counters and cancel of a backfill pass.
pub trait ShSpendPacer {
    /// Read counters now, `None` when there are none.
    fn io(&mut self) -> Option<ProcIo>;
    /// Time since the pass started.
    fn elapsed(&mut self) -> Duration;
    fn sleep(&mut self, d: Duration);
    fn cancelled(&self) -> bool;
}

/// How long a seeder sleeps when the spend slots it would read are not all
/// written yet, before it looks again.
pub(crate) const SH_SPEND_SLOTS_WAIT: Duration = Duration::from_millis(500);

/// [`ShSpendPacer`] on the wall clock and `/proc/self/io`.
pub struct ProcPacer<'a> {
    start: Instant,
    cancel: &'a AtomicBool,
}

impl<'a> ProcPacer<'a> {
    pub fn new(cancel: &'a AtomicBool) -> Self {
        Self {
            start: Instant::now(),
            cancel,
        }
    }
}

impl ShSpendPacer for ProcPacer<'_> {
    fn io(&mut self) -> Option<ProcIo> {
        ProcIo::sample()
    }
    fn elapsed(&mut self) -> Duration {
        self.start.elapsed()
    }
    fn sleep(&mut self, d: Duration) {
        std::thread::sleep(d);
    }
    fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }
}

/// Clock, sleep and read counters of the activation scan.
///
/// The budget holds the disk reads of the scan's own thread (`thread`),
/// plus the reads of the whole process while the scan names and tracks a
/// script (`process`), because those reads can run on IO worker threads.
/// Without the thread counters it holds the bytes the scan asks of the
/// files, page cache hits included.
pub trait ShSpendScanMeter {
    /// Read counters of the calling thread now.
    fn thread(&mut self) -> Option<ProcIo>;
    /// Read counters of the process now.
    fn process(&mut self) -> Option<ProcIo>;
    /// Time since the scan started.
    fn elapsed(&mut self) -> Duration;
    fn sleep(&mut self, d: Duration);
}

/// [`ShSpendScanMeter`] on the wall clock, `/proc/thread-self/io` and
/// `/proc/self/io`.
pub struct ProcScanMeter {
    start: Instant,
}

impl ProcScanMeter {
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
        }
    }
}

impl Default for ProcScanMeter {
    fn default() -> Self {
        Self::new()
    }
}

impl ShSpendScanMeter for ProcScanMeter {
    fn thread(&mut self) -> Option<ProcIo> {
        ProcIo::sample_thread()
    }
    fn process(&mut self) -> Option<ProcIo> {
        ProcIo::sample()
    }
    fn elapsed(&mut self) -> Duration {
        self.start.elapsed()
    }
    fn sleep(&mut self, d: Duration) {
        std::thread::sleep(d);
    }
}

/// What one backfill pass read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShSpendPass {
    /// Creates read.
    pub creates: u64,
    /// Their outputs paying the script.
    pub outs: u64,
    /// Those outputs with a strong spender.
    pub spent_outs: u64,
    /// Strong spenders of those outputs, one per input.
    pub spenders: u64,
    pub waves: u64,
    /// Time slept for the budget and the pause.
    pub slept: Duration,
    pub elapsed: Duration,
    /// Read counters over the pass, `None` without them.
    pub io: Option<ProcIo>,
    /// Stopped by the cancel before the last wave.
    pub cancelled: bool,
    /// Other output scripts of the creates read whose head word is the
    /// script's ([`Query::sh_same_head_word`]): they share its create list
    /// and, untracked, are tracked after the pass.
    pub siblings: Vec<[u8; 32]>,
}

/// One `--sh-spend-backfill-probe RANK:N[/K][@SKIP][:random]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShSpendProbe {
    /// 1 is the key with the fewest creates above `--max-sh-creates`.
    pub rank: u32,
    /// Creates to read, over all windows together.
    pub creates: u64,
    /// Strong creates passed over at the start of each window's segment
    /// (`@SKIP`).
    pub skip: u64,
    /// Windows of `creates / windows` creates each, one per equal segment
    /// of the key (`/K`). 1 is one window over the whole key.
    pub windows: u32,
    /// `POSIX_FADV_RANDOM` on the files the pass reads, for the probe
    /// (`:random`).
    pub random: bool,
}

/// Read-ahead mode of a probe, as its line names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShSpendReadAhead {
    /// The kernel's default read-ahead.
    Normal,
    /// `POSIX_FADV_RANDOM` was set on every file the pass reads.
    Random,
    /// `:random` was asked for and the platform or a file refused it; the
    /// files read with the default read-ahead.
    Unsupported,
}

impl ShSpendReadAhead {
    fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Random => "random",
            Self::Unsupported => "unsupported",
        }
    }
}

impl ShSpendProbe {
    /// The first `creates` creates of the key ranked `rank`, default read-ahead.
    pub fn first(rank: u32, creates: u64) -> Self {
        Self {
            rank,
            creates,
            skip: 0,
            windows: 1,
            random: false,
        }
    }

    /// Parse `RANK:N`, `RANK:N@SKIP`, `RANK:N/K` or `RANK:N/K@SKIP`, each
    /// optionally followed by `:random`. RANK and N are above zero, K is
    /// from 1 to N.
    pub fn parse(s: &str) -> Result<Self, String> {
        let bad = || {
            format!(
                "`{s}` is not RANK:N[/K][@SKIP][:random] with RANK and N above zero and K from 1 to N"
            )
        };
        let (body, random) = match s.strip_suffix(":random") {
            Some(body) => (body, true),
            None => (s, false),
        };
        let (r, rest) = body.split_once(':').ok_or_else(bad)?;
        let rank: u32 = r.trim().parse().map_err(|_| bad())?;
        let (head, skip) = match rest.split_once('@') {
            Some((head, skip)) => (head, skip.trim().parse::<u64>().map_err(|_| bad())?),
            None => (rest, 0),
        };
        let (n, windows) = match head.split_once('/') {
            Some((n, k)) => (n, k.trim().parse::<u32>().map_err(|_| bad())?),
            None => (head, 1),
        };
        let creates: u64 = n.trim().parse().map_err(|_| bad())?;
        if rank == 0 || creates == 0 || windows == 0 || u64::from(windows) > creates {
            return Err(bad());
        }
        Ok(Self {
            rank,
            creates,
            skip,
            windows,
            random,
        })
    }

    /// `(first, len)` of each window over a key with `strong` strong
    /// creates, as indices into its oldest-first list. The key is cut into
    /// K equal segments, segment `i` from `i * strong / K`; window `i`
    /// starts `skip` creates into it and reads up to `creates / K`, never
    /// past the segment's end. K = 1 is one window at `skip`.
    pub fn windows(&self, strong: u64) -> Vec<(u64, u64)> {
        let k = u64::from(self.windows.max(1));
        let per = self.creates / k;
        let at = |i: u64| (u128::from(i) * u128::from(strong) / u128::from(k)) as u64;
        (0..k)
            .map(|i| {
                let end = at(i + 1);
                let first = at(i).saturating_add(self.skip).min(end);
                (first, per.min(end - first))
            })
            .collect()
    }
}

/// The result of one dry run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShSpendProbeReport {
    pub probe: ShSpendProbe,
    /// 1-based window of the probe this report covers.
    pub window: u32,
    /// Strong creates of the key before this window.
    pub skipped: u64,
    pub read_ahead: ShSpendReadAhead,
    /// Keys above the threshold the rank was taken from.
    pub keys: usize,
    /// Creates of the key as the census counted them.
    pub key_creates: u32,
    /// Strong creates of the key at the pinned view.
    pub strong_creates: u64,
    pub pass: ShSpendPass,
    pub throttle: ShSpendBackfillThrottle,
    pub backend: rbitcoin_store::io_backend::ReadIoBackend,
}

impl std::fmt::Display for ShSpendProbeReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let p = &self.pass;
        let backend = match self.backend {
            rbitcoin_store::io_backend::ReadIoBackend::Uring => "uring",
            rbitcoin_store::io_backend::ReadIoBackend::Pread => "pread",
        };
        let mut line = format!(
            "rank={} of {} window={}/{} skip={} fadvise={} key_creates={} strong_creates={} \
             creates={} outs={} spent_outs={} spenders={} waves={} cancelled={} \
             backend={backend} read_kib_s={} pause_ms={} elapsed_ms={} slept_ms={}",
            self.probe.rank,
            self.keys,
            self.window,
            self.probe.windows,
            self.skipped,
            self.read_ahead.as_str(),
            self.key_creates,
            self.strong_creates,
            p.creates,
            p.outs,
            p.spent_outs,
            p.spenders,
            p.waves,
            p.cancelled,
            self.throttle.read_kib_s,
            self.throttle.pause.as_millis(),
            p.elapsed.as_millis(),
            p.slept.as_millis(),
        );
        match p.io {
            Some(io) => {
                let pages = io.read_bytes as f64 / 4096.0;
                let per_create = if p.creates == 0 {
                    0.0
                } else {
                    pages / p.creates as f64
                };
                let secs = p.elapsed.as_secs_f64();
                let per_s = if secs > 0.0 { pages / secs } else { 0.0 };
                line.push_str(&format!(
                    " read_bytes={} rchar={} syscr={} pages_per_create={per_create:.3} \
                     pages_per_s={per_s:.1}",
                    io.read_bytes, io.rchar, io.syscr
                ));
            }
            None => line.push_str(" io=unavailable"),
        }
        f.write_str(&line)
    }
}

/// Read-ahead advice of a probe, restored to the default on drop.
struct ReadAheadGuard<'a> {
    store: &'a rbitcoin_store::Store,
    mode: ShSpendReadAhead,
}

impl<'a> ReadAheadGuard<'a> {
    fn set(store: &'a rbitcoin_store::Store, random: bool) -> Self {
        let mode = if !random {
            ShSpendReadAhead::Normal
        } else if store.advise_sh_join_reads(ReadAdvice::Random) {
            ShSpendReadAhead::Random
        } else {
            rbitcoin_log::info!(
                "sh-spend-backfill probe: POSIX_FADV_RANDOM unsupported here, files read with the default read-ahead"
            );
            ShSpendReadAhead::Unsupported
        };
        Self { store, mode }
    }
}

impl Drop for ReadAheadGuard<'_> {
    fn drop(&mut self) {
        if self.mode == ShSpendReadAhead::Normal {
            return;
        }
        if !self.store.advise_sh_join_reads(ReadAdvice::Normal)
            && self.mode == ShSpendReadAhead::Random
        {
            rbitcoin_log::warn!("sh-spend-backfill probe: restoring the default read-ahead failed");
        }
    }
}

impl Query {
    /// The backfill's read pass over `fks`, strong creates of `scripthash`
    /// at `view`, oldest first: per [`SH_JOIN_WAVE`] creates, the outputs
    /// paying the script and their spenders, handed to `visit`. Reads only.
    pub fn sh_spend_backfill_pass(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        view: &ChainView,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
        visit: &mut dyn FnMut(&[ShJoinedOut]),
    ) -> Result<ShSpendPass, QueryError> {
        let mut pass = ShSpendPass::default();
        let start = pacer.io();
        for wave in fks.chunks(SH_JOIN_WAVE) {
            if pacer.cancelled() {
                pass.cancelled = true;
                break;
            }
            let created = self.expand_create_fks_wave_siblings(
                scripthash,
                wave,
                ShJoinNeed::BALANCE,
                &mut pass.siblings,
            )?;
            let joined = self.join_spends_wave(&created, ShJoinNeed::BALANCE, view)?;
            pass.creates += wave.len() as u64;
            pass.outs += joined.len() as u64;
            pass.spent_outs += joined.iter().filter(|j| j.spent).count() as u64;
            pass.spenders += joined
                .iter()
                .map(|j| j.spender_fks.len() as u64)
                .sum::<u64>();
            pass.waves += 1;
            visit(&joined);
            let read = match (start, pacer.io()) {
                (Some(a), Some(b)) => b.since(a).read_bytes,
                _ => 0,
            };
            let wait = throttle_wait(read, pacer.elapsed(), throttle.read_kib_s) + throttle.pause;
            if !wait.is_zero() {
                pacer.sleep(wait);
                pass.slept += wait;
            }
        }
        pass.elapsed = pacer.elapsed();
        pass.io = match (start, pacer.io()) {
            (Some(a), Some(b)) => Some(b.since(a)),
            _ => None,
        };
        Ok(pass)
    }

    /// The scripts of a key the census listed: the output scripts of the
    /// first create on its list now whose head word is the key's, so
    /// exactly the scripts the scripthash table answers from that list.
    /// Every create on a key's list pays a script of the key, so a list
    /// read where the word names it has at least one.
    ///
    /// The word is read again ([`LargeKey::now`]); one in flux is read
    /// again up to `SH_NAME_UNSTABLE_TRIES` times. A word in the
    /// overflow layers that no longer names the key, or whose list holds
    /// no script with its word, moved with a seal or a promotion: `None`,
    /// and the caller reads the layers again. In a main shard, where slots
    /// stay put, either is an error. So are, in any layer, a create without
    /// a body, a list that does not read under the word the census read,
    /// and a create without the key behind an ingest or segment record that
    /// still holds the key.
    pub fn sh_name_large_key(&self, key: &LargeKey) -> Result<Option<Vec<[u8; 32]>>, QueryError> {
        let overflow = key
            .word()
            .0
            .starts_with(ShFiles::CREATES.ovf_dir(self.store.path()));
        let moved = |what: &'static str| -> Result<Option<Vec<[u8; 32]>>, QueryError> {
            if overflow {
                Ok(None)
            } else {
                Err(StoreError::Corrupt(what))
            }
        };
        let mut tries = 0u32;
        let listed = loop {
            match key.now() {
                KeyNow::Listed(k) => break k,
                KeyNow::Unstable if tries < SH_NAME_UNSTABLE_TRIES => {
                    tries += 1;
                    std::thread::sleep(SH_NAME_BACKOFF * tries);
                }
                KeyNow::Unstable => {
                    return moved("sh-spend-index: a listed key's head word does not settle")
                }
                KeyNow::Gone => {
                    return moved("sh-spend-index: a listed key's head word names no list")
                }
            }
        };
        let Some(&first) = listed.first_create_fks().as_deref().and_then(|f| f.first()) else {
            let what = "sh-spend-index: a listed key's list does not read";
            // The word the census read, still in place: its list is broken.
            if listed.same_list(key) {
                return Err(StoreError::Corrupt(what));
            }
            return moved(what);
        };
        let loaded = load_creates_once(&self.store, &[first], IdxBodyMode::Outs)?;
        let Some((_tx, outs, _rels)) = loaded.first().and_then(|c| c.decoded_outs.as_ref()) else {
            return Err(StoreError::Corrupt(
                "sh-spend-index: a listed create has no body",
            ));
        };
        let scripts: BTreeSet<[u8; 32]> = outs.iter().map(|o| script_hash(&o.script)).collect();
        let mut named = Vec::new();
        for sh in scripts {
            let mine = if key.word_key().is_empty() {
                let (val, off) = key.word();
                self.store.scripthash.head_word_at(&sh)?
                    == Some(HeadWordAt::Slot {
                        val: val.to_path_buf(),
                        off,
                    })
            } else {
                head_key_from_full(&sh)[..] == *key.word_key()
            };
            if mine {
                named.push(sh);
            }
        }
        if named.is_empty() {
            let what = "sh-spend-index: no script of a listed key's create has its head word";
            // An ingest or segment record that still holds the key names
            // its list now: a create there without the key is no move.
            if !key.word_key().is_empty() {
                return Err(StoreError::Corrupt(what));
            }
            return moved(what);
        }
        Ok(Some(named))
    }

    /// Whether the scripthash table reads `a` and `b` from one head word,
    /// so from one create list: the same 16-byte key, or two keys of one
    /// MPHF slot (equal 64-bit tags).
    pub fn sh_same_head_word(&self, a: &[u8; 32], b: &[u8; 32]) -> Result<bool, QueryError> {
        let (ka, kb) = (head_key_from_full(a), head_key_from_full(b));
        if ka == kb {
            return Ok(true);
        }
        if mix_key16(&ka) != mix_key16(&kb) {
            return Ok(false);
        }
        let at = self.store.scripthash.head_word_at(a)?;
        Ok(matches!(at, Some(HeadWordAt::Slot { .. }))
            && at == self.store.scripthash.head_word_at(b)?)
    }

    /// The dry run of one probe: one backfill pass per window of
    /// [`ShSpendProbe::windows`] over the strong creates of the key ranked
    /// `probe.rank` in `keys` (ascending by creates), counting what it
    /// reads. Each window gets a pacer of its own from `pacer`; a cancelled
    /// one ends the probe. With `probe.random` the files the pass reads get
    /// `POSIX_FADV_RANDOM` until the probe returns.
    pub fn sh_spend_backfill_probe<'p>(
        &self,
        probe: ShSpendProbe,
        keys: &[LargeKey],
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn FnMut() -> Box<dyn ShSpendPacer + 'p>,
    ) -> Result<Vec<ShSpendProbeReport>, String> {
        let key = keys
            .get(probe.rank as usize - 1)
            .ok_or_else(|| format!("rank {} of {} keys", probe.rank, keys.len()))?;
        let sh = self
            .sh_name_large_key(key)
            .map_err(|e| e.to_string())?
            .and_then(|named| named.first().copied())
            .ok_or("the key moved in the overflow layers; run the probe again")?;
        let view = self
            .pin_sh_chain_view()
            .map_err(|e| e.to_string())?
            .ok_or("no scripthash view yet")?;
        let fks = self
            .strong_sh_creates(&sh, &view)
            .map_err(|e| e.to_string())?;
        let strong_creates = fks.len() as u64;
        let advice = ReadAheadGuard::set(&self.store, probe.random);
        let mut reports = Vec::new();
        for (i, (first, len)) in probe.windows(strong_creates).into_iter().enumerate() {
            let mut p = pacer();
            if p.cancelled() {
                break;
            }
            let lo = usize::try_from(first).unwrap_or(usize::MAX).min(fks.len());
            let hi = usize::try_from(first.saturating_add(len))
                .unwrap_or(usize::MAX)
                .min(fks.len());
            let pass = self
                .sh_spend_backfill_pass(&sh, &fks[lo..hi], &view, throttle, &mut *p, &mut |_| {})
                .map_err(|e| e.to_string())?;
            reports.push(ShSpendProbeReport {
                probe,
                window: i as u32 + 1,
                skipped: first,
                read_ahead: advice.mode,
                keys: keys.len(),
                key_creates: key.creates,
                strong_creates,
                pass,
                throttle,
                backend: rbitcoin_store::io_backend::read_io_backend(),
            });
        }
        Ok(reports)
    }

    /// Every probe of `--sh-spend-backfill-probe`, after one census pass
    /// that ranks the keys above `min_creates` by creates. Each log line, the
    /// census and then one per probe, goes to `emit` as it is done; all of
    /// them are returned. `pacer` makes each probe's pacer.
    pub fn sh_spend_backfill_probes<'p>(
        &self,
        probes: &[ShSpendProbe],
        throttle: ShSpendBackfillThrottle,
        min_creates: u32,
        pacer: &mut dyn FnMut() -> Box<dyn ShSpendPacer + 'p>,
        emit: &mut dyn FnMut(&str),
    ) -> Vec<String> {
        const TAG: &str = "sh-spend-backfill probe";
        let t0 = Instant::now();
        let opts = rbitcoin_store::sh_census::ShCensusOpts {
            min_creates,
            count_spends: false,
            walk_unstamped: true,
            large_key_spends: false,
            list_large_keys: true,
            group_creates: rbitcoin_store::sh_census::DEFAULT_GROUP_CREATES,
            strict: false,
        };
        let census = match rbitcoin_store::sh_census::sh_census(
            self.store.path(),
            None,
            opts,
            &mut |_| {},
        ) {
            Ok(c) => c,
            Err(e) => {
                let line = format!("{TAG}: census failed: {e}");
                emit(&line);
                return vec![line];
            }
        };
        let line = format!(
            "{TAG}: census keys_above={} min_creates={min_creates} elapsed_ms={}",
            census.large_keys.len(),
            t0.elapsed().as_millis()
        );
        emit(&line);
        let mut lines = vec![line];
        for probe in probes {
            if pacer().cancelled() {
                break;
            }
            match self.sh_spend_backfill_probe(*probe, &census.large_keys, throttle, pacer) {
                Ok(reports) => {
                    for report in reports {
                        let line = format!("{TAG}: {report}");
                        emit(&line);
                        lines.push(line);
                    }
                }
                Err(e) => {
                    let line = format!("{TAG} {}:{} failed: {e}", probe.rank, probe.creates);
                    emit(&line);
                    lines.push(line);
                }
            }
        }
        lines
    }
}
