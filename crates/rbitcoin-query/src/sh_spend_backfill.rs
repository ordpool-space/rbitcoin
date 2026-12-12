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
use rbitcoin_store::sh_census::LargeKey;
use rbitcoin_store::{script_hash, IdxBodyMode};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Default read budget of the backfill, KiB per second: 256 pages of 4 KiB.
/// Deliberately low until a throttled mainnet run sets it.
pub const DEFAULT_SH_SPEND_BACKFILL_READ_KIB_S: u64 = 1024;

/// Creates whose output scripts name the script of a listed key.
const SH_OF_LIST_CREATES: usize = 16;

/// What naming a key the census listed found ([`Query::sh_name_large_key`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShListedName {
    /// The scripts whose list starts with the key's: one, or several paid
    /// by the same transactions.
    Named(Vec<[u8; 32]>),
    /// The key's list did not read where the census found it.
    Unreadable,
    /// None of the key's first creates decoded.
    CreatesUnread,
    /// The key's first creates pay no script in common.
    NoCommonScript,
    /// `candidates` scripts in common, none whose list starts like the key's.
    NoMatchingList { candidates: u32 },
    /// `candidates` scripts whose first page starts like the key's list,
    /// none whose list starts with the whole of it.
    Ambiguous { candidates: u32 },
}

impl ShListedName {
    /// The reason in the scan's log and file; `None` for a named key.
    pub fn reason(&self) -> Option<&'static str> {
        match self {
            Self::Named(_) => None,
            Self::Unreadable => Some("unreadable"),
            Self::CreatesUnread => Some("creates_unread"),
            Self::NoCommonScript => Some("no_common_script"),
            Self::NoMatchingList { .. } => Some("no_matching_list"),
            Self::Ambiguous { .. } => Some("ambiguous"),
        }
    }
}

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
            let created = self.expand_create_fks_wave(scripthash, wave, ShJoinNeed::BALANCE)?;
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

    /// The script of a listed key: the one output script hash every one of
    /// its first creates pays whose create list in the scripthash table
    /// starts like `listed`, the oldest fks of the key's list. A candidate's
    /// list is compared by its first page, so `listed` may be the whole list
    /// or only its start. `None` when no single script matches.
    pub fn sh_of_listed_creates(&self, listed: &[Fk]) -> Result<Option<[u8; 32]>, QueryError> {
        let named = self.sh_name_listed(listed, &mut || Some(listed.to_vec()))?;
        Ok(match named {
            ShListedName::Named(v) if v.len() == 1 => Some(v[0]),
            _ => None,
        })
    }

    /// The scripts of a key the census listed, or why there are none. The
    /// key is named from where its head word names it now
    /// ([`LargeKey::current`]): a list that moved since the census (a slab
    /// that grew into another class, an extent that grew a page) is read
    /// at its new place. A word that no longer names the key leaves the
    /// census's location.
    pub fn sh_name_large_key(&self, key: &LargeKey) -> Result<ShListedName, QueryError> {
        let now = key.current();
        let key = now.as_ref().unwrap_or(key);
        match key.first_create_fks() {
            Some(first) => self.sh_name_listed(&first, &mut || key.create_fks()),
            None => Ok(ShListedName::Unreadable),
        }
    }

    /// [`Self::sh_name_large_key`] from `first`, the oldest fks of the key's
    /// list. Candidates are the scripts every one of the first
    /// [`SH_OF_LIST_CREATES`] creates pays, kept when their list starts like
    /// `first`. With more than one, `whole` gives the key's whole list and
    /// a candidate is kept when its list starts with all of it.
    ///
    /// Every script kept then holds at least the key's creates, so each is
    /// above the threshold the key was listed at and belongs in the tracked
    /// set: two scripts paid by the same transactions have the same list,
    /// and both are tracked rather than neither. A list that only grew
    /// since the census still starts with the key's, as creates are
    /// appended in fk order.
    #[doc(hidden)]
    pub fn sh_name_listed(
        &self,
        first: &[Fk],
        whole: &mut dyn FnMut() -> Option<Vec<Fk>>,
    ) -> Result<ShListedName, QueryError> {
        let head = &first[..first.len().min(SH_OF_LIST_CREATES)];
        if head.is_empty() {
            return Ok(ShListedName::Unreadable);
        }
        let loaded = load_creates_once(&self.store, head, IdxBodyMode::Outs)?;
        let mut common: Option<BTreeSet<[u8; 32]>> = None;
        for create in &loaded {
            let Some((_tx, outs, _rels)) = &create.decoded_outs else {
                continue;
            };
            let mine: BTreeSet<[u8; 32]> = outs.iter().map(|o| script_hash(&o.script)).collect();
            common = Some(match common {
                None => mine,
                Some(c) => c.intersection(&mine).copied().collect(),
            });
        }
        let Some(common) = common else {
            return Ok(ShListedName::CreatesUnread);
        };
        if common.is_empty() {
            return Ok(ShListedName::NoCommonScript);
        }
        let mut matched = Vec::new();
        for sh in &common {
            let list = self.store.scripthash.first_create_fks(sh)?;
            let n = list.len().min(first.len());
            if n > 0 && list[..n] == first[..n] {
                matched.push(*sh);
            }
        }
        let candidates = u32::try_from(matched.len()).unwrap_or(u32::MAX);
        match matched.len() {
            0 => {
                return Ok(ShListedName::NoMatchingList {
                    candidates: u32::try_from(common.len()).unwrap_or(u32::MAX),
                })
            }
            1 => return Ok(ShListedName::Named(matched)),
            _ => {}
        }
        let Some(all) = whole() else {
            return Ok(ShListedName::Ambiguous { candidates });
        };
        let mut kept = Vec::new();
        for sh in matched {
            let list = self.store.scripthash.create_fks_from(&sh, 0, all.len())?;
            if list.len() >= all.len() && list[..all.len()] == all[..] {
                kept.push(sh);
            }
        }
        if kept.is_empty() {
            return Ok(ShListedName::Ambiguous { candidates });
        }
        Ok(ShListedName::Named(kept))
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
        let listed = key
            .create_fks()
            .ok_or("the key's create list does not read")?;
        let sh = self
            .sh_of_listed_creates(&listed)
            .map_err(|e| e.to_string())?
            .ok_or("no single script matches the key's creates")?;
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
