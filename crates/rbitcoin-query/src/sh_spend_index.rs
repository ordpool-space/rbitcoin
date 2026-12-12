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
use crate::sh_spend_backfill::{
    throttle_wait, ProcIo, ProcScanMeter, ShListedName, ShSpendBackfillThrottle, ShSpendPacer,
    ShSpendScanMeter,
};
use rbitcoin_store::scripthash::{ScriptHashTable, ShFiles};
use rbitcoin_store::sh_census::{
    sh_census_main_resumable, sh_census_main_shards, sh_census_overflow_bytes,
    sh_census_overflow_paced, LargeKey, ListPlace, ShCensusCheckpoints, ShCensusOpts, ShCensusPos,
    ShCensusShard, DEFAULT_GROUP_CREATES,
};
use rbitcoin_store::{script_hash, ScriptHashRecord};
use std::sync::atomic::AtomicU64;
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

/// Tracked scripts and the threshold, next to the scripthash head.
pub const SH_SPEND_KEYS_NAME: &str = "scripthash_spend.keys";

/// The applied height (`u32` little-endian) the spend table was flushed
/// through, written after each flush. A start takes the lower of it and the
/// recovered scripthash watermark: the lists on disk hold every spend
/// through that height. A run with the index off does not write it, so the
/// blocks of that run show up as a gap the next run does not cover.
pub const SH_SPEND_APPLIED_NAME: &str = "scripthash_spend.applied";
/// How far the scan got ([`ShSpendScanAt`]), written after the keys file
/// whenever that is written, from the same state. Absent once the scan is
/// done.
pub const SH_SPEND_SCAN_NAME: &str = "scripthash_spend.scan";
const SH_SPEND_SCAN_MAGIC: &[u8; 8] = b"SHSPSCN1";
/// The keys the scan listed and could not name, one line each: the reason
/// ([`ShListedName::reason`]), `candidates=`, `creates=`, then where the
/// census found the key ([`LargeKey::describe`]). Written before the scan
/// position that follows them, so a resumed scan never lacks a line; it
/// starts empty with every scan from the start.
pub const SH_SPEND_UNRESOLVED_NAME: &str = "scripthash_spend.unresolved";
/// Lines of [`SH_SPEND_UNRESOLVED_NAME`] in [`ShSpendStatus::unresolved`].
pub const SH_SPEND_UNRESOLVED_SHOWN: usize = 64;

/// Slots of a main shard the scan reads between two checkpoints: 8 MiB of
/// head words.
pub const SH_SPEND_SCAN_CHECKPOINT_SLOTS: u64 = 1 << 20;

/// Records without a history mark.
const SH_SPEND_KEYS_MAGIC_V1: &[u8; 8] = b"SHSPKEY1";
const SH_SPEND_KEYS_MAGIC: &[u8; 8] = b"SHSPKEY2";
/// Header: magic, threshold, scan done, record count.
const SH_SPEND_KEYS_HEAD_LEN: usize = 8 + 4 + 1 + 4;
/// Record of `SHSPKEY1`: scripthash, `live_from`.
const SH_SPEND_KEYS_RECORD_LEN_V1: usize = 32 + 4;
/// Record: scripthash, `live_from`, history done (0 or 1).
const SH_SPEND_KEYS_RECORD_LEN: usize = 32 + 4 + 1;
/// Domain of the live-list key in the spend table.
const SH_SPEND_LIVE_TAG: &[u8] = b"rbitcoin/sh-spend/live";
/// Domain of the history-list key in the spend table.
const SH_SPEND_HISTORY_TAG: &[u8] = b"rbitcoin/sh-spend/history";

/// The spend table key of a script's live list: SHA256 of a tag and the
/// scripthash, so the backfilled history of the same script can live under
/// a key of its own in the same table.
pub fn sh_spend_live_key(scripthash: &[u8; 32]) -> [u8; 32] {
    tagged_key(SH_SPEND_LIVE_TAG, scripthash)
}

/// The spend table key of a script's history: its spending transactions
/// at or below `live_from`, filled by the backfill.
pub fn sh_spend_history_key(scripthash: &[u8; 32]) -> [u8; 32] {
    tagged_key(SH_SPEND_HISTORY_TAG, scripthash)
}

fn tagged_key(tag: &[u8], scripthash: &[u8; 32]) -> [u8; 32] {
    let mut buf = Vec::with_capacity(tag.len() + 32);
    buf.extend_from_slice(tag);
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
    /// Tracked scripts whose history list is complete.
    pub history_done: HashSet<[u8; 32]>,
    /// How far a scan that has not ended got. Kept in
    /// [`SH_SPEND_SCAN_NAME`], not in the keys file.
    pub scan: Option<ShSpendScanAt>,
}

/// The position of a scan that has not ended. Every script above the
/// threshold in the head words before it is tracked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShSpendScanAt {
    /// The slot of a main shard read next, and that shard as it was. A
    /// shard that differs on resume (another seal) starts the scan over.
    Main {
        pos: ShCensusPos,
        shard: ShCensusShard,
    },
    /// Every main shard is read; the overflow layers are next, read whole.
    Overflow,
}

impl ShSpendScanAt {
    /// The scan file of a scan at `self` with `threshold`: magic,
    /// threshold, kind, for `Main` the shard name (length byte), slot,
    /// `.val` bytes and `.packed` time, then the SHA256 of all of it.
    #[doc(hidden)]
    pub fn encode(&self, threshold: u32) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(SH_SPEND_SCAN_MAGIC);
        buf.extend_from_slice(&threshold.to_le_bytes());
        match self {
            ShSpendScanAt::Overflow => buf.push(1),
            ShSpendScanAt::Main { pos, shard } => {
                buf.push(0);
                let name = pos.shard.as_bytes();
                buf.push(u8::try_from(name.len()).unwrap_or(u8::MAX));
                buf.extend_from_slice(&name[..name.len().min(usize::from(u8::MAX))]);
                buf.extend_from_slice(&pos.slot.to_le_bytes());
                buf.extend_from_slice(&shard.val_bytes.to_le_bytes());
                buf.extend_from_slice(&shard.packed_ns.to_le_bytes());
            }
        }
        let sum = script_hash(&buf);
        buf.extend_from_slice(&sum);
        buf
    }

    /// The position in a scan file written for `threshold`; `None` for
    /// any other file: another threshold, a wrong sum or length.
    #[doc(hidden)]
    pub fn decode(buf: &[u8], threshold: u32) -> Option<Self> {
        let (body, sum) = buf.split_at(buf.len().checked_sub(32)?);
        if script_hash(body) != *sum || body.get(..8)? != SH_SPEND_SCAN_MAGIC {
            return None;
        }
        let u64_at = |at: usize| -> Option<u64> {
            Some(u64::from_le_bytes(body.get(at..at + 8)?.try_into().ok()?))
        };
        let t = u32::from_le_bytes(body.get(8..12)?.try_into().ok()?);
        if t != threshold {
            return None;
        }
        match *body.get(12)? {
            1 if body.len() == 13 => Some(ShSpendScanAt::Overflow),
            0 => {
                let n = usize::from(*body.get(13)?);
                let name = std::str::from_utf8(body.get(14..14 + n)?).ok()?.to_owned();
                let at = 14 + n;
                if body.len() != at + 24 {
                    return None;
                }
                Some(ShSpendScanAt::Main {
                    pos: ShCensusPos {
                        shard: name.clone(),
                        slot: u64_at(at)?,
                    },
                    shard: ShCensusShard {
                        name,
                        val_bytes: u64_at(at + 8)?,
                        packed_ns: u64_at(at + 16)?,
                    },
                })
            }
            _ => None,
        }
    }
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
            buf.push(u8::from(self.history_done.contains(key)));
        }
        buf
    }

    /// Decode `SHSPKEY2`, or `SHSPKEY1`, whose scripts have no history yet.
    #[doc(hidden)]
    pub fn decode(buf: &[u8]) -> Option<Self> {
        let head = buf.get(..SH_SPEND_KEYS_HEAD_LEN)?;
        let rec_len = match &head[..8] {
            m if m == SH_SPEND_KEYS_MAGIC => SH_SPEND_KEYS_RECORD_LEN,
            m if m == SH_SPEND_KEYS_MAGIC_V1 => SH_SPEND_KEYS_RECORD_LEN_V1,
            _ => return None,
        };
        if head[12] > 1 {
            return None;
        }
        let u32_at =
            |b: &[u8], at: usize| u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]]);
        let n = u32_at(head, 13) as usize;
        let body = &buf[SH_SPEND_KEYS_HEAD_LEN..];
        if body.len() != n.checked_mul(rec_len)? {
            return None;
        }
        let mut keys = HashMap::with_capacity(n);
        let mut history_done = HashSet::new();
        for r in body.chunks_exact(rec_len) {
            let mut key = [0u8; 32];
            key.copy_from_slice(&r[..32]);
            keys.insert(key, u32_at(r, 32));
            match r.get(36) {
                None | Some(0) => {}
                Some(1) => {
                    history_done.insert(key);
                }
                Some(_) => return None,
            }
        }
        Some(Self {
            threshold: u32_at(head, 8),
            scan_done: head[12] == 1,
            keys,
            history_done,
            scan: None,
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
    /// Scripts whose history the backfill completed.
    pub history_keys: AtomicU64,
    /// Spending transactions the backfill appended to histories.
    pub history_postings: AtomicU64,
    /// Disk reads of the process during the backfill's read passes.
    pub history_read_bytes: AtomicU64,
    /// Time in the backfill, sleeps for the read budget included.
    pub history_ns: AtomicU64,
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
    pub history_keys: u64,
    pub history_postings: u64,
    pub history_read_bytes: u64,
    pub history_ns: u64,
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
    /// Tracked scripts whose history is complete.
    pub history_done: u64,
    /// Tracked scripts whose history is not.
    pub history_pending: u64,
    /// The sequential pass under way: its scripts, the next fk it reads,
    /// the last fk it reads, and its sorted runs on disk.
    pub history_pass: Option<crate::sh_spend_history::ShSpendPassInfo>,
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
    /// `unresolved` by reason, as [`ShListedName::reason`] names them.
    pub reasons: ShSpendUnresolved,
    /// Keys named with more than one script, all paid by the same
    /// transactions.
    pub shared_lists: u64,
    /// Scripts the scan added to the tracked set.
    pub added: u64,
    /// The `live_from` of the added scripts.
    pub live_from: u32,
    /// Bytes the scan asked of the files, page cache hits included.
    pub read_bytes: u64,
    /// Bytes the read budget held at the end ([`ShSpendScanCharge::charged`]).
    pub charged_bytes: u64,
    /// Time slept for the read budget.
    pub slept: Duration,
    pub elapsed: Duration,
}

/// What [`Query::sh_spend_recover`] did: the keys above the threshold the
/// census listed, those a tracked script's head named throughout, and the
/// naming of the rest.
#[derive(Clone, Debug)]
pub struct ShSpendRecovery {
    pub census_keys: u64,
    pub already_tracked: u64,
    pub scan: ShSpendScan,
}

/// Tracked scripts looked up between two progress reports of the recovery.
const SH_SPEND_PLACE_PACE: usize = 256;

/// Keys the scan could not name, by reason.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShSpendUnresolved {
    pub unreadable: u64,
    pub creates_unread: u64,
    pub no_common_script: u64,
    pub no_matching_list: u64,
    pub ambiguous: u64,
}

impl ShSpendUnresolved {
    fn count(&mut self, named: &ShListedName) {
        match named {
            ShListedName::Named(_) => {}
            ShListedName::Unreadable => self.unreadable += 1,
            ShListedName::CreatesUnread => self.creates_unread += 1,
            ShListedName::NoCommonScript => self.no_common_script += 1,
            ShListedName::NoMatchingList { .. } => self.no_matching_list += 1,
            ShListedName::Ambiguous { .. } => self.ambiguous += 1,
        }
    }
}

/// What the scan's read budget holds ([`ShSpendScanMeter`]).
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShSpendScanCharge {
    /// The thread's read counters when the run started; `None` without them.
    pub thread0: Option<ProcIo>,
    /// Thread disk reads inside windows, charged as process reads instead.
    pub windowed_thread: u64,
    /// Process disk reads inside windows, or the guesses without counters.
    pub windowed_process: u64,
}

impl ShSpendScanCharge {
    /// The thread's disk reads since the start outside the windows plus the
    /// process's inside them; `counted` without thread counters.
    pub fn charged(&self, thread_now: Option<ProcIo>, counted: u64) -> u64 {
        match (self.thread0, thread_now) {
            (Some(t0), Some(now)) => now
                .read_bytes
                .saturating_sub(t0.read_bytes)
                .saturating_sub(self.windowed_thread)
                .saturating_add(self.windowed_process),
            _ => counted,
        }
    }

    /// A window of reads outside the census, with the `(thread, process)`
    /// counters before and after it: the process's disk reads meanwhile are
    /// charged instead of the thread's, because those reads can run on IO
    /// worker threads. Without both counters on both sides it charges
    /// `guess`.
    pub fn window(
        &mut self,
        before: (Option<ProcIo>, Option<ProcIo>),
        after: (Option<ProcIo>, Option<ProcIo>),
        guess: u64,
    ) {
        match (before, after) {
            ((Some(t), Some(p)), (Some(t2), Some(p2))) => {
                self.windowed_thread = self.windowed_thread.saturating_add(t2.since(t).read_bytes);
                self.windowed_process =
                    self.windowed_process.saturating_add(p2.since(p).read_bytes);
            }
            _ => self.windowed_process = self.windowed_process.saturating_add(guess),
        }
    }
}

/// Run time before the scan's progress line names a remaining time. The
/// first chunks of a run come from the page cache before the read budget
/// sleeps, so a rate taken over less than this does not hold for the rest.
pub const SH_SPEND_SCAN_ETA_AFTER: Duration = Duration::from_secs(60);

/// The remaining time a progress line, `/progress` and
/// `/internal/sh-spend-index` name: `None` until `run` is
/// [`SH_SPEND_SCAN_ETA_AFTER`] old, then [`sh_spend_scan_eta`].
pub fn sh_spend_run_eta(done: u64, left: u64, run: Duration) -> Option<Duration> {
    if run < SH_SPEND_SCAN_ETA_AFTER {
        return None;
    }
    sh_spend_scan_eta(done, left, run)
}

/// Time still to go when `done` head-word bytes took `run` and `left` remain;
/// `None` before any progress.
pub fn sh_spend_scan_eta(done: u64, left: u64, run: Duration) -> Option<Duration> {
    if done == 0 || run.is_zero() {
        return None;
    }
    Some(Duration::from_secs_f64(
        run.as_secs_f64() * left as f64 / done as f64,
    ))
}

/// One run of the scan: pacing, position, and what it found.
struct ShSpendScanRun<'s, 'b> {
    throttle: ShSpendBackfillThrottle,
    stop: &'s AtomicBool,
    meter: &'b mut dyn ShSpendScanMeter,
    /// Bytes asked of the files by finished census calls and by naming.
    done_reads: u64,
    /// Bytes asked of the files by the census call in progress, from its
    /// start.
    census_reads: u64,
    charge: ShSpendScanCharge,
    slept: Duration,
    /// Head-word bytes before the position where this run started.
    start_at: u64,
    /// The progress clock at the start of the run, and the meter's
    /// [`ShSpendScanMeter::elapsed`] then: progress lines are timed by the
    /// meter.
    clock0: Instant,
    elapsed0: Duration,
    /// Head-word bytes before the census position.
    at: u64,
    /// Head-word bytes of the main shards.
    main_total: u64,
    /// Head-word bytes of the main shards plus the overflow head files.
    total: u64,
    listed: u64,
    unresolved: u64,
    reasons: ShSpendUnresolved,
    shared_lists: u64,
    /// The lines of [`SH_SPEND_UNRESOLVED_NAME`], those of earlier runs of
    /// this scan first.
    unresolved_lines: Vec<String>,
    added: u64,
    /// The `live_from` of the last insert.
    live_from: u32,
    /// Whether a checkpoint writes [`SH_SPEND_UNRESOLVED_NAME`] when its
    /// lines changed; the recovery writes it once at its end.
    write_lines: bool,
    between: Option<&'b mut dyn FnMut()>,
    checkpoint: &'b mut dyn FnMut(),
}

impl ShSpendScanRun<'_, '_> {
    /// Bytes asked of the files so far, page cache hits included.
    fn counted(&self) -> u64 {
        self.done_reads.saturating_add(self.census_reads)
    }

    /// Run `f`, which reads outside the census, under
    /// [`ShSpendScanCharge::window`].
    fn window<T>(&mut self, guess: u64, f: impl FnOnce() -> T) -> T {
        let before = (self.meter.thread(), self.meter.process());
        let out = f();
        let after = (self.meter.thread(), self.meter.process());
        self.charge.window(before, after, guess);
        self.done_reads = self.done_reads.saturating_add(guess);
        out
    }

    /// Where the run is, for the progress line.
    fn position(&mut self, thread: Option<ProcIo>, charged: u64) -> ShSpendScanPosition {
        let run = self.meter.elapsed();
        let eta = sh_spend_run_eta(
            self.at.saturating_sub(self.start_at),
            self.total.saturating_sub(self.at),
            run,
        );
        ShSpendScanPosition {
            slots: self.at / 8,
            slots_total: self.total / 8,
            run,
            eta,
            slept: self.slept,
            counted_bytes: self.counted(),
            charged_bytes: charged,
            thread: match (self.charge.thread0, thread) {
                (Some(t0), Some(now)) => Some(now.since(t0)),
                _ => None,
            },
        }
    }

    /// Report progress and wait for the read budget. `false` once `stop`
    /// is set.
    fn pace(&mut self, q: &Query) -> bool {
        let thread = self.meter.thread();
        let charged = self.charge.charged(thread, self.counted());
        let scan = self.position(thread, charged);
        let read_bytes = self.meter.process().map(|io| io.read_bytes);
        let now = self.clock0 + scan.run.saturating_sub(self.elapsed0);
        q.sh_spend_progress(
            ShSpendPosition {
                phase: ShSpendPhase::Scan,
                at_bytes: None,
                read_bytes,
                scan: Some(scan),
            },
            now,
        );
        let wait = throttle_wait(charged, self.meter.elapsed(), self.throttle.read_kib_s);
        if !wait.is_zero() {
            self.meter.sleep(wait);
            self.slept += wait;
        }
        !self.stop.load(AtomicOrdering::SeqCst)
    }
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
    /// Creates per chunk and edges per run of the sequential pass; 0 is
    /// the default.
    pub(crate) pass_chunk: AtomicU64,
    pub(crate) pass_spill: AtomicU64,
    pub work: ShSpendWork,
    progress: Mutex<Option<ShSpendProgressMark>>,
    /// The position of the phase under way, for [`Query::sh_spend_status`].
    live: Mutex<Option<ShSpendLive>>,
    /// The height through which the lists hold every best-chain spend of
    /// the tracked scripts; `None` until a start, a scan or a block sets
    /// it, and after an applied height that skips a block.
    applied: Mutex<Option<u32>>,
    /// From the start: the scripthash watermark the recovery set, and the
    /// value of [`SH_SPEND_APPLIED_NAME`] when the index opened its files.
    start: Mutex<ShSpendStart>,
    /// The value last written to [`SH_SPEND_APPLIED_NAME`].
    written: Mutex<Option<Option<u32>>>,
}

#[derive(Default)]
struct ShSpendStart {
    recovered: Option<Option<u32>>,
    on_disk: Option<Option<u32>>,
}

/// Time between two progress lines of the spend index's background thread.
pub const SH_SPEND_PROGRESS_EVERY: Duration = Duration::from_secs(600);

/// What the spend index's background thread is doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShSpendPhase {
    /// Between backfill rounds, or before the scripthash index has a
    /// watermark.
    Wait,
    /// The activation scan of the create index.
    Scan,
    /// The per-script backfill.
    Script,
    /// The read of the sequential pass.
    Pass,
    /// The merge of the sequential pass.
    Merge,
}

impl ShSpendPhase {
    fn as_str(self) -> &'static str {
        match self {
            Self::Wait => "wait",
            Self::Scan => "scan",
            Self::Script => "script",
            Self::Pass => "pass",
            Self::Merge => "merge",
        }
    }
}

/// Where the background thread is, for [`Query::sh_spend_progress`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShSpendPosition {
    pub phase: ShSpendPhase,
    /// The pass read's position and end, as bytes of `txout.body` plus
    /// `spent.body` before them; `None` outside the pass read.
    pub at_bytes: Option<(u64, u64)>,
    /// The process's read counter (`/proc/self/io` `read_bytes`); `None`
    /// where there is none.
    pub read_bytes: Option<u64>,
    /// The scan's position and reads; `None` outside the scan.
    pub scan: Option<ShSpendScanPosition>,
}

/// Where the activation scan is, and what it read, in this run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShSpendScanPosition {
    /// 8-byte head words before the position: the `.val` slots of the main
    /// shards, then the overflow head files in 8-byte steps.
    pub slots: u64,
    pub slots_total: u64,
    /// Time since this run started.
    pub run: Duration,
    /// The rest at the slot rate of this run; `None` before the run is
    /// [`SH_SPEND_SCAN_ETA_AFTER`] old or has passed a slot.
    pub eta: Option<Duration>,
    /// Time slept for the read budget.
    pub slept: Duration,
    /// Bytes the scan asked of the files, page cache hits included.
    pub counted_bytes: u64,
    /// Bytes the read budget holds ([`ShSpendScanMeter`]).
    pub charged_bytes: u64,
    /// The scan thread's read counters since the run started.
    pub thread: Option<ProcIo>,
}

/// The phase under way, its position and where it started.
#[derive(Clone, Copy, Debug)]
struct ShSpendLive {
    phase: ShSpendPhase,
    at: Option<(u64, u64)>,
    started: Instant,
    at_start: u64,
    /// The scan's remaining time as its last position named it; the scan
    /// runs on the meter's clock, so the status takes it from there.
    scan_eta: Option<Option<Duration>>,
}

impl ShSpendLive {
    /// The remaining time at `now`: the scan's is the one its progress line
    /// names; other phases take the same rule over the time since they
    /// began.
    fn eta(&self, now: Instant) -> Option<Duration> {
        match self.scan_eta {
            Some(eta) => eta,
            None => {
                let (at, total) = self.at?;
                sh_spend_run_eta(
                    at.saturating_sub(self.at_start),
                    total.saturating_sub(at),
                    now.saturating_duration_since(self.started),
                )
            }
        }
    }
}

/// What the spend index is doing and whether it can answer, for the health
/// `/progress` route and the Esplora `/internal/sh-spend-index` route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShSpendStatus {
    /// Every script above the threshold is tracked and its history is
    /// complete: reads above `--max-sh-creates` no longer answer
    /// `scripthash spend index: building`.
    pub ready: bool,
    /// The phase of the background thread; `None` before its first report.
    pub phase: Option<&'static str>,
    pub scan_done: bool,
    pub tracked: u64,
    pub history_done: u64,
    pub history_pending: u64,
    /// Position and end of the phase: 8-byte head words in the scan, bytes
    /// of `txout.body` plus `spent.body` in the pass read; `None` elsewhere.
    pub done: Option<u64>,
    pub total: Option<u64>,
    /// The rest of the phase at its rate since it started; `None` before it
    /// moved.
    pub eta: Option<Duration>,
    /// Why the index is off for the rest of the run.
    pub disabled_reason: Option<String>,
    /// Lines of [`SH_SPEND_UNRESOLVED_NAME`], and of those the first
    /// [`SH_SPEND_UNRESOLVED_SHOWN`] and the count per reason.
    /// `unresolved_total` is `None` when the file is missing or does not
    /// read: how many keys the scan left unnamed is then unknown, not zero.
    pub unresolved_total: Option<u64>,
    pub unresolved: Vec<String>,
    pub unresolved_reasons: std::collections::BTreeMap<String, u64>,
}

/// The last progress line: its phase, time and read counter.
#[derive(Clone, Copy, Debug)]
struct ShSpendProgressMark {
    phase: ShSpendPhase,
    at: Instant,
    read_bytes: Option<u64>,
}

impl ShSpendIndex {
    fn keys_read(&self) -> std::sync::RwLockReadGuard<'_, Option<ShSpendKeys>> {
        self.keys.read().unwrap_or_else(|e| e.into_inner())
    }

    fn keys_write(&self) -> std::sync::RwLockWriteGuard<'_, Option<ShSpendKeys>> {
        self.keys.write().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn table_read(&self) -> std::sync::RwLockReadGuard<'_, Option<ScriptHashTable>> {
        self.table.read().unwrap_or_else(|e| e.into_inner())
    }

    /// A copy of the tracked set, `None` while the index is off.
    pub fn snapshot(&self) -> Option<ShSpendKeys> {
        self.keys_read().clone()
    }

    /// See the `applied` field: the height through which the lists are
    /// complete.
    pub fn applied_height(&self) -> Option<u32> {
        *self.applied.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn set_applied(&self, f: impl FnOnce(Option<u32>) -> Option<u32>) {
        let mut a = self.applied.lock().unwrap_or_else(|e| e.into_inner());
        *a = f(*a);
    }

    /// Once the recovery and the opened files are both known: the lower
    /// of the two heights.
    fn note_start(&self, f: impl FnOnce(&mut ShSpendStart)) {
        let mut st = self.start.lock().unwrap_or_else(|e| e.into_inner());
        f(&mut st);
        if let (Some(recovered), Some(on_disk)) = (st.recovered, st.on_disk) {
            self.set_applied(|_| match (recovered, on_disk) {
                (Some(r), Some(d)) => Some(r.min(d)),
                _ => None,
            });
        }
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
            history_keys: l(&w.history_keys),
            history_postings: l(&w.history_postings),
            history_read_bytes: l(&w.history_read_bytes),
            history_ns: l(&w.history_ns),
        }
    }
}

fn add_ns(a: &AtomicU64, t0: Instant) {
    a.fetch_add(t0.elapsed().as_nanos() as u64, AtomicOrdering::Relaxed);
}

impl Query {
    fn sh_spend_keys_path(&self) -> std::path::PathBuf {
        self.store.path().join(SH_SPEND_KEYS_NAME)
    }

    fn sh_spend_scan_path(&self) -> std::path::PathBuf {
        self.store.path().join(SH_SPEND_SCAN_NAME)
    }

    fn sh_spend_unresolved_path(&self) -> std::path::PathBuf {
        self.store.path().join(SH_SPEND_UNRESOLVED_NAME)
    }

    /// The lines of [`SH_SPEND_UNRESOLVED_NAME`]; none when it is missing
    /// or does not read.
    fn read_sh_spend_unresolved(&self) -> Vec<String> {
        self.read_sh_spend_unresolved_known().unwrap_or_default()
    }

    /// [`SH_SPEND_UNRESOLVED_NAME`] is there: the keys the scan left
    /// unnamed are on record, and no recovery is due
    /// ([`Self::sh_spend_recover`]).
    pub(crate) fn sh_spend_unresolved_on_record(&self) -> bool {
        self.sh_spend_unresolved_path().is_file()
    }

    /// The lines of [`SH_SPEND_UNRESOLVED_NAME`]; `None` when it is missing
    /// or does not read, so that the keys left unnamed are unknown.
    fn read_sh_spend_unresolved_known(&self) -> Option<Vec<String>> {
        std::fs::read_to_string(self.sh_spend_unresolved_path())
            .ok()
            .map(|t| t.lines().map(str::to_string).collect())
    }

    fn write_sh_spend_unresolved(&self, lines: &[String]) -> Result<(), QueryError> {
        let mut text = String::new();
        for l in lines {
            text.push_str(l);
            text.push('\n');
        }
        rbitcoin_store::file::write_synced_tmp_rename(
            &self.sh_spend_unresolved_path(),
            text.as_bytes(),
        )?;
        Ok(())
    }

    /// The scan position on disk. A missing file is a scan from the start;
    /// an unreadable one is too, and says so.
    fn read_sh_spend_scan(&self, threshold: u32) -> Option<ShSpendScanAt> {
        let buf = match std::fs::read(self.sh_spend_scan_path()) {
            Ok(b) => b,
            Err(_) => return None,
        };
        let at = ShSpendScanAt::decode(&buf, threshold);
        if at.is_none() {
            rbitcoin_log::warn!(
                "sh-spend-index: {SH_SPEND_SCAN_NAME} does not read; the scan starts over"
            );
        }
        at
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
        let (table, keys, on_disk) = match (opened, loaded) {
            (Some(t), Some(mut k)) => {
                if !k.scan_done {
                    k.scan = self.read_sh_spend_scan(k.threshold);
                }
                let on_disk = std::fs::read(self.sh_spend_applied_path())
                    .ok()
                    .and_then(|b| <[u8; 4]>::try_from(b.as_slice()).ok())
                    .map(u32::from_le_bytes);
                (t, k, on_disk)
            }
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
                (t, k, None)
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
        *self
            .sh_spend
            .written
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(on_disk);
        self.sh_spend.note_start(|st| st.on_disk = Some(on_disk));
        self.sh_spend_catch_up();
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
        let _ = std::fs::remove_file(self.sh_spend_applied_path());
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
        // A block above a gap: the lists first catch up to the block below.
        if let Some(prev) = height.0.checked_sub(1) {
            if self.sh_spend.applied_height().is_none_or(|a| a < prev) {
                self.sh_spend_catch_up_locked(Some(prev));
                if !self.sh_spend_index_enabled() {
                    return;
                }
            }
        }
        match self.sh_spend_apply_inner(height, header_fk, creates) {
            // A replayed block keeps the height; a skipped block makes it
            // unknown, since the lists then miss that block's spends.
            Ok(()) => self.sh_spend.set_applied(|a| match a {
                Some(x) if height.0 <= x => Some(x),
                Some(x) if height.0 == x + 1 => Some(height.0),
                _ => None,
            }),
            Err(e) => self.disable_sh_spend(&format!("apply at height {}", height.0), &e),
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
                // The scripthash in digest order, as `/scripthash/:hash`
                // reads it (`parse_scripthash`), so the logged value opens
                // that route.
                rbitcoin_log::info!(
                    "sh-spend-index: script {} crossed {} creates at height {}; live from there",
                    rbitcoin_primitives::hex_encode(sh),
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
        match self.sh_spend_undo_inner(height, tx_fks) {
            Ok(()) => self
                .sh_spend
                .set_applied(|a| a.map(|x| x.min(height.0.saturating_sub(1)))),
            Err(e) => self.disable_sh_spend(&format!("disconnect at height {}", height.0), &e),
        }
    }

    /// The scripthash watermark a start recovered, before the write-behind
    /// replays the blocks above it. With [`SH_SPEND_APPLIED_NAME`] it sets
    /// the applied height.
    #[doc(hidden)]
    pub fn sh_spend_note_recovered(&self, height: Option<u32>) {
        self.sh_spend.note_start(|st| st.recovered = Some(height));
    }

    /// Bring the live lists up to the scripthash watermark when the applied
    /// height is behind it or unknown: a path moved the watermark without
    /// the write-behind (Class A tail backfill, materialize, the rebuild of a
    /// degraded index), a run went without the flag, or the start found no
    /// [`SH_SPEND_APPLIED_NAME`]. Takes the appender lock.
    pub fn sh_spend_catch_up(&self) {
        let _appender = self.sh.appender.lock().unwrap();
        self.sh_spend_catch_up_locked(None);
    }

    /// [`Self::sh_spend_catch_up`] through `through`, or the watermark,
    /// with the appender lock held.
    fn sh_spend_catch_up_locked(&self, through: Option<u32>) {
        if !self.sh_spend_index_enabled() {
            return;
        }
        let Some(w) = through.or_else(|| self.sh_indexed_through_height()) else {
            return;
        };
        if let Err(e) = self.sh_spend_rebuild_live(w) {
            self.disable_sh_spend(&format!("live lists through height {w}"), &e);
        }
    }

    /// Empty every live list and apply the spends of each block from the
    /// lowest `live_from` up through `w` again. A live list holds nothing at
    /// or below its script's `live_from` and the histories come from the
    /// spend slots, so this needs nothing the lists held. Crossings are not
    /// looked for in these blocks; a script that crossed in one is tracked
    /// when a later block pays it.
    fn sh_spend_rebuild_live(&self, w: u32) -> Result<(), QueryError> {
        let was = self.sh_spend.applied_height();
        if was.is_some_and(|a| a >= w) {
            return Ok(());
        }
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(());
        };
        let Some(from) = keys.keys.values().min().map(|l| l.saturating_add(1)) else {
            self.sh_spend.set_applied(|_| Some(w));
            return Ok(());
        };
        let t0 = Instant::now();
        let before = self.sh_spend.work.postings.load(AtomicOrdering::Relaxed);
        {
            let table_guard = self.sh_spend.table_read();
            let Some(table) = table_guard.as_ref() else {
                return Ok(());
            };
            let scripts: Vec<[u8; 32]> = keys.keys.keys().copied().collect();
            self.clear_sh_spend_live(table, &scripts)?;
        }
        for h in from..=w {
            let (header_fk, _) = self
                .header_at_height(Height(h))?
                .ok_or(StoreError::Corrupt(
                    "sh-spend-index: confirmed height without header",
                ))?;
            self.sh_spend_apply_inner(Height(h), header_fk, &[])?;
        }
        self.sh_spend.set_applied(|_| Some(w));
        self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
        let postings = self
            .sh_spend
            .work
            .postings
            .load(AtomicOrdering::Relaxed)
            .saturating_sub(before);
        rbitcoin_log::info!(
            "sh-spend-index: live lists rebuilt applied_was={} through={w} from={from} blocks={} \
             scripts={} postings={postings} elapsed_ms={}",
            was.map_or_else(|| "unknown".to_string(), |a| a.to_string()),
            (w + 1).saturating_sub(from),
            keys.keys.len(),
            t0.elapsed().as_millis()
        );
        Ok(())
    }

    /// The scripthash index went degraded: the blocks it connects apply no
    /// spends, so the lists are complete only through the height they hold.
    pub(crate) fn sh_spend_note_degraded(&self) {
        self.sh_spend.set_applied(|_| None);
    }

    fn sh_spend_applied_path(&self) -> std::path::PathBuf {
        self.store.path().join(SH_SPEND_APPLIED_NAME)
    }

    fn sh_spend_undo_inner(&self, height: Height, tx_fks: &[Fk]) -> Result<(), QueryError> {
        let table_guard = self.sh_spend.table_read();
        let Some(table) = table_guard.as_ref() else {
            return Ok(());
        };
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(());
        };
        // The block's spends sit in the live list of a script tracked from
        // below it and in the history of one tracked from it or above.
        let rows = self.sh_block_rows(tx_fks, |k| keys.keys.contains_key(k))?;
        let groups: Vec<([u8; 32], Vec<Fk>)> = rows
            .into_iter()
            .filter(|(_, b)| !b.spends.is_empty())
            .map(|(sh, b)| {
                let key = if keys.keys[&sh] < height.0 {
                    sh_spend_live_key(&sh)
                } else {
                    sh_spend_history_key(&sh)
                };
                (key, b.spends.iter().map(|s| s.spender_fk).collect())
            })
            .collect();
        if !groups.is_empty() {
            table.unlink_creates_batch(&groups)?;
            table.commit_deferred_empty_heads()?;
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

    pub(crate) fn persist_sh_spend_inner(&self) -> Result<(), QueryError> {
        let applied = self.sh_spend.applied_height();
        if let Some(table) = self.sh_spend.table_read().as_ref() {
            table.flush()?;
        }
        self.write_sh_spend_applied(applied)?;
        if !self.sh_spend.dirty.swap(false, AtomicOrdering::SeqCst) {
            return Ok(());
        }
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(());
        };
        // The scan position names keys the keys file holds, so it is
        // written after it, from the same snapshot.
        let written = rbitcoin_store::file::write_synced_tmp_rename(
            &self.sh_spend_keys_path(),
            &keys.encode(),
        )
        .and_then(|()| self.write_sh_spend_scan(&keys));
        if let Err(e) = written {
            self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
            return Err(e);
        }
        Ok(())
    }

    /// [`SH_SPEND_SCAN_NAME`] for `keys.scan`; removed when there is none.
    fn write_sh_spend_scan(&self, keys: &ShSpendKeys) -> Result<(), QueryError> {
        let path = self.sh_spend_scan_path();
        match &keys.scan {
            Some(at) => {
                rbitcoin_store::file::write_synced_tmp_rename(&path, &at.encode(keys.threshold))
            }
            None => match std::fs::remove_file(&path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(StoreError::io(&path, e)),
                _ => Ok(()),
            },
        }
    }

    /// Write [`SH_SPEND_APPLIED_NAME`] when `applied` is not the value on
    /// disk; `None` removes it.
    fn write_sh_spend_applied(&self, applied: Option<u32>) -> Result<(), QueryError> {
        let mut written = self
            .sh_spend
            .written
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if *written == Some(applied) {
            return Ok(());
        }
        let path = self.sh_spend_applied_path();
        match applied {
            Some(h) => rbitcoin_store::file::write_synced_tmp_rename(&path, &h.to_le_bytes())?,
            None => match std::fs::remove_file(&path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    return Err(StoreError::io(&path, e))
                }
                _ => {}
            },
        }
        *written = Some(applied);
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
    /// Runs beside block connects; only the inserts take the appender lock.
    /// Does nothing once a scan has ended.
    ///
    /// The main shards are read in runs of [`SH_SPEND_SCAN_CHECKPOINT_SLOTS`]
    /// slots. After each run the scripts found in it are tracked and the
    /// position after it is kept with them ([`ShSpendKeys::scan`]), so a
    /// scan stopped or cut by a crash continues there. The overflow layers
    /// change with every block and are read whole at the end.
    pub fn sh_spend_activate(
        &self,
        throttle: ShSpendBackfillThrottle,
        stop: &AtomicBool,
    ) -> Result<Option<ShSpendScan>, QueryError> {
        self.sh_spend_activate_with(throttle, stop, &mut || {})
    }

    /// [`Self::sh_spend_activate`] with `between` run once, after the first
    /// listing that found keys and before they are named and tracked.
    #[doc(hidden)]
    pub fn sh_spend_activate_with(
        &self,
        throttle: ShSpendBackfillThrottle,
        stop: &AtomicBool,
        between: &mut dyn FnMut(),
    ) -> Result<Option<ShSpendScan>, QueryError> {
        self.sh_spend_scan_with(
            throttle,
            stop,
            SH_SPEND_SCAN_CHECKPOINT_SLOTS,
            between,
            &mut || {},
        )
    }

    /// [`Self::sh_spend_activate_with`] with checkpoints every
    /// `every_slots` slots and `checkpoint` run after each checkpoint in
    /// the main shards is written.
    #[doc(hidden)]
    pub fn sh_spend_scan_with(
        &self,
        throttle: ShSpendBackfillThrottle,
        stop: &AtomicBool,
        every_slots: u64,
        between: &mut dyn FnMut(),
        checkpoint: &mut dyn FnMut(),
    ) -> Result<Option<ShSpendScan>, QueryError> {
        self.sh_spend_scan_metered(
            throttle,
            stop,
            every_slots,
            between,
            checkpoint,
            &mut ProcScanMeter::new(),
        )
    }

    /// [`Self::sh_spend_scan_with`] with the clock, sleep and read counters
    /// of `meter`.
    #[doc(hidden)]
    pub fn sh_spend_scan_metered(
        &self,
        throttle: ShSpendBackfillThrottle,
        stop: &AtomicBool,
        every_slots: u64,
        between: &mut dyn FnMut(),
        checkpoint: &mut dyn FnMut(),
        meter: &mut dyn ShSpendScanMeter,
    ) -> Result<Option<ShSpendScan>, QueryError> {
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(None);
        };
        if keys.scan_done || !self.sh_spend_index_enabled() {
            return Ok(None);
        }
        let store = self.store.path();
        let shards = sh_census_main_shards(store)?;
        let main_total: u64 = shards.iter().map(|s| s.val_bytes).sum();
        let total = main_total.saturating_add(sh_census_overflow_bytes(store)?);
        let before = |name: &str| head_bytes_before(&shards, name);
        let (from, at, unresolved_lines) =
            self.sh_spend_scan_resume(keys.scan.as_ref(), &shards, main_total, total)?;
        let t0 = Instant::now();
        let elapsed0 = meter.elapsed();
        let thread0 = meter.thread();
        let opts = sh_spend_scan_opts(keys.threshold);
        let mut run = ShSpendScanRun {
            throttle,
            stop,
            meter,
            done_reads: 0,
            census_reads: 0,
            charge: ShSpendScanCharge {
                thread0,
                ..ShSpendScanCharge::default()
            },
            slept: Duration::ZERO,
            start_at: at,
            clock0: t0,
            elapsed0,
            at,
            main_total,
            total,
            listed: 0,
            unresolved: 0,
            reasons: ShSpendUnresolved::default(),
            shared_lists: 0,
            unresolved_lines,
            write_lines: true,
            added: 0,
            live_from: 0,
            between: Some(between),
            checkpoint,
        };
        if !matches!(from, Some(ShSpendScanAt::Overflow)) {
            let resume = match from {
                Some(ShSpendScanAt::Main { pos, .. }) => Some(pos),
                _ => None,
            };
            let mut failed: Option<QueryError> = None;
            let census = {
                let run = std::cell::RefCell::new(&mut run);
                let mut on_checkpoint = |pos: &ShCensusPos, found: Vec<LargeKey>| {
                    let mut r = run.borrow_mut();
                    let next = match shards.iter().find(|s| s.name == pos.shard) {
                        Some(shard) if pos.slot < shard.val_bytes / 8 => ShSpendScanAt::Main {
                            pos: pos.clone(),
                            shard: shard.clone(),
                        },
                        _ => match shards.iter().skip_while(|s| s.name != pos.shard).nth(1) {
                            Some(next) => ShSpendScanAt::Main {
                                pos: ShCensusPos {
                                    shard: next.name.clone(),
                                    slot: 0,
                                },
                                shard: next.clone(),
                            },
                            None => ShSpendScanAt::Overflow,
                        },
                    };
                    let reached = match &next {
                        ShSpendScanAt::Overflow => main_total,
                        ShSpendScanAt::Main { pos, .. } => {
                            before(&pos.shard).saturating_add(pos.slot.saturating_mul(8))
                        }
                    };
                    match self.sh_spend_scan_checkpoint(&mut r, &found, Some(next)) {
                        Ok(true) => {
                            r.at = reached;
                            (r.checkpoint)();
                            Ok(r.pace(self))
                        }
                        Ok(false) => Ok(false),
                        Err(e) => {
                            failed = Some(e);
                            Ok(false)
                        }
                    }
                };
                let mut cp = ShCensusCheckpoints {
                    from: resume,
                    every_slots,
                    at: &mut on_checkpoint,
                };
                sh_census_main_resumable(
                    store,
                    opts,
                    &mut cp,
                    &mut |line| rbitcoin_log::debug!(Query, "{line}"),
                    &mut |read| {
                        let mut r = run.borrow_mut();
                        r.census_reads = read.read_bytes;
                        r.at = r.start_at.saturating_add(read.head_bytes).min(r.main_total);
                        r.pace(self)
                    },
                )
            };
            if let Some(e) = failed {
                return Err(e);
            }
            match census {
                Ok(_) => {}
                Err(StoreError::Cancelled(_)) => return Ok(None),
                Err(e) => return Err(e),
            }
            run.done_reads = run.done_reads.saturating_add(run.census_reads);
            run.census_reads = 0;
        }
        let ovf = match sh_census_overflow_paced(
            store,
            opts,
            &mut |line| rbitcoin_log::debug!(Query, "{line}"),
            &mut |read| {
                run.census_reads = read.read_bytes;
                run.at = run
                    .main_total
                    .saturating_add(read.head_bytes)
                    .min(run.total);
                run.pace(self)
            },
        ) {
            Ok(c) => c,
            Err(StoreError::Cancelled(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        run.done_reads = run.done_reads.saturating_add(run.census_reads);
        run.census_reads = 0;
        run.at = run.total;
        if !self.sh_spend_scan_checkpoint(&mut run, &ovf.large_keys, None)? {
            return Ok(None);
        }
        let thread_now = run.meter.thread();
        let scan = ShSpendScan {
            listed: run.listed,
            unresolved: run.unresolved,
            reasons: run.reasons,
            shared_lists: run.shared_lists,
            added: run.added,
            live_from: run.live_from,
            read_bytes: run.done_reads,
            charged_bytes: run.charge.charged(thread_now, run.counted()),
            slept: run.slept,
            elapsed: t0.elapsed(),
        };
        log_sh_spend_scan_done("scan", &scan, keys.threshold, run.unresolved_lines.len());
        Ok(Some(scan))
    }

    /// The follow-up of an ended scan over [`SH_SPEND_UNRESOLVED_NAME`].
    /// A line of a main-shard key is named again where its head word names
    /// it now ([`Self::sh_name_large_key`]). The overflow layers, where a
    /// seal or a promotion moves keys to other files, are read again whole
    /// when a line names one of them, and every key above the threshold
    /// there is named. Scripts named are tracked from the scripthash
    /// watermark and their lines leave the file; a key still unnamed keeps
    /// a line with its reason now, and a line that does not parse stays.
    /// Reads at most `throttle.read_kib_s` on average. `None` when the scan
    /// has not ended, the file is empty, the index went away or `stop` is
    /// set; the file then keeps every line not yet read again.
    pub fn sh_spend_follow_up(
        &self,
        throttle: ShSpendBackfillThrottle,
        stop: &AtomicBool,
    ) -> Result<Option<ShSpendScan>, QueryError> {
        self.sh_spend_follow_up_metered(throttle, stop, &mut ProcScanMeter::new())
    }

    /// [`Self::sh_spend_follow_up`] with the clock, sleep and read counters
    /// of `meter`.
    #[doc(hidden)]
    pub fn sh_spend_follow_up_metered(
        &self,
        throttle: ShSpendBackfillThrottle,
        stop: &AtomicBool,
        meter: &mut dyn ShSpendScanMeter,
    ) -> Result<Option<ShSpendScan>, QueryError> {
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(None);
        };
        if !keys.scan_done || !self.sh_spend_index_enabled() {
            return Ok(None);
        }
        let Some(lines) = self.read_sh_spend_unresolved_known() else {
            rbitcoin_log::warn!(
                "sh-spend-index: {SH_SPEND_UNRESOLVED_NAME} is missing or does not read; \
                 the keys the scan left unnamed are unknown"
            );
            return Ok(None);
        };
        if lines.is_empty() {
            return Ok(None);
        }
        let store = self.store.path();
        let ovf_dir = ShFiles::CREATES.ovf_dir(store);
        let (mut kept, mut ovf_lines, mut main) = (Vec::new(), Vec::new(), Vec::new());
        for line in lines {
            match LargeKey::from_line(&line) {
                Some(k) if k.word_under(&ovf_dir) => ovf_lines.push(line),
                Some(k) => main.push(k),
                None => kept.push(line),
            }
        }
        let total = if ovf_lines.is_empty() {
            0
        } else {
            sh_census_overflow_bytes(store)?
        };
        rbitcoin_log::info!(
            "sh-spend-index: follow-up starts main={} overflow={} unparsed={} at_bytes=0 of {total}",
            main.len(),
            ovf_lines.len(),
            kept.len()
        );
        let t0 = Instant::now();
        let elapsed0 = meter.elapsed();
        let thread0 = meter.thread();
        let mut checkpoint = || {};
        // Overflow lines stay in the file until the overflow is read again.
        kept.extend(ovf_lines.iter().cloned());
        let mut run = ShSpendScanRun {
            throttle,
            stop,
            meter,
            done_reads: 0,
            census_reads: 0,
            charge: ShSpendScanCharge {
                thread0,
                ..ShSpendScanCharge::default()
            },
            slept: Duration::ZERO,
            start_at: 0,
            clock0: t0,
            elapsed0,
            at: 0,
            main_total: 0,
            total,
            listed: 0,
            unresolved: 0,
            reasons: ShSpendUnresolved::default(),
            shared_lists: 0,
            unresolved_lines: kept,
            write_lines: true,
            added: 0,
            live_from: 0,
            between: None,
            checkpoint: &mut checkpoint,
        };
        if !self.sh_spend_scan_checkpoint(&mut run, &main, None)? {
            return Ok(None);
        }
        if !ovf_lines.is_empty() {
            let ovf = match sh_census_overflow_paced(
                store,
                sh_spend_scan_opts(keys.threshold),
                &mut |line| rbitcoin_log::debug!(Query, "{line}"),
                &mut |read| {
                    run.census_reads = read.read_bytes;
                    run.at = read.head_bytes.min(run.total);
                    run.pace(self)
                },
            ) {
                Ok(c) => c,
                Err(StoreError::Cancelled(_)) => return Ok(None),
                Err(e) => return Err(e),
            };
            run.done_reads = run.done_reads.saturating_add(run.census_reads);
            run.census_reads = 0;
            run.at = run.total;
            let reread: std::collections::HashSet<String> = ovf_lines.into_iter().collect();
            run.unresolved_lines.retain(|l| !reread.contains(l));
            if !self.sh_spend_scan_checkpoint(&mut run, &ovf.large_keys, None)? {
                return Ok(None);
            }
        }
        self.write_sh_spend_unresolved(&run.unresolved_lines)?;
        let thread_now = run.meter.thread();
        let scan = ShSpendScan {
            listed: run.listed,
            unresolved: run.unresolved,
            reasons: run.reasons,
            shared_lists: run.shared_lists,
            added: run.added,
            live_from: run.live_from,
            read_bytes: run.done_reads,
            charged_bytes: run.charge.charged(thread_now, run.counted()),
            slept: run.slept,
            elapsed: t0.elapsed(),
        };
        log_sh_spend_scan_done(
            "follow-up",
            &scan,
            keys.threshold,
            run.unresolved_lines.len(),
        );
        Ok(Some(scan))
    }

    /// Where a scan goes on: the position the keys name if its main shard
    /// is unchanged, else the start; the head-word bytes before that
    /// position; and the unresolved lines the run carries on (none from the
    /// start, whose file it empties). Logs the start or resume line.
    fn sh_spend_scan_resume(
        &self,
        scan: Option<&ShSpendScanAt>,
        shards: &[ShCensusShard],
        main_total: u64,
        total: u64,
    ) -> Result<(Option<ShSpendScanAt>, u64, Vec<String>), QueryError> {
        let from = match scan {
            None => None,
            Some(ShSpendScanAt::Overflow) => Some(ShSpendScanAt::Overflow),
            Some(ShSpendScanAt::Main { pos, shard }) => {
                if shards.contains(shard) {
                    Some(ShSpendScanAt::Main {
                        pos: pos.clone(),
                        shard: shard.clone(),
                    })
                } else {
                    rbitcoin_log::warn!(
                        "sh-spend-index: main shard {} changed since the scan stopped; \
                         the scan starts over",
                        shard.name
                    );
                    None
                }
            }
        };
        let at = match &from {
            None => 0,
            Some(ShSpendScanAt::Overflow) => main_total,
            Some(ShSpendScanAt::Main { pos, .. }) => {
                head_bytes_before(shards, &pos.shard).saturating_add(pos.slot.saturating_mul(8))
            }
        };
        match &from {
            None => rbitcoin_log::info!(
                "sh-spend-index: scan starts shards={} at_bytes=0 of {total}",
                shards.len()
            ),
            Some(ShSpendScanAt::Overflow) => rbitcoin_log::info!(
                "sh-spend-index: scan resumes at=overflow shards={} at_bytes={at} of {total}",
                shards.len()
            ),
            Some(ShSpendScanAt::Main { pos, .. }) => rbitcoin_log::info!(
                "sh-spend-index: scan resumes at=shard {} slot {} shards={} at_bytes={at} of {total}",
                pos.shard,
                pos.slot,
                shards.len()
            ),
        }
        let unresolved_lines = match &from {
            None => {
                self.write_sh_spend_unresolved(&[])?;
                Vec::new()
            }
            Some(_) => self.read_sh_spend_unresolved(),
        };
        Ok((from, at, unresolved_lines))
    }

    /// Name the scripts of `found`, track the untracked ones from the
    /// scripthash watermark, and keep `next` as the scan position with
    /// them; `None` ends the scan. Both land in the keys in one step and
    /// are written under the appender lock before it returns, the keys file
    /// first, so the scan file on disk never names a position past a script
    /// the keys file lacks. `false` when the scan stopped or the index went
    /// away. The reads of naming and tracking are charged as process reads
    /// ([`ShSpendScanRun::window`]).
    fn sh_spend_scan_checkpoint(
        &self,
        run: &mut ShSpendScanRun<'_, '_>,
        found: &[LargeKey],
        next: Option<ShSpendScanAt>,
    ) -> Result<bool, QueryError> {
        if !found.is_empty() {
            if let Some(between) = run.between.take() {
                between();
            }
        }
        let mut named = Vec::with_capacity(found.len());
        let lines_before = run.unresolved_lines.len();
        for key in found {
            // Without process counters: one body read per resolved create
            // and one head page per candidate.
            let got = run.window(17 * 4096, || self.sh_name_large_key(key))?;
            match got {
                ShListedName::Named(shs) => {
                    if shs.len() > 1 {
                        run.shared_lists += 1;
                    }
                    named.extend(shs);
                }
                other => {
                    run.unresolved += 1;
                    run.reasons.count(&other);
                    let line = unresolved_line(&other, key);
                    if !run.unresolved_lines.contains(&line) {
                        run.unresolved_lines.push(line);
                    }
                }
            }
            if !run.pace(self) {
                return Ok(false);
            }
        }
        run.listed += found.len() as u64;
        if run.write_lines && run.unresolved_lines.len() != lines_before {
            self.write_sh_spend_unresolved(&run.unresolved_lines)?;
        }
        let done = next.is_none();
        let tracked = run.window(0, || self.sh_spend_scan_track(&mut named, next, done))?;
        match tracked {
            None => Ok(false),
            Some(None) => Ok(true),
            Some(Some(live_from)) => {
                run.added += named.len() as u64;
                run.live_from = live_from;
                Ok(true)
            }
        }
    }

    /// The recovery of an ended scan whose [`SH_SPEND_UNRESOLVED_NAME`] is
    /// missing, as after a scan by a build that kept no
    /// such file: the keys it left unnamed are then known nowhere. The
    /// census reads every head word again at the read budget and lists the
    /// keys above the threshold. A key is skipped when a tracked script's
    /// head names its list both before and after the census (lists only
    /// grow and move to new places, so that script owned the place
    /// throughout). Every other key is named and its scripts tracked from
    /// the scripthash watermark; a tracked key whose list moved is named
    /// again, which tracks nothing new. Keys still unnamed are written to
    /// the file at the end, in one atomic write, so a stop or a crash
    /// before it leaves the file missing and the next start recovers
    /// again. `None` when the scan has not ended, the file is there, the
    /// index went away or `stop` is set.
    pub fn sh_spend_recover(
        &self,
        throttle: ShSpendBackfillThrottle,
        stop: &AtomicBool,
    ) -> Result<Option<ShSpendRecovery>, QueryError> {
        self.sh_spend_recover_with(throttle, stop, &mut || {})
    }

    /// [`Self::sh_spend_recover`] with `between` run after the census and
    /// before the second head lookup of the tracked scripts.
    #[doc(hidden)]
    pub fn sh_spend_recover_with(
        &self,
        throttle: ShSpendBackfillThrottle,
        stop: &AtomicBool,
        between: &mut dyn FnMut(),
    ) -> Result<Option<ShSpendRecovery>, QueryError> {
        let meter: &mut dyn ShSpendScanMeter = &mut ProcScanMeter::new();
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(None);
        };
        if !keys.scan_done || !self.sh_spend_index_enabled() || self.sh_spend_unresolved_on_record()
        {
            return Ok(None);
        }
        let store = self.store.path();
        let shards = sh_census_main_shards(store)?;
        let main_total: u64 = shards.iter().map(|s| s.val_bytes).sum();
        let total = main_total.saturating_add(sh_census_overflow_bytes(store)?);
        let tracked: Vec<[u8; 32]> = keys.keys.keys().copied().collect();
        rbitcoin_log::info!(
            "sh-spend-index: recovery starts tracked={} shards={} slots=0 of {}",
            tracked.len(),
            shards.len(),
            total / 8
        );
        let t0 = Instant::now();
        let elapsed0 = meter.elapsed();
        let thread0 = meter.thread();
        let mut checkpoint = || {};
        let mut run = ShSpendScanRun {
            throttle,
            stop,
            meter,
            done_reads: 0,
            census_reads: 0,
            charge: ShSpendScanCharge {
                thread0,
                ..ShSpendScanCharge::default()
            },
            slept: Duration::ZERO,
            start_at: 0,
            clock0: t0,
            elapsed0,
            at: 0,
            main_total,
            total,
            listed: 0,
            unresolved: 0,
            reasons: ShSpendUnresolved::default(),
            shared_lists: 0,
            unresolved_lines: Vec::new(),
            write_lines: false,
            added: 0,
            live_from: 0,
            between: None,
            checkpoint: &mut checkpoint,
        };
        let Some(before) = self.sh_spend_tracked_places(&mut run, &tracked)? else {
            return Ok(None);
        };
        let opts = sh_spend_scan_opts(keys.threshold);
        let mut found: Vec<LargeKey> = Vec::new();
        let census = {
            let run = std::cell::RefCell::new(&mut run);
            let mut on_checkpoint = |_: &ShCensusPos, keys: Vec<LargeKey>| {
                found.extend(keys);
                Ok(run.borrow_mut().pace(self))
            };
            let mut cp = ShCensusCheckpoints {
                from: None,
                every_slots: SH_SPEND_SCAN_CHECKPOINT_SLOTS,
                at: &mut on_checkpoint,
            };
            sh_census_main_resumable(
                store,
                opts,
                &mut cp,
                &mut |line| rbitcoin_log::debug!(Query, "{line}"),
                &mut |read| {
                    let mut r = run.borrow_mut();
                    r.census_reads = read.read_bytes;
                    r.at = read.head_bytes.min(r.main_total);
                    r.pace(self)
                },
            )
        };
        match census {
            Ok(_) => {}
            Err(StoreError::Cancelled(_)) => return Ok(None),
            Err(e) => return Err(e),
        }
        run.done_reads = run.done_reads.saturating_add(run.census_reads);
        run.census_reads = 0;
        let ovf = match sh_census_overflow_paced(
            store,
            opts,
            &mut |line| rbitcoin_log::debug!(Query, "{line}"),
            &mut |read| {
                run.census_reads = read.read_bytes;
                run.at = run
                    .main_total
                    .saturating_add(read.head_bytes)
                    .min(run.total);
                run.pace(self)
            },
        ) {
            Ok(c) => c,
            Err(StoreError::Cancelled(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        run.done_reads = run.done_reads.saturating_add(run.census_reads);
        run.census_reads = 0;
        run.at = run.total;
        found.extend(ovf.large_keys);
        between();
        let Some(after) = self.sh_spend_tracked_places(&mut run, &tracked)? else {
            return Ok(None);
        };
        let owned: std::collections::HashSet<ListPlace> = before
            .into_iter()
            .filter(|(sh, place)| after.get(sh) == Some(place))
            .map(|(_, place)| place)
            .collect();
        let census_keys = found.len() as u64;
        let open: Vec<LargeKey> = found
            .into_iter()
            .filter(|k| !owned.contains(&k.place()))
            .collect();
        let skipped = census_keys - open.len() as u64;
        if !self.sh_spend_scan_checkpoint(&mut run, &open, None)? {
            return Ok(None);
        }
        self.write_sh_spend_unresolved(&run.unresolved_lines)?;
        let thread_now = run.meter.thread();
        let scan = ShSpendScan {
            listed: run.listed,
            unresolved: run.unresolved,
            reasons: run.reasons,
            shared_lists: run.shared_lists,
            added: run.added,
            live_from: run.live_from,
            read_bytes: run.done_reads,
            charged_bytes: run.charge.charged(thread_now, run.counted()),
            slept: run.slept,
            elapsed: t0.elapsed(),
        };
        rbitcoin_log::info!(
            "sh-spend-index: recovery done census_keys={census_keys} tracked={} \
             already_tracked={skipped} named={} added={} unresolved={} unreadable={} \
             creates_unread={} no_common_script={} no_matching_list={} ambiguous={} \
             read_bytes={} charged_bytes={} slept_ms={} elapsed_ms={}",
            tracked.len(),
            scan.listed - scan.unresolved,
            scan.added,
            scan.unresolved,
            scan.reasons.unreadable,
            scan.reasons.creates_unread,
            scan.reasons.no_common_script,
            scan.reasons.no_matching_list,
            scan.reasons.ambiguous,
            scan.read_bytes,
            scan.charged_bytes,
            scan.slept.as_millis(),
            scan.elapsed.as_millis()
        );
        Ok(Some(ShSpendRecovery {
            census_keys,
            already_tracked: skipped,
            scan,
        }))
    }

    /// The list place each of `tracked` has in the head now: one head
    /// lookup per script, charged as an index page and a head page
    /// ([`ScriptHashTable::locate_head`]). A script without a list (inline
    /// or absent) has none. `None` once `stop` is set.
    fn sh_spend_tracked_places(
        &self,
        run: &mut ShSpendScanRun<'_, '_>,
        tracked: &[[u8; 32]],
    ) -> Result<Option<HashMap<[u8; 32], ListPlace>>, QueryError> {
        let t = &self.store.scripthash;
        let mut out = HashMap::with_capacity(tracked.len());
        for (i, sh) in tracked.iter().enumerate() {
            let got = run.window(2 * 4096, || t.locate_head(sh))?;
            if let Some((value, home)) = got {
                let body = t.body_for(sh, home.into()).path();
                if let Some(place) = ListPlace::of(body, &value) {
                    out.insert(*sh, place);
                }
            }
            if i % SH_SPEND_PLACE_PACE == 0 && !run.pace(self) {
                return Ok(None);
            }
        }
        Ok(Some(out))
    }

    /// The tracking step of [`Self::sh_spend_scan_checkpoint`]: `named`
    /// keeps the scripts it tracked. `None` when the index went away,
    /// `Some(None)` when it kept only the position, else the `live_from` of
    /// the scripts it tracked.
    fn sh_spend_scan_track(
        &self,
        named: &mut Vec<[u8; 32]>,
        next: Option<ShSpendScanAt>,
        done: bool,
    ) -> Result<Option<Option<u32>>, QueryError> {
        let _appender = self.sh.appender.lock().unwrap();
        if !self.sh_spend_index_enabled() {
            return Ok(None);
        }
        if named.is_empty() && !done {
            let mut g = self.sh_spend.keys_write();
            let Some(k) = g.as_mut() else {
                return Ok(None);
            };
            k.scan = next;
            drop(g);
            self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
            self.persist_sh_spend_inner()?;
            return Ok(Some(None));
        }
        let Some(live_from) = self.sh_indexed_through_height() else {
            return Ok(None);
        };
        let table_guard = self.sh_spend.table_read();
        let Some(table) = table_guard.as_ref() else {
            return Ok(None);
        };
        let tracked = self.sh_spend.snapshot().unwrap_or_default();
        named.sort_unstable();
        named.dedup();
        named.retain(|sh| !tracked.keys.contains_key(sh));
        self.clear_sh_spend_live(table, named)?;
        let mut g = self.sh_spend.keys_write();
        let Some(k) = g.as_mut() else {
            return Ok(None);
        };
        for sh in named.iter() {
            k.keys.insert(*sh, live_from);
        }
        k.scan = next;
        k.scan_done = done;
        drop(g);
        self.sh_spend.set_applied(|_| Some(live_from));
        self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
        drop(table_guard);
        self.persist_sh_spend_inner()?;
        Ok(Some(Some(live_from)))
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
        let tracked = keys.as_ref().map_or(0, |k| k.keys.len() as u64);
        let history_done = keys.as_ref().map_or(0, |k| {
            k.history_done
                .iter()
                .filter(|sh| k.keys.contains_key(*sh))
                .count() as u64
        });
        Some(ShSpendInfo {
            synced: scan_done && at_tip && disabled_reason.is_none(),
            best_block_height: best.unwrap_or(0),
            threshold: keys.as_ref().map_or(0, |k| k.threshold),
            scan_done,
            tracked,
            disk_bytes: sh_spend_disk_bytes(self.store.path(), &self.sh_spend_keys_path()),
            history_done,
            history_pending: tracked - history_done,
            history_pass: self.sh_spend_pass_info(),
            work: self.sh_spend.work_snapshot(),
            disabled_reason,
        })
    }
}

impl Query {
    /// [`Self::sh_spend_progress`] now, with the process's read counter.
    pub fn sh_spend_progress_now(&self, phase: ShSpendPhase, at_bytes: Option<(u64, u64)>) {
        let read_bytes = crate::sh_spend_backfill::ProcIo::sample().map(|io| io.read_bytes);
        self.sh_spend_progress(
            ShSpendPosition {
                phase,
                at_bytes,
                read_bytes,
                scan: None,
            },
            Instant::now(),
        );
    }

    /// Log the backfill progress at INFO when the phase changed or
    /// [`SH_SPEND_PROGRESS_EVERY`] passed since the last line, so an
    /// operator without the RPC listener can follow it. The line carries
    /// the `getindexinfo` history fields, the pass position and the read
    /// rate since the last line of the same phase. Returns the line it
    /// logged. Without `--sh-spend-index` it logs nothing.
    pub fn sh_spend_progress(&self, pos: ShSpendPosition, now: Instant) -> Option<String> {
        self.note_sh_spend_live(&pos, now);
        let mut mark = self
            .sh_spend
            .progress
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let prev = *mark;
        if let Some(m) = prev {
            if m.phase == pos.phase && now.saturating_duration_since(m.at) < SH_SPEND_PROGRESS_EVERY
            {
                return None;
            }
        }
        let info = self.sh_spend_info()?;
        *mark = Some(ShSpendProgressMark {
            phase: pos.phase,
            at: now,
            read_bytes: pos.read_bytes,
        });
        drop(mark);
        let pass = match &info.history_pass {
            Some(p) => format!(
                "pass_next_fk={} pass_last_fk={} pass_runs={} pass_merging={}",
                p.next_fk, p.last_fk, p.runs, p.merging
            ),
            None => "pass=none".to_string(),
        };
        let at = match (pos.scan, pos.at_bytes) {
            (Some(scan), _) => scan_fields(&scan),
            (None, Some(at)) if pos.phase == ShSpendPhase::Merge => {
                let live = *self.sh_spend.live.lock().unwrap_or_else(|e| e.into_inner());
                merge_fields(at, live.and_then(|l| l.eta(now)))
            }
            (None, at_bytes) => at_bytes_field(at_bytes),
        };
        let rate = match (prev, pos.read_bytes) {
            (Some(m), Some(now_read)) if m.phase == pos.phase => match m.read_bytes {
                Some(then) => {
                    let secs = now.saturating_duration_since(m.at).as_secs_f64();
                    if secs > 0.0 {
                        format!(
                            "{:.1}",
                            now_read.saturating_sub(then) as f64 / 1024.0 / secs
                        )
                    } else {
                        "unknown".to_string()
                    }
                }
                None => "unknown".to_string(),
            },
            _ => "unknown".to_string(),
        };
        let line = format!(
            "sh-spend-index: progress phase={} scan_done={} tracked={} history_done={} \
             history_pending={} {pass} {at} proc_read_kib_s={rate}",
            pos.phase.as_str(),
            info.scan_done,
            info.tracked,
            info.history_done,
            info.history_pending,
        );
        rbitcoin_log::info!("{line}");
        Some(line)
    }
}

/// Spending transactions appended to a history per appender-lock hold.
const SH_SPEND_HISTORY_CHUNK: usize = 1 << 16;

/// Pages a create costs the per-script backfill when none of its pages is
/// shared or cached: one each of `create.loc`, `txout.body` and
/// `spent.body`. Mainnet windows of the probe measured up to 2.79 pages per
/// create in the band between 1e6 and 1e7 creates.
pub const SH_SPEND_RANDOM_PAGES_PER_CREATE: u64 = 3;

/// What the backfill of one script did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShSpendHistoryRun {
    pub scripthash: [u8; 32],
    /// `live_from` when the history was complete.
    pub live_from: u32,
    /// Strong creates at or below `live_from` that the pass read.
    pub creates: u64,
    /// Spending transactions in the history.
    pub spenders: u64,
    pub read_bytes: u64,
    pub slept: Duration,
    pub elapsed: Duration,
}

/// How a round fills the pending histories.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShSpendHistoryPath {
    /// One script at a time, its creates read where they lie.
    PerScript,
    /// One sequential pass over every output of the chain
    /// ([`Query::sh_spend_history_pass`]).
    Sequential,
}

impl Query {
    /// Keep the position of `pos` for [`Self::sh_spend_status`]; a new
    /// phase starts its rate over.
    fn note_sh_spend_live(&self, pos: &ShSpendPosition, now: Instant) {
        let at = match (pos.scan, pos.at_bytes) {
            (Some(scan), _) => Some((scan.slots, scan.slots_total)),
            (None, at) => at,
        };
        let scan_eta = pos.scan.map(|scan| scan.eta);
        let mut live = self.sh_spend.live.lock().unwrap_or_else(|e| e.into_inner());
        let restart = match *live {
            Some(l) => l.phase != pos.phase || (l.at.is_none() && at.is_some()),
            None => true,
        };
        if restart {
            *live = Some(ShSpendLive {
                phase: pos.phase,
                at,
                started: now,
                at_start: at.map_or(0, |(a, _)| a),
                scan_eta,
            });
        } else if let Some(l) = live.as_mut() {
            l.at = at;
            l.scan_eta = scan_eta;
        }
    }

    /// The spend index's state; `None` without `--sh-spend-index`. Reads
    /// memory only, no file.
    pub fn sh_spend_status(&self) -> Option<ShSpendStatus> {
        self.sh_spend_status_at(Instant::now())
    }

    /// [`Self::sh_spend_status`] with the time the rate is taken at.
    #[doc(hidden)]
    pub fn sh_spend_status_at(&self, now: Instant) -> Option<ShSpendStatus> {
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
        let scan_done = keys.as_ref().is_some_and(|k| k.scan_done);
        let tracked = keys.as_ref().map_or(0, |k| k.keys.len() as u64);
        let history_done = keys.as_ref().map_or(0, |k| {
            k.history_done
                .iter()
                .filter(|sh| k.keys.contains_key(*sh))
                .count() as u64
        });
        let history_pending = tracked - history_done;
        let live = *self.sh_spend.live.lock().unwrap_or_else(|e| e.into_inner());
        let at = live.and_then(|l| l.at);
        let eta = live.and_then(|l| l.eta(now));
        let known = self.read_sh_spend_unresolved_known();
        let unresolved_total = known.as_ref().map(|l| l.len() as u64);
        let lines = known.unwrap_or_default();
        let mut unresolved_reasons = std::collections::BTreeMap::new();
        for l in &lines {
            let reason = l.split(' ').next().unwrap_or_default().to_string();
            *unresolved_reasons.entry(reason).or_insert(0u64) += 1;
        }
        Some(ShSpendStatus {
            unresolved_total,
            unresolved: lines.into_iter().take(SH_SPEND_UNRESOLVED_SHOWN).collect(),
            unresolved_reasons,
            ready: scan_done && history_pending == 0 && disabled_reason.is_none(),
            phase: live.map(|l| l.phase.as_str()),
            scan_done,
            tracked,
            history_done,
            history_pending,
            done: at.map(|(a, _)| a),
            total: at.map(|(_, t)| t),
            eta,
            disabled_reason,
        })
    }
}

/// The census options of the scan and its follow-up: every key above
/// `threshold`, listed, unstamped extents walked.
fn sh_spend_scan_opts(threshold: u32) -> ShCensusOpts {
    ShCensusOpts {
        min_creates: threshold,
        count_spends: false,
        walk_unstamped: true,
        large_key_spends: false,
        list_large_keys: true,
        group_creates: DEFAULT_GROUP_CREATES,
    }
}

/// The line of [`SH_SPEND_UNRESOLVED_NAME`] for a key `named` did not name.
fn unresolved_line(named: &ShListedName, key: &LargeKey) -> String {
    let candidates = match named {
        ShListedName::NoMatchingList { candidates } | ShListedName::Ambiguous { candidates } => {
            *candidates
        }
        _ => 0,
    };
    format!(
        "{} candidates={candidates} creates={} {}",
        named.reason().unwrap_or("named"),
        key.creates,
        key.describe()
    )
}

/// The position fields of a merge progress line: tracked scripts with a
/// complete history of all tracked, and the remaining time
/// ([`ShSpendStatus::eta`]).
fn merge_fields((done, total): (u64, u64), eta: Option<Duration>) -> String {
    let pct = if total > 0 {
        format!(" ({:.1}%)", done as f64 * 100.0 / total as f64)
    } else {
        String::new()
    };
    let eta = eta.map_or_else(|| "unknown".to_string(), |d| d.as_secs().to_string());
    format!("scripts_done={done} of {total}{pct} eta_s={eta}")
}

/// The `at_bytes` field of a progress line outside the scan.
fn at_bytes_field(at_bytes: Option<(u64, u64)>) -> String {
    match at_bytes {
        Some((at, total)) if total > 0 => format!(
            "at_bytes={at} of {total} ({:.1}%)",
            at as f64 * 100.0 / total as f64
        ),
        Some((at, total)) => format!("at_bytes={at} of {total}"),
        None => "at_bytes=none".to_string(),
    }
}

/// The `scan done` line: what the scan found, why keys stayed unnamed, and
/// what it read and slept.
fn log_sh_spend_scan_done(what: &str, scan: &ShSpendScan, threshold: u32, unresolved_file: usize) {
    rbitcoin_log::info!(
        "sh-spend-index: {what} done keys_above={} threshold={} unresolved={} unreadable={} \
         creates_unread={} no_common_script={} no_matching_list={} ambiguous={} \
         shared_lists={} unresolved_file={} added={} \
         live_from={} read_bytes={} charged_bytes={} slept_ms={} elapsed_ms={}",
        scan.listed,
        threshold,
        scan.unresolved,
        scan.reasons.unreadable,
        scan.reasons.creates_unread,
        scan.reasons.no_common_script,
        scan.reasons.no_matching_list,
        scan.reasons.ambiguous,
        scan.shared_lists,
        unresolved_file,
        scan.added,
        scan.live_from,
        scan.read_bytes,
        scan.charged_bytes,
        scan.slept.as_millis(),
        scan.elapsed.as_millis()
    );
}

/// Bytes of main-shard head words before shard `name`.
fn head_bytes_before(shards: &[ShCensusShard], name: &str) -> u64 {
    shards
        .iter()
        .take_while(|s| s.name != name)
        .map(|s| s.val_bytes)
        .sum()
}

/// The scan fields of a progress line.
fn scan_fields(scan: &ShSpendScanPosition) -> String {
    let pct = if scan.slots_total > 0 {
        format!(
            " ({:.1}%)",
            scan.slots as f64 * 100.0 / scan.slots_total as f64
        )
    } else {
        String::new()
    };
    let eta = scan
        .eta
        .map_or_else(|| "unknown".to_string(), |d| d.as_secs().to_string());
    let (thread_read, thread_rchar) = scan.thread.map_or_else(
        || ("unknown".to_string(), "unknown".to_string()),
        |io| (io.read_bytes.to_string(), io.rchar.to_string()),
    );
    format!(
        "slots={} of {}{pct} run_s={} eta_s={eta} slept_ms={} counted_bytes={} \
         charged_bytes={} thread_read_bytes={thread_read} thread_rchar={thread_rchar}",
        scan.slots,
        scan.slots_total,
        scan.run.as_secs(),
        scan.slept.as_millis(),
        scan.counted_bytes,
        scan.charged_bytes,
    )
}

/// The path for pending scripts with `pending_creates` creates: per
/// script when those creates at [`SH_SPEND_RANDOM_PAGES_PER_CREATE`] pages
/// of 4 KiB each read less than one sequential pass (`pass_bytes`), else
/// the pass.
pub fn sh_spend_history_path_for(pending_creates: u64, pass_bytes: u64) -> ShSpendHistoryPath {
    let random_bytes = pending_creates
        .saturating_mul(SH_SPEND_RANDOM_PAGES_PER_CREATE)
        .saturating_mul(4096);
    if random_bytes < pass_bytes {
        ShSpendHistoryPath::PerScript
    } else {
        ShSpendHistoryPath::Sequential
    }
}

/// What one backfill round did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShSpendHistoryRound {
    /// The path the round took, `None` when nothing was pending.
    pub path: Option<ShSpendHistoryPath>,
    /// Scripts the per-script path completed.
    pub runs: Vec<ShSpendHistoryRun>,
    /// What the sequential pass did in this round.
    pub pass: Option<crate::sh_spend_history::ShSpendPassRun>,
    /// Stopped before every pending script was done.
    pub stopped: bool,
}

impl Query {
    /// The history of a tracked script: `live_from`, the list, and whether
    /// it is complete. `None` when the script is not tracked.
    pub fn sh_spend_history(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<Option<(u32, Vec<Fk>, bool)>, QueryError> {
        let Some((live_from, done)) = self.sh_spend.keys_read().as_ref().and_then(|k| {
            k.keys
                .get(scripthash)
                .map(|l| (*l, k.history_done.contains(scripthash)))
        }) else {
            return Ok(None);
        };
        let table = self.sh_spend.table_read();
        let Some(table) = table.as_ref() else {
            return Ok(None);
        };
        Ok(Some((
            live_from,
            table.create_fks(&sh_spend_history_key(scripthash))?,
            done,
        )))
    }

    /// What one sequential pass reads at most: `txout.body`, `spent.body`
    /// and `spent.delta/` as they are allocated on disk.
    pub fn sh_spend_pass_bytes(&self) -> u64 {
        let dir = self.store.path();
        dir_bytes(&dir.join("txout.body"))
            + dir_bytes(&dir.join("spent.body"))
            + dir_bytes(&dir.join(rbitcoin_store::spend_delta::SPEND_DELTA_DIR))
    }

    /// Size the sequential pass's chunks (creates) and runs (edges); 0
    /// keeps the default.
    #[doc(hidden)]
    pub fn set_sh_spend_pass_sizes(&self, chunk: u64, spill: u64) {
        self.sh_spend
            .pass_chunk
            .store(chunk, AtomicOrdering::Relaxed);
        self.sh_spend
            .pass_spill
            .store(spill, AtomicOrdering::Relaxed);
    }

    /// One backfill round. A sequential pass that is under way goes on.
    /// Otherwise the tracked scripts without a complete history go by the
    /// path [`sh_spend_history_path_for`] picks for their creates and
    /// [`Self::sh_spend_pass_bytes`]: per script fewest creates first, each
    /// with a pacer of its own from `pacer`, or one new pass. Stops when a
    /// pacer is cancelled. An error turns the index off.
    pub fn sh_spend_backfill_round<'p>(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn FnMut() -> Box<dyn ShSpendPacer + 'p>,
    ) -> ShSpendHistoryRound {
        self.sh_spend_backfill_round_on(throttle, pacer, None)
    }

    /// [`Self::sh_spend_backfill_round`] on `path` instead of the chosen
    /// one, when given.
    #[doc(hidden)]
    pub fn sh_spend_backfill_round_on<'p>(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn FnMut() -> Box<dyn ShSpendPacer + 'p>,
        path: Option<ShSpendHistoryPath>,
    ) -> ShSpendHistoryRound {
        match self.sh_spend_backfill_round_inner(throttle, pacer, path) {
            Ok(round) => round,
            Err(e) => {
                self.disable_sh_spend("backfill", &e);
                ShSpendHistoryRound {
                    stopped: true,
                    ..ShSpendHistoryRound::default()
                }
            }
        }
    }

    fn sh_spend_backfill_round_inner<'p>(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn FnMut() -> Box<dyn ShSpendPacer + 'p>,
        force: Option<ShSpendHistoryPath>,
    ) -> Result<ShSpendHistoryRound, QueryError> {
        let mut round = ShSpendHistoryRound::default();
        if self.sh_spend_pass_pending()? {
            let mut p = pacer();
            let run = self.sh_spend_history_pass(throttle, &mut *p)?;
            round.path = Some(ShSpendHistoryPath::Sequential);
            round.stopped = !run.done;
            round.pass = Some(run);
            return Ok(round);
        }
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(round);
        };
        let mut todo = Vec::new();
        let mut sum = 0u64;
        for sh in keys.keys.keys() {
            if keys.history_done.contains(sh) {
                continue;
            }
            let creates = self.store.scripthash.create_count(sh)?;
            sum += u64::from(creates);
            todo.push((creates, *sh));
        }
        if todo.is_empty() {
            return Ok(round);
        }
        let path =
            force.unwrap_or_else(|| sh_spend_history_path_for(sum, self.sh_spend_pass_bytes()));
        round.path = Some(path);
        if path == ShSpendHistoryPath::Sequential {
            let mut scripts: Vec<[u8; 32]> = todo.into_iter().map(|(_, sh)| sh).collect();
            scripts.sort_unstable();
            self.sh_spend_pass_start(&scripts)?;
            let mut p = pacer();
            let run = self.sh_spend_history_pass(throttle, &mut *p)?;
            round.stopped = !run.done;
            round.pass = Some(run);
            return Ok(round);
        }
        todo.sort_unstable();
        for (_, sh) in todo {
            self.sh_spend_progress_now(ShSpendPhase::Script, None);
            let mut p = pacer();
            if p.cancelled() || !self.sh_spend_index_enabled() {
                round.stopped = true;
                break;
            }
            match self.sh_spend_backfill_key_with(&sh, throttle, &mut *p, &mut || {})? {
                Some(run) => round.runs.push(run),
                None if p.cancelled() => {
                    round.stopped = true;
                    break;
                }
                None => {}
            }
        }
        Ok(round)
    }

    /// Fill the history of one tracked script by its own creates: its
    /// spending transactions at or below `live_from`. The list is emptied
    /// first, so a run cut short starts over. The read pass is
    /// [`Query::sh_spend_backfill_pass`] over the script's strong creates
    /// at or below `live_from`, paced by `pacer`; `between` runs after it.
    /// The spenders then go in through [`Self::sh_spend_history_append`].
    /// `None` when the script is not tracked, its history is done, the
    /// index is off, or the pass was cancelled.
    #[doc(hidden)]
    pub fn sh_spend_backfill_key_with(
        &self,
        scripthash: &[u8; 32],
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
        between: &mut dyn FnMut(),
    ) -> Result<Option<ShSpendHistoryRun>, QueryError> {
        let t0 = Instant::now();
        let (live_from, view) = {
            let _appender = self.sh.appender.lock().unwrap();
            let Some(live_from) = self.sh_spend_live_from_pending(scripthash) else {
                return Ok(None);
            };
            if !self.sh_spend_history_clear_locked(scripthash)? {
                return Ok(None);
            }
            // Pinned under the lock: the watermark is at or above every
            // `live_from` there.
            let Some(view) = self.pin_sh_chain_view()? else {
                return Ok(None);
            };
            (live_from, view)
        };
        let mut fks = self.strong_sh_creates(scripthash, &view)?;
        let heights = self.store.tx_height_get_batch(&fks)?;
        let mut at = heights.iter();
        fks.retain(|_| at.next().copied().flatten().is_some_and(|h| h <= live_from));
        let mut spenders: Vec<Fk> = Vec::new();
        let pass =
            self.sh_spend_backfill_pass(scripthash, &fks, &view, throttle, pacer, &mut |joined| {
                for j in joined {
                    spenders.extend_from_slice(&j.spender_fks);
                }
            })?;
        if pass.cancelled {
            return Ok(None);
        }
        between();
        spenders.sort_unstable_by_key(|f| f.0);
        spenders.dedup();
        let Some(appended) = self.sh_spend_history_append(scripthash, &spenders)? else {
            return Ok(None);
        };
        let Some(live_from) = self.sh_spend_history_mark_done(scripthash)? else {
            return Ok(None);
        };
        let read_bytes = pass.io.map_or(0, |io| io.read_bytes);
        let run = ShSpendHistoryRun {
            scripthash: *scripthash,
            live_from,
            creates: pass.creates,
            spenders: appended,
            read_bytes,
            slept: pass.slept,
            elapsed: t0.elapsed(),
        };
        let work = &self.sh_spend.work;
        work.history_read_bytes
            .fetch_add(read_bytes, AtomicOrdering::Relaxed);
        add_ns(&work.history_ns, t0);
        // Digest order, as `/scripthash/:hash` reads it.
        rbitcoin_log::info!(
            "sh-spend-index: history of script {} done live_from={} creates={} spenders={} \
             read_bytes={} slept_ms={} elapsed_ms={}",
            rbitcoin_primitives::hex_encode(scripthash),
            run.live_from,
            run.creates,
            run.spenders,
            run.read_bytes,
            run.slept.as_millis(),
            run.elapsed.as_millis()
        );
        Ok(Some(run))
    }

    /// `live_from` of a tracked script whose history is not done.
    pub(crate) fn sh_spend_live_from_pending(&self, scripthash: &[u8; 32]) -> Option<u32> {
        let g = self.sh_spend.keys_read();
        let k = g.as_ref()?;
        if k.history_done.contains(scripthash) {
            return None;
        }
        k.keys.get(scripthash).copied()
    }

    /// Empty a script's history list. The caller holds the appender lock.
    /// `false` when the index is off.
    pub(crate) fn sh_spend_history_clear_locked(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<bool, QueryError> {
        let table_guard = self.sh_spend.table_read();
        let Some(table) = table_guard.as_ref() else {
            return Ok(false);
        };
        let key = sh_spend_history_key(scripthash);
        let old = table.create_fks(&key)?;
        if !old.is_empty() {
            table.unlink_creates_batch(&[(key, old)])?;
            table.commit_deferred_empty_heads()?;
        }
        Ok(true)
    }

    /// Append `spenders`, in ascending fk order, to a script's history, in
    /// chunks under the appender lock, each one only while it is
    /// confirmed-strong at or below the `live_from` of that moment: a
    /// disconnect meanwhile lowered `live_from` and took the block's spends
    /// out of the history, and they stay out. The appended count, `None`
    /// when the script is no longer pending or the index is off.
    pub(crate) fn sh_spend_history_append(
        &self,
        scripthash: &[u8; 32],
        spenders: &[Fk],
    ) -> Result<Option<u64>, QueryError> {
        let key = sh_spend_history_key(scripthash);
        let mut appended = 0u64;
        for chunk in spenders.chunks(SH_SPEND_HISTORY_CHUNK) {
            let _appender = self.sh.appender.lock().unwrap();
            let Some(live_from) = self.sh_spend_live_from_pending(scripthash) else {
                return Ok(None);
            };
            let table_guard = self.sh_spend.table_read();
            let Some(table) = table_guard.as_ref() else {
                return Ok(None);
            };
            let mut recs = Vec::with_capacity(chunk.len());
            for fk in chunk {
                if self.store.is_confirmed_strong_at(*fk, Some(live_from))? {
                    recs.push(ScriptHashRecord::from_fk(key, *fk));
                }
            }
            if !recs.is_empty() {
                let (n, _) = table.put_create_batch_append(&recs)?;
                appended += n as u64;
            }
        }
        let work = &self.sh_spend.work;
        work.history_postings
            .fetch_add(appended, AtomicOrdering::Relaxed);
        Ok(Some(appended))
    }

    /// Mark a script's history complete and write the keys file. Its
    /// `live_from`, `None` when it is no longer tracked or the index is off.
    pub(crate) fn sh_spend_history_mark_done(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<Option<u32>, QueryError> {
        let _appender = self.sh.appender.lock().unwrap();
        let mut g = self.sh_spend.keys_write();
        let Some(k) = g.as_mut() else {
            return Ok(None);
        };
        let Some(live_from) = k.keys.get(scripthash).copied() else {
            return Ok(None);
        };
        k.history_done.insert(*scripthash);
        drop(g);
        self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
        self.persist_sh_spend_inner()?;
        self.sh_spend
            .work
            .history_keys
            .fetch_add(1, AtomicOrdering::Relaxed);
        Ok(Some(live_from))
    }
}

pub(crate) fn dir_bytes(p: &std::path::Path) -> u64 {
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
        + dir_bytes(&keys.with_file_name(SH_SPEND_SCAN_NAME))
        + dir_bytes(&keys.with_file_name(SH_SPEND_UNRESOLVED_NAME))
        + dir_bytes(&dir.join(crate::sh_spend_history::SH_SPEND_PASS_DIR))
}

/// Remove every file of the index.
fn remove_sh_spend_files(dir: &std::path::Path, keys: &std::path::Path) -> Result<(), QueryError> {
    let f = ShFiles::SPENDS;
    for p in [
        f.body_dir(dir),
        f.head(dir),
        f.ovf_dir(dir),
        dir.join(crate::sh_spend_history::SH_SPEND_PASS_DIR),
    ] {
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
    let applied = keys.with_file_name(SH_SPEND_APPLIED_NAME);
    let scan = keys.with_file_name(SH_SPEND_SCAN_NAME);
    let unresolved = keys.with_file_name(SH_SPEND_UNRESOLVED_NAME);
    for p in [f.dirty(dir), keys.to_path_buf(), applied, scan, unresolved] {
        match std::fs::remove_file(&p) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(StoreError::io(&p, e))
            }
            _ => {}
        }
    }
    Ok(())
}
