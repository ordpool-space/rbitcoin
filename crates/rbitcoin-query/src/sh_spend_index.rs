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
//! [`Query::sh_block_rows`]. A disconnect lowers every `L` at or above the
//! block to the height below it ([`Query::sh_spend_undo`]) and, once the
//! tip is that block, unlinks the block's spends from the lists
//! ([`Query::sh_spend_undone`]).
//!
//! Scripts already above the threshold when the index is turned on are
//! found by a throttled background scan of the create index
//! ([`Query::sh_spend_activate`]). It runs beside block connects; the
//! scripts it finds are tracked from the applied block at each of its
//! checkpoints, taken under the appender lock. It names each key it
//! lists by its head word ([`Query::sh_name_large_key`]), and ends only
//! when every key above the threshold is tracked; what it cannot name is
//! an error. Scripts that read a tracked script's head word without paying
//! its first create are tracked by that script's history backfill, which
//! reads every create on the list ([`Query::sh_same_head_word`]).
//!
//! The tracked scripts, their `L` and the threshold are in
//! [`SH_SPEND_KEYS_NAME`], written before the scripthash `include_hwm`
//! moves, as the totals are. An append skips an entry its list already
//! holds, so a replay after a restart adds nothing twice. A script that becomes
//! tracked has its live list emptied first, so a list left from a run whose
//! keys file was not written cannot hold spends at or below the new `L`.
//!
//! One block, the applied one ([`SH_SPEND_APPLIED_NAME`]), says how far the
//! lists go. It moves a block at a time, up when a block's crossings and
//! spends are in and down before they are taken out, always under the
//! scripthash appender lock, and no `L` is above it. So a list is short only
//! above the applied block, where a reader looks at the blocks themselves
//! or refuses. Blocks the write-behind did not hand over (a run without the
//! flag, a rebuild of the scripthash index) are caught up from there. A
//! step that reads the create lists for long keeps nothing when they were
//! rebuilt meanwhile (`Query::sh_epoch`).
//!
//! An error in this index never fails a block or the create index: the
//! index is turned off for the rest of the run, the reason is kept for the
//! health `/progress` route, and the keys file is removed, so the next start builds
//! the index again from the scan.

use super::*;
use crate::sh_spend_backfill::{
    throttle_wait, ProcIo, ProcScanMeter, ReadPace, ShSpendBackfillThrottle, ShSpendPacer,
    ShSpendScanMeter,
};
use rbitcoin_store::scripthash::{ScriptHashTable, ShFiles};
use rbitcoin_store::sh_census::{
    sh_census_main_resumable, sh_census_main_shards, sh_census_overflow_bytes,
    sh_census_overflow_paced, LargeKey, ShCensusCheckpoints, ShCensusPos, ShCensusShard,
};
use rbitcoin_store::{script_hash, ScriptHashRecord};
use std::sync::atomic::AtomicU64;
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

/// Tracked scripts and the threshold, next to the scripthash head.
pub const SH_SPEND_KEYS_NAME: &str = "scripthash_spend.keys";

/// Done marks the backfill collects before it syncs the table and writes
/// the keys file.
const SH_SPEND_MARKS_PER_WRITE: u32 = 1024;
/// How long a done mark waits for others at most.
const SH_SPEND_MARKS_EVERY: Duration = Duration::from_secs(10);

/// The last block whose spends the lists on disk hold, height (`u32`
/// little-endian) and hash: the lists hold every spend of the tracked
/// scripts through it. Written after the spend table is flushed, and before
/// a disconnect takes a block out of the lists. A start that finds the block
/// off the best chain takes the blocks above the fork out of the lists; the
/// blocks above it, connected by a run with the index off or by a path
/// without the write-behind, are the gap the catch-up closes.
pub const SH_SPEND_APPLIED_NAME: &str = "scripthash_spend.applied";
/// How far the scan got ([`ShSpendScanAt`]), written after the keys file
/// whenever that is written, from the same state. Absent once the scan is
/// done.
pub const SH_SPEND_SCAN_NAME: &str = "scripthash_spend.scan";
const SH_SPEND_SCAN_MAGIC: &[u8; 8] = b"SHSPSCN1";

/// Slots of a main shard the scan reads between two checkpoints: 8 MiB of
/// head words.
pub const SH_SPEND_SCAN_CHECKPOINT_SLOTS: u64 = 1 << 20;

const SH_SPEND_APPLIED_LEN: usize = 4 + 32;

/// Most blocks a block connect or a start applies to the lists to close a
/// gap. A longer gap is closed by the background thread
/// ([`Query::sh_spend_catch_up_paced`]), one block per appender-lock hold.
pub const SH_SPEND_INLINE_GAP: u32 = 8;

const SH_SPEND_KEYS_MAGIC: &[u8; 8] = b"SHSPKEY1";
/// Header: magic, threshold, scan done, record count.
const SH_SPEND_KEYS_HEAD_LEN: usize = 8 + 4 + 1 + 4;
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
    /// `shards` is the `head_sum` of the shards read. With other shards
    /// on resume (the create index was built again) the scan starts over: a
    /// script of the overflow can be in a new main shard.
    Overflow { shards: [u8; 32] },
}

/// SHA256 over the name (length byte), `.val` bytes and `.packed` time of
/// each main shard.
fn head_sum(shards: &[ShCensusShard]) -> [u8; 32] {
    let mut buf = Vec::new();
    for s in shards {
        put_shard(&mut buf, s);
    }
    script_hash(&buf)
}

fn put_shard(buf: &mut Vec<u8>, s: &ShCensusShard) {
    let name = s.name.as_bytes();
    let n = u8::try_from(name.len()).unwrap_or(u8::MAX);
    buf.push(n);
    buf.extend_from_slice(&name[..usize::from(n)]);
    buf.extend_from_slice(&s.val_bytes.to_le_bytes());
    buf.extend_from_slice(&s.packed_ns.to_le_bytes());
}

impl ShSpendScanAt {
    /// The scan file of a scan at `self` with `threshold`: magic,
    /// threshold, kind, for `Main` the slot and the shard's name (length
    /// byte), `.val` bytes and `.packed` time, for `Overflow` the sum of the
    /// shards, then the SHA256 of all of it.
    #[doc(hidden)]
    pub fn encode(&self, threshold: u32) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(SH_SPEND_SCAN_MAGIC);
        buf.extend_from_slice(&threshold.to_le_bytes());
        match self {
            ShSpendScanAt::Overflow { shards } => {
                buf.push(1);
                buf.extend_from_slice(shards);
            }
            ShSpendScanAt::Main { pos, shard } => {
                buf.push(0);
                buf.extend_from_slice(&pos.slot.to_le_bytes());
                put_shard(&mut buf, shard);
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
            1 => Some(ShSpendScanAt::Overflow {
                shards: body.get(13..)?.try_into().ok()?,
            }),
            0 => {
                let n = usize::from(*body.get(21)?);
                let name = std::str::from_utf8(body.get(22..22 + n)?).ok()?.to_owned();
                let at = 22 + n;
                if body.len() != at + 16 {
                    return None;
                }
                Some(ShSpendScanAt::Main {
                    pos: ShCensusPos {
                        shard: name.clone(),
                        slot: u64_at(13)?,
                    },
                    shard: ShCensusShard {
                        name,
                        val_bytes: u64_at(at)?,
                        packed_ns: u64_at(at + 8)?,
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

    /// The tracked scripts in a keys file; `None` for any other file.
    #[doc(hidden)]
    pub fn decode(buf: &[u8]) -> Option<Self> {
        let head = buf.get(..SH_SPEND_KEYS_HEAD_LEN)?;
        if &head[..8] != SH_SPEND_KEYS_MAGIC {
            return None;
        }
        if head[12] > 1 {
            return None;
        }
        let u32_at =
            |b: &[u8], at: usize| u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]]);
        let n = u32_at(head, 13) as usize;
        let body = &buf[SH_SPEND_KEYS_HEAD_LEN..];
        if body.len() != n.checked_mul(SH_SPEND_KEYS_RECORD_LEN)? {
            return None;
        }
        let mut keys = HashMap::with_capacity(n);
        let mut history_done = HashSet::new();
        for r in body.as_chunks::<SH_SPEND_KEYS_RECORD_LEN>().0 {
            let mut key = [0u8; 32];
            key.copy_from_slice(&r[..32]);
            keys.insert(key, u32_at(r, 32));
            match r[36] {
                0 => {}
                1 => {
                    history_done.insert(key);
                }
                _ => return None,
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

/// The index's state and counters, for its progress line.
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
    /// Keys named with more than one script: scripts whose head word is
    /// one, so whose creates are one list.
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

/// The remaining time a progress line and `/progress` name: `None` until `run` is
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

/// Pages the scan charges for naming one key when the process has no
/// read counters: the head word, the list's first page, the create's
/// location and outputs, and a head lookup of two pages for each of two
/// output scripts.
pub const SH_SPEND_NAME_PAGES: u64 = 8;

/// Wait before the overflow layers are read again for a key that moved,
/// times the pass (at most five).
const SH_SPEND_OVERFLOW_BACKOFF: Duration = Duration::from_millis(200);

/// Censuses of the overflow layers for keys that moved during naming,
/// before the scan reports them as an error.
const SH_SPEND_OVERFLOW_PASSES: u32 = 50;

/// How a checkpoint of the scan ended.
enum Checkpoint {
    /// The keys are tracked and the position kept.
    Kept,
    /// The scan stopped, or the index went away.
    Stopped,
    /// A key of the overflow layers moved before it was named.
    Moved,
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
    shared_lists: u64,
    added: u64,
    /// The `live_from` of the last insert.
    live_from: u32,
    /// The create lists the scan reads ([`Query::sh_epoch`]).
    epoch: u64,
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
        let until = self.slept + wait;
        while self.slept < until && !self.stop.load(AtomicOrdering::SeqCst) {
            let slice = (until - self.slept).min(crate::sh_spend_backfill::SH_SPEND_SLEEP_SLICE);
            self.meter.sleep(slice);
            self.slept += slice;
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
    pub(crate) dirty: AtomicBool,
    /// Done marks not on disk yet: how many, and since when. Changed under
    /// the appender lock.
    marks: Mutex<Option<(u32, Instant)>>,
    disabled: Mutex<Option<String>>,
    /// Creates per chunk and edges per run of the sequential pass; 0 is
    /// the default.
    pub(crate) pass_chunk: AtomicU64,
    pub(crate) pass_spill: AtomicU64,
    pub work: ShSpendWork,
    progress: Mutex<Option<ShSpendProgressMark>>,
    /// The position of the phase under way, for [`Query::sh_spend_status`].
    live: Mutex<Option<ShSpendLive>>,
    /// The block through which the lists hold every best-chain spend of
    /// the tracked scripts, and through which every script that crossed the
    /// threshold is tracked. No `live_from` is above it. `None` only while
    /// nothing is tracked and no scan has started. Moves one block at a
    /// time, under the appender lock.
    applied: Mutex<Option<ShSpendBlock>>,
    /// The value last written to [`SH_SPEND_APPLIED_NAME`].
    written: Mutex<Option<ShSpendBlock>>,
    /// The generation of the set of scripts with a complete history
    /// (`history_done`, empty while the index is off): one more on every
    /// change of the set, a script added or one gone, never less. Changed
    /// and read under the lock of the keys.
    history_generation: AtomicU64,
}

/// A block by height and hash.
type ShSpendBlock = (u32, [u8; 32]);

/// The list entries of a block [`Query::sh_spend_undo`] took off the applied
/// ones, for [`Query::sh_spend_undone`].
#[doc(hidden)]
#[must_use = "the lists keep the block's spends until sh_spend_undone"]
#[derive(Default)]
pub struct ShSpendUndone(Vec<([u8; 32], Vec<Fk>)>);

fn encode_applied((height, hash): ShSpendBlock) -> [u8; SH_SPEND_APPLIED_LEN] {
    let mut buf = [0u8; SH_SPEND_APPLIED_LEN];
    buf[..4].copy_from_slice(&height.to_le_bytes());
    buf[4..].copy_from_slice(&hash);
    buf
}

fn decode_applied(buf: &[u8]) -> Option<ShSpendBlock> {
    let buf: &[u8; SH_SPEND_APPLIED_LEN] = buf.try_into().ok()?;
    let (height, hash) = buf.split_at(4);
    Some((
        u32::from_le_bytes(height.try_into().ok()?),
        hash.try_into().ok()?,
    ))
}

/// Time between two history backfill rounds.
pub const SH_SPEND_BACKFILL_EVERY: Duration = Duration::from_secs(60);

/// Time until the background thread looks again after a step the
/// scripthash index ended, and before that index has a watermark.
pub const SH_SPEND_RETRY: Duration = Duration::from_millis(500);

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
    /// `spent.body` before them; `None` elsewhere.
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
/// `/progress` route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShSpendStatus {
    /// Every script above the threshold is tracked, its history is complete
    /// and the lists are at most [`SH_SPEND_INLINE_GAP`] blocks behind the
    /// scripthash index: reads above `--max-sh-creates` no longer answer
    /// `scripthash spend index: building`.
    pub ready: bool,
    /// The phase of the background thread; `None` before its first report.
    pub phase: Option<&'static str>,
    pub scan_done: bool,
    pub tracked: u64,
    pub history_done: u64,
    pub history_pending: u64,
    /// Position and end of the phase: 8-byte head words in the scan, bytes
    /// of `txout.body` plus `spent.body` in the pass read;
    /// `None` elsewhere.
    pub done: Option<u64>,
    pub total: Option<u64>,
    /// The rest of the phase at its rate since it started; `None` before it
    /// moved.
    pub eta: Option<Duration>,
    /// Why the index is off for the rest of the run.
    pub disabled_reason: Option<String>,
    /// The kept unspent sets' readiness; `None` without `--sh-unspent`.
    pub unspent_sets: Option<crate::sh_unspent::ShUnspentProgress>,
    /// The kept totals' readiness; `None` without `--sh-totals`.
    pub totals: Option<crate::sh_totals::ShTotalsProgress>,
}

/// What the index holds for one script ([`ShSpendIndex::coverage`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShSpendCoverage {
    /// Tracked from `live_from` with a complete history.
    Complete { live_from: u32 },
    /// Above the threshold, and not found or not filled yet.
    Building,
    /// At or below the threshold the index was built with, so it is not
    /// tracked: `--max-sh-creates` is lower now. It stays under the cap.
    BelowThreshold,
}

/// The last progress line: its phase, time and read counter.
#[derive(Clone, Copy, Debug)]
struct ShSpendProgressMark {
    phase: ShSpendPhase,
    at: Instant,
    read_bytes: Option<u64>,
}

impl ShSpendIndex {
    pub(crate) fn keys_read(&self) -> std::sync::RwLockReadGuard<'_, Option<ShSpendKeys>> {
        self.keys.read().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn keys_write(&self) -> std::sync::RwLockWriteGuard<'_, Option<ShSpendKeys>> {
        self.keys.write().unwrap_or_else(|e| e.into_inner())
    }

    /// Set the keys, `None` to turn the index off. The history generation
    /// goes up when the set of scripts with a complete history differs
    /// from the one before.
    fn set_keys(&self, keys: Option<ShSpendKeys>) {
        let mut g = self.keys_write();
        if history_set(&g) != history_set(&keys) {
            self.history_generation
                .fetch_add(1, AtomicOrdering::Relaxed);
        }
        *g = keys;
    }

    /// The spend table for a read. A list changes only under
    /// [`Self::table_write`], so a read never meets half of an append.
    pub(crate) fn table_read(&self) -> std::sync::RwLockReadGuard<'_, Option<ScriptHashTable>> {
        self.table.read().unwrap_or_else(|e| e.into_inner())
    }

    /// The spend table for a change of its lists. Taken under the appender
    /// lock, for the table write alone: what the write needs from the block
    /// is read before.
    fn table_write(&self) -> std::sync::RwLockWriteGuard<'_, Option<ScriptHashTable>> {
        self.table.write().unwrap_or_else(|e| e.into_inner())
    }

    /// A copy of the tracked set, `None` while the index is off.
    pub fn snapshot(&self) -> Option<ShSpendKeys> {
        self.keys_read().clone()
    }

    /// What the index holds for `scripthash`, a script with `creates`
    /// creates, looked up under the lock without a copy of the keys. `None`
    /// while the index is off.
    pub fn coverage(&self, scripthash: &[u8; 32], creates: u32) -> Option<ShSpendCoverage> {
        let g = self.keys_read();
        let k = g.as_ref()?;
        Some(match k.keys.get(scripthash) {
            Some(&live_from) if k.history_done.contains(scripthash) => {
                ShSpendCoverage::Complete { live_from }
            }
            None if creates <= k.threshold => ShSpendCoverage::BelowThreshold,
            _ => ShSpendCoverage::Building,
        })
    }

    /// Whether `scripthash` is tracked with a complete history, read under
    /// the lock without a copy of the keys. `None` while the index is off.
    pub fn history_complete(&self, scripthash: &[u8; 32]) -> Option<bool> {
        self.keys_read()
            .as_ref()
            .map(|k| k.keys.contains_key(scripthash) && k.history_done.contains(scripthash))
    }

    /// The number of tracked scripts, read under the lock without a copy
    /// of the keys; 0 with the index off.
    pub fn tracked_len(&self) -> usize {
        self.keys_read().as_ref().map_or(0, |k| k.keys.len())
    }

    /// The generation of the set of scripts with a complete history, read
    /// under the lock. It goes up when the backfill completes a script and
    /// when a script leaves the set, so two reads that are equal saw the
    /// same set, whatever its size.
    pub fn history_generation(&self) -> u64 {
        let _keys = self.keys_read();
        self.history_generation.load(AtomicOrdering::Relaxed)
    }

    /// [`Self::snapshot`] and the [`Self::history_generation`] of its set,
    /// read under one lock.
    pub fn snapshot_with_generation(&self) -> (Option<ShSpendKeys>, u64) {
        let g = self.keys_read();
        (
            g.clone(),
            self.history_generation.load(AtomicOrdering::Relaxed),
        )
    }

    /// See the `applied` field: the height through which the lists are
    /// complete.
    pub fn applied_height(&self) -> Option<u32> {
        self.applied_block().map(|(h, _)| h)
    }

    fn applied_block(&self) -> Option<ShSpendBlock> {
        *self.applied.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn set_applied(&self, to: Option<ShSpendBlock>) {
        *self.applied.lock().unwrap_or_else(|e| e.into_inner()) = to;
    }

    /// The lists hold every spend through at most
    /// [`SH_SPEND_INLINE_GAP`] blocks below `height`; false without one.
    fn applied_near(&self, height: Option<u32>) -> bool {
        match (self.applied_height(), height) {
            (Some(a), Some(h)) => h <= a.saturating_add(SH_SPEND_INLINE_GAP),
            _ => false,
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

    /// The scan position on disk. A missing file is a scan from the start;
    /// an unreadable one is too, and says so.
    fn read_sh_spend_scan(&self, threshold: u32) -> Option<ShSpendScanAt> {
        let buf = match std::fs::read(self.sh_spend_scan_path()) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
            // Empty, so it does not decode.
            Err(_) => Vec::new(),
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
    /// tracked set. Every file of the index is removed and it starts empty,
    /// with the threshold `--max-sh-creates`, waiting for its scan: without a
    /// keys file or with one that does not decode, when the table does not open, when the mark of an
    /// unfinished table write is there (`scripthash_spend.dirty`), and when
    /// the applied block does not resolve
    /// (`sh_spend_applied_at_start`). No scan runs here, and at most
    /// [`SH_SPEND_INLINE_GAP`] blocks are applied. On an error the index is
    /// off for the run and its files stay for the next start.
    pub fn set_sh_spend_index(&self, on: bool) -> Result<(), QueryError> {
        self.sh_spend.wanted.store(on, AtomicOrdering::SeqCst);
        if !on {
            self.sh_spend.set_keys(None);
            *self.sh_spend.table_write() = None;
            return Ok(());
        }
        let _appender = self.sh.appender.lock().unwrap();
        let started = self.sh_spend_start_locked();
        if let Err(e) = &started {
            let reason = format!("start: {e}");
            rbitcoin_log::warn!("sh-spend-index: {reason}; the index is off until the next start");
            self.sh_spend_off(reason);
        }
        started
    }

    /// [`Self::set_sh_spend_index`] under the appender lock: the index from
    /// its files, or empty.
    fn sh_spend_start_locked(&self) -> Result<(), QueryError> {
        let dir = self.store.path().to_path_buf();
        let raw = read_if_there(&self.sh_spend_keys_path())?;
        let applied = read_if_there(&self.sh_spend_applied_path())?;
        let loaded = raw.as_deref().and_then(ShSpendKeys::decode);
        if raw.is_some() && loaded.is_none() {
            rbitcoin_log::warn!(
                "sh-spend-index: {SH_SPEND_KEYS_NAME} does not decode; building the index again"
            );
        }
        let scale = self.store.head_scale();
        let opened = match &loaded {
            Some(_) if ShFiles::SPENDS.dirty(&dir).exists() => {
                rbitcoin_log::warn!(
                    "sh-spend-index: the last run stopped inside a spend table write; \
                     building the index again"
                );
                None
            }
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
        if let (Some(t), Some(mut k)) = (opened, loaded) {
            if !k.scan_done {
                k.scan = self.read_sh_spend_scan(k.threshold);
            }
            self.sh_spend_open(t, k);
            match self.sh_spend_applied_at_start(applied) {
                Ok(true) => {}
                Ok(false) => self.sh_spend_start_empty()?,
                Err(e) => {
                    rbitcoin_log::warn!(
                        "sh-spend-index: applied block at start ({e}); building the index again"
                    );
                    self.sh_spend_start_empty()?;
                }
            }
        } else {
            self.sh_spend_start_empty()?;
        }
        let threshold = self
            .sh_spend
            .keys_read()
            .as_ref()
            .map_or(0, |k| k.threshold);
        if threshold != self.max_sh_creates() {
            rbitcoin_log::info!(
                "sh-spend-index: tracks scripts above {} creates, the threshold it was built with \
                 (--max-sh-creates is {})",
                threshold,
                self.max_sh_creates()
            );
        }
        *self
            .sh_spend
            .disabled
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        self.sh_spend_catch_up_locked(None);
        Ok(())
    }

    fn sh_spend_open(&self, table: ScriptHashTable, keys: ShSpendKeys) {
        *self.sh_spend.table_write() = Some(table);
        self.sh_spend.set_keys(Some(keys));
        self.sh_spend.set_applied(None);
        *self
            .sh_spend
            .written
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// Remove every file of the index and start it empty.
    fn sh_spend_start_empty(&self) -> Result<(), QueryError> {
        let dir = self.store.path().to_path_buf();
        *self.sh_spend.table_write() = None;
        remove_sh_spend_files(&dir, &self.sh_spend_keys_path())?;
        let table =
            ScriptHashTable::create_with_scale(&dir, ShFiles::SPENDS, self.store.head_scale())?;
        let keys = ShSpendKeys {
            threshold: self.max_sh_creates(),
            ..ShSpendKeys::default()
        };
        rbitcoin_store::file::write_synced_tmp_rename(&self.sh_spend_keys_path(), &keys.encode())?;
        self.sh_spend_open(table, keys);
        Ok(())
    }

    /// Set the applied block of an index opened from its files. A block off
    /// the best chain (a reorg in a run with the index off) is undone from
    /// its own rows, block by block down to the fork, as a disconnect undoes
    /// it. Without the file the lists are taken as complete through the
    /// lowest `live_from`: applying a block again adds nothing twice.
    /// `false` when the block or its transactions are not in this store, and
    /// without the file when a scan has a position and no script is tracked:
    /// a script that crossed the threshold since the scan began would be
    /// missed.
    fn sh_spend_applied_at_start(&self, raw: Option<Vec<u8>>) -> Result<bool, QueryError> {
        let raw = match raw {
            Some(raw) => raw,
            None => {
                let (lowest, scanned) =
                    self.sh_spend
                        .keys_read()
                        .as_ref()
                        .map_or((None, false), |k| {
                            let lowest = k.keys.values().min().copied();
                            (lowest, k.scan_done || k.scan.is_some())
                        });
                let at = match lowest {
                    Some(l) => self.header_at_height(Height(l))?.map(|(_, r)| (l, r.hash)),
                    None => None,
                };
                self.sh_spend.set_applied(at);
                return Ok(at.is_some() || (lowest.is_none() && !scanned));
            }
        };
        let Some((mut height, mut hash)) = decode_applied(&raw) else {
            return Ok(false);
        };
        self.sh_spend.set_applied(Some((height, hash)));
        *self
            .sh_spend
            .written
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some((height, hash));
        loop {
            if matches!(self.header_at_height(Height(height))?, Some((_, r)) if r.hash == hash) {
                break;
            }
            let Some((fk, rec)) = self.get_header_by_hash(&hash)? else {
                return Ok(false);
            };
            let Some(fks) = self.header_tx_fks(fk, Some(&hash))? else {
                return Ok(false);
            };
            if height == 0 || rec.prev_fk.is_null() {
                return Ok(false);
            }
            let below = (height - 1, self.get_header(rec.prev_fk)?.hash);
            rbitcoin_log::info!(
                "sh-spend-index: applied block at height {height} is off the best chain; undoing it"
            );
            let undone = self.sh_spend_undo_inner(Height(height), below, &fks)?;
            self.sh_spend_unlink(&undone.0)?;
            (height, hash) = below;
        }
        // A stop between the writes of the keys file and the applied block
        // leaves a script tracked from a block above it.
        if let Some(k) = self.sh_spend.keys_write().as_mut() {
            for l in k.keys.values_mut().filter(|l| **l > height) {
                *l = height;
                self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
            }
        }
        Ok(true)
    }

    /// The index is on and has not been turned off by an error.
    pub fn sh_spend_index_enabled(&self) -> bool {
        self.sh_spend.keys_read().is_some() && self.sh_index_enabled()
    }

    /// Turn the index off for the rest of the run after an error. The keys
    /// file goes, so the next start builds the index again. The caller
    /// holds the appender lock, as every writer of the index's files does,
    /// so none of them writes a file again after its removal.
    fn disable_sh_spend_locked(&self, what: &str, e: &dyn std::fmt::Display) {
        let reason = format!("{what}: {e}");
        rbitcoin_log::warn!(
            "sh-spend-index: {reason}; the index is off until the next start rebuilds it"
        );
        self.sh_spend_off(reason);
        for path in [self.sh_spend_keys_path(), self.sh_spend_applied_path()] {
            match std::fs::remove_file(&path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => rbitcoin_log::error!(
                    "sh-spend-index: {} is not removed ({e}); remove it before the next start, \
                     which otherwise reads the index that failed",
                    path.display()
                ),
                _ => {}
            }
        }
    }

    /// Turn the index off for the run with its `reason`. The files stay.
    fn sh_spend_off(&self, reason: String) {
        self.sh_spend.set_keys(None);
        *self.sh_spend.table_write() = None;
        self.sh_spend.set_applied(None);
        *self
            .sh_spend
            .disabled
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(reason);
    }

    /// [`Self::disable_sh_spend_locked`] for a caller without the appender
    /// lock.
    fn disable_sh_spend(&self, what: &str, e: &dyn std::fmt::Display) {
        let _appender = self.sh.appender.lock().unwrap();
        self.disable_sh_spend_locked(what, e);
    }

    /// Read the lists of the spend table for an answer or a fold; `None`
    /// with the index off. A fault that a second read repeats turns the
    /// index off, as a failed write does, and is `None` as well: no block
    /// writes the history of a script again, so nothing else would find it.
    /// The caller does not hold the appender lock.
    pub(crate) fn sh_spend_read<T>(
        &self,
        read: impl Fn(&ScriptHashTable) -> Result<T, StoreError>,
    ) -> Result<Option<T>, QueryError> {
        let fault =
            |r: &Result<T, StoreError>| r.as_ref().is_err_and(crate::sh_degraded::is_sh_fault);
        let got = match self.sh_spend.table_read().as_ref() {
            None => return Ok(None),
            Some(table) => Some(read(table))
                .filter(|r| !fault(r))
                .unwrap_or_else(|| read(table)),
        };
        match got {
            Err(e) if crate::sh_degraded::is_sh_fault(&e) => {
                self.disable_sh_spend("read", &e);
                Ok(None)
            }
            got => got.map(Some),
        }
    }

    /// A background step failed because the scripthash index changed under
    /// it, not because of the spend index: a rebuild took the create lists
    /// away (`epoch`, from before the step, no longer holds) or the chain
    /// moved. The step runs again later.
    fn sh_spend_later(&self, epoch: Option<u64>, e: &QueryError) -> bool {
        matches!(e, StoreError::Stale(_))
            || epoch.is_none_or(|epoch| self.sh_epoch_holds(epoch).is_err())
    }

    /// The activation scan failed: the index goes off with the error.
    pub fn sh_spend_scan_failed(&self, e: &dyn std::fmt::Display) {
        self.disable_sh_spend("scan", e);
    }

    /// One step of the index's background thread, and how long it then
    /// waits: close the gap to the scripthash watermark, find the scripts
    /// above the threshold ([`Self::sh_spend_activate`]), then a backfill
    /// round. A step the create lists end (`sh_spend_later`) runs
    /// again after [`SH_SPEND_RETRY`]; any other error turns the index off.
    pub fn sh_spend_step(&self, throttle: ShSpendBackfillThrottle, stop: &AtomicBool) -> Duration {
        let epoch = match self.sh_epoch() {
            Ok(epoch) if self.sh_indexed_through_height().is_some() => epoch,
            _ => return SH_SPEND_RETRY,
        };
        let pacer = || crate::sh_spend_backfill::ProcPacer::new(stop);
        self.sh_spend_catch_up_paced(throttle, &mut pacer());
        if self.sh_spend_behind() {
            return SH_SPEND_RETRY;
        }
        if self
            .sh_spend
            .keys_read()
            .as_ref()
            .is_some_and(|k| !k.scan_done)
        {
            rbitcoin_log::info!(
                "sh-spend-index: scan started, read budget {} KiB/s",
                throttle.read_kib_s
            );
            match self.sh_spend_activate(throttle, stop) {
                Ok(Some(_)) => {}
                Ok(None) => return SH_SPEND_RETRY,
                Err(e) if self.sh_spend_later(Some(epoch), &e) => {
                    rbitcoin_log::info!("sh-spend-index: scan stopped, it goes on later ({e})");
                    return SH_SPEND_RETRY;
                }
                Err(e) => {
                    self.sh_spend_scan_failed(&e);
                    return Duration::ZERO;
                }
            }
        }
        let round = self.sh_spend_backfill_round(throttle, &mut pacer());
        if let Some(path) = round.path {
            rbitcoin_log::info!(
                "sh-spend-index: backfill round path={path:?} scripts_done={} stopped={}",
                round.runs.len() as u64 + round.pass.as_ref().map_or(0, |p| p.scripts_done),
                round.stopped
            );
        }
        if round.stopped {
            SH_SPEND_RETRY
        } else {
            SH_SPEND_BACKFILL_EVERY
        }
    }

    /// Empty the lists `keys`, and sync the table when one held entries, so
    /// no unlink outlives this call unsynced. The caller holds the appender
    /// lock.
    fn sh_spend_empty_lists(&self, keys: &[[u8; 32]]) -> Result<(), QueryError> {
        let mut groups = Vec::new();
        if let Some(table) = self.sh_spend.table_read().as_ref() {
            for key in keys {
                let fks = table.create_fks(key)?;
                if !fks.is_empty() {
                    groups.push((*key, fks));
                }
            }
        }
        self.sh_spend_unlink(&groups)
    }

    /// Take `groups` out of their lists and sync the table. The caller holds
    /// the appender lock.
    fn sh_spend_unlink(&self, groups: &[([u8; 32], Vec<Fk>)]) -> Result<(), QueryError> {
        if groups.is_empty() {
            return Ok(());
        }
        let guard = self.sh_spend.table_write();
        let Some(table) = guard.as_ref() else {
            return Ok(());
        };
        table.unlink_creates_batch(groups)?;
        table.commit_deferred_empty_heads()?;
        table.flush()
    }

    /// Append `recs` to their lists; an entry a list has is not added
    /// again. The caller holds the appender lock.
    fn sh_spend_put(&self, recs: &[ScriptHashRecord]) -> Result<u64, QueryError> {
        if recs.is_empty() {
            return Ok(0);
        }
        let guard = self.sh_spend.table_write();
        let Some(table) = guard.as_ref() else {
            return Ok(0);
        };
        Ok(table.put_create_batch_append(recs)?.0 as u64)
    }

    /// The write-behind applied the block at `height`, whose creates are
    /// `creates`: track the scripts it pushed above the threshold, then
    /// append its spends of tracked scripts. Holds the appender lock. A block
    /// above a gap waits for it: a short one is closed here, a longer one by
    /// the background thread, which then applies this block too.
    #[doc(hidden)]
    pub fn sh_spend_apply(&self, height: Height, header_fk: Fk, creates: &[ScriptHashRecord]) {
        if !self.sh_spend_index_enabled() {
            return;
        }
        if let Some(prev) = height.0.checked_sub(1) {
            if self.sh_spend.applied_height().is_none_or(|a| a < prev) {
                self.sh_spend_catch_up_locked(Some(prev));
                if self.sh_spend.applied_height().is_none_or(|a| a < prev) {
                    return;
                }
            }
        }
        let paid = creates.iter().map(|r| r.scripthash).collect();
        self.sh_spend_apply_at(height, header_fk, paid);
    }

    /// Apply one block and move the applied block onto it. `false` when the
    /// lists do not hold it: the index went off, or a create count did not
    /// read, which marks the scripthash index degraded and leaves the block
    /// to the catch-up after its rebuild.
    fn sh_spend_apply_at(&self, height: Height, header_fk: Fk, paid: Vec<[u8; 32]>) -> bool {
        match self.sh_spend_apply_inner(height, header_fk, paid) {
            Ok(hash) => {
                // A replayed block keeps the height.
                if self.sh_spend.applied_height().is_none_or(|a| a < height.0) {
                    self.sh_spend.set_applied(Some((height.0, hash)));
                }
                true
            }
            Err(StoreError::Stale(_)) => false,
            Err(e) => {
                self.disable_sh_spend_locked(&format!("apply at height {}", height.0), &e);
                false
            }
        }
    }

    fn sh_spend_apply_inner(
        &self,
        height: Height,
        header_fk: Fk,
        mut paid: Vec<[u8; 32]>,
    ) -> Result<[u8; 32], QueryError> {
        let hash = self.get_header(header_fk)?.hash;
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(hash);
        };
        let work = &self.sh_spend.work;
        work.blocks.fetch_add(1, AtomicOrdering::Relaxed);

        let t0 = Instant::now();
        paid.retain(|sh| !keys.keys.contains_key(sh));
        paid.sort_unstable();
        paid.dedup();
        let mut crossed = Vec::new();
        for sh in &paid {
            let creates = match self.store.scripthash.create_count(sh) {
                Err(e) if crate::sh_degraded::is_sh_fault(&e) => {
                    self.mark_sh_degraded(&format!("create count at height {}: {e}", height.0));
                    return Err(StoreError::Stale("scripthash index degraded"));
                }
                n => n?,
            };
            if creates > keys.threshold {
                crossed.push(*sh);
            }
        }
        work.counted
            .fetch_add(paid.len() as u64, AtomicOrdering::Relaxed);
        add_ns(&work.count_ns, t0);
        if !crossed.is_empty() {
            // A replayed block does not bring back the blocks above it, so
            // a script it tracks is live from the applied block.
            let live_from = self
                .sh_spend
                .applied_height()
                .map_or(height.0, |a| a.max(height.0));
            self.sh_spend_track(&crossed, live_from)?;
            work.crossings
                .fetch_add(crossed.len() as u64, AtomicOrdering::Relaxed);
            for sh in &crossed {
                // The scripthash in digest order, as `/scripthash/:hash`
                // reads it (`parse_scripthash`), so the logged value opens
                // that route.
                rbitcoin_log::info!(
                    "sh-spend-index: script {} crossed {} creates at height {}; live from \
                     {live_from}",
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
            return Ok(hash);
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
        let t2 = Instant::now();
        let n = self.sh_spend_put(&recs)?;
        add_ns(&work.append_ns, t2);
        work.postings.fetch_add(n, AtomicOrdering::Relaxed);
        Ok(hash)
    }

    /// Track `scripts` from `live_from`, their live lists emptied first. The
    /// caller holds the appender lock.
    fn sh_spend_track(&self, scripts: &[[u8; 32]], live_from: u32) -> Result<(), QueryError> {
        let lists: Vec<[u8; 32]> = scripts.iter().map(sh_spend_live_key).collect();
        self.sh_spend_empty_lists(&lists)?;
        if let Some(k) = self.sh_spend.keys_write().as_mut() {
            k.keys.extend(scripts.iter().map(|sh| (*sh, live_from)));
        }
        self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
        Ok(())
    }

    /// A disconnect removes the block at `height`, whose transactions are
    /// `tx_fks` and still readable: the applied block becomes the one below,
    /// and every `live_from` at or above `height` its height. The files hold
    /// both when it returns, so a stop at any later point leaves no
    /// `live_from` above the fork. The lists keep the block's spends: a
    /// reader that took the applied block before still finds them, as long
    /// as its view is live. The caller holds the appender lock, and hands
    /// the returned entries to [`Self::sh_spend_undone`] once the tip is the
    /// block below.
    #[doc(hidden)]
    pub fn sh_spend_undo(&self, height: Height, tx_fks: &[Fk]) -> ShSpendUndone {
        if !self.sh_spend_index_enabled() || self.sh_spend.applied_block().is_none() {
            return ShSpendUndone::default();
        }
        let undone = (|| {
            let below = height
                .0
                .checked_sub(1)
                .map(|h| self.header_at_height(Height(h)))
                .transpose()?
                .flatten()
                .map(|(_, rec)| (height.0 - 1, rec.hash))
                .ok_or(StoreError::Corrupt("sh-spend-index: no block below"))?;
            self.sh_spend_undo_inner(height, below, tx_fks)
        })();
        undone.unwrap_or_else(|e| {
            self.disable_sh_spend_locked(&format!("disconnect at height {}", height.0), &e);
            ShSpendUndone::default()
        })
    }

    /// The tip is below the block of `undone`: take its spends out of the
    /// lists. The caller holds the appender lock.
    ///
    /// A stop between the tip shrink and this leaves them in the lists, and
    /// the next start does not look for them. They are in no answer: a reader
    /// takes a listed transaction only while it is confirmed on the best
    /// chain at its view, and the same transaction in another block has
    /// another fk. When the block itself connects again its spends are
    /// already listed, at their place in fk order; one listed in both the
    /// history and the live list is read once, and the next disconnect of
    /// the block looks in both.
    #[doc(hidden)]
    pub fn sh_spend_undone(&self, undone: ShSpendUndone) {
        if let Err(e) = self.sh_spend_unlink(&undone.0) {
            self.disable_sh_spend_locked("disconnect", &e);
        }
    }

    /// [`Self::sh_spend_undo`] with `below`, the block under it. The keys and
    /// the applied block go to disk before the lists change: a stop in
    /// between leaves a block that is applied again, not one that is taken
    /// as applied while its spends are gone. For the same reason an applied
    /// block that goes down on disk is written first of the two: a script
    /// live from below a block that is named as applied would never get that
    /// block's spends. One that goes up, after blocks no sync has written
    /// yet, goes last, as [`Self::persist_sh_spend`] writes it.
    fn sh_spend_undo_inner(
        &self,
        height: Height,
        below: ShSpendBlock,
        tx_fks: &[Fk],
    ) -> Result<ShSpendUndone, QueryError> {
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(ShSpendUndone::default());
        };
        // The block's spends sit in the live list of a script tracked from
        // below it and in the history of one tracked from it or above. A
        // stop inside an undo lowers `live_from` with the history as it was,
        // so a script live from the block below is looked for in both.
        let rows = self.sh_block_rows(tx_fks, |k| keys.keys.contains_key(k))?;
        let mut groups: Vec<([u8; 32], Vec<Fk>)> = Vec::new();
        for (sh, b) in rows.into_iter().filter(|(_, b)| !b.spends.is_empty()) {
            let fks: Vec<Fk> = b.spends.iter().map(|s| s.spender_fk).collect();
            let live_from = keys.keys[&sh];
            if live_from < height.0 {
                groups.push((sh_spend_live_key(&sh), fks.clone()));
            }
            if live_from >= below.0 {
                groups.push((sh_spend_history_key(&sh), fks));
            }
        }
        if self
            .sh_spend
            .applied_height()
            .is_some_and(|a| a >= height.0)
        {
            self.sh_spend.set_applied(Some(below));
        }
        if keys.keys.values().any(|l| *l >= height.0) {
            if let Some(k) = self.sh_spend.keys_write().as_mut() {
                for l in k.keys.values_mut() {
                    *l = (*l).min(below.0);
                }
            }
            self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
        }
        let written = *self
            .sh_spend
            .written
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if written.is_some_and(|(on_disk, _)| on_disk >= height.0) {
            self.write_sh_spend_applied(self.sh_spend.applied_block())?;
        }
        self.persist_sh_spend_inner()?;
        Ok(ShSpendUndone(groups))
    }

    /// Bring the lists up to `through`, or the scripthash watermark, when at
    /// most [`SH_SPEND_INLINE_GAP`] blocks are missing: a path moved the
    /// watermark without the write-behind (Class A tail backfill,
    /// materialize, the rebuild of a degraded index) or a run went without
    /// the flag. The caller holds the appender lock.
    pub(crate) fn sh_spend_catch_up_locked(&self, through: Option<u32>) {
        let Some(to) = through.or_else(|| self.sh_indexed_through_height()) else {
            return;
        };
        self.sh_spend_begin(to);
        if !self.sh_spend.applied_near(Some(to)) {
            return;
        }
        let mut blocks = 0;
        while self.sh_spend_catch_up_block(to) {
            blocks += 1;
        }
        self.log_sh_spend_caught_up(blocks);
    }

    fn log_sh_spend_caught_up(&self, blocks: u32) {
        if let Some(applied) = self.sh_spend.applied_height().filter(|_| blocks > 0) {
            rbitcoin_log::info!("sh-spend-index: caught up blocks={blocks} applied={applied}");
        }
    }

    /// With nothing tracked and no scan started there is nothing a block
    /// could change: the lists are complete through `to`.
    fn sh_spend_begin(&self, to: u32) {
        let untouched = self
            .sh_spend
            .keys_read()
            .as_ref()
            .is_some_and(|k| k.keys.is_empty() && !k.scan_done && k.scan.is_none());
        if !untouched || self.sh_spend.applied_height().is_some_and(|a| a >= to) {
            return;
        }
        match self.header_at_height(Height(to)) {
            Ok(Some((_, rec))) => self.sh_spend.set_applied(Some((to, rec.hash))),
            Ok(None) => {}
            Err(e) => self.disable_sh_spend_locked(&format!("begin at height {to}"), &e),
        }
    }

    /// Apply the block above the applied one, with the scripts it paid, so a
    /// script that crossed the threshold in it is tracked. `false` with
    /// nothing left through `to`, while the create lists are degraded, and
    /// after an error. The caller holds the appender lock, which a rebuild's
    /// wipe takes too, so the create lists stay whole meanwhile.
    fn sh_spend_catch_up_block(&self, to: u32) -> bool {
        if !self.sh_spend_index_enabled() || self.sh_degraded() {
            return false;
        }
        let Some(next) = self.sh_spend.applied_height().map(|a| a + 1) else {
            return false;
        };
        if next > to {
            return false;
        }
        let block = (|| {
            let (header_fk, _) =
                self.header_at_height(Height(next))?
                    .ok_or(StoreError::Corrupt(
                        "sh-spend-index: confirmed height without header",
                    ))?;
            let mut paid = Vec::new();
            for fk in self.block_tx_fks(Height(next))? {
                let outs = self.tx_output_run_class_a(fk)?;
                paid.extend(outs.iter().map(|o| script_hash(&o.script)));
            }
            Ok::<_, QueryError>((header_fk, paid))
        })();
        match block {
            Ok((header_fk, paid)) => self.sh_spend_apply_at(Height(next), header_fk, paid),
            Err(e) => {
                self.disable_sh_spend_locked(&format!("catch-up at height {next}"), &e);
                false
            }
        }
    }

    /// Close a gap of any length: one block per appender-lock hold, paced to
    /// the read budget, until the lists hold the scripthash watermark's
    /// block, `pacer` is cancelled or the create lists are degraded. Reads
    /// meanwhile are refused once the gap is longer than the reader closes
    /// itself. The blocks applied.
    pub fn sh_spend_catch_up_paced(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> u32 {
        let mut pace = ReadPace::new(throttle, pacer);
        let mut blocks = 0;
        while !pacer.cancelled() {
            {
                let _appender = self.sh.appender.lock().unwrap();
                let Some(to) = self.sh_indexed_through_height() else {
                    break;
                };
                self.sh_spend_begin(to);
                if !self.sh_spend_catch_up_block(to) {
                    break;
                }
            }
            blocks += 1;
            pace.wait(pacer);
        }
        self.log_sh_spend_caught_up(blocks);
        blocks
    }

    /// The lists are behind the scripthash watermark.
    pub fn sh_spend_behind(&self) -> bool {
        self.sh_spend_index_enabled()
            && !self.sh_degraded()
            && self
                .sh_indexed_through_height()
                .is_some_and(|w| self.sh_spend.applied_height().is_none_or(|a| a < w))
    }

    fn sh_spend_applied_path(&self) -> std::path::PathBuf {
        self.store.path().join(SH_SPEND_APPLIED_NAME)
    }

    /// Sync the spend table, write the tracked set and then the applied
    /// block, before the scripthash `include_hwm` moves past what they hold.
    /// The applied block is last, so the block on disk never names a block
    /// whose crossings the keys file lacks. An undo that lowers the block on
    /// disk writes it before this ([`Self::sh_spend_undo_inner`]).
    pub(crate) fn persist_sh_spend(&self) {
        if let Err(e) = self.persist_sh_spend_inner() {
            self.disable_sh_spend_locked("sync", &e);
        }
    }

    /// The caller holds the appender lock. Writes nothing once the index is
    /// off, so a disabled index stays without its keys file.
    pub(crate) fn persist_sh_spend_inner(&self) -> Result<(), QueryError> {
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(());
        };
        if let Some(table) = self.sh_spend.table_read().as_ref() {
            table.flush()?;
        }
        if self.sh_spend.dirty.swap(false, AtomicOrdering::SeqCst) {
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
            *self.sh_spend.marks.lock().unwrap() = None;
        }
        self.write_sh_spend_applied(self.sh_spend.applied_block())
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
    /// disk.
    fn write_sh_spend_applied(&self, applied: Option<ShSpendBlock>) -> Result<(), QueryError> {
        let mut written = self
            .sh_spend
            .written
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(block) = applied.filter(|_| *written != applied) {
            rbitcoin_store::file::write_synced_tmp_rename(
                &self.sh_spend_applied_path(),
                &encode_applied(block),
            )?;
            *written = applied;
        }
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
    /// them from the applied block. Reads at most
    /// `throttle.read_kib_s` on average and stops early when `stop` is set.
    /// Runs beside block connects; only the inserts take the appender lock.
    /// Does nothing once a scan has ended. [`StoreError::Stale`] when the
    /// create lists are degraded or were wiped meanwhile: the scan goes on
    /// from its last checkpoint when it is called again.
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
        let epoch = self.sh_epoch()?;
        let store = self.store.path();
        let shards = sh_census_main_shards(store)?;
        let main_total: u64 = shards.iter().map(|s| s.val_bytes).sum();
        let total = main_total.saturating_add(sh_census_overflow_bytes(store)?);
        let before = |name: &str| head_bytes_before(&shards, name);
        let (from, at) = self.sh_spend_scan_resume(keys.scan.as_ref(), &shards, main_total, total);
        let t0 = Instant::now();
        let elapsed0 = meter.elapsed();
        let thread0 = meter.thread();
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
            shared_lists: 0,
            added: 0,
            live_from: 0,
            epoch,
            between: Some(between),
            checkpoint,
        };
        if !matches!(from, Some(ShSpendScanAt::Overflow { .. })) {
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
                            None => ShSpendScanAt::Overflow {
                                shards: head_sum(&shards),
                            },
                        },
                    };
                    let reached = match &next {
                        ShSpendScanAt::Overflow { .. } => main_total,
                        ShSpendScanAt::Main { pos, .. } => {
                            before(&pos.shard).saturating_add(pos.slot.saturating_mul(8))
                        }
                    };
                    match self.sh_spend_scan_checkpoint(&mut r, &found, Some(next)) {
                        Ok(Checkpoint::Kept) => {
                            r.at = reached;
                            (r.checkpoint)();
                            Ok(r.pace(self))
                        }
                        Ok(Checkpoint::Stopped) => Ok(false),
                        Ok(Checkpoint::Moved) => {
                            failed = Some(StoreError::Corrupt(
                                "sh-spend-index: a main-shard key moved under the scan",
                            ));
                            Ok(false)
                        }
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
                    keys.threshold,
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
        // A key that moved between the census of the overflow layers and
        // its naming (a seal or a promotion) is listed again by the next
        // census of the layers.
        let mut pass = 0u32;
        loop {
            pass += 1;
            let ovf = match sh_census_overflow_paced(
                store,
                keys.threshold,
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
            match self.sh_spend_scan_checkpoint(&mut run, &ovf.large_keys, None)? {
                Checkpoint::Kept => break,
                Checkpoint::Stopped => return Ok(None),
                Checkpoint::Moved if pass >= SH_SPEND_OVERFLOW_PASSES => {
                    return Err(StoreError::Corrupt(
                        "sh-spend-index: keys in the overflow layers kept moving during naming",
                    ));
                }
                Checkpoint::Moved => {
                    rbitcoin_log::info!(
                        "sh-spend-index: a key moved in the overflow layers during naming; \
                         reading them again (pass {pass})"
                    );
                    std::thread::sleep(SH_SPEND_OVERFLOW_BACKOFF * pass.min(5));
                }
            }
        }
        let thread_now = run.meter.thread();
        let scan = ShSpendScan {
            listed: run.listed,
            shared_lists: run.shared_lists,
            added: run.added,
            live_from: run.live_from,
            read_bytes: run.done_reads,
            charged_bytes: run.charge.charged(thread_now, run.counted()),
            slept: run.slept,
            elapsed: t0.elapsed(),
        };
        log_sh_spend_scan_done(&scan, keys.threshold);
        Ok(Some(scan))
    }

    fn sh_spend_scan_resume(
        &self,
        scan: Option<&ShSpendScanAt>,
        shards: &[ShCensusShard],
        main_total: u64,
        total: u64,
    ) -> (Option<ShSpendScanAt>, u64) {
        let from = match scan {
            None => None,
            Some(ShSpendScanAt::Overflow { shards: read }) => {
                let same = *read == head_sum(shards);
                if !same {
                    rbitcoin_log::warn!(
                        "sh-spend-index: the main shards changed since the scan stopped;                          the scan starts over"
                    );
                }
                scan.filter(|_| same).cloned()
            }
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
            Some(ShSpendScanAt::Overflow { .. }) => main_total,
            Some(ShSpendScanAt::Main { pos, .. }) => {
                head_bytes_before(shards, &pos.shard).saturating_add(pos.slot.saturating_mul(8))
            }
        };
        match &from {
            None => rbitcoin_log::info!(
                "sh-spend-index: scan starts shards={} at_bytes=0 of {total}",
                shards.len()
            ),
            Some(ShSpendScanAt::Overflow { .. }) => rbitcoin_log::info!(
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
        (from, at)
    }

    /// Name the scripts of `found` ([`Self::sh_name_large_key`]), track
    /// the untracked ones from the applied block, and keep `next` as
    /// the scan position with them; `None` ends the scan. Both land in the
    /// keys in one step and are written under the appender lock before it
    /// returns, the keys file first, so the scan file on disk never names a
    /// position past a script the keys file lacks. The reads of naming and
    /// tracking are charged as process reads ([`ShSpendScanRun::window`]).
    /// A key of the overflow layers that moved before it was named tracks
    /// nothing of `found` and keeps the position.
    fn sh_spend_scan_checkpoint(
        &self,
        run: &mut ShSpendScanRun<'_, '_>,
        found: &[LargeKey],
        next: Option<ShSpendScanAt>,
    ) -> Result<Checkpoint, QueryError> {
        if !found.is_empty() {
            if let Some(between) = run.between.take() {
                between();
            }
        }
        let mut named = Vec::with_capacity(found.len());
        for key in found {
            let got = run.window(SH_SPEND_NAME_PAGES * 4096, || self.sh_name_large_key(key))?;
            let Some(shs) = got else {
                return Ok(Checkpoint::Moved);
            };
            if shs.len() > 1 {
                run.shared_lists += 1;
            }
            named.extend(shs);
            if !run.pace(self) {
                return Ok(Checkpoint::Stopped);
            }
        }
        run.listed += found.len() as u64;
        let done = next.is_none();
        let run_epoch = run.epoch;
        let tracked = run.window(0, || {
            self.sh_spend_scan_track(&mut named, Some((next, done)), run_epoch)
        })?;
        match tracked {
            None => Ok(Checkpoint::Stopped),
            Some(None) => Ok(Checkpoint::Kept),
            Some(Some(live_from)) => {
                run.added += named.len() as u64;
                run.live_from = live_from;
                Ok(Checkpoint::Kept)
            }
        }
    }

    /// Track `found`, scripts the backfill met on a tracked script's
    /// creates whose head word is that script's
    /// ([`Self::sh_same_head_word`]), from the applied block; those
    /// already tracked are left. Their creates are the tracked script's
    /// list, so each is above the threshold as that script is.
    pub(crate) fn sh_spend_track_siblings(
        &self,
        found: &[[u8; 32]],
        epoch: u64,
    ) -> Result<(), QueryError> {
        if found.is_empty() {
            return Ok(());
        }
        let mut named = found.to_vec();
        if let Some(Some(live_from)) = self.sh_spend_scan_track(&mut named, None, epoch)? {
            for sh in &named {
                rbitcoin_log::info!(
                    "sh-spend-index: script {} shares a tracked script's head word; \
                     live from {live_from}",
                    rbitcoin_primitives::hex_encode(sh)
                );
            }
        }
        Ok(())
    }

    /// The tracking step of [`Self::sh_spend_scan_checkpoint`] and
    /// [`Self::sh_spend_track_siblings`]: `named` keeps the scripts it
    /// tracked. `scan` is the scan position to keep with them and whether
    /// the scan is done; `None` leaves both. They are live from the applied
    /// block, where every other list stands, so the next block goes to all
    /// of them. `None` when the index went away, `Some(None)` when it
    /// tracked nothing, else the `live_from` of the scripts it tracked.
    /// [`StoreError::Stale`] when the create lists `named` was read from are
    /// no longer the ones of `epoch`.
    fn sh_spend_scan_track(
        &self,
        named: &mut Vec<[u8; 32]>,
        scan: Option<(Option<ShSpendScanAt>, bool)>,
        epoch: u64,
    ) -> Result<Option<Option<u32>>, QueryError> {
        let _appender = self.sh.appender.lock().unwrap();
        self.sh_epoch_holds(epoch)?;
        let Some(tracked) = self.sh_spend.snapshot() else {
            return Ok(None);
        };
        let Some(live_from) = self.sh_spend.applied_height() else {
            return Err(StoreError::Stale("scripthash index has no watermark"));
        };
        named.sort_unstable();
        named.dedup();
        named.retain(|sh| !tracked.keys.contains_key(sh));
        self.sh_spend_track(named, live_from)?;
        let mut done = false;
        if let Some((next, end)) = scan {
            done = end;
            if let Some(k) = self.sh_spend.keys_write().as_mut() {
                k.scan = next;
                k.scan_done = end;
            }
        }
        self.persist_sh_spend_inner()?;
        Ok(Some((done || !named.is_empty()).then_some(live_from)))
    }

    /// The index's state and counters. `None` without `--sh-spend-index`.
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
    /// operator can follow it in the log. The line carries
    /// the history counters, the pass position and the read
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

/// Pages a create costs the per-script backfill when none of its pages is
/// shared or cached: one each of `create.loc`, `txout.body` and
/// `spent.body`.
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
        Some(ShSpendStatus {
            ready: scan_done
                && history_pending == 0
                && disabled_reason.is_none()
                && !self.sh_degraded()
                && self.sh_spend.applied_near(self.sh_indexed_through_height()),
            phase: live.map(|l| l.phase.as_str()),
            scan_done,
            tracked,
            history_done,
            history_pending,
            done: at.map(|(a, _)| a),
            total: at.map(|(_, t)| t),
            eta,
            disabled_reason,
            unspent_sets: self.sh_unspent_progress(),
            totals: self.sh_totals_progress(),
        })
    }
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

/// The `scan done` line: what the scan found, what it tracked, and what it
/// read and slept.
fn log_sh_spend_scan_done(scan: &ShSpendScan, threshold: u32) {
    rbitcoin_log::info!(
        "sh-spend-index: scan done keys_above={} threshold={} shared_lists={} added={} \
         live_from={} read_bytes={} charged_bytes={} slept_ms={} elapsed_ms={}",
        scan.listed,
        threshold,
        scan.shared_lists,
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
    /// [`Self::sh_spend_pass_bytes`]: per script fewest creates first, or
    /// one new pass. Stops when `pacer` is cancelled. An error turns the
    /// index off; a step that met the create lists degraded, wiped or behind
    /// stops the round, and the next one takes it up again.
    pub fn sh_spend_backfill_round(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> ShSpendHistoryRound {
        self.sh_spend_backfill_round_on(throttle, pacer, None)
    }

    /// [`Self::sh_spend_backfill_round`] on `path` instead of the chosen
    /// one, when given.
    #[doc(hidden)]
    pub fn sh_spend_backfill_round_on(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
        path: Option<ShSpendHistoryPath>,
    ) -> ShSpendHistoryRound {
        let epoch = self.sh_epoch().ok();
        let stopped = ShSpendHistoryRound {
            stopped: true,
            ..ShSpendHistoryRound::default()
        };
        if epoch.is_none() {
            return stopped;
        }
        let round = self.sh_spend_backfill_round_inner(throttle, pacer, path);
        // Also after an error that leaves the index on.
        match self.sh_spend_persist_marks().and(round) {
            Ok(round) => round,
            Err(e) if self.sh_spend_later(epoch, &e) => {
                rbitcoin_log::info!("sh-spend-index: backfill stopped, it goes on later ({e})");
                stopped
            }
            Err(e) => {
                self.disable_sh_spend("backfill", &e);
                stopped
            }
        }
    }

    fn sh_spend_backfill_round_inner(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
        force: Option<ShSpendHistoryPath>,
    ) -> Result<ShSpendHistoryRound, QueryError> {
        let mut round = ShSpendHistoryRound::default();
        if self.sh_spend_pass_pending()? {
            let run = self.sh_spend_history_pass(throttle, pacer)?;
            round.path = Some(ShSpendHistoryPath::Sequential);
            round.stopped = !run.done;
            round.pass = Some(run);
            return Ok(round);
        }
        let Some(keys) = self.sh_spend.snapshot() else {
            return Ok(round);
        };
        let mut pace = ReadPace::new(throttle, pacer);
        let mut todo = Vec::new();
        let mut sum = 0u64;
        for sh in keys.keys.keys() {
            if keys.history_done.contains(sh) {
                continue;
            }
            let creates = self.sh_create_count(sh)?;
            sum += u64::from(creates);
            todo.push((creates, *sh));
        }
        if todo.is_empty() {
            return Ok(round);
        }
        pace.wait(pacer);
        let path =
            force.unwrap_or_else(|| sh_spend_history_path_for(sum, self.sh_spend_pass_bytes()));
        round.path = Some(path);
        if path == ShSpendHistoryPath::Sequential {
            let mut scripts: Vec<[u8; 32]> = todo.into_iter().map(|(_, sh)| sh).collect();
            scripts.sort_unstable();
            self.sh_spend_pass_start(&scripts)?;
            let run = self.sh_spend_history_pass(throttle, pacer)?;
            round.stopped = !run.done;
            round.pass = Some(run);
            return Ok(round);
        }
        todo.sort_unstable();
        for (_, sh) in todo {
            self.sh_spend_progress_now(ShSpendPhase::Script, None);
            if pacer.cancelled() || !self.sh_spend_index_enabled() {
                round.stopped = true;
                break;
            }
            match self.sh_spend_backfill_key_with(&sh, &mut pace, pacer, &mut || {})? {
                Some(run) => round.runs.push(run),
                None if pacer.cancelled() => {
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
    /// at or below `live_from`; `between` runs after it. `pace` holds what
    /// it reads around the pass as well.
    /// The spenders then go in through [`Self::sh_spend_history_append`].
    /// `None` when the script is not tracked, its history is done, the
    /// index is off, or the pass was cancelled.
    #[doc(hidden)]
    pub fn sh_spend_backfill_key_with(
        &self,
        scripthash: &[u8; 32],
        pace: &mut ReadPace,
        pacer: &mut dyn ShSpendPacer,
        between: &mut dyn FnMut(),
    ) -> Result<Option<ShSpendHistoryRun>, QueryError> {
        let t0 = Instant::now();
        let (io, slept) = (pace.io, pace.slept);
        let epoch = self.sh_epoch()?;
        let (live_from, view) = {
            let _appender = self.sh.appender.lock().unwrap();
            let Some(live_from) = self.sh_spend_live_from_pending(scripthash) else {
                return Ok(None);
            };
            if !self.sh_spend_history_clear_locked(scripthash)? {
                return Ok(None);
            }
            let Some(view) = self.pin_sh_chain_view()? else {
                return Ok(None);
            };
            // The creates at or below `live_from` are the ones whose spends
            // the history holds; a rebuilt index can be behind them.
            if view.height.0 < live_from {
                return Err(StoreError::Stale("scripthash index behind live_from"));
            }
            self.spend_slots_written(live_from)?;
            (live_from, view)
        };
        let mut fks = self.strong_sh_creates(scripthash, &view)?;
        let heights = self.store.tx_height_get_batch(&fks)?;
        let mut at = heights.iter();
        fks.retain(|_| at.next().copied().flatten().is_some_and(|h| h <= live_from));
        pace.wait(pacer);
        let mut spenders: Vec<Fk> = Vec::new();
        let pass =
            self.sh_spend_backfill_pass(scripthash, &fks, &view, pace, pacer, &mut |joined| {
                for j in joined {
                    spenders.extend_from_slice(&j.spender_fks);
                }
            })?;
        if pass.cancelled {
            return Ok(None);
        }
        // Taken after every read of the create lists: they were whole.
        self.sh_epoch_holds(epoch)?;
        self.sh_spend_track_siblings(&pass.siblings, epoch)?;
        between();
        spenders.sort_unstable_by_key(|f| f.0);
        spenders.dedup();
        let mut appended = 0;
        for chunk in spenders.chunks(crate::sh_spend_history::SH_SPEND_PASS_CHUNK as usize) {
            if pacer.cancelled() {
                return Ok(None);
            }
            let Some(n) = self.sh_spend_history_append(scripthash, chunk)? else {
                return Ok(None);
            };
            appended += n;
            pace.wait(pacer);
        }
        let Some(live_from) = self.sh_spend_history_mark_done(scripthash)? else {
            return Ok(None);
        };
        let read_bytes = pace.read_bytes_since(io);
        let run = ShSpendHistoryRun {
            scripthash: *scripthash,
            live_from,
            creates: pass.creates,
            spenders: appended,
            read_bytes,
            slept: pace.slept - slept,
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
        if !self.sh_spend_index_enabled() {
            return Ok(false);
        }
        self.sh_spend_empty_lists(&[sh_spend_history_key(scripthash)])?;
        Ok(true)
    }

    /// Append `spenders`, in ascending fk order and at most
    /// [`crate::sh_spend_history::SH_SPEND_PASS_CHUNK`], to a script's
    /// history under one hold of the appender lock, each one only while it is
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
        let _appender = self.sh.appender.lock().unwrap();
        let Some(live_from) = self.sh_spend_live_from_pending(scripthash) else {
            return Ok(None);
        };
        let mut recs = Vec::with_capacity(spenders.len());
        for fk in spenders {
            if self.store.is_confirmed_strong_at(*fk, Some(live_from))? {
                recs.push(ScriptHashRecord::from_fk(key, *fk));
            }
        }
        let appended = self.sh_spend_put(&recs)?;
        let work = &self.sh_spend.work;
        work.history_postings
            .fetch_add(appended, AtomicOrdering::Relaxed);
        Ok(Some(appended))
    }

    /// Mark a script's history complete. Its `live_from`, `None` when it is
    /// no longer tracked or the index is off.
    ///
    /// The mark goes to disk with those before it once there are
    /// [`SH_SPEND_MARKS_PER_WRITE`] or the oldest is
    /// [`SH_SPEND_MARKS_EVERY`] old, with the next write of the keys file,
    /// or with [`Self::sh_spend_persist_marks`]. Each of them syncs the
    /// table first, so no mark on disk is ahead of its history; a mark a
    /// crash lost only has the script filled again.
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
        if k.history_done.insert(*scripthash) {
            self.sh_spend
                .history_generation
                .fetch_add(1, AtomicOrdering::Relaxed);
        }
        drop(g);
        self.sh_spend.dirty.store(true, AtomicOrdering::SeqCst);
        let due = {
            let mut marks = self.sh_spend.marks.lock().unwrap();
            let (n, since) = marks.get_or_insert_with(|| (0, Instant::now()));
            *n += 1;
            *n >= SH_SPEND_MARKS_PER_WRITE || since.elapsed() >= SH_SPEND_MARKS_EVERY
        };
        if due {
            self.persist_sh_spend_inner()?;
        }
        self.sh_spend
            .work
            .history_keys
            .fetch_add(1, AtomicOrdering::Relaxed);
        Ok(Some(live_from))
    }

    /// Write the done marks that are not on disk yet.
    pub(crate) fn sh_spend_persist_marks(&self) -> Result<(), QueryError> {
        let _appender = self.sh.appender.lock().unwrap();
        if self.sh_spend.marks.lock().unwrap().is_none() {
            return Ok(());
        }
        self.persist_sh_spend_inner()
    }
}

/// The scripts with a complete history, `None` when there are none or the
/// index is off.
fn history_set(keys: &Option<ShSpendKeys>) -> Option<&HashSet<[u8; 32]>> {
    keys.as_ref()
        .map(|k| &k.history_done)
        .filter(|d| !d.is_empty())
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
        + dir_bytes(&dir.join(crate::sh_spend_history::SH_SPEND_PASS_DIR))
}

/// Remove every file of the index.
/// The bytes of `path`, `None` when there is no such file.
fn read_if_there(path: &std::path::Path) -> Result<Option<Vec<u8>>, QueryError> {
    match std::fs::read(path) {
        Ok(raw) => Ok(Some(raw)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(StoreError::io(path, e)),
    }
}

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
    for p in [f.dirty(dir), keys.to_path_buf(), applied, scan] {
        match std::fs::remove_file(&p) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(StoreError::io(&p, e))
            }
            _ => {}
        }
    }
    Ok(())
}
