//! The read loop of the scripthash spend backfill.
//!
//! A script above `--max-sh-creates` gets its spends from a backfill that
//! reads every create of the script once: the create's outputs paying the
//! script ([`Query::expand_create_fks_wave`]) and their spenders
//! ([`Query::join_spends_wave`]), the same reads, in the same waves, as an
//! unpaged [`Query::sh_join`]. [`Query::sh_spend_backfill_pass`] is that
//! loop. It writes nothing; a caller sees each wave's joined outputs.
//!
//! The loop is paced by its disk reads: after each wave it sleeps until the
//! wave's reads, divided by the time since the last sleep, are at most the
//! read budget, then for the fixed pause ([`ReadPace`]). A wave owes the disk
//! reads of the whole process meanwhile, which count no page cache hit, but
//! never more than the bytes the loop's own thread asked for: reads of the
//! node beside the loop make no wait longer than the loop's own reads do.
//! Without `/proc/self/io` only the pause applies.

use super::*;
use crate::scripthash::{ShJoinNeed, ShJoinedOut};
use rbitcoin_store::scripthash::{HeadWordAt, ShFiles, SlotTagger};
use rbitcoin_store::scripthash_layout::head_key_from_full;
use rbitcoin_store::sh_census::{KeyNow, LargeKey, BROKEN_TRIES};
use rbitcoin_store::{script_hash, IdxBodyMode};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Default read budget of the backfill, KiB per second: 256 pages of 4 KiB,
/// low enough to run beside a node that follows the chain.
pub const DEFAULT_SH_SPEND_BACKFILL_READ_KIB_S: u64 = 1024;

/// Reads of a listed key's head word that differ, before naming gives up
/// on it ([`Query::sh_name_large_key`]).
const SH_NAME_UNSTABLE_TRIES: u32 = 20;
/// A list read under a key's word whose first create pays no script of it.
const SH_NAME_NO_SCRIPT: &str =
    "sh-spend-index: no script of a listed key's create has its head word";

/// Wait before reading a word in flux again, times the try (at most 1 s).
const SH_NAME_BACKOFF: Duration = Duration::from_millis(50);

/// How fast the backfill may read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShSpendBackfillThrottle {
    /// Disk reads, KiB per second: for the backfill its own, between two
    /// sleeps, for the scan those of [`ShSpendScanMeter`], averaged from its
    /// start.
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
    /// Bytes the loop's own thread has asked of the store's files so far, in
    /// whole pages, page cache hits included.
    fn own_bytes(&mut self) -> u64 {
        rbitcoin_store::read_count::now().pages * rbitcoin_store::read_count::READ_COUNT_PAGE
    }
    /// Time since the pass started.
    fn elapsed(&mut self) -> Duration;
    fn sleep(&mut self, d: Duration);
    fn cancelled(&self) -> bool;
}

/// The longest single sleep of a background loop: a wait for the read
/// budget can be minutes, and between two sleeps it sees a cancel.
pub(crate) const SH_SPEND_SLEEP_SLICE: Duration = Duration::from_millis(250);

/// The read budget of one background loop. Each wait pays for the
/// reads since the one before it and starts over, so no debt or credit of
/// an earlier stretch, or of a loop around this one, is carried on.
pub struct ReadPace {
    throttle: ShSpendBackfillThrottle,
    /// The process's read counters at the last wait.
    pub io: Option<ProcIo>,
    /// [`ShSpendPacer::own_bytes`] at the last wait.
    own: u64,
    /// [`ShSpendPacer::elapsed`] at the end of the last wait.
    since: Duration,
    /// Time slept in all waits.
    pub slept: Duration,
}

impl ReadPace {
    pub fn new(throttle: ShSpendBackfillThrottle, pacer: &mut dyn ShSpendPacer) -> Self {
        Self {
            throttle,
            io: pacer.io(),
            own: pacer.own_bytes(),
            since: pacer.elapsed(),
            slept: Duration::ZERO,
        }
    }

    /// Sleep until the reads since the last wait fit the read budget, then
    /// for the fixed pause, [`SH_SPEND_SLEEP_SLICE`] at a time until `pacer`
    /// is cancelled.
    pub(crate) fn wait(&mut self, pacer: &mut dyn ShSpendPacer) {
        let (io, own) = (pacer.io(), pacer.own_bytes());
        let disk = match (self.io, io) {
            (Some(a), Some(b)) => b.since(a).read_bytes,
            // Without the process's counters the loop owes all it asked for.
            _ => u64::MAX,
        };
        let read = disk.min(own.saturating_sub(self.own));
        let elapsed = pacer.elapsed().saturating_sub(self.since);
        let wait = throttle_wait(read, elapsed, self.throttle.read_kib_s) + self.throttle.pause;
        let mut slept = Duration::ZERO;
        while slept < wait && !pacer.cancelled() {
            let slice = (wait - slept).min(SH_SPEND_SLEEP_SLICE);
            pacer.sleep(slice);
            slept += slice;
        }
        (self.io, self.own, self.since) = (io, own, pacer.elapsed());
        self.slept += slept;
    }

    /// Bytes the process read from `start`, an earlier [`Self::io`], to the
    /// last wait; 0 without its counters.
    pub fn read_bytes_since(&self, start: Option<ProcIo>) -> u64 {
        let io = self.io.zip(start).map(|(now, start)| now.since(start));
        io.map_or(0, |io| io.read_bytes)
    }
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
    /// Stopped by the cancel before the last wave.
    pub cancelled: bool,
    /// Other output scripts of the creates read whose head word is the
    /// script's ([`Query::sh_same_head_word`]): they share its create list
    /// and, untracked, are tracked after the pass.
    pub siblings: Vec<[u8; 32]>,
}

impl Query {
    /// The backfill's read pass over `fks`, strong creates of `scripthash`
    /// at `view`, oldest first: per wave, bounded by the outputs it
    /// decodes, the outputs paying the script and their spenders, handed to
    /// `visit`, and a wait of `pace`. Reads only.
    pub fn sh_spend_backfill_pass(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        view: &ChainView,
        pace: &mut ReadPace,
        pacer: &mut dyn ShSpendPacer,
        visit: &mut dyn FnMut(&[ShJoinedOut]),
    ) -> Result<ShSpendPass, QueryError> {
        let mut pass = ShSpendPass::default();
        let read = |wave: &[Fk], _n_out: u64| {
            pass.cancelled |= pacer.cancelled();
            if pass.cancelled {
                return Ok(false);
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
            pace.wait(pacer);
            Ok(true)
        };
        self.for_each_create_wave(fks, |_| Ok(()), read)?;
        Ok(pass)
    }

    /// The scripts of a key the census listed: the output scripts of the
    /// first create on its list now whose head word is the key's, so
    /// exactly the scripts the scripthash table answers from that list.
    /// Every create on a key's list pays a script of the key, so a list
    /// read where the word names it has at least one.
    ///
    /// The word is read again ([`LargeKey::now`]) and the list then without
    /// a lock, so a write can move the list in between. A word in flux, and
    /// one that names another list after a read that named no script, is
    /// read again up to `SH_NAME_UNSTABLE_TRIES` times. A word in the
    /// overflow layers that no longer names the key, or whose list holds
    /// no script with its word, moved with a seal or a promotion: `None`,
    /// and the caller reads the layers again. In a main shard, where slots
    /// stay put, either is an error, but a word that holds an empty or inline
    /// list is a key that is no longer large: no scripts. Errors are, in any
    /// layer, a list that does not read, a create without a body, and a
    /// create without the key behind an ingest or segment record, each read
    /// [`BROKEN_TRIES`] times while the word named the same list, the last
    /// time under the appender lock: a list being written reads as broken
    /// until its new word is published.
    pub fn sh_name_large_key(&self, key: &LargeKey) -> Result<Option<Vec<[u8; 32]>>, QueryError> {
        self.sh_name_large_key_with(key, &mut || {})
    }

    /// [`Self::sh_name_large_key`]; `between` runs after each read of the
    /// key's word, before its list is read.
    #[doc(hidden)]
    pub fn sh_name_large_key_with(
        &self,
        key: &LargeKey,
        between: &mut dyn FnMut(),
    ) -> Result<Option<Vec<[u8; 32]>>, QueryError> {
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
        let mut broken = 0u32;
        loop {
            let settled = (broken + 1 >= BROKEN_TRIES).then(|| self.sh.appender.lock().unwrap());
            let listed = match key.now() {
                KeyNow::Listed(k) => k,
                KeyNow::Unstable if tries < SH_NAME_UNSTABLE_TRIES => {
                    drop(settled);
                    tries += 1;
                    std::thread::sleep(SH_NAME_BACKOFF * tries);
                    continue;
                }
                KeyNow::Unstable => {
                    return moved("sh-spend-index: a listed key's head word does not settle")
                }
                // Its creates left with disconnected blocks.
                KeyNow::Small if !overflow => return Ok(Some(Vec::new())),
                KeyNow::Small | KeyNow::Gone => {
                    return moved("sh-spend-index: a listed key's head word names no list")
                }
            };
            between();
            let what = match self.sh_name_list(key, &listed)? {
                Ok(named) => return Ok(Some(named)),
                Err(what) => what,
            };
            // The list was read without a lock: it counts as broken only
            // while the word still names it.
            let same = matches!(key.now(), KeyNow::Listed(k) if k.same_list(&listed));
            if same {
                broken += 1;
                if broken >= BROKEN_TRIES {
                    // A word of an MPHF in the overflow layers is found by
                    // its slot alone and can be another key's by now.
                    return if what == SH_NAME_NO_SCRIPT && key.word_key().is_empty() {
                        moved(what)
                    } else {
                        Err(StoreError::Corrupt(what))
                    };
                }
            } else {
                broken = 0;
            }
            if tries >= SH_NAME_UNSTABLE_TRIES {
                return moved("sh-spend-index: a listed key's list does not settle");
            }
            drop(settled);
            tries += 1;
            std::thread::sleep(SH_NAME_BACKOFF * tries);
        }
    }

    /// The scripts of the first create on `listed`, the list of `key`, whose
    /// head word is the key's. The inner error says what does not read or
    /// match.
    fn sh_name_list(
        &self,
        key: &LargeKey,
        listed: &LargeKey,
    ) -> Result<Result<Vec<[u8; 32]>, &'static str>, QueryError> {
        let Some(&first) = listed.first_create_fks().as_deref().and_then(|f| f.first()) else {
            return Ok(Err("sh-spend-index: a listed key's list does not read"));
        };
        let loaded = load_creates_once(&self.store, &[first], IdxBodyMode::Outs)?;
        let Some((_tx, outs, _rels)) = loaded.first().and_then(|c| c.decoded_outs.as_ref()) else {
            return Ok(Err("sh-spend-index: a listed create has no body"));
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
            return Ok(Err(SH_NAME_NO_SCRIPT));
        }
        Ok(Ok(named))
    }

    /// The tags to find scripts of one slot with, and the epoch read before
    /// them: when it still holds after the last read
    /// ([`Self::sh_epoch_holds`]), no rebuild put other files in place of
    /// the tagged ones. [`StoreError::Stale`] while the index is degraded.
    pub(crate) fn sh_slot_tagger(&self) -> Result<(u64, SlotTagger), QueryError> {
        self.sh_slot_tagger_with(&mut || {})
    }

    /// [`Self::sh_slot_tagger`] with a seam between its two reads.
    #[doc(hidden)]
    pub fn sh_slot_tagger_with(
        &self,
        between: &mut dyn FnMut(),
    ) -> Result<(u64, SlotTagger), QueryError> {
        let epoch = self.sh_epoch()?;
        between();
        Ok((epoch, self.store.scripthash.slot_tagger()))
    }

    /// Whether the scripthash table reads `a` and `b` from one head word,
    /// so from one create list: the same 16-byte key, or two keys of one
    /// MPHF slot (equal 64-bit tags in that file). Reads the heads: a caller
    /// with many scripts asks a [`SlotTagger`] first.
    pub fn sh_same_head_word(&self, a: &[u8; 32], b: &[u8; 32]) -> Result<bool, QueryError> {
        let (ka, kb) = (head_key_from_full(a), head_key_from_full(b));
        if ka == kb {
            return Ok(true);
        }
        let table = &self.store.scripthash;
        let at = table.head_word_at(a)?;
        Ok(matches!(at, Some(HeadWordAt::Slot { .. })) && at == table.head_word_at(b)?)
    }
}
