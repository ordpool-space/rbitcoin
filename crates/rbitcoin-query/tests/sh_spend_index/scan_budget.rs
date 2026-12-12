//! The scan's read budget holds disk reads, not page cache hits, its
//! counted bytes add each census read once, and its progress line names
//! the position, the remaining time and the reads behind the budget.

use super::scan_resume::{cut_point, cut_store, reference, sealed_store, EVERY};
use super::*;
use rbitcoin_query::sh_spend_backfill::ShSpendScanMeter;
use rbitcoin_query::sh_spend_index::{
    sh_spend_scan_eta, ShSpendScan, ShSpendScanAt, ShSpendScanCharge, SH_SPEND_NAME_PAGES,
    SH_SPEND_PROGRESS_EVERY, SH_SPEND_SCAN_ETA_AFTER,
};
use rbitcoin_store::sh_census::{
    sh_census_main_resumable, sh_census_overflow_paced, ShCensusCheckpoints, ShCensusOpts,
    DEFAULT_GROUP_CREATES,
};
use std::time::Duration;

/// Counters that grow by fixed steps on every read, a clock that moves only
/// by sleeping, and the sleeps it was asked for.
#[derive(Default)]
struct Meter {
    /// `None`: no counters, as off Linux.
    thread_step: Option<u64>,
    process_step: Option<u64>,
    thread: u64,
    process: u64,
    clock: Duration,
    slept: Duration,
}

fn io(read_bytes: u64) -> ProcIo {
    ProcIo {
        rchar: read_bytes * 2,
        syscr: 1,
        read_bytes,
    }
}

impl ShSpendScanMeter for Meter {
    fn thread(&mut self) -> Option<ProcIo> {
        self.thread += self.thread_step?;
        Some(io(self.thread))
    }
    fn process(&mut self) -> Option<ProcIo> {
        self.process += self.process_step?;
        Some(io(self.process))
    }
    fn elapsed(&mut self) -> Duration {
        self.clock
    }
    fn sleep(&mut self, d: Duration) {
        self.clock += d;
        self.slept += d;
    }
}

/// A whole scan of the sealed store at 1 KiB/s under `meter`, and the
/// checkpoints it wrote in the main shard.
fn scan_counting(label: &str, meter: &mut Meter) -> (Query, ShSpendScan, u64) {
    let (dir, q) = sealed_store(label);
    std::mem::forget(dir);
    let stop = AtomicBool::new(false);
    let throttle = ShSpendBackfillThrottle {
        read_kib_s: 1,
        ..ShSpendBackfillThrottle::default()
    };
    let mut checkpoints = 0u64;
    let done = q
        .sh_spend_scan_metered(
            throttle,
            &stop,
            EVERY,
            &mut || {},
            &mut || checkpoints += 1,
            meter,
        )
        .unwrap()
        .expect("scan ran");
    assert_eq!(done.slept, meter.slept, "the run sums its sleeps");
    (q, done, checkpoints)
}

fn scan_with(label: &str, meter: &mut Meter) -> (Query, ShSpendScan) {
    let (q, done, _) = scan_counting(label, meter);
    (q, done)
}

#[test]
fn page_cache_hits_cost_the_scan_no_budget() {
    // The thread and the process read nothing from the disk: every read
    // was a page cache hit, so the scan never sleeps.
    let mut m = Meter {
        thread_step: Some(0),
        process_step: Some(0),
        ..Meter::default()
    };
    let (_q, done) = scan_with("shsi-budget-cached", &mut m);
    assert!(done.read_bytes > 0, "the census asked for bytes");
    assert_eq!(m.slept, Duration::ZERO);
}

#[test]
fn disk_reads_of_the_scan_thread_cost_budget() {
    let mut m = Meter {
        thread_step: Some(4096),
        process_step: Some(0),
        ..Meter::default()
    };
    scan_with("shsi-budget-thread", &mut m);
    assert!(m.slept > Duration::ZERO);
}

#[test]
fn disk_reads_of_the_process_while_naming_cost_budget() {
    // Only the process reads from the disk; outside the naming windows the
    // scan does not charge them.
    let mut m = Meter {
        thread_step: Some(0),
        process_step: Some(4096),
        ..Meter::default()
    };
    let (_q, done, checkpoints) = scan_counting("shsi-budget-process", &mut m);
    assert!(m.slept > Duration::ZERO);
    // One step per window: one per listed key named, and one per tracking
    // step, after each main checkpoint and once at the end.
    assert_eq!(done.charged_bytes, 4096 * (done.listed + checkpoints + 1));
}

#[test]
fn a_window_charges_the_process_reads_instead_of_the_thread_reads() {
    let mut c = ShSpendScanCharge {
        thread0: Some(io(100)),
        ..ShSpendScanCharge::default()
    };
    assert_eq!(c.charged(Some(io(150)), 7), 50);
    // In the window the thread read 30 and the process 80, the 30 included.
    c.window(
        (Some(io(150)), Some(io(1000))),
        (Some(io(180)), Some(io(1080))),
        9,
    );
    assert_eq!(c.charged(Some(io(180)), 7), 50 + 80);
    // Without process counters the window charges its guess.
    c.window((Some(io(180)), None), (Some(io(190)), None), 9);
    assert_eq!(c.charged(Some(io(190)), 7), 60 + 80 + 9);
    // Without thread counters the budget holds the counted bytes.
    let none = ShSpendScanCharge::default();
    assert_eq!(none.charged(None, 7), 7);
}

#[test]
fn counted_bytes_add_each_census_read_once() {
    // No counters: the budget holds the counted bytes, and they are the
    // census's own reads plus the naming guess, however many checkpoints
    // the main shard took.
    let mut m = Meter::default();
    let (q, done) = scan_with("shsi-budget-counted", &mut m);
    let store = q.store().path().to_path_buf();
    let opts = ShCensusOpts {
        min_creates: T,
        count_spends: false,
        walk_unstamped: true,
        large_key_spends: false,
        list_large_keys: true,
        group_creates: DEFAULT_GROUP_CREATES,
        strict: false,
    };
    let (mut main, mut ovf, mut checkpoints) = (0u64, 0u64, 0u64);
    let mut at = |_: &_, _| {
        checkpoints += 1;
        Ok(true)
    };
    let mut cp = ShCensusCheckpoints {
        from: None,
        every_slots: EVERY,
        at: &mut at,
    };
    sh_census_main_resumable(&store, opts, &mut cp, &mut |_| {}, &mut |r| {
        main = r.read_bytes;
        true
    })
    .unwrap();
    sh_census_overflow_paced(&store, opts, &mut |_| {}, &mut |r| {
        ovf = r.read_bytes;
        true
    })
    .unwrap();
    assert!(checkpoints > 2, "{checkpoints}");
    assert_eq!(
        done.read_bytes,
        main + ovf + done.listed * SH_SPEND_NAME_PAGES * 4096
    );
    assert!(m.slept > Duration::ZERO, "1 KiB/s holds the counted bytes");
}

#[test]
fn the_scan_line_names_position_time_and_reads() {
    let mut m = Meter {
        thread_step: Some(4096),
        process_step: Some(0),
        ..Meter::default()
    };
    rbitcoin_log::capture_logs(true);
    scan_with("shsi-budget-line", &mut m);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let line = logs
        .iter()
        .map(|(_, l)| l.as_str())
        .find(|l| l.contains("progress phase=scan"))
        .unwrap_or_else(|| panic!("{logs:?}"));
    let fields: Vec<&str> = line
        .split(' ')
        .filter_map(|w| w.split_once('=').map(|(k, _)| k))
        .collect();
    let want = [
        "slots",
        "run_s",
        "eta_s",
        "slept_ms",
        "counted_bytes",
        "charged_bytes",
        "thread_read_bytes",
        "thread_rchar",
        "proc_read_kib_s",
    ];
    let at = fields.iter().position(|f| *f == "slots").expect(line);
    assert_eq!(fields[at..], want, "{line}");
    let value = |k: &str| -> &str {
        line.split(' ')
            .find_map(|w| w.strip_prefix(&format!("{k}=")[..]))
            .unwrap_or_else(|| panic!("{k} in {line}"))
    };
    let read: u64 = value("thread_read_bytes").parse().expect(line);
    let rchar: u64 = value("thread_rchar").parse().expect(line);
    assert!(read > 0 && rchar == 2 * read, "{line}");
    let charged: u64 = value("charged_bytes").parse().expect(line);
    assert_eq!(charged, read, "no naming yet: the thread's reads, {line}");
    let slots: u64 = value("slots").parse().expect(line);
    assert!(slots > 0, "{line}");
    assert!(line.contains(&format!("slots={slots} of ")), "{line}");
}

#[test]
fn eta_is_the_rest_at_the_rate_so_far() {
    let s = Duration::from_secs;
    assert_eq!(sh_spend_scan_eta(10, 30, s(5)), Some(s(15)));
    assert_eq!(sh_spend_scan_eta(0, 30, s(5)), None);
    assert_eq!(sh_spend_scan_eta(10, 30, Duration::ZERO), None);
    assert_eq!(sh_spend_scan_eta(10, 0, s(5)), Some(Duration::ZERO));
}

/// The value of `key=` in a log line.
fn field<'a>(line: &'a str, key: &str) -> &'a str {
    line.split(' ')
        .find_map(|w| w.strip_prefix(&format!("{key}=")[..]))
        .unwrap_or_else(|| panic!("{key} in {line}"))
}

/// A scan resumed after a cut logs its position at once, without a
/// remaining time while the run is younger than
/// [`SH_SPEND_SCAN_ETA_AFTER`], and its next line once
/// [`SH_SPEND_PROGRESS_EVERY`] passed on the meter's clock, with a remaining
/// time. Its slots are the resumed `at_bytes` in 8-byte words.
#[test]
fn a_resumed_scan_logs_at_once_without_an_eta_and_again_after_the_interval() {
    let (want, _) = reference();
    let cut = cut_point(want.len());
    let (dir, at, _) = cut_store("shsi-budget-resume", cut);
    let ShSpendScanAt::Main { pos, .. } = &at else {
        panic!("cut in the main shard, got {at:?}");
    };
    let q = reopen(dir.path());
    // Half a second has passed at the first chunk; every sample of the
    // thread counter adds 1 MiB of disk reads, so at 1 KiB/s each chunk
    // sleeps far longer than the interval.
    let mut m = Meter {
        thread_step: Some(1 << 20),
        process_step: Some(0),
        clock: Duration::from_millis(500),
        ..Meter::default()
    };
    let throttle = ShSpendBackfillThrottle {
        read_kib_s: 1,
        ..ShSpendBackfillThrottle::default()
    };
    let stop = AtomicBool::new(false);
    rbitcoin_log::capture_logs(true);
    q.sh_spend_scan_metered(throttle, &stop, EVERY, &mut || {}, &mut || {}, &mut m)
        .unwrap()
        .expect("scan ran");
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let lines: Vec<&str> = logs.iter().map(|(_, l)| l.as_str()).collect();
    let resumed = lines
        .iter()
        .find(|l| l.contains("scan resumes at=shard"))
        .unwrap_or_else(|| panic!("{lines:?}"));
    assert!(
        resumed.contains(&format!("slot {} ", pos.slot)),
        "{resumed}"
    );
    let at_bytes: u64 = field(resumed, "at_bytes").parse().expect(resumed);
    assert_eq!(at_bytes, pos.slot * 8, "{resumed}");
    let total: u64 = resumed
        .rsplit(' ')
        .next()
        .and_then(|t| t.parse().ok())
        .expect(resumed);
    let scan_lines: Vec<&&str> = lines
        .iter()
        .filter(|l| l.contains("progress phase=scan"))
        .collect();
    assert!(scan_lines.len() >= 2, "{scan_lines:?}");
    let first = scan_lines[0];
    assert_eq!(field(first, "run_s"), "0", "{first}");
    assert_eq!(field(first, "eta_s"), "unknown", "{first}");
    let slots: u64 = field(first, "slots").parse().expect(first);
    assert!(slots > at_bytes / 8, "past the resumed position: {first}");
    assert!(
        first.contains(&format!("slots={slots} of {} (", total / 8)),
        "{first}"
    );
    let second = scan_lines[1];
    let run: u64 = field(second, "run_s").parse().expect(second);
    assert!(run >= SH_SPEND_PROGRESS_EVERY.as_secs(), "{second}");
    assert!(run >= SH_SPEND_SCAN_ETA_AFTER.as_secs(), "{second}");
    field(second, "eta_s").parse::<u64>().expect(second);
}
