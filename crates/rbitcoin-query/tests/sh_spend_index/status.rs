//! The state of the spend index the health route shows.

use super::*;
use rbitcoin_query::sh_spend_index::ShSpendStatus;
use std::time::Duration;

/// The state `/progress` shows: `None`
/// without the index; not ready while the history is pending; the pass
/// position, with no remaining time while the phase is younger than
/// `SH_SPEND_SCAN_ETA_AFTER` and then the rest at its rate since the phase
/// started; ready once every history is done.
#[test]
fn the_status_shows_readiness_phase_position_and_eta() {
    let (_dir, q) = new_query("shsr-refusal-status");
    let mut g = Gen::default();
    // A and C (paid by every funding output) are above T.
    g.first(&q);
    g.pay_each(&q, A, 20);
    assert_eq!(q.sh_spend_status(), None);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    let t = std::time::Instant::now();
    let pass = |at: u64| ShSpendPosition {
        phase: ShSpendPhase::Pass,
        at_bytes: Some((at, 1000)),
        read_bytes: None,
        scan: None,
    };
    q.sh_spend_progress(pass(100), t);
    q.sh_spend_progress(pass(300), t + Duration::from_secs(10));
    assert_eq!(
        q.sh_spend_status_at(t + Duration::from_secs(10))
            .unwrap()
            .eta,
        None,
        "10 s into the phase"
    );
    q.sh_spend_progress(pass(300), t + Duration::from_secs(80));
    assert_eq!(
        q.sh_spend_status_at(t + Duration::from_secs(80)),
        Some(ShSpendStatus {
            ready: false,
            phase: Some("pass"),
            scan_done: true,
            tracked: 2,
            history_done: 0,
            history_pending: 2,
            done: Some(300),
            total: Some(1000),
            eta: Some(Duration::from_secs(280)),
            disabled_reason: None,
            unspent_sets: None,
            totals: None,
        })
    );
    q.sh_spend_progress(
        ShSpendPosition {
            phase: ShSpendPhase::Merge,
            at_bytes: None,
            read_bytes: None,
            scan: None,
        },
        t + Duration::from_secs(81),
    );
    let merge = q.sh_spend_status_at(t + Duration::from_secs(82)).unwrap();
    assert_eq!(
        (merge.phase, merge.done, merge.total, merge.eta),
        (Some("merge"), None, None, None)
    );
    use rbitcoin_query::sh_spend_index::SH_SPEND_PROGRESS_EVERY;
    // The merge's position: scripts with a complete history of all
    // tracked, with the rest at its rate once the phase is old enough, in
    // the status and in the progress line.
    let merge_at = |done: u64| ShSpendPosition {
        phase: ShSpendPhase::Merge,
        at_bytes: Some((done, 4)),
        read_bytes: None,
        scan: None,
    };
    let t2 = t + Duration::from_secs(82);
    q.sh_spend_progress(merge_at(1), t2);
    let line = q
        .sh_spend_progress(merge_at(3), t2 + SH_SPEND_PROGRESS_EVERY)
        .expect("a line after the interval");
    assert!(
        line.contains(" scripts_done=3 of 4 (75.0%) eta_s=300 "),
        "{line}"
    );
    let merge = q.sh_spend_status_at(t2 + SH_SPEND_PROGRESS_EVERY).unwrap();
    assert_eq!(
        (merge.phase, merge.done, merge.total, merge.eta),
        (
            Some("merge"),
            Some(3),
            Some(4),
            Some(Duration::from_secs(300))
        )
    );
    assert!(!round(&q).stopped);
    let done = q.sh_spend_status().unwrap();
    assert!(done.ready, "{done:?}");
    assert_eq!((done.history_done, done.history_pending), (2, 0));
}

/// During the scan the status names the remaining time the scan's own
/// position names, the one its progress line prints: none for a fresh run
/// that already moved many slots, and after the interval the line's value.
#[test]
fn the_status_takes_the_scan_eta_of_its_progress_line() {
    use rbitcoin_query::sh_spend_index::{ShSpendScanPosition, SH_SPEND_PROGRESS_EVERY};
    let (_dir, q) = new_query("shsr-refusal-scan-eta");
    q.set_sh_spend_index(true).unwrap();
    let t = std::time::Instant::now();
    let scan = |slots: u64, run: Duration, eta: Option<Duration>| ShSpendPosition {
        phase: ShSpendPhase::Scan,
        at_bytes: None,
        read_bytes: None,
        scan: Some(ShSpendScanPosition {
            slots,
            slots_total: 1_000_000,
            run,
            eta,
            slept: Duration::ZERO,
            counted_bytes: 0,
            charged_bytes: 0,
            thread: None,
        }),
    };
    let first = q
        .sh_spend_progress(scan(1_000, Duration::ZERO, None), t)
        .expect("a new phase logs");
    assert!(first.contains("eta_s=unknown"), "{first}");
    q.sh_spend_progress(
        scan(100_000, Duration::from_secs(1), None),
        t + Duration::from_secs(1),
    );
    let fresh = q.sh_spend_status_at(t + Duration::from_secs(1)).unwrap();
    assert_eq!((fresh.done, fresh.eta), (Some(100_000), None), "fresh run");
    let later = t + SH_SPEND_PROGRESS_EVERY + Duration::from_secs(1);
    let line = q
        .sh_spend_progress(
            scan(
                400_000,
                SH_SPEND_PROGRESS_EVERY,
                Some(Duration::from_secs(4321)),
            ),
            later,
        )
        .expect("the interval passed");
    assert!(line.contains("eta_s=4321"), "{line}");
    assert_eq!(
        q.sh_spend_status_at(later).unwrap().eta,
        Some(Duration::from_secs(4321)),
        "the line's value"
    );
}

/// Not ready while the create lists are degraded, ready again after the
/// rebuild.
#[test]
fn a_rebuild_of_the_create_lists_is_not_ready() {
    let (_dir, q) = new_query("shsr-rebuild-ready");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    let ready = || q.sh_spend_status().unwrap().ready;
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(!round(&q).stopped);
    assert!(ready());
    q.mark_sh_degraded("test");
    assert!(!ready(), "degraded");
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    q.apply_sh_pending().unwrap();
    assert!(ready(), "{:?}", q.sh_spend_status());
}

/// Not ready while the create lists have no watermark, whatever block the
/// spend lists hold.
#[test]
fn no_watermark_is_not_ready() {
    let (_dir, q) = new_query("shsr-no-watermark");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(!round(&q).stopped);
    let ready = || q.sh_spend_status().unwrap().ready;
    assert!(ready());
    let through = &q.sh.indexed_through;
    let was = through.swap(u64::MAX, std::sync::atomic::Ordering::SeqCst);
    assert!(q.sh_spend.applied_height().is_some());
    assert!(!ready());
    through.store(was, std::sync::atomic::Ordering::SeqCst);
    assert!(ready());
}
