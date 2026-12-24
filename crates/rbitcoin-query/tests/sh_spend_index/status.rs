//! The state of the spend index the health route shows.

use super::*;
use rbitcoin_query::sh_spend_index::{ShSpendScanPosition, ShSpendStatus};
use std::time::Duration;

/// The state `/progress` shows: `None` without the index; not ready while
/// the history is pending; the position in the scan, the pass and the
/// merge; ready once every history is done.
#[test]
fn the_status_shows_readiness_phase_and_position() {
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
    q.sh_spend_progress(
        ShSpendPosition {
            phase: ShSpendPhase::Scan,
            at_bytes: None,
            read_bytes: None,
            scan: Some(ShSpendScanPosition {
                slots: 400,
                slots_total: 900,
                run: Duration::ZERO,
                slept: Duration::ZERO,
                counted_bytes: 0,
                charged_bytes: 0,
                thread: None,
            }),
        },
        t,
    );
    let scan = q.sh_spend_status().unwrap();
    assert_eq!(
        (scan.phase, scan.done, scan.total),
        (Some("scan"), Some(400), Some(900))
    );
    let pass = |at: u64| ShSpendPosition {
        phase: ShSpendPhase::Pass,
        at_bytes: Some((at, 1000)),
        read_bytes: None,
        scan: None,
    };
    q.sh_spend_progress(pass(300), t);
    assert_eq!(
        q.sh_spend_status(),
        Some(ShSpendStatus {
            ready: false,
            phase: Some("pass"),
            scan_done: true,
            tracked: 2,
            history_done: 0,
            history_pending: 2,
            done: Some(300),
            total: Some(1000),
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
        t + Duration::from_secs(1),
    );
    let merge = q.sh_spend_status().unwrap();
    assert_eq!(
        (merge.phase, merge.done, merge.total),
        (Some("merge"), None, None)
    );
    use rbitcoin_query::sh_spend_index::SH_SPEND_PROGRESS_EVERY;
    // The merge's position: scripts with a complete history of all
    // tracked, in the status and in the progress line.
    let merge_at = |done: u64| ShSpendPosition {
        phase: ShSpendPhase::Merge,
        at_bytes: Some((done, 4)),
        read_bytes: None,
        scan: None,
    };
    let t2 = t + Duration::from_secs(2);
    q.sh_spend_progress(merge_at(1), t2);
    let line = q
        .sh_spend_progress(merge_at(3), t2 + SH_SPEND_PROGRESS_EVERY)
        .expect("a line after the interval");
    assert!(line.contains(" scripts_done=3 of 4 (75.0%) "), "{line}");
    let merge = q.sh_spend_status().unwrap();
    assert_eq!(
        (merge.phase, merge.done, merge.total),
        (Some("merge"), Some(3), Some(4))
    );
    assert!(!round(&q).stopped);
    let done = q.sh_spend_status().unwrap();
    assert!(done.ready, "{done:?}");
    assert_eq!((done.history_done, done.history_pending), (2, 0));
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
    assert!(!q.sh_spend_info().unwrap().synced, "degraded");
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    q.apply_sh_pending().unwrap();
    assert!(ready(), "{:?}", q.sh_spend_status());
    assert!(q.sh_spend_info().unwrap().synced);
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
