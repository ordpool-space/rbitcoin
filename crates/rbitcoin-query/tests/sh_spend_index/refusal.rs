//! Why a read above `--max-sh-creates` is refused, the order of the cursor
//! check and the cap, and the state the health and `/internal` routes show.

use super::*;
use rbitcoin_query::scripthash::{HistoryFilter, HistoryOrder, ScriptHashTxSummary};
use rbitcoin_query::sh_spend_index::ShSpendStatus;
use rbitcoin_query::sh_spend_reader::{
    allow_sh_spend_reader, set_sh_spend_reader_max_entries, set_sh_spend_reader_page_budget,
    SH_SPEND_READER_MAX_GAP,
};
use rbitcoin_store::error::{ShSpendRefusal, StoreError as QueryError, SH_SPEND_REFUSAL_PREFIX};
use std::time::Duration;

fn page(after: Option<[u8; 32]>, order: HistoryOrder) -> HistoryFilter {
    HistoryFilter {
        limit: Some(3),
        order,
        ..HistoryFilter::esplora_chain_page(after)
    }
}

/// A page as Esplora asks for it: the reader allowed, the cap in force.
fn guarded(q: &Query, f: &HistoryFilter) -> Result<(bool, Vec<ScriptHashTxSummary>), QueryError> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _allow = allow_sh_spend_reader();
    q.scripthash_history_summary_filtered_in(&script_hash(A), f, &view)
        .map(|p| (p.cursor_missing, p.rows))
}

/// The unpaged join as Esplora asks for it.
fn guarded_unpaged(q: &Query) -> Result<usize, QueryError> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _allow = allow_sh_spend_reader();
    q.scripthash_history_filtered_in(&script_hash(A), &HistoryFilter::open(), &view)
        .map(|p| p.rows.len())
}

fn refused<T: std::fmt::Debug>(r: Result<T, QueryError>) -> ShSpendRefusal {
    match r {
        Err(QueryError::ShSpendUnavailable(why)) => why,
        other => panic!("not a spend index refusal: {other:?}"),
    }
}

const ORDERS: [HistoryOrder; 2] = [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc];

/// Each refusal reads `scripthash spend index: <cause>`, and only the page
/// budget has no time after which asking again helps.
#[test]
fn each_refusal_has_the_prefix_its_cause_and_a_retry_time() {
    for (r, cause, retry) in [
        (ShSpendRefusal::Building, "building", Some(60)),
        (
            ShSpendRefusal::PageBudget,
            "page read budget exceeded",
            None,
        ),
        (ShSpendRefusal::ViewAhead, "view too far ahead", Some(10)),
        (ShSpendRefusal::NotTracked, "script not tracked", None),
    ] {
        assert_eq!(
            QueryError::ShSpendUnavailable(r).to_string(),
            format!("{SH_SPEND_REFUSAL_PREFIX}{cause}")
        );
        assert_eq!(r.cause(), cause);
        assert_eq!(r.retry_after_secs(), retry, "{r:?}");
    }
    assert_eq!(SH_SPEND_REFUSAL_PREFIX, "scripthash spend index: ");
}

/// The listunspent as Esplora's `/utxo` asks for it.
fn guarded_utxos(q: &Query) -> Result<usize, QueryError> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _allow = allow_sh_spend_reader();
    q.scripthash_listunspent_in(&script_hash(A), &view)
        .map(|l| l.len())
}

/// Every read of A above the cap: a page in both orders, a page at an
/// offset, the unpaged join and the listunspent.
fn refusals_of_a(q: &Query) -> Vec<ShSpendRefusal> {
    let mut out = Vec::new();
    for order in ORDERS {
        out.push(refused(guarded(q, &page(None, order))));
        let at = HistoryFilter {
            offset: 2,
            ..page(None, order)
        };
        out.push(refused(guarded(q, &at)));
    }
    out.push(refused(guarded_unpaged(q)));
    out.push(refused(guarded_utxos(q)));
    out
}

/// A script above the cap that is not tracked is building while the scan
/// can still name it: before the scan ends, and after it while a recovery
/// is due (no unresolved file). Once the scan has ended with its
/// unresolved keys on record, waiting does not track it, and every read
/// answers that it is not tracked.
#[test]
fn an_untracked_script_is_building_until_the_scan_has_ended() {
    let (_dir, q) = new_query("shsr-not-tracked");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 20);
    q.set_sh_spend_index(true).unwrap();
    assert_eq!(
        refusals_of_a(&q),
        [ShSpendRefusal::Building; 6],
        "scan pending"
    );
    let sh = script_hash(A);
    let t = &q.store.scripthash;
    let Some(rbitcoin_store::ShHeadValue::Slab { class, off, .. }) = t.head_value(&sh).unwrap()
    else {
        panic!("a slab key");
    };
    let body = t.body_for(&sh, t.key_home(&sh).unwrap());
    let mut saved = vec![0u8; rbitcoin_store::scripthash_layout::slab_bytes(class) as usize];
    body.read_at(off, &mut saved).unwrap();
    let stop = AtomicBool::new(false);
    let mut during = Vec::new();
    q.sh_spend_activate_with(ShSpendBackfillThrottle::default(), &stop, &mut || {
        during = refusals_of_a(&q);
        body.write_at(off, &vec![0u8; saved.len()]).unwrap();
    })
    .unwrap()
    .expect("scan ran");
    body.write_at(off, &saved).unwrap();
    assert_eq!(during, [ShSpendRefusal::Building; 6], "scan running");
    assert!(live(&q, A).is_none(), "the scan could not name A");
    assert_eq!(refusals_of_a(&q), [ShSpendRefusal::NotTracked; 6]);
    let file = q
        .store
        .path()
        .join(rbitcoin_query::sh_spend_index::SH_SPEND_UNRESOLVED_NAME);
    std::fs::remove_file(&file).unwrap();
    assert_eq!(
        refusals_of_a(&q),
        [ShSpendRefusal::Building; 6],
        "recovery due"
    );
}

/// While the history is pending every read above the cap, in both orders
/// and unpaged, is refused as building; once it is done they are served. A
/// gap above the limit is refused as the view too far ahead, a page one
/// page above its reads as over the page budget in both orders, and an
/// unpaged answer above the entry bound with the same cause.
#[test]
fn reads_above_the_cap_are_refused_with_their_cause_in_both_orders() {
    let (_dir, q) = new_query("shsr-refusal-cause");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 20);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(!history(&q, A).unwrap().2, "history pending");
    for order in ORDERS {
        assert_eq!(
            refused(guarded(&q, &page(None, order))),
            ShSpendRefusal::Building,
            "{order:?}"
        );
    }
    assert_eq!(refused(guarded_unpaged(&q)), ShSpendRefusal::Building);
    assert!(!round(&q).stopped);
    assert!(history(&q, A).unwrap().2, "history done");
    let _max = set_sh_spend_reader_page_budget(u64::MAX);
    for order in ORDERS {
        assert_eq!(
            guarded(&q, &page(None, order)).unwrap().1.len(),
            3,
            "{order:?}"
        );
    }
    assert_eq!(guarded_unpaged(&q).unwrap(), 20);

    g.no_apply = true;
    for _ in 0..=SH_SPEND_READER_MAX_GAP {
        g.spend(&q, &[], 1);
    }
    for order in ORDERS {
        assert_eq!(
            refused(guarded(&q, &page(None, order))),
            ShSpendRefusal::ViewAhead,
            "{order:?}"
        );
    }
    assert_eq!(refused(guarded_unpaged(&q)), ShSpendRefusal::ViewAhead);
    q.apply_sh_pending().unwrap();
    g.no_apply = false;
    assert_eq!(
        guarded(&q, &page(None, HistoryOrder::NewestFirst))
            .unwrap()
            .1
            .len(),
        3
    );

    g.spend(&q, &a[..1], 1);
    for order in ORDERS {
        let f = page(None, order);
        let (_, pages) = reader_budget_pages(|| guarded(&q, &f));
        {
            let _at = set_sh_spend_reader_page_budget(pages);
            assert!(guarded(&q, &f).is_ok(), "{order:?} at {pages} pages");
        }
        let _below = set_sh_spend_reader_page_budget(pages - 1);
        assert_eq!(
            refused(guarded(&q, &f)),
            ShSpendRefusal::PageBudget,
            "{order:?} one page below {pages}"
        );
    }
    // Unpaged answers keep the entry bound: 20 creates and 1 spender.
    {
        let _at = set_sh_spend_reader_max_entries(21);
        assert_eq!(guarded_unpaged(&q).unwrap(), 21, "21 entries at 21");
    }
    let _below = set_sh_spend_reader_max_entries(20);
    assert_eq!(refused(guarded_unpaged(&q)), ShSpendRefusal::PageBudget);
}

/// A cursor that neither pays the script nor spends one of its outputs is
/// missing before the cap or the index answers, in both orders: with the
/// index off, and while it builds. A cursor spending only another output
/// of a tx that paid the script is not its history either. A cursor paying
/// the script, or spending its output, reaches the cap.
#[test]
fn a_foreign_cursor_is_missing_before_the_cap_answers() {
    let (_dir, q) = new_query("shsr-refusal-cursor");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 20);
    let foreign = g.tx(&[], &[(50, C)]);
    let foreign_id = foreign.tx.txid;
    let other_out = g.tx(&[(a[1], 1)], &[(900, C)]);
    let other_out_id = other_out.tx.txid;
    let spender = g.tx(&[(a[0], 0)], &[(900, C)]);
    let spender_id = spender.tx.txid;
    g.block(&q, &[foreign, other_out, spender]);
    let capped = |r: Result<(bool, Vec<ScriptHashTxSummary>), QueryError>| {
        matches!(
            r,
            Err(QueryError::ShCreatesCap {
                creates: 20,
                cap: T
            })
        )
    };
    for order in ORDERS {
        for cursor in [foreign_id, other_out_id] {
            assert_eq!(
                guarded(&q, &page(Some(cursor), order)).unwrap(),
                (true, Vec::new()),
                "index off, {order:?}"
            );
        }
        for cursor in [a[5], spender_id] {
            assert!(capped(guarded(&q, &page(Some(cursor), order))), "{order:?}");
        }
    }
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    for order in ORDERS {
        assert_eq!(
            guarded(&q, &page(Some(foreign_id), order)).unwrap(),
            (true, Vec::new()),
            "building, {order:?}"
        );
        for cursor in [a[5], spender_id] {
            assert_eq!(
                refused(guarded(&q, &page(Some(cursor), order))),
                ShSpendRefusal::Building,
                "{order:?}"
            );
        }
    }
}

/// An oldest-first page with a height window above the cap is refused; at
/// the cap the paged join serves it.
#[test]
fn an_oldest_first_window_above_the_cap_is_refused() {
    let (_dir, q) = new_query("shsr-refusal-window");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, T + 1);
    let windowed = HistoryFilter {
        to_height: Some(5),
        ..page(None, HistoryOrder::HeightAsc)
    };
    assert!(matches!(
        guarded(&q, &windowed),
        Err(QueryError::ShCreatesCap {
            creates: 11,
            cap: T
        })
    ));
    q.set_max_sh_creates(T + 1);
    assert_eq!(guarded(&q, &windowed).unwrap().1.len(), 3);
}

/// The state `/progress` and `/internal/sh-spend-index` show: `None`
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
            unresolved_total: Some(0),
            unresolved: Vec::new(),
            unresolved_reasons: Default::default(),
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

/// A multi-script page keeps the rows older than a cursor another script
/// holds: above the cap the reader serves them, with the cursor reported
/// missing for this script.
#[test]
fn a_multi_script_page_keeps_rows_older_than_a_foreign_cursor() {
    let (_dir, q) = new_query("shsr-refusal-multi");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 20);
    let other = g.pay_each(&q, B, 1);
    g.pay_each(&q, A, 5);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(!round(&q).stopped);
    let keep = HistoryFilter {
        after_absent_keeps_older: true,
        ..page(Some(other[0]), HistoryOrder::NewestFirst)
    };
    let _max = set_sh_spend_reader_page_budget(u64::MAX);
    let (missing, rows) = guarded(&q, &keep).unwrap();
    assert!(missing);
    assert_eq!(rows.len(), 3, "three of the 20 older creates");
    let older = q.tip_height().unwrap().0 - 2;
    assert!(rows.iter().all(|r| r.height == older as i64), "{rows:?}");
}
