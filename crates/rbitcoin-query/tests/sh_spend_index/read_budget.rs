//! A page of a script above `--max-sh-creates` stops within a wave of its
//! read budget wherever it reads, and an `asof` view reads the lists
//! between its own ends, not from the tip or to it.

use super::*;
use rbitcoin_query::scripthash::{HistoryFilter, HistoryOrder, ScriptHashTxSummary};
use rbitcoin_query::sh_spend_reader::{allow_sh_spend_reader, set_sh_spend_reader_page_budget};
use rbitcoin_query::ChainView;
use rbitcoin_store::error::{ShSpendRefusal, StoreError as QueryError};

const ORDERS: [HistoryOrder; 2] = [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc];

fn page(after: Option<[u8; 32]>, order: HistoryOrder, k: usize) -> HistoryFilter {
    HistoryFilter {
        limit: Some(k),
        after_txid: after,
        order,
        ..HistoryFilter::open()
    }
}

/// The index on, every history done.
fn done(q: &Query) {
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(!round(q).stopped);
}

/// A's page at `view` under a budget of `budget` pages: the answer (cursor
/// missing, rows) and the pages it read.
fn read(
    q: &Query,
    f: &HistoryFilter,
    view: &ChainView,
    budget: u64,
) -> (Result<(bool, Vec<ScriptHashTxSummary>), QueryError>, u64) {
    read_of(q, A, f, view, budget)
}

fn read_of(
    q: &Query,
    script: &[u8],
    f: &HistoryFilter,
    view: &ChainView,
    budget: u64,
) -> (Result<(bool, Vec<ScriptHashTxSummary>), QueryError>, u64) {
    let _allow = allow_sh_spend_reader();
    let _max = set_sh_spend_reader_page_budget(budget);
    let r0 = rbitcoin_store::read_count::now();
    let r = q
        .scripthash_history_summary_filtered_in(&script_hash(script), f, view)
        .map(|p| (p.cursor_missing, p.rows));
    (r, rbitcoin_store::read_count::now().since(r0).pages)
}

fn over_budget<T>(r: &Result<T, QueryError>) -> bool {
    matches!(
        r,
        Err(QueryError::ShSpendUnavailable(ShSpendRefusal::PageBudget))
    )
}

/// The page read whole costs over `4 * budget`; under `budget` it is
/// refused before it has read twice that.
fn stops_at(q: &Query, f: &HistoryFilter, budget: u64) {
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let (whole, full) = read(q, f, &view, u64::MAX);
    assert!(whole.is_ok());
    assert!(full > 4 * budget, "the whole page reads {full}");
    let (r, pages) = read(q, f, &view, budget);
    assert!(over_budget(&r), "{r:?}");
    assert!(pages <= 2 * budget, "stopped at {pages} of {full}");
}

/// A cursor with many inputs that have nothing to do with the script: its
/// parents are read under the budget, also while the index builds, and
/// under the heavy turn.
#[test]
fn a_foreign_cursor_with_many_inputs_stops_at_the_budget() {
    let (_dir, q) = new_query("shrb-cursor");
    let mut g = Gen::default();
    g.first(&q);
    let coins = g.pay_each(&q, B, 400);
    g.pay_each(&q, A, 30);
    let cb = g.tx(&[], &[(50, C)]);
    let ins: Vec<([u8; 32], u32)> = coins.iter().map(|c| (*c, 0)).collect();
    let foreign = g.tx(&ins, &[(900, C)]);
    let id = foreign.tx.txid;
    g.block(&q, &[cb, foreign]);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    for built in [false, true] {
        for order in ORDERS {
            let f = page(Some(id), order, 5);
            let view = q.pin_sh_chain_view().unwrap().unwrap();
            assert_eq!(read(&q, &f, &view, u64::MAX).0.unwrap(), (true, vec![]));
            stops_at(&q, &f, 40);
            q.set_heavy_sh_creates(20);
            let held = std::sync::Arc::clone(&q.heavy_sh_join)
                .try_acquire_owned()
                .expect("turn free");
            let (r, _) = read(&q, &f, &view, u64::MAX);
            assert!(
                matches!(r, Err(QueryError::Rejected("heavy turn busy"))),
                "built {built}: {r:?}"
            );
            drop(held);
            q.set_heavy_sh_creates(0);
        }
        assert!(!round(&q).stopped);
    }
}

/// The read of a foreign cursor's last parent counts too: past the budget
/// with it, the page is refused, not missing.
#[test]
fn a_foreign_cursor_past_the_budget_at_its_last_parent_is_refused() {
    let (_dir, q) = new_query("shrb-cursor-last");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    // An output of about 50 pages.
    let long = vec![0x51; 200_000];
    let parent = g.tx(&[], &[(50, long.as_slice())]);
    let coin = parent.tx.txid;
    g.block(&q, &[parent]);
    let cb = g.tx(&[], &[(50, C)]);
    let foreign = g.tx(&[(coin, 0)], &[(40, C)]);
    let id = foreign.tx.txid;
    g.block(&q, &[cb, foreign]);
    done(&q);
    let f = page(Some(id), HistoryOrder::NewestFirst, 5);
    let view = q.pin_sh_chain_view().unwrap().unwrap();
    assert_eq!(read(&q, &f, &view, u64::MAX).0.unwrap(), (true, vec![]));
    let (r, _) = read(&q, &f, &view, 40);
    assert!(over_budget(&r), "{r:?}");
}

/// A cursor that spends many of the script's coins is in its history by the
/// first of them, so the page after it does not pay for the others.
#[test]
fn a_cursor_that_spends_many_coins_of_the_script_is_passed() {
    let (_dir, q) = new_query("shrb-sweep");
    let mut g = Gen::default();
    g.first(&q);
    let mut a = Vec::new();
    for _ in 0..40 {
        a.extend(g.pay_each(&q, A, 10));
    }
    let cb = g.tx(&[], &[(50, C)]);
    let ins: Vec<([u8; 32], u32)> = a.iter().map(|c| (*c, 0)).collect();
    let sweep = g.tx(&ins, &[(900, C)]);
    let id = sweep.tx.txid;
    g.block(&q, &[cb, sweep]);
    g.pay_each(&q, A, 3);
    done(&q);
    let view = q.pin_sh_chain_view().unwrap().unwrap();
    for (order, rows) in ORDERS.into_iter().zip([5, 3]) {
        let f = page(Some(id), order, 5);
        let (whole, _) = read(&q, &f, &view, u64::MAX);
        let (r, pages) = read(&q, &f, &view, 200);
        let (missing, got) = r.unwrap();
        assert!(!missing && got.len() == rows, "{order:?} {got:?}");
        assert_eq!(got, whole.unwrap().1);
        assert!(pages < 200, "{order:?} read {pages}");
    }
}

/// The check of the cursor and the page share one budget: a spender with
/// 100 inputs, the last of them the script's, is the cursor.
#[test]
fn the_cursors_check_counts_against_the_pages_budget() {
    let (_dir, q) = new_query("shrb-one-budget");
    let mut g = Gen::default();
    g.first(&q);
    let b = g.pay_each(&q, B, 100);
    for _ in 0..3 {
        g.pay_each(&q, A, 10);
    }
    let a = g.pay_each(&q, A, 1);
    let cb = g.tx(&[], &[(50, C)]);
    let ins: Vec<([u8; 32], u32)> = b.iter().chain(&a).map(|c| (*c, 0)).collect();
    let spend = g.tx(&ins, &[(900, C)]);
    let id = spend.tx.txid;
    g.block(&q, &[cb, spend]);
    done(&q);
    let view = q.pin_sh_chain_view().unwrap().unwrap();
    let f = page(Some(id), HistoryOrder::NewestFirst, 5);
    let (whole, pages) = read(&q, &f, &view, u64::MAX);
    assert_eq!(whole.unwrap().1.len(), 5);
    let (r, _) = read(&q, &f, &view, pages - 10);
    assert!(over_budget(&r), "{pages} pages: {r:?}");
}

/// A page without values reads neither the inputs of its spenders nor the
/// outputs they spend: one row with 400 inputs.
#[test]
fn a_page_without_values_leaves_the_parents_out() {
    let (_dir, q) = new_query("shrb-no-values");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 400);
    g.spend(&q, &a, 400);
    done(&q);
    let view = q.pin_sh_chain_view().unwrap().unwrap();
    let f = page(None, HistoryOrder::NewestFirst, 1);
    let want = read(&q, &f, &view, u64::MAX).0.unwrap().1;
    let _allow = allow_sh_spend_reader();
    let _max = set_sh_spend_reader_page_budget(40);
    let got = q
        .scripthash_history_filtered_in(&script_hash(A), &f, &view)
        .unwrap()
        .rows;
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].txid, got[0].height), (want[0].txid, want[0].height));
}

/// The walk over the creates checks the budget after each window, before
/// any spender is read: every create sits in one block. Each shard file has
/// a random mix key, and where the script's slot falls moves the whole
/// page's reads by a few pages from run to run: the list is long enough
/// that they stay above the factor of [`stops_at`].
#[test]
fn the_walk_over_the_creates_stops_at_the_budget() {
    let (_dir, q) = new_query("shrb-creates");
    let mut g = Gen::default();
    g.first(&q);
    let txs: Vec<TxApply> = (0..3_500).map(|_| g.tx(&[], &[(1_000, A)])).collect();
    g.block(&q, &txs);
    done(&q);
    for order in ORDERS {
        stops_at(&q, &page(None, order, 5), 12);
    }
}

/// A page of a script that shares its create list decodes the other
/// script's creates to leave them out, and stops at the budget between two
/// decode waves, not at the end of a list read.
#[test]
fn the_decode_of_a_shared_create_list_stops_at_the_budget() {
    use super::siblings::{shared_slot, P, Q};
    let (_dir, q, mut g) = shared_slot("shrb-shared");
    for _ in 0..2 {
        assert!(!round(&q).stopped);
    }
    for _ in 0..12 {
        g.pay_each(&q, P, 100);
    }
    let f = page(None, HistoryOrder::NewestFirst, 1);
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let (whole, full) = read_of(&q, Q, &f, &view, u64::MAX);
    assert_eq!(whole.unwrap().1.len(), 1);
    assert!(full > 400, "the whole page reads {full}");
    let (r, pages) = read_of(&q, Q, &f, &view, 40);
    assert!(over_budget(&r), "{r:?}");
    assert!(pages <= 80, "stopped at {pages} of {full}");
}

/// Oldest first at an `asof` view, a page of a script that shares its
/// create list ends at the view: it does not decode the creates the other
/// script got since.
#[test]
fn a_page_of_a_shared_create_list_ends_at_an_old_view() {
    use super::siblings::{shared_slot, P, Q};
    let (_dir, q, mut g) = shared_slot("shrb-shared-asof");
    for _ in 0..2 {
        assert!(!round(&q).stopped);
    }
    let old = q.pin_sh_chain_view().unwrap().expect("view");
    let f = page(None, HistoryOrder::HeightAsc, 1_000);
    let (want, before) = read_of(&q, Q, &f, &old, u64::MAX);
    let want = want.unwrap().1;
    assert_eq!(want.len(), 4, "three creates and a spend");
    for _ in 0..6 {
        g.pay_each(&q, P, 100);
    }
    let (got, pages) = read_of(&q, Q, &f, &old, u64::MAX);
    assert_eq!(got.unwrap().1, want);
    assert!(pages <= before + 8, "{pages} pages, {before} before");
}

/// The outputs a page's spenders spend are read under the budget: one row
/// with 400 inputs.
#[test]
fn the_parents_of_a_page_stop_at_the_budget() {
    let (_dir, q) = new_query("shrb-parents");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 400);
    g.spend(&q, &a, 400);
    done(&q);
    stops_at(&q, &page(None, HistoryOrder::NewestFirst, 1), 40);
}

/// A chain of `n` blocks that each pay A once and spend the coin before.
fn even(q: &Query, g: &mut Gen, n: u32) {
    let mut prev: Option<[u8; 32]> = None;
    for _ in 0..n {
        let cb = g.tx(&[], &[(10_000, C)]);
        let pay = g.tx(&[(cb.tx.txid, 0)], &[(1_000, A)]);
        let id = pay.tx.txid;
        let mut txs = vec![cb];
        if let Some(p) = prev {
            txs.push(g.tx(&[(p, 0)], &[(900, C)]));
        }
        txs.push(pay);
        g.block(q, &txs);
        prev = Some(id);
    }
}

/// A page at an `asof` view of a script that went on for many windows since
/// costs what it cost before them, in both orders, and is the same page as
/// with the cap lifted. Oldest first with fewer rows than the page at or
/// below the view it ends at the view, and a page at an offset, past the
/// last row too, walks between the same ends.
#[test]
fn a_page_at_an_old_view_reads_between_its_own_ends() {
    let (_dir, q) = new_query("shrb-asof");
    let mut g = Gen::default();
    g.first(&q);
    even(&q, &mut g, 40);
    done(&q);
    let (_, rec) = q.header_at_height(Height(12)).unwrap().unwrap();
    let old = q.pin_sh_chain_view_at(&rec.hash).unwrap().expect("view");
    // Short offset walk reads, so that each later entry read shows.
    let _chunk = rbitcoin_query::scripthash::set_offset_walk_chunk(64);
    let asked: Vec<HistoryFilter> = ORDERS
        .iter()
        .flat_map(|o| {
            [(0, 5), (0, 1_000), (9, 5), (500, 5)].map(|(offset, k)| HistoryFilter {
                offset,
                ..page(None, *o, k)
            })
        })
        .collect();
    let before: Vec<u64> = asked
        .iter()
        .map(|f| read(&q, f, &old, u64::MAX).1)
        .collect();
    // Every row at the view, once per order.
    let whole = ORDERS.map(|o| {
        let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
        q.scripthash_history_summary_filtered_in(&script_hash(A), &page(None, o, 1_000), &old)
            .unwrap()
            .rows
    });
    // Several times what the script had, so that reading it shows.
    g.pay_each(&q, A, 600);
    for (f, before) in asked.iter().zip(before) {
        let k = f.limit.unwrap();
        let of_order = usize::from(f.order == ORDERS[1]);
        let rows = whole[of_order].iter().skip(f.offset).take(k);
        let want: Vec<_> = rows.cloned().collect();
        assert_eq!(want.len(), k.min(23usize.saturating_sub(f.offset)));
        let (got, pages) = read(&q, f, &old, u64::MAX);
        assert_eq!(got.unwrap().1, want, "{:?} k={k}", f.order);
        assert!(
            pages <= before + 2,
            "{:?} k={k}: {pages} pages, {before} before the script went on",
            f.order
        );
    }
}

/// The blocks between the lists and the view have a budget of their own.
/// Within it the page is served with its whole budget; past it the read is
/// told to come again, as the page is served once the lists caught up.
#[test]
fn a_gap_that_costs_much_asks_to_retry() {
    let (_dir, q) = new_query("shrb-gap");
    let mut g = Gen::default();
    g.first(&q);
    let coins = g.pay_each(&q, B, 200);
    g.pay_each(&q, A, 30);
    done(&q);
    let f = page(None, HistoryOrder::NewestFirst, 3);
    let view = q.pin_sh_chain_view().unwrap().unwrap();
    let (_, alone) = read(&q, &f, &view, u64::MAX);
    g.no_apply = true;
    g.spend(&q, &coins, 1);
    let view = q.pin_sh_chain_view().unwrap().unwrap();
    let (_, with_gap) = read(&q, &f, &view, u64::MAX);
    let gap = with_gap - alone;
    assert!(gap > 4 * alone, "{gap} and {alone}");
    let (r, _) = read(&q, &f, &view, gap + 2);
    assert_eq!(
        r.unwrap().1.len(),
        3,
        "the page has its budget beside the gap"
    );
    let (r, pages) = read(&q, &f, &view, 2 * alone);
    assert!(
        matches!(
            r,
            Err(QueryError::ShSpendUnavailable(ShSpendRefusal::ViewAhead))
        ),
        "{r:?}"
    );
    assert!(
        2 * pages < gap,
        "stopped inside the block, at {pages} of {gap}"
    );
    q.apply_sh_pending().unwrap();
    let (r, _) = read(&q, &f, &view, 2 * alone);
    assert_eq!(r.unwrap().1.len(), 3);
}

/// A block between the lists and the view that does not read is that error,
/// also when the read that met it went over the budget: only a read that
/// stopped for the budget is told to come again.
#[test]
fn a_gap_that_does_not_read_is_an_error_at_its_budget_too() {
    let (dir, q) = new_query("shrb-gap-damaged");
    let mut g = Gen::default();
    g.first(&q);
    let coins = g.pay_each(&q, B, 20);
    g.pay_each(&q, A, 30);
    done(&q);
    g.no_apply = true;
    g.spend(&q, &coins, 1);
    let f = page(None, HistoryOrder::NewestFirst, 3);
    let view = q.pin_sh_chain_view().unwrap().unwrap();
    assert!(read(&q, &f, &view, u64::MAX).0.is_ok());
    let path = dir.path().join("txout.body");
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[64..].fill(0xff);
    std::fs::write(&path, bytes).unwrap();
    let (r, failed_at) = read(&q, &f, &view, u64::MAX);
    assert!(matches!(r, Err(QueryError::Corrupt(_))), "{r:?}");
    let mut refused = 0;
    for budget in 0..=failed_at {
        let (r, pages) = read(&q, &f, &view, budget);
        match r {
            Err(QueryError::ShSpendUnavailable(ShSpendRefusal::ViewAhead)) => {
                assert!(pages < failed_at, "budget {budget} hides the error");
                refused += 1;
            }
            r => assert!(matches!(r, Err(QueryError::Corrupt(_))), "{r:?}"),
        }
    }
    assert!((1..=failed_at).contains(&refused), "{refused}");
}
